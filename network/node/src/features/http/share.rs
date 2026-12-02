//! Share token check for private tracks

use axum::http::HeaderMap;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::share::{unix_now, ShareContext};
use tape_core::spooler::GroupIndex;
use tape_core::track::types::CompressedTrack;
use tape_protocol::Api;
use tape_protocol::api::{
    decode_file_name, decode_share_token, FILE_NAME_HEADER, SHARE_TOKEN_HEADER,
};
use tape_store::ops::TapeOps;

use crate::context::NodeContext;
use crate::features::http::auth::ActivePeer;
use crate::features::http::error::RouteError;
use crate::features::http::peer_identity::PeerIdentity;
use crate::features::http::state::AppState;

/// Refuse a private track's bytes unless the caller holds or stands by for a spool in its group, or presents a valid share token
pub fn check_share_token<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track: &CompressedTrack,
    identity: PeerIdentity,
    active_peer: Option<ActivePeer>,
    headers: &HeaderMap,
) -> Result<(), RouteError> {
    if !track.is_private() {
        return Ok(());
    }

    if holds_group_spool(&state.context, track, active_peer) {
        return Ok(());
    }

    let reader = identity
        .pubkey()
        .ok_or_else(|| RouteError::Forbidden("private track requires an mTLS identity".into()))?;

    let encoded = headers
        .get(SHARE_TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| RouteError::Forbidden("private track requires a share token".into()))?;

    let token = decode_share_token(encoded)
        .map_err(|error| RouteError::Forbidden(error.reason().into()))?;

    let name = headers
        .get(FILE_NAME_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(decode_file_name)
        .transpose()
        .map_err(|error| RouteError::Forbidden(error.reason().into()))?;

    let in_store = state
        .context
        .store
        .get_tape(track.tape)
        .map_err(|error| RouteError::Internal(format!("get tape: {error}")))?;
    let tape = state
        .context
        .pending
        .apply_to_tape(track.tape, in_store)
        .ok_or_else(|| RouteError::Forbidden("tape is not known to this node".into()))?;

    let context = ShareContext {
        tape: track.tape,
        tape_authority: tape.authority,
        tape_delegate: tape.delegate,
        nonce: tape.nonce,
        key_hash: track.key_hash,
        key_kind: track.key_kind_enum(),
        reader,
        now: unix_now(),
    };

    token
        .verify(&context, name.as_deref())
        .map_err(|error| RouteError::Forbidden(error.reason().into()))
}

/// Whether the caller is an active peer holding or standing by for a spool in the track's group
pub(crate) fn holds_group_spool<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: &NodeContext<Db, Cluster, Blockchain>,
    track: &CompressedTrack,
    active_peer: Option<ActivePeer>,
) -> bool {
    let Some(peer) = active_peer else {
        return false;
    };

    let state = ctx.state();
    if state
        .spool_for_node_in_group(track.group, peer.node)
        .is_some()
    {
        return true;
    }

    let Some(group) = state.live_group(track.group) else {
        return false;
    };

    for spool in state.get_standby_spools(peer.node) {
        if GroupIndex::containing(spool) == group {
            return true;
        }
    }

    false
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use tape_core::spooler::VirtualGroup;
    use tape_core::system::NodePreferences;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::{StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::Hash;
    use tape_protocol::state::Joined;

    use super::*;
    use crate::harness::{NodeHarness, TestContext};

    fn private_track(group: VirtualGroup) -> CompressedTrack {
        CompressedTrack {
            tape: Address::from([1; 32]),
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number: TrackNumber(0),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::PRIVATE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(4096),
            group,
            value_hash: Hash::new_unique(),
        }
    }

    fn join_next(ctx: &TestContext, node: Address) {
        let state = ctx.state();
        let joined = Joined {
            node,
            stake: TAPE(100),
            preferences: NodePreferences::zeroed(),
        };
        assert!(state.apply_join(state.epoch().next(), joined));
    }

    fn active_peer(node: Address, tls_pubkey: NetworkTlsPubkey) -> ActivePeer {
        ActivePeer { node, tls_pubkey }
    }

    // a voted active standby passes a private check with no share token for its group only
    #[tokio::test]
    async fn standby_passes() {
        let ctx = NodeHarness::builder()
            .nodes(25)
            .current_group_count(2)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0);
        let state = ctx.state();
        let group_zero = state.virtual_group(GroupIndex(0)).expect("group 0");
        let group_one = state.virtual_group(GroupIndex(1)).expect("group 1");
        let track_zero = private_track(group_zero);
        let track_one = private_track(group_one);
        let app = AppState { context: ctx.clone() };
        let headers = HeaderMap::new();
        let tls_pubkey = NetworkTlsPubkey::new_unique();
        let identity = PeerIdentity::authenticated(tls_pubkey);

        let standby = Address::from([201; 32]);
        let inactive = Address::from([202; 32]);
        let spool = GroupIndex(0).spool_at(0);
        assert!(state.spool_for_node_in_group(group_zero, standby).is_none());
        join_next(&ctx, standby);
        assert!(state.apply_standby(state.epoch(), standby, spool));
        assert!(state.apply_standby(state.epoch(), inactive, spool));

        let own_group = check_share_token(
            &app,
            &track_zero,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
        );
        let other_group = check_share_token(
            &app,
            &track_one,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
        );
        let outside_active = check_share_token(
            &app,
            &track_zero,
            identity,
            Some(active_peer(inactive, tls_pubkey)),
            &headers,
        );

        assert!(own_group.is_ok());
        assert!(matches!(other_group, Err(RouteError::Forbidden(_))));
        assert!(matches!(outside_active, Err(RouteError::Forbidden(_))));

        // Leaving the active set closes access on the next request.
        assert!(state.apply_eviction(state.epoch().next(), standby));
        let after_eviction = check_share_token(
            &app,
            &track_zero,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
        );
        assert!(matches!(after_eviction, Err(RouteError::Forbidden(_))));
    }
}
