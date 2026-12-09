//! On-chain share listing endpoints (`GET /v1/tapes/{tape_id}/shares` and `GET /v1/readers/{reader_id}/shares`)

use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;

use tape_core::types::unix_now;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_protocol::api::{BINARY_CONTENT, ListSharesResponse, ShareListItem};
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store::error::Result as StoreResult;
use tape_store::types::{ShareKey, ShareRecord};
use tape_store_api::Store;

use crate::features::ingest::pending_tracks::PendingTracks;
use crate::features::http::auth::{local_access_threshold, MaybeStakedPeer};
use crate::features::http::error::RouteError;
use crate::features::http::handlers::track::parse_tape;
use crate::features::http::state::AppState;

/// Convert one stored/pending share entry into its wire representation.
pub fn share_list_item(key: ShareKey, record: ShareRecord) -> ShareListItem {
    ShareListItem {
        tape: key.tape,
        tape_number: record.tape_number,
        tape_rewind_count: record.tape_rewind_count,
        reader: key.reader,
        key_hash: key.key_hash,
        signer: record.signer,
        rent_payer: record.rent_payer,
        expiry: record.expiry,
    }
}

/// Active, unexpired share items for `tape`, merging `store` and `pending`.
pub fn active_share_items_by_tape<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    now: i64,
) -> StoreResult<Vec<ShareListItem>> {
    let shares = pending.active_shares_by_tape(store, tape, now)?;
    Ok(shares
        .into_iter()
        .map(|(key, record)| share_list_item(key, record))
        .collect())
}

/// Active, unexpired share items granted to `reader`, merging `store` and `pending`.
pub fn active_share_items_by_reader<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    reader: Address,
    now: i64,
) -> StoreResult<Vec<ShareListItem>> {
    let shares = pending.active_shares_by_reader(store, reader, now)?;
    Ok(shares
        .into_iter()
        .map(|(key, record)| share_list_item(key, record))
        .collect())
}

pub async fn list_shares_by_tape<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(tape_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let tape = parse_tape(&tape_id)?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let shares = active_share_items_by_tape(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        tape,
        unix_now(),
    )
    .map_err(|error| RouteError::Internal(error.to_string()))?;

    let body = wincode::serialize(&ListSharesResponse { shares })
        .map_err(|error| RouteError::Internal(format!("serialize list shares response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn list_shares_by_reader<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(reader_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let reader: Address = reader_id
        .parse()
        .map_err(|error| RouteError::BadRequest(format!("invalid reader id: {error}")))?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let shares = active_share_items_by_reader(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        reader,
        unix_now(),
    )
    .map_err(|error| RouteError::Internal(error.to_string()))?;

    let body = wincode::serialize(&ListSharesResponse { shares })
        .map_err(|error| RouteError::Internal(format!("serialize list shares response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use bytemuck::Zeroable;
    use tape_core::types::coin::TAPE;
    use tape_core::types::{EpochNumber, SlotNumber, TapeNumber, TrackNumber};
    use tape_crypto::Hash;
    use tape_peer_manager::PeerNode;
    use tape_store::ops::{ShareOps, TapeOps};
    use tape_store::types::TapeInfo;

    use super::*;
    use crate::harness::{NodeHarness, TestContext};

    async fn test_context() -> TestContext {
        NodeHarness::builder()
            .nodes(25)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0)
    }

    fn set_access_threshold(ctx: &TestContext) {
        let mut preferences = tape_core::system::NodePreferences::zeroed();
        preferences.access_threshold = TAPE(1);
        ctx.peer_manager.add_peer(PeerNode {
            node: ctx.node_address(),
            vote_authority: Address::default(),
            tls_pubkey: Zeroable::zeroed(),
            network_address: Zeroable::zeroed(),
            name: Zeroable::zeroed(),
            preferences,
            stake: TAPE(0),
        });
    }

    fn tape_row(id: u64, rewind_count: u64) -> TapeInfo {
        TapeInfo {
            id: TapeNumber(id),
            flags: 0,
            end_epoch: EpochNumber(100),
            next_track_number: TrackNumber(1),
            tree_start: TrackNumber(0),
            authority: Address::default(),
            delegate: Address::default(),
            rewind_count,
            encryption_index: 0,
        }
    }

    async fn decode_shares(response: impl IntoResponse) -> ListSharesResponse {
        let resp = response.into_response();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        wincode::deserialize(&bytes).expect("decode list shares")
    }

    // Lists active shares filtered by tape and by reader.
    #[tokio::test]
    async fn lists_active_shares() {
        let ctx = test_context().await;
        let app = AppState { context: ctx.clone() };
        let now = unix_now();
        let tape_a = Address::new_unique();
        let tape_b = Address::new_unique();
        let alice = Address::new_unique();
        let bob = Address::new_unique();
        let signer = Address::new_unique();
        let rent_payer = Address::new_unique();

        ctx.store.put_tape(tape_a, tape_row(1, 0)).unwrap();
        ctx.pending.apply_reserve(SlotNumber(10), tape_b, tape_row(2, 0));

        let active_a = ShareKey::new(tape_a, alice, Hash::from([1u8; 32]));
        let expired_a = ShareKey::new(tape_a, alice, Hash::from([2u8; 32]));
        let stale_gen_a = ShareKey::new(tape_a, bob, Hash::from([3u8; 32]));
        let pending_a_bob = ShareKey::new(tape_a, bob, Hash::from([4u8; 32]));
        let pending_b_alice = ShareKey::new(tape_b, alice, Hash::from([5u8; 32]));

        let base_a = ShareRecord {
            tape_number: TapeNumber(1),
            tape_rewind_count: 0,
            signer,
            rent_payer,
            expiry: now + 3600,
        };
        let base_b = ShareRecord {
            tape_number: TapeNumber(2),
            tape_rewind_count: 0,
            signer,
            rent_payer,
            expiry: now + 3600,
        };

        ctx.store.put_share(active_a, base_a).unwrap();
        ctx.store
            .put_share(expired_a, ShareRecord { expiry: now - 1, ..base_a })
            .unwrap();
        ctx.store
            .put_share(stale_gen_a, ShareRecord { tape_rewind_count: 1, ..base_a })
            .unwrap();
        ctx.pending
            .apply_share_created(SlotNumber(11), pending_a_bob, base_a);
        ctx.pending
            .apply_share_created(SlotNumber(11), pending_b_alice, base_b);

        let by_tape = decode_shares(
            list_shares_by_tape(
                State(app.clone()),
                MaybeStakedPeer(None),
                Path(tape_a.to_string()),
            )
            .await
            .expect("list by tape"),
        )
        .await;
        assert_eq!(by_tape.shares.len(), 2);
        assert!(by_tape.shares.contains(&share_list_item(active_a, base_a)));
        assert!(by_tape.shares.contains(&share_list_item(pending_a_bob, base_a)));

        let by_alice = decode_shares(
            list_shares_by_reader(
                State(app.clone()),
                MaybeStakedPeer(None),
                Path(alice.to_string()),
            )
            .await
            .expect("list by reader"),
        )
        .await;
        assert_eq!(by_alice.shares.len(), 2);
        assert!(by_alice.shares.contains(&share_list_item(active_a, base_a)));
        assert!(by_alice.shares.contains(&share_list_item(pending_b_alice, base_b)));

        // Unknown tape returns empty list (200 OK).
        let empty = decode_shares(
            list_shares_by_tape(
                State(app.clone()),
                MaybeStakedPeer(None),
                Path(Address::new_unique().to_string()),
            )
            .await
            .expect("unknown tape"),
        )
        .await;
        assert!(empty.shares.is_empty());

        // Invalid path params return 400.
        assert!(matches!(
            list_shares_by_tape(State(app.clone()), MaybeStakedPeer(None), Path("bad".into())).await,
            Err(RouteError::BadRequest(_))
        ));
        assert!(matches!(
            list_shares_by_reader(State(app.clone()), MaybeStakedPeer(None), Path("bad".into())).await,
            Err(RouteError::BadRequest(_))
        ));

        // Positive access threshold rejects anonymous callers.
        set_access_threshold(&ctx);
        assert!(matches!(
            list_shares_by_tape(
                State(app.clone()),
                MaybeStakedPeer(None),
                Path(tape_a.to_string()),
            )
            .await,
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            list_shares_by_reader(State(app), MaybeStakedPeer(None), Path(alice.to_string())).await,
            Err(RouteError::Forbidden(_))
        ));
    }
}
