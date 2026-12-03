//! Private track access gate (`Authorization: Tapedrive <ReadAuth>`, direct mTLS fallback, and on-chain `Share` grants).

use axum::http::HeaderMap;

use tape_core::share::{is_path_covering, keyring_key_hash, unix_now};
use tape_core::spooler::GroupIndex;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::address::Address;
use tape_crypto::hash::hash;
use tape_protocol::Api;
use tape_protocol::api::{
    AUTHORIZATION_HEADER, AuthError, OBJECT_NAME_HEADER, decode_object_name,
    parse_authorization_header,
};
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store::error::Result as StoreResult;
use tape_store::ops::{ObjectMetadataOps, TapeOps, track_has_left};
use tape_store::types::{ShareKey, ShareRecord, TapeInfo};
use tape_store_api::Store;

use crate::context::NodeContext;
use crate::features::block::pending_tracks::PendingTracks;
use crate::features::http::auth::ActivePeer;
use crate::features::http::error::RouteError;
use crate::features::http::peer_identity::PeerIdentity;
use crate::features::http::state::AppState;

/// Refuse a private track's bytes unless the caller is allowed:
/// - public track (`!track.is_private()`)
/// - active peer/standby holding a spool in the track's group
/// - valid `Authorization: Tapedrive <base64(ReadAuth)>` whose signer is a tape
///   operator (`authority` or `delegate`) or holds an active, unexpired on-chain
///   `Share` grant covering `track`
/// - direct mTLS fallback (when no `Authorization: Tapedrive ...` header is sent)
///   whose TLS pubkey is a tape operator or holds an active `Share` grant covering `track`
///
/// Transport stake admission (`StakedPeer` / `local_access_threshold`) is checked
/// independently by the route handler on the mTLS connection, so a staked gateway or
/// staked node can forward an owner's or shared reader's `ReadAuth`.
///
/// Tracks that are already invalidated or have left their tape are refused for
/// all non-group callers.
pub fn check_private_access<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track_addr: Address,
    track: &CompressedTrack,
    identity: PeerIdentity,
    active_peer: Option<ActivePeer>,
    headers: &HeaderMap,
) -> Result<(), RouteError> {
    check_private_access_at(
        state,
        track_addr,
        track,
        identity,
        active_peer,
        headers,
        unix_now(),
    )
}

fn check_private_access_at<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    track_addr: Address,
    track: &CompressedTrack,
    identity: PeerIdentity,
    active_peer: Option<ActivePeer>,
    headers: &HeaderMap,
    now: i64,
) -> Result<(), RouteError> {
    if !track.is_private() {
        return Ok(());
    }

    if holds_group_spool(&state.context, track, active_peer) {
        return Ok(());
    }

    if track.is_invalidated() {
        return Err(RouteError::Forbidden("track has been invalidated".into()));
    }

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

    if track_has_left(Some(&tape), track) {
        return Err(RouteError::Forbidden(
            "track is no longer on this tape".into(),
        ));
    }

    let actor = match parse_read_auth_header(headers)? {
        Some(auth) => {
            auth.verify(track.tape, now)
                .map_err(|error| RouteError::Forbidden(error.reason().into()))?;
            auth.signer
        }
        None => {
            let caller = identity.pubkey().ok_or_else(|| {
                RouteError::Forbidden(
                    "private track requires ReadAuth or an mTLS identity".into(),
                )
            })?;
            Address::new(*caller.as_bytes())
        }
    };

    authorize_actor(state, &tape, track_addr, track, actor, headers, now)
}

fn parse_read_auth_header(
    headers: &HeaderMap,
) -> Result<Option<tape_protocol::api::ReadAuth>, RouteError> {
    let Some(value) = headers.get(AUTHORIZATION_HEADER) else {
        return Ok(None);
    };
    let raw = value
        .to_str()
        .map_err(|_| RouteError::Forbidden(AuthError::Malformed.reason().into()))?;
    parse_authorization_header(raw)
        .map_err(|error| RouteError::Forbidden(error.reason().into()))
}

fn authorize_actor<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: &TapeInfo,
    track_addr: Address,
    track: &CompressedTrack,
    actor: Address,
    headers: &HeaderMap,
    now: i64,
) -> Result<(), RouteError> {
    if tape.is_operator(NetworkTlsPubkey::new(*actor.as_bytes())) {
        return Ok(());
    }

    if matches!(
        track.key_kind_enum(),
        Some(KeyKind::Value | KeyKind::System) | None
    ) {
        return Err(RouteError::Forbidden(
            "track requires operator access".into(),
        ));
    }

    let header_name = match headers.get(OBJECT_NAME_HEADER) {
        Some(value) => {
            let encoded = value
                .to_str()
                .map_err(|_| RouteError::Forbidden(AuthError::Malformed.reason().into()))?;
            Some(
                decode_object_name(encoded)
                    .map_err(|error| RouteError::Forbidden(error.reason().into()))?,
            )
        }
        None => None,
    };

    let shares = state
        .context
        .pending
        .active_shares_for_tape_and_reader(
            state.context.store.as_ref(),
            track.tape,
            tape,
            actor,
            now,
        )
        .map_err(|error| RouteError::Internal(format!("list reader shares: {error}")))?;

    // Fast path: exact file share or active keyring track needs no metadata lookup.
    if share_covers_track(&shares, tape, track, None) {
        return Ok(());
    }

    // For `KeyKind::Name` folder shares, resolve the stored name automatically from
    // `ObjectMetadataCol` (or `PendingTracks`), falling back to `x-tape-object-name`
    // if metadata is absent. For `KeyKind::Chunk` folder shares, use `x-tape-object-name`.
    let resolved_name = if matches!(track.key_kind_enum(), Some(KeyKind::Name)) {
        lookup_track_object_name(
            state.context.store.as_ref(),
            state.context.pending.as_ref(),
            track_addr,
        )
        .map_err(|error| RouteError::Internal(format!("get object metadata: {error}")))?
    } else {
        None
    };

    let object_name = resolved_name.as_deref().or(header_name.as_deref());
    if share_covers_track(&shares, tape, track, object_name) {
        Ok(())
    } else {
        Err(RouteError::Forbidden("private track access denied".into()))
    }
}

/// Look up a `KeyKind::Name` track's stored object name from `ObjectMetadataCol`
/// or the in-memory `PendingTracks` overlay.
pub fn lookup_track_object_name<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    track_addr: Address,
) -> StoreResult<Option<Vec<u8>>> {
    if let Some(row) = store.get_object_metadata(track_addr)? {
        return Ok(Some(row.name));
    }
    Ok(pending.get_track_object(track_addr).map(|obj| obj.name))
}

/// Whether any active share in `shares` grants a third-party reader access to
/// `track` on `tape`. Callers must supply only active, unexpired shares
/// matching `(tape.id, tape.rewind_count)`.
pub fn share_covers_track(
    shares: &[(ShareKey, ShareRecord)],
    tape: &TapeInfo,
    track: &CompressedTrack,
    object_name: Option<&[u8]>,
) -> bool {
    match track.key_kind_enum() {
        Some(KeyKind::Share) => shares
            .iter()
            .any(|(key, _)| keyring_key_hash(key.key_hash, tape.encryption_index) == track.key_hash),
        Some(KeyKind::Name | KeyKind::Chunk) => {
            if shares.iter().any(|(key, _)| key.key_hash == track.key_hash) {
                return true;
            }
            let Some(name) = object_name else {
                return false;
            };
            if hash(name) != track.key_hash {
                return false;
            }
            shares
                .iter()
                .any(|(key, _)| is_path_covering(key.key_hash, name))
        }
        Some(KeyKind::Value | KeyKind::System) | None => false,
    }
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
    use axum::http::HeaderValue;
    use bytemuck::Zeroable;

    use tape_core::snapshot::replay::ReplayTrackObject;
    use tape_core::spooler::VirtualGroup;
    use tape_core::system::NodePreferences;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::{
        ContentType, EpochNumber, SlotNumber, StorageUnits, TapeNumber, TrackNumber,
    };
    use tape_crypto::Hash;
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::{Keypair, SecretKey, Signature};
    use tape_protocol::api::{
        READ_AUTH_MAX_TTL_SECS, ReadAuth, encode_object_name, format_authorization_header,
    };
    use tape_protocol::state::Joined;
    use tape_store::ops::{ObjectMetadataOps, ShareOps};
    use tape_store::types::ObjectMetadata;

    use super::*;
    use crate::harness::{NodeHarness, TestContext};

    const NOW: i64 = 1_800_000_000;

    fn keypair(seed: u8) -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([seed; 32]))
    }

    fn tls_key(kp: &Keypair) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new(kp.pubkey().to_bytes())
    }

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

    fn seed_tape(
        ctx: &TestContext,
        tape: Address,
        authority: Address,
        delegate: Address,
    ) -> TapeInfo {
        let info = TapeInfo {
            id: TapeNumber(1),
            flags: 0,
            end_epoch: EpochNumber(100),
            next_track_number: TrackNumber(5),
            tree_start: TrackNumber(0),
            authority,
            delegate,
            rewind_count: 0,
            encryption_index: 0,
        };
        ctx.store.put_tape(tape, info.clone()).expect("put tape");
        info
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

    fn headers_with(name: &'static str, value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(name, HeaderValue::from_str(value).expect("header"));
        headers
    }

    fn auth_headers(auth: &ReadAuth) -> HeaderMap {
        headers_with(AUTHORIZATION_HEADER, &format_authorization_header(auth))
    }

    // a voted active standby passes a private check with no auth for its group only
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
        let addr_zero = Address::new_unique();
        let addr_one = Address::new_unique();
        let app = AppState {
            context: ctx.clone(),
        };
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

        let own_group = check_private_access_at(
            &app,
            addr_zero,
            &track_zero,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
            NOW,
        );
        let other_group = check_private_access_at(
            &app,
            addr_one,
            &track_one,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
            NOW,
        );
        let outside_active = check_private_access_at(
            &app,
            addr_zero,
            &track_zero,
            identity,
            Some(active_peer(inactive, tls_pubkey)),
            &headers,
            NOW,
        );

        assert!(own_group.is_ok());
        assert!(matches!(other_group, Err(RouteError::Forbidden(_))));
        assert!(matches!(outside_active, Err(RouteError::Forbidden(_))));

        // Leaving the active set closes access on the next request.
        assert!(state.apply_eviction(state.epoch().next(), standby));
        let after_eviction = check_private_access_at(
            &app,
            addr_zero,
            &track_zero,
            identity,
            Some(active_peer(standby, tls_pubkey)),
            &headers,
            NOW,
        );
        assert!(matches!(after_eviction, Err(RouteError::Forbidden(_))));
    }

    // operator mTLS fallback and forwarded ReadAuth (including over arbitrary staked mTLS or anonymous)
    #[tokio::test]
    async fn direct_operator_mtls_and_read_auth() {
        let ctx = NodeHarness::builder()
            .nodes(25)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0);
        let app = AppState {
            context: ctx.clone(),
        };
        let authority = keypair(1);
        let delegate = keypair(2);
        let pending_delegate = keypair(5);
        let gateway = keypair(3);
        let stranger = keypair(4);

        let track_addr = Address::new_unique();
        let mut track = private_track(VirtualGroup(0));
        track.key_kind = KeyKind::Value as u8;
        seed_tape(
            &ctx,
            track.tape,
            authority.pubkey().address(),
            delegate.pubkey().address(),
        );
        let empty = HeaderMap::new();

        // Direct mTLS by authority or delegate allows even KeyKind::Value tracks.
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&authority)),
                None,
                &empty,
                NOW,
            )
            .is_ok()
        );
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&delegate)),
                None,
                &empty,
                NOW,
            )
            .is_ok()
        );

        // Stranger or anonymous without ReadAuth is refused.
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::anonymous(),
                None,
                &empty,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&stranger)),
                None,
                &empty,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Staked/arbitrary gateway mTLS carrying authority's or delegate's ReadAuth is allowed.
        let auth_by_authority = ReadAuth::issue(&authority, track.tape, NOW + 60);
        let headers = auth_headers(&auth_by_authority);
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &headers,
                NOW,
            )
            .is_ok()
        );
        // Bare client (no mTLS cert) carrying owner's ReadAuth is also allowed here
        // (stake threshold is enforced separately by the route handler).
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::anonymous(),
                None,
                &headers,
                NOW,
            )
            .is_ok()
        );

        let auth_by_delegate = ReadAuth::issue(&delegate, track.tape, NOW + 60);
        let delegate_headers = auth_headers(&auth_by_delegate);
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &delegate_headers,
                NOW,
            )
            .is_ok()
        );

        // Pending SetDelegate overlay is honored for ReadAuth.
        ctx.pending.apply_set_delegate(
            SlotNumber(7),
            track.tape,
            pending_delegate.pubkey().address(),
        );
        let pending_headers = auth_headers(&ReadAuth::issue(&pending_delegate, track.tape, NOW + 60));
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &pending_headers,
                NOW,
            )
            .is_ok()
        );
        // Previous delegate replaced by pending SetDelegate is refused.
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &delegate_headers,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Expired, too-far-ahead, wrong-tape, bad-signature, stranger-signed, and malformed ReadAuth are refused.
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &headers,
                NOW + 60,
            ),
            Err(RouteError::Forbidden(_))
        ));

        let too_far = auth_headers(&ReadAuth::issue(
            &authority,
            track.tape,
            NOW + READ_AUTH_MAX_TTL_SECS + 1,
        ));
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &too_far,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        let wrong_tape = auth_headers(&ReadAuth::issue(&authority, Address::new_unique(), NOW + 60));
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &wrong_tape,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        let mut tampered = auth_by_authority;
        let mut sig_bytes = tampered.signature.to_bytes();
        sig_bytes[0] ^= 0xff;
        tampered.signature = Signature::from_bytes(sig_bytes).expect("sig");
        let bad_sig = auth_headers(&tampered);
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&gateway)),
                None,
                &bad_sig,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        let bad_signer = auth_headers(&ReadAuth::issue(&stranger, track.tape, NOW + 60));
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&authority)),
                None,
                &bad_signer,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        let malformed = headers_with(AUTHORIZATION_HEADER, "Tapedrive not-valid-base64!");
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&authority)),
                None,
                &malformed,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Non-Tapedrive Authorization header (e.g. S3 SigV4) does not crash and falls back cleanly to mTLS.
        let sigv4 = headers_with(
            AUTHORIZATION_HEADER,
            "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abcd",
        );
        assert!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&authority)),
                None,
                &sigv4,
                NOW,
            )
            .is_ok()
        );
        assert!(matches!(
            check_private_access_at(
                &app,
                track_addr,
                &track,
                PeerIdentity::authenticated(tls_key(&stranger)),
                None,
                &sigv4,
                NOW,
            ),
            Err(RouteError::Forbidden(_))
        ));
    }

    // staked/arbitrary mTLS peer carrying Bob's ReadAuth, ObjectMetadataCol/PendingTracks resolution for KeyKind::Name, and x-tape-object-name for KeyKind::Chunk
    #[tokio::test]
    async fn share_grants_enforce_scope_kind_index_rewind_expiry_and_forwarded_read_auth() {
        let ctx = NodeHarness::builder()
            .nodes(25)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0);
        let app = AppState {
            context: ctx.clone(),
        };
        let authority = keypair(10);
        let reader_kp = keypair(11);
        let gateway_kp = keypair(12);
        let reader_addr = reader_kp.pubkey().address();
        let reader_id = PeerIdentity::authenticated(tls_key(&reader_kp));
        let gateway_id = PeerIdentity::authenticated(tls_key(&gateway_kp));

        let tape = Address::new_unique();
        let mut tape_info = seed_tape(&ctx, tape, authority.pubkey().address(), Address::default());
        tape_info.encryption_index = 2;
        tape_info.rewind_count = 1;
        ctx.store.put_tape(tape, tape_info).unwrap();

        let file_scope = hash(b"notes.txt");
        let folder_scope = hash(b"photos/");
        let share_record = ShareRecord {
            tape_number: TapeNumber(1),
            tape_rewind_count: 1,
            signer: authority.pubkey().address(),
            rent_payer: authority.pubkey().address(),
            expiry: NOW + 120,
        };
        ctx.store
            .put_share(ShareKey::new(tape, reader_addr, file_scope), share_record)
            .unwrap();
        // Put the folder share in pending (confirmed latency) to verify overlay support too.
        ctx.pending.apply_share_created(
            SlotNumber(5),
            ShareKey::new(tape, reader_addr, folder_scope),
            share_record,
        );

        let empty = HeaderMap::new();
        let bob_auth = ReadAuth::issue(&reader_kp, tape, NOW + 60);
        let bob_headers = auth_headers(&bob_auth);

        // Exact file share opens KeyKind::Name and KeyKind::Chunk without x-tape-object-name,
        // both via direct mTLS and via gateway mTLS forwarding Bob's ReadAuth.
        for kind in [KeyKind::Name, KeyKind::Chunk] {
            let track_addr = Address::new_unique();
            let mut track = private_track(VirtualGroup(0));
            track.tape = tape;
            track.key_kind = kind as u8;
            track.key_hash = file_scope;
            assert!(
                check_private_access_at(&app, track_addr, &track, reader_id, None, &empty, NOW)
                    .is_ok()
            );
            assert!(
                check_private_access_at(
                    &app,
                    track_addr,
                    &track,
                    gateway_id,
                    None,
                    &bob_headers,
                    NOW
                )
                .is_ok()
            );
        }

        // KeyKind::Name folder share resolves stored name from ObjectMetadataCol with ZERO x-tape-object-name header!
        let stored_photo_addr = Address::new_unique();
        let mut stored_photo = private_track(VirtualGroup(0));
        stored_photo.tape = tape;
        stored_photo.key_kind = KeyKind::Name as u8;
        stored_photo.key_hash = hash(b"photos/2026/a.jpg");
        ctx.store
            .put_object_metadata(
                stored_photo_addr,
                ObjectMetadata {
                    name: b"photos/2026/a.jpg".to_vec(),
                    content_type: ContentType::ImageJpeg,
                },
            )
            .unwrap();
        assert!(
            check_private_access_at(
                &app,
                stored_photo_addr,
                &stored_photo,
                gateway_id,
                None,
                &bob_headers,
                NOW
            )
            .is_ok()
        );
        assert!(
            check_private_access_at(
                &app,
                stored_photo_addr,
                &stored_photo,
                reader_id,
                None,
                &empty,
                NOW
            )
            .is_ok()
        );

        // KeyKind::Name folder share also resolves stored name from PendingTracks with ZERO x-tape-object-name header!
        let pending_photo_addr = Address::new_unique();
        let mut pending_photo = private_track(VirtualGroup(0));
        pending_photo.tape = tape;
        pending_photo.key_kind = KeyKind::Name as u8;
        pending_photo.key_hash = hash(b"photos/2026/b.jpg");
        ctx.pending.apply_register_with_object(
            SlotNumber(6),
            pending_photo_addr,
            pending_photo,
            BlobData::Inline(vec![1, 2, 3]),
            Some(ReplayTrackObject {
                name: b"photos/2026/b.jpg".to_vec(),
                content_type: ContentType::ImageJpeg,
                logical_size: StorageUnits::from_bytes(3),
            }),
            Some(NOW),
        );
        assert!(
            check_private_access_at(
                &app,
                pending_photo_addr,
                &pending_photo,
                gateway_id,
                None,
                &bob_headers,
                NOW
            )
            .is_ok()
        );

        // KeyKind::Chunk folder share opens when x-tape-object-name matches track.key_hash + folder prefix.
        let chunk_addr = Address::new_unique();
        let mut photo_chunk = private_track(VirtualGroup(0));
        photo_chunk.tape = tape;
        photo_chunk.key_kind = KeyKind::Chunk as u8;
        photo_chunk.key_hash = hash(b"photos/2026/a.jpg");
        let mut chunk_headers = bob_headers.clone();
        chunk_headers.insert(
            OBJECT_NAME_HEADER,
            HeaderValue::from_str(&encode_object_name(b"photos/2026/a.jpg")).unwrap(),
        );
        assert!(
            check_private_access_at(
                &app,
                chunk_addr,
                &photo_chunk,
                gateway_id,
                None,
                &chunk_headers,
                NOW
            )
            .is_ok()
        );

        // KeyKind::Chunk folder share refuses missing header, sibling prefix, or mismatched name.
        assert!(matches!(
            check_private_access_at(
                &app,
                chunk_addr,
                &photo_chunk,
                gateway_id,
                None,
                &bob_headers,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));
        let mut sibling_chunk = photo_chunk;
        sibling_chunk.key_hash = hash(b"photos2/a.jpg");
        let mut sibling_headers = bob_headers.clone();
        sibling_headers.insert(
            OBJECT_NAME_HEADER,
            HeaderValue::from_str(&encode_object_name(b"photos2/a.jpg")).unwrap(),
        );
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &sibling_chunk,
                gateway_id,
                None,
                &sibling_headers,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &sibling_chunk,
                gateway_id,
                None,
                &chunk_headers,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));

        // KeyKind::Share keyring allowed ONLY at current tape.encryption_index (2).
        let keyring_addr = Address::new_unique();
        let mut keyring_curr = private_track(VirtualGroup(0));
        keyring_curr.tape = tape;
        keyring_curr.key_kind = KeyKind::Share as u8;
        keyring_curr.key_hash = keyring_key_hash(folder_scope, 2);
        assert!(
            check_private_access_at(
                &app,
                keyring_addr,
                &keyring_curr,
                gateway_id,
                None,
                &bob_headers,
                NOW
            )
            .is_ok()
        );

        // Stale (v=1) and future/staged (v=3) keyrings are refused.
        for bad_version in [1u16, 3u16] {
            let mut bad_keyring = keyring_curr;
            bad_keyring.key_hash = keyring_key_hash(folder_scope, bad_version);
            assert!(matches!(
                check_private_access_at(
                    &app,
                    Address::new_unique(),
                    &bad_keyring,
                    reader_id,
                    None,
                    &empty,
                    NOW
                ),
                Err(RouteError::Forbidden(_))
            ));
        }

        // Child-folder keyring is refused even when parent folder is shared.
        let mut child_keyring = keyring_curr;
        child_keyring.key_hash = keyring_key_hash(hash(b"photos/sub/"), 2);
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &child_keyring,
                reader_id,
                None,
                &empty,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));

        // KeyKind::Value and KeyKind::System are always refused for third-party shares.
        for kind in [KeyKind::Value, KeyKind::System] {
            let mut track = private_track(VirtualGroup(0));
            track.tape = tape;
            track.key_kind = kind as u8;
            track.key_hash = file_scope;
            assert!(matches!(
                check_private_access_at(
                    &app,
                    Address::new_unique(),
                    &track,
                    reader_id,
                    None,
                    &empty,
                    NOW
                ),
                Err(RouteError::Forbidden(_))
            ));
        }

        // Expired share (at exact expiry second) is refused.
        let exact_addr = Address::new_unique();
        let mut exact_file = private_track(VirtualGroup(0));
        exact_file.tape = tape;
        exact_file.key_hash = file_scope;
        assert!(matches!(
            check_private_access_at(
                &app,
                exact_addr,
                &exact_file,
                reader_id,
                None,
                &empty,
                NOW + 120
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Wrong tape_rewind_count or tape_number is refused.
        ctx.store
            .put_share(
                ShareKey::new(tape, reader_addr, file_scope),
                ShareRecord {
                    tape_rewind_count: 0,
                    ..share_record
                },
            )
            .unwrap();
        assert!(matches!(
            check_private_access_at(&app, exact_addr, &exact_file, reader_id, None, &empty, NOW),
            Err(RouteError::Forbidden(_))
        ));
        ctx.store
            .put_share(
                ShareKey::new(tape, reader_addr, file_scope),
                ShareRecord {
                    tape_number: TapeNumber(99),
                    ..share_record
                },
            )
            .unwrap();
        assert!(matches!(
            check_private_access_at(&app, exact_addr, &exact_file, reader_id, None, &empty, NOW),
            Err(RouteError::Forbidden(_))
        ));
    }

    #[tokio::test]
    async fn rejects_invalidated_and_left_private_tracks() {
        let ctx = NodeHarness::builder()
            .nodes(25)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0);
        let app = AppState {
            context: ctx.clone(),
        };
        let authority = keypair(20);
        let authority_id = PeerIdentity::authenticated(tls_key(&authority));
        let empty = HeaderMap::new();

        let tape = Address::new_unique();
        let mut info = seed_tape(&ctx, tape, authority.pubkey().address(), Address::default());
        info.tree_start = TrackNumber(3);
        ctx.store.put_tape(tape, info).unwrap();

        let mut invalidated = private_track(VirtualGroup(0));
        invalidated.tape = tape;
        invalidated.track_number = TrackNumber(4);
        invalidated.state = TrackState::Invalidated as u8;
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &invalidated,
                authority_id,
                None,
                &empty,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Rewound track (track_number < tree_start) is rejected even for direct operator mTLS.
        let mut rewound = private_track(VirtualGroup(0));
        rewound.tape = tape;
        rewound.track_number = TrackNumber(2);
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &rewound,
                authority_id,
                None,
                &empty,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));

        // Track from a previous tape_number at the same address is rejected.
        let mut old_tape_num = private_track(VirtualGroup(0));
        old_tape_num.tape = tape;
        old_tape_num.tape_number = TapeNumber(99);
        old_tape_num.track_number = TrackNumber(4);
        assert!(matches!(
            check_private_access_at(
                &app,
                Address::new_unique(),
                &old_tape_num,
                authority_id,
                None,
                &empty,
                NOW
            ),
            Err(RouteError::Forbidden(_))
        ));
    }
}
