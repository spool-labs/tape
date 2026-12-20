use std::fmt::Display;

use axum::body::Bytes;
use axum::extract::{FromRequest, Path, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::erasure::{slice_root_from_sidecar, slice_sidecar, SLICE_TREE_HEIGHT};
use tape_core::spooler::GroupFold;
use tape_core::track::data::BlobData;
use tape_core::types::SpoolIndex;
use tape_crypto::address::Address;
use tape_crypto::merkle::verify_proof_hash;
use tape_protocol::Api;
use tape_protocol::api::{BINARY_CONTENT, SliceBody, encode_slice_window};
use tape_store::ops::{track_has_left, ObjectInfoOps, SliceOps, SpoolOps, TapeOps, TrackDataOps};
use tape_store::types::slice::fuse;
use tape_store::types::ObjectInfo;
use tracing::{debug, trace};

use crate::features::blacklist::refuses_object;
use crate::features::block::{is_stored_track_certifiable, min_certifiable_epoch};
use crate::features::http::auth::{
    local_access_threshold, ActivePeer, MaybeActivePeer, MaybeStakedPeer, StakedPeer,
};
use crate::features::http::error::RouteError;
use crate::features::http::handlers::track::{parse_track, resolve_track};
use crate::features::http::privacy::check_private_access;
use crate::features::http::peer_identity::PeerIdentity;
use crate::features::http::state::{AppState, current_epoch};

pub async fn get_slice<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    MaybeActivePeer(active_peer): MaybeActivePeer,
    identity: PeerIdentity,
    Path((track_id, spool_id)): Path<(String, SpoolIndex)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, RouteError> {
    trace!(track_id = %track_id, spool_id = %spool_id, "http get_slice start");

    let caller = SliceCaller {
        staked_peer,
        active_peer,
        identity,
    };
    let track_key = check_slice_read(&state, caller, &track_id, spool_id, &headers)?;

    let data = state
        .context
        .store
        .get_slice(spool_id, track_key)
        .map_err(store_error)?
        .ok_or(RouteError::NotFound)?;

    state.context.metrics.add_downloaded(data.len() as u64);

    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, BINARY_CONTENT)],
        data,
    ))
}

/// Serve part of a slice with its sidecar, so a reader can check the part alone
pub async fn get_slice_window<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    MaybeActivePeer(active_peer): MaybeActivePeer,
    identity: PeerIdentity,
    Path((track_id, spool_id, offset, len)): Path<(String, SpoolIndex, u64, u64)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, RouteError> {
    if len == 0 || len > MAX_SLICE_WINDOW_BYTES {
        return Err(RouteError::BadRequest("slice window length out of bounds".into()));
    }
    let (offset, len) = match (usize::try_from(offset), usize::try_from(len)) {
        (Ok(offset), Ok(len)) => (offset, len),
        _ => return Err(RouteError::BadRequest("slice window out of bounds".into())),
    };

    let caller = SliceCaller {
        staked_peer,
        active_peer,
        identity,
    };
    let track_key = check_slice_read(&state, caller, &track_id, spool_id, &headers)?;

    let (sidecar, data) = state
        .context
        .store
        .slice_window(spool_id, track_key, offset, len)
        .map_err(store_error)?
        .ok_or(RouteError::NotFound)?;

    state.context.metrics.add_downloaded(data.len() as u64);

    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, BINARY_CONTENT)],
        encode_slice_window(&sidecar, &data),
    ))
}

/// A window request may ask for at most this many bytes of a slice
const MAX_SLICE_WINDOW_BYTES: u64 = 64 * 1024 * 1024;

/// Who is asking for a slice, as the request extractors saw it
struct SliceCaller {
    staked_peer: Option<StakedPeer>,
    active_peer: Option<ActivePeer>,
    identity: PeerIdentity,
}

/// Check a slice read against staking, spool ownership, the blacklist and private access
fn check_slice_read<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    caller: SliceCaller,
    track_id: &str,
    spool_id: SpoolIndex,
    headers: &HeaderMap,
) -> Result<Address, RouteError> {
    if local_access_threshold(state).0 > 0 && caller.staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let track_key = parse_track(track_id)?;

    state
        .context
        .store
        .get_spool_state(spool_id)
        .map_err(store_error)?
        .ok_or(RouteError::NotResponsible)?;

    // Resolve through pending so a freshly written slice serves at confirmed
    // latency instead of waiting for finalization; the blacklist check below only
    // needs the tape, which pending state carries.
    let track = resolve_track(state, track_key)?
        .ok_or(RouteError::NotFound)?;

    if refuses_object(
        state.context.store.as_ref(),
        &state.context.blacklist,
        state.context.node_address(),
        state.context.state().epoch(),
        track_key,
        track.tape,
    )
    .map_err(store_error)?
    {
        return Err(RouteError::BlacklistedObject);
    }

    check_private_access(state, track_key, &track, caller.identity, caller.active_peer, headers)?;
    Ok(track_key)
}

pub async fn put_slice<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path((track_id, spool_id)): Path<(String, SpoolIndex)>,
    request: Request,
) -> Result<impl IntoResponse, RouteError> {
    trace!(track_id = %track_id, spool_id = %spool_id, "http put_slice start");

    let track_key = parse_track(&track_id)?;
    let protocol_state = state.context.state();
    let epoch = protocol_state.epoch();
    if epoch.is_zero() {
        let _ = current_epoch(&state)?;
    }

    // Everything the path settles runs before the body is read, so a slice for
    // an unknown, blacklisted or raw track never costs its upload.
    let track = resolve_track(&state, track_key)?
        .ok_or(RouteError::NotFound)?;

    if refuses_object(
        state.context.store.as_ref(),
        &state.context.blacklist,
        state.context.node_address(),
        epoch,
        track_key,
        track.tape,
    )
    .map_err(store_error)?
    {
        return Err(RouteError::BlacklistedObject);
    }

    if !track.is_coded() {
        return Err(RouteError::BadRequest("raw tracks do not accept slices".into()));
    }

    let track_data = match state.context.pending.track_data(track_key) {
        Some(data) => data,
        None => state
            .context
            .store
            .get_track_data(track_key)
            .map_err(store_error)?
            .ok_or(RouteError::NotFound)?,
    };
    let BlobData::Coded(blob) = track_data else {
        return Err(RouteError::BadRequest("track data is not blob metadata".into()));
    };

    // Check ownership against state.current ONLY so previous-epoch nodes stop
    // accepting uploads immediately on AdvanceEpoch.
    let leaf_pos = track
        .group
        .position_of(spool_id)
        .ok_or_else(|| RouteError::BadRequest("spool outside the track's group".into()))?;
    let fold = GroupFold::new(protocol_state.current.epoch.total_groups)
        .ok_or(RouteError::NotResponsible)?;
    let live_group = fold.live_group(track.group);
    let is_current_owner = protocol_state
        .current
        .groups()
        .iter()
        .find(|g| g.id == live_group)
        .and_then(|g| g.spools.get(leaf_pos))
        .is_some_and(|s| s.node == state.context.node_address());
    if !is_current_owner {
        return Err(RouteError::NotResponsible);
    }

    // Check already-held slices before window lockout so retries stay idempotent,
    // signing a receipt only while the track is still certifiable in this epoch.
    if state
        .context
        .store
        .has_slice(spool_id, track_key)
        .map_err(store_error)?
    {
        if is_track_certifiable_in_epoch(&state, epoch, track_key, &track)? {
            state.context.blocks.record_local_slice(
                &protocol_state,
                epoch,
                track_key,
                track.group,
                leaf_pos,
                track.value_hash,
            );
        }
        return Ok(StatusCode::OK);
    }

    // Enforce upload window and terminal-track lockout before reading the body.
    if is_upload_window_expired(&state, epoch, track_key, &track)? {
        return Err(RouteError::UploadWindowExpired);
    }

    // Read under the route's body limit, as a `Bytes` extractor would.
    let body = Bytes::from_request(request, &state)
        .await
        .map_err(RouteError::Body)?;
    trace!(track_id = %track_id, payload_bytes = body.len(), "http put_slice body read");
    let payload = SliceBody::parse(&body)
        .map_err(|error| RouteError::BadRequest(format!("slice payload: {error}")))?;

    if payload.merkle_proof.len() != SLICE_TREE_HEIGHT {
        return Err(RouteError::BadRequest("invalid merkle proof".into()));
    }

    // The registered leaf is already on hand, so settle the claim with a 32 byte
    // compare before hashing the slice to check the claim is honest.
    if payload.leaf_hash != blob.leaves[leaf_pos] {
        return Err(RouteError::BadRequest("leaf hash mismatch".into()));
    }

    // One hash of the slice serves both jobs: the root that settles the claim,
    // and the sidecar the store keeps so a windowed read answers off one window.
    let data = payload.data;
    let data_len = data.len() as u64;
    let sidecar = slice_sidecar(&data);
    let root = sidecar.as_deref().map(slice_root_from_sidecar);
    let value = fuse(&data, sidecar.as_deref());
    let Some(root) = root else {
        return Err(RouteError::BadRequest("slice exceeds sub-leaf tree capacity".into()));
    };
    if root != payload.leaf_hash {
        return Err(RouteError::BadRequest("leaf hash mismatch".into()));
    }

    if !verify_proof_hash(
        root,
        &blob.commitment,
        &payload.merkle_proof,
        leaf_pos as u64,
        SLICE_TREE_HEIGHT,
    ) {
        return Err(RouteError::BadRequest("invalid merkle proof".into()));
    }

    state
        .context
        .store
        .put_fused_slice_wait(spool_id, track_key, value)
        .await
        .map_err(store_error)?;
    state.context.metrics.add_uploaded(data_len);
    if is_track_certifiable_in_epoch(&state, epoch, track_key, &track)? {
        state.context.blocks.record_local_slice(
            &protocol_state,
            epoch,
            track_key,
            track.group,
            leaf_pos,
            track.value_hash,
        );
    }

    debug!(track_id = %track_id, spool_id = %spool_id, "http put_slice success");

    Ok(StatusCode::OK)
}

fn is_tape_live<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    current_epoch: tape_core::types::EpochNumber,
    track: &tape_core::track::types::CompressedTrack,
) -> Result<bool, RouteError> {
    let tape = state
        .context
        .store
        .get_tape(track.tape)
        .map_err(store_error)?;
    Ok(!track_has_left(tape.as_ref(), track)
        && tape.is_some_and(|info| info.end_epoch > current_epoch))
}

fn is_track_certifiable_in_epoch<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    current_epoch: tape_core::types::EpochNumber,
    track_key: Address,
    track: &tape_core::track::types::CompressedTrack,
) -> Result<bool, RouteError> {
    if !track.is_coded() || !track.is_registered() {
        return Ok(false);
    }

    if state
        .context
        .store
        .has_object_info(track_key)
        .map_err(store_error)?
    {
        return is_stored_track_certifiable(
            state.context.store.as_ref(),
            track_key,
            track,
            current_epoch,
        )
        .map_err(store_error);
    }

    Ok(state.context.pending.apply_to_track(track_key, None).is_some())
}

fn is_upload_window_expired<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    current_epoch: tape_core::types::EpochNumber,
    track_key: Address,
    track: &tape_core::track::types::CompressedTrack,
) -> Result<bool, RouteError> {
    match state
        .context
        .store
        .get_object_info(track_key)
        .map_err(store_error)?
    {
        Some(ObjectInfo::Valid {
            registered_epoch,
            certified_epoch: None,
            ..
        }) => Ok(registered_epoch < min_certifiable_epoch(current_epoch)
            || !is_tape_live(state, current_epoch, track)?),
        // Allow straggler uploads and epoch-change retries on live tapes;
        // receipt signing is skipped once certified.
        Some(ObjectInfo::Valid {
            certified_epoch: Some(_),
            ..
        }) => Ok(!is_tape_live(state, current_epoch, track)?),
        Some(ObjectInfo::Deleted { .. }) | Some(ObjectInfo::Invalid { .. }) => Ok(true),
        Some(ObjectInfo::System { .. } | ObjectInfo::Blacklisted) | None => Ok(false),
    }
}

fn store_error(error: impl Display) -> RouteError {
    RouteError::Internal(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Poll;

    use axum::body::{to_bytes, Body};
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use bytemuck::Zeroable;
    use futures::stream::poll_fn;

    use tape_api::program::tapedrive::{snapshot_tape_pda, TrackAddress};
    use tape_core::erasure::{slice_root, MAX_GROUP_SIZE, SLICE_TREE_HEIGHT};
    use tape_recover::state::SpoolState;
    use tape_snapshot::snapshot_chunk_key;
    use tape_core::spooler::VirtualGroup;
    use tape_core::tape::{snapshot_tape_number, TapeFlags};
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::BlobData;
    use tape_core::system::BlacklistEntry;
    use tape_core::track::types::{
        CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind,
    };
    use tape_core::types::coin::TAPE;
    use tape_core::types::{
        ChunkNumber, EpochNumber, SlotNumber, StorageUnits, StripeCount, TapeNumber,
        TrackNumber,
    };
    use tape_core::types::unix_now;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_crypto::ed25519::{Keypair, SecretKey};
    use tape_crypto::Hash;
    use tape_crypto::hash::hash;
    use tape_crypto::merkle::{create_proof_from_leaf_hashes, root_from_leaf_hashes};
    use tape_protocol::api::{
        AUTHORIZATION_HEADER, OBJECT_NAME_HEADER, ReadAuth, SlicePayload, encode_object_name,
        format_authorization_header,
    };
    use tape_store::ops::{MetaOps, ObjectInfoOps, ShareOps, SpoolOps, TapeOps, TrackDataOps, TrackOps};
    use tape_store::types::{
        ObjectInfo, ShareKey, ShareRecord, SystemObjectKind, TapeInfo,
    };

    use super::*;
    use crate::features::assignment::submit::owned_current_group_spools;
    use crate::features::blacklist::tests::seed_entry;
    use crate::features::http::state::AppState;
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

    fn seed_projected_snapshot_track(ctx: &TestContext) -> (Address, SpoolIndex, Vec<u8>) {
        let epoch = EpochNumber(5);

        let group = VirtualGroup(2);
        let track_number = TrackNumber(9);
        let owned_spool = group.spool_at(5);
        let slice_bytes = vec![0xAB; 96];

        let leaves = [Hash::from([0x44; 32]); MAX_GROUP_SIZE];
        let commitment = root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves);
        let blob = BlobEncoding {
            size: StorageUnits::from_bytes(1_537),
            commitment,
            stripe_size: StorageUnits::from_bytes(512),
            stripe_count: StripeCount(4),
            leaves,
        };

        let (snapshot_tape, _) = snapshot_tape_pda(epoch);

        ctx.store
            .put_tape(
                snapshot_tape,
                TapeInfo {
                    id: snapshot_tape_number(epoch),
                    flags: TapeFlags::SYSTEM,
                    end_epoch: EpochNumber(u64::MAX),
                    next_track_number: TrackNumber(track_number.0 + 1),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("seed snapshot tape");

        let track = CompressedTrack {
            tape: snapshot_tape,
            tape_number: TapeNumber(1),
            key_hash: snapshot_chunk_key(epoch, group, ChunkNumber(0)),
            track_number,
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: blob.size,
            group,
            value_hash: blob.get_hash(),
        };
        let track_address = track.address();

        ctx.store
            .put_track(track_address, track)
            .expect("seed track");

        ctx.store
            .put_track_data(track_address, BlobData::Coded(blob))
            .expect("seed track data");

        ctx.store
            .put_object_info(
                track_address,
                ObjectInfo::System {
                    kind: SystemObjectKind::Snapshot {
                        epoch,
                    },
                    track_address,
                    registered_epoch: epoch,
                    certified_epoch: Some(epoch),
                    slot: SlotNumber(epoch.0),
                },
            )
            .expect("seed object info");
        ctx.store
            .put_slice(owned_spool, track_address, slice_bytes.clone())
            .expect("seed slice");
        ctx.store
            .put_spool_states(&[(owned_spool, SpoolState::new_scanning())])
            .expect("set spool row");

        (track_address, owned_spool, slice_bytes)
    }


    const PRIVATE_SLICE: &[u8] = &[0xCD; 96];
    const FOLDER: &[u8] = b"photos/";
    const FOLDER_FILE: &[u8] = b"photos/a.jpg";

    fn signing_key() -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([0x31; 32]))
    }

    fn reader_identity() -> NetworkTlsPubkey {
        NetworkTlsPubkey::new([0x5B; 32])
    }

    fn staked_caller(ctx: &TestContext) -> MaybeStakedPeer {
        MaybeStakedPeer(Some(crate::features::http::auth::StakedPeer {
            node: ctx.node_address(),
            tls_pubkey: ctx.tls_pubkey(),
            stake: TAPE(1),
        }))
    }

    fn seed_private_track(ctx: &TestContext, authority: Address) -> (Address, SpoolIndex, Address, Hash) {
        let key_hash = Hash::from([0x6C; 32]);
        let (track_address, owned_spool, tape) =
            seed_private_keyed(ctx, authority, KeyKind::Name, key_hash);

        (track_address, owned_spool, tape, key_hash)
    }

    fn seed_private_keyed(
        ctx: &TestContext,
        authority: Address,
        key_kind: KeyKind,
        key_hash: Hash,
    ) -> (Address, SpoolIndex, Address) {
        let group = VirtualGroup(2);
        let track_number = TrackNumber(3);
        let owned_spool = group.spool_at(4);
        let tape = Address::new_unique();

        ctx.store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(11),
                    flags: 0,
                    end_epoch: EpochNumber(u64::MAX),
                    next_track_number: TrackNumber(track_number.0 + 1),
                    tree_start: TrackNumber(0),
                    authority,
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("seed tape");

        let leaves = [Hash::from([0x44; 32]); MAX_GROUP_SIZE];
        let commitment = root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves);
        let blob = BlobEncoding {
            size: StorageUnits::from_bytes(1_537),
            commitment,
            stripe_size: StorageUnits::from_bytes(512),
            stripe_count: StripeCount(4),
            leaves,
        };

        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(11),
            key_hash,
            track_number,
            key_kind: key_kind as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::PRIVATE as u8,
            reserved: [0; 4],
            size: blob.size,
            group,
            value_hash: blob.get_hash(),
        };
        let track_address = track.address();

        ctx.store
            .put_track(track_address, track)
            .expect("seed track");
        ctx.store
            .put_track_data(track_address, BlobData::Coded(blob))
            .expect("seed track data");
        ctx.store
            .put_slice(owned_spool, track_address, PRIVATE_SLICE.to_vec())
            .expect("seed slice");
        ctx.store
            .put_spool_states(&[(owned_spool, SpoolState::new_scanning())])
            .expect("set spool row");

        (track_address, owned_spool, tape)
    }

    fn reader_address() -> Address {
        Address::new(*reader_identity().as_bytes())
    }

    fn seed_share(
        ctx: &TestContext,
        tape: Address,
        reader: Address,
        key_hash: Hash,
        signer: Address,
        expiry: i64,
    ) {
        ctx.store
            .put_share(
                ShareKey::new(tape, reader, key_hash),
                ShareRecord {
                    tape_number: TapeNumber(11),
                    tape_rewind_count: 0,
                    signer,
                    rent_payer: signer,
                    expiry,
                },
            )
            .expect("seed share");
    }

    fn named_headers(name: &[u8]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            OBJECT_NAME_HEADER,
            encode_object_name(name).parse().expect("header value"),
        );

        headers
    }

    fn read_auth_headers(auth: &ReadAuth) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION_HEADER,
            format_authorization_header(auth)
                .parse()
                .expect("header value"),
        );

        headers
    }

    async fn private_read(
        ctx: &TestContext,
        track_address: Address,
        spool: SpoolIndex,
        identity: PeerIdentity,
        headers: HeaderMap,
    ) -> Result<axum::response::Response, RouteError> {
        get_slice(
            State(AppState {
                context: ctx.clone(),
            }),
            staked_caller(ctx),
            MaybeActivePeer(None),
            identity,
            Path((track_address.to_string(), spool)),
            headers,
        )
        .await
        .map(IntoResponse::into_response)
    }

    /// Read a private track with the given `key_kind` and `key_hash` as a reader with a share for the folder
    async fn folder_read(
        key_kind: KeyKind,
        key_hash: Hash,
        name: Option<&[u8]>,
    ) -> Result<Response, RouteError> {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape) =
            seed_private_keyed(&ctx, signer.pubkey().address(), key_kind, key_hash);
        seed_share(
            &ctx,
            tape,
            reader_address(),
            hash(FOLDER),
            signer.pubkey().address(),
            unix_now() + 3_600,
        );
        let headers = match name {
            Some(name) => named_headers(name),
            None => HeaderMap::new(),
        };

        private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            headers,
        )
        .await
    }

    // a private track is refused when the caller has no share grant or operator auth
    #[tokio::test]
    async fn needs_share() {
        let ctx = test_context().await;
        let (track_address, spool, _tape, _key) =
            seed_private_track(&ctx, signing_key().pubkey().address());

        let result = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            HeaderMap::new(),
        )
        .await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // a private track serves to the reader of an active on-chain share grant
    #[tokio::test]
    async fn valid_share() {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape, key) = seed_private_track(&ctx, signer.pubkey().address());
        seed_share(
            &ctx,
            tape,
            reader_address(),
            key,
            signer.pubkey().address(),
            unix_now() + 3_600,
        );

        let response = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            HeaderMap::new(),
        )
        .await
        .expect("shared read");

        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        assert_eq!(body.as_ref(), PRIVATE_SLICE);
    }

    // an expired share grant is refused
    #[tokio::test]
    async fn expired_share() {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape, key) = seed_private_track(&ctx, signer.pubkey().address());
        seed_share(&ctx, tape, reader_address(), key, signer.pubkey().address(), 1);

        let result = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            HeaderMap::new(),
        )
        .await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // bumping the tape's rewind_count invalidates shares created on an earlier rewind_count
    #[tokio::test]
    async fn revoked_share_by_rewind_count() {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape, key) = seed_private_track(&ctx, signer.pubkey().address());
        seed_share(
            &ctx,
            tape,
            reader_address(),
            key,
            signer.pubkey().address(),
            unix_now() + 3_600,
        );

        let mut info = ctx.store.get_tape(tape).expect("tape").expect("tape");
        info.rewind_count = 1;
        ctx.store.put_tape(tape, info).expect("bump tape rewind_count");

        let result = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            HeaderMap::new(),
        )
        .await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // a share grant is refused for any other reader
    #[tokio::test]
    async fn wrong_reader() {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape, key) = seed_private_track(&ctx, signer.pubkey().address());
        seed_share(
            &ctx,
            tape,
            reader_address(),
            key,
            signer.pubkey().address(),
            unix_now() + 3_600,
        );

        let result = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(NetworkTlsPubkey::new([0x77; 32])),
            HeaderMap::new(),
        )
        .await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // a staked gateway presenting an owner's ReadAuth header can read any private track on the tape
    #[tokio::test]
    async fn valid_read_auth_owner() {
        let ctx = test_context().await;
        let signer = signing_key();
        let (track_address, spool, tape, _key) = seed_private_track(&ctx, signer.pubkey().address());
        let auth = ReadAuth::issue_default(&signer, tape);

        let response = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(NetworkTlsPubkey::new([0x88; 32])),
            read_auth_headers(&auth),
        )
        .await
        .expect("read auth owner read");

        assert_eq!(response.status(), StatusCode::OK);
    }

    // a staked gateway presenting a shared reader's ReadAuth header can read the shared private track
    #[tokio::test]
    async fn valid_read_auth_shared_reader() {
        let ctx = test_context().await;
        let signer = signing_key();
        let bob = Keypair::from_secret(SecretKey::from_bytes([0x5a; 32]));
        let (track_address, spool, tape, key) = seed_private_track(&ctx, signer.pubkey().address());
        seed_share(
            &ctx,
            tape,
            bob.pubkey().address(),
            key,
            signer.pubkey().address(),
            unix_now() + 3_600,
        );
        let auth = ReadAuth::issue_default(&bob, tape);

        // Distinct gateway mTLS key (neither owner nor Bob) carries Bob's ReadAuth.
        let response = private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(NetworkTlsPubkey::new([0x99; 32])),
            read_auth_headers(&auth),
        )
        .await
        .expect("read auth shared reader");

        assert_eq!(response.status(), StatusCode::OK);
    }

    // a folder share serves a file in the folder once the reader presents its name
    #[tokio::test]
    async fn folder_share() {
        let response = folder_read(KeyKind::Name, hash(FOLDER_FILE), Some(FOLDER_FILE))
            .await
            .expect("folder read");

        assert_eq!(response.status(), StatusCode::OK);
    }

    // a folder share serves a chunk track that carries its file's `key_hash`
    #[tokio::test]
    async fn folder_chunk() {
        let response = folder_read(KeyKind::Chunk, hash(FOLDER_FILE), Some(FOLDER_FILE))
            .await
            .expect("chunk read");

        assert_eq!(response.status(), StatusCode::OK);
    }

    // a folder share with no name presented is refused
    #[tokio::test]
    async fn folder_unnamed() {
        let result = folder_read(KeyKind::Name, hash(FOLDER_FILE), None).await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // a folder share is refused for a file in a sibling folder
    #[tokio::test]
    async fn folder_sibling() {
        let name = b"photos2/a.jpg";

        let result = folder_read(KeyKind::Name, hash(name), Some(name)).await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // a presented name the track was never written under is refused
    #[tokio::test]
    async fn folder_wrong_name() {
        let result = folder_read(KeyKind::Name, hash(b"notes/b.txt"), Some(FOLDER_FILE)).await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    /// Read a private track with the given `key_kind` as a reader with a share for its own `key_hash`
    async fn own_key_read(key_kind: KeyKind) -> Result<Response, RouteError> {
        let ctx = test_context().await;
        let signer = signing_key();
        let key_hash = hash(FOLDER_FILE);
        let (track_address, spool, tape) =
            seed_private_keyed(&ctx, signer.pubkey().address(), key_kind, key_hash);
        seed_share(
            &ctx,
            tape,
            reader_address(),
            key_hash,
            signer.pubkey().address(),
            unix_now() + 3_600,
        );

        private_read(
            &ctx,
            track_address,
            spool,
            PeerIdentity::authenticated(reader_identity()),
            HeaderMap::new(),
        )
        .await
    }

    // a file share serves the file's chunk track with no name presented
    #[tokio::test]
    async fn file_chunk() {
        let response = own_key_read(KeyKind::Chunk).await.expect("chunk read");

        assert_eq!(response.status(), StatusCode::OK);
    }

    // a share for the `key_hash` of a `Value` leaf is refused
    #[tokio::test]
    async fn value_unshared() {
        let result = own_key_read(KeyKind::Value).await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    #[tokio::test]
    async fn serves_slice() {
        let ctx = test_context().await;
        let (track_address, owned_spool, slice_bytes) = seed_projected_snapshot_track(&ctx);

        let result = get_slice(
            State(AppState {
                context: ctx.clone(),
            }),
            MaybeStakedPeer(Some(crate::features::http::auth::StakedPeer {
                node: ctx.node_address(),
                tls_pubkey: ctx.tls_pubkey(),
                stake: TAPE(1),
            })),
            MaybeActivePeer(None),
            PeerIdentity::anonymous(),
            Path((track_address.to_string(), owned_spool)),
            HeaderMap::new(),
        )
        .await;
        let response = match result {
            Ok(response) => response.into_response(),
            Err(_) => panic!("get_slice failed for projected snapshot track"),
        };

        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");

        assert_eq!(body.as_ref(), slice_bytes.as_slice());
    }

    fn seed_pending_slice(ctx: &TestContext) -> (Address, SpoolIndex, Vec<u8>) {
        let tape = Address::new_unique();
        let group = VirtualGroup(2);
        let track_number = TrackNumber(3);
        let owned_spool = group.spool_at(5);
        let slice_bytes = vec![0xCD; 96];

        // The blob contents do not matter here: get_slice serves the raw bytes and
        // never decodes or verifies, so a zeroed placeholder is enough.
        let blob = BlobEncoding::zeroed();

        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number,
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: blob.size,
            group,
            value_hash: blob.get_hash(),
        };
        let track_address = track.address();

        // Slice bytes and spool ownership land in the store at put time.
        ctx.store
            .put_slice(owned_spool, track_address, slice_bytes.clone())
            .expect("seed slice");
        ctx.store
            .put_spool_states(&[(owned_spool, SpoolState::new_scanning())])
            .expect("set spool row");

        // The record lives only in pending, as it would between confirmation and
        // finalization, and is never written to disk.
        ctx.pending
            .apply_register(SlotNumber(100), track_address, track, BlobData::Coded(blob));

        (track_address, owned_spool, slice_bytes)
    }

    // a slice serves while its record is still pending, not yet finalized to disk
    #[tokio::test]
    async fn serves_pending() {
        let ctx = test_context().await;
        let (track_address, owned_spool, slice_bytes) = seed_pending_slice(&ctx);

        assert!(ctx.store.get_track(track_address).unwrap().is_none());

        let result = get_slice(
            State(AppState {
                context: ctx.clone(),
            }),
            MaybeStakedPeer(Some(crate::features::http::auth::StakedPeer {
                node: ctx.node_address(),
                tls_pubkey: ctx.tls_pubkey(),
                stake: TAPE(1),
            })),
            MaybeActivePeer(None),
            PeerIdentity::anonymous(),
            Path((track_address.to_string(), owned_spool)),
            HeaderMap::new(),
        )
        .await;
        let response = match result {
            Ok(response) => response.into_response(),
            Err(_) => panic!("get_slice should serve a pending-only track"),
        };

        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");

        assert_eq!(body.as_ref(), slice_bytes.as_slice());
    }

    // A coded track whose commitment matches a real slice owned by `ctx` in `state.current`.
    fn seed_writable_track(ctx: &TestContext) -> (Address, SpoolIndex, SlicePayload) {
        let state = ctx.state();
        let (live_group, pos) = owned_current_group_spools(&state, ctx.node_address())
            .into_iter()
            .next()
            .expect("node owns at least one spool in current epoch");
        let group = VirtualGroup(live_group.0);
        let track_number = TrackNumber(11);
        let owned_spool = group.spool_at(pos as usize);
        let leaf_pos = group.position_of(owned_spool).expect("spool in group");

        let slice_bytes = vec![0x5C; 128];
        let leaf = slice_root(&slice_bytes).expect("slice root");

        let mut leaves = [Hash::from([0x11; 32]); MAX_GROUP_SIZE];
        leaves[leaf_pos] = leaf;
        let commitment = root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves);
        let merkle_proof = create_proof_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves, leaf_pos)
            .expect("slice proof");

        let blob = BlobEncoding {
            size: StorageUnits::from_bytes(slice_bytes.len() as u64),
            commitment,
            stripe_size: StorageUnits::from_bytes(512),
            stripe_count: StripeCount(1),
            leaves,
        };

        let tape = Address::new_unique();
        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(7),
            key_hash: Hash::from([0x22; 32]),
            track_number,
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: blob.size,
            group,
            value_hash: blob.get_hash(),
        };
        let track_address = track.address();

        ctx.store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(7),
                    flags: 0,
                    end_epoch: EpochNumber(u64::MAX),
                    next_track_number: TrackNumber(track_number.0 + 1),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("seed tape");

        ctx.store
            .put_track(track_address, track)
            .expect("seed track");

        ctx.store
            .put_track_data(track_address, BlobData::Coded(blob))
            .expect("seed track data");

        ctx.store
            .put_object_info(
                track_address,
                ObjectInfo::Valid {
                    track_address,
                    registered_epoch: state.epoch(),
                    certified_epoch: None,
                    slot: SlotNumber(10),
                },
            )
            .expect("seed object info");

        ctx.store
            .set_sync_cursor(SlotNumber(10), None)
            .expect("seed sync cursor");

        ctx.store
            .put_spool_states(&[(owned_spool, SpoolState::new_scanning())])
            .expect("set spool row");

        (
            track_address,
            owned_spool,
            SlicePayload::new(slice_bytes, leaf, merkle_proof),
        )
    }

    // put_slice accepts current-epoch and prev-epoch (E-1) uploads for Registered tracks,
    // rejects epoch-2 uploads with 410 Gone (while still returning 200 OK idempotently if
    // the slice is already held), and rejects non-current owners immediately on AdvanceEpoch.
    #[tokio::test]
    async fn put_slice_lockout() {
        let ctx = test_context().await;
        let epoch = ctx.state().epoch();

        let (track_address, owned_spool, payload) = seed_writable_track(&ctx);
        let body = wincode::serialize(&payload).expect("serialize payload");

        // Initial upload in epoch E -> 200 OK (empty body) and signs a local receipt.
        let response = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body.clone())),
        )
        .await
        .expect("put_slice")
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let resp_bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        assert!(resp_bytes.is_empty());

        let track_row = ctx.store.get_track(track_address).unwrap().unwrap();
        let leaf_pos = track_row.group.position_of(owned_spool).unwrap();
        let live_group = GroupFold::new(ctx.state().current.epoch.total_groups)
            .unwrap()
            .live_group(track_row.group);
        {
            let cache = ctx.blocks.cache().lock().unwrap();
            assert!(cache
                .get_sig(epoch, live_group, &track_address, leaf_pos as u8)
                .is_some());
        }

        // AdvanceEpoch (E -> E+1): track registered in E == (E+1).prev() is still certifiable.
        let mut next_state = (*ctx.state()).clone();
        next_state.current.epoch.id = epoch.next();
        ctx.set_state(next_state).expect("advance to E+1");

        // Drop the local slice and re-upload in E+1: MUST return 200 OK and sign an E+1 receipt.
        ctx.store
            .delete_slice(owned_spool, track_address)
            .expect("drop slice");
        let carryover = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body.clone())),
        )
        .await
        .expect("cross-epoch upload in E+1")
        .into_response();
        assert_eq!(carryover.status(), StatusCode::OK);
        {
            let cache = ctx.blocks.cache().lock().unwrap();
            assert!(
                cache
                    .get_sig(epoch.next(), live_group, &track_address, leaf_pos as u8)
                    .is_some(),
                "prev-epoch uncertified track must sign an E+1 receipt"
            );
        }

        // AdvanceEpoch (E+1 -> E+2): E is now < (E+2).prev().
        // Idempotent retry for already-held slice still returns 200 OK, without signing an E+2 receipt.
        let e2 = epoch.next().next();
        let mut e2_state = (*ctx.state()).clone();
        e2_state.current.epoch.id = e2;
        ctx.set_state(e2_state).expect("advance to E+2");
        let retry = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body.clone())),
        )
        .await
        .expect("idempotent retry after window expires")
        .into_response();
        assert_eq!(retry.status(), StatusCode::OK);
        {
            let cache = ctx.blocks.cache().lock().unwrap();
            assert!(
                cache
                    .get_sig(e2, live_group, &track_address, leaf_pos as u8)
                    .is_none(),
                "expired-window held slice must not sign a receipt for E+2"
            );
        }

        // Drop the local slice in E+2: upload MUST return 410 Gone.
        ctx.store
            .delete_slice(owned_spool, track_address)
            .expect("drop slice");
        let stale_epoch = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body.clone())),
        )
        .await;
        assert!(matches!(stale_epoch, Err(RouteError::UploadWindowExpired)));
        assert_eq!(
            stale_epoch.err().unwrap().into_response().status(),
            StatusCode::GONE
        );

        // Remove node from state.current ownership -> immediate NotResponsible
        // even though SpoolState still exists in store!
        let mut lost_state = (*ctx.state()).clone();
        let other_node = Address::new_unique();
        let mut updated_groups = lost_state.current.groups().to_vec();
        for group in &mut updated_groups {
            for spool in &mut group.spools {
                if spool.node == ctx.node_address() {
                    spool.node = other_node;
                }
            }
        }
        lost_state.current = tape_protocol::EpochBundle::new(
            lost_state.current.epoch,
            updated_groups,
        );
        ctx.set_state(lost_state).expect("remove current ownership");

        let not_owner = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body)),
        )
        .await;
        assert!(matches!(not_owner, Err(RouteError::NotResponsible)));
    }

    /// A body past any limit that records whether anything read it
    fn tripwire_body() -> (Request, Arc<AtomicBool>) {
        let is_polled = Arc::new(AtomicBool::new(false));
        let flag = is_polled.clone();
        let stream = poll_fn(move |_| {
            flag.store(true, Ordering::SeqCst);
            Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from(vec![0u8; 64 * 1024]))))
        });

        (Request::new(Body::from_stream(stream)), is_polled)
    }

    async fn put_tripwire(
        ctx: &TestContext,
        track_address: Address,
        spool: SpoolIndex,
    ) -> (Result<Response, RouteError>, bool) {
        let (request, is_polled) = tripwire_body();
        let result = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), spool)),
            request,
        )
        .await
        .map(IntoResponse::into_response);

        (result, is_polled.load(Ordering::SeqCst))
    }

    // a slice for a track this node has never seen is refused before its body is read
    #[tokio::test]
    async fn unknown_track_body_unread() {
        let ctx = test_context().await;
        let (_, owned_spool, _) = seed_writable_track(&ctx);

        let (result, is_polled) = put_tripwire(&ctx, Address::new_unique(), owned_spool).await;

        assert!(matches!(result, Err(RouteError::NotFound)));
        assert!(!is_polled, "the body was read for an unknown track");
    }

    // a slice for a blacklisted track is refused before its body is read
    #[tokio::test]
    async fn blacklisted_track_body_unread() {
        let ctx = test_context().await;
        let (track_address, owned_spool, _) = seed_writable_track(&ctx);
        seed_entry(
            &ctx.store,
            ctx.node_address(),
            TrackNumber(0),
            BlacklistEntry::track(track_address),
        );

        let (result, is_polled) = put_tripwire(&ctx, track_address, owned_spool).await;

        assert!(matches!(result, Err(RouteError::BlacklistedObject)));
        assert!(!is_polled, "the body was read for a blacklisted track");
    }

    // a raw track takes no slices, and says so before its body is read
    #[tokio::test]
    async fn raw_track_body_unread() {
        let ctx = test_context().await;
        let (track_address, owned_spool, _) = seed_writable_track(&ctx);
        let mut track = ctx.store.get_track(track_address).expect("track").expect("track present");
        track.value_kind = ValueKind::Inline as u8;
        ctx.store.put_track(track_address, track).expect("make the track raw");

        let (result, is_polled) = put_tripwire(&ctx, track_address, owned_spool).await;

        assert!(matches!(result, Err(RouteError::BadRequest(_))));
        assert!(!is_polled, "the body was read for a raw track");
    }

    // An empty idempotent PUT for an already-certified held slice returns 200 OK
    // without signing or queueing a receipt (blocks the 4,096 old-track cache-fill DoS).
    #[tokio::test]
    async fn put_slice_certified_skips_receipt() {
        let ctx = test_context().await;
        let epoch = ctx.state().epoch();
        let (track_address, owned_spool, payload) = seed_writable_track(&ctx);

        // Pre-seed the slice on disk and mark the track already Certified in this epoch.
        ctx.store
            .put_slice(owned_spool, track_address, payload.data.clone())
            .expect("seed held slice");
        let mut track_row = ctx.store.get_track(track_address).unwrap().unwrap();
        let leaf_pos = track_row.group.position_of(owned_spool).unwrap();
        let live_group = GroupFold::new(ctx.state().current.epoch.total_groups)
            .unwrap()
            .live_group(track_row.group);
        track_row.state = TrackState::Certified as u8;
        ctx.store
            .put_track(track_address, track_row)
            .expect("mark track certified");
        ctx.store
            .put_object_info(
                track_address,
                ObjectInfo::Valid {
                    track_address,
                    registered_epoch: epoch,
                    certified_epoch: Some(epoch),
                    slot: SlotNumber(10),
                },
            )
            .expect("mark object certified");

        let response = put_slice(
            State(AppState { context: ctx.clone() }),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::empty()),
        )
        .await
        .expect("idempotent PUT on certified held slice")
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let mut cache = ctx.blocks.cache().lock().unwrap();
        assert!(
            cache
                .get_sig(epoch, live_group, &track_address, leaf_pos as u8)
                .is_none(),
            "certified track must not enter receipt cache"
        );
        assert!(
            cache.drain_outbound().is_empty(),
            "certified track must not queue an outbound peer receipt"
        );
    }

    // Certified tracks on live tapes still allow straggler uploads, while
    // expired, rewound, or closed tapes reject with 410 Gone.
    #[tokio::test]
    async fn certified_track_upload_window_follows_tape_liveness() {
        let ctx = test_context().await;
        let epoch = ctx.state().epoch();
        let (track_address, owned_spool, payload) = seed_writable_track(&ctx);
        let body = wincode::serialize(&payload).expect("serialize payload");

        let mut track_row = ctx.store.get_track(track_address).unwrap().unwrap();
        track_row.state = TrackState::Certified as u8;
        ctx.store
            .put_track(track_address, track_row)
            .expect("mark track certified");
        ctx.store
            .put_object_info(
                track_address,
                ObjectInfo::Valid {
                    track_address,
                    registered_epoch: epoch,
                    certified_epoch: Some(epoch),
                    slot: SlotNumber(10),
                },
            )
            .expect("mark object certified");

        let app = AppState { context: ctx.clone() };
        assert!(
            !is_upload_window_expired(&app, epoch, track_address, &track_row)
                .expect("live tape check"),
            "certified track on live tape must not expire upload window"
        );

        // Straggler PUT for missing slice on a live certified track succeeds with 200 OK
        // and does not sign a receipt.
        let resp = put_slice(
            State(app.clone()),
            Path((track_address.to_string(), owned_spool)),
            Request::new(Body::from(body)),
        )
        .await
        .expect("straggler PUT on live certified track")
        .into_response();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(ctx.blocks.cache().lock().unwrap().drain_outbound().is_empty());

        // Expired tape -> expired upload window (410 Gone).
        let mut expired_tape = ctx.store.get_tape(track_row.tape).unwrap().unwrap();
        expired_tape.end_epoch = epoch;
        ctx.store
            .put_tape(track_row.tape, expired_tape)
            .expect("expire tape");
        assert!(
            is_upload_window_expired(&app, epoch, track_address, &track_row)
                .expect("expired tape check")
        );

        // Rewound tape -> expired upload window (410 Gone).
        let mut rewound_tape = ctx.store.get_tape(track_row.tape).unwrap().unwrap();
        rewound_tape.end_epoch = EpochNumber(u64::MAX);
        rewound_tape.tree_start = TrackNumber(track_row.track_number.0 + 1);
        ctx.store
            .put_tape(track_row.tape, rewound_tape)
            .expect("rewind tape");
        assert!(
            is_upload_window_expired(&app, epoch, track_address, &track_row)
                .expect("rewound tape check")
        );

        // Closed tape -> expired upload window (410 Gone).
        ctx.store.delete_tape(track_row.tape).expect("close tape");
        assert!(
            is_upload_window_expired(&app, epoch, track_address, &track_row)
                .expect("closed tape check")
        );
    }

    // a writable track does read the body, and an oversized one still hits the limit
    #[tokio::test]
    async fn oversized_body_hits_the_limit() {
        let ctx = test_context().await;
        let (track_address, owned_spool, _) = seed_writable_track(&ctx);

        let (result, is_polled) = put_tripwire(&ctx, track_address, owned_spool).await;

        assert!(is_polled);
        let response = match result {
            Err(error) => error.into_response(),
            Ok(_) => panic!("an endless body was accepted"),
        };
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }
}
