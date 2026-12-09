//! Track metadata and proof endpoints

use std::collections::BTreeMap;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::tape::TapeFlags;
use tape_core::track::TRACK_TREE_HEIGHT;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof, KeyKind};
use tape_core::types::TrackNumber;
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_crypto::merkle::{MerkleLeafTree, hash_leaf};
use tape_protocol::Api;
use tape_protocol::api::{
    BINARY_CONTENT, FindTrackByNameRequest, FindTrackRequest, ListTracksByTapeRequest,
    ListTracksByTapeResponse, ListObjectsRequest, ListObjectsResponse, ObjectListItem,
    TrackDataResponse, TrackNameResponse, TrackProofResponse, TrackResponse,
    ops::FindTrackVersion,
};
use tape_store::ops::{
    ObjectInfoOps, ObjectListOps, ObjectMetadataOps, TapeOps, TrackDataOps, TrackOps,
    object_has_left, track_has_left,
};
use tape_store::types::{ObjectInfo, TapeInfo};

use crate::features::http::auth::{local_access_threshold, MaybeActivePeer, MaybeStakedPeer};
use crate::features::blacklist::refuses_object;
use crate::features::http::error::RouteError;
use crate::features::http::handlers::track::{
    parse_tape, parse_track, resolve_tape_track, resolve_track,
};
use crate::features::http::privacy::check_private_access;
use crate::features::http::peer_identity::PeerIdentity;
use crate::features::http::state::AppState;
use crate::features::store::util::is_responsible_for_group;

const MAX_TRACK_SCAN_LIMIT: usize = u32::MAX as usize;
const MAX_OBJECT_LIST_LIMIT: usize = 1_000;

pub async fn get_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {

    let track_addr = parse_track(&track_id)?;

    let track = resolve_track(&state, track_addr)?
        .ok_or(RouteError::NotFound)?;

    let body = wincode::serialize(&TrackResponse {
        track: track.pack(),
    })
    .map_err(|error| RouteError::Internal(format!("serialize track response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn get_track_data<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    MaybeActivePeer(active_peer): MaybeActivePeer,
    identity: PeerIdentity,
    Path(track_id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, RouteError> {

    let track_addr = parse_track(&track_id)?;

    let track = resolve_track(&state, track_addr)?
        .ok_or(RouteError::NotFound)?;

    if track.is_inline() && local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    // A node answers while it holds any spool of the track's group, one it is
    // handing over included: after the group count drops, the new holders pull
    // inline payloads from the nodes that held the group last epoch.
    let is_owner = is_responsible_for_group(
        state.context.store.as_ref(),
        track.group,
        state.context.params().profile,
    )
    .map_err(store_error)?;

    if !is_owner {
        return Err(RouteError::NotResponsible);
    }

    if refuses_object(
        state.context.store.as_ref(),
        &state.context.blacklist,
        state.context.node_address(),
        state.context.state().epoch(),
        track_addr,
        track.tape,
    )
    .map_err(store_error)?
    {
        return Err(RouteError::BlacklistedObject);
    }

    check_private_access(&state, track_addr, &track, identity, active_peer, &headers)?;

    let data = match state.context.pending.track_data(track_addr) {
        Some(data) => data,
        None => state
            .context
            .store
            .get_track_data(track_addr)
            .map_err(store_error)?
            .ok_or(RouteError::NotFound)?,
    };

    let body = wincode::serialize(&TrackDataResponse {
        data,
    })
    .map_err(|error| RouteError::Internal(format!("serialize track data response: {error}")))?;

    state.context.metrics.add_downloaded(body.len() as u64);
    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn get_track_proof<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {

    let track_addr = parse_track(&track_id)?;

    let track = resolve_track(&state, track_addr)?
        .ok_or(RouteError::NotFound)?;

    // The chain has no leaf for a deleted track this node still holds.
    let info = state.context.store.get_object_info(track_addr).map_err(store_error)?;
    if matches!(info, Some(ObjectInfo::Deleted { .. })) {
        return Err(RouteError::NotFound);
    }

    // The reservation is folded in too. A track resolved from the overlay whose
    // tape was only read from disk is not-found on every peer at once until the
    // reservation finalizes, which is a whole finality window of refused deletes
    // on any freshly reserved tape.
    let in_store = state.context.store.get_tape(track.tape).map_err(store_error)?;
    let tape = state
        .context
        .pending
        .apply_to_tape(track.tape, in_store)
        .ok_or(RouteError::NotFound)?;

    // The chain has no leaf for a track that left its tape, which this node
    // holds until its sweep.
    if track_has_left(Some(&tape), &track) {
        return Err(RouteError::NotFound);
    }

    if local_access_threshold(&state).0 > 0
        && staked_peer.is_none()
        && !TapeFlags::is_system(tape.flags)
    {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let pending_tracks = state
        .context
        .pending
        .registered_tracks_by_tape(track.tape);

    let pending_leaf_count = pending_tracks
        .iter()
        .filter(|(_, pending)| !track_has_left(Some(&tape), pending))
        .map(|(_, track)| track.track_number.next().as_usize())
        .max()
        .unwrap_or(0);

    // A tape's tree starts over when it is cleared and the track counter keeps
    // counting, so a track sits at its number less the tree's start. A track
    // from before the start has no leaf.
    let tree_start = tape.tree_start.as_usize();
    let track_index = (track.track_number.0 as usize)
        .checked_sub(tree_start)
        .ok_or(RouteError::NotFound)?;

    let leaf_count = (tape.next_track_number.0 as usize)
        .max(pending_leaf_count)
        .max(track.track_number.next().as_usize())
        .saturating_sub(tree_start);

    if leaf_count == 0
        || leaf_count > (1usize << TRACK_TREE_HEIGHT)
        || track_index >= leaf_count
    {
        return Err(RouteError::Internal("invalid tape track numbering".into()));
    }

    let empty_hash = hash_leaf(&[]);
    let mut leaves = vec![empty_hash; leaf_count];

    let disk_tracks = state
        .context
        .store
        .iter_tracks_by_tape_from(track.tape, tape.id, tape.tree_start.checked_prev(), leaf_count)
        .map_err(store_error)?;

    let is_system = TapeFlags::is_system(tape.flags);
    for tape_track in merge_pending_tape_tracks(
        &state,
        Some(&tape),
        disk_tracks,
        pending_tracks,
    )? {
        let Some(index) = (tape_track.track_number.0 as usize).checked_sub(tree_start) else {
            continue;
        };
        if index < leaf_count {
            leaves[index] = tape_track.onchain_leaf(is_system).get_hash();
        }
    }

    let proof: [Hash; TRACK_TREE_HEIGHT] = MerkleLeafTree::new(&leaves, TRACK_TREE_HEIGHT)
        .and_then(|tree| tree.proof_at_n::<{ TRACK_TREE_HEIGHT }>(track_index))
        .map_err(|_| RouteError::Internal("invalid track proof".into()))?;

    let body = wincode::serialize(&TrackProofResponse {
        proof: CompressedTrackProof {
            state: track.onchain_leaf(is_system),
            proof,
        }
        .pack(),
    })
    .map_err(|error| RouteError::Internal(format!("serialize track proof response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

/// Give the name and content type a track was written with
pub async fn get_track_name<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {

    let track_addr = parse_track(&track_id)?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let track = resolve_track(&state, track_addr)?
        .ok_or(RouteError::NotFound)?;

    // The name row outlives an invalidate, and the object listing has no entry for the track.
    if track.is_invalidated() {
        return Err(RouteError::NotFound);
    }

    // The name row of a deleted track stays until the sweep, as its leaf does.
    let info = state.context.store.get_object_info(track_addr).map_err(store_error)?;
    if matches!(info, Some(ObjectInfo::Deleted { .. })) {
        return Err(RouteError::NotFound);
    }

    // The name row of a track that left its tape stays until the sweep too.
    let in_store = state.context.store.get_tape(track.tape).map_err(store_error)?;
    let tape_row = state.context.pending.apply_to_tape(track.tape, in_store);
    if track_has_left(tape_row.as_ref(), &track) {
        return Err(RouteError::NotFound);
    }

    let stored = state
        .context
        .store
        .get_object_metadata(track_addr)
        .map_err(store_error)?;

    // A track that is confirmed and not yet final has no row, and its pending
    // registration holds the name.
    let response = match stored {
        Some(row) => TrackNameResponse { name: row.name, content_type: row.content_type },
        None => {
            let object = state.context.pending.get_track_object(track_addr);
            let object = object.ok_or(RouteError::NotFound)?;
            TrackNameResponse { name: object.name, content_type: object.content_type }
        }
    };

    let body = wincode::serialize(&response)
        .map_err(|error| RouteError::Internal(format!("serialize track name response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn get_track_by_number<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path((tape_id, track_number)): Path<(String, u64)>,
) -> Result<impl IntoResponse, RouteError> {

    let tape = parse_tape(&tape_id)?;
    let track = resolve_tape_track(&state, tape, TrackNumber(track_number))?
        .ok_or(RouteError::NotFound)?;

    let body = wincode::serialize(&TrackResponse {
        track: track.pack(),
    })
    .map_err(|error| RouteError::Internal(format!("serialize track response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn find_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {

    let tape: Address = tape_id
        .parse()
        .map_err(|error| RouteError::BadRequest(format!("invalid tape id: {error}")))?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let request: FindTrackRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("find track request: {error}")))?;

    let key_kind = request
        .key_kind_enum()
        .ok_or_else(|| RouteError::BadRequest("find track request: unknown key_kind".into()))?;

    let pending_tracks = state.context.pending
        .registered_tracks_by_tape(tape);

    // The row has the number of the tape at this address now, and the tracks
    // from its tree's start on are the ones the tape holds.
    let in_store = state.context.store.get_tape(tape).map_err(store_error)?;
    let tape_row = state.context.pending.apply_to_tape(tape, in_store);
    let disk_tracks = match &tape_row {
        Some(tape_row) => state
            .context
            .store
            .iter_tracks_by_tape_from(
                tape,
                tape_row.id,
                tape_row.tree_start.checked_prev(),
                MAX_TRACK_SCAN_LIMIT,
            )
            .map_err(store_error)?,
        None => Vec::new(),
    };
    // An object track and its chunk tracks hold one `key_hash`, and `key_kind` tells them apart.
    // Keyring tracks (`KeyKind::Share`) must be readable (Certified, or Coded+Registered while
    // awaiting async block certification) and never Invalidated or forged Inline+Registered.
    let mut matches =
        merge_pending_tape_tracks(&state, tape_row.as_ref(), disk_tracks, pending_tracks)?
        .into_iter()
        .filter(|track| track.key_hash == request.key_hash)
        .filter(|track| track.key_kind_enum() == Some(key_kind))
        .filter(|track| key_kind != KeyKind::Share || track.is_readable())
        .collect::<Vec<_>>();

    matches.sort_by_key(|track| track.track_number.0);

    let track = match request.version {
        FindTrackVersion::Latest => matches.pop(),
        FindTrackVersion::Number(track_number) => {
            matches.into_iter().find(|track| track.track_number == track_number)
        }
    }
    .ok_or(RouteError::NotFound)?;

    let body = wincode::serialize(&TrackResponse {
        track: track.pack(),
    })
    .map_err(|error| RouteError::Internal(format!("serialize track response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

/// Find the newest track written under a name on a tape
pub async fn find_track_by_name<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {

    let tape = parse_tape(&tape_id)?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let request: FindTrackByNameRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("find track by name request: {error}")))?;

    // The row has the number of the tape at this address now, with a pending
    // close, rewind or renew folded in.
    let in_store = state.context.store.get_tape(tape).map_err(store_error)?;
    let tape_row = state.context.pending.apply_to_tape(tape, in_store);

    // The name index holds final tracks only. A write that is confirmed and
    // not yet final resolves through the pending tracks, certified or not, so
    // a read by name works as soon as the write is confirmed. The pending
    // tracks are read before the store, since a write moves from them to it.
    let confirmed = state
        .context
        .pending
        .get_named_track(tape, tape_row.as_ref(), &request.name);

    let entry = state
        .context
        .store
        .get_object_entry(tape, &request.name)
        .map_err(store_error)?;
    let stored = match entry {
        Some(entry) => resolve_track(&state, entry.track)?,
        None => None,
    };

    // The higher track number is the newer write under the name. A track that
    // left its tape is hidden until the sweep removes its rows.
    let mut newest: Option<CompressedTrack> = None;
    for track in [stored, confirmed].into_iter().flatten() {
        if track_has_left(tape_row.as_ref(), &track) {
            continue;
        }
        if newest.is_none_or(|found| track.track_number > found.track_number) {
            newest = Some(track);
        }
    }
    let track = newest.ok_or(RouteError::NotFound)?;

    let body = wincode::serialize(&TrackResponse {
        track: track.pack(),
    })
    .map_err(|error| RouteError::Internal(format!("serialize track response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn list_tracks_by_tape<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {

    let tape: Address = tape_id
        .parse()
        .map_err(|error| RouteError::BadRequest(format!("invalid tape id: {error}")))?;

    let in_store = state.context.store.get_tape(tape).map_err(store_error)?;
    let tape_row = state.context.pending.apply_to_tape(tape, in_store);

    if local_access_threshold(&state).0 > 0
        && staked_peer.is_none()
        && !tape_row.as_ref().is_some_and(|info| TapeFlags::is_system(info.flags))
    {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let request: ListTracksByTapeRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("list tracks request: {error}")))?;

    let limit = (request.limit as usize).clamp(1, MAX_TRACK_SCAN_LIMIT);

    let pending_tracks = state.context.pending
        .registered_tracks_by_tape(tape);

    let disk_limit = limit
        .saturating_add(pending_tracks.len())
        .saturating_add(1)
        .min(MAX_TRACK_SCAN_LIMIT);

    // The row has the number of the tape at this address now, and the tracks
    // from its tree's start on are the ones the tape holds.
    let disk_tracks = match &tape_row {
        Some(tape_row) => {
            let after = request.cursor.max(tape_row.tree_start.checked_prev());
            state
                .context
                .store
                .iter_tracks_by_tape_from(tape, tape_row.id, after, disk_limit)
                .map_err(store_error)?
        }
        None => Vec::new(),
    };

    // A full scan means more rows may follow it, however many of these the
    // merge leaves out as deleted.
    let scanned_to = match disk_tracks.last() {
        Some(last) if disk_tracks.len() == disk_limit => Some(last.track_number),
        Some(_) | None => None,
    };

    let mut tracks =
        merge_pending_tape_tracks(&state, tape_row.as_ref(), disk_tracks, pending_tracks)?;
    if let Some(cursor) = request.cursor {
        tracks.retain(|track| track.track_number > cursor);
    }
    if let Some(scanned_to) = scanned_to {
        tracks.retain(|track| track.track_number <= scanned_to);
    }

    tracks.sort_by_key(|track| track.track_number.0);
    // The cursor is the last track sent, since the next page starts after it.
    // A page the deleted rows left short still continues after its scan.
    let next_cursor = if tracks.len() > limit {
        Some(tracks[limit - 1].track_number)
    } else {
        scanned_to
    };

    let tracks = tracks
        .into_iter()
        .take(limit)
        .map(|track| track.pack())
        .collect();

    let body = wincode::serialize(&ListTracksByTapeResponse { tracks, next_cursor })
        .map_err(|error| RouteError::Internal(format!("serialize list tracks response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

pub async fn list_objects<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    MaybeStakedPeer(staked_peer): MaybeStakedPeer,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {
    let bucket: Address = tape_id
        .parse()
        .map_err(|error| RouteError::BadRequest(format!("invalid tape id: {error}")))?;

    if local_access_threshold(&state).0 > 0 && staked_peer.is_none() {
        return Err(RouteError::Forbidden("staked peer required".into()));
    }

    let request: ListObjectsRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("list objects request: {error}")))?;

    let limit = (request.limit as usize).clamp(1, MAX_OBJECT_LIST_LIMIT);
    let delimiter = request
        .delimiter
        .as_deref()
        .filter(|delimiter| !delimiter.is_empty());

    let page = state
        .context
        .store
        .list_objects(
            bucket,
            &request.prefix,
            delimiter,
            request.cursor.as_deref(),
            limit,
        )
        .map_err(store_error)?;

    // The store's listing follows the stored row. A close, rewind or renew
    // that is still pending takes its objects out here.
    let in_store = state.context.store.get_tape(bucket).map_err(store_error)?;
    let tape_row = state.context.pending.apply_to_tape(bucket, in_store);

    let mut objects = Vec::with_capacity(page.objects.len());
    for (name, entry) in page.objects {
        if object_has_left(tape_row.as_ref(), &entry) {
            continue;
        }

        objects.push(ObjectListItem {
            name,
            size: entry.size,
            etag: entry.etag,
            block_time: entry.block_time,
            slot: entry.slot,
            data_tape: entry.data_tape,
            track_number: entry.track_number,
            track: entry.track,
            value_kind: entry.value_kind,
            content_type: entry.content_type,
        });
    }

    let body = wincode::serialize(&ListObjectsResponse {
        objects,
        common_prefixes: page.common_prefixes,
        next_cursor: page.next,
        is_truncated: page.is_truncated,
    })
    .map_err(|error| RouteError::Internal(format!("serialize list objects response: {error}")))?;

    Ok((StatusCode::OK, [(header::CONTENT_TYPE, BINARY_CONTENT)], body))
}

/// A tape's stored tracks with its pending ones folded in. `tape_row` is the
/// row at the tape's address, and a pending track that has left it is dropped:
/// one written before a rewind or a close that is itself still pending.
fn merge_pending_tape_tracks<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape_row: Option<&TapeInfo>,
    disk_tracks: Vec<CompressedTrack>,
    pending_tracks: Vec<(Address, CompressedTrack)>,
) -> Result<Vec<CompressedTrack>, RouteError> {
    let mut by_number = BTreeMap::new();

    let addresses: Vec<Address> = disk_tracks.iter().map(|track| track.address()).collect();
    let infos = state
        .context
        .store
        .get_object_infos(&addresses)
        .map_err(store_error)?;

    for ((disk_track, track_addr), info) in disk_tracks.into_iter().zip(addresses).zip(infos) {

        if matches!(info, Some(ObjectInfo::Deleted { .. })) {
            continue;
        }

        if let Some(track) = state
            .context
            .pending
            .apply_to_track(track_addr, Some(disk_track))
        {
            by_number.insert(track.track_number, track);
        }
    }

    for (_, track) in pending_tracks {
        if !track_has_left(tape_row, &track) {
            by_number.insert(track.track_number, track);
        }
    }

    Ok(by_number.into_values().collect())
}

fn store_error(error: impl core::fmt::Display) -> RouteError {
    RouteError::Internal(error.to_string())
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_peer_manager::PeerNode;
    use tape_core::snapshot::replay::{ReplayTrack, ReplayTrackObject, ReplayableEvent};
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::archive::TrackArchive;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{ContentType, EpochNumber, SlotNumber, StorageUnits, TapeNumber};
    use tape_crypto::hash::hash;
    use tape_recover::state::SpoolState;
    use tape_store::ops::{SpoolOps, TapeOps, TrackOps};
    use tape_store::types::TapeInfo;

    use super::*;
    use crate::features::http::auth::StakedPeer;
    use crate::features::store::apply::{apply_slot, ApplyParams, DeletePolicy};
    use crate::harness::{NodeHarness, TestContext};

    const NAME: &[u8] = b"photos/a.jpg";

    async fn call_get_track_data(
        ctx: &TestContext,
        track: Address,
    ) -> Result<impl IntoResponse, RouteError> {
        get_track_data::<_, _, _>(
            State(AppState {
                context: ctx.clone(),
            }),
            MaybeStakedPeer(None),
            MaybeActivePeer(None),
            PeerIdentity::anonymous(),
            Path(track.to_string()),
            HeaderMap::new(),
        )
        .await
    }

    // a node answers for a track while it holds a spool of the track's group,
    // one it is handing over included, so a new holder can pull from it
    #[tokio::test]
    async fn track_data_follows_held_spools() {
        let ctx = test_context().await;
        let track = seed_track(&ctx, false);
        ctx.store
            .put_track_data(track, BlobData::Coded(BlobEncoding::zeroed()))
            .expect("track data");

        let refused = call_get_track_data(&ctx, track).await;
        assert!(matches!(refused, Err(RouteError::NotResponsible)));

        let row = SpoolState { lost_at: EpochNumber(1), ..SpoolState::new_scanning() };
        ctx.store
            .put_spool_states(&[(VirtualGroup(0).spool_at(3), row)])
            .expect("spool row");

        assert!(call_get_track_data(&ctx, track).await.is_ok());
    }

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
            vote_authority: Zeroable::zeroed(),
            tls_pubkey: Zeroable::zeroed(),
            network_address: Zeroable::zeroed(),
            name: Zeroable::zeroed(),
            preferences,
            stake: TAPE(0),
        });
    }

    fn seed_track(ctx: &TestContext, system: bool) -> Address {
        let tape = Address::new_unique();
        let flags = if system { TapeFlags::SYSTEM } else { 0 };
        ctx.store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(1),
                    flags,
                    end_epoch: EpochNumber(100),
                    next_track_number: TrackNumber(1),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("put tape");

        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(0),
            key_hash: Hash::from([1u8; 32]),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(64),
            group: VirtualGroup(0),
            value_hash: Hash::from([2u8; 32]),
        };
        let track_addr = track.address();
        ctx.store.put_track(track_addr, track).expect("put track");
        track_addr
    }

    async fn call_get_track_proof(
        ctx: &TestContext,
        track: Address,
        staked_peer: Option<StakedPeer>,
    ) -> Result<impl IntoResponse, RouteError> {
        get_track_proof::<_, _, _>(
            State(AppState {
                context: ctx.clone(),
            }),
            MaybeStakedPeer(staked_peer),
            Path(track.to_string()),
        )
        .await
    }

    // Anonymous user tape proof requests require stake when threshold > 0.
    #[tokio::test]
    async fn user_proof_requires_stake() {
        let ctx = test_context().await;
        set_access_threshold(&ctx);
        let track = seed_track(&ctx, false);

        let result = call_get_track_proof(&ctx, track, None).await;

        assert!(matches!(result, Err(RouteError::Forbidden(_))));
    }

    // Anonymous system tape proof requests stay allowed when stake threshold > 0.
    #[tokio::test]
    async fn system_proof_anonymous() {
        let ctx = test_context().await;
        set_access_threshold(&ctx);
        let track = seed_track(&ctx, true);

        let result = call_get_track_proof(&ctx, track, None).await;

        assert!(result.is_ok());
    }

    // A staked peer can fetch user tape proofs when threshold > 0.
    #[tokio::test]
    async fn user_proof_staked_peer() {
        let ctx = test_context().await;
        set_access_threshold(&ctx);
        let track = seed_track(&ctx, false);
        let staked_peer = StakedPeer {
            node: Address::new_unique(),
            tls_pubkey: Zeroable::zeroed(),
            stake: TAPE(1),
        };

        let result = call_get_track_proof(&ctx, track, Some(staked_peer)).await;

        assert!(result.is_ok());
    }

    // paging with a small limit returns every track once
    #[tokio::test]
    async fn pages_cover_every_track() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);

        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let request = wincode::serialize(&ListTracksByTapeRequest { cursor, limit: 2 }).expect("encode");
            let response = list_tracks_by_tape::<_, _, _>(
                State(AppState { context: ctx.clone() }),
                MaybeStakedPeer(None),
                Path(tape.to_string()),
                Bytes::from(request),
            )
            .await
            .expect("list")
            .into_response();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
            let page: ListTracksByTapeResponse = wincode::deserialize(&body).expect("decode");
            seen.extend(page.tracks.into_iter().map(|track| CompressedTrack::unpack(track).track_number.0));
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        assert_eq!(seen, vec![0, 1, 2, 3, 4]);
    }

    /// Five tracks on one tape, sharing a `key_hash`, with the tape's cursor past them.
    fn seed_tape(ctx: &TestContext) -> (Address, Vec<CompressedTrack>) {
        let tape = Address::new_unique();
        ctx.store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(1),
                    flags: 0,
                    end_epoch: EpochNumber(100),
                    next_track_number: TrackNumber(5),
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("put tape");

        let mut tracks = Vec::new();
        for number in 0..5 {
            let track = CompressedTrack {
                tape,
                tape_number: TapeNumber(1),
                track_number: TrackNumber(number),
                key_hash: Hash::from([1u8; 32]),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Coded as u8,
                state: TrackState::Certified as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
                size: StorageUnits::from_bytes(64),
                group: VirtualGroup(0),
                value_hash: Hash::from([2u8; 32]),
            };
            ctx.store.put_track(track.address(), track).expect("put track");
            tracks.push(track);
        }

        (tape, tracks)
    }

    /// Flag a track the way a delete applied on a storage node leaves it.
    fn flag_deleted(ctx: &TestContext, track: &CompressedTrack) {
        ctx.store
            .put_object_info(
                track.address(),
                ObjectInfo::Deleted {
                    kind: None,
                    track_address: track.address(),
                    registered_epoch: EpochNumber(1),
                    certified_epoch: EpochNumber(1),
                    deleted_epoch: EpochNumber(3),
                },
            )
            .expect("put object info");
    }

    // a listing leaves out deleted tracks and still reaches the rows after them
    #[tokio::test]
    async fn pages_skip_deleted() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        for number in [1, 2, 3] {
            flag_deleted(&ctx, &tracks[number]);
        }

        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let request = wincode::serialize(&ListTracksByTapeRequest { cursor, limit: 2 }).expect("encode");
            let response = list_tracks_by_tape::<_, _, _>(
                State(AppState { context: ctx.clone() }),
                MaybeStakedPeer(None),
                Path(tape.to_string()),
                Bytes::from(request),
            )
            .await
            .expect("list")
            .into_response();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
            let page: ListTracksByTapeResponse = wincode::deserialize(&body).expect("decode");
            seen.extend(page.tracks.into_iter().map(|track| CompressedTrack::unpack(track).track_number.0));
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        assert_eq!(seen, vec![0, 4]);
    }

    // a proof holds an empty leaf where a deleted track sits, as the chain's
    // tree does, and the deleted track has no proof of its own
    #[tokio::test]
    async fn proof_blanks_deleted() {
        let ctx = test_context().await;
        let (_, tracks) = seed_tape(&ctx);
        flag_deleted(&ctx, &tracks[1]);

        let response = call_get_track_proof(&ctx, tracks[0].address(), None)
            .await
            .expect("proof")
            .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let response: TrackProofResponse = wincode::deserialize(&body).expect("decode");
        let proof = CompressedTrackProof::unpack(response.proof);

        let mut leaves: Vec<Hash> = tracks
            .iter()
            .map(|track| track.onchain_leaf(false).get_hash())
            .collect();
        leaves[1] = hash_leaf(&[]);
        let expected: [Hash; TRACK_TREE_HEIGHT] = MerkleLeafTree::new(&leaves, TRACK_TREE_HEIGHT)
            .and_then(|tree| tree.proof_at_n::<{ TRACK_TREE_HEIGHT }>(0))
            .expect("expected proof");

        assert_eq!(proof.proof, expected);

        let deleted = call_get_track_proof(&ctx, tracks[1].address(), None).await;
        assert!(matches!(deleted, Err(RouteError::NotFound)));
    }

    // on a tape whose tree was cleared, a proof puts the track at its position
    // in the chain's tree, and a track from before the clear has no proof
    #[tokio::test]
    async fn proof_after_clear() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        let start = 2;

        let mut row = ctx.store.get_tape(tape).expect("get tape").expect("tape row");
        row.tree_start = tracks[start].track_number;
        ctx.store.put_tape(tape, row).expect("put tape");

        // One more track is confirmed and not yet final.
        let pending = CompressedTrack { track_number: TrackNumber(5), ..tracks[4] };
        ctx.pending.apply_register(
            SlotNumber(10),
            pending.address(),
            pending,
            BlobData::Inline(vec![]),
        );

        let mut in_tree = tracks[start..].to_vec();
        in_tree.push(pending);

        let mut archive = TrackArchive::zeroed();
        archive.next_number = tracks[start].track_number;
        for track in &in_tree {
            archive.append(&track.onchain_leaf(false)).expect("append");
        }

        for track in &in_tree {
            let response = call_get_track_proof(&ctx, track.address(), None)
                .await
                .expect("proof")
                .into_response();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
            let response: TrackProofResponse = wincode::deserialize(&body).expect("decode");
            let proof = CompressedTrackProof::unpack(response.proof);

            archive.verify(&proof).expect("the chain's tree accepts the proof");
        }

        let before = call_get_track_proof(&ctx, tracks[start - 1].address(), None).await;
        assert!(matches!(before, Err(RouteError::NotFound)));
    }

    // the latest track for a key is the latest one the chain still holds
    #[tokio::test]
    async fn find_skips_deleted() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        flag_deleted(&ctx, &tracks[4]);

        let request = wincode::serialize(&FindTrackRequest {
            key_hash: tracks[0].key_hash,
            key_kind: KeyKind::Name as u8,
            version: FindTrackVersion::Latest,
        })
        .expect("encode");
        let response = find_track::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(tape.to_string()),
            Bytes::from(request),
        )
        .await
        .expect("find")
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let found: TrackResponse = wincode::deserialize(&body).expect("decode");

        assert_eq!(CompressedTrack::unpack(found.track).track_number, TrackNumber(3));
    }

    // a track and the tape it names both resolve through the pending overlay,
    // so a fresh tape's first track is servable at confirmed latency
    #[tokio::test]
    async fn pending_track_on_pending_tape() {
        let ctx = test_context().await;
        let tape = Address::new_unique();
        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(0),
            key_hash: Hash::from([1u8; 32]),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(64),
            group: VirtualGroup(0),
            value_hash: Hash::from([2u8; 32]),
        };
        let track_addr = track.address();

        // The registration is confirmed but not finalized, which is exactly
        // where a just-uploaded track sits.
        ctx.pending.apply_register(
            tape_core::types::SlotNumber(10),
            track_addr,
            track,
            tape_core::track::data::BlobData::Inline(vec![]),
        );

        // Neither the track nor the tape is durable yet.
        assert!(
            matches!(
                call_get_track_proof(&ctx, track_addr, None).await,
                Err(RouteError::NotFound)
            ),
            "a track with no tape anywhere should not resolve"
        );

        ctx.pending.apply_reserve(
            tape_core::types::SlotNumber(10),
            tape,
            TapeInfo {
                id: TapeNumber(1),
                flags: 0,
                end_epoch: EpochNumber(100),
                next_track_number: TrackNumber(0),
                tree_start: TrackNumber(0),
                authority: Address::default(),
                delegate: Address::default(),
                rewind_count: 0,
                encryption_index: 0,
            },
        );
        assert!(
            call_get_track_proof(&ctx, track_addr, None).await.is_ok(),
            "the overlay resolved the track but not its reservation"
        );

        // Dropping the slot takes the reservation with it.
        ctx.pending.drop_slot(tape_core::types::SlotNumber(10));
        assert!(matches!(
            call_get_track_proof(&ctx, track_addr, None).await,
            Err(RouteError::NotFound)
        ));
    }

    async fn track_by_number(
        ctx: &TestContext,
        tape: Address,
        number: u64,
    ) -> Result<CompressedTrack, RouteError> {
        let response = get_track_by_number::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            Path((tape.to_string(), number)),
        )
        .await?
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let decoded: TrackResponse = wincode::deserialize(&body).expect("decode");
        Ok(CompressedTrack::unpack(decoded.track))
    }

    // a by-number read finds a stored track and a pending one
    #[tokio::test]
    async fn by_number_stored_and_pending() {
        let ctx = test_context().await;
        let stored_addr = seed_track(&ctx, false);
        let stored = ctx.store.get_track(stored_addr).expect("get track").expect("stored track");
        let tape = stored.tape;

        assert_eq!(track_by_number(&ctx, tape, 0).await.expect("stored"), stored);
        assert!(matches!(track_by_number(&ctx, tape, 1).await, Err(RouteError::NotFound)));

        let pending = CompressedTrack {
            track_number: TrackNumber(1),
            key_hash: Hash::from([3u8; 32]),
            ..stored
        };
        ctx.pending.apply_register(
            tape_core::types::SlotNumber(10),
            pending.address(),
            pending,
            tape_core::track::data::BlobData::Inline(vec![]),
        );

        assert_eq!(track_by_number(&ctx, tape, 1).await.expect("pending"), pending);
        assert!(matches!(track_by_number(&ctx, tape, 2).await, Err(RouteError::NotFound)));
    }

    // a lookup by number has nothing where a deleted track sits
    #[tokio::test]
    async fn by_number_skips_deleted() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        flag_deleted(&ctx, &tracks[2]);

        assert!(matches!(track_by_number(&ctx, tape, 2).await, Err(RouteError::NotFound)));
        assert_eq!(track_by_number(&ctx, tape, 3).await.expect("live"), tracks[3]);
    }

    async fn listed_numbers(ctx: &TestContext, tape: Address) -> Vec<u64> {
        let request = wincode::serialize(&ListTracksByTapeRequest { cursor: None, limit: 16 })
            .expect("encode");
        let response = list_tracks_by_tape::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(tape.to_string()),
            Bytes::from(request),
        )
        .await
        .expect("list")
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let page: ListTracksByTapeResponse = wincode::deserialize(&body).expect("decode");

        page.tracks
            .into_iter()
            .map(|track| CompressedTrack::unpack(track).track_number.0)
            .collect()
    }

    // after a rewind, reads by tape leave out the tracks from before it, and
    // after a close they find nothing. A read by track address still answers
    // until the sweep, as it does for a deleted track.
    #[tokio::test]
    async fn left_tracks_hidden() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);

        let mut row = ctx.store.get_tape(tape).expect("get tape").expect("tape row");
        row.tree_start = TrackNumber(2);
        ctx.store.put_tape(tape, row).expect("put tape");

        assert_eq!(listed_numbers(&ctx, tape).await, vec![2, 3, 4]);
        assert!(matches!(track_by_number(&ctx, tape, 1).await, Err(RouteError::NotFound)));
        assert_eq!(track_by_number(&ctx, tape, 2).await.expect("on the tape"), tracks[2]);

        ctx.store.delete_tape(tape).expect("delete tape");

        assert!(listed_numbers(&ctx, tape).await.is_empty());
        assert!(matches!(track_by_number(&ctx, tape, 2).await, Err(RouteError::NotFound)));
        let by_address = call_get_track_proof(&ctx, tracks[2].address(), None).await;
        assert!(matches!(by_address, Err(RouteError::NotFound)));
        assert!(resolve_track(&AppState { context: ctx.clone() }, tracks[2].address())
            .expect("resolve")
            .is_some());
    }

    // a rewind that is confirmed and not yet final already moves the tree's
    // start: the tracks from before it are hidden, and a track written after
    // it gets a proof at its position in the new tree
    #[tokio::test]
    async fn pending_rewind() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        let tape_number = tracks[0].tape_number;
        let written = CompressedTrack { track_number: TrackNumber(5), ..tracks[4] };

        ctx.pending.apply_rewind(SlotNumber(10), tape, tape_number, TrackNumber(5), 1);
        ctx.pending.apply_register(SlotNumber(11), written.address(), written, BlobData::Inline(vec![]));

        assert_eq!(listed_numbers(&ctx, tape).await, vec![5]);
        assert!(matches!(track_by_number(&ctx, tape, 4).await, Err(RouteError::NotFound)));

        let response = call_get_track_proof(&ctx, written.address(), None)
            .await
            .expect("proof")
            .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let response: TrackProofResponse = wincode::deserialize(&body).expect("decode");
        let proof = CompressedTrackProof::unpack(response.proof);

        let mut archive = TrackArchive::zeroed();
        archive.next_number = written.track_number;
        archive.append(&written.onchain_leaf(false)).expect("append");
        archive.verify(&proof).expect("the rewound tree accepts the proof");

        let old = call_get_track_proof(&ctx, tracks[4].address(), None).await;
        assert!(matches!(old, Err(RouteError::NotFound)));
    }

    // a tape reserved again at its old address has a new number, and reads by
    // tape answer with its tracks alone while the old tape's are still stored
    #[tokio::test]
    async fn reserved_again() {
        let ctx = test_context().await;
        let (tape, old_tracks) = seed_tape(&ctx);

        let mut row = ctx.store.get_tape(tape).expect("get tape").expect("tape row");
        row.id = TapeNumber(2);
        row.next_track_number = TrackNumber(1);
        ctx.store.put_tape(tape, row).expect("put tape");

        let track = CompressedTrack {
            tape_number: TapeNumber(2),
            key_hash: Hash::from([3u8; 32]),
            ..old_tracks[0]
        };
        ctx.store.put_track(track.address(), track).expect("put track");

        assert_eq!(track_by_number(&ctx, tape, 0).await.expect("new track"), track);
        assert!(matches!(track_by_number(&ctx, tape, 1).await, Err(RouteError::NotFound)));

        let request = wincode::serialize(&FindTrackRequest {
            key_hash: old_tracks[0].key_hash,
            key_kind: KeyKind::Name as u8,
            version: FindTrackVersion::Latest,
        })
        .expect("encode");
        let found = find_track::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(tape.to_string()),
            Bytes::from(request),
        )
        .await;
        assert!(matches!(found, Err(RouteError::NotFound)));

        let response = call_get_track_proof(&ctx, track.address(), None)
            .await
            .expect("proof")
            .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let response: TrackProofResponse = wincode::deserialize(&body).expect("decode");
        let proof = CompressedTrackProof::unpack(response.proof);

        let mut archive = TrackArchive::zeroed();
        archive.append(&track.onchain_leaf(false)).expect("append");
        archive.verify(&proof).expect("the new tape's tree accepts the proof");
    }

    async fn find(
        ctx: &TestContext,
        tape: Address,
        request: FindTrackRequest,
    ) -> Result<CompressedTrack, RouteError> {
        let request = wincode::serialize(&request).expect("encode");
        let response = find_track::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(tape.to_string()),
            Bytes::from(request),
        )
        .await?
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let decoded: TrackResponse = wincode::deserialize(&body).expect("decode");
        Ok(CompressedTrack::unpack(decoded.track))
    }

    // a file track and its chunk tracks share a `key_hash`, and a lookup
    // returns a track of the `key_kind` asked for
    #[tokio::test]
    async fn find_by_kind() {
        let ctx = test_context().await;
        let file_addr = seed_track(&ctx, false);
        let file = ctx.store.get_track(file_addr).expect("get track").expect("file track");
        let mut chunks = Vec::new();
        for number in [1, 2] {
            let chunk = CompressedTrack {
                track_number: TrackNumber(number),
                key_kind: KeyKind::Chunk as u8,
                ..file
            };
            ctx.store.put_track(chunk.address(), chunk).expect("put track");
            chunks.push(chunk);
        }
        let request = |key_kind: u8, version| FindTrackRequest {
            key_hash: file.key_hash,
            key_kind,
            version,
        };
        let latest = FindTrackVersion::Latest;
        let first = FindTrackVersion::Number(TrackNumber(1));

        let named = find(&ctx, file.tape, request(KeyKind::Name as u8, latest.clone())).await;
        let chunk = find(&ctx, file.tape, request(KeyKind::Chunk as u8, latest.clone())).await;
        let numbered = find(&ctx, file.tape, request(KeyKind::Chunk as u8, first.clone())).await;
        let misnumbered = find(&ctx, file.tape, request(KeyKind::Name as u8, first)).await;
        let unnamed = find(&ctx, file.tape, request(KeyKind::Value as u8, latest.clone())).await;
        let unknown = find(&ctx, file.tape, request(0, latest)).await;

        assert_eq!(named.expect("file track"), file);
        assert_eq!(chunk.expect("newest chunk track"), chunks[1]);
        assert_eq!(numbered.expect("first chunk track"), chunks[0]);
        assert!(matches!(misnumbered, Err(RouteError::NotFound)));
        assert!(matches!(unnamed, Err(RouteError::NotFound)));
        assert!(matches!(unknown, Err(RouteError::BadRequest(_))));
    }

    /// A certified inline track written under `name` at one number on tape number 1
    fn named_write(tape: Address, number: u64, name: &[u8]) -> ReplayTrack {
        ReplayTrack {
            state: CompressedTrack {
                tape,
                tape_number: TapeNumber(1),
                track_number: TrackNumber(number),
                size: StorageUnits::from_bytes(64),
                group: VirtualGroup(0),
                key_hash: hash(name),
                value_hash: Hash::from([2u8; 32]),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Inline as u8,
                state: TrackState::Certified as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
            },
            epoch: EpochNumber(1),
            blob: None,
            object: Some(ReplayTrackObject {
                name: name.to_vec(),
                content_type: ContentType::ImageJpeg,
                logical_size: StorageUnits::from_bytes(64),
            }),
        }
    }

    /// Apply a write as a final block does, with its name index row and its per-track name row
    fn store_write(ctx: &TestContext, write: &ReplayTrack) {
        apply_final(ctx, &[ReplayableEvent::Track(write.clone())]);
    }

    /// Apply events as a final block does on a storage node
    fn apply_final(ctx: &TestContext, events: &[ReplayableEvent]) {
        apply_slot(
            ctx.store.as_ref(),
            SlotNumber(20),
            None,
            events,
            ApplyParams::for_profile(ctx.params().profile),
            DeletePolicy::NextEpoch,
        )
        .expect("apply events");
    }

    /// Hold a write the way a block that is confirmed and not yet final does
    fn confirm_write(ctx: &TestContext, write: &ReplayTrack) {
        ctx.pending.apply_register_with_object(
            SlotNumber(30),
            write.state.address(),
            write.state,
            BlobData::Inline(vec![]),
            write.object.clone(),
            None,
        );
    }

    async fn track_by_name(
        ctx: &TestContext,
        tape: Address,
        name: &[u8],
    ) -> Result<CompressedTrack, RouteError> {
        let request = wincode::serialize(&FindTrackByNameRequest { name: name.to_vec() })
            .expect("encode");
        let response = find_track_by_name::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(tape.to_string()),
            Bytes::from(request),
        )
        .await?
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        let decoded: TrackResponse = wincode::deserialize(&body).expect("decode");
        Ok(CompressedTrack::unpack(decoded.track))
    }

    async fn name_of(ctx: &TestContext, track: Address) -> Result<TrackNameResponse, RouteError> {
        let response = get_track_name::<_, _, _>(
            State(AppState { context: ctx.clone() }),
            MaybeStakedPeer(None),
            Path(track.to_string()),
        )
        .await?
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
        Ok(wincode::deserialize(&body).expect("decode"))
    }

    // a lookup by name returns the final track the name index holds
    #[tokio::test]
    async fn lookup_final() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let write = named_write(tape, 5, NAME);
        store_write(&ctx, &write);

        let found = track_by_name(&ctx, tape, NAME).await;

        assert_eq!(found.expect("final track"), write.state);
    }

    // a lookup by name finds a track that is confirmed and not yet final,
    // and the newer write under the name wins over the final one
    #[tokio::test]
    async fn lookup_pending() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let older = named_write(tape, 5, NAME);
        let mut newer = named_write(tape, 6, NAME);
        newer.state.value_kind = ValueKind::Coded as u8;
        newer.state.state = TrackState::Registered as u8;

        confirm_write(&ctx, &newer);
        assert_eq!(track_by_name(&ctx, tape, NAME).await.expect("uncertified"), newer.state);

        store_write(&ctx, &older);
        assert_eq!(track_by_name(&ctx, tape, NAME).await.expect("newer write"), newer.state);

        ctx.pending.drop_slot(SlotNumber(30));
        assert_eq!(track_by_name(&ctx, tape, NAME).await.expect("final write"), older.state);
    }

    // a lookup by name has nothing for a name no track was written under
    #[tokio::test]
    async fn lookup_unknown() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        store_write(&ctx, &named_write(tape, 5, NAME));

        let found = track_by_name(&ctx, tape, b"photos/b.jpg").await;

        assert!(matches!(found, Err(RouteError::NotFound)));
    }

    // a lookup by name hides a final track and a confirmed one that left the
    // tape in a rewind, while their rows wait for the sweep
    #[tokio::test]
    async fn lookup_left() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let stored = named_write(tape, 5, NAME);
        let confirmed = named_write(tape, 6, b"photos/b.jpg");
        store_write(&ctx, &stored);
        confirm_write(&ctx, &confirmed);

        let mut row = ctx.store.get_tape(tape).expect("get tape").expect("tape row");
        row.tree_start = TrackNumber(7);
        ctx.store.put_tape(tape, row).expect("put tape");

        let final_track = track_by_name(&ctx, tape, NAME).await;
        let confirmed_track = track_by_name(&ctx, tape, b"photos/b.jpg").await;

        assert!(matches!(final_track, Err(RouteError::NotFound)));
        assert!(matches!(confirmed_track, Err(RouteError::NotFound)));
        assert!(ctx.store.get_object_entry(tape, NAME).expect("entry").is_some());
    }

    // a lookup by name finds the write on a tape reserved again at its address,
    // while a higher-numbered write on the closed tape is still pending
    #[tokio::test]
    async fn lookup_reserved_again() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let closed = named_write(tape, 7, NAME);
        let mut reserved = named_write(tape, 0, NAME);
        reserved.state.tape_number = TapeNumber(2);
        let row = TapeInfo::new(TapeNumber(2), 0, EpochNumber(100), TrackNumber(0));

        confirm_write(&ctx, &closed);
        ctx.pending.apply_close(SlotNumber(31), tape, TapeNumber(1));
        ctx.pending.apply_reserve(SlotNumber(32), tape, row);
        confirm_write(&ctx, &reserved);

        let found = track_by_name(&ctx, tape, NAME).await;

        assert_eq!(found.expect("write on the new tape"), reserved.state);
    }

    // a track's name comes from its per-track row once final, and from its
    // pending registration before that
    #[tokio::test]
    async fn name_found() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let stored = named_write(tape, 5, NAME);
        let confirmed = named_write(tape, 6, b"photos/b.jpg");
        store_write(&ctx, &stored);
        confirm_write(&ctx, &confirmed);

        let final_name = name_of(&ctx, stored.state.address()).await.expect("final name");
        let pending_name = name_of(&ctx, confirmed.state.address()).await.expect("pending name");

        assert_eq!(final_name.name, NAME);
        assert_eq!(final_name.content_type, ContentType::ImageJpeg);
        assert_eq!(pending_name.name, b"photos/b.jpg");
        assert_eq!(pending_name.content_type, ContentType::ImageJpeg);
    }

    // a `Chunk` leaf has no name, final or pending, and an address with no
    // track has none
    #[tokio::test]
    async fn name_missing() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let mut stored = named_write(tape, 5, NAME);
        let mut confirmed = named_write(tape, 6, NAME);
        stored.state.key_kind = KeyKind::Chunk as u8;
        confirmed.state.key_kind = KeyKind::Chunk as u8;
        store_write(&ctx, &stored);
        confirm_write(&ctx, &confirmed);

        let final_name = name_of(&ctx, stored.state.address()).await;
        let pending_name = name_of(&ctx, confirmed.state.address()).await;
        let unknown = name_of(&ctx, Address::new_unique()).await;

        assert!(matches!(final_name, Err(RouteError::NotFound)));
        assert!(matches!(pending_name, Err(RouteError::NotFound)));
        assert!(matches!(unknown, Err(RouteError::NotFound)));
    }

    // a track's name is not found once the track is deleted, invalidated or
    // has left its tape, while its per-track name row waits for the sweep
    #[tokio::test]
    async fn name_hidden() {
        let ctx = test_context().await;
        let (tape, _) = seed_tape(&ctx);
        let deleted = named_write(tape, 5, NAME);
        let invalidated = named_write(tape, 6, b"photos/b.jpg");
        let left = named_write(tape, 7, b"photos/c.jpg");
        let kept = named_write(tape, 8, b"photos/d.jpg");
        for write in [&deleted, &invalidated, &left, &kept] {
            store_write(&ctx, write);
        }
        let epoch = EpochNumber(3);
        apply_final(
            &ctx,
            &[
                ReplayableEvent::DeleteTrack { track: deleted.state.address(), epoch },
                ReplayableEvent::InvalidateTrack { track: invalidated.state.address(), epoch },
            ],
        );

        let deleted_name = name_of(&ctx, deleted.state.address()).await;
        let invalidated_name = name_of(&ctx, invalidated.state.address()).await;
        let live_name = name_of(&ctx, left.state.address()).await;

        assert!(matches!(deleted_name, Err(RouteError::NotFound)));
        assert!(matches!(invalidated_name, Err(RouteError::NotFound)));
        assert_eq!(live_name.expect("name before the rewind").name, b"photos/c.jpg");

        let mut row = ctx.store.get_tape(tape).expect("get tape").expect("tape row");
        row.tree_start = kept.state.track_number;
        ctx.store.put_tape(tape, row).expect("put tape");

        let left_name = name_of(&ctx, left.state.address()).await;
        let kept_name = name_of(&ctx, kept.state.address()).await;

        assert!(matches!(left_name, Err(RouteError::NotFound)));
        assert_eq!(kept_name.expect("name on the tape").name, b"photos/d.jpg");
        for write in [&deleted, &invalidated, &left] {
            let name_row = ctx.store.get_object_metadata(write.state.address()).expect("name row");
            assert!(name_row.is_some());
        }
    }

    // both name routes refuse a caller with no stake once the node sets an
    // access threshold, as the object listing does
    #[tokio::test]
    async fn names_gated() {
        let ctx = test_context().await;
        set_access_threshold(&ctx);
        let (tape, _) = seed_tape(&ctx);
        let write = named_write(tape, 5, NAME);
        store_write(&ctx, &write);

        let by_name = track_by_name(&ctx, tape, NAME).await;
        let name = name_of(&ctx, write.state.address()).await;

        assert!(matches!(by_name, Err(RouteError::Forbidden(_))));
        assert!(matches!(name, Err(RouteError::Forbidden(_))));
    }

    // find_track ignores uncertified KeyKind::Share tracks so staged keyrings stay hidden until certified
    #[tokio::test]
    async fn find_skips_uncertified_share() {
        let ctx = test_context().await;
        let (tape, tracks) = seed_tape(&ctx);
        let keyring_hash = Hash::from([0x77; 32]);

        // Unreadable KeyKind::Share (invalidated) in store alone -> NotFound.
        let uncertified_only_hash = Hash::from([0x88; 32]);
        let uncertified_only = CompressedTrack {
            track_number: TrackNumber(5),
            key_hash: uncertified_only_hash,
            key_kind: KeyKind::Share as u8,
            state: TrackState::Invalidated as u8,
            flags: TrackFlags::PRIVATE as u8,
            ..tracks[0]
        };
        ctx.store
            .put_track(uncertified_only.address(), uncertified_only)
            .expect("put invalidated share");

        // Certified v0 + newer forged inline-uncertified replacement at the same keyring_hash.
        let certified_share = CompressedTrack {
            track_number: TrackNumber(6),
            key_hash: keyring_hash,
            key_kind: KeyKind::Share as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::PRIVATE as u8,
            ..tracks[0]
        };
        ctx.store
            .put_track(certified_share.address(), certified_share)
            .expect("put certified share");

        let pending_uncertified = CompressedTrack {
            track_number: TrackNumber(7),
            key_hash: keyring_hash,
            key_kind: KeyKind::Share as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Registered as u8,
            flags: TrackFlags::PRIVATE as u8,
            ..tracks[0]
        };
        ctx.pending.apply_register(
            SlotNumber(20),
            pending_uncertified.address(),
            pending_uncertified,
            BlobData::Inline(vec![1, 2, 3]),
        );

        let call_find = |key_hash, version| {
            let ctx = ctx.clone();
            async move {
                let request = wincode::serialize(&FindTrackRequest {
                    key_hash,
                    key_kind: KeyKind::Share as u8,
                    version,
                })
                .expect("encode");
                let response = find_track::<_, _, _>(
                    State(AppState { context: ctx }),
                    MaybeStakedPeer(None),
                    Path(tape.to_string()),
                    Bytes::from(request),
                )
                .await?
                .into_response();
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let found: TrackResponse = wincode::deserialize(&body).expect("decode");
                Ok::<_, RouteError>(CompressedTrack::unpack(found.track))
            }
        };

        // Uncertified-only keyring returns NotFound for both Latest and explicit Number.
        assert!(matches!(
            call_find(uncertified_only_hash, FindTrackVersion::Latest).await,
            Err(RouteError::NotFound)
        ));
        assert!(matches!(
            call_find(uncertified_only_hash, FindTrackVersion::Number(TrackNumber(5))).await,
            Err(RouteError::NotFound)
        ));

        // Latest returns the certified track (6), skipping uncertified pending track (7).
        assert_eq!(
            call_find(keyring_hash, FindTrackVersion::Latest)
                .await
                .expect("certified share")
                .track_number,
            TrackNumber(6)
        );

        // Once track (7) is finalized and certified in the store, Latest returns track (7).
        let mut certified = pending_uncertified;
        certified.state = TrackState::Certified as u8;
        ctx.pending.drop_slot(SlotNumber(20));
        ctx.store
            .put_track(certified.address(), certified)
            .expect("store certified");
        assert_eq!(
            call_find(keyring_hash, FindTrackVersion::Latest)
                .await
                .expect("newly certified share")
                .track_number,
            TrackNumber(7)
        );
    }
}
