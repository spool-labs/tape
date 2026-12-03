use std::collections::BTreeMap;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Uri};
use axum::response::IntoResponse;
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::TRACK_TREE_HEIGHT;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof, KeyKind};
use tape_core::types::TrackNumber;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_crypto::merkle::{MerkleLeafTree, hash_leaf};
use tape_node::features::block::pending_tracks::PendingTracks;
use tape_protocol::Api;
use tape_protocol::api::{
    FindTrackByNameRequest, FindTrackRequest, ListObjectsRequest, ListObjectsResponse,
    ListTracksByTapeRequest, ListTracksByTapeResponse, ObjectListItem, TrackDataResponse,
    TrackNameResponse, TrackProofResponse, TrackResponse,
};
use tape_store::TapeStore;
use tape_store::error::TapeStoreError;
use tape_store::ops::{
    ObjectListOps, ObjectMetadataOps, TapeOps, TrackOps, object_has_left, track_has_left,
};
use tape_store::types::TapeInfo;

use super::{
    parse_address, tape_with_pending, track_address_by_number, track_data_with_pending,
    track_with_pending,
};
use crate::http::error::RouteError;
use crate::http::handlers::share::authorize_signed_read;
use crate::http::handlers::{binary_response, store_error};
use crate::http::state::AppState;

const MAX_TRACK_SCAN_LIMIT: usize = u32::MAX as usize;
const MAX_OBJECT_LIST_LIMIT: usize = 1_000;

pub async fn get_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let track_addr = parse_address(&track_id, "track id")?;
    let track = track_with_pending(&state, track_addr)?.ok_or(RouteError::NotFound)?;

    binary_response(&TrackResponse {
        track: track.pack(),
    })
}

pub async fn get_track_data<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(track_id): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Result<impl IntoResponse, RouteError> {
    let track_addr = parse_address(&track_id, "track id")?;
    let track = track_with_pending(&state, track_addr)?.ok_or(RouteError::NotFound)?;

    // This gateway's own store serves the blob metadata, so an admitted caller needs no node token.
    authorize_signed_read(&state, &headers, &method, uri.path(), &track, None)?;

    let data = track_data_with_pending(&state, track_addr, track.tape)?.ok_or(RouteError::NotFound)?;

    binary_response(&TrackDataResponse { data })
}

pub async fn get_track_proof<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let track_addr = parse_address(&track_id, "track id")?;
    let track = track_with_pending(&state, track_addr)?.ok_or(RouteError::NotFound)?;

    // A pending rewind or renew moves the tree's start, and a track written
    // after it sits in the new tree.
    let tape = tape_with_pending(&state, track.tape)?.ok_or(RouteError::NotFound)?;

    let pending_tracks = state.context.pending.registered_tracks_by_tape(track.tape);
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

    if leaf_count == 0 || leaf_count > (1usize << TRACK_TREE_HEIGHT) || track_index >= leaf_count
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

    for tape_track in merge_pending_tape_tracks(&state, Some(&tape), disk_tracks, pending_tracks) {
        let Some(index) = (tape_track.track_number.0 as usize).checked_sub(tree_start) else {
            continue;
        };
        if index < leaf_count {
            leaves[index] = tape_track.get_hash();
        }
    }

    let proof: [Hash; TRACK_TREE_HEIGHT] = MerkleLeafTree::new(&leaves, TRACK_TREE_HEIGHT)
        .and_then(|tree| tree.proof_at_n::<{ TRACK_TREE_HEIGHT }>(track_index))
        .map_err(|_| RouteError::Internal("invalid track proof".into()))?;

    binary_response(&TrackProofResponse {
        proof: CompressedTrackProof {
            state: track,
            proof,
        }
        .pack(),
    })
}

/// Give the name and content type a track was written with
pub async fn get_track_name<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(track_id): Path<String>,
) -> Result<impl IntoResponse, RouteError> {
    let track_addr = parse_address(&track_id, "track id")?;

    // A gateway serves nothing for a track that left its tape.
    let track = track_with_pending(&state, track_addr)?.ok_or(RouteError::NotFound)?;

    let store = state.context.store.as_ref();
    let response = track_name(store, state.context.pending.as_ref(), &track)
        .map_err(store_error)?
        .ok_or(RouteError::NotFound)?;

    binary_response(&response)
}

pub async fn get_track_by_number<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path((tape_id, track_number)): Path<(String, u64)>,
) -> Result<impl IntoResponse, RouteError> {
    let tape = parse_address(&tape_id, "tape id")?;
    let track_addr = track_address_by_number(&state, tape, TrackNumber(track_number))?
        .ok_or(RouteError::NotFound)?;
    let track = track_with_pending(&state, track_addr)?.ok_or(RouteError::NotFound)?;

    binary_response(&TrackResponse {
        track: track.pack(),
    })
}

pub async fn find_track<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {
    let tape = parse_address(&tape_id, "tape id")?;
    let request: FindTrackRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("find track request: {error}")))?;
    let key_kind = request
        .key_kind_enum()
        .ok_or_else(|| RouteError::BadRequest("find track request: unknown key_kind".into()))?;

    let track = find_track_in(
        state.context.store.as_ref(),
        state.context.pending.as_ref(),
        tape,
        &request,
        key_kind,
    )
    .map_err(store_error)?
    .ok_or(RouteError::NotFound)?;

    binary_response(&TrackResponse {
        track: track.pack(),
    })
}

fn find_track_in<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    request: &FindTrackRequest,
    key_kind: KeyKind,
) -> Result<Option<CompressedTrack>, TapeStoreError> {
    let pending_tracks = pending.registered_tracks_by_tape(tape);
    // The row has the number of the tape at this address now, and the tracks
    // from its tree's start on are the ones the tape holds.
    let tape_row = pending.apply_to_tape(tape, store.get_tape(tape)?);
    let disk_tracks = match &tape_row {
        Some(tape_row) => store.iter_tracks_by_tape_from(
            tape,
            tape_row.id,
            tape_row.tree_start.checked_prev(),
            MAX_TRACK_SCAN_LIMIT,
        )?,
        None => Vec::new(),
    };
    // A file track and its chunk tracks hold one `key_hash`, and `key_kind` tells them apart.
    // Keyring tracks (`KeyKind::Share`) must be certified before `find_track` returns them so
    // an in-progress `Prepare` (`K_next`) is never exposed before certification.
    let mut matches =
        merge_pending_tape_tracks_in(pending, tape_row.as_ref(), disk_tracks, pending_tracks)
            .into_iter()
            .filter(|track| track.key_hash == request.key_hash)
            .filter(|track| track.key_kind_enum() == Some(key_kind))
            .filter(|track| key_kind != KeyKind::Share || track.is_certified())
            .collect::<Vec<_>>();
    matches.sort_by_key(|track| track.track_number.0);

    Ok(match request.version {
        tape_protocol::api::ops::FindTrackVersion::Latest => matches.pop(),
        tape_protocol::api::ops::FindTrackVersion::Number(track_number) => matches
            .into_iter()
            .find(|track| track.track_number == track_number),
    })
}

/// Find the newest track written under a name on a tape
pub async fn find_track_by_name<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {
    let tape = parse_address(&tape_id, "tape id")?;
    let request: FindTrackByNameRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("find track by name request: {error}")))?;

    let store = state.context.store.as_ref();
    let track = track_by_name(store, state.context.pending.as_ref(), tape, &request.name)
        .map_err(store_error)?
        .ok_or(RouteError::NotFound)?;

    binary_response(&TrackResponse {
        track: track.pack(),
    })
}

pub async fn list_tracks_by_tape<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {
    let tape = parse_address(&tape_id, "tape id")?;
    let request: ListTracksByTapeRequest = wincode::deserialize(&body)
        .map_err(|error| RouteError::BadRequest(format!("list tracks request: {error}")))?;
    let limit = (request.limit as usize).clamp(1, MAX_TRACK_SCAN_LIMIT);

    let pending_tracks = state.context.pending.registered_tracks_by_tape(tape);
    let disk_limit = limit
        .saturating_add(pending_tracks.len())
        .saturating_add(1)
        .min(MAX_TRACK_SCAN_LIMIT);
    // The row has the number of the tape at this address now, and the tracks
    // from its tree's start on are the ones the tape holds.
    let tape_row = tape_with_pending(&state, tape)?;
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

    let mut tracks =
        merge_pending_tape_tracks(&state, tape_row.as_ref(), disk_tracks, pending_tracks);
    if let Some(cursor) = request.cursor {
        tracks.retain(|track| track.track_number > cursor);
    }

    tracks.sort_by_key(|track| track.track_number.0);
    // The cursor is the last track sent, since the next page starts after it.
    let next_cursor = (tracks.len() > limit).then(|| tracks[limit - 1].track_number);
    let tracks = tracks
        .into_iter()
        .take(limit)
        .map(|track| track.pack())
        .collect();

    binary_response(&ListTracksByTapeResponse {
        tracks,
        next_cursor,
    })
}

pub async fn list_objects<Db: Store, Cluster: Api, Blockchain: Rpc>(
    State(state): State<AppState<Db, Cluster, Blockchain>>,
    Path(tape_id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, RouteError> {
    let bucket = parse_address(&tape_id, "tape id")?;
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
    let tape_row = tape_with_pending(&state, bucket)?;

    let objects = page
        .objects
        .into_iter()
        .filter(|(_, entry)| !object_has_left(tape_row.as_ref(), entry))
        .map(|(name, entry)| ObjectListItem {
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
        })
        .collect();

    binary_response(&ListObjectsResponse {
        objects,
        common_prefixes: page.common_prefixes,
        next_cursor: page.next,
        is_truncated: page.is_truncated,
    })
}

/// A tape's stored tracks with its pending ones folded in. `tape_row` is the
/// row at the tape's address, and a pending track that has left it is dropped:
/// one written before a rewind or a close that is itself still pending.
fn merge_pending_tape_tracks<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape_row: Option<&TapeInfo>,
    disk_tracks: Vec<CompressedTrack>,
    pending_tracks: Vec<(Address, CompressedTrack)>,
) -> Vec<CompressedTrack> {
    merge_pending_tape_tracks_in(
        state.context.pending.as_ref(),
        tape_row,
        disk_tracks,
        pending_tracks,
    )
}

fn merge_pending_tape_tracks_in(
    pending: &PendingTracks,
    tape_row: Option<&TapeInfo>,
    disk_tracks: Vec<CompressedTrack>,
    pending_tracks: Vec<(Address, CompressedTrack)>,
) -> Vec<CompressedTrack> {
    let mut by_number = BTreeMap::new();

    for disk_track in disk_tracks {
        let track_addr = disk_track.address();
        if let Some(track) = pending.apply_to_track(track_addr, Some(disk_track)) {
            by_number.insert(track.track_number, track);
        }
    }

    for (_, track) in pending_tracks {
        if !track_has_left(tape_row, &track) {
            by_number.insert(track.track_number, track);
        }
    }

    by_number.into_values().collect()
}

/// The name a track was written with, from its per-track row or its pending registration
fn track_name<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    track: &CompressedTrack,
) -> Result<Option<TrackNameResponse>, TapeStoreError> {
    // The name row outlives an invalidate, and the object listing has no entry for the track.
    if track.is_invalidated() {
        return Ok(None);
    }
    let track_addr = track.address();

    // A track that is confirmed and not yet final has no row, and its pending
    // registration holds the name.
    let response = match store.get_object_metadata(track_addr)? {
        Some(row) => TrackNameResponse { name: row.name, content_type: row.content_type },
        None => {
            let Some(object) = pending.get_track_object(track_addr) else {
                return Ok(None);
            };
            TrackNameResponse { name: object.name, content_type: object.content_type }
        }
    };

    Ok(Some(response))
}

/// The newest track written under a name on a tape, final or confirmed
fn track_by_name<Db: Store>(
    store: &TapeStore<Db>,
    pending: &PendingTracks,
    tape: Address,
    name: &[u8],
) -> Result<Option<CompressedTrack>, TapeStoreError> {
    // The row has the number of the tape at this address now, with a pending
    // close, rewind or renew folded in.
    let tape_row = pending.apply_to_tape(tape, store.get_tape(tape)?);

    // The name index holds final tracks only. A write that is confirmed and
    // not yet final resolves through the pending tracks, certified or not, as
    // it does on a node. The pending tracks are read before the store, since
    // a write moves from them to it.
    let confirmed = pending.get_named_track(tape, tape_row.as_ref(), name);

    let stored = match store.get_object_entry(tape, name)? {
        Some(entry) => pending.apply_to_track(entry.track, store.get_track(entry.track)?),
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

    Ok(newest)
}

#[cfg(test)]
mod tests {
    use tape_store_memory::MemoryStore;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::snapshot::replay::{ReplayTrack, ReplayTrackObject, ReplayableEvent};
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{ContentType, EpochNumber, SlotNumber, StorageUnits, TapeNumber};
    use tape_crypto::hash::hash;
    use tape_node::features::store::apply::{apply_slot, DeletePolicy};

    use super::*;

    const NAME: &[u8] = b"photos/a.jpg";
    const OTHER_NAME: &[u8] = b"photos/b.jpg";
    const TAPE_NUMBER: TapeNumber = TapeNumber(1);

    /// A gateway's store and pending tracks, with one tape reserved
    struct Shelf {
        tape: Address,
        store: TapeStore<MemoryStore>,
        pending: PendingTracks,
    }

    impl Shelf {
        fn new() -> Self {
            let shelf = Self {
                tape: Address::new_unique(),
                store: TapeStore::new(MemoryStore::new()),
                pending: PendingTracks::new(),
            };
            shelf.put_tape_row(TrackNumber(0));

            shelf
        }

        fn put_tape_row(&self, tree_start: TrackNumber) {
            let row = TapeInfo {
                tree_start,
                ..TapeInfo::new(TAPE_NUMBER, 0, EpochNumber(100), TrackNumber(0))
            };
            self.store.put_tape(self.tape, row).expect("tape row");
        }

        /// A certified inline track written under `name` at one number on the tape
        fn named_write(&self, number: u64, name: &[u8]) -> ReplayTrack {
            ReplayTrack {
                state: CompressedTrack {
                    tape: self.tape,
                    tape_number: TAPE_NUMBER,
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
        fn store_write(&self, write: &ReplayTrack) {
            let events = [ReplayableEvent::Track(write.clone())];
            apply_slot(
                &self.store,
                SlotNumber(20),
                None,
                &events,
                TAPENET_PROFILE,
                DeletePolicy::AtOnce,
            )
            .expect("apply write");
        }

        /// Hold a write the way a block that is confirmed and not yet final does
        fn confirm_write(&self, write: &ReplayTrack) {
            self.pending.apply_register_with_object(
                SlotNumber(30),
                write.state.address(),
                write.state,
                BlobData::Inline(vec![]),
                write.object.clone(),
                None,
            );
        }

        fn track_by_name(&self, name: &[u8]) -> Option<CompressedTrack> {
            track_by_name(&self.store, &self.pending, self.tape, name).expect("lookup by name")
        }

        fn name_of(&self, write: &ReplayTrack) -> Option<TrackNameResponse> {
            track_name(&self.store, &self.pending, &write.state).expect("name of a track")
        }
    }

    // a lookup by name returns the final track the name index holds
    #[test]
    fn lookup_final() {
        let shelf = Shelf::new();
        let write = shelf.named_write(5, NAME);
        shelf.store_write(&write);

        let found = shelf.track_by_name(NAME);

        assert_eq!(found, Some(write.state));
    }

    // a lookup by name finds a track that is confirmed and not yet final, and
    // the newer write under the name wins over the final one
    #[test]
    fn lookup_pending() {
        let shelf = Shelf::new();
        let older = shelf.named_write(5, NAME);
        let newer = shelf.named_write(6, NAME);

        shelf.confirm_write(&newer);
        assert_eq!(shelf.track_by_name(NAME), Some(newer.state));

        shelf.store_write(&older);
        assert_eq!(shelf.track_by_name(NAME), Some(newer.state));

        shelf.pending.drop_slot(SlotNumber(30));
        assert_eq!(shelf.track_by_name(NAME), Some(older.state));
    }

    // a lookup by name finds a confirmed write before its certify and after
    // it, as a node does, ahead of the older final write under the name
    #[test]
    fn lookup_uncertified() {
        let shelf = Shelf::new();
        let older = shelf.named_write(5, NAME);
        let mut newer = shelf.named_write(6, NAME);
        newer.state.value_kind = ValueKind::Coded as u8;
        newer.state.state = TrackState::Registered as u8;
        let certified = CompressedTrack { state: TrackState::Certified as u8, ..newer.state };
        shelf.store_write(&older);

        shelf.confirm_write(&newer);
        assert_eq!(shelf.track_by_name(NAME), Some(newer.state));

        shelf.pending.apply_certify(SlotNumber(31), newer.state.address());
        assert_eq!(shelf.track_by_name(NAME), Some(certified));
    }

    // a lookup by name has nothing for a name no track was written under
    #[test]
    fn lookup_unknown() {
        let shelf = Shelf::new();
        shelf.store_write(&shelf.named_write(5, NAME));

        assert_eq!(shelf.track_by_name(OTHER_NAME), None);
    }

    // a lookup by name has nothing for a `Chunk` leaf, which gets no name index row
    #[test]
    fn lookup_chunk() {
        let shelf = Shelf::new();
        let mut stored = shelf.named_write(5, NAME);
        let mut confirmed = shelf.named_write(6, OTHER_NAME);
        stored.state.key_kind = KeyKind::Chunk as u8;
        confirmed.state.key_kind = KeyKind::Chunk as u8;
        shelf.store_write(&stored);
        shelf.confirm_write(&confirmed);

        assert_eq!(shelf.track_by_name(NAME), None);
        assert_eq!(shelf.track_by_name(OTHER_NAME), None);
    }

    // a lookup by name hides a final track and a confirmed one that left the
    // tape in a rewind, while their rows wait for the sweep
    #[test]
    fn lookup_left() {
        let shelf = Shelf::new();
        let stored = shelf.named_write(5, NAME);
        let confirmed = shelf.named_write(6, OTHER_NAME);
        shelf.store_write(&stored);
        shelf.confirm_write(&confirmed);

        shelf.put_tape_row(TrackNumber(7));

        assert_eq!(shelf.track_by_name(NAME), None);
        assert_eq!(shelf.track_by_name(OTHER_NAME), None);
        assert!(shelf.store.get_object_entry(shelf.tape, NAME).expect("entry").is_some());
    }

    // a track's name comes from its per-track row once final, and from its
    // pending registration before that
    #[test]
    fn name_found() {
        let shelf = Shelf::new();
        let stored = shelf.named_write(5, NAME);
        let confirmed = shelf.named_write(6, OTHER_NAME);
        shelf.store_write(&stored);
        shelf.confirm_write(&confirmed);

        let final_name = shelf.name_of(&stored).expect("final name");
        let pending_name = shelf.name_of(&confirmed).expect("pending name");

        assert_eq!(final_name.name, NAME);
        assert_eq!(final_name.content_type, ContentType::ImageJpeg);
        assert_eq!(pending_name.name, OTHER_NAME);
        assert_eq!(pending_name.content_type, ContentType::ImageJpeg);
    }

    // an invalidated track has no name, as on a node, while its per-track name
    // row waits for the sweep
    #[test]
    fn name_invalidated() {
        let shelf = Shelf::new();
        let write = shelf.named_write(5, NAME);
        shelf.store_write(&write);
        let track = write.state.address();
        let events = [ReplayableEvent::InvalidateTrack { track, epoch: EpochNumber(3) }];
        apply_slot(
            &shelf.store,
            SlotNumber(21),
            None,
            &events,
            TAPENET_PROFILE,
            DeletePolicy::AtOnce,
        )
        .expect("apply invalidate");
        let stored = shelf.store.get_track(track).expect("get track").expect("track row");

        let name = track_name(&shelf.store, &shelf.pending, &stored).expect("name of a track");

        assert!(stored.is_invalidated());
        assert_eq!(name, None);
        assert!(shelf.store.get_object_metadata(track).expect("name row").is_some());
    }

    // a `Chunk` leaf has no name, final or pending, and an address with no
    // track has none
    #[test]
    fn name_missing() {
        let shelf = Shelf::new();
        let mut stored = shelf.named_write(5, NAME);
        let mut confirmed = shelf.named_write(6, NAME);
        stored.state.key_kind = KeyKind::Chunk as u8;
        confirmed.state.key_kind = KeyKind::Chunk as u8;
        shelf.store_write(&stored);
        shelf.confirm_write(&confirmed);
        let unknown = shelf.named_write(7, NAME);

        assert_eq!(shelf.name_of(&stored), None);
        assert_eq!(shelf.name_of(&confirmed), None);
        assert_eq!(shelf.name_of(&unknown), None);
    }

    // find_track returns certified KeyKind::Share keyrings and ignores uncertified ones
    #[test]
    fn find_track_share_requires_certified() {
        use tape_protocol::api::ops::FindTrackVersion;

        let shelf = Shelf::new();
        let key_hash = tape_core::share::keyring_key_hash(hash(b"photos/"), 1);

        let mut registered = shelf.named_write(1, b"");
        registered.state.key_hash = key_hash;
        registered.state.key_kind = KeyKind::Share as u8;
        registered.state.value_kind = ValueKind::Coded as u8;
        registered.state.state = TrackState::Registered as u8;
        registered.state.flags = TrackFlags::PRIVATE as u8;
        registered.object = None;

        // Uncertified pending KeyKind::Share is invisible to both Latest and Number lookups.
        shelf.confirm_write(&registered);
        let latest_req = FindTrackRequest {
            key_hash,
            key_kind: KeyKind::Share as u8,
            version: FindTrackVersion::Latest,
        };
        let number_req = FindTrackRequest {
            key_hash,
            key_kind: KeyKind::Share as u8,
            version: FindTrackVersion::Number(TrackNumber(1)),
        };
        assert_eq!(
            find_track_in(&shelf.store, &shelf.pending, shelf.tape, &latest_req, KeyKind::Share)
                .expect("find"),
            None,
        );
        assert_eq!(
            find_track_in(&shelf.store, &shelf.pending, shelf.tape, &number_req, KeyKind::Share)
                .expect("find"),
            None,
        );

        // Once certified, find_track returns it.
        shelf
            .pending
            .apply_certify(SlotNumber(31), registered.state.address());
        let certified = CompressedTrack {
            state: TrackState::Certified as u8,
            ..registered.state
        };
        assert_eq!(
            find_track_in(&shelf.store, &shelf.pending, shelf.tape, &latest_req, KeyKind::Share)
                .expect("find"),
            Some(certified),
        );

        // A newer uncertified keyring at the same key_hash does not shadow the certified one.
        let mut newer_uncertified = registered.clone();
        newer_uncertified.state.track_number = TrackNumber(2);
        shelf.confirm_write(&newer_uncertified);
        assert_eq!(
            find_track_in(&shelf.store, &shelf.pending, shelf.tape, &latest_req, KeyKind::Share)
                .expect("find"),
            Some(certified),
        );

        // By contrast, non-Share (Name) tracks still return uncertified registrations.
        let mut uncertified_name = shelf.named_write(3, NAME);
        uncertified_name.state.value_kind = ValueKind::Coded as u8;
        uncertified_name.state.state = TrackState::Registered as u8;
        shelf.confirm_write(&uncertified_name);
        let name_req = FindTrackRequest {
            key_hash: hash(NAME),
            key_kind: KeyKind::Name as u8,
            version: FindTrackVersion::Latest,
        };
        assert_eq!(
            find_track_in(&shelf.store, &shelf.pending, shelf.tape, &name_req, KeyKind::Name)
                .expect("find"),
            Some(uncertified_name.state),
        );
    }
}
