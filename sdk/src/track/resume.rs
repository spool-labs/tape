//! Matches a write against the tracks on its tape, then finishes, skips or writes it

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::sleep;

use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::Tape;
use tape_core::prelude::{CompressedTrack, StorageUnits, TrackNumber};
use tape_core::spooler::VirtualGroup;
use tape_core::tape::TapeFlags;
use tape_core::track::archive::{TrackArchive, TRACK_TREE_HEIGHT};
use tape_core::track::data::{get_key_hash, BlobDataSlice, KeyInputSlice, TrackMeta};
use tape_core::types::{ContentType, TapeNumber};
use tape_crypto::merkle::{hash_leaf, MerkleLeafTree};
use tape_crypto::prelude::{Address, Hash};
use tape_protocol::{api::{ApiError, ListTracksByTapeReq}, Api};
use tape_retry::{Backoff, RetryConfig};
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::tapedrive::Tapedrive;
use crate::track::plan::{encode_blob, plan_blob, UploadPlan};
use crate::track::query::queryable_peers;
use crate::track::register::{inline_write_fits, to_key_input};
use crate::track::upload::{upload_with_retry, POLL_INTERVAL_MS};
use crate::track::write::{write_encoded_track, write_stored_track};

/// Tracks one listing page of a resumed write asks for
const RESUME_LIST_PAGE: u32 = 1024;

/// What a tape holds, by content address, for a resumed write to match against
pub(crate) struct TapeContents {
    tape_number: TapeNumber,
    tracks: HashMap<Hash, CompressedTrack>,
    flags: u64,
}

impl TapeContents {
    /// List the tape, asking again while the listing trails the chain.
    ///
    /// A peer that has not seen the newest write would hide it, and the resume
    /// would write it twice. A listing that rebuilds the tape's root on chain
    /// is complete. One that never does is used as it is, since a miss only
    /// costs a second track.
    pub(crate) async fn load<Blockchain: Rpc, Cluster: Api>(
        client: &Tapedrive<Blockchain, Cluster>,
        tape: Address,
    ) -> Result<Self, TapedriveError> {
        let mut backoff = Backoff::new(completion_poll_config());
        loop {
            let account = client.get_tape(&tape).await?;
            let flags = TapeFlags::track_flags(account.flags);
            let archive = account.tracks;
            if archive.tree.next_index == 0 {
                return Ok(Self::from_tracks(Vec::new(), flags, account.id));
            }

            // A peer may still list tracks from before the tape's tree was
            // cleared. They have no leaf, and a write must never match one.
            let mut listed = list_tape(client, tape).await?;
            listed.retain(|track| archive.position(track.track_number).is_some());

            if listed_root(&listed, &archive, account.is_system()) == Some(archive.tree.root()) {
                return Ok(Self::from_tracks(listed, flags, account.id));
            }
            match backoff.next_delay() {
                Some(delay) => sleep(delay).await,
                None => return Ok(Self::from_tracks(listed, flags, account.id)),
            }
        }
    }

    /// Of the tracks with one content, the certified one with the highest
    /// number stays, or the highest-numbered when none is certified, so an
    /// unfinished write gets finished.
    pub(crate) fn from_tracks(
        listed: Vec<CompressedTrack>,
        flags: u64,
        tape_number: TapeNumber,
    ) -> Self {
        let mut tracks: HashMap<Hash, CompressedTrack> = HashMap::new();
        for track in listed {
            let held = tracks.entry(track.content_address()).or_insert(track);
            if track.is_certified() || !held.is_certified() {
                *held = track;
            }
        }
        Self { tracks, flags, tape_number }
    }

    /// Find the track that holds an inline write of these bytes with this key input
    pub(crate) fn find_inline(
        &self,
        tape: Address,
        key_input: KeyInputSlice<'_>,
        data: &[u8],
        flags: u64,
    ) -> Result<Option<CompressedTrack>, TapedriveError> {
        let flags = self.track_flags(flags);
        let content = inline_content_address(tape, self.tape_number, key_input, data, flags)?;

        Ok(self.tracks.get(&content).copied())
    }

    /// Find the track that holds a coded write of this plan with this key input
    pub(crate) fn find_coded(
        &self,
        tape: Address,
        key_input: KeyInputSlice<'_>,
        plan: &UploadPlan,
        flags: u64,
    ) -> Result<Option<CompressedTrack>, TapedriveError> {
        let flags = self.track_flags(flags);
        let content = coded_content_address(tape, self.tape_number, key_input, plan, flags)?;

        Ok(self.tracks.get(&content).copied())
    }

    /// The tape's numeric identifier from chain.
    pub(crate) fn tape_number(&self) -> TapeNumber {
        self.tape_number
    }

    /// A write lands with the tape's flags added, and a content-address
    /// lookup has to match that
    pub(crate) fn track_flags(&self, flags: u64) -> u64 {
        flags | self.flags
    }
}

/// Write a track unless the tape already holds this content, which is then
/// finished or returned as it is.
pub(crate) async fn resume_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
    flags: u64,
) -> Result<CompressedTrack, TapedriveError> {
    let tape = tape_key.address();
    let contents = TapeContents::load(client, tape).await?;
    let flags = contents.track_flags(flags);
    let size = StorageUnits::from_bytes(data.len() as u64);
    let key_input = to_key_input(name, content_type, size);

    if inline_write_fits(key_input.as_slice(), data.len()) {
        // Inline tracks certify at register, so one found is complete.
        return match contents.find_inline(tape, key_input.as_slice(), data, flags)? {
            Some(existing) => Ok(existing),
            None => write_stored_track(
                client,
                tape_key,
                Some(contents.tape_number),
                name,
                content_type,
                data,
                None,
                flags,
            )
            .await,
        };
    }

    let plan = encode_blob(client, data.to_vec(), Operation::Write).await?;
    match contents.find_coded(tape, key_input.as_slice(), &plan, flags)? {
        Some(existing) => {
            client.report(Step::Planned { kind: UnitKind::Track, sizes: vec![size] });
            finish_coded_track(client, tape_key, existing, &plan, Operation::Write, LONE_UNIT).await
        }
        None => write_encoded_track(
            client,
            tape_key,
            Some(contents.tape_number),
            name,
            content_type,
            data,
            Some(plan),
            flags,
        )
        .await,
    }
}

/// Complete a matching but incomplete coded track in place: return it if already
/// certified, else upload any missing slices.
///
/// `unit` is the track's unit in its transfer's plan, which the client's
/// progress hears as skipped or as stored and done.
pub(crate) async fn finish_coded_track<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    existing: CompressedTrack,
    plan: &UploadPlan,
    operation: Operation,
    unit: usize,
) -> Result<CompressedTrack, TapedriveError> {
    if existing.is_certified() {
        client.report(Step::Skipped { unit });
        return Ok(existing);
    }
    let address = existing.address();
    client.report(Step::Storing { unit, track: address });
    upload_with_retry(client, operator, &existing, plan, operation).await?;
    client.report(Step::Done { track: address });
    Ok(existing)
}

fn completion_poll_config() -> RetryConfig {
    RetryConfig {
        base_delay: Duration::from_millis(POLL_INTERVAL_MS),
        max_delay: Duration::from_millis(POLL_INTERVAL_MS),
        max_retries: Some(40),
    }
}

/// The content address of a coded track registered with this plan and key input
pub(crate) fn coded_content_address(
    tape: Address,
    tape_number: TapeNumber,
    key_input: KeyInputSlice<'_>,
    plan: &UploadPlan,
    flags: u64,
) -> Result<Hash, TapedriveError> {
    let meta = get_coded_meta(plan)?;
    content_address(tape, tape_number, key_input, &meta, flags)
}

/// The content address of an inline track holding these bytes with this key input
pub(crate) fn inline_content_address(
    tape: Address,
    tape_number: TapeNumber,
    key_input: KeyInputSlice<'_>,
    data: &[u8],
    flags: u64,
) -> Result<Hash, TapedriveError> {
    content_address(tape, tape_number, key_input, &TrackMeta::inline(data), flags)
}

/// Get the metadata of a coded track registered with this plan
pub(crate) fn get_coded_meta(plan: &UploadPlan) -> Result<TrackMeta, TapedriveError> {
    BlobDataSlice::Coded(plan_blob(plan))
        .meta(plan.profile)
        .ok_or_else(|| TapedriveError::Encoding("coded blob has no commitment".into()))
}

/// The content address a track with this key input and value gets on `tape`
fn content_address(
    tape: Address,
    tape_number: TapeNumber,
    key_input: KeyInputSlice<'_>,
    meta: &TrackMeta,
    flags: u64,
) -> Result<Hash, TapedriveError> {
    let (key_kind, key_hash) = get_key_hash(key_input, meta.value_hash);
    // a write carries 64-bit flags, and a leaf holds one byte of them
    let Ok(flags) = u8::try_from(flags) else {
        return Err(TapedriveError::InvalidArgument(
            "the write carries flags a leaf can't hold".into(),
        ));
    };
    let track = CompressedTrack {
        tape,
        tape_number,
        track_number: TrackNumber(0),
        size: meta.size,
        group: VirtualGroup(0),
        key_hash,
        value_hash: meta.value_hash,
        key_kind: key_kind as u8,
        value_kind: meta.value_kind as u8,
        state: meta.state as u8,
        flags,
        reserved: [0; 4],
    };

    Ok(track.content_address())
}

/// Load every track on a tape and verify that the listing reconstructs the on-chain
/// `Tape.tracks` Merkle root, trying multiple peers so a single rogue node cannot hide tracks.
pub(crate) async fn load_verified_tracks<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: Address,
) -> Result<(Tape, Vec<CompressedTrack>), TapedriveError> {
    let mut backoff = Backoff::new(completion_poll_config());
    loop {
        let account = client.get_tape(&tape).await?;
        let archive = account.tracks;
        if archive.tree.next_index == 0 {
            return Ok((account, Vec::new()));
        }

        let peers = queryable_peers(client).await?;
        let ordered = client.reputation.order(&peers);
        let mut last_error: Option<TapedriveError> = None;

        for node in ordered {
            match list_tape_from_peer(client, node, tape).await {
                Ok(mut listed) => {
                    listed.retain(|track| archive.position(track.track_number).is_some());
                    if listed_root(&listed, &archive, account.is_system())
                        == Some(archive.tree.root())
                    {
                        return Ok((account, listed));
                    }
                    last_error = Some(TapedriveError::Peer(ApiError::StaleTrackProof));
                }
                Err(error) => last_error = Some(error),
            }
        }

        match backoff.next_delay() {
            Some(delay) => sleep(delay).await,
            None => {
                return Err(last_error.unwrap_or_else(|| {
                    TapedriveError::Peer(ApiError::Other(
                        "no peer returned a Merkle-verified track listing for this tape".into(),
                    ))
                }));
            }
        }
    }
}

/// Every track on a tape from one specific peer, in track-number order
async fn list_tape_from_peer<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    node: Address,
    tape: Address,
) -> Result<Vec<CompressedTrack>, TapedriveError> {
    let mut tracks = Vec::new();
    let mut cursor = None;
    loop {
        let req = ListTracksByTapeReq {
            tape,
            cursor,
            limit: RESUME_LIST_PAGE,
        };
        let res = client.api.list_tracks_by_tape(node, &req).await?;
        tracks.extend(res.tracks);
        match res.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(tracks),
        }
    }
}

/// Every track on a tape, in track-number order
async fn list_tape<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: Address,
) -> Result<Vec<CompressedTrack>, TapedriveError> {
    let mut tracks = Vec::new();
    let mut cursor = None;
    loop {
        let (page, next) = client
            .list_tracks_by_tape(&tape, cursor, RESUME_LIST_PAGE)
            .await?;
        tracks.extend(page);
        match next {
            Some(next) => cursor = Some(next),
            None => return Ok(tracks),
        }
    }
}

/// The root the listed tracks give the tape's tree, or nothing when a track
/// sits outside the tree as the chain has it
fn listed_root(
    listed: &[CompressedTrack],
    archive: &TrackArchive,
    is_system: bool,
) -> Option<Hash> {
    let leaf_count = usize::try_from(archive.tree.next_index).ok()?;
    let mut leaves = vec![hash_leaf(&[]); leaf_count];
    for track in listed {
        let position = usize::try_from(archive.position(track.track_number)?).ok()?;
        *leaves.get_mut(position)? = track.onchain_leaf(is_system).get_hash();
    }
    let tree = MerkleLeafTree::new(&leaves, TRACK_TREE_HEIGHT).ok()?;
    Some(tree.root())
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use tape_api::instruction::MAX_INLINE_WRITE;
    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_core::prelude::{ErasureCode, TrackState};
    use tape_core::track::types::{KeyKind, TrackFlags, ValueKind};
    use tape_crypto::hash::hash;

    use crate::testing::blob;
    use crate::track::plan::prepare_plan;

    use super::{
        get_coded_meta, get_key_hash, inline_content_address, listed_root, plan_blob,
        to_key_input, Address, CompressedTrack, ContentType, Hash, KeyInputSlice, StorageUnits,
        TapeContents, TapeNumber, TrackArchive, TrackNumber, UploadPlan, VirtualGroup,
    };

    const NAME: &[u8] = b"films/a.bin";

    fn listed(number: u64) -> CompressedTrack {
        CompressedTrack {
            tape: Address::default(),
            tape_number: TapeNumber(1),
            track_number: TrackNumber(number),
            size: StorageUnits::from_bytes(1),
            group: VirtualGroup(0),
            key_hash: Hash::from([number as u8; 32]),
            value_hash: Hash::default(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        }
    }

    /// The registered leaf a coded write of this plan with this key input leaves on a tape
    fn coded_leaf(tape: Address, key_input: KeyInputSlice<'_>, plan: &UploadPlan) -> CompressedTrack {
        let meta = get_coded_meta(plan).expect("coded metadata");
        let (key_kind, key_hash) = get_key_hash(key_input, meta.value_hash);

        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(0),
            size: meta.size,
            group: VirtualGroup(0),
            key_hash,
            value_hash: meta.value_hash,
            key_kind: key_kind as u8,
            value_kind: meta.value_kind as u8,
            state: meta.state as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        }
    }

    // a resume finds a file's chunk track under the file's `key_hash`, and takes no named track of the same bytes for it
    #[test]
    fn chunk_match() {
        let tape = Address::new_unique();
        let plan = prepare_plan(TAPENET_PROFILE, &blob(MAX_INLINE_WRITE * 4)).expect("plan");
        let named = to_key_input(NAME, ContentType::Unknown, plan.storage_units);
        let chunk = KeyInputSlice::Chunk(hash(NAME));
        let other = KeyInputSlice::Chunk(hash(b"films/b.bin"));
        let flags = TrackFlags::NONE;
        let held = coded_leaf(tape, chunk, &plan);
        let contents = TapeContents::from_tracks(vec![held], flags, held.tape_number);

        let by_chunk = contents.find_coded(tape, chunk, &plan, flags).expect("chunk track");
        let by_name = contents.find_coded(tape, named.as_slice(), &plan, flags).expect("named");
        let by_other = contents.find_coded(tape, other, &plan, flags).expect("other file");

        assert_eq!(by_chunk, Some(held));
        assert_eq!(held.key_hash, coded_leaf(tape, named.as_slice(), &plan).key_hash);
        assert_eq!(by_name, None);
        assert_eq!(by_other, None);
    }

    // a resume finds the file track of a large file with no name under the hash its writer gives
    #[test]
    fn file_track_match() {
        let tape = Address::new_unique();
        let manifest = blob(MAX_INLINE_WRITE / 2);
        let given = hash(b"a large file");
        let file = KeyInputSlice::Value(Some(given));
        let flags = TrackFlags::NONE;
        let address = |key_input: KeyInputSlice<'_>| {
            inline_content_address(tape, TapeNumber(1), key_input, &manifest, flags)
                .expect("content address")
        };

        let file_track = address(file);
        let one_track = address(KeyInputSlice::Value(None));
        let chunk = address(KeyInputSlice::Chunk(given));

        assert_ne!(file_track, one_track);
        assert_ne!(file_track, chunk);
        assert_ne!(one_track, chunk);
    }

    // a leaf with no `key_kind` matches no write
    #[test]
    fn unset_key_kind() {
        let tape = Address::new_unique();
        let plan = prepare_plan(TAPENET_PROFILE, &blob(MAX_INLINE_WRITE * 4)).expect("plan");
        let named = to_key_input(NAME, ContentType::Unknown, plan.storage_units);
        let flags = TrackFlags::NONE;
        let mut held = coded_leaf(tape, named.as_slice(), &plan);
        held.key_kind = 0;
        let contents = TapeContents::from_tracks(vec![held], flags, held.tape_number);

        let found = contents.find_coded(tape, named.as_slice(), &plan, flags).expect("lookup");

        assert_eq!(found, None);
    }

    // a write with a flag past the leaf's flags byte is refused
    #[test]
    fn wide_flags() {
        let contents = TapeContents::from_tracks(Vec::new(), TrackFlags::NONE, TapeNumber(1));
        let unnamed = KeyInputSlice::Value(None);

        let refused = contents.find_inline(Address::new_unique(), unnamed, b"bytes", 1 << u8::BITS);

        assert!(refused.is_err());
    }

    // a listing rebuilds the root of a tree that was cleared, where track
    // numbers run ahead of positions
    #[test]
    fn listed_root_after_clear() {
        let mut archive = TrackArchive::zeroed();
        archive.next_number = TrackNumber(41);
        let tracks = [listed(41), listed(42), listed(43)];
        for track in &tracks {
            archive.append(track).expect("append");
        }
        let root = Some(archive.tree.root());

        assert_eq!(listed_root(&tracks, &archive, false), root);
        assert_ne!(listed_root(&tracks[..2], &archive, false), root);
        assert_eq!(listed_root(&[listed(40)], &archive, false), None);
        assert_eq!(listed_root(&[listed(44)], &archive, false), None);
    }

    // a user coded track certified via Tapedrive block finality keeps its
    // Registered leaf on-chain, so listed_root normalizes it back to match
    #[test]
    fn listed_root_normalizes_certified_coded_tracks() {
        let mut archive = TrackArchive::zeroed();
        let onchain_coded = CompressedTrack {
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Registered as u8,
            ..listed(0)
        };
        archive.append(&onchain_coded).expect("append");
        let certified_offchain = CompressedTrack {
            state: TrackState::Certified as u8,
            ..onchain_coded
        };
        assert_eq!(
            listed_root(&[certified_offchain], &archive, false),
            Some(archive.tree.root())
        );
    }

    // a small profile plans n slices, zero leaves past n, and a blob whose
    // commitment the chain accepts at that width only
    #[test]
    fn small_profile_plan() {
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let width = usize::from(profile.n());
        let data = blob(MAX_INLINE_WRITE * 4);

        let plan = prepare_plan(profile, &data).expect("plan");

        assert_eq!(plan.slices.len(), width);
        assert!(plan.leaves[width..].iter().all(|leaf| *leaf == Hash::default()));
        assert_eq!(plan_blob(&plan).commitment_root(profile), Some(plan.commitment_hash));
        assert_ne!(plan_blob(&plan).commitment_root(TAPENET_PROFILE), Some(plan.commitment_hash));
        assert!(get_coded_meta(&plan).is_ok());
    }
}
