//! Matches a write against the tracks on its tape, then finishes, skips or writes it

use std::collections::HashMap;

use tokio::time::sleep;

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::{CompressedTrack, StorageUnits, TrackNumber};
use tape_core::spooler::VirtualGroup;
use tape_core::tape::TapeFlags;
use tape_core::track::archive::{TrackArchive, TRACK_TREE_HEIGHT};
use tape_core::track::data::{track_key, BlobDataSlice, TrackMeta};
use tape_core::types::{ContentType, TapeNumber};
use tape_crypto::merkle::{hash_leaf, MerkleLeafTree};
use tape_crypto::prelude::{Address, Hash};
use tape_protocol::Api;
use tape_retry::Backoff;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::progress::{Step, UnitKind, LONE_UNIT};
use crate::tapedrive::Tapedrive;
use crate::track::certify::{certify_with_retry, completion_poll_config};
use crate::track::plan::{encode_blob, plan_blob, UploadPlan};
use crate::track::register::inline_write_fits;
use crate::track::upload::upload_with_retry;
use crate::track::write::{write_encoded_track, write_stored_track, WrittenTrack};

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

            if listed_root(&listed, &archive) == Some(archive.tree.root()) {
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

    /// Find the track that holds an inline write of these bytes under `name`
    pub(crate) fn find_inline(
        &self,
        tape: Address,
        name: &[u8],
        data: &[u8],
        flags: u64,
    ) -> Option<CompressedTrack> {
        let flags = self.track_flags(flags);
        let content = inline_content_address(tape, self.tape_number, name, data, flags);

        self.tracks.get(&content).copied()
    }

    /// Find the track that holds a coded write of this plan under `name`
    pub(crate) fn find_coded(
        &self,
        tape: Address,
        name: &[u8],
        plan: &UploadPlan,
        flags: u64,
    ) -> Result<Option<CompressedTrack>, TapedriveError> {
        let flags = self.track_flags(flags);
        let content = coded_content_address(tape, self.tape_number, name, plan, flags)?;

        Ok(self.tracks.get(&content).copied())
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

    if inline_write_fits(name, data.len()) {
        // Inline tracks certify at register, so one found is complete.
        return match contents.find_inline(tape, name, data, flags) {
            Some(existing) => Ok(existing),
            None => write_stored_track(client, tape_key, name, content_type, data, None, flags)
                .await
                .map(|written| written.track),
        };
    }

    let plan = encode_blob(client, data.to_vec(), Operation::Write).await?;
    match contents.find_coded(tape, name, &plan, flags)? {
        Some(existing) => {
            let size = StorageUnits::from_bytes(data.len() as u64);
            client.report(Step::Planned { kind: UnitKind::Track, sizes: vec![size] });
            finish_coded_track(client, tape_key, existing, &plan, Operation::Write, LONE_UNIT).await
        }
        None => write_encoded_track(client, tape_key, name, content_type, data, Some(plan), flags)
            .await
            .map(|written| written.track),
    }
}

/// Complete a matching but incomplete coded track in place: return it if already
/// certified, else upload the missing slices and certify. Certification uses the
/// order-independent peer-proof path, not write_track's mirror shortcut, whose
/// proof is only valid for tracks certified in tape order.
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
    let written = WrittenTrack {
        address: existing.address(),
        track: existing,
    };
    client.report(Step::Storing { unit, track: written.address });
    let receipts = upload_with_retry(client, &written, plan, operation).await?;
    let certified = certify_with_retry(client, operator, &written, operation, &receipts).await?;
    client.report(Step::Done { track: written.address });
    Ok(certified)
}

/// The content address of a coded track for `name` registered with this plan
pub(crate) fn coded_content_address(
    tape: Address,
    tape_number: TapeNumber,
    name: &[u8],
    plan: &UploadPlan,
    flags: u64,
) -> Result<Hash, TapedriveError> {
    let (key, meta) = coded_key(name, plan)?;
    Ok(content_address(tape, tape_number, key, &meta, flags))
}

/// The content address of an inline track for `name` holding these bytes
pub(crate) fn inline_content_address(
    tape: Address,
    tape_number: TapeNumber,
    name: &[u8],
    data: &[u8],
    flags: u64,
) -> Hash {
    let key = track_key(name, &BlobDataSlice::Inline(data));
    content_address(tape, tape_number, key, &TrackMeta::inline(data), flags)
}

/// The logical key and metadata of a coded track for `name` registered with this plan
pub(crate) fn coded_key(
    name: &[u8],
    plan: &UploadPlan,
) -> Result<(Hash, TrackMeta), TapedriveError> {
    let slice = BlobDataSlice::Coded(plan_blob(plan));
    let meta = slice
        .meta(plan.profile)
        .ok_or_else(|| TapedriveError::Encoding("coded blob has no commitment".into()))?;
    Ok((track_key(name, &slice), meta))
}

/// The content address a track with this key and content gets on `tape`
fn content_address(
    tape: Address,
    tape_number: TapeNumber,
    key: Hash,
    meta: &TrackMeta,
    flags: u64,
) -> Hash {
    CompressedTrack {
        tape,
        tape_number,
        track_number: TrackNumber(0),
        key,
        kind: meta.kind as u64,
        state: meta.state as u64,
        flags,
        size: meta.size,
        group: VirtualGroup(0),
        value_hash: meta.value_hash,
    }
    .content_address()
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
fn listed_root(listed: &[CompressedTrack], archive: &TrackArchive) -> Option<Hash> {
    let leaf_count = usize::try_from(archive.tree.next_index).ok()?;
    let mut leaves = vec![hash_leaf(&[]); leaf_count];
    for track in listed {
        let position = usize::try_from(archive.position(track.track_number)?).ok()?;
        *leaves.get_mut(position)? = track.get_hash();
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
    use tape_core::track::types::{TrackFlags, TrackKind};

    use crate::testing::blob;
    use crate::track::plan::prepare_plan;

    use super::{
        coded_key, listed_root, plan_blob, Address, CompressedTrack, Hash, StorageUnits,
        TapeNumber, TrackArchive, TrackNumber, VirtualGroup,
    };

    fn listed(number: u64) -> CompressedTrack {
        CompressedTrack {
            tape: Address::default(),
            tape_number: TapeNumber(1),
            track_number: TrackNumber(number),
            key: Hash::from([number as u8; 32]),
            kind: TrackKind::Inline as u64,
            state: TrackState::Certified as u64,
            flags: TrackFlags::NONE,
            size: StorageUnits::from_bytes(1),
            group: VirtualGroup(0),
            value_hash: Hash::default(),
        }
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

        assert_eq!(listed_root(&tracks, &archive), root);
        assert_ne!(listed_root(&tracks[..2], &archive), root);
        assert_eq!(listed_root(&[listed(40)], &archive), None);
        assert_eq!(listed_root(&[listed(44)], &archive), None);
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
        assert!(coded_key(b"name", &plan).is_ok());
    }
}
