use core::mem::size_of;

use bytemuck::{Pod, Zeroable};
use tape_core::block::{BlockTrackEntry, MAX_BLOCK_PARENTS, MAX_TRACKS_PER_BLOCK};
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_solana::ProgramError;

use super::EventType;

/// Emitted when a scheduled group leader proposes a block in its spool group's
/// certification chain.
///
/// The emitted payload carries this header followed by `parent_count` parent
/// block IDs and `track_count` certified track entries.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct BlockProposed {
    /// Deterministic block identifier.
    pub block_id: Hash,

    /// Epoch the block belongs to.
    pub epoch: EpochNumber,

    /// Spool group within the epoch.
    pub group: GroupIndex,

    /// Leader schedule turn.
    pub turn: u64,

    /// Node account address of the scheduled leader.
    pub node: Address,

    /// Hash commitment over the peer receipts backing `tracks`.
    pub receipts_root: Hash,

    /// Group-local spool index of the scheduled leader (`0..n`).
    pub leader_spool: u64,

    /// Number of parent block IDs attached to this block.
    pub parent_count: u64,

    /// Number of track entries attached to this block.
    pub track_count: u64,
}

tape_solana::event!(EventType, BlockProposed);

/// Serialize a `BlockProposed` event together with its parent block IDs and track entries.
pub fn encode_block_proposed_event(
    header: &BlockProposed,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
) -> Vec<u8> {
    let parent_bytes = bytemuck::cast_slice::<Hash, u8>(parents);
    let track_bytes = bytemuck::cast_slice::<BlockTrackEntry, u8>(tracks);
    let mut out = Vec::with_capacity(
        BlockProposed::size_of() + parent_bytes.len() + track_bytes.len(),
    );
    out.extend_from_slice(&header.to_bytes());
    out.extend_from_slice(parent_bytes);
    out.extend_from_slice(track_bytes);
    out
}

/// Parse a `BlockProposed` event payload *after* its 8-byte `EventType` discriminator.
pub fn parse_block_proposed_event(
    data: &[u8],
) -> Result<(BlockProposed, Vec<Hash>, Vec<BlockTrackEntry>), ProgramError> {
    if data.len() < size_of::<BlockProposed>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (header_bytes, rest) = data.split_at(size_of::<BlockProposed>());
    let header: BlockProposed = bytemuck::pod_read_unaligned(header_bytes);

    let parent_count = usize::try_from(header.parent_count)
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    let track_count = usize::try_from(header.track_count)
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    if parent_count > MAX_BLOCK_PARENTS || track_count > MAX_TRACKS_PER_BLOCK {
        return Err(ProgramError::InvalidInstructionData);
    }

    let parents_len = parent_count * size_of::<Hash>();
    let tracks_len = track_count * BlockTrackEntry::SIZE;
    if rest.len() != parents_len + tracks_len {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (parent_bytes, track_bytes) = rest.split_at(parents_len);
    let mut parents = Vec::with_capacity(parent_count);
    for chunk in parent_bytes.chunks_exact(size_of::<Hash>()) {
        let mut arr = [0u8; 32];
        arr.copy_from_slice(chunk);
        parents.push(Hash::from(arr));
    }

    let mut tracks = Vec::with_capacity(track_count);
    for chunk in track_bytes.chunks_exact(BlockTrackEntry::SIZE) {
        let entry: BlockTrackEntry = bytemuck::pod_read_unaligned(chunk);
        tracks.push(entry);
    }

    Ok((header, parents, tracks))
}

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    // BlockProposed layout size/alignment and pack round-trip.
    #[test]
    fn block_proposed_roundtrip() {
        assert_eq!(size_of::<BlockProposed>(), 144);
        assert_eq!(align_of::<BlockProposed>(), 8);

        let parents = vec![Hash::from([1u8; 32])];
        let tracks = vec![BlockTrackEntry::new(
            Address::new([2u8; 32]),
            tape_core::types::SpoolMask::first_n(14),
        )];
        let header = BlockProposed {
            block_id: Hash::from([9u8; 32]),
            epoch: EpochNumber(4),
            group: GroupIndex(1),
            turn: 12,
            node: Address::new([5u8; 32]),
            receipts_root: Hash::from([7u8; 32]),
            leader_spool: 3,
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };

        let encoded = encode_block_proposed_event(&header, &parents, &tracks);
        assert_eq!(encoded[0], EventType::BlockProposed as u8);
        let (parsed_header, parsed_parents, parsed_tracks) =
            parse_block_proposed_event(&encoded[8..]).expect("parse");
        assert_eq!(parsed_header, header);
        assert_eq!(parsed_parents, parents);
        assert_eq!(parsed_tracks, tracks);
    }
}
