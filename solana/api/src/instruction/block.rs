use core::mem::size_of;

use tape_core::block::{BlockTrackEntry, MAX_BLOCK_PARENTS, MAX_TRACKS_PER_BLOCK};
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_solana::*;

use crate::helpers::read_instruction_pod;
use crate::instruction::TapeInstruction;
use crate::program::tapedrive::{self, epoch_pda, event_pda, group_pda, system_pda};

/// Instruction header for a scheduled group leader proposing a certification block.
///
/// Followed in the instruction payload by `parent_count` parent block IDs and
/// `track_count` track entries.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct ProposeBlockHeader {
    /// Epoch the block belongs to.
    pub epoch: EpochNumber,
    /// Spool group within the epoch.
    pub group: GroupIndex,
    /// Leader schedule turn.
    pub turn: u64,
    /// Hash commitment over the peer receipts backing the attached tracks.
    pub receipts_root: Hash,
    /// Number of parent block IDs attached to this block.
    pub parent_count: u64,
    /// Number of track entries attached to this block.
    pub track_count: u64,
}

/// Serialize a `ProposeBlock` instruction (including leading discriminator byte).
pub fn make_propose_block(
    header: ProposeBlockHeader,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
) -> Result<Vec<u8>, ProgramError> {
    if parents.len() > MAX_BLOCK_PARENTS
        || tracks.len() > MAX_TRACKS_PER_BLOCK
        || parents.len() as u64 != header.parent_count
        || tracks.len() as u64 != header.track_count
    {
        return Err(ProgramError::InvalidInstructionData);
    }

    let parent_bytes = bytemuck::cast_slice::<Hash, u8>(parents);
    let track_bytes = bytemuck::cast_slice::<BlockTrackEntry, u8>(tracks);
    let mut out =
        Vec::with_capacity(1 + size_of::<ProposeBlockHeader>() + parent_bytes.len() + track_bytes.len());
    out.push(TapeInstruction::ProposeBlock as u8);
    out.extend_from_slice(bytemuck::bytes_of(&header));
    out.extend_from_slice(parent_bytes);
    out.extend_from_slice(track_bytes);
    Ok(out)
}

/// Parse a `ProposeBlock` instruction payload after the leading discriminator byte.
pub fn parse_propose_block(
    data: &[u8],
) -> Result<(ProposeBlockHeader, Vec<Hash>, Vec<BlockTrackEntry>), ProgramError> {
    if data.len() < size_of::<ProposeBlockHeader>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (header_bytes, rest) = data.split_at(size_of::<ProposeBlockHeader>());
    let header = read_instruction_pod::<ProposeBlockHeader>(header_bytes)?;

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

/// Build a `ProposeBlock` instruction signed by the scheduled leader's `vote_authority`.
///
/// Accounts (fixed 7, all read-only):
/// 0. `signer` (read-only, signer) — `vote_authority`
/// 1. `system` (read-only)
/// 2. `curr_epoch` (read-only) — `Epoch(current_epoch)`
/// 3. `target_epoch` (read-only) — `Epoch(header.epoch)`
/// 4. `group` (read-only) — `Group(header.epoch, header.group)`
/// 5. `event` (read-only)
/// 6. `program` (read-only)
pub fn build_propose_block_ix(
    signer: Address,
    current_epoch: EpochNumber,
    header: ProposeBlockHeader,
    parents: &[Hash],
    tracks: &[BlockTrackEntry],
) -> Result<Instruction, ProgramError> {
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(header.epoch);
    let (group_address, _) = group_pda(header.epoch, header.group);
    let (event_address, _) = event_pda();

    Ok(Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new_readonly(signer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new_readonly(group_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: make_propose_block(header, parents, tracks)?,
    })
}

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    // ProposeBlockHeader layout size/alignment and pack round-trip.
    #[test]
    fn propose_block_header_roundtrip() {
        assert_eq!(size_of::<ProposeBlockHeader>(), 72);
        assert_eq!(align_of::<ProposeBlockHeader>(), 8);

        let parents = vec![Hash::from([1u8; 32]), Hash::from([2u8; 32])];
        let tracks = vec![
            BlockTrackEntry::new(Address::new([3u8; 32]), tape_core::types::SpoolMask::first_n(14)),
            BlockTrackEntry::new(Address::new([4u8; 32]), tape_core::types::SpoolMask::from_bytes([0xFE, 0x7F, 0])),
        ];
        let header = ProposeBlockHeader {
            epoch: EpochNumber(3),
            group: GroupIndex(2),
            turn: 17,
            receipts_root: Hash::from([9u8; 32]),
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };

        let ix = build_propose_block_ix(
            Address::new_unique(),
            EpochNumber(3),
            header,
            &parents,
            &tracks,
        )
        .expect("build");
        assert_eq!(ix.data[0], TapeInstruction::ProposeBlock as u8);
        assert_eq!(ix.accounts.len(), 7);
        assert!(ix.accounts[0].is_signer);
        assert!(!ix.accounts[4].is_writable);

        let (parsed_header, parsed_parents, parsed_tracks) =
            parse_propose_block(&ix.data[1..]).expect("parse");
        assert_eq!(parsed_header, header);
        assert_eq!(parsed_parents, parents);
        assert_eq!(parsed_tracks, tracks);
    }
}
