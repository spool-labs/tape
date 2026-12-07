use core::mem::size_of;

use tape_core::block::MAX_BLOCK_BITMAP_BYTES;
use tape_core::spooler::GroupIndex;
use tape_core::types::{BlockNumber, EpochNumber};
use tape_crypto::address::Address;
use tape_solana::*;

use crate::helpers::read_instruction_pod;
use crate::instruction::TapeInstruction;
use crate::program::tapedrive::{self, epoch_pda, event_pda, group_pda, system_pda};

/// Fixed header of a `ProposeBlock` instruction payload, followed immediately by
/// `bitmap_len` raw bitmap bytes (up to `MAX_BLOCK_BITMAP_BYTES`).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct ProposeBlockHeader {
    pub epoch: EpochNumber,
    pub group: GroupIndex,
    pub block_number: BlockNumber,
    pub spool_index: u64,
    pub bit_count: u32,
    pub bitmap_len: u32,
}

/// Serialize a `ProposeBlock` instruction (including leading discriminator byte).
pub fn make_propose_block(
    header: ProposeBlockHeader,
    bitmap: &[u8],
) -> Result<Vec<u8>, ProgramError> {
    if bitmap.len() > MAX_BLOCK_BITMAP_BYTES || bitmap.len() != header.bitmap_len as usize {
        return Err(ProgramError::InvalidInstructionData);
    }

    let mut out = Vec::with_capacity(1 + size_of::<ProposeBlockHeader>() + bitmap.len());
    out.push(TapeInstruction::ProposeBlock as u8);
    out.extend_from_slice(bytemuck::bytes_of(&header));
    out.extend_from_slice(bitmap);
    Ok(out)
}

/// Parse a `ProposeBlock` instruction payload after the leading discriminator byte.
pub fn parse_propose_block(data: &[u8]) -> Result<(ProposeBlockHeader, &[u8]), ProgramError> {
    if data.len() < size_of::<ProposeBlockHeader>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (header_bytes, bitmap) = data.split_at(size_of::<ProposeBlockHeader>());
    let header = read_instruction_pod::<ProposeBlockHeader>(header_bytes)?;

    if bitmap.len() > MAX_BLOCK_BITMAP_BYTES || bitmap.len() != header.bitmap_len as usize {
        return Err(ProgramError::InvalidInstructionData);
    }

    Ok((header, bitmap))
}

/// Build a `ProposeBlock` instruction signed by a group member's `vote_authority`.
///
/// Accounts (fixed 7):
/// 0. `signer` (writable, signer) — `vote_authority`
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
    bitmap: &[u8],
) -> Result<Instruction, ProgramError> {
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(header.epoch);
    let (group_address, _) = group_pda(header.epoch, header.group);
    let (event_address, _) = event_pda();

    Ok(Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(signer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new_readonly(group_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: make_propose_block(header, bitmap)?,
    })
}

#[cfg(test)]
mod tests {
    use core::mem::{align_of, size_of};

    use super::*;

    #[test]
    fn propose_block_header_layout_and_roundtrip() {
        assert_eq!(size_of::<ProposeBlockHeader>(), 40);
        assert_eq!(align_of::<ProposeBlockHeader>(), 8);

        let bitmap = vec![0b1010_1101, 0b0000_0011];
        let header = ProposeBlockHeader {
            epoch: EpochNumber(3),
            group: GroupIndex(2),
            block_number: BlockNumber(17),
            spool_index: 7,
            bit_count: 10,
            bitmap_len: bitmap.len() as u32,
        };

        let ix = build_propose_block_ix(Address::new_unique(), EpochNumber(3), header, &bitmap)
            .expect("build");
        assert_eq!(ix.data[0], TapeInstruction::ProposeBlock as u8);
        assert_eq!(ix.accounts.len(), 7);
        assert!(ix.accounts[0].is_signer);
        assert!(ix.accounts[0].is_writable);
        // System, curr_epoch, target_epoch, and group are all read-only.
        assert!(!ix.accounts[1].is_writable);
        assert!(!ix.accounts[2].is_writable);
        assert!(!ix.accounts[3].is_writable);
        assert!(!ix.accounts[4].is_writable);

        let (parsed_header, parsed_bitmap) = parse_propose_block(&ix.data[1..]).expect("parse");
        assert_eq!(parsed_header, header);
        assert_eq!(parsed_bitmap, bitmap.as_slice());
    }
}
