use core::mem::size_of;

use tape_core::block::{FEE_VAULT_COUNT, MAX_BLOCK_BITMAP_BYTES};
use tape_core::spooler::GroupIndex;
use tape_core::types::coin::{Coin, SOL};
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::merkle::MAX_MERKLE_TREE_HEIGHT;
use tape_crypto::Hash;
use tape_solana::*;

use crate::helpers::read_instruction_pod;
use crate::instruction::TapeInstruction;
use crate::program::tapedrive::{
    self, epoch_pda, event_pda, fee_vault_pda, group_pda, system_pda,
};

/// Fixed header of a `ProposeBlock` instruction payload, followed immediately by
/// `bitmap_len` raw bitmap bytes (up to `MAX_BLOCK_BITMAP_BYTES`).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct ProposeBlockHeader {
    pub epoch: EpochNumber,
    pub group: GroupIndex,
    pub block_number: u64,
    pub spool_index: u64,
    pub bit_count: u32,
    pub bitmap_len: u32,
}

/// Fixed header of a `ClaimBlockFees` instruction payload, followed immediately by
/// `proof_len` 32-byte Merkle sibling `Hash`es.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct ClaimBlockFeesHeader {
    pub epoch: EpochNumber,
    pub amount: Coin<SOL>,
    pub leaf_index: u64,
    pub proof_len: u64,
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

/// Serialize a `ClaimBlockFees` instruction (including leading discriminator byte).
pub fn make_claim_block_fees(
    epoch: EpochNumber,
    amount: Coin<SOL>,
    leaf_index: u64,
    proof: &[Hash],
) -> Result<Vec<u8>, ProgramError> {
    if proof.len() > MAX_MERKLE_TREE_HEIGHT {
        return Err(ProgramError::InvalidInstructionData);
    }

    let header = ClaimBlockFeesHeader {
        epoch,
        amount,
        leaf_index,
        proof_len: proof.len() as u64,
    };

    let mut out = Vec::with_capacity(
        1 + size_of::<ClaimBlockFeesHeader>() + proof.len() * size_of::<Hash>(),
    );
    out.push(TapeInstruction::ClaimBlockFees as u8);
    out.extend_from_slice(bytemuck::bytes_of(&header));
    for sibling in proof {
        out.extend_from_slice(sibling.as_ref());
    }
    Ok(out)
}

/// Parse a `ClaimBlockFees` instruction payload after the leading discriminator byte.
pub fn parse_claim_block_fees(
    data: &[u8],
) -> Result<(ClaimBlockFeesHeader, Vec<Hash>), ProgramError> {
    if data.len() < size_of::<ClaimBlockFeesHeader>() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (header_bytes, rest) = data.split_at(size_of::<ClaimBlockFeesHeader>());
    let header = read_instruction_pod::<ClaimBlockFeesHeader>(header_bytes)?;

    let proof_len = usize::try_from(header.proof_len)
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    if proof_len > MAX_MERKLE_TREE_HEIGHT {
        return Err(ProgramError::InvalidInstructionData);
    }

    let expected_bytes = proof_len
        .checked_mul(size_of::<Hash>())
        .ok_or(ProgramError::InvalidInstructionData)?;
    if rest.len() != expected_bytes {
        return Err(ProgramError::InvalidInstructionData);
    }

    let mut proof = Vec::with_capacity(proof_len);
    for chunk in rest.chunks_exact(size_of::<Hash>()) {
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(chunk);
        proof.push(Hash(bytes));
    }

    Ok((header, proof))
}

/// Build a `ClaimBlockFees` instruction pulling SOL across one or more `FeeVault` PDAs.
///
/// Accounts:
/// 0. `fee_payer` (writable, signer)
/// 1. `authority` (writable, signer) — node authority receiving SOL
/// 2. `epoch` (read-only) — `Epoch(epoch)` holding `payout_root`
/// 3. `node` (writable) — node account tracking `latest_claim_epoch`
/// 4.. `vaults` (writable) — one or more `FeeVault` PDAs
#[allow(clippy::too_many_arguments)]
pub fn build_claim_block_fees_ix(
    fee_payer: Address,
    authority: Address,
    node: Address,
    epoch: EpochNumber,
    amount: Coin<SOL>,
    leaf_index: u64,
    proof: &[Hash],
    vaults: &[u8],
) -> Result<Instruction, ProgramError> {
    if vaults.is_empty() || vaults.iter().any(|&v| v >= FEE_VAULT_COUNT) {
        return Err(ProgramError::InvalidInstructionData);
    }

    let (epoch_address, _) = epoch_pda(epoch);

    let mut accounts = Vec::with_capacity(4 + vaults.len());
    accounts.push(AccountMeta::new(fee_payer.into(), true));
    accounts.push(AccountMeta::new(authority.into(), true));
    accounts.push(AccountMeta::new_readonly(epoch_address.into(), false));
    accounts.push(AccountMeta::new(node.into(), false));

    for &vault_index in vaults {
        let (vault_address, _) = fee_vault_pda(vault_index);
        accounts.push(AccountMeta::new(vault_address.into(), false));
    }

    Ok(Instruction {
        program_id: tapedrive::ID,
        accounts,
        data: make_claim_block_fees(epoch, amount, leaf_index, proof)?,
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
            block_number: 17,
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

    #[test]
    fn claim_block_fees_layout_and_roundtrip() {
        assert_eq!(size_of::<ClaimBlockFeesHeader>(), 32);
        assert_eq!(align_of::<ClaimBlockFeesHeader>(), 8);

        let proof = vec![Hash([0xAA; 32]), Hash([0xBB; 32]), Hash([0xCC; 32])];
        let ix = build_claim_block_fees_ix(
            Address::new_unique(),
            Address::new_unique(),
            Address::new_unique(),
            EpochNumber(4),
            SOL(25_000),
            5,
            &proof,
            &[0, 3, 15],
        )
        .expect("build");
        assert_eq!(ix.data[0], TapeInstruction::ClaimBlockFees as u8);
        assert_eq!(ix.accounts.len(), 7);
        assert!(!ix.accounts[2].is_writable, "epoch account must be read-only");

        let (header, parsed_proof) = parse_claim_block_fees(&ix.data[1..]).expect("parse");
        assert_eq!(header.epoch, EpochNumber(4));
        assert_eq!(header.amount, SOL(25_000));
        assert_eq!(header.leaf_index, 5);
        assert_eq!(header.proof_len, 3);
        assert_eq!(parsed_proof, proof);
    }
}
