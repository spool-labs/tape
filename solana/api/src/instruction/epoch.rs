use tape_core::types::EpochNumber;
use tape_solana::*;
use tape_crypto::address::Address;
use crate::program::tapedrive;
use crate::program::tapedrive::*;
use crate::program::token::mint_pda;

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CreateEpoch {
    pub epoch: EpochNumber,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CommitEpoch {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct AdvanceEpoch {}

pub fn build_create_epoch_ix(
    fee_payer: Address,
    epoch: EpochNumber,
) -> Instruction {
    let (epoch_address, _) = epoch_pda(epoch);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new(epoch_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(sysvar::rent::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CreateEpoch { epoch }.to_bytes(),
    }
}

pub fn build_commit_epoch_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
) -> Instruction {
    let next_epoch = current_epoch.next();
    let prev_epoch = current_epoch.prev();

    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (next_epoch_address, _) = epoch_pda(next_epoch);
    let (snapshot_tape_address, _) = snapshot_tape_pda(prev_epoch);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(curr_epoch_address.into(), false),
            AccountMeta::new(next_epoch_address.into(), false),
            AccountMeta::new_readonly(snapshot_tape_address.into(), false),
            AccountMeta::new_readonly(sysvar::slot_hashes::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CommitEpoch {}.to_bytes(),
    }
}

pub fn build_advance_epoch_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
) -> Instruction {
    let next_epoch = current_epoch.next();
    let target_epoch = current_epoch.saturating_add(EpochNumber(2));

    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (archive_ata, _) = archive_ata();
    let (current_epoch_address, _) = epoch_pda(current_epoch);
    let (next_epoch_address, _) = epoch_pda(next_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (subsidy_address, _) = subsidy_pda();
    let (subsidy_ata, _) = subsidy_ata();
    let (mint_address, _) = mint_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new(system_address.into(), false),
            AccountMeta::new(archive_address.into(), false),
            AccountMeta::new(archive_ata.into(), false),
            AccountMeta::new(current_epoch_address.into(), false),
            AccountMeta::new(next_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new_readonly(subsidy_address.into(), false),
            AccountMeta::new(subsidy_ata.into(), false),
            AccountMeta::new_readonly(mint_address.into(), false),
            AccountMeta::new_readonly(spl_token::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: AdvanceEpoch {}.to_bytes(),
    }
}
