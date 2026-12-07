use tape_core::block::FEE_VAULT_COUNT;
use tape_core::encoding::EncodingProfile;
use tape_core::spooler::GroupIndex;
use tape_core::types::{BasisPoints, EpochDuration, EpochNumber, StorageUnits};
use tape_core::types::coin::{Coin, SOL, TAPE};
use tape_solana::*;
use tape_crypto::address::Address;

use crate::genesis::GenesisConfig;
use crate::program::tapedrive;
use crate::program::tapedrive::{
    archive_ata, archive_pda, epoch_pda, event_pda, fee_vault_pda, group_pda, subsidy_ata,
    subsidy_pda, system_pda, EVENT_ADDRESS,
};
use crate::program::token::mint_pda;
use crate::utils::ata;

use super::TapeInstruction;

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CreateSystem {
    pub committee_size: u64,
    pub spool_groups: u64,
    pub min_epoch_duration: EpochDuration,
    pub max_epoch_duration: EpochDuration,

    /// Erasure code every track uses.
    pub profile: EncodingProfile,

    /// What the network assumes about its nodes (TrustModel as u64).
    pub trust_model: u64,

    /// Grace slots after `AdvanceEpoch` for previous-epoch block close-out.
    pub close_grace_slots: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CreateArchive {
    pub storage_capacity: StorageUnits,
    pub storage_price: Coin<TAPE>,
    pub burn_fee_bps: BasisPoints,
    pub subsidy_decay_bps: BasisPoints,
    pub max_reservation_epochs: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StageGenesisNode {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StartNetwork {
    /// Initial epoch duration written to epoch.preferences. Must satisfy
    /// system.min_epoch_duration <= epoch_duration <= system.max_epoch_duration.
    pub epoch_duration: EpochDuration,

    /// Initial challenge cadence written to epoch.preferences.
    pub challenge_cadence: u64,

    /// TAPE flux units transferred into the subsidy vault.
    pub subsidy_amount: Coin<TAPE>,

    /// Initial target coded tracks per group in a certification block.
    pub block_size: u64,

    /// Initial upload window in slots before a block freezes.
    pub upload_window: u64,

    /// Initial block fee per coded track written to epoch.preferences.
    pub block_fee: Coin<SOL>,
}


pub fn build_create_system_ix(
    fee_payer: Address,
    authority: Address,
    config: &GenesisConfig,
) -> Instruction {
    let (system_address, _) = system_pda();

    let mut accounts = Vec::with_capacity(5 + usize::from(FEE_VAULT_COUNT));
    accounts.extend_from_slice(&[
        AccountMeta::new(fee_payer.into(), true),
        AccountMeta::new_readonly(authority.into(), true),
        AccountMeta::new(system_address.into(), false),
        AccountMeta::new_readonly(system_program::ID, false),
        AccountMeta::new_readonly(sysvar::rent::ID, false),
    ]);
    for vault_index in 0..FEE_VAULT_COUNT {
        let (vault_address, _) = fee_vault_pda(vault_index);
        accounts.push(AccountMeta::new(vault_address.into(), false));
    }

    Instruction {
        program_id: tapedrive::ID,
        accounts,
        data: CreateSystem {
            committee_size: config.committee_size,
            spool_groups: config.spool_groups,
            min_epoch_duration: config.min_epoch_duration,
            max_epoch_duration: config.max_epoch_duration,
            profile: config.profile.into(),
            trust_model: config.trust_model.into(),
            close_grace_slots: config.close_grace_slots,
        }.to_bytes(),
    }
}

pub fn build_create_archive_ix(
    fee_payer: Address,
    authority: Address,
    config: &GenesisConfig,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (archive_ata, _) = archive_ata();
    let (subsidy_address, _) = subsidy_pda();
    let (subsidy_ata, _) = subsidy_ata();
    let (mint_address, _) = mint_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),

            AccountMeta::new(system_address.into(), false),
            AccountMeta::new(archive_address.into(), false),
            AccountMeta::new(archive_ata.into(), false),
            AccountMeta::new_readonly(subsidy_address.into(), false),
            AccountMeta::new(subsidy_ata.into(), false),

            AccountMeta::new_readonly(mint_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(spl_token::ID, false),
            AccountMeta::new_readonly(spl_associated_token_account::ID, false),
            AccountMeta::new_readonly(sysvar::rent::ID, false),
        ],
        data: CreateArchive {
            storage_capacity: config.storage_capacity,
            storage_price: config.storage_price,
            burn_fee_bps: config.burn_fee_bps,
            subsidy_decay_bps: config.subsidy_decay_bps,
            max_reservation_epochs: config.max_reservation_epochs,
        }.to_bytes(),
    }
}


pub fn build_stage_genesis_node_ix(
    fee_payer: Address,
    authority: Address,
    node_address: Address,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (epoch_address, _) = epoch_pda(EpochNumber(1));
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(epoch_address.into(), false),
            AccountMeta::new(node_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: StageGenesisNode {}.to_bytes(),
    }
}

/// Start epoch 1 with the staged nodes as group 0.
///
/// `nodes` holds the Node account of every staged node in group 0's order:
/// stake descending, then address ascending.
pub fn build_start_network_ix(
    fee_payer: Address,
    subsidy_authority: Address,
    config: &GenesisConfig,
    nodes: &[Address],
) -> Instruction {
    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (epoch_address, _) = epoch_pda(EpochNumber(1));
    let (candidate_epoch_address, _) = epoch_pda(EpochNumber(2));
    let (group_address, _) = group_pda(EpochNumber(1), GroupIndex(0));
    let (subsidy_address, _) = subsidy_pda();
    let (subsidy_ata, _) = subsidy_ata();
    let subsidy_authority_ata = ata(&subsidy_authority);

    let mut accounts = vec![
        AccountMeta::new(fee_payer.into(), true),
        AccountMeta::new_readonly(subsidy_authority.into(), true),
        AccountMeta::new(subsidy_authority_ata.into(), false),

        AccountMeta::new(system_address.into(), false),
        AccountMeta::new(archive_address.into(), false),
        AccountMeta::new(epoch_address.into(), false),
        AccountMeta::new(candidate_epoch_address.into(), false),
        AccountMeta::new(group_address.into(), false),
        AccountMeta::new_readonly(subsidy_address.into(), false),
        AccountMeta::new(subsidy_ata.into(), false),
        AccountMeta::new_readonly(spl_token::ID, false),
        AccountMeta::new_readonly(system_program::ID, false),
        AccountMeta::new_readonly(sysvar::rent::ID, false),
        AccountMeta::new_readonly(sysvar::slot_hashes::ID, false),
    ];

    for node in nodes {
        accounts.push(AccountMeta::new((*node).into(), false));
    }

    Instruction {
        program_id: tapedrive::ID,
        accounts,
        data: StartNetwork {
            epoch_duration: config.epoch_duration,
            challenge_cadence: config.challenge_cadence,
            subsidy_amount: config.subsidy_amount,
            block_size: config.block_size,
            upload_window: config.upload_window,
            block_fee: config.block_fee,
        }.to_bytes(),
    }
}

/// Carry an event's bytes as the data of the program's call to itself.
///
/// Only the program can sign for the event address, so no transaction can
/// send this instruction.
pub fn build_event_ix(event: &[u8]) -> Instruction {
    let mut data = Vec::with_capacity(1 + event.len());
    data.push(TapeInstruction::Event as u8);
    data.extend_from_slice(event);

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new_readonly(EVENT_ADDRESS.into(), true),
        ],
        data,
    }
}
