#![allow(unexpected_cfgs)]

pub mod archive;
pub mod blacklist;
pub mod block;
pub mod epoch;
pub mod error;
pub mod node;
pub mod permission;
pub mod pool;
pub mod reader;
pub mod system;
pub mod tape;
pub mod track;
pub mod vote;

use tape_api::program::prelude::{TapeInstruction, parse_instruction};
use tape_api::program::tapedrive;
use tape_solana::{AccountInfo, ProgramError, ProgramResult, Pubkey, TryFromPrimitive, entrypoint};

use crate::archive::process_create_archive;
use crate::system::{
    process_create_system,
    process_event,
    process_stage_genesis_node,
    process_start_network,
};
use crate::blacklist::{process_add_to_blacklist, process_remove_from_blacklist};
use crate::block::{
    process_claim_block_fees,
    process_propose_block,
};
use crate::epoch::{
    process_advance_epoch,
    process_commit_epoch,
    process_create_epoch,
    process_sync_spool,
};
use crate::node::{
    process_claim_commission,
    process_join_committee,
    process_register_node,
    process_set_authority,
    process_set_block_fee,
    process_set_block_size,
    process_set_burn_fee_bps,
    process_set_challenge_cadence,
    process_set_commission_rate,
    process_set_committee_size,
    process_set_epoch_duration,
    process_set_access_threshold,
    process_set_max_reservation_epochs,
    process_set_name,
    process_set_network_address,
    process_set_network_capacity,
    process_set_network_tls,
    process_set_spool_groups,
    process_set_spool_size,
    process_set_storage_price,
    process_set_subsidy_decay_bps,
    process_set_upload_window,
    process_set_vote_authority,
};
use crate::permission::{
    process_close_permission,
    process_create_permission,
};
use crate::pool::{
    process_advance_pool,
    process_merge_pool_stake,
    process_request_stake_unlock,
    process_split_pool_stake,
    process_stake_with_pool,
    process_unstake_from_pool,
};
use crate::reader::{
    process_close_reader,
    process_register_reader,
};
use crate::tape::{
    process_close_tape,
    process_extend_tape_capacity,
    process_extend_tape_expiry,
    process_renew_tape,
    process_revoke_tape_delegate,
    process_reserve_tape,
    process_rewind_tape,
    process_rotate_tape_key,
    process_set_tape_delegate,
};
use crate::track::{
    process_delete_track,
    process_track_write,
};
use crate::vote::{
    process_finalize_group,
    process_finalize_snapshot,
    process_propose_assignment,
    process_propose_eviction,
    process_propose_invalidation,
    process_propose_snapshot,
    process_propose_standby,
    process_vote_assignment,
    process_vote_eviction,
    process_vote_invalidation,
    process_vote_snapshot,
    process_vote_standby,
};

pub fn process_instruction(
    program_id: &Pubkey,
    accounts: &[AccountInfo],
    data: &[u8],
) -> ProgramResult {
    let (discriminator, data) = parse_instruction(&tapedrive::ID, program_id, data)?;

    let ix_type = if let Ok(instruction) = TapeInstruction::try_from_primitive(discriminator) {
        format!("{:?}", instruction)
    } else {
        format!("Invalid (discriminator: {})", discriminator)
    };

    solana_program::msg!("Instruction: {}", ix_type);

    let ix = TapeInstruction::try_from(discriminator)
        .map_err(|_| ProgramError::InvalidInstructionData)?;

    match ix {
        TapeInstruction::Unknown => return Err(ProgramError::InvalidInstructionData),

        // System
        TapeInstruction::CreateSystem => process_create_system(accounts, data)?,
        TapeInstruction::CreateArchive => process_create_archive(accounts, data)?,
        TapeInstruction::CreateEpoch => process_create_epoch(accounts, data)?,
        TapeInstruction::StageGenesisNode => process_stage_genesis_node(accounts, data)?,
        TapeInstruction::StartNetwork => process_start_network(accounts, data)?,

        // Epoch
        TapeInstruction::SyncSpool => process_sync_spool(accounts, data)?,
        TapeInstruction::CommitEpoch => process_commit_epoch(accounts, data)?,
        TapeInstruction::AdvanceEpoch => process_advance_epoch(accounts, data)?,

        // Operator
        TapeInstruction::RegisterNode => process_register_node(accounts, data)?,
        TapeInstruction::JoinCommittee => process_join_committee(accounts, data)?,
        TapeInstruction::SetAuthority => process_set_authority(accounts, data)?,
        TapeInstruction::SetName => process_set_name(accounts, data)?,
        TapeInstruction::SetVoteAuthority => process_set_vote_authority(accounts, data)?,
        TapeInstruction::SetNetworkAddress => process_set_network_address(accounts, data)?,
        TapeInstruction::SetNetworkTls => process_set_network_tls(accounts, data)?,
        TapeInstruction::SetCommissionRate => process_set_commission_rate(accounts, data)?,
        TapeInstruction::SetStoragePrice => process_set_storage_price(accounts, data)?,
        TapeInstruction::SetBurnFeeBps => process_set_burn_fee_bps(accounts, data)?,
        TapeInstruction::SetSubsidyDecayBps => process_set_subsidy_decay_bps(accounts, data)?,
        TapeInstruction::SetNetworkCapacity => process_set_network_capacity(accounts, data)?,
        TapeInstruction::SetAccessThreshold => process_set_access_threshold(accounts, data)?,
        TapeInstruction::SetCommitteeSize => process_set_committee_size(accounts, data)?,
        TapeInstruction::SetSpoolGroups => process_set_spool_groups(accounts, data)?,
        TapeInstruction::SetEpochDuration => process_set_epoch_duration(accounts, data)?,
        TapeInstruction::SetSpoolSize => process_set_spool_size(accounts, data)?,
        TapeInstruction::SetMaxReservationEpochs => process_set_max_reservation_epochs(accounts, data)?,
        TapeInstruction::SetChallengeCadence => process_set_challenge_cadence(accounts, data)?,
        TapeInstruction::ClaimCommission => process_claim_commission(accounts, data)?,
        TapeInstruction::SetBlockSize => process_set_block_size(accounts, data)?,
        TapeInstruction::SetUploadWindow => process_set_upload_window(accounts, data)?,
        TapeInstruction::SetBlockFee => process_set_block_fee(accounts, data)?,
        TapeInstruction::AddToBlacklist => process_add_to_blacklist(accounts, data)?,
        TapeInstruction::RemoveFromBlacklist => process_remove_from_blacklist(accounts, data)?,

        // Pool
        TapeInstruction::AdvancePool => process_advance_pool(accounts, data)?,
        TapeInstruction::StakeWithPool => process_stake_with_pool(accounts, data)?,
        TapeInstruction::RequestStakeUnlock => process_request_stake_unlock(accounts, data)?,
        TapeInstruction::UnstakeFromPool => process_unstake_from_pool(accounts, data)?,
        TapeInstruction::SplitPoolStake => process_split_pool_stake(accounts, data)?,
        TapeInstruction::MergePoolStake => process_merge_pool_stake(accounts, data)?,

        // Tape
        TapeInstruction::ReserveTape => process_reserve_tape(accounts, data)?,
        TapeInstruction::CloseTape => process_close_tape(accounts, data)?,
        TapeInstruction::ExtendTapeCapacity => process_extend_tape_capacity(accounts, data)?,
        TapeInstruction::ExtendTapeExpiry => process_extend_tape_expiry(accounts, data)?,
        TapeInstruction::SetTapeDelegate => process_set_tape_delegate(accounts, data)?,
        TapeInstruction::RevokeTapeDelegate => process_revoke_tape_delegate(accounts, data)?,
        TapeInstruction::RewindTape => process_rewind_tape(accounts, data)?,
        TapeInstruction::RenewTape => process_renew_tape(accounts, data)?,
        TapeInstruction::RotateTapeKey => process_rotate_tape_key(accounts, data)?,

        // Track
        TapeInstruction::TrackWrite => process_track_write(accounts, data)?,
        TapeInstruction::DeleteTrack => process_delete_track(accounts, data)?,

        // Vote
        TapeInstruction::ProposeSnapshot => process_propose_snapshot(accounts, data)?,
        TapeInstruction::VoteSnapshot => process_vote_snapshot(accounts, data)?,
        TapeInstruction::FinalizeSnapshot => process_finalize_snapshot(accounts, data)?,
        TapeInstruction::ProposeAssignment => process_propose_assignment(accounts, data)?,
        TapeInstruction::VoteAssignment => process_vote_assignment(accounts, data)?,
        TapeInstruction::FinalizeGroup => process_finalize_group(accounts, data)?,
        TapeInstruction::ProposeEviction => process_propose_eviction(accounts, data)?,
        TapeInstruction::VoteEviction => process_vote_eviction(accounts, data)?,
        TapeInstruction::ProposeStandby => process_propose_standby(accounts, data)?,
        TapeInstruction::VoteStandby => process_vote_standby(accounts, data)?,
        TapeInstruction::ProposeInvalidation => process_propose_invalidation(accounts, data)?,
        TapeInstruction::VoteInvalidation => process_vote_invalidation(accounts, data)?,

        // Event
        TapeInstruction::Event => process_event(accounts, data)?,

        // Permission & Reader
        TapeInstruction::CreatePermission => process_create_permission(accounts, data)?,
        TapeInstruction::ClosePermission => process_close_permission(accounts, data)?,
        TapeInstruction::RegisterReader => process_register_reader(accounts, data)?,
        TapeInstruction::CloseReader => process_close_reader(accounts, data)?,

        // Block & Fees
        TapeInstruction::ProposeBlock => process_propose_block(accounts, data)?,
        TapeInstruction::ClaimBlockFees => process_claim_block_fees(accounts, data)?,
    }

    Ok(())
}

entrypoint!(process_instruction);
