use bytemuck::{Pod, Zeroable};
use solana_program::instruction::{AccountMeta, Instruction};
use tape_solana::system_program;

use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::system::{
    invalidation_vote_hash, standby_vote_hash, AssignmentGroupPayload, NodePreferences,
    ASSIGNMENT_TREE_HEIGHT,
};
use tape_core::track::types::CompressedTrackProof;
use tape_core::types::{EpochNumber, SpoolIndex};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use crate::program::tapedrive;
use crate::program::tapedrive::{
    assignment_proposal_pda, epoch_pda, event_pda, eviction_proposal_pda, group_pda,
    invalidation_proposal_pda, snapshot_proposal_pda, snapshot_tape_pda, standby_proposal_pda,
    system_pda, vote_pda,
};
use crate::state::Tape;

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeSnapshot {
    pub hash: Hash,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteSnapshot {
    pub hash: Hash,
    pub snapshot_hash: Hash,
    pub payout_root: Hash,
    pub group: GroupIndex,
    pub spool_index: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct FinalizeSnapshot {
    pub epoch: EpochNumber,
    pub tape: Tape,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeAssignment {
    /// The vote hash, over the assignment root and the settings result.
    pub hash: Hash,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteAssignment {
    /// The group signed this vote hash.
    pub hash: Hash,

    /// This group of the current epoch signed.
    pub group: GroupIndex,

    /// Group-local spool index of the voting member.
    pub spool_index: u64,

    /// The assignment root. With `settings` it hashes to `hash`.
    pub root: Hash,

    /// The settings result for the target epoch.
    pub settings: NodePreferences,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct FinalizeGroup {
    pub epoch: EpochNumber,
    pub payload: AssignmentGroupPayload,
    pub proof: [Hash; ASSIGNMENT_TREE_HEIGHT],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeEviction {
    pub node: Address,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteEviction {
    pub node: Address,
    pub group: GroupIndex,
    pub spool_index: u64,
}

/// Propose a standby vote for a live spool in the current epoch.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeStandby {
    /// Standby node address.
    pub standby: Address,

    /// Live spool the standby stands by for.
    pub spool: SpoolIndex,
}

/// Record one member's vote for a standby candidate.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteStandby {
    /// Standby node address.
    pub standby: Address,

    /// Live spool the standby stands by for.
    pub spool: SpoolIndex,

    /// Group of the current epoch voting.
    pub group: GroupIndex,

    /// Group-local spool index of the voting member.
    pub spool_index: u64,
}

/// Propose a single-group invalidation vote for a track leaf hash.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeInvalidation {
    /// `CompressedTrack::get_hash()` of the track to invalidate.
    pub track_hash: Hash,
}

/// Record one member's vote to invalidate a track in its assigned live group.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteInvalidation {
    /// `invalidation_vote_hash(proof.state.get_hash())`.
    pub hash: Hash,

    /// Assigned live group in the current epoch.
    pub group: GroupIndex,

    /// Group-local spool index of the voting member.
    pub spool_index: u64,

    /// Track leaf and Merkle proof against `tape.tracks`.
    pub proof: CompressedTrackProof,
}

pub fn build_propose_snapshot_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    hash: Hash,
) -> Instruction {
    let target_epoch = current_epoch.prev();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (proposal_address, _) = snapshot_proposal_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeSnapshot { hash }.to_bytes(),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_vote_snapshot_ix(
    fee_payer: Address,
    vote_authority: Address,
    current_epoch: EpochNumber,
    hash: Hash,
    snapshot_hash: Hash,
    payout_root: Hash,
    group: GroupIndex,
    spool_index: u64,
) -> Instruction {
    let target_epoch = current_epoch.prev();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (proposal_address, _) = snapshot_proposal_pda(current_epoch, target_epoch, hash);
    let (vote_address, _) = vote_pda(proposal_address, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(vote_authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteSnapshot {
            hash,
            snapshot_hash,
            payout_root,
            group,
            spool_index,
        }
        .to_bytes(),
    }
}

pub fn build_finalize_snapshot_ix(
    fee_payer: Address,
    epoch: EpochNumber,
    tape: Tape,
) -> Instruction {
    let voting_epoch = epoch.next();
    let (system_address, _) = system_pda();
    let (voting_epoch_address, _) = epoch_pda(voting_epoch);
    let (target_epoch_address, _) = epoch_pda(epoch);
    let (snapshot_tape_address, _) = snapshot_tape_pda(epoch);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(voting_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(snapshot_tape_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: FinalizeSnapshot { epoch, tape }.to_bytes(),
    }
}

pub fn build_propose_assignment_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    hash: Hash,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (proposal_address, _) = assignment_proposal_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeAssignment { hash }.to_bytes(),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_vote_assignment_ix(
    fee_payer: Address,
    vote_authority: Address,
    current_epoch: EpochNumber,
    hash: Hash,
    group: GroupIndex,
    spool_index: u64,
    root: Hash,
    settings: NodePreferences,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (proposal_address, _) = assignment_proposal_pda(current_epoch, target_epoch, hash);
    let (vote_address, _) = vote_pda(proposal_address, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(vote_authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteAssignment {
            hash,
            group,
            spool_index,
            root,
            settings,
        }
        .to_bytes(),
    }
}

/// Finalize one group of the target epoch from its signed payload.
///
/// The group's holders follow the fixed accounts as writable Node accounts,
/// one per position, for the first n positions of the payload.
pub fn build_finalize_group_ix(
    fee_payer: Address,
    epoch: EpochNumber,
    payload: AssignmentGroupPayload,
    proof: [Hash; ASSIGNMENT_TREE_HEIGHT],
    profile: ErasureCode,
) -> Instruction {
    let group = payload.group();
    let (system_address, _) = system_pda();
    let (epoch_address, _) = epoch_pda(epoch);
    let (group_address, _) = group_pda(epoch, group);
    let (event_address, _) = event_pda();

    let mut accounts = vec![
        AccountMeta::new(fee_payer.into(), true),
        AccountMeta::new_readonly(system_address.into(), false),
        AccountMeta::new(epoch_address.into(), false),
        AccountMeta::new(group_address.into(), false),
        AccountMeta::new_readonly(system_program::ID, false),
        AccountMeta::new_readonly(event_address.into(), false),
        AccountMeta::new_readonly(tapedrive::ID, false),
    ];

    let width = usize::from(profile.n());
    for member in &payload.members[..width] {
        accounts.push(AccountMeta::new((*member).into(), false));
    }

    Instruction {
        program_id: tapedrive::ID,
        accounts,
        data: FinalizeGroup {
            epoch,
            payload,
            proof,
        }
        .to_bytes(),
    }
}

pub fn build_propose_eviction_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    node: Address,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (proposal_address, _) = eviction_proposal_pda(current_epoch, target_epoch, node);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeEviction { node }.to_bytes(),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_vote_eviction_ix(
    fee_payer: Address,
    vote_authority: Address,
    current_epoch: EpochNumber,
    node: Address,
    group: GroupIndex,
    spool_index: u64,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (proposal_address, _) = eviction_proposal_pda(current_epoch, target_epoch, node);
    let (vote_address, _) = vote_pda(proposal_address, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(vote_authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new(node.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteEviction {
            node,
            group,
            spool_index,
        }
        .to_bytes(),
    }
}

/// Build the instruction that opens a Proposal account for a standby vote.
pub fn build_propose_standby_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    standby: Address,
    spool: SpoolIndex,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let vote_hash = standby_vote_hash(standby, spool);
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (proposal_address, _) = standby_proposal_pda(current_epoch, target_epoch, vote_hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeStandby { standby, spool }.to_bytes(),
    }
}

/// Build the instruction that records one member's vote on a standby vote.
#[allow(clippy::too_many_arguments)]
pub fn build_vote_standby_ix(
    fee_payer: Address,
    vote_authority: Address,
    current_epoch: EpochNumber,
    standby: Address,
    spool: SpoolIndex,
    group: GroupIndex,
    spool_index: u64,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let vote_hash = standby_vote_hash(standby, spool);
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (proposal_address, _) = standby_proposal_pda(current_epoch, target_epoch, vote_hash);
    let (vote_address, _) = vote_pda(proposal_address, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(vote_authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteStandby {
            standby,
            spool,
            group,
            spool_index,
        }
        .to_bytes(),
    }
}

/// Build the instruction that opens a Proposal account for a track invalidation vote.
pub fn build_propose_invalidation_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    track_hash: Hash,
) -> Instruction {
    let vote_hash = invalidation_vote_hash(track_hash);
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (proposal_address, _) = invalidation_proposal_pda(current_epoch, vote_hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeInvalidation { track_hash }.to_bytes(),
    }
}

/// Build the instruction that records one member's vote on a track invalidation vote.
#[allow(clippy::too_many_arguments)]
pub fn build_vote_invalidation_ix(
    fee_payer: Address,
    vote_authority: Address,
    current_epoch: EpochNumber,
    group: GroupIndex,
    spool_index: u64,
    proof: CompressedTrackProof,
) -> Instruction {
    let hash = invalidation_vote_hash(proof.state.get_hash());
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (proposal_address, _) = invalidation_proposal_pda(current_epoch, hash);
    let (vote_address, _) = vote_pda(proposal_address, group);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(vote_authority.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(proof.state.tape.into(), false),
            AccountMeta::new(proposal_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteInvalidation {
            hash,
            group,
            spool_index,
            proof,
        }
        .to_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::types::StorageUnits;

    use super::*;

    const VOTE_SNAPSHOT_SIZE: usize = 112;
    const VOTE_ASSIGNMENT_SIZE: usize = 192;
    const FINALIZE_GROUP_FIXED_ACCOUNTS: usize = 7;

    fn payload() -> AssignmentGroupPayload {
        AssignmentGroupPayload::new(
            GroupIndex(1),
            core::array::from_fn(|i| Address::new([i as u8 + 1; 32])),
            StorageUnits::mb(64),
            [StorageUnits::zero(); MAX_GROUP_SIZE],
        )
    }

    #[test]
    fn vote_sizes() {
        assert_eq!(size_of::<VoteSnapshot>(), VOTE_SNAPSHOT_SIZE);
        assert_eq!(size_of::<VoteAssignment>(), VOTE_ASSIGNMENT_SIZE);
    }

    #[test]
    fn vote_assignment_roundtrip() {
        let root = Hash::from([5; 32]);
        let settings = NodePreferences {
            spool_groups: 4,
            ..NodePreferences::zeroed()
        };
        let ix = build_vote_assignment_ix(
            Address::new_unique(),
            Address::new_unique(),
            EpochNumber(9),
            Hash::from([7; 32]),
            GroupIndex(1),
            3,
            root,
            settings,
        );

        let decoded = VoteAssignment::try_from_bytes(&ix.data[1..]).expect("decode");

        assert_eq!(decoded.hash, Hash::from([7; 32]));
        assert_eq!(decoded.spool_index, 3);
        assert_eq!(decoded.root, root);
        assert_eq!(decoded.settings, settings);
    }

    #[test]
    fn finalize_group_accounts() {
        let payload = payload();
        let proof = [Hash::from([0; 32]); ASSIGNMENT_TREE_HEIGHT];

        let ix = build_finalize_group_ix(
            Address::new_unique(),
            EpochNumber(9),
            payload,
            proof,
            TAPENET_PROFILE,
        );

        let holders = &ix.accounts[FINALIZE_GROUP_FIXED_ACCOUNTS..];
        assert_eq!(holders.len(), MAX_GROUP_SIZE);
        for (holder, member) in holders.iter().zip(payload.members) {
            assert_eq!(Address::from(holder.pubkey), member);
            assert!(holder.is_writable);
            assert!(!holder.is_signer);
        }
    }

    #[test]
    fn finalize_group_narrow() {
        let narrow = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let proof = [Hash::from([0; 32]); ASSIGNMENT_TREE_HEIGHT];

        let ix = build_finalize_group_ix(
            Address::new_unique(),
            EpochNumber(9),
            payload(),
            proof,
            narrow,
        );

        assert_eq!(ix.accounts.len(), FINALIZE_GROUP_FIXED_ACCOUNTS + 4);
    }

    #[test]
    fn vote_eviction_accounts() {
        let node = Address::new_unique();
        let ix = build_vote_eviction_ix(
            Address::new_unique(),
            Address::new_unique(),
            EpochNumber(9),
            node,
            GroupIndex(0),
            2,
        );

        let (target_epoch_address, _) = epoch_pda(EpochNumber(10));

        assert_eq!(ix.accounts.len(), 12);
        assert_eq!(Address::from(ix.accounts[4].pubkey), target_epoch_address);
        assert!(ix.accounts[4].is_writable);
        assert_eq!(Address::from(ix.accounts[8].pubkey), node);
    }

    #[test]
    fn propose_standby_accounts() {
        let fee_payer = Address::new_unique();
        let standby = Address::new_unique();
        let spool = SpoolIndex(7);
        let vote_hash = standby_vote_hash(standby, spool);
        let (proposal_address, _) = standby_proposal_pda(EpochNumber(9), EpochNumber(10), vote_hash);

        let ix = build_propose_standby_ix(fee_payer, EpochNumber(9), standby, spool);

        assert_eq!(ix.accounts.len(), 7);
        assert_eq!(Address::from(ix.accounts[0].pubkey), fee_payer);
        assert_eq!(Address::from(ix.accounts[2].pubkey), epoch_pda(EpochNumber(9)).0);
        assert!(!ix.accounts[2].is_writable);
        assert_eq!(Address::from(ix.accounts[3].pubkey), proposal_address);
        assert!(ix.accounts[3].is_writable);

        let decoded = ProposeStandby::try_from_bytes(&ix.data[1..]).expect("decode");
        assert_eq!(decoded.standby, standby);
        assert_eq!(decoded.spool, spool);
    }

    #[test]
    fn vote_standby_accounts() {
        let fee_payer = Address::new_unique();
        let vote_authority = Address::new_unique();
        let standby = Address::new_unique();
        let spool = SpoolIndex(21);
        let group = GroupIndex(1);
        let vote_hash = standby_vote_hash(standby, spool);
        let (proposal_address, _) = standby_proposal_pda(EpochNumber(9), EpochNumber(10), vote_hash);
        let (vote_address, _) = vote_pda(proposal_address, group);

        let ix = build_vote_standby_ix(
            fee_payer,
            vote_authority,
            EpochNumber(9),
            standby,
            spool,
            group,
            5,
        );

        assert_eq!(ix.accounts.len(), 10);
        assert_eq!(Address::from(ix.accounts[1].pubkey), vote_authority);
        assert!(ix.accounts[1].is_signer);
        assert_eq!(Address::from(ix.accounts[3].pubkey), epoch_pda(EpochNumber(9)).0);
        assert!(!ix.accounts[3].is_writable);
        assert_eq!(Address::from(ix.accounts[4].pubkey), group_pda(EpochNumber(9), group).0);
        assert!(!ix.accounts[4].is_writable);
        assert_eq!(Address::from(ix.accounts[5].pubkey), proposal_address);
        assert!(ix.accounts[5].is_writable);
        assert_eq!(Address::from(ix.accounts[6].pubkey), vote_address);
        assert!(ix.accounts[6].is_writable);

        let decoded = VoteStandby::try_from_bytes(&ix.data[1..]).expect("decode");
        assert_eq!(decoded.standby, standby);
        assert_eq!(decoded.spool, spool);
        assert_eq!(decoded.group, group);
        assert_eq!(decoded.spool_index, 5);
    }
}
