use bytemuck::{Pod, Zeroable};
use solana_program::instruction::{AccountMeta, Instruction};
use tape_solana::system_program;

use tape_core::bls::BlsSignature;
use tape_core::cert::{standby_vote_hash, AssignmentGroupPayload, ASSIGNMENT_TREE_HEIGHT};
use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::system::NodePreferences;
use tape_core::types::{EpochNumber, SpoolBitmap, SpoolIndex};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use crate::program::tapedrive;
use crate::program::tapedrive::{
    assignment_vote_pda, epoch_pda, event_pda, eviction_vote_pda, group_pda,
    snapshot_tape_pda, snapshot_vote_pda, standby_vote_pda, system_pda,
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
    pub group: GroupIndex,
    pub bitmap: SpoolBitmap,
    pub signature: BlsSignature,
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

    /// The holders of these spools signed.
    pub bitmap: SpoolBitmap,

    /// The signers' aggregate signature.
    pub signature: BlsSignature,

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
    pub bitmap: SpoolBitmap,
    pub signature: BlsSignature,
}

/// Propose a standby vote for a live spool in the current epoch
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ProposeStandby {
    /// Standby node address
    pub standby: Address,

    /// Live spool the standby stands by for
    pub spool: SpoolIndex,
}

/// Record one group's aggregate signature for a standby vote
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteStandby {
    /// Standby node address
    pub standby: Address,

    /// Live spool the standby stands by for
    pub spool: SpoolIndex,

    /// Group of the current epoch that signed
    pub group: GroupIndex,

    /// Holders in the group that signed
    pub bitmap: SpoolBitmap,

    /// Aggregate BLS signature over the standby vote message
    pub signature: BlsSignature,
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
    let (vote_address, _) = snapshot_vote_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeSnapshot { hash }.to_bytes(),
    }
}

pub fn build_vote_snapshot_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    hash: Hash,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
) -> Instruction {
    let target_epoch = current_epoch.prev();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (vote_address, _) = snapshot_vote_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteSnapshot {
            hash,
            group,
            bitmap,
            signature,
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
        data: FinalizeSnapshot {
            epoch,
            tape,
        }
        .to_bytes(),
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
    let (vote_address, _) = assignment_vote_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeAssignment { hash }.to_bytes(),
    }
}

pub fn build_vote_assignment_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    hash: Hash,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
    root: Hash,
    settings: NodePreferences,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (vote_address, _) = assignment_vote_pda(current_epoch, target_epoch, hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteAssignment {
            hash,
            group,
            bitmap,
            signature,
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
    let (vote_address, _) = eviction_vote_pda(current_epoch, target_epoch, node);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(target_epoch_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeEviction { node }.to_bytes(),
    }
}

pub fn build_vote_eviction_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    node: Address,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (target_epoch_address, _) = epoch_pda(target_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (vote_address, _) = eviction_vote_pda(current_epoch, target_epoch, node);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(target_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new(node.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteEviction {
            node,
            group,
            bitmap,
            signature,
        }
        .to_bytes(),
    }
}

/// Build the instruction that opens a Vote account for a standby vote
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
    let (vote_address, _) = standby_vote_pda(current_epoch, target_epoch, vote_hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ProposeStandby { standby, spool }.to_bytes(),
    }
}

/// Build the instruction that records a group's signature on a standby vote
pub fn build_vote_standby_ix(
    fee_payer: Address,
    current_epoch: EpochNumber,
    standby: Address,
    spool: SpoolIndex,
    group: GroupIndex,
    bitmap: SpoolBitmap,
    signature: BlsSignature,
) -> Instruction {
    let target_epoch = current_epoch.next();
    let vote_hash = standby_vote_hash(standby, spool);
    let (system_address, _) = system_pda();
    let (curr_epoch_address, _) = epoch_pda(current_epoch);
    let (curr_group_address, _) = group_pda(current_epoch, group);
    let (vote_address, _) = standby_vote_pda(current_epoch, target_epoch, vote_hash);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(curr_epoch_address.into(), false),
            AccountMeta::new_readonly(curr_group_address.into(), false),
            AccountMeta::new(vote_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: VoteStandby {
            standby,
            spool,
            group,
            bitmap,
            signature,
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

    const VOTE_ASSIGNMENT_SIZE: usize = 200;
    const FINALIZE_GROUP_SIZE: usize = 1_336;
    const FINALIZE_GROUP_FIXED_ACCOUNTS: usize = 7;

    fn payload() -> AssignmentGroupPayload {
        let mut members = [Address::new([0; 32]); MAX_GROUP_SIZE];
        for (position, member) in members.iter_mut().enumerate() {
            *member = Address::new([position as u8 + 1; 32]);
        }

        AssignmentGroupPayload::new(
            GroupIndex(2),
            members,
            StorageUnits::mb(100),
            [StorageUnits::zero(); MAX_GROUP_SIZE],
        )
    }

    // hash 32, group 8, bitmap 8, signature 32, root 32 and settings 88
    #[test]
    fn vote_assignment_size() {
        assert_eq!(size_of::<VoteAssignment>(), VOTE_ASSIGNMENT_SIZE);
    }

    // the root and the settings ride in the data and read back as sent
    #[test]
    fn vote_assignment_data() {
        let root = Hash::from([5; 32]);
        let settings = NodePreferences { spool_groups: 4, ..NodePreferences::zeroed() };
        let ix = build_vote_assignment_ix(
            Address::new_unique(),
            EpochNumber(9),
            Hash::from([7; 32]),
            GroupIndex(1),
            SpoolBitmap::from_indices(&[0, 1]),
            BlsSignature::zeroed(),
            root,
            settings,
        );

        let decoded = VoteAssignment::try_from_bytes(&ix.data[1..]).expect("decode");

        assert_eq!(decoded.hash, Hash::from([7; 32]));
        assert_eq!(decoded.root, root);
        assert_eq!(decoded.settings, settings);
    }

    // epoch 8, payload 816 and a proof of sixteen hashes
    #[test]
    fn finalize_group_size() {
        assert_eq!(size_of::<FinalizeGroup>(), FINALIZE_GROUP_SIZE);
    }

    // the holders follow the fixed accounts, writable, in payload order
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

    // a narrow group passes only its first n holders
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

    // the target epoch is writable, since an eviction takes a join off it
    #[test]
    fn vote_eviction_accounts() {
        let node = Address::new_unique();
        let ix = build_vote_eviction_ix(
            Address::new_unique(),
            EpochNumber(9),
            node,
            GroupIndex(0),
            SpoolBitmap::from_indices(&[0]),
            BlsSignature::zeroed(),
        );

        let (target_epoch_address, _) = epoch_pda(EpochNumber(10));

        assert_eq!(ix.accounts.len(), 9);
        assert_eq!(Address::from(ix.accounts[3].pubkey), target_epoch_address);
        assert!(ix.accounts[3].is_writable);
        assert_eq!(Address::from(ix.accounts[6].pubkey), node);
    }

    // propose standby passes only fee payer, system, current epoch, vote, system program, event and program
    #[test]
    fn propose_standby_accounts() {
        let fee_payer = Address::new_unique();
        let standby = Address::new_unique();
        let spool = SpoolIndex(7);
        let vote_hash = standby_vote_hash(standby, spool);
        let (vote_address, _) = standby_vote_pda(EpochNumber(9), EpochNumber(10), vote_hash);

        let ix = build_propose_standby_ix(fee_payer, EpochNumber(9), standby, spool);

        assert_eq!(ix.accounts.len(), 7);
        assert_eq!(Address::from(ix.accounts[0].pubkey), fee_payer);
        assert_eq!(Address::from(ix.accounts[2].pubkey), epoch_pda(EpochNumber(9)).0);
        assert!(!ix.accounts[2].is_writable);
        assert_eq!(Address::from(ix.accounts[3].pubkey), vote_address);
        assert!(ix.accounts[3].is_writable);

        let decoded = ProposeStandby::try_from_bytes(&ix.data[1..]).expect("decode");
        assert_eq!(decoded.standby, standby);
        assert_eq!(decoded.spool, spool);
    }

    // vote standby passes current epoch, group and vote with no target epoch or node account
    #[test]
    fn vote_standby_accounts() {
        let fee_payer = Address::new_unique();
        let standby = Address::new_unique();
        let spool = SpoolIndex(21);
        let group = GroupIndex(1);
        let vote_hash = standby_vote_hash(standby, spool);
        let (vote_address, _) = standby_vote_pda(EpochNumber(9), EpochNumber(10), vote_hash);

        let ix = build_vote_standby_ix(
            fee_payer,
            EpochNumber(9),
            standby,
            spool,
            group,
            SpoolBitmap::from_indices(&[0, 1]),
            BlsSignature::zeroed(),
        );

        assert_eq!(ix.accounts.len(), 7);
        assert_eq!(Address::from(ix.accounts[2].pubkey), epoch_pda(EpochNumber(9)).0);
        assert!(!ix.accounts[2].is_writable);
        assert_eq!(Address::from(ix.accounts[3].pubkey), group_pda(EpochNumber(9), group).0);
        assert!(!ix.accounts[3].is_writable);
        assert_eq!(Address::from(ix.accounts[4].pubkey), vote_address);
        assert!(ix.accounts[4].is_writable);

        let decoded = VoteStandby::try_from_bytes(&ix.data[1..]).expect("decode");
        assert_eq!(decoded.standby, standby);
        assert_eq!(decoded.spool, spool);
        assert_eq!(decoded.group, group);
    }
}
