use bytemuck::{Pod, Zeroable};
use num_enum::TryFromPrimitive;
use tape_core::bls::BlsPubkey;
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::staking::RateSpan;
use tape_core::system::NodePreferences;
use tape_core::types::{EpochNumber, NodeId, SpoolBitmap, SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
use tape_core::types::coin::{Coin, TAPE};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_solana::{invoke_signed_with_bump, AccountInfo, ProgramResult};

use crate::instruction::build_event_ix;
use crate::program::tapedrive::{EVENT, EVENT_BUMP};

/// Discriminator for event types.
/// Events are grouped in 0x10-sized ranges for extensibility.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, TryFromPrimitive)]
pub enum EventType {
    Unknown = 0,

    // Track
    TrackCertified = 0x13,
    TrackDeleted = 0x14,
    TrackInvalidated = 0x15,
    TrackWritten = 0x16,

    // Tape
    TapeReserved = 0x20,
    TapeClosed = 0x21,
    TapeExtended = 0x22,
    TapeRewound = 0x23,
    TapeRenewed = 0x24,
    TapeKeyRotated = 0x25,

    // Node
    NodeRegistered = 0x30,
    NodeJoinedCommittee = 0x31,
    SpoolSynced = 0x32,
    PoolAdvanced = 0x33,
    NodeEvicted = 0x34,
    StandbyVoted = 0x35,

    // Epoch
    EpochCommitted = 0x40,
    EpochAdvanced = 0x41,
    EpochCreated = 0x42,

    // Staking
    StakeDeposited = 0x50,
    StakeUnlockRequested = 0x51,
    StakeWithdrawn = 0x52,

    // Commission
    CommissionClaimed = 0x60,

    // Vote
    VoteProposed = 0x70,
    VoteRecorded = 0x71,

    // Snapshot
    SnapshotFinalized = 0x72,

    // Assignment
    AssignmentFinalized = 0x80,

    // Share
    ShareCreated = 0x90,
    ShareClosed = 0x91,
}

impl EventType {
    /// Call the program's `Event` instruction with an event's bytes as its
    /// data, signed by the event address
    pub fn emit<'info>(
        event: &[u8],
        event_info: &AccountInfo<'info>,
        program_info: &AccountInfo<'info>,
    ) -> ProgramResult {
        invoke_signed_with_bump(
            &build_event_ix(event),
            &[event_info.clone(), program_info.clone()],
            &[EVENT],
            EVENT_BUMP,
        )
    }
}

/// Emitted when a track achieves certification quorum.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackCertified {
    /// Track account address
    pub track: Address,

    /// Certification epoch
    pub epoch: EpochNumber,

    /// Committee members who signed
    pub signer_count: u64,

    /// Total spool weight of signers
    pub signer_weight: u64,
}

tape_solana::event!(EventType, TrackCertified);

/// Emitted when a track is deleted from its tape.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackDeleted {
    /// Track account address
    pub track: Address,

    /// Parent tape address
    pub tape: Address,

    /// The deleted leaf's `key_hash`, for reference
    pub key_hash: Hash,

    /// Storage being freed
    pub size: StorageUnits,
}

tape_solana::event!(EventType, TrackDeleted);

/// Emitted when a track is soft-deleted (marked invalid, account preserved).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackInvalidated {
    /// Track account address
    pub track: Address,

    /// Invalidation epoch
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, TrackInvalidated);

/// Emitted when a new track write is committed into the tape tree.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackWritten {
    /// The epoch when the track was written
    pub epoch: EpochNumber,

    /// Parent tape address
    pub tape: Address,

    /// The tape's number, which is part of the track's address
    pub tape_number: TapeNumber,

    /// Track account address
    pub track: Address,

    /// Track index within the tape
    pub track_number: TrackNumber,

    /// The virtual group this track was stamped with
    pub group: VirtualGroup,

    /// The track's flags: the ones the write asked for plus the tape's
    pub flags: u64,

    /// The compressed track hash that was added to the tape's merkle tree
    pub track_hash: Hash,
}

tape_solana::event!(EventType, TrackWritten);

/// Emitted when storage capacity is reserved.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeReserved {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier.
    pub id: TapeNumber,

    /// Tape behavior flags.
    pub flags: u64,

    /// Owner who reserved
    pub authority: Address,

    /// Reserved capacity in bytes
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately.
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards.
    pub scheduled: Coin<TAPE>,
}

tape_solana::event!(EventType, TapeReserved);

/// Emitted when a tape's capacity or expiry is extended.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeExtended {
    /// Tape account address
    pub tape: Address,

    /// Token source owner who paid
    pub payer: Address,

    /// Reserved capacity after the extend
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch after the extend
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards
    pub scheduled: Coin<TAPE>,
}

tape_solana::event!(EventType, TapeExtended);

/// Emitted when a tape account is closed. Every track on it is gone.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeClosed {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier, which is never given out again
    pub id: TapeNumber,

    /// Epoch of the close
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, TapeClosed);

/// Emitted when a tape is rewound: its tracks are removed and its reservation stays.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeRewound {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier
    pub id: TapeNumber,

    /// Epoch of the rewind
    pub epoch: EpochNumber,

    /// The next track written gets this number, and every track numbered below it is gone
    pub tree_start: TrackNumber,

    /// The tape's rewind count after the rewind
    pub rewind_count: u64,
}

tape_solana::event!(EventType, TapeRewound);

/// Emitted when an expired tape is reserved again under its tape number.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeRenewed {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier
    pub id: TapeNumber,

    /// Reserved capacity in bytes
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards
    pub scheduled: Coin<TAPE>,

    /// The next track written gets this number, and every track numbered below it is gone
    pub tree_start: TrackNumber,

    /// The tape's rewind count after the renew
    pub rewind_count: u64,
}

tape_solana::event!(EventType, TapeRenewed);

/// Emitted when a tape's encryption index is incremented.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeKeyRotated {
    /// Tape account address
    pub tape: Address,

    /// New encryption index after rotation
    pub encryption_index: u64,
}

tape_solana::event!(EventType, TapeKeyRotated);

/// Emitted when an on-chain share grant is created or its expiry is updated.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ShareCreated {
    /// Tape account address
    pub tape: Address,

    /// Tape's monotonic `Tape.id`
    pub tape_number: TapeNumber,

    /// Tape's `Tape.rewind_count`
    pub tape_rewind_count: u64,

    /// Reader identity
    pub reader: Address,

    /// Hash of the shared file or folder scope
    pub key_hash: Hash,

    /// Operator who created/updated the share
    pub signer: Address,

    /// Account that paid rent for the Share PDA
    pub rent_payer: Address,

    /// Unix timestamp (seconds) when this grant expires
    pub expiry: i64,
}

tape_solana::event!(EventType, ShareCreated);

/// Emitted when an on-chain share grant is closed.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ShareClosed {
    /// Tape account address
    pub tape: Address,

    /// Reader identity
    pub reader: Address,

    /// Hash of the shared file or folder scope
    pub key_hash: Hash,
}

tape_solana::event!(EventType, ShareClosed);

/// Emitted when a storage node registers.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeRegistered {
    /// Node account address
    pub node: Address,

    /// Assigned unique node ID
    pub id: NodeId,

    /// Node operator pubkey
    pub authority: Address,

    /// Registration epoch
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeRegistered);

/// Emitted when a join puts a node in the next epoch's joined set.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeJoinedCommittee {
    /// Node account address
    pub node: Address,

    /// Stake in TAPE flux units
    pub stake: Coin<TAPE>,

    /// The node's BLS public key at the join
    pub key: BlsPubkey,

    /// The node's preferences at the join, which the settings tally reads
    pub preferences: NodePreferences,

    /// When node becomes active
    pub activation_epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeJoinedCommittee);

/// Emitted when a committee quorum evicts a node from an epoch's committee.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeEvicted {
    /// Node account address being evicted
    pub node: Address,

    /// Epoch the node is evicted from (and suspended through)
    pub target_epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeEvicted);

/// Emitted when a standby vote lands for a live spool in the voting epoch
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StandbyVoted {
    /// Standby node address
    pub standby: Address,

    /// Live spool the standby stands by for
    pub spool: SpoolIndex,

    /// Epoch the vote landed in
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, StandbyVoted);

/// Emitted when a single spool's owner attests data sync.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SpoolSynced {
    /// Node account address (owner of the synced spool)
    pub node: Address,

    /// Epoch being synced
    pub epoch: EpochNumber,

    /// Spool group containing the spool
    pub group: GroupIndex,

    /// Index within the group (0 .. n)
    pub spool: SpoolIndex,

    /// Resulting current epoch phase after this sync.
    pub phase: u64,
}

tape_solana::event!(EventType, SpoolSynced);

/// Emitted when a pool applies its previous-epoch reward claim via `AdvancePool`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct PoolAdvanced {
    /// Node account address (the pool being advanced)
    pub node: Address,

    /// Previous epoch absorbed by this advance
    pub epoch: EpochNumber,

    /// Closed rate span written to the node history tape.
    pub span: RateSpan,

    /// Pool stake after this advance applied scheduled changes and rewards.
    pub stake: Coin<TAPE>,
}

tape_solana::event!(EventType, PoolAdvanced);

/// Emitted on `commit_epoch` (Active → Closing).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct EpochCommitted {
    /// Epoch transitioning to Closing
    pub epoch: EpochNumber,

    /// Slot hash captured as the next epoch's nonce
    pub next_nonce: Hash,
}

tape_solana::event!(EventType, EpochCommitted);

/// Emitted when an epoch account is created.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct EpochCreated {
    /// Created epoch account.
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, EpochCreated);

/// Emitted on `advance_epoch` (Closing -> next Sync).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct EpochAdvanced {
    /// Previous epoch
    pub old_epoch: EpochNumber,

    /// New epoch
    pub new_epoch: EpochNumber,

    /// Unix timestamp
    pub timestamp: i64,

    /// Stake of every node that joined the new epoch, counted at its join:
    /// the new epoch's `joined_stake`. It includes the stake of joined nodes
    /// left outside the active set.
    pub total_stake: Coin<TAPE>,

    /// Size of the new epoch's active set: the smaller of its `joined_count`
    /// and the committee size in force while its assignment was built. A
    /// member with no spools is counted. `preferences.committee_size` is the
    /// cap for a later epoch.
    pub committee_count: u64,

    /// The settings the assignment vote landed for the new epoch.
    pub preferences: NodePreferences,

    /// Randomness seed for the new epoch (captured at the previous commit)
    pub nonce: Hash,

    /// TAPE flux units released from the subsidy vault.
    pub subsidy: Coin<TAPE>,
}

tape_solana::event!(EventType, EpochAdvanced);

/// Emitted when a user stakes TAPE.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeDeposited {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Target pool
    pub pool: Address,

    /// TAPE flux units
    pub amount: Coin<TAPE>,

    /// When stake activates
    pub activation_epoch: EpochNumber,
}

tape_solana::event!(EventType, StakeDeposited);

/// Emitted when unstake is initiated (starts cooldown).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeUnlockRequested {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Pool
    pub pool: Address,

    /// Amount being unlocked
    pub amount: Coin<TAPE>,

    /// When withdrawal available
    pub withdraw_epoch: EpochNumber,
}

tape_solana::event!(EventType, StakeUnlockRequested);

/// Emitted when stake is fully withdrawn.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeWithdrawn {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Pool
    pub pool: Address,

    /// Principal returned
    pub principal: Coin<TAPE>,

    /// Rewards earned
    pub rewards: Coin<TAPE>,
}

tape_solana::event!(EventType, StakeWithdrawn);

/// Emitted when a node operator claims commission.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CommissionClaimed {
    /// Node account address
    pub node: Address,

    /// Node operator
    pub authority: Address,

    /// TAPE flux units claimed
    pub amount: Coin<TAPE>,
}

tape_solana::event!(EventType, CommissionClaimed);

/// Emitted when a snapshot or assignment candidate vote account is created.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteProposed {
    /// `VoteKind` as `u64`.
    pub kind: u64,

    /// Vote account address.
    pub vote: Address,

    /// Epoch whose groups are voting.
    pub voting_epoch: EpochNumber,

    /// Epoch the candidate value applies to.
    pub target_epoch: EpochNumber,

    /// Snapshot hash, or the vote hash of an assignment proposal.
    pub hash: Hash,

    /// Number of groups required to land this candidate.
    pub total_groups: u64,
}

tape_solana::event!(EventType, VoteProposed);

/// Emitted when a group records a vote for a snapshot or assignment candidate.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteRecorded {
    /// `VoteKind` as `u64`.
    pub kind: u64,

    /// Vote account address.
    pub vote: Address,

    /// Epoch whose groups are voting.
    pub voting_epoch: EpochNumber,

    /// Epoch the candidate value applies to.
    pub target_epoch: EpochNumber,

    /// Snapshot hash, or the vote hash of an assignment proposal.
    pub hash: Hash,

    /// The spool group whose owners signed.
    pub group: GroupIndex,

    /// Number of signers in this cert.
    pub signer_count: u64,

    /// Number of groups recorded after this vote.
    pub signed_groups: u64,

    /// Number of groups required to land this candidate.
    pub total_groups: u64,

    /// Which of the group's members signed this cert.
    pub bitmap: SpoolBitmap,
}

tape_solana::event!(EventType, VoteRecorded);

/// Emitted when the canonical epoch snapshot tape is created.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SnapshotFinalized {
    /// Epoch the snapshot belongs to.
    pub epoch: EpochNumber,

    /// Canonical snapshot hash.
    pub hash: Hash,

    /// Snapshot tape account address.
    pub snapshot_tape: Address,
}

tape_solana::event!(EventType, SnapshotFinalized);

/// Emitted when one group from the canonical assignment is finalized.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct AssignmentFinalized {
    /// Epoch the assignment group belongs to.
    pub epoch: EpochNumber,

    /// Canonical assignment hash.
    pub hash: Hash,

    /// Finalized spool group.
    pub group: GroupIndex,

    /// Group account address.
    pub group_account: Address,

    /// Per-spool committed size for this group.
    pub size: StorageUnits,

    /// Number of groups finalized after this group lands.
    pub total_groups: u64,

    /// Total assigned storage after this group lands.
    pub total_assigned: StorageUnits,
}

tape_solana::event!(EventType, AssignmentFinalized);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_event_type_values() {
        assert_eq!(EventType::TrackCertified as u8, 0x13);
        assert_eq!(EventType::TapeReserved as u8, 0x20);
        assert_eq!(EventType::TapeClosed as u8, 0x21);
        assert_eq!(EventType::TapeExtended as u8, 0x22);
        assert_eq!(EventType::TapeRewound as u8, 0x23);
        assert_eq!(EventType::TapeRenewed as u8, 0x24);
        assert_eq!(EventType::TapeKeyRotated as u8, 0x25);
        assert_eq!(EventType::NodeRegistered as u8, 0x30);
        assert_eq!(EventType::NodeEvicted as u8, 0x34);
        assert_eq!(EventType::StandbyVoted as u8, 0x35);
        assert_eq!(EventType::EpochCommitted as u8, 0x40);
        assert_eq!(EventType::EpochAdvanced as u8, 0x41);
        assert_eq!(EventType::StakeDeposited as u8, 0x50);
        assert_eq!(EventType::CommissionClaimed as u8, 0x60);
        assert_eq!(EventType::VoteProposed as u8, 0x70);
        assert_eq!(EventType::VoteRecorded as u8, 0x71);
        assert_eq!(EventType::SnapshotFinalized as u8, 0x72);
        assert_eq!(EventType::PoolAdvanced as u8, 0x33);
        assert_eq!(EventType::AssignmentFinalized as u8, 0x80);
        assert_eq!(EventType::ShareCreated as u8, 0x90);
        assert_eq!(EventType::ShareClosed as u8, 0x91);
    }

    #[test]
    fn test_event_sizes() {
        assert!(TrackCertified::size_of() < 1024);
        assert!(TrackDeleted::size_of() < 1024);
        assert!(TapeReserved::size_of() < 1024);
        assert!(TapeExtended::size_of() < 1024);
        assert!(TapeClosed::size_of() < 1024);
        assert!(TapeRewound::size_of() < 1024);
        assert!(TapeRenewed::size_of() < 1024);
        assert!(TapeKeyRotated::size_of() < 1024);
        assert!(ShareCreated::size_of() < 1024);
        assert!(ShareClosed::size_of() < 1024);
        assert!(EpochCommitted::size_of() < 1024);
        assert!(EpochAdvanced::size_of() < 1024);
        assert!(SpoolSynced::size_of() < 1024);
        assert!(PoolAdvanced::size_of() < 1024);
        assert!(StakeDeposited::size_of() < 1024);
        assert!(VoteProposed::size_of() < 1024);
        assert!(VoteRecorded::size_of() < 1024);
        assert!(SnapshotFinalized::size_of() < 1024);
        assert!(AssignmentFinalized::size_of() < 1024);
        assert!(StandbyVoted::size_of() < 1024);
    }
}
