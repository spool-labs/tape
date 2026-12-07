use bytemuck::{Pod, Zeroable};
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SpoolBitmap, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use super::EventType;

/// Emitted when a candidate `Proposal` account is created.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteProposed {
    /// `VoteKind` as `u64`.
    pub kind: u64,

    /// Proposal account address.
    pub vote: Address,

    /// Epoch whose groups are voting.
    pub voting_epoch: EpochNumber,

    /// Epoch the candidate value applies to.
    pub target_epoch: EpochNumber,

    /// Candidate vote hash.
    pub hash: Hash,

    /// Number of groups required to land this candidate.
    pub total_groups: u64,
}

tape_solana::event!(EventType, VoteProposed);

/// Emitted when a group crosses quorum on a candidate `Proposal`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct VoteRecorded {
    /// `VoteKind` as `u64`.
    pub kind: u64,

    /// Proposal account address.
    pub vote: Address,

    /// Epoch whose groups are voting.
    pub voting_epoch: EpochNumber,

    /// Epoch the candidate value applies to.
    pub target_epoch: EpochNumber,

    /// Candidate vote hash.
    pub hash: Hash,

    /// The spool group whose members voted.
    pub group: GroupIndex,

    /// Number of group members that voted.
    pub signer_count: u64,

    /// Number of groups recorded after this vote.
    pub signed_groups: u64,

    /// Number of groups required to land this candidate.
    pub total_groups: u64,

    /// Bitmap of group-local spool indices that voted.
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
