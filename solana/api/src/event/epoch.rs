use bytemuck::{Pod, Zeroable};
use tape_core::spooler::GroupIndex;
use tape_core::system::NodePreferences;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::{EpochNumber, SpoolIndex};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use super::EventType;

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
