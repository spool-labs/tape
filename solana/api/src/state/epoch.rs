use tape_solana::*;
use tape_core::system::{EpochState, NodePreferences};
use tape_core::types::{EpochNumber, SlotNumber, StorageUnits};
use tape_core::types::coin::{Coin, TAPE};
use tape_crypto::Hash;

use super::AccountType;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct Epoch {
    /// Epoch number this account belongs to.
    pub id: EpochNumber,

    /// Solana slot at which this epoch began.
    pub start_slot: SlotNumber,

    /// Wall-clock timestamp (seconds) when this epoch began.
    pub start_time: i64,

    /// The state of the current epoch.
    pub state: EpochState,

    /// Seed from the slot hash, written when the epoch before is committed,
    /// and for epoch 1 when the network starts.
    pub nonce: Hash,

    /// Voted on snapshot hash for the previous epoch.
    pub snapshot_hash: Hash,

    /// Voted on assignment hash for the next epoch.
    pub assignment_hash: Hash,

    /// Number of spool groups created in this epoch so far.
    pub total_groups: u64,

    /// Sum of spool storage assigned to nodes at the end of the last epoch.
    pub total_assigned: StorageUnits,

    /// Counts the nodes that joined this epoch. A join adds one and an
    /// eviction takes one off.
    pub joined_count: u64,

    /// Sums the stake of the nodes that joined this epoch, counted at each
    /// join.
    pub joined_stake: Coin<TAPE>,

    /// Counts the nodes that hold a spool in this epoch. It never passes the
    /// committee size in force while the assignment is finalized.
    pub holder_count: u64,

    /// Settings for this epoch, written when the assignment vote lands.
    pub preferences: NodePreferences,
}

tape_solana::state!(AccountType, Epoch);

impl Epoch {
    pub fn has_snapshot_hash(&self) -> bool {
        self.snapshot_hash != Hash::zeroed()
    }

    pub fn has_assignment_hash(&self) -> bool {
        self.assignment_hash != Hash::zeroed()
    }
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use super::*;

    const EPOCH_SIZE: usize = 264;

    // an Epoch grows by three 8-byte counters, with no padding
    #[test]
    fn epoch_size() {
        assert_eq!(size_of::<Epoch>(), EPOCH_SIZE);
    }
}
