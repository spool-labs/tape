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

    /// Settings for this epoch, written when the assignment vote lands.
    pub preferences: NodePreferences,

    /// Seed from the slot hash.
    pub nonce: Hash,

    /// Voted on snapshot hash for the previous epoch.
    pub snapshot_hash: Hash,

    /// Voted on assignment hash for the next epoch.
    pub assignment_hash: Hash,

    /// Sum of spool storage assigned to nodes at the end of the last epoch.
    pub total_assigned: StorageUnits,

    /// Sums the stake of the nodes that joined this epoch.
    pub joined_stake: Coin<TAPE>,

    /// The number of groups created so far. 
    /// We can't start the epoch until we have all groups that should exist created.
    pub total_groups: u64,

    /// Count of nodes that want to be part of the active set.
    /// This number can exceed the number of nodes that will actually be assigned to groups.
    pub joined_count: u64,

    /// Counts the nodes that hold a spool in this epoch.
    pub active_count: u64,

    /// Merkle root of block-fee payouts for this epoch.
    pub payout_root: Hash,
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

    const EPOCH_SIZE: usize = 320;

    // Epoch layout is 320 bytes with no trailing padding.
    #[test]
    fn epoch_size() {
        assert_eq!(size_of::<Epoch>(), EPOCH_SIZE);
    }
}
