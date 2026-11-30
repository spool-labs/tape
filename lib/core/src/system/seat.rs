use bytemuck::{Pod, Zeroable};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::types::*;

/// The record of one node's join for one epoch, kept on its own Node account.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct Seat {
    /// The seat is for this epoch.
    pub epoch: EpochNumber,

    /// The node's pool stake, counted at the join.
    pub stake: Coin<TAPE>,

    /// The node holds this many spools in the epoch.
    pub spools: u64,

    /// The node is assigned this much storage in the epoch.
    pub assigned: StorageUnits,

    /// The node blacklisted this much storage in the epoch.
    pub blacklisted: StorageUnits,
}

impl Seat {
    pub fn new(epoch: EpochNumber, stake: Coin<TAPE>) -> Self {
        Seat {
            epoch,
            stake,
            ..Seat::zeroed()
        }
    }

    /// True when this seat records a join for `epoch`.
    ///
    /// A seat with no stake is empty, so a zeroed seat never reads as a join
    /// for epoch 0.
    pub fn is_for(&self, epoch: EpochNumber) -> bool {
        self.epoch == epoch && self.stake > TAPE::zero()
    }
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use super::*;

    const SEAT_SIZE: usize = 40;

    // a seat is five 8-byte fields with no padding
    #[test]
    fn seat_size() {
        assert_eq!(size_of::<Seat>(), SEAT_SIZE);
    }

    // a seat counts only for the epoch it carries
    #[test]
    fn seat_epoch() {
        let seat = Seat::new(EpochNumber(7), TAPE(1));

        assert!(seat.is_for(EpochNumber(7)));
        assert!(!seat.is_for(EpochNumber(4)));
        assert!(!seat.is_for(EpochNumber(10)));
    }

    // a zeroed seat is empty, for epoch 0 too
    #[test]
    fn zeroed_seat() {
        let seat = Seat::zeroed();

        assert!(!seat.is_for(EpochNumber(0)));
        assert!(Seat::new(EpochNumber(0), TAPE(1)).is_for(EpochNumber(0)));
    }

    // a new seat holds no spools
    #[test]
    fn new_seat() {
        let seat = Seat::new(EpochNumber(3), TAPE(500));

        assert_eq!(seat.spools, 0);
        assert_eq!(seat.assigned, StorageUnits::zero());
        assert_eq!(seat.blacklisted, StorageUnits::zero());
    }
}
