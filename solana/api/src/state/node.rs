use tape_crypto::address::Address;
use tape_solana::*;
use tape_core::staking::{RateSpan, StakingPool};
use tape_core::system::{NodeKind, NodeMetadata, NodePreferences, Seat};
use tape_core::types::EpochNumber;
use tape_core::types::NodeId;

use super::AccountType;
use crate::program::{EPOCH_VALUES, SEAT_COUNT};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct Node {
    /// The unique identifier for this pool.
    pub id: NodeId,

    /// The authority that owns this node.
    pub authority: Address,

    /// The `NodeKind` this node registered as.
    pub kind: u64,

    /// Metadata about this storage node.
    pub metadata: NodeMetadata,

    /// The node's seats for the previous, current, and next epoch.
    pub seats: [Seat; SEAT_COUNT],

    /// The staking pool associated with this node.
    pub pool: StakingPool<EPOCH_VALUES>,

    /// The epoch when this node was registered.
    pub registered_epoch: EpochNumber,

    /// The last epoch this node synced via SyncSpool.
    pub latest_sync_epoch: EpochNumber,

    /// The last epoch this node's pool was advanced via AdvancePool.
    pub latest_advance_epoch: EpochNumber,

    /// The last epoch this node claimed block fees via ClaimBlockFees.
    pub latest_claim_epoch: EpochNumber,

    /// First epoch covered by the current open pool rate span.
    pub rate_span_start: EpochNumber,

    /// Epoch through which this node is barred from joining a committee.
    pub suspended_until: EpochNumber,

    /// Preferences for this storage node.
    pub preferences: NodePreferences,
}

impl Node {
    #[inline]
    pub fn kind(&self) -> Option<NodeKind> {
        NodeKind::try_from(self.kind).ok()
    }

    pub fn rate_span(&self, address: Address, current_epoch: EpochNumber) -> RateSpan {
        RateSpan {
            node: address,
            start_epoch: self.rate_span_start,
            end_epoch: current_epoch,
            rate: self.pool.get_current_rate(),
        }
    }

    /// The node's seat for `epoch`, when it joined that epoch.
    pub fn get_seat(&self, epoch: EpochNumber) -> Option<Seat> {
        let seat = self.seats[get_seat_position(epoch)];

        seat.is_for(epoch).then_some(seat)
    }

    /// The node's seat for `epoch`, for a change in place.
    pub fn get_seat_mut(&mut self, epoch: EpochNumber) -> Option<&mut Seat> {
        let seat = &mut self.seats[get_seat_position(epoch)];

        seat.is_for(epoch).then_some(seat)
    }

    /// Write `seat` at the position for its epoch.
    ///
    /// The position held the seat for three epochs earlier, which no
    /// instruction reads any more.
    pub fn set_seat(&mut self, seat: Seat) {
        self.seats[get_seat_position(seat.epoch)] = seat;
    }

    /// Empty the node's seat for `epoch` and return what it held.
    pub fn clear_seat(&mut self, epoch: EpochNumber) -> Option<Seat> {
        let seat = self.get_seat(epoch)?;
        self.seats[get_seat_position(epoch)] = Seat::zeroed();

        Some(seat)
    }
}

tape_solana::state!(AccountType, Node);

fn get_seat_position(epoch: EpochNumber) -> usize {
    (epoch.0 % SEAT_COUNT as u64) as usize
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use tape_core::types::coin::TAPE;
    use tape_core::types::StorageUnits;

    use super::*;

    const NODE_SIZE: usize = 816;

    // Node layout is 816 bytes with no trailing padding.
    #[test]
    fn node_size() {
        assert_eq!(size_of::<Node>(), NODE_SIZE);
        assert_eq!(size_of::<[Seat; SEAT_COUNT]>() % 8, 0);
    }

    // a zeroed Node holds no seat, for epoch 0 too
    #[test]
    fn zeroed_seats() {
        let mut node = Node::zeroed();

        for epoch in 0..6 {
            assert_eq!(node.get_seat(EpochNumber(epoch)), None);
            assert!(node.get_seat_mut(EpochNumber(epoch)).is_none());
            assert_eq!(node.clear_seat(EpochNumber(epoch)), None);
        }
    }

    // a seat reads back for its own epoch and for no other
    #[test]
    fn seat_epoch() {
        let mut node = Node::zeroed();
        let seat = Seat::new(EpochNumber(7), TAPE(500));

        node.set_seat(seat);

        assert_eq!(node.get_seat(EpochNumber(7)), Some(seat));
        assert_eq!(node.get_seat(EpochNumber(4)), None);
        assert_eq!(node.get_seat(EpochNumber(10)), None);
        assert_eq!(node.get_seat(EpochNumber(6)), None);
        assert_eq!(node.get_seat(EpochNumber(8)), None);
    }

    // the previous, the current and the next epoch each keep their own seat
    #[test]
    fn three_seats() {
        let mut node = Node::zeroed();

        for epoch in 5..8 {
            node.set_seat(Seat::new(EpochNumber(epoch), TAPE(epoch)));
        }

        for epoch in 5..8 {
            let seat = node.get_seat(EpochNumber(epoch)).expect("seat");
            assert_eq!(seat.stake, TAPE(epoch));
        }
    }

    // the join for N+2 lands on the seat for N-1 and leaves N and N+1 alone
    #[test]
    fn join_reuses_oldest() {
        let mut node = Node::zeroed();
        for epoch in 5..8 {
            node.set_seat(Seat::new(EpochNumber(epoch), TAPE(epoch)));
        }

        node.set_seat(Seat::new(EpochNumber(8), TAPE(8)));

        assert_eq!(node.get_seat(EpochNumber(5)), None);
        assert!(node.get_seat(EpochNumber(6)).is_some());
        assert!(node.get_seat(EpochNumber(7)).is_some());
        assert!(node.get_seat(EpochNumber(8)).is_some());
    }

    // a change through the mutable seat is kept
    #[test]
    fn seat_change() {
        let mut node = Node::zeroed();
        node.set_seat(Seat::new(EpochNumber(3), TAPE(9)));

        let seat = node.get_seat_mut(EpochNumber(3)).expect("seat");
        seat.spools += 1;
        seat.assigned = StorageUnits(64);

        let seat = node.get_seat(EpochNumber(3)).expect("seat");
        assert_eq!(seat.spools, 1);
        assert_eq!(seat.assigned, StorageUnits(64));
    }

    // clearing returns the seat and leaves the others in place
    #[test]
    fn clear_one() {
        let mut node = Node::zeroed();
        node.set_seat(Seat::new(EpochNumber(3), TAPE(9)));
        node.set_seat(Seat::new(EpochNumber(4), TAPE(9)));

        let cleared = node.clear_seat(EpochNumber(4)).expect("seat");

        assert_eq!(cleared.stake, TAPE(9));
        assert_eq!(node.get_seat(EpochNumber(4)), None);
        assert!(node.get_seat(EpochNumber(3)).is_some());
        assert_eq!(node.clear_seat(EpochNumber(4)), None);
    }
}
