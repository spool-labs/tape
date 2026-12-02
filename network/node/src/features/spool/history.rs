//! The owner_history is our record of who owned each spool in each of the
//! last few epochs. We need it because a node keeps a spool's slices for 4
//! epochs after it loses the spool, so the past owners are the first nodes we
//! ask for our slice.
//!
//! ```text
//! in each epoch, write down the owners of every live group
//! to find who owned a spool in an epoch:
//!   read its group's record, or the record of the group that carried it
//! ```

use std::collections::HashSet;

use tape_core::encoding::ErasureCode;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::spooler::{GroupFold, VirtualGroup};
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_protocol::{EpochBundle, ProtocolState};
use tape_recover::history::{EpochOwners, OwnerHistory};
use tape_recover::limits::SpoolLimits;
use tape_store::ops::SpoolOps;
use tape_store::TapeStore;
use tape_store_api::Store;

use crate::features::spool::error::SpoolError;

/// Record one epoch's owners: every position of every live group, zero
/// where nobody holds it, keeping any group record already written
pub fn record_epoch_owners<Db: Store>(
    store: &TapeStore<Db>,
    bundle: &EpochBundle,
    profile: ErasureCode,
) -> Result<(), SpoolError> {
    let Some(fold) = bundle.fold() else {
        return Ok(());
    };
    let epoch = bundle.epoch.id;
    let width = usize::from(profile.n()).min(MAX_GROUP_SIZE);
    let mut owners = Vec::with_capacity(bundle.groups().len() * width);
    for group in bundle.groups() {
        let Some(virtual_group) = fold.virtual_group(group.id) else {
            continue;
        };
        if store.get_owners(epoch, virtual_group, profile)?.is_some() {
            continue;
        }
        for position in 0..width {
            let owner = group.spools[position].node;
            owners.push((group.id.spool_at(position), owner));
        }
    }
    if owners.is_empty() {
        return Ok(());
    }
    Ok(store.put_owners(epoch, &owners)?)
}

/// Clear every evicted holder from the kept epochs and point its positions
/// in the closed epoch at the first active standby voted for each spool
pub fn hand_off_evicted<Db: Store>(
    store: &TapeStore<Db>,
    closed: &ProtocolState,
    profile: ErasureCode,
    limits: &SpoolLimits,
) -> Result<(), SpoolError> {
    let epoch = closed.epoch();
    let from = epoch.saturating_sub(EpochNumber(limits.keep_epochs));
    let width = usize::from(profile.n()).min(MAX_GROUP_SIZE);
    let mut cleared = HashSet::new();
    let mut rewrites = Vec::new();
    for group in closed.current.groups() {
        for position in 0..width {
            let holder = group.spools[position].node;
            if holder == Address::default() || !closed.is_evicted(holder) {
                continue;
            }
            if cleared.insert(holder) {
                store.clear_owner(holder, from, epoch)?;
            }
            let spool = group.id.spool_at(position);
            if let Some(standby) = closed.get_standbys(spool).first() {
                rewrites.push((spool, standby.node));
            }
        }
    }
    if !rewrites.is_empty() {
        store.put_owners(epoch, &rewrites)?;
    }
    Ok(())
}

/// Read a virtual group's owners from now back over the kept epochs
pub fn load_owner_history<Db: Store>(
    store: &TapeStore<Db>,
    now: EpochNumber,
    group: VirtualGroup,
    profile: ErasureCode,
    limits: &SpoolLimits,
) -> Result<OwnerHistory, SpoolError> {
    let mut epochs = Vec::new();
    for back in 0..=limits.keep_epochs.min(now.as_u64()) {
        let epoch = EpochNumber(now.as_u64() - back);
        let read = get_carrier_owners(store, epoch, group, profile)?;
        if let Some(owners) = read {
            epochs.push(EpochOwners { epoch, owners });
        }
    }
    Ok(OwnerHistory { now, epochs })
}

/// The owners of the live group that carried `group` in `epoch`
///
/// An epoch's records cover every position of every group live in it. The
/// carrier is the first of `group` and its ancestors with a record.
fn get_carrier_owners<Db: Store>(
    store: &TapeStore<Db>,
    epoch: EpochNumber,
    group: VirtualGroup,
    profile: ErasureCode,
) -> Result<Option<Vec<Address>>, SpoolError> {
    let mut carrier = group;
    loop {
        let owners = store.get_owners(epoch, carrier, profile)?;
        if owners.is_some() {
            return Ok(owners);
        }
        let Some(parent) = get_parent_group(carrier, group) else {
            return Ok(None);
        };
        carrier = parent;
    }
}

/// The ancestor below `carrier` that carries `group`: under a fold of
/// `carrier` groups, the live group `group` folds to
fn get_parent_group(
    carrier: VirtualGroup,
    group: VirtualGroup,
) -> Option<VirtualGroup> {
    let fold = GroupFold::new(carrier.0)?;
    fold.virtual_group(fold.live_group(group))
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group, System};
    use tape_core::encoding::RSParams;
    use tape_core::spooler::GroupIndex;
    use tape_core::system::{NodePreferences, Spool};
    use tape_core::types::coin::TAPE;
    use tape_protocol::state::Joined;
    use tape_recover::history::{get_holders, Holder};
    use tape_store_memory::MemoryStore;

    use super::*;

    /// Four spools a group, so four owners a record
    const FOUR_WIDE: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    fn address(byte: u8) -> Address {
        Address::new([byte; 32])
    }

    fn joined(node: Address, stake: u64) -> Joined {
        Joined {
            node,
            stake: TAPE(stake),
            preferences: NodePreferences::zeroed(),
        }
    }

    fn group(epoch: EpochNumber, id: GroupIndex, owners: &[Address]) -> Group {
        let mut account = Group { epoch, id, ..Group::zeroed() };
        for (position, owner) in owners.iter().enumerate() {
            account.spools[position] = Spool { node: *owner, ..Spool::zeroed() };
        }
        account
    }

    fn bundle(epoch: EpochNumber, rows: &[&[Address]]) -> EpochBundle {
        let mut groups = Vec::with_capacity(rows.len());
        for (index, owners) in rows.iter().enumerate() {
            groups.push(group(epoch, GroupIndex(index as u64), owners));
        }
        EpochBundle::new(
            Epoch { id: epoch, total_groups: rows.len() as u64, ..Epoch::zeroed() },
            groups,
        )
    }

    fn protocol_state(current: EpochBundle, committee_size: u64) -> ProtocolState {
        let system = System {
            current_epoch: current.epoch.id,
            committee_size,
            ..System::zeroed()
        };
        ProtocolState::new(system, current)
    }

    // a group's owners at an epoch come from the live group that carried it
    // then, and an epoch the history lacks has none
    #[test]
    fn owners_by_carrier() {
        let store = TapeStore::new(MemoryStore::new());
        let width = usize::from(FOUR_WIDE.n());
        let mut owners = Vec::new();
        for group in 0..2u64 {
            for position in 0..width {
                let owner = address((group * 10 + position as u64 + 1) as u8);
                owners.push((GroupIndex(group).spool_at(position), owner));
            }
        }
        store.put_owners(EpochNumber(8), &owners[..width]).expect("one");
        store.put_owners(EpochNumber(9), &owners).expect("two groups");
        let limits = SpoolLimits::default();

        let history = load_owner_history(
            &store,
            EpochNumber(9),
            VirtualGroup(7),
            FOUR_WIDE,
            &limits,
        );

        let history = history.expect("history");
        assert_eq!(history.epochs.len(), 2);
        assert_eq!(history.epochs[0].owners[0], address(11));
        assert_eq!(history.epochs[1].owners[0], address(1));
    }

    // a second record leaves an existing group's rewritten owners intact while
    // still writing any group that had no record yet
    #[test]
    fn record_keeps() {
        let store = TapeStore::new(MemoryStore::new());
        let epoch = EpochNumber(9);
        let original = bundle(
            epoch,
            &[
                &[address(1), address(2), address(3), address(4)],
                &[address(5), address(6), address(7), address(8)],
            ],
        );
        let rewritten = address(99);
        let first_only = bundle(
            epoch,
            &[&[rewritten, address(2), address(3), address(4)]],
        );
        record_epoch_owners(&store, &first_only, FOUR_WIDE).expect("first");

        record_epoch_owners(&store, &original, FOUR_WIDE).expect("second");

        let group_zero = store
            .get_owners(epoch, VirtualGroup(0), FOUR_WIDE)
            .expect("read")
            .expect("group 0");
        let group_one = store
            .get_owners(epoch, VirtualGroup(1), FOUR_WIDE)
            .expect("read")
            .expect("group 1");
        assert_eq!(group_zero[0], rewritten);
        assert_eq!(group_one[0], address(5));
    }

    // handoff rewrites an evicted node's positions in the closed epoch to the
    // highest-stake active standby or zero, and clears it from earlier epochs
    #[test]
    fn hand_off() {
        let store = TapeStore::new(MemoryStore::new());
        let limits = SpoolLimits::default();
        let evicted = address(1);
        let honest = address(2);
        let other = address(3);
        let fourth = address(4);
        let small = address(10);
        let large = address(11);

        let epoch_seven = bundle(EpochNumber(7), &[&[evicted, honest, other, fourth]]);
        let epoch_eight = bundle(EpochNumber(8), &[&[honest, evicted, other, fourth]]);
        let epoch_nine = bundle(
            EpochNumber(9),
            &[
                &[evicted, honest, other, fourth],
                &[honest, evicted, other, fourth],
            ],
        );
        record_epoch_owners(&store, &epoch_seven, FOUR_WIDE).expect("epoch 7");
        record_epoch_owners(&store, &epoch_eight, FOUR_WIDE).expect("epoch 8");
        record_epoch_owners(&store, &epoch_nine, FOUR_WIDE).expect("epoch 9");

        let closed = protocol_state(epoch_nine, 10);
        closed.apply_join(EpochNumber(10), joined(small, 100));
        closed.apply_join(EpochNumber(10), joined(large, 500));
        closed.apply_standby(EpochNumber(9), small, GroupIndex(0).spool_at(0));
        closed.apply_standby(EpochNumber(9), large, GroupIndex(0).spool_at(0));
        closed.apply_eviction(EpochNumber(10), evicted);

        hand_off_evicted(&store, &closed, FOUR_WIDE, &limits).expect("hand off");
        hand_off_evicted(&store, &closed, FOUR_WIDE, &limits).expect("idempotent");

        let group_zero = store
            .get_owners(EpochNumber(9), VirtualGroup(0), FOUR_WIDE)
            .expect("read")
            .expect("group 0");
        let group_one = store
            .get_owners(EpochNumber(9), VirtualGroup(1), FOUR_WIDE)
            .expect("read")
            .expect("group 1");
        let previous = store
            .get_owners(EpochNumber(8), VirtualGroup(0), FOUR_WIDE)
            .expect("read")
            .expect("epoch 8");
        let older = store
            .get_owners(EpochNumber(7), VirtualGroup(0), FOUR_WIDE)
            .expect("read")
            .expect("epoch 7");
        assert_eq!(group_zero, vec![large, honest, other, fourth]);
        assert_eq!(group_one, vec![honest, Address::default(), other, fourth]);
        assert_eq!(previous, vec![honest, Address::default(), other, fourth]);
        assert_eq!(older, vec![Address::default(), honest, other, fourth]);
    }

    // after a group split, a reader of the new half finds the standby through
    // the closed epoch's carrier record
    #[test]
    fn hand_off_split() {
        let store = TapeStore::new(MemoryStore::new());
        let limits = SpoolLimits::default();
        let evicted = address(1);
        let standby = address(10);

        let epoch_nine = bundle(
            EpochNumber(9),
            &[&[evicted, address(2), address(3), address(4)]],
        );
        record_epoch_owners(&store, &epoch_nine, FOUR_WIDE).expect("epoch 9");
        let closed = protocol_state(epoch_nine, 10);
        closed.apply_join(EpochNumber(10), joined(standby, 500));
        closed.apply_standby(EpochNumber(9), standby, GroupIndex(0).spool_at(0));
        closed.apply_eviction(EpochNumber(10), evicted);
        hand_off_evicted(&store, &closed, FOUR_WIDE, &limits).expect("hand off");

        let epoch_ten = bundle(
            EpochNumber(10),
            &[
                &[address(20), address(2), address(3), address(4)],
                &[address(21), address(2), address(3), address(4)],
            ],
        );
        record_epoch_owners(&store, &epoch_ten, FOUR_WIDE).expect("epoch 10");

        let history = load_owner_history(
            &store,
            EpochNumber(10),
            VirtualGroup(1),
            FOUR_WIDE,
            &limits,
        )
        .expect("history");
        assert_eq!(history.epochs.len(), 2);
        assert_eq!(history.epochs[0].epoch, EpochNumber(10));
        assert_eq!(history.epochs[1].epoch, EpochNumber(9));
        assert_eq!(history.epochs[1].owners[0], standby);
    }

    // get_holders returns the standby first, then older honest holders, and
    // skips the evicted node across every kept epoch
    #[test]
    fn holders_skip_evicted() {
        let store = TapeStore::new(MemoryStore::new());
        let limits = SpoolLimits::default();
        let honest_old = address(5);
        let evicted = address(1);
        let standby = address(10);
        let me = address(20);

        let epoch_seven = bundle(
            EpochNumber(7),
            &[&[honest_old, address(2), address(3), address(4)]],
        );
        let epoch_eight = bundle(
            EpochNumber(8),
            &[&[evicted, address(2), address(3), address(4)]],
        );
        let epoch_nine = bundle(
            EpochNumber(9),
            &[&[evicted, address(2), address(3), address(4)]],
        );
        record_epoch_owners(&store, &epoch_seven, FOUR_WIDE).expect("epoch 7");
        record_epoch_owners(&store, &epoch_eight, FOUR_WIDE).expect("epoch 8");
        record_epoch_owners(&store, &epoch_nine, FOUR_WIDE).expect("epoch 9");

        let closed = protocol_state(epoch_nine, 10);
        closed.apply_join(EpochNumber(10), joined(standby, 500));
        closed.apply_standby(EpochNumber(9), standby, GroupIndex(0).spool_at(0));
        closed.apply_eviction(EpochNumber(10), evicted);
        hand_off_evicted(&store, &closed, FOUR_WIDE, &limits).expect("hand off");

        let epoch_ten = bundle(
            EpochNumber(10),
            &[&[me, address(2), address(3), address(4)]],
        );
        record_epoch_owners(&store, &epoch_ten, FOUR_WIDE).expect("epoch 10");

        let history = load_owner_history(
            &store,
            EpochNumber(10),
            VirtualGroup(0),
            FOUR_WIDE,
            &limits,
        )
        .expect("history");
        let holders = get_holders(&history, 0, me);

        assert_eq!(
            holders,
            vec![
                Holder { node: standby, epoch: EpochNumber(9) },
                Holder { node: honest_old, epoch: EpochNumber(7) },
            ],
        );
    }
}
