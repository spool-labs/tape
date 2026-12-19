//! In-memory address and tape-usage projection from protocol replay events.
//!
//! Used by read-only views (dashboard) and one-shot CLIs (`tape-admin`) to:
//! - enumerate registered node addresses for batched `getMultipleAccounts`
//!   hydration, and
//! - compute exact `(reserved, used)` storage totals across live user tapes
//!   with **zero** `Tape` RPC fetches.

use std::collections::{BTreeSet, HashMap};

use tape_api::program::tapedrive::TrackAddress;
use tape_core::snapshot::replay::{ReplayableEvent, SnapshotLog};
use tape_core::tape::TapeFlags;
use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::address::Address;

use crate::state::ProtocolState;

#[derive(Debug, Clone, Eq, PartialEq)]
struct TapeUsage {
    id: TapeNumber,
    capacity: u64,
    expiry_epoch: EpochNumber,
    rewind_count: u64,
    tree_start: TrackNumber,
    used: u64,
    tracks: HashMap<Address, u64>,
}

/// Lightweight in-memory projection of all registered node addresses and live
/// user tape reservations/usage reconstructed purely from `ProtocolState`,
/// finalized snapshot logs, and `ReplayableEvent` streams.
#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub struct AddressCatalog {
    nodes: BTreeSet<Address>,
    tapes: HashMap<Address, TapeUsage>,
    track_to_tape: HashMap<Address, Address>,
}

impl AddressCatalog {
    /// Seed node addresses from the current and previous epoch holder sets.
    pub fn seed_holders(&mut self, state: &ProtocolState) {
        for holder in state.current.holders() {
            self.insert_node(holder.node);
        }
        if let Some(previous) = &state.previous {
            for holder in previous.holders() {
                self.insert_node(holder.node);
            }
        }
    }

    /// Project a finalized epoch snapshot log into the catalog.
    pub fn apply_snapshot_log(&mut self, log: &SnapshotLog) {
        for entry in &log.entries {
            for record in &entry.records {
                self.apply_replayable_event(&record.event);
            }
        }
    }

    /// Project one canonical `ReplayableEvent` into the catalog.
    ///
    /// Returns `true` when the event changed tape reservation/usage accounting
    /// (so callers like the dashboard can immediately republish totals).
    pub fn apply_replayable_event(&mut self, event: &ReplayableEvent) -> bool {
        match event {
            ReplayableEvent::RegisterNode { node, .. }
            | ReplayableEvent::JoinCommittee { node, .. } => {
                self.insert_node(*node);
                false
            }
            ReplayableEvent::ReserveTape {
                tape,
                id,
                flags,
                capacity,
                expiry_epoch,
                ..
            } => {
                if *tape == Address::default() || (flags & TapeFlags::SYSTEM) != 0 {
                    return false;
                }
                if let Some(existing) = self.tapes.get(tape) {
                    if existing.id >= *id {
                        return false;
                    }
                    self.remove_tape_tracks(tape);
                }
                self.tapes.insert(
                    *tape,
                    TapeUsage {
                        id: *id,
                        capacity: capacity.0,
                        expiry_epoch: *expiry_epoch,
                        rewind_count: 0,
                        tree_start: TrackNumber(0),
                        used: 0,
                        tracks: HashMap::new(),
                    },
                );
                true
            }
            ReplayableEvent::ExtendTape {
                tape,
                capacity,
                expiry_epoch,
                ..
            } => {
                let Some(entry) = self.tapes.get_mut(tape) else {
                    return false;
                };
                entry.capacity = capacity.0;
                entry.expiry_epoch = *expiry_epoch;
                true
            }
            ReplayableEvent::RenewTape {
                tape,
                id,
                capacity,
                expiry_epoch,
                tree_start,
                rewind_count,
                ..
            } => {
                if *tape == Address::default() {
                    return false;
                }
                let should_reset = match self.tapes.get(tape) {
                    Some(existing) if existing.id == *id && *rewind_count <= existing.rewind_count => {
                        return false;
                    }
                    Some(_) => true,
                    None => false,
                };
                if should_reset {
                    self.remove_tape_tracks(tape);
                }
                self.tapes.insert(
                    *tape,
                    TapeUsage {
                        id: *id,
                        capacity: capacity.0,
                        expiry_epoch: *expiry_epoch,
                        rewind_count: *rewind_count,
                        tree_start: *tree_start,
                        used: 0,
                        tracks: HashMap::new(),
                    },
                );
                true
            }
            ReplayableEvent::RewindTape {
                tape,
                id,
                tree_start,
                rewind_count,
                ..
            } => {
                let can_rewind = self
                    .tapes
                    .get(tape)
                    .is_some_and(|e| e.id == *id && *rewind_count > e.rewind_count);
                if !can_rewind {
                    return false;
                }
                self.remove_tape_tracks(tape);
                if let Some(entry) = self.tapes.get_mut(tape) {
                    entry.used = 0;
                    entry.rewind_count = *rewind_count;
                    entry.tree_start = *tree_start;
                }
                true
            }
            ReplayableEvent::CloseTape { tape, id, .. } => {
                let matches = self.tapes.get(tape).is_some_and(|e| e.id == *id);
                if !matches {
                    return false;
                }
                self.remove_tape_tracks(tape);
                self.tapes.remove(tape);
                true
            }
            ReplayableEvent::Track(replay) => {
                let tape = replay.state.tape;
                let track = replay.state.address();
                let size = replay.state.size.0;
                let Some(entry) = self.tapes.get_mut(&tape) else {
                    return false;
                };
                if entry.id != replay.state.tape_number
                    || replay.state.track_number < entry.tree_start
                {
                    return false;
                }
                if entry.tracks.contains_key(&track) {
                    return false;
                }
                entry.tracks.insert(track, size);
                entry.used = entry.used.saturating_add(size);
                self.track_to_tape.insert(track, tape);
                true
            }
            ReplayableEvent::DeleteTrack { track, .. }
            | ReplayableEvent::InvalidateTrack { track, .. } => {
                let Some(tape) = self.track_to_tape.remove(track) else {
                    return false;
                };
                if let Some(entry) = self.tapes.get_mut(&tape) {
                    if let Some(size) = entry.tracks.remove(track) {
                        entry.used = entry.used.saturating_sub(size);
                        return true;
                    }
                }
                false
            }
            ReplayableEvent::AdvanceEpoch { new_epoch, .. } => {
                self.prune_expired_tracks(*new_epoch);
                true
            }
            _ => false,
        }
    }

    /// Total reserved capacity and written bytes across every live non-system
    /// user tape (`expiry_epoch > epoch`), computed purely from replay state
    /// with zero RPC calls.
    pub fn reservation_totals(&self, epoch: EpochNumber) -> (StorageUnits, StorageUnits) {
        let (reserved, used) = self
            .tapes
            .values()
            .filter(|tape| tape.expiry_epoch > epoch)
            .fold((0_u64, 0_u64), |(reserved, used), tape| {
                (
                    reserved.saturating_add(tape.capacity),
                    used.saturating_add(tape.used),
                )
            });
        (StorageUnits(reserved), StorageUnits(used))
    }

    /// All discovered non-default node addresses, in deterministic order.
    pub fn nodes(&self) -> Vec<Address> {
        self.nodes.iter().copied().collect()
    }

    /// All non-closed user tape addresses currently tracked, in deterministic order.
    pub fn tapes(&self) -> Vec<Address> {
        let mut addrs: Vec<Address> = self.tapes.keys().copied().collect();
        addrs.sort();
        addrs
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn tape_count(&self) -> usize {
        self.tapes.len()
    }

    fn insert_node(&mut self, address: Address) {
        if address != Address::default() {
            self.nodes.insert(address);
        }
    }

    fn remove_tape_tracks(&mut self, tape: &Address) {
        if let Some(entry) = self.tapes.get_mut(tape) {
            for track in entry.tracks.keys() {
                self.track_to_tape.remove(track);
            }
            entry.tracks.clear();
        }
    }

    /// Drop track-index entries for tapes that have expired at `current_epoch`
    /// so memory stays bounded to live non-expired tracks. (An expired tape can
    /// only come back via `RenewTape`, which clears all previous tracks anyway.)
    fn prune_expired_tracks(&mut self, current_epoch: EpochNumber) {
        for entry in self.tapes.values_mut() {
            if entry.expiry_epoch <= current_epoch && !entry.tracks.is_empty() {
                for track in entry.tracks.keys() {
                    self.track_to_tape.remove(track);
                }
                entry.tracks.clear();
                entry.used = 0;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group};
    use tape_core::snapshot::replay::{ReplayRecord, ReplayTrack, SnapshotEntry, SnapshotLog};
    use tape_core::track::types::CompressedTrack;
    use tape_core::types::coin::TAPE;
    use tape_core::types::{NodeId, SlotNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::tx::Txid;

    use super::*;
    use crate::EpochBundle;

    fn addr(byte: u8) -> Address {
        Address::from([byte; 32])
    }

    fn record(event: ReplayableEvent) -> ReplayRecord {
        ReplayRecord {
            event,
            tx_id: Txid::default(),
            actor: None,
        }
    }

    fn track_event(
        tape: Address,
        tape_number: u64,
        track_number: u64,
        size: u64,
    ) -> (ReplayableEvent, Address) {
        let mut state = CompressedTrack::zeroed();
        state.tape = tape;
        state.tape_number = TapeNumber(tape_number);
        state.track_number = TrackNumber(track_number);
        state.size = StorageUnits(size);
        let address = state.address();
        (
            ReplayableEvent::Track(ReplayTrack {
                state,
                epoch: EpochNumber(1),
                blob: None,
                object: None,
            }),
            address,
        )
    }

    fn holding(addresses: &[Address]) -> EpochBundle {
        let mut group = Group::zeroed();
        for (slot, address) in addresses.iter().enumerate() {
            group.spools[slot].node = *address;
        }
        EpochBundle::new(Epoch::zeroed(), vec![group])
    }

    #[test]
    fn catalog_tracks_nodes_and_exact_tape_reservations_and_usage() {
        let mut catalog = AddressCatalog::default();
        let node1 = addr(1);
        let node2 = addr(2);
        let tape_a = addr(10);
        let tape_b = addr(11);
        let tape_sys = addr(12);

        let (t1, t1_addr) = track_event(tape_a, 1, 0, 300);
        let (t2, t2_addr) = track_event(tape_a, 1, 1, 200);
        let (t3, _t3_addr) = track_event(tape_b, 2, 0, 400);
        let (t_sys, _) = track_event(tape_sys, 3, 0, 999);

        let log = SnapshotLog {
            epoch: EpochNumber(1),
            start_slot: SlotNumber(0),
            end_slot: SlotNumber(10),
            entries: vec![SnapshotEntry {
                slot: SlotNumber(1),
                block_time: None,
                records: vec![
                    record(ReplayableEvent::RegisterNode {
                        authority: addr(20),
                        node: node1,
                        id: NodeId(1),
                    }),
                    record(ReplayableEvent::JoinCommittee {
                        node: node2,
                        stake: TAPE(0),
                        vote_authority: addr(22),
                        preferences: tape_core::system::NodePreferences::zeroed(),
                        activation_epoch: EpochNumber(2),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: tape_a,
                        id: TapeNumber(1),
                        flags: 0,
                        authority: addr(30),
                        capacity: StorageUnits(1_000),
                        active_epoch: EpochNumber(1),
                        expiry_epoch: EpochNumber(5),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: tape_b,
                        id: TapeNumber(2),
                        flags: 0,
                        authority: addr(31),
                        capacity: StorageUnits(2_000),
                        active_epoch: EpochNumber(1),
                        expiry_epoch: EpochNumber(3),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(ReplayableEvent::ReserveTape {
                        tape: tape_sys,
                        id: TapeNumber(3),
                        flags: TapeFlags::SYSTEM,
                        authority: addr(32),
                        capacity: StorageUnits(9_999),
                        active_epoch: EpochNumber(1),
                        expiry_epoch: EpochNumber(u64::MAX),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                    record(t1.clone()),
                    // Duplicate track write is idempotent
                    record(t1),
                    record(t2),
                    record(t3),
                    record(t_sys),
                    record(ReplayableEvent::DeleteTrack {
                        track: t1_addr,
                        epoch: EpochNumber(1),
                    }),
                    record(ReplayableEvent::ExtendTape {
                        tape: tape_a,
                        capacity: StorageUnits(1_500),
                        expiry_epoch: EpochNumber(8),
                        cost: TAPE(0),
                        burned: TAPE(0),
                        scheduled: TAPE(0),
                    }),
                ],
            }],
        };

        catalog.apply_snapshot_log(&log);

        assert_eq!(catalog.nodes(), vec![node1, node2]);
        assert_eq!(catalog.tapes(), vec![tape_a, tape_b]);
        // Epoch 2: both tape_a (1500, 200) and tape_b (2000, 400) live
        assert_eq!(
            catalog.reservation_totals(EpochNumber(2)),
            (StorageUnits(3_500), StorageUnits(600))
        );
        // Epoch 3: tape_b expired (expiry_epoch == 3), only tape_a counts
        assert_eq!(
            catalog.reservation_totals(EpochNumber(3)),
            (StorageUnits(1_500), StorageUnits(200))
        );

        // Invalidate remaining track on tape_a
        catalog.apply_replayable_event(&ReplayableEvent::InvalidateTrack {
            track: t2_addr,
            epoch: EpochNumber(3),
        });
        assert_eq!(
            catalog.reservation_totals(EpochNumber(3)),
            (StorageUnits(1_500), StorageUnits(0))
        );

        // Renew expired tape_b with fresh capacity
        catalog.apply_replayable_event(&ReplayableEvent::RenewTape {
            tape: tape_b,
            id: TapeNumber(2),
            capacity: StorageUnits(500),
            active_epoch: EpochNumber(3),
            expiry_epoch: EpochNumber(10),
            cost: TAPE(0),
            burned: TAPE(0),
            scheduled: TAPE(0),
            tree_start: TrackNumber(1),
            rewind_count: 1,
        });
        assert_eq!(
            catalog.reservation_totals(EpochNumber(3)),
            (StorageUnits(2_000), StorageUnits(0))
        );

        // Close tape_a
        catalog.apply_replayable_event(&ReplayableEvent::CloseTape {
            tape: tape_a,
            id: TapeNumber(1),
            epoch: EpochNumber(3),
        });
        assert_eq!(
            catalog.reservation_totals(EpochNumber(3)),
            (StorageUnits(500), StorageUnits(0))
        );
    }

    #[test]
    fn catalog_seeds_holders_without_default_address() {
        let mut catalog = AddressCatalog::default();
        let holder_curr = addr(1);
        let holder_prev = addr(2);

        let state = ProtocolState {
            current: holding(&[holder_curr, Address::default()]),
            previous: Some(holding(&[holder_prev])),
            ..ProtocolState::default()
        };
        catalog.seed_holders(&state);

        assert_eq!(catalog.nodes(), vec![holder_curr, holder_prev]);
    }
}
