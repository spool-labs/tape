//! EventLog operations for snapshot event persistence

use std::collections::BTreeMap;

use crate::columns::EventLogCol;
use crate::error::{Result, TapeStoreError};
use crate::types::keys::EventLogKey;
use crate::TapeStore;
use tape_store_api::{Column, Store, WriteBatch};
use serde::{Deserialize, Serialize};
use tape_core::snapshot::replay::{ReplayRecord, SnapshotEntry};
use tape_core::types::{EpochNumber, SlotNumber};
use wincode_derive::{SchemaRead, SchemaWrite};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
struct EventLogValue {
    block_time: Option<i64>,
    record: ReplayRecord,
}

#[derive(Debug, Default)]
struct SlotRecords {
    block_time: Option<i64>,
    records: Vec<ReplayRecord>,
}

/// Serialize an EventLogKey to raw bytes (bypassing TypedStore).
fn serialize_key(key: &EventLogKey) -> Vec<u8> {
    wincode::serialize(key).expect("EventLogKey serialization should not fail")
}

/// Operations for the event log column family.
///
/// The event log stores replay records per-epoch, ordered by (slot, sequence).
/// After a snapshot is built and certified for an epoch, the event log for that
/// epoch can be garbage collected.
pub trait EventLogOps {
    /// Write a slot's records keyed by position, so journaling the slot again rewrites the same rows
    fn journal_slot(
        &self,
        slot: SlotNumber,
        block_time: Option<i64>,
        records: &[(EpochNumber, &ReplayRecord)],
    ) -> Result<()>;

    /// Read all records for an epoch, grouped by slot and ordered by (slot, seq).
    fn get_epoch_events(&self, epoch: EpochNumber) -> Result<Vec<SnapshotEntry>>;

    /// Stream replay records for an epoch in `(slot, seq)` order without
    /// buffering the entire epoch in memory. Returning `Ok(false)` stops early.
    fn for_each_epoch_event<F>(&self, epoch: EpochNumber, visit: F) -> Result<()>
    where
        F: FnMut(&ReplayRecord) -> Result<bool>;

    /// Delete all events for an epoch (GC after snapshot built).
    fn delete_epoch_events(&self, epoch: EpochNumber) -> Result<()>;

    /// Check if any events exist for an epoch.
    fn has_epoch_events(&self, epoch: EpochNumber) -> Result<bool>;
}

impl<S: Store> EventLogOps for TapeStore<S> {
    fn journal_slot(
        &self,
        slot: SlotNumber,
        block_time: Option<i64>,
        records: &[(EpochNumber, &ReplayRecord)],
    ) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::new();
        for (seq, &(epoch, record)) in (0u32..).zip(records) {
            let key = serialize_key(&EventLogKey::new(epoch.0, slot.0, seq));
            let value = wincode::serialize(&EventLogValue {
                block_time,
                record: record.clone(),
            })
            .map_err(|e| TapeStoreError::Serialization(format!("event: {}", e)))?;
            batch.put_owned(EventLogCol::CF_NAME, key, value);
        }

        self.inner().inner().write_batch(batch)?;
        Ok(())
    }

    fn get_epoch_events(&self, epoch: EpochNumber) -> Result<Vec<SnapshotEntry>> {
        let prefix = EventLogKey::epoch_prefix(epoch.0);

        let iter = self
            .inner()
            .inner()
            .iter_prefix(EventLogCol::CF_NAME, &prefix)?;

        // Group records by slot, maintaining order
        let mut slots: BTreeMap<u64, SlotRecords> = BTreeMap::new();

        for (key_bytes, value_bytes) in iter {
            let key: EventLogKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("event key: {}", e)))?;
            let value: EventLogValue = wincode::deserialize(&value_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("event value: {}", e)))?;

            let slot = slots.entry(key.slot).or_default();
            if slot.block_time.is_none() {
                slot.block_time = value.block_time;
            }
            slot.records.push(value.record);
        }

        let entries = slots
            .into_iter()
            .map(|(slot, value)| SnapshotEntry {
                slot: SlotNumber(slot),
                block_time: value.block_time,
                records: value.records,
            })
            .collect();

        Ok(entries)
    }

    fn for_each_epoch_event<F>(&self, epoch: EpochNumber, mut visit: F) -> Result<()>
    where
        F: FnMut(&ReplayRecord) -> Result<bool>,
    {
        let prefix = EventLogKey::epoch_prefix(epoch.0);
        let iter = self
            .inner()
            .inner()
            .iter_prefix(EventLogCol::CF_NAME, &prefix)?;

        for (_, value_bytes) in iter {
            let value: EventLogValue = wincode::deserialize(&value_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("event value: {}", e)))?;
            if !visit(&value.record)? {
                break;
            }
        }

        Ok(())
    }

    fn delete_epoch_events(&self, epoch: EpochNumber) -> Result<()> {
        let raw = self.inner().inner();
        let prefix = EventLogKey::epoch_prefix(epoch.0);

        let keys: Vec<Vec<u8>> = raw
            .iter_prefix(EventLogCol::CF_NAME, &prefix)?
            .map(|(k, _)| k)
            .collect();

        for key in keys {
            raw.delete(EventLogCol::CF_NAME, &key)?;
        }

        Ok(())
    }

    fn has_epoch_events(&self, epoch: EpochNumber) -> Result<bool> {
        let prefix = EventLogKey::epoch_prefix(epoch.0);

        let iter = self
            .inner()
            .inner()
            .iter_prefix(EventLogCol::CF_NAME, &prefix)?;

        Ok(iter.into_iter().next().is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use tape_core::system::NodePreferences;
    use tape_core::types::coin::TAPE;
    use tape_core::types::NodeId;
    use tape_store_memory::MemoryStore;
    use tape_core::snapshot::replay::{ReplayRecord, ReplayTrack, ReplayableEvent};
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::hash::Hash;
    use tape_crypto::tx::Txid;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    fn record(event: ReplayableEvent) -> ReplayRecord {
        ReplayRecord {
            tx_id: Txid::default(),
            actor: None,
            event,
        }
    }

    #[test]
    fn test_append_and_get_events() {
        let store = test_store();
        let epoch = EpochNumber(1);

        // Journal events across multiple slots
        store
            .journal_slot(
                SlotNumber(100),
                Some(1_700_000_000),
                &[(epoch, &record(ReplayableEvent::AdvanceEpoch {
                    old_epoch: EpochNumber(0),
                    new_epoch: EpochNumber(1),
                    timestamp: 0,
                    total_stake: TAPE(0),
                    committee_count: 0,
                    preferences: NodePreferences::zeroed(),
                    subsidy: TAPE(0),
                    nonce: Hash::default(),
                }))],
            )
            .unwrap();

        let track = record(ReplayableEvent::Track(ReplayTrack {
            state: CompressedTrack {
                tape: Address::new([2u8; 32]),
                tape_number: TapeNumber(2),
                key_hash: Hash::default(),
                track_number: TrackNumber(1),
                key_kind: KeyKind::Name as u8,
                value_kind: ValueKind::Inline as u8,
                state: TrackState::Certified as u8,
                flags: TrackFlags::NONE as u8,
                reserved: [0; 4],
                size: StorageUnits(100),
                group: VirtualGroup::from(7),
                value_hash: Hash::default(),
            },
            epoch,
            blob: None,
            object: None,
        }));
        let block_proposed = record(ReplayableEvent::BlockProposed {
            block_id: Hash::from([0x11; 32]),
            epoch: EpochNumber(1),
            group: GroupIndex(0),
            turn: 15,
            leader_spool: 1,
            node: Address::new([1u8; 32]),
            receipts_root: Hash::default(),
            parents: vec![],
            tracks: vec![],
        });
        store
            .journal_slot(
                SlotNumber(150),
                Some(1_700_000_050),
                &[(epoch, &track), (epoch, &block_proposed)],
            )
            .unwrap();

        let entries = store.get_epoch_events(epoch).unwrap();

        assert_eq!(entries.len(), 2); // 2 distinct slots
        assert_eq!(entries[0].slot, SlotNumber(100));
        assert_eq!(entries[0].block_time, Some(1_700_000_000));
        assert_eq!(entries[0].records.len(), 1);
        assert_eq!(entries[1].slot, SlotNumber(150));
        assert_eq!(entries[1].block_time, Some(1_700_000_050));
        assert_eq!(entries[1].records.len(), 2);
    }

    #[test]
    fn test_has_epoch_events() {
        let store = test_store();
        let epoch = EpochNumber(5);

        assert!(!store.has_epoch_events(epoch).unwrap());

        store
            .journal_slot(
                SlotNumber(10),
                None,
                &[(epoch, &record(ReplayableEvent::JoinCommittee {
                    node: Address::new([1u8; 32]),
                    stake: TAPE(0),
                    vote_authority: Address::new([2u8; 32]),
                    preferences: NodePreferences::zeroed(),
                    activation_epoch: EpochNumber(0),
                }))],
            )
            .unwrap();

        assert!(store.has_epoch_events(epoch).unwrap());
    }

    #[test]
    fn test_delete_epoch_events() {
        let store = test_store();
        let epoch = EpochNumber(3);

        store
            .journal_slot(
                SlotNumber(10),
                None,
                &[(epoch, &record(ReplayableEvent::AdvanceEpoch {
                    old_epoch: EpochNumber(2),
                    new_epoch: EpochNumber(3),
                    timestamp: 0,
                    total_stake: TAPE(0),
                    committee_count: 0,
                    preferences: NodePreferences::zeroed(),
                    subsidy: TAPE(0),
                    nonce: Hash::default(),
                }))],
            )
            .unwrap();

        store
            .journal_slot(
                SlotNumber(20),
                None,
                &[(epoch, &record(ReplayableEvent::RegisterNode {
                    authority: [1u8; 32].into(),
                    node: [2u8; 32].into(),
                    id: NodeId(0),
                }))],
            )
            .unwrap();

        assert!(store.has_epoch_events(epoch).unwrap());

        store.delete_epoch_events(epoch).unwrap();

        assert!(!store.has_epoch_events(epoch).unwrap());
        assert!(store.get_epoch_events(epoch).unwrap().is_empty());
    }

    #[test]
    fn test_epoch_isolation() {
        let store = test_store();

        // Events in epoch 1
        store
            .journal_slot(
                SlotNumber(10),
                None,
                &[(EpochNumber(1), &record(ReplayableEvent::AdvanceEpoch {
                    old_epoch: EpochNumber(0),
                    new_epoch: EpochNumber(1),
                    timestamp: 0,
                    total_stake: TAPE(0),
                    committee_count: 0,
                    preferences: NodePreferences::zeroed(),
                    subsidy: TAPE(0),
                    nonce: Hash::default(),
                }))],
            )
            .unwrap();

        // Events in epoch 2
        store
            .journal_slot(
                SlotNumber(100),
                None,
                &[(EpochNumber(2), &record(ReplayableEvent::AdvanceEpoch {
                    old_epoch: EpochNumber(1),
                    new_epoch: EpochNumber(2),
                    timestamp: 0,
                    total_stake: TAPE(0),
                    committee_count: 0,
                    preferences: NodePreferences::zeroed(),
                    subsidy: TAPE(0),
                    nonce: Hash::default(),
                }))],
            )
            .unwrap();

        let epoch1_events = store.get_epoch_events(EpochNumber(1)).unwrap();
        let epoch2_events = store.get_epoch_events(EpochNumber(2)).unwrap();

        assert_eq!(epoch1_events.len(), 1);
        assert_eq!(epoch2_events.len(), 1);
        assert_eq!(epoch1_events[0].slot, SlotNumber(10));
        assert_eq!(epoch2_events[0].slot, SlotNumber(100));

        // Delete epoch 1, epoch 2 should survive
        store.delete_epoch_events(EpochNumber(1)).unwrap();
        assert!(!store.has_epoch_events(EpochNumber(1)).unwrap());
        assert!(store.has_epoch_events(EpochNumber(2)).unwrap());
    }

    #[test]
    fn test_ordering_within_slot() {
        let store = test_store();
        let epoch = EpochNumber(1);
        let slot = SlotNumber(50);

        let mut records = Vec::new();
        for i in 0..5u8 {
            records.push(record(ReplayableEvent::SyncSpool {
                node: [i; 32].into(),
                epoch,
                group: GroupIndex::containing(SpoolIndex(i as u64)),
                spool: SpoolIndex(i as u64),
            }));
        }
        let rows: Vec<_> = records.iter().map(|record| (epoch, record)).collect();

        // Journaling the slot again keeps one copy of each record
        store.journal_slot(slot, None, &rows).expect("journal slot");
        store.journal_slot(slot, None, &rows).expect("journal slot again");

        let entries = store.get_epoch_events(epoch).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].records.len(), 5);

        // Verify order is preserved
        for (i, record) in entries[0].records.iter().enumerate() {
            match &record.event {
                ReplayableEvent::SyncSpool { node, .. } => {
                    assert_eq!(node.to_bytes()[0], i as u8);
                }
                _ => panic!("unexpected event type"),
            }
        }
    }

    #[test]
    fn test_empty_epoch() {
        let store = test_store();
        let entries = store.get_epoch_events(EpochNumber(999)).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_for_each_epoch_event_streams_and_stops_early() {
        let store = test_store();
        let epoch = EpochNumber(4);
        let other = EpochNumber(3);

        let sync = |i: u8, ep: EpochNumber| {
            record(ReplayableEvent::SyncSpool {
                node: [i; 32].into(),
                epoch: ep,
                group: GroupIndex::containing(SpoolIndex(i as u64)),
                spool: SpoolIndex(i as u64),
            })
        };

        let old_rec = sync(99, other);
        store
            .journal_slot(SlotNumber(5), None, &[(other, &old_rec)])
            .unwrap();

        let recs: Vec<_> = (1..=4u8).map(|i| sync(i, epoch)).collect();
        let rows: Vec<_> = recs.iter().map(|r| (epoch, r)).collect();
        store.journal_slot(SlotNumber(20), None, &rows).unwrap();

        let mut seen = Vec::new();
        store
            .for_each_epoch_event(epoch, |rec| {
                if let ReplayableEvent::SyncSpool { node, .. } = rec.event {
                    seen.push(node.to_bytes()[0]);
                }
                Ok(seen.len() < 2)
            })
            .unwrap();

        assert_eq!(seen, vec![1, 2]);
    }
}
