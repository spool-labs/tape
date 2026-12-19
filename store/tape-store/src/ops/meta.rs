//! Metadata operations for node state tracking
//!
//! Provides storage for:
//! - Node status (wincode-serialized)
//! - Cluster genesis hash
//! - Chain epoch number
//! - Node address
//! - Sync cursor (last processed slot and the block it stands on)
//! - GC progress (started/completed epochs)
//! - Schema version and the migrations tape-migrate applied

use crate::columns::{GcCol, MetaCol, SyncCursor, SyncCursorCol};
use crate::error::{Result, TapeStoreError};
use crate::TapeStore;
use tape_blocks::EpochLineage;
use tape_store_api::{Column, Store, WriteBatch};
use tape_core::types::{EpochNumber, NodeId, SlotNumber};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use crate::types::{AppliedMigration, UnitKey};

// Meta keys
const CLUSTER_HASH_KEY: &str = "cluster_hash";
const NODE_ADDRESS_KEY: &str = "node_address";
const NODE_ID_KEY: &str = "node_id";
const SCHEMA_VERSION_KEY: &str = "schema_version";
const SNAPSHOT_BOOTSTRAP_TARGET_EPOCH_KEY: &str = "snapshot_bootstrap_target_epoch";
const OBSERVE_LAST_EPOCH_KEY: &str = "observe_last_epoch";
const OBSERVE_LIFETIME_KEY: &str = "observe_lifetime";
const EPOCH_GROUP_COUNT_PREFIX: &str = "epoch_group_count:";
const EPOCH_LINEAGE_PREFIX: &str = "epoch_lineage:";
const REGISTERED_NODE_PREFIX: &str = "registered_node:";

// GC keys
const GC_STARTED_KEY: &str = "started";
const GC_COMPLETED_KEY: &str = "completed";

/// Operations for node metadata
pub trait MetaOps {
    // Cluster hash
    fn get_cluster_hash(&self) -> Result<Option<Hash>>;
    fn set_cluster_hash(&self, hash: Hash) -> Result<()>;

    // Node address
    fn get_node_address(&self) -> Result<Option<Address>>;
    fn set_node_address(&self, address: Address) -> Result<()>;

    // Node ID
    fn get_node_id(&self) -> Result<Option<NodeId>>;
    fn set_node_id(&self, id: NodeId) -> Result<()>;

    // Registered node addresses learned from RegisterNode events during
    // snapshot and live block replay (used to hydrate live Node accounts via
    // getMultipleAccounts without getProgramAccounts).
    fn add_registered_node(&self, node: Address) -> Result<()>;
    fn registered_nodes(&self) -> Result<Vec<Address>>;

    // Sync cursor: the last slot processed and the block it chains from
    fn get_sync_cursor(&self) -> Result<Option<SlotNumber>>;
    fn get_sync_parent(&self) -> Result<Option<Hash>>;
    fn set_sync_cursor(&self, slot: SlotNumber, parent: Option<Hash>) -> Result<()>;

    // Snapshot bootstrap marker
    fn get_bootstrap_target_epoch(&self) -> Result<Option<EpochNumber>>;
    fn set_bootstrap_target_epoch(&self, epoch: EpochNumber) -> Result<()>;

    // Last completed epoch dashboard deltas, so they survive a restart
    fn get_observe_last_epoch(&self) -> Result<Option<Vec<u8>>>;
    fn set_observe_last_epoch(&self, bytes: &[u8]) -> Result<()>;

    // Observe lifetime totals, accumulated across restarts
    fn get_observe_lifetime(&self) -> Result<Option<Vec<u8>>>;
    fn set_observe_lifetime(&self, bytes: &[u8]) -> Result<()>;

    // GC epochs
    fn get_gc_started_epoch(&self) -> Result<Option<EpochNumber>>;
    fn set_gc_started_epoch(&self, epoch: EpochNumber) -> Result<()>;
    fn get_gc_completed_epoch(&self) -> Result<Option<EpochNumber>>;
    fn set_gc_completed_epoch(&self, epoch: EpochNumber) -> Result<()>;

    // Epoch nonce (randomness seed for leader schedule)
    fn get_epoch_nonce(&self, epoch: EpochNumber) -> Result<Option<Hash>>;
    fn set_epoch_nonce(&self, epoch: EpochNumber, nonce: Hash) -> Result<()>;
    fn get_epoch_start_ts(&self, epoch: EpochNumber) -> Result<Option<i64>>;
    fn set_epoch_start_ts(&self, epoch: EpochNumber, ts: i64) -> Result<()>;

    fn get_epoch_group_count(&self, epoch: EpochNumber) -> Result<Option<u64>>;
    fn set_epoch_group_count(&self, epoch: EpochNumber, count: u64) -> Result<()>;
    fn get_epoch_lineage(&self, epoch: EpochNumber) -> Result<Option<EpochLineage>>;
    fn set_epoch_lineage(&self, epoch: EpochNumber, lineage: &EpochLineage) -> Result<()>;

    // Schema version, none on a store written before versions were kept
    fn get_schema_version(&self) -> Result<Option<u64>>;
    fn set_schema_version(&self, version: u64) -> Result<()>;

    // tape-migrate keeps a record for each migration it applied. The record,
    // the schema version and the migration's rows land in one batch.
    fn get_applied_migration(&self, number: u64) -> Result<Option<AppliedMigration>>;
    fn set_applied_migration(
        &self,
        number: u64,
        applied: &AppliedMigration,
        rows: WriteBatch,
    ) -> Result<()>;
}

impl<S: Store> MetaOps for TapeStore<S> {
    fn get_cluster_hash(&self) -> Result<Option<Hash>> {
        let key = CLUSTER_HASH_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 32 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 32,
                        actual: bytes.len(),
                    });
                }
                let mut hash_bytes = [0u8; 32];
                hash_bytes.copy_from_slice(&bytes);
                Ok(Some(Hash::from(hash_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_cluster_hash(&self, hash: Hash) -> Result<()> {
        let key = CLUSTER_HASH_KEY.to_string();
        self.put::<MetaCol>(&key, &hash.as_ref().to_vec())?;
        Ok(())
    }

    fn get_node_address(&self) -> Result<Option<Address>> {
        let key = NODE_ADDRESS_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 32 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 32,
                        actual: bytes.len(),
                    });
                }
                let mut addr_bytes = [0u8; 32];
                addr_bytes.copy_from_slice(&bytes);
                Ok(Some(Address::from(addr_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_node_address(&self, address: Address) -> Result<()> {
        let key = NODE_ADDRESS_KEY.to_string();
        self.put::<MetaCol>(&key, &address.to_bytes().to_vec())?;
        Ok(())
    }

    fn get_node_id(&self) -> Result<Option<NodeId>> {
        let key = NODE_ID_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 8 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 8,
                        actual: bytes.len(),
                    });
                }
                let mut id_bytes = [0u8; 8];
                id_bytes.copy_from_slice(&bytes);
                Ok(Some(NodeId(u64::from_le_bytes(id_bytes))))
            }
            None => Ok(None),
        }
    }

    fn set_node_id(&self, id: NodeId) -> Result<()> {
        let key = NODE_ID_KEY.to_string();
        self.put::<MetaCol>(&key, &id.0.to_le_bytes().to_vec())?;
        Ok(())
    }

    fn add_registered_node(&self, node: Address) -> Result<()> {
        if node == Address::default() {
            return Ok(());
        }
        let key = format!("{REGISTERED_NODE_PREFIX}{node}");
        self.put::<MetaCol>(&key, &node.to_bytes().to_vec())?;
        Ok(())
    }

    fn registered_nodes(&self) -> Result<Vec<Address>> {
        let mut nodes = Vec::new();
        for (key, value) in self.iter::<MetaCol>()? {
            if !key.starts_with(REGISTERED_NODE_PREFIX) {
                continue;
            }
            if value.len() != 32 {
                return Err(TapeStoreError::InvalidDataLength {
                    expected: 32,
                    actual: value.len(),
                });
            }
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&value);
            let address = Address::from(arr);
            if address != Address::default() {
                nodes.push(address);
            }
        }
        nodes.sort();
        nodes.dedup();
        Ok(nodes)
    }


    fn get_sync_cursor(&self) -> Result<Option<SlotNumber>> {
        Ok(self.get::<SyncCursorCol>(&UnitKey)?.map(|cursor| cursor.slot))
    }

    fn get_sync_parent(&self) -> Result<Option<Hash>> {
        Ok(self.get::<SyncCursorCol>(&UnitKey)?.and_then(|cursor| cursor.parent))
    }

    fn set_sync_cursor(&self, slot: SlotNumber, parent: Option<Hash>) -> Result<()> {
        self.put::<SyncCursorCol>(&UnitKey, &SyncCursor { slot, parent })?;
        Ok(())
    }

    fn get_bootstrap_target_epoch(&self) -> Result<Option<EpochNumber>> {
        let key = SNAPSHOT_BOOTSTRAP_TARGET_EPOCH_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 8 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 8,
                        actual: bytes.len(),
                    });
                }
                let mut epoch_bytes = [0u8; 8];
                epoch_bytes.copy_from_slice(&bytes);
                Ok(Some(EpochNumber(u64::from_le_bytes(epoch_bytes))))
            }
            None => Ok(None),
        }
    }

    fn set_bootstrap_target_epoch(&self, epoch: EpochNumber) -> Result<()> {
        let key = SNAPSHOT_BOOTSTRAP_TARGET_EPOCH_KEY.to_string();
        self.put::<MetaCol>(&key, &epoch.as_u64().to_le_bytes().to_vec())?;
        Ok(())
    }

    fn get_observe_last_epoch(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.get::<MetaCol>(&OBSERVE_LAST_EPOCH_KEY.to_string())?)
    }

    fn set_observe_last_epoch(&self, bytes: &[u8]) -> Result<()> {
        self.put::<MetaCol>(&OBSERVE_LAST_EPOCH_KEY.to_string(), &bytes.to_vec())?;
        Ok(())
    }

    fn get_observe_lifetime(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.get::<MetaCol>(&OBSERVE_LIFETIME_KEY.to_string())?)
    }

    fn set_observe_lifetime(&self, bytes: &[u8]) -> Result<()> {
        self.put::<MetaCol>(&OBSERVE_LIFETIME_KEY.to_string(), &bytes.to_vec())?;
        Ok(())
    }

    fn get_gc_started_epoch(&self) -> Result<Option<EpochNumber>> {
        let key = GC_STARTED_KEY.to_string();
        Ok(self.get::<GcCol>(&key)?)
    }

    fn set_gc_started_epoch(&self, epoch: EpochNumber) -> Result<()> {
        let key = GC_STARTED_KEY.to_string();
        self.put::<GcCol>(&key, &epoch)?;
        Ok(())
    }

    fn get_gc_completed_epoch(&self) -> Result<Option<EpochNumber>> {
        let key = GC_COMPLETED_KEY.to_string();
        Ok(self.get::<GcCol>(&key)?)
    }

    fn set_gc_completed_epoch(&self, epoch: EpochNumber) -> Result<()> {
        let key = GC_COMPLETED_KEY.to_string();
        self.put::<GcCol>(&key, &epoch)?;
        Ok(())
    }

    fn get_epoch_nonce(&self, epoch: EpochNumber) -> Result<Option<Hash>> {
        let key = format!("epoch_nonce:{}", epoch.as_u64());
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 32 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 32,
                        actual: bytes.len(),
                    });
                }
                let mut hash_bytes = [0u8; 32];
                hash_bytes.copy_from_slice(&bytes);
                Ok(Some(Hash(hash_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_epoch_nonce(&self, epoch: EpochNumber, nonce: Hash) -> Result<()> {
        let key = format!("epoch_nonce:{}", epoch.as_u64());
        self.put::<MetaCol>(&key, &nonce.0.to_vec())?;
        Ok(())
    }

    fn get_epoch_start_ts(&self, epoch: EpochNumber) -> Result<Option<i64>> {
        let key = format!("epoch_start_ts:{}", epoch.as_u64());
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 8 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 8,
                        actual: bytes.len(),
                    });
                }
                let mut ts_bytes = [0u8; 8];
                ts_bytes.copy_from_slice(&bytes);
                Ok(Some(i64::from_le_bytes(ts_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_epoch_start_ts(&self, epoch: EpochNumber, ts: i64) -> Result<()> {
        let key = format!("epoch_start_ts:{}", epoch.as_u64());
        self.put::<MetaCol>(&key, &ts.to_le_bytes().to_vec())?;
        Ok(())
    }

    fn get_epoch_group_count(&self, epoch: EpochNumber) -> Result<Option<u64>> {
        let key = format!("{EPOCH_GROUP_COUNT_PREFIX}{}", epoch.as_u64());
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 8 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 8,
                        actual: bytes.len(),
                    });
                }
                let mut count_bytes = [0u8; 8];
                count_bytes.copy_from_slice(&bytes);
                Ok(Some(u64::from_le_bytes(count_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_epoch_group_count(&self, epoch: EpochNumber, count: u64) -> Result<()> {
        let key = format!("{EPOCH_GROUP_COUNT_PREFIX}{}", epoch.as_u64());
        self.put::<MetaCol>(&key, &count.to_le_bytes().to_vec())?;
        Ok(())
    }

    fn get_epoch_lineage(&self, epoch: EpochNumber) -> Result<Option<EpochLineage>> {
        let key = format!("{EPOCH_LINEAGE_PREFIX}{}", epoch.as_u64());
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                let lineage = wincode::deserialize(&bytes).map_err(|error| {
                    TapeStoreError::Serialization(format!("epoch_lineage value: {error}"))
                })?;
                Ok(Some(lineage))
            }
            None => Ok(None),
        }
    }

    fn set_epoch_lineage(&self, epoch: EpochNumber, lineage: &EpochLineage) -> Result<()> {
        let key = format!("{EPOCH_LINEAGE_PREFIX}{}", epoch.as_u64());
        let bytes = wincode::serialize(lineage).map_err(|error| {
            TapeStoreError::Serialization(format!("epoch_lineage value: {error}"))
        })?;
        self.put::<MetaCol>(&key, &bytes)?;
        Ok(())
    }

    fn get_schema_version(&self) -> Result<Option<u64>> {
        let key = SCHEMA_VERSION_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                if bytes.len() != 8 {
                    return Err(TapeStoreError::InvalidDataLength {
                        expected: 8,
                        actual: bytes.len(),
                    });
                }
                let mut version_bytes = [0u8; 8];
                version_bytes.copy_from_slice(&bytes);
                Ok(Some(u64::from_le_bytes(version_bytes)))
            }
            None => Ok(None),
        }
    }

    fn set_schema_version(&self, version: u64) -> Result<()> {
        let key = SCHEMA_VERSION_KEY.to_string();
        self.put::<MetaCol>(&key, &version.to_le_bytes().to_vec())?;
        Ok(())
    }

    fn get_applied_migration(&self, number: u64) -> Result<Option<AppliedMigration>> {
        let key = format!("migration:{number}");
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => Ok(Some(AppliedMigration::unpack(&bytes)?)),
            None => Ok(None),
        }
    }

    fn set_applied_migration(
        &self,
        number: u64,
        applied: &AppliedMigration,
        mut rows: WriteBatch,
    ) -> Result<()> {
        let record_key = format!("migration:{number}");
        let version_key = SCHEMA_VERSION_KEY.to_string();
        put_meta_row(&mut rows, record_key, applied.pack())?;
        put_meta_row(&mut rows, version_key, number.to_le_bytes().to_vec())?;
        self.inner().inner().write_batch(rows)?;
        Ok(())
    }
}

/// Add one meta row to a write batch, encoded as the typed store writes it
fn put_meta_row(rows: &mut WriteBatch, key: String, value: Vec<u8>) -> Result<()> {
    let key = wincode::serialize(&key)
        .map_err(|error| TapeStoreError::Serialization(format!("meta key: {error}")))?;
    let value = wincode::serialize(&value)
        .map_err(|error| TapeStoreError::Serialization(format!("meta value: {error}")))?;
    rows.put_owned(MetaCol::CF_NAME, key, value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_store_memory::MemoryStore;
    use tape_core::types::WallTime;

    use crate::SCHEMA_VERSION;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    #[test]
    fn test_cluster_hash_roundtrip() {
        let store = test_store();
        let hash = Hash::new_unique();

        assert!(store.get_cluster_hash().unwrap().is_none());

        store.set_cluster_hash(hash).unwrap();
        assert_eq!(store.get_cluster_hash().unwrap(), Some(hash));
    }

    #[test]
    fn test_node_address_roundtrip() {
        let store = test_store();
        let address = Address::new_unique();

        assert!(store.get_node_address().unwrap().is_none());

        store.set_node_address(address).unwrap();
        assert_eq!(store.get_node_address().unwrap(), Some(address));
    }

    #[test]
    fn test_node_id_roundtrip() {
        let store = test_store();
        let id = NodeId(42);

        assert!(store.get_node_id().unwrap().is_none());

        store.set_node_id(id).unwrap();
        assert_eq!(store.get_node_id().unwrap(), Some(id));
    }

    #[test]
    fn test_sync_cursor_roundtrip() {
        let store = test_store();
        let slot = SlotNumber(999999);
        let parent = Hash::new_unique();

        assert!(store.get_sync_cursor().unwrap().is_none());
        assert!(store.get_sync_parent().unwrap().is_none());

        store.set_sync_cursor(slot, Some(parent)).unwrap();
        assert_eq!(store.get_sync_cursor().unwrap(), Some(slot));
        assert_eq!(store.get_sync_parent().unwrap(), Some(parent));

        // A snapshot moves the cursor with no block to stand on.
        store.set_sync_cursor(slot.next(), None).unwrap();
        assert_eq!(store.get_sync_parent().unwrap(), None);
    }

    #[test]
    fn test_bootstrap_target_roundtrip() {
        let store = test_store();
        let epoch = EpochNumber(55);

        assert!(store.get_bootstrap_target_epoch().unwrap().is_none());

        store.set_bootstrap_target_epoch(epoch).unwrap();
        assert_eq!(store.get_bootstrap_target_epoch().unwrap(), Some(epoch));
    }

    #[test]
    fn test_gc_epochs_roundtrip() {
        let store = test_store();
        let started = EpochNumber(100);
        let completed = EpochNumber(99);

        assert!(store.get_gc_started_epoch().unwrap().is_none());
        assert!(store.get_gc_completed_epoch().unwrap().is_none());

        store.set_gc_started_epoch(started).unwrap();
        store.set_gc_completed_epoch(completed).unwrap();

        assert_eq!(store.get_gc_started_epoch().unwrap(), Some(started));
        assert_eq!(store.get_gc_completed_epoch().unwrap(), Some(completed));
    }

    #[test]
    fn epoch_nonce_roundtrip() {
        let store = test_store();
        let epoch = EpochNumber(42);
        let nonce = Hash::new_unique();

        assert!(store.get_epoch_nonce(epoch).unwrap().is_none());

        store.set_epoch_nonce(epoch, nonce).unwrap();
        assert_eq!(store.get_epoch_nonce(epoch).unwrap(), Some(nonce));
        assert!(store.get_epoch_nonce(EpochNumber(43)).unwrap().is_none());
    }

    #[test]
    fn epoch_start_ts_roundtrip() {
        let store = test_store();
        let epoch = EpochNumber(7);

        assert!(store.get_epoch_start_ts(epoch).unwrap().is_none());
        store.set_epoch_start_ts(epoch, 1_700_000_000).unwrap();
        assert_eq!(store.get_epoch_start_ts(epoch).unwrap(), Some(1_700_000_000));
    }

    #[test]
    fn epoch_lineage_meta() {
        let store = test_store();
        let epoch = EpochNumber(5);
        let lineage = EpochLineage {
            group_count: 2,
            group_tips: vec![vec![Hash::from([1; 32])], vec![Hash::from([2; 32]), Hash::from([3; 32])]],
        };

        assert!(store.get_epoch_group_count(epoch).unwrap().is_none());
        assert!(store.get_epoch_lineage(epoch).unwrap().is_none());

        store.set_epoch_group_count(epoch, 2).unwrap();
        store.set_epoch_lineage(epoch, &lineage).unwrap();

        assert_eq!(store.get_epoch_group_count(epoch).unwrap(), Some(2));
        assert_eq!(store.get_epoch_lineage(epoch).unwrap(), Some(lineage));
        assert!(store.get_epoch_group_count(EpochNumber(6)).unwrap().is_none());
        assert!(store.get_epoch_lineage(EpochNumber(6)).unwrap().is_none());
    }

    // a store with no version key reads as none, then as the version written
    #[test]
    fn schema_version() {
        let store = test_store();

        assert!(store.get_schema_version().unwrap().is_none());

        store.set_schema_version(SCHEMA_VERSION).unwrap();
        assert_eq!(store.get_schema_version().unwrap(), Some(SCHEMA_VERSION));
    }

    // each migration's record reads back under its own number, and lands with
    // the schema version and the migration's rows
    #[test]
    fn applied_migration() {
        let store = test_store();
        let applied = AppliedMigration {
            build_sha: "fe26288f-dirty".to_string(),
            applied_at: WallTime(1_700_000_000_000),
        };
        let mut rows = WriteBatch::new();
        rows.put(GcCol::CF_NAME, b"row", b"value");

        store.set_applied_migration(1, &applied, rows).unwrap();

        assert_eq!(store.get_applied_migration(1).unwrap(), Some(applied));
        assert!(store.get_applied_migration(2).unwrap().is_none());
        assert_eq!(store.get_schema_version().unwrap(), Some(1));
        let row = store.inner().inner().get(GcCol::CF_NAME, b"row").unwrap();
        assert_eq!(row.as_deref(), Some(b"value".as_slice()));
    }

    #[test]
    fn registered_nodes_roundtrip() {
        let store = test_store();
        let a = Address::from([2; 32]);
        let b = Address::from([1; 32]);

        assert!(store.registered_nodes().unwrap().is_empty());

        store.add_registered_node(Address::default()).unwrap();
        store.add_registered_node(a).unwrap();
        store.add_registered_node(b).unwrap();
        store.add_registered_node(a).unwrap();

        assert_eq!(store.registered_nodes().unwrap(), vec![b, a]);
    }
}
