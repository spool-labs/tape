//! On-chain share grant storage operations (`share` + `share_by_reader` secondary index).

use tape_crypto::address::Address;
use tape_store_api::{Column, Store, WriteBatch};

use crate::columns::{ShareByReaderCol, ShareCol};
use crate::error::{Result, TapeStoreError};
use crate::types::{ShareByReaderKey, ShareKey, ShareRecord};
use crate::TapeStore;

/// Operations for stored on-chain share grants and their reader secondary index.
pub trait ShareOps {
    /// Insert or update a share grant, atomically updating `share` and `share_by_reader`.
    fn put_share(&self, key: ShareKey, record: ShareRecord) -> Result<()>;

    /// Delete a share grant, atomically removing it from `share` and `share_by_reader`.
    fn delete_share(&self, key: ShareKey) -> Result<()>;

    /// Look up one share grant by `(tape, reader, key_hash)`.
    fn get_share(&self, key: ShareKey) -> Result<Option<ShareRecord>>;

    /// List all stored share grants for `tape`.
    fn iter_shares_by_tape(&self, tape: Address) -> Result<Vec<(ShareKey, ShareRecord)>>;

    /// List all stored share grants for `(tape, reader)`.
    fn iter_shares_by_tape_and_reader(
        &self,
        tape: Address,
        reader: Address,
    ) -> Result<Vec<(ShareKey, ShareRecord)>>;

    /// List all stored share grants granted to `reader` across all tapes.
    fn iter_shares_by_reader(&self, reader: Address) -> Result<Vec<(ShareKey, ShareRecord)>>;

    /// Unordered paginated scan over all stored share grants for GC sweeping.
    fn sweep_shares(
        &self,
        from: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<(ShareKey, ShareRecord)>, Option<Vec<u8>>)>;
}

impl<S: Store> ShareOps for TapeStore<S> {
    fn put_share(&self, key: ShareKey, record: ShareRecord) -> Result<()> {
        let primary_key = wincode::serialize(&key)
            .map_err(|e| TapeStoreError::Serialization(format!("share key: {e}")))?;
        let primary_val = wincode::serialize(&record)
            .map_err(|e| TapeStoreError::Serialization(format!("share record: {e}")))?;
        let secondary_key = wincode::serialize(&key.by_reader())
            .map_err(|e| TapeStoreError::Serialization(format!("share by reader key: {e}")))?;
        let secondary_val = wincode::serialize(&())
            .map_err(|e| TapeStoreError::Serialization(format!("share by reader value: {e}")))?;

        let mut batch = WriteBatch::new();
        batch.put_owned(ShareCol::CF_NAME, primary_key, primary_val);
        batch.put_owned(ShareByReaderCol::CF_NAME, secondary_key, secondary_val);
        self.inner().inner().write_batch(batch)?;
        Ok(())
    }

    fn delete_share(&self, key: ShareKey) -> Result<()> {
        let primary_key = wincode::serialize(&key)
            .map_err(|e| TapeStoreError::Serialization(format!("share key: {e}")))?;
        let secondary_key = wincode::serialize(&key.by_reader())
            .map_err(|e| TapeStoreError::Serialization(format!("share by reader key: {e}")))?;

        let mut batch = WriteBatch::new();
        batch.delete_owned(ShareCol::CF_NAME, primary_key);
        batch.delete_owned(ShareByReaderCol::CF_NAME, secondary_key);
        self.inner().inner().write_batch(batch)?;
        Ok(())
    }

    fn get_share(&self, key: ShareKey) -> Result<Option<ShareRecord>> {
        Ok(self.get::<ShareCol>(&key)?)
    }

    fn iter_shares_by_tape(&self, tape: Address) -> Result<Vec<(ShareKey, ShareRecord)>> {
        let prefix = ShareKey::tape_prefix(tape);
        iter_share_prefix(self, &prefix)
    }

    fn iter_shares_by_tape_and_reader(
        &self,
        tape: Address,
        reader: Address,
    ) -> Result<Vec<(ShareKey, ShareRecord)>> {
        let prefix = ShareKey::tape_reader_prefix(tape, reader);
        iter_share_prefix(self, &prefix)
    }

    fn iter_shares_by_reader(&self, reader: Address) -> Result<Vec<(ShareKey, ShareRecord)>> {
        let prefix = ShareByReaderKey::reader_prefix(reader);
        let iter = self
            .inner()
            .inner()
            .iter_prefix(ShareByReaderCol::CF_NAME, &prefix)?;

        let mut keys = Vec::new();
        for (key_bytes, _) in iter {
            let index_key: ShareByReaderKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("share by reader key: {e}")))?;
            keys.push(index_key.to_share_key());
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let records = self.get_many::<ShareCol>(&keys)?;
        let mut out = Vec::with_capacity(keys.len());
        for (key, record) in keys.into_iter().zip(records) {
            if let Some(record) = record {
                out.push((key, record));
            }
        }
        Ok(out)
    }

    fn sweep_shares(
        &self,
        from: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<(ShareKey, ShareRecord)>, Option<Vec<u8>>)> {
        let (rows, next) = self.inner().inner().sweep(ShareCol::CF_NAME, from, limit)?;

        let mut shares = Vec::with_capacity(rows.len());
        for (key_bytes, value_bytes) in rows {
            let key: ShareKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("share key: {e}")))?;
            let record: ShareRecord = wincode::deserialize(&value_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("share record: {e}")))?;
            shares.push((key, record));
        }
        Ok((shares, next))
    }
}

fn iter_share_prefix<S: Store>(
    store: &TapeStore<S>,
    prefix: &[u8],
) -> Result<Vec<(ShareKey, ShareRecord)>> {
    let iter = store
        .inner()
        .inner()
        .iter_prefix(ShareCol::CF_NAME, prefix)?;

    let mut out = Vec::new();
    for (key_bytes, value_bytes) in iter {
        let key: ShareKey = wincode::deserialize(&key_bytes)
            .map_err(|e| TapeStoreError::Serialization(format!("share key: {e}")))?;
        let record: ShareRecord = wincode::deserialize(&value_bytes)
            .map_err(|e| TapeStoreError::Serialization(format!("share record: {e}")))?;
        out.push((key, record));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tape_core::types::TapeNumber;
    use tape_crypto::Hash;
    use tape_store_memory::MemoryStore;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    fn sample_record(tape_number: u64, rewind_count: u64, expiry: i64) -> ShareRecord {
        ShareRecord {
            tape_number: TapeNumber(tape_number),
            tape_rewind_count: rewind_count,
            signer: Address::new_unique(),
            rent_payer: Address::new_unique(),
            expiry,
        }
    }

    #[test]
    fn share_crud_and_secondary_index() {
        let store = test_store();
        let tape_a = Address::new_unique();
        let tape_b = Address::new_unique();
        let alice = Address::new_unique();
        let bob = Address::new_unique();
        let scope_1 = Hash::from([0x11; 32]);
        let scope_2 = Hash::from([0x22; 32]);

        let k1 = ShareKey::new(tape_a, alice, scope_1);
        let k2 = ShareKey::new(tape_a, alice, scope_2);
        let k3 = ShareKey::new(tape_a, bob, scope_1);
        let k4 = ShareKey::new(tape_b, alice, scope_1);

        let r1 = sample_record(1, 0, 1_900_000_000);
        let r2 = sample_record(1, 0, 1_900_000_100);
        let r3 = sample_record(1, 0, 1_900_000_200);
        let r4 = sample_record(2, 1, 1_900_000_300);

        store.put_share(k1, r1).unwrap();
        store.put_share(k2, r2).unwrap();
        store.put_share(k3, r3).unwrap();
        store.put_share(k4, r4).unwrap();

        assert_eq!(store.get_share(k1).unwrap(), Some(r1));

        let by_tape_a = store.iter_shares_by_tape(tape_a).unwrap();
        assert_eq!(by_tape_a.len(), 3);
        assert!(by_tape_a.contains(&(k1, r1)));
        assert!(by_tape_a.contains(&(k2, r2)));
        assert!(by_tape_a.contains(&(k3, r3)));

        let by_tape_a_alice = store.iter_shares_by_tape_and_reader(tape_a, alice).unwrap();
        assert_eq!(by_tape_a_alice, vec![(k1, r1), (k2, r2)]);

        let by_alice = store.iter_shares_by_reader(alice).unwrap();
        assert_eq!(by_alice.len(), 3);
        assert!(by_alice.contains(&(k1, r1)));
        assert!(by_alice.contains(&(k2, r2)));
        assert!(by_alice.contains(&(k4, r4)));

        // Overwrite updates the value without duplicating secondary index rows.
        let r1_updated = sample_record(1, 0, 1_950_000_000);
        store.put_share(k1, r1_updated).unwrap();
        assert_eq!(store.get_share(k1).unwrap(), Some(r1_updated));
        assert_eq!(store.iter_shares_by_reader(alice).unwrap().len(), 3);

        // Delete removes from both primary and secondary indexes atomically.
        store.delete_share(k1).unwrap();
        assert_eq!(store.get_share(k1).unwrap(), None);
        assert_eq!(store.iter_shares_by_tape(tape_a).unwrap().len(), 2);
        assert_eq!(
            store.iter_shares_by_tape_and_reader(tape_a, alice).unwrap(),
            vec![(k2, r2)]
        );
        let alice_after = store.iter_shares_by_reader(alice).unwrap();
        assert_eq!(alice_after.len(), 2);
        assert!(!alice_after.iter().any(|(k, _)| *k == k1));
    }

    #[test]
    fn sweep_shares_paginates_all_rows() {
        let store = test_store();
        let mut expected = HashSet::new();
        for i in 0..5u8 {
            let key = ShareKey::new(
                Address::new([i + 1; 32]),
                Address::new([i + 10; 32]),
                Hash::from([i + 20; 32]),
            );
            let record = sample_record(i as u64 + 1, 0, 1_900_000_000 + i as i64);
            store.put_share(key, record).unwrap();
            expected.insert(key);
        }

        let mut seen = HashSet::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let (page, next) = store.sweep_shares(cursor.as_deref(), 2).unwrap();
            for (key, _) in page {
                assert!(seen.insert(key), "duplicate key in sweep");
            }
            match next {
                Some(next_cursor) => cursor = Some(next_cursor),
                None => break,
            }
        }
        assert_eq!(seen, expected);
    }
}
