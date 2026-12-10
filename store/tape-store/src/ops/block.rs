//! Block certification store operations and `tape_blocks::BlockStore` adapter.

use std::collections::HashMap;

use tape_blocks::{BlockRecord, BlockStore};
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::Hash;
use tape_store_api::{Column, Store, WriteBatch};

use crate::columns::{BlockCol, BlockTurnCol};
use crate::error::{Result, TapeStoreError};
use crate::types::{BlockKey, BlockTurnKey};
use crate::TapeStore;

/// Operations for block certification state.
pub trait BlockOps {
    /// Load a block proposal by `(epoch, group, block_id)`.
    fn get_block_proposal(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>>;

    /// Insert or update a block proposal at `(epoch, group, block_id)`.
    fn put_block_proposal(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<()>;

    /// Look up the first block recorded for `(epoch, group, turn)`.
    fn get_block_turn(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>>;

    /// Record the first block for `(epoch, group, turn)`.
    fn put_block_turn(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<()>;

    /// Iterate all block proposals for `(epoch, group)`.
    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>>;

    /// Iterate all block proposals across every group in `epoch`.
    fn iter_epoch_blocks(
        &self,
        epoch: EpochNumber,
    ) -> Result<Vec<(GroupIndex, Hash, BlockRecord)>>;

    /// Delete every `block_proposal` and `block_turn` entry belonging to `epoch`.
    /// Returns the number of deleted rows across both columns.
    fn prune_block_epoch(&self, epoch: EpochNumber) -> Result<usize>;
}

impl<S: Store> BlockOps for TapeStore<S> {
    fn get_block_proposal(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>> {
        let key = BlockKey::new(epoch, group, *block_id);
        Ok(self.get::<BlockCol>(&key)?)
    }

    fn put_block_proposal(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<()> {
        let key = BlockKey::new(epoch, group, block_id);
        self.put::<BlockCol>(&key, record)?;
        Ok(())
    }

    fn get_block_turn(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>> {
        let key = BlockTurnKey::new(epoch, group, turn);
        Ok(self.get::<BlockTurnCol>(&key)?)
    }

    fn put_block_turn(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<()> {
        let key = BlockTurnKey::new(epoch, group, turn);
        self.put::<BlockTurnCol>(&key, &block_id)?;
        Ok(())
    }

    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>> {
        let prefix = BlockKey::group_prefix(epoch, group);
        let iter = self
            .inner()
            .inner()
            .iter_prefix(BlockCol::CF_NAME, &prefix)?;
        let mut out = Vec::new();
        for (key_bytes, val_bytes) in iter {
            let key: BlockKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal key: {e}")))?;
            let record: BlockRecord = wincode::deserialize(&val_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal value: {e}")))?;
            out.push((key.block_id, record));
        }
        Ok(out)
    }

    fn iter_epoch_blocks(
        &self,
        epoch: EpochNumber,
    ) -> Result<Vec<(GroupIndex, Hash, BlockRecord)>> {
        let prefix = BlockKey::epoch_prefix(epoch);
        let iter = self
            .inner()
            .inner()
            .iter_prefix(BlockCol::CF_NAME, &prefix)?;
        let mut out = Vec::new();
        for (key_bytes, val_bytes) in iter {
            let key: BlockKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal key: {e}")))?;
            let record: BlockRecord = wincode::deserialize(&val_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal value: {e}")))?;
            out.push((key.group, key.block_id, record));
        }
        Ok(out)
    }

    fn prune_block_epoch(&self, epoch: EpochNumber) -> Result<usize> {
        let mut batch = WriteBatch::new();
        let mut count = 0usize;

        let block_prefix = BlockKey::epoch_prefix(epoch);
        for (key_bytes, _) in self
            .inner()
            .inner()
            .iter_prefix(BlockCol::CF_NAME, &block_prefix)?
        {
            batch.delete(BlockCol::CF_NAME, &key_bytes);
            count += 1;
        }

        let turn_prefix = BlockTurnKey::epoch_prefix(epoch);
        for (key_bytes, _) in self
            .inner()
            .inner()
            .iter_prefix(BlockTurnCol::CF_NAME, &turn_prefix)?
        {
            batch.delete(BlockTurnCol::CF_NAME, &key_bytes);
            count += 1;
        }

        if count > 0 {
            self.inner().inner().write_batch(batch)?;
        }
        Ok(count)
    }
}

/// Borrowed adapter exposing any `TapeStore<S>` as a `tape_blocks::BlockStore`.
pub struct TapeBlockStore<'a, S: Store> {
    store: &'a TapeStore<S>,
}

impl<'a, S: Store> TapeBlockStore<'a, S> {
    pub fn new(store: &'a TapeStore<S>) -> Self {
        Self { store }
    }
}

impl<S: Store> BlockStore for TapeBlockStore<'_, S> {
    type Error = TapeStoreError;

    fn get_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>> {
        self.store.get_block_proposal(epoch, group, block_id)
    }

    fn put_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<()> {
        self.store.put_block_proposal(epoch, group, block_id, record)
    }

    fn get_turn_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>> {
        self.store.get_block_turn(epoch, group, turn)
    }

    fn put_turn_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<()> {
        self.store.put_block_turn(epoch, group, turn, block_id)
    }

    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>> {
        self.store.iter_group_blocks(epoch, group)
    }
}

/// Write-buffered `BlockStore` adapter that stages `BlockCol` and `BlockTurnCol`
/// updates in memory until [`Self::commit`] flushes them in one atomic `WriteBatch`.
///
/// Callers can run `ingest_block` against `StagedBlockStore`, apply idempotent
/// side effects (such as `set_certified`) first, and commit the block rows last so
/// a mid-slot crash never leaves a finalized block recorded without its tracks
/// marked `Certified`.
pub struct StagedBlockStore<'a, S: Store> {
    store: &'a TapeStore<S>,
    blocks: HashMap<(EpochNumber, GroupIndex, Hash), BlockRecord>,
    turns: HashMap<(EpochNumber, GroupIndex, u64), Hash>,
}

impl<'a, S: Store> StagedBlockStore<'a, S> {
    pub fn new(store: &'a TapeStore<S>) -> Self {
        Self {
            store,
            blocks: HashMap::new(),
            turns: HashMap::new(),
        }
    }

    /// Atomically commit all staged `BlockCol` and `BlockTurnCol` writes.
    pub fn commit(self) -> Result<()> {
        if self.blocks.is_empty() && self.turns.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::new();
        for ((epoch, group, block_id), record) in self.blocks {
            let key = wincode::serialize(&BlockKey::new(epoch, group, block_id))
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal key: {e}")))?;
            let val = wincode::serialize(&record)
                .map_err(|e| TapeStoreError::Serialization(format!("block_proposal value: {e}")))?;
            batch.put_owned(BlockCol::CF_NAME, key, val);
        }
        for ((epoch, group, turn), block_id) in self.turns {
            let key = wincode::serialize(&BlockTurnKey::new(epoch, group, turn))
                .map_err(|e| TapeStoreError::Serialization(format!("block_turn key: {e}")))?;
            let val = wincode::serialize(&block_id)
                .map_err(|e| TapeStoreError::Serialization(format!("block_turn value: {e}")))?;
            batch.put_owned(BlockTurnCol::CF_NAME, key, val);
        }

        self.store.inner().inner().write_batch(batch)?;
        Ok(())
    }
}

impl<S: Store> BlockStore for StagedBlockStore<'_, S> {
    type Error = TapeStoreError;

    fn get_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>> {
        if let Some(rec) = self.blocks.get(&(epoch, group, *block_id)) {
            return Ok(Some(rec.clone()));
        }
        self.store.get_block_proposal(epoch, group, block_id)
    }

    fn put_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<()> {
        self.blocks.insert((epoch, group, block_id), record.clone());
        Ok(())
    }

    fn get_turn_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>> {
        if let Some(&id) = self.turns.get(&(epoch, group, turn)) {
            return Ok(Some(id));
        }
        self.store.get_block_turn(epoch, group, turn)
    }

    fn put_turn_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<()> {
        self.turns.insert((epoch, group, turn), block_id);
        Ok(())
    }

    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>> {
        let mut merged: HashMap<Hash, BlockRecord> = self
            .store
            .iter_group_blocks(epoch, group)?
            .into_iter()
            .collect();
        for (&(e, g, id), rec) in &self.blocks {
            if e == epoch && g == group {
                merged.insert(id, rec.clone());
            }
        }
        Ok(merged.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_blocks::{ingest_block, BlockInput};
    use tape_core::block::{compute_block_id, BlockTrackEntry};
    use tape_core::types::{SlotNumber, SpoolMask};
    use tape_crypto::Address;
    use tape_store_memory::MemoryStore;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    #[test]
    fn block_ops_ingest_and_prune_by_epoch() {
        let store = test_store();
        let e1 = EpochNumber(1);
        let e2 = EpochNumber(2);
        let g0 = GroupIndex(0);
        let track = Address::new([0x42; 32]);
        let receipts = Hash::from([0xAA; 32]);
        let entries = vec![BlockTrackEntry::new(track, SpoolMask::first_n(14))];

        let mut parent: Option<Hash> = None;
        for step in 0..3u64 {
            let parents: Vec<Hash> = parent.into_iter().collect();
            let leader = step as u8;
            let leader_node = Address::new([leader + 1; 32]);
            let tracks = if step == 0 { entries.clone() } else { Vec::new() };
            let receipts_root = if tracks.is_empty() { Hash::default() } else { receipts };
            let block_id = compute_block_id(
                e1,
                g0,
                10 + step,
                leader,
                &leader_node,
                &receipts_root,
                &parents,
                &tracks,
            );
            let input = BlockInput {
                block_id,
                epoch: e1,
                group: g0,
                turn: 10 + step,
                slot: SlotNumber(100 + step * 10),
                seq: 0,
                leader_spool: leader,
                leader_node,
                receipts_root,
                parents,
                tracks,
            };
            let out = ingest_block(&mut TapeBlockStore::new(&store), &input, 3).unwrap();
            assert!(out.accepted);
            if step == 2 {
                assert_eq!(out.certified_tracks, vec![track]);
            }
            parent = Some(block_id);
        }

        // Add one block in epoch 2 to make sure pruning epoch 1 leaves epoch 2 intact.
        let b2_id = compute_block_id(
            e2,
            g0,
            1,
            0,
            &Address::new([9; 32]),
            &Hash::default(),
            &[],
            &[],
        );
        let out2 = ingest_block(
            &mut TapeBlockStore::new(&store),
            &BlockInput {
                block_id: b2_id,
                epoch: e2,
                group: g0,
                turn: 1,
                slot: SlotNumber(500),
                seq: 0,
                leader_spool: 0,
                leader_node: Address::new([9; 32]),
                receipts_root: Hash::default(),
                parents: vec![],
                tracks: vec![],
            },
            3,
        )
        .unwrap();
        assert!(out2.accepted);

        assert_eq!(store.iter_group_blocks(e1, g0).unwrap().len(), 3);
        let pruned = store.prune_block_epoch(e1).unwrap();
        assert_eq!(pruned, 6); // 3 blocks + 3 turns
        assert!(store.iter_group_blocks(e1, g0).unwrap().is_empty());
        assert!(store.get_block_turn(e1, g0, 10).unwrap().is_none());
        assert_eq!(store.iter_group_blocks(e2, g0).unwrap().len(), 1);
    }

    // StagedBlockStore holds writes in memory until commit() flushes them atomically,
    // so an uncommitted crash leaves underlying store untouched for idempotent replay.
    #[test]
    fn staged_block_commit() {
        let store = test_store();
        let epoch = EpochNumber(1);
        let group = GroupIndex(0);
        let track = Address::new([0x55; 32]);
        let receipts = Hash::from([0xBB; 32]);
        let entries = vec![BlockTrackEntry::new(track, SpoolMask::first_n(14))];
        let leader_node = Address::new([0x01; 32]);
        let block_id = compute_block_id(
            epoch,
            group,
            1,
            0,
            &leader_node,
            &receipts,
            &[],
            &entries,
        );
        let input = BlockInput {
            block_id,
            epoch,
            group,
            turn: 1,
            slot: SlotNumber(10),
            seq: 0,
            leader_spool: 0,
            leader_node,
            receipts_root: receipts,
            parents: vec![],
            tracks: entries,
        };

        // Drop without commit -> simulates a crash before block rows commit.
        {
            let mut staged = StagedBlockStore::new(&store);
            let out = ingest_block(&mut staged, &input, 1).unwrap();
            assert!(out.accepted);
            assert_eq!(out.certified_tracks, vec![track]);
            // Visible inside the staged overlay, invisible in the underlying store.
            assert!(staged.get_block(epoch, group, &block_id).unwrap().is_some());
            assert!(store.get_block_proposal(epoch, group, &block_id).unwrap().is_none());
            assert!(store.get_block_turn(epoch, group, 1).unwrap().is_none());
        }

        // Replaying the same block after the simulated crash succeeds and re-emits certified_tracks.
        let mut staged = StagedBlockStore::new(&store);
        let out = ingest_block(&mut staged, &input, 1).unwrap();
        assert!(out.accepted);
        assert_eq!(out.certified_tracks, vec![track]);
        staged.commit().unwrap();

        assert!(store.get_block_proposal(epoch, group, &block_id).unwrap().is_some());
        assert_eq!(store.get_block_turn(epoch, group, 1).unwrap(), Some(block_id));
    }
}
