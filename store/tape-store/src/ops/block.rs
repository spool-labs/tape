//! Block certification store operations and `tape_blocks::BlockStore` adapter.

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
}
