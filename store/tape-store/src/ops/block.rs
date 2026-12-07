//! Block certification operations: global cursors, per-epoch block params,
//! append-only track heights, block cuts, and per-spool bitmaps.

use tape_core::spooler::GroupIndex;
use tape_core::types::{BlockNumber, EpochNumber};
use tape_store_api::{Column, Direction, Store};

use crate::columns::{BlockBitmapCol, BlockCol, MetaCol, TrackHeightCol};
use crate::error::{Result, TapeStoreError};
use crate::types::{
    BlockBitmapKey, BlockBitmapRecord, BlockCursor, BlockCut, BlockNumberKey, EpochBlockMeta,
    TrackHeightEntry, TrackHeightKey,
};
use crate::TapeStore;

const BLOCK_CURSOR_KEY: &str = "block_cursor";

fn epoch_block_meta_key(epoch: EpochNumber) -> String {
    format!("epoch_block_meta:{}", epoch.as_u64())
}

/// Operations for async block certification state.
pub trait BlockOps {
    /// Load the global block/track-height cursor, defaulting to all zeros when absent.
    fn get_block_cursor(&self) -> Result<BlockCursor>;

    /// Persist the global block/track-height cursor.
    fn put_block_cursor(&self, cursor: BlockCursor) -> Result<()>;

    /// Load deterministic per-epoch block parameters.
    fn get_epoch_block_meta(&self, epoch: EpochNumber) -> Result<Option<EpochBlockMeta>>;

    /// Persist deterministic per-epoch block parameters.
    fn put_epoch_block_meta(&self, epoch: EpochNumber, meta: EpochBlockMeta) -> Result<()>;

    /// Append a coded track height entry at `height`.
    fn put_track_height(&self, height: u64, entry: TrackHeightEntry) -> Result<()>;

    /// Fetch a coded track height entry by global `height`.
    fn get_track_height(&self, height: u64) -> Result<Option<TrackHeightEntry>>;

    /// Iterate coded track height entries in `[start_height, end_height)` in ascending height order.
    fn iter_track_heights_in_range(
        &self,
        start_height: u64,
        end_height: u64,
    ) -> Result<Vec<(u64, TrackHeightEntry)>>;

    /// Record or update a `BlockCut` at `block_number`.
    fn put_block_cut(&self, block_number: BlockNumber, cut: BlockCut) -> Result<()>;

    /// Fetch a `BlockCut` by `block_number`.
    fn get_block_cut(&self, block_number: BlockNumber) -> Result<Option<BlockCut>>;

    /// Iterate all recorded `BlockCut`s in ascending `block_number` order.
    fn iter_all_blocks(&self) -> Result<Vec<(BlockNumber, BlockCut)>>;

    /// Iterate all recorded `BlockCut`s belonging to `epoch` in ascending `block_number` order.
    fn iter_blocks_for_epoch(&self, epoch: EpochNumber) -> Result<Vec<(BlockNumber, BlockCut)>>;

    /// Record a valid bitmap submission for `(block_number, group, spool_index)`.
    fn put_block_bitmap(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
        spool_index: u8,
        record: BlockBitmapRecord,
    ) -> Result<()>;

    /// Whether a valid bitmap has already been recorded for `(block_number, group, spool_index)`.
    fn has_block_bitmap(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
        spool_index: u8,
    ) -> Result<bool>;

    /// Iterate all recorded bitmaps for `(block_number, group)` in ascending `spool_index` order.
    fn iter_block_bitmaps(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
    ) -> Result<Vec<(u8, BlockBitmapRecord)>>;
}

impl<S: Store> BlockOps for TapeStore<S> {
    fn get_block_cursor(&self) -> Result<BlockCursor> {
        let key = BLOCK_CURSOR_KEY.to_string();
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => wincode::deserialize(&bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block cursor: {e}"))),
            None => Ok(BlockCursor::default()),
        }
    }

    fn put_block_cursor(&self, cursor: BlockCursor) -> Result<()> {
        let key = BLOCK_CURSOR_KEY.to_string();
        let bytes = wincode::serialize(&cursor)
            .map_err(|e| TapeStoreError::Serialization(format!("block cursor: {e}")))?;
        self.put::<MetaCol>(&key, &bytes)?;
        Ok(())
    }

    fn get_epoch_block_meta(&self, epoch: EpochNumber) -> Result<Option<EpochBlockMeta>> {
        let key = epoch_block_meta_key(epoch);
        match self.get::<MetaCol>(&key)? {
            Some(bytes) => {
                let meta: EpochBlockMeta = wincode::deserialize(&bytes)
                    .map_err(|e| TapeStoreError::Serialization(format!("epoch block meta: {e}")))?;
                Ok(Some(meta))
            }
            None => Ok(None),
        }
    }

    fn put_epoch_block_meta(&self, epoch: EpochNumber, meta: EpochBlockMeta) -> Result<()> {
        let key = epoch_block_meta_key(epoch);
        let bytes = wincode::serialize(&meta)
            .map_err(|e| TapeStoreError::Serialization(format!("epoch block meta: {e}")))?;
        self.put::<MetaCol>(&key, &bytes)?;
        Ok(())
    }

    fn put_track_height(&self, height: u64, entry: TrackHeightEntry) -> Result<()> {
        let key = TrackHeightKey::new(height);
        self.put::<TrackHeightCol>(&key, &entry)?;
        Ok(())
    }

    fn get_track_height(&self, height: u64) -> Result<Option<TrackHeightEntry>> {
        let key = TrackHeightKey::new(height);
        Ok(self.get::<TrackHeightCol>(&key)?)
    }

    fn iter_track_heights_in_range(
        &self,
        start_height: u64,
        end_height: u64,
    ) -> Result<Vec<(u64, TrackHeightEntry)>> {
        if start_height >= end_height {
            return Ok(Vec::new());
        }

        let start_key = start_height.to_be_bytes();
        let iter = self.inner().inner().iter_from(
            TrackHeightCol::CF_NAME,
            &start_key,
            Direction::Asc,
        )?;

        let mut out = Vec::new();
        for (key_bytes, val_bytes) in iter {
            let key: TrackHeightKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("track_height key: {e}")))?;
            if key.0 >= end_height {
                break;
            }
            let entry: TrackHeightEntry = wincode::deserialize(&val_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("track_height value: {e}")))?;
            out.push((key.0, entry));
        }

        Ok(out)
    }

    fn put_block_cut(&self, block_number: BlockNumber, cut: BlockCut) -> Result<()> {
        let key = BlockNumberKey::new(block_number);
        self.put::<BlockCol>(&key, &cut)?;
        Ok(())
    }

    fn get_block_cut(&self, block_number: BlockNumber) -> Result<Option<BlockCut>> {
        let key = BlockNumberKey::new(block_number);
        Ok(self.get::<BlockCol>(&key)?)
    }

    fn iter_all_blocks(&self) -> Result<Vec<(BlockNumber, BlockCut)>> {
        let rows = self.iter::<BlockCol>()?;
        Ok(rows.into_iter().map(|(k, v)| (k.0, v)).collect())
    }

    fn iter_blocks_for_epoch(&self, epoch: EpochNumber) -> Result<Vec<(BlockNumber, BlockCut)>> {
        let rows = self.iter::<BlockCol>()?;
        Ok(rows
            .into_iter()
            .filter(|(_, cut)| cut.epoch == epoch)
            .map(|(k, v)| (k.0, v))
            .collect())
    }

    fn put_block_bitmap(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
        spool_index: u8,
        record: BlockBitmapRecord,
    ) -> Result<()> {
        let key = BlockBitmapKey::new(block_number, group, spool_index);
        self.put::<BlockBitmapCol>(&key, &record)?;
        Ok(())
    }

    fn has_block_bitmap(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
        spool_index: u8,
    ) -> Result<bool> {
        let key = BlockBitmapKey::new(block_number, group, spool_index);
        Ok(self.get::<BlockBitmapCol>(&key)?.is_some())
    }

    fn iter_block_bitmaps(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
    ) -> Result<Vec<(u8, BlockBitmapRecord)>> {
        let prefix = BlockBitmapKey::group_prefix(block_number, group);
        let iter = self
            .inner()
            .inner()
            .iter_prefix(BlockBitmapCol::CF_NAME, &prefix)?;

        let mut out = Vec::new();
        for (key_bytes, val_bytes) in iter {
            let key: BlockBitmapKey = wincode::deserialize(&key_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_bitmap key: {e}")))?;
            let record: BlockBitmapRecord = wincode::deserialize(&val_bytes)
                .map_err(|e| TapeStoreError::Serialization(format!("block_bitmap value: {e}")))?;
            out.push((key.spool_index, record));
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::types::SlotNumber;
    use tape_crypto::address::Address;
    use tape_store_memory::MemoryStore;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    #[test]
    fn block_cursor_defaults_to_zero_and_roundtrips() {
        let store = test_store();
        assert_eq!(store.get_block_cursor().unwrap(), BlockCursor::default());

        let cursor = BlockCursor {
            next_block_number: BlockNumber(7),
            next_track_height: 412,
            open_block_start_height: 400,
        };
        store.put_block_cursor(cursor).unwrap();
        assert_eq!(store.get_block_cursor().unwrap(), cursor);
    }

    #[test]
    fn epoch_block_meta_roundtrips() {
        let store = test_store();
        let epoch = EpochNumber(3);
        assert!(store.get_epoch_block_meta(epoch).unwrap().is_none());

        let meta = EpochBlockMeta {
            start_slot: SlotNumber(1000),
            total_groups: 4,
            block_size: 100,
            upload_window: 600,
            closed_at_slot: Some(SlotNumber(2000)),
            sealed_next_block_number: Some(BlockNumber(5)),
            sealed_next_track_height: Some(420),
        };
        store.put_epoch_block_meta(epoch, meta).unwrap();
        assert_eq!(store.get_epoch_block_meta(epoch).unwrap(), Some(meta));
        assert!(store.get_epoch_block_meta(EpochNumber(4)).unwrap().is_none());
    }

    #[test]
    fn track_heights_range_and_order() {
        let store = test_store();
        // Insert out of numeric order to verify big-endian key sorting.
        for height in [10u64, 0, 2, 1, 9, 256, 5] {
            let entry = TrackHeightEntry {
                track: Address::new([height as u8; 32]),
                group: GroupIndex(height % 2),
                write_slot: SlotNumber(100 + height),
                epoch: EpochNumber(1),
            };
            store.put_track_height(height, entry).unwrap();
        }

        assert!(store.get_track_height(3).unwrap().is_none());
        assert_eq!(
            store.get_track_height(256).unwrap().unwrap().write_slot,
            SlotNumber(356)
        );

        let range = store.iter_track_heights_in_range(1, 10).unwrap();
        let heights: Vec<u64> = range.iter().map(|(h, _)| *h).collect();
        assert_eq!(heights, vec![1, 2, 5, 9]);

        assert!(store.iter_track_heights_in_range(5, 5).unwrap().is_empty());
        assert!(store.iter_track_heights_in_range(8, 2).unwrap().is_empty());
    }

    #[test]
    fn block_cuts_roundtrip_and_filter_by_epoch() {
        let store = test_store();
        let c0 = BlockCut {
            epoch: EpochNumber(1),
            start_height: 0,
            end_height: 2,
            freeze_slot: SlotNumber(115),
        };
        let c1 = BlockCut {
            epoch: EpochNumber(1),
            start_height: 2,
            end_height: 3,
            freeze_slot: SlotNumber(130),
        };
        let c2 = BlockCut {
            epoch: EpochNumber(2),
            start_height: 3,
            end_height: 7,
            freeze_slot: SlotNumber(160),
        };
        store.put_block_cut(BlockNumber(2), c2).unwrap();
        store.put_block_cut(BlockNumber(0), c0).unwrap();
        store.put_block_cut(BlockNumber(1), c1).unwrap();

        assert_eq!(store.get_block_cut(BlockNumber(1)).unwrap(), Some(c1));
        assert_eq!(
            store.iter_all_blocks().unwrap(),
            vec![(BlockNumber(0), c0), (BlockNumber(1), c1), (BlockNumber(2), c2)]
        );
        assert_eq!(
            store.iter_blocks_for_epoch(EpochNumber(1)).unwrap(),
            vec![(BlockNumber(0), c0), (BlockNumber(1), c1)]
        );
        assert_eq!(
            store.iter_blocks_for_epoch(EpochNumber(2)).unwrap(),
            vec![(BlockNumber(2), c2)]
        );
        assert!(store
            .iter_blocks_for_epoch(EpochNumber(3))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn block_bitmaps_scoped_by_block_and_group() {
        let store = test_store();
        let r_a = BlockBitmapRecord {
            node: Address::new([1u8; 32]),
            bitmap: vec![0b0000_0111],
        };
        let r_b = BlockBitmapRecord {
            node: Address::new([2u8; 32]),
            bitmap: vec![0b0000_0101],
        };
        let r_other_group = BlockBitmapRecord {
            node: Address::new([3u8; 32]),
            bitmap: vec![0b0000_0001],
        };
        let r_other_block = BlockBitmapRecord {
            node: Address::new([4u8; 32]),
            bitmap: vec![0b1111_1111],
        };

        store
            .put_block_bitmap(BlockNumber(10), GroupIndex(0), 5, r_b.clone())
            .unwrap();
        store
            .put_block_bitmap(BlockNumber(10), GroupIndex(0), 2, r_a.clone())
            .unwrap();
        store
            .put_block_bitmap(BlockNumber(10), GroupIndex(1), 0, r_other_group.clone())
            .unwrap();
        store
            .put_block_bitmap(BlockNumber(11), GroupIndex(0), 0, r_other_block.clone())
            .unwrap();

        assert!(store.has_block_bitmap(BlockNumber(10), GroupIndex(0), 2).unwrap());
        assert!(!store.has_block_bitmap(BlockNumber(10), GroupIndex(0), 3).unwrap());

        assert_eq!(
            store.iter_block_bitmaps(BlockNumber(10), GroupIndex(0)).unwrap(),
            vec![(2, r_a), (5, r_b)]
        );
        assert_eq!(
            store.iter_block_bitmaps(BlockNumber(10), GroupIndex(1)).unwrap(),
            vec![(0, r_other_group)]
        );
        assert_eq!(
            store.iter_block_bitmaps(BlockNumber(11), GroupIndex(0)).unwrap(),
            vec![(0, r_other_block)]
        );
    }
}
