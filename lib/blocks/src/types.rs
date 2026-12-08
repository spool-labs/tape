use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_core::block::BlockTrackEntry;
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SlotNumber, SpoolMask};
use tape_crypto::{Address, Hash};

/// One `BlockProposed` event fed into the deterministic block replay engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockInput {
    pub block_id: Hash,
    pub epoch: EpochNumber,
    pub group: GroupIndex,
    pub turn: u64,
    pub slot: SlotNumber,
    pub seq: u32,
    pub leader_spool: u8,
    pub leader_node: Address,
    pub receipts_root: Hash,
    pub parents: Vec<Hash>,
    pub tracks: Vec<BlockTrackEntry>,
}

/// Persisted block state maintained per `(epoch, group, block_id)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct BlockRecord {
    pub parents: Vec<Hash>,
    pub leader_spool: u8,
    pub leader_node: Address,
    pub turn: u64,
    pub slot: SlotNumber,
    pub seq: u32,
    pub receipts_root: Hash,
    pub tracks: Vec<BlockTrackEntry>,
    /// Spool indices of distinct leaders in `{self} ∪ descendants(self)`.
    pub descendant_leaders: SpoolMask,
    /// True once `descendant_leaders.count() >= finality_leaders`.
    pub finalized: bool,
}

impl BlockRecord {
    /// Number of distinct leaders endorsing this block (including itself).
    #[inline]
    pub fn leader_count(&self) -> u8 {
        self.descendant_leaders.count()
    }
}

/// Deterministic result of ingesting one `BlockProposed` event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IngestOutcome {
    /// False if the block was already ingested or rejected as a duplicate turn.
    pub accepted: bool,
    /// Deterministic identifier of the ingested block.
    pub block_id: Hash,
    /// Tracks whose confirmation count (`1..=finality_leaders`) increased on this ingest.
    pub updated_depths: Vec<(Address, u8)>,
    /// Block IDs that transitioned `finalized: false -> true` on this ingest.
    pub finalized_blocks: Vec<Hash>,
    /// Track addresses belonging to `finalized_blocks` that are now certified.
    pub certified_tracks: Vec<Address>,
}

impl IngestOutcome {
    pub fn ignored(block_id: Hash) -> Self {
        Self {
            accepted: false,
            block_id,
            updated_depths: Vec::new(),
            finalized_blocks: Vec::new(),
            certified_tracks: Vec::new(),
        }
    }
}

/// Minimal synchronous storage trait implemented by RocksDB/Reel (`TapeStore`),
/// SQLite (`explorer`), or in-memory (`MemoryBlockStore`).
pub trait BlockStore {
    type Error;

    fn get_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: &Hash,
    ) -> Result<Option<BlockRecord>, Self::Error>;

    fn put_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        record: &BlockRecord,
    ) -> Result<(), Self::Error>;

    fn get_turn_block(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
    ) -> Result<Option<Hash>, Self::Error>;

    fn put_turn_block(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        turn: u64,
        block_id: Hash,
    ) -> Result<(), Self::Error>;

    fn iter_group_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
    ) -> Result<Vec<(Hash, BlockRecord)>, Self::Error>;
}
