//! Pure, storage-agnostic block replay, finality, and scoring engine.
//!
//! Shared identically by `tape-node`, `tape-gateway`, `explorer`, and any external
//! Solana replayer.

pub mod engine;
pub mod lineage;
pub mod memory;
pub mod receipts;
pub mod score;
pub mod types;

pub use engine::{has_unfinalized_tracks, ingest_block, tracks_in_ancestors, unfinalized_tips};
pub use lineage::{
    finalized_dag_tips, fold_cross_epoch_parents, seal_epoch_lineage, EpochLineage,
};
pub use memory::MemoryBlockStore;
pub use receipts::compute_receipts_root;
pub use score::{score_group_epoch, GroupScore, CONFIRMER_POINTS, PROPOSER_POINTS};
pub use types::{BlockInput, BlockRecord, BlockStore, IngestOutcome};
