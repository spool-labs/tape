//! Block certification columns and certified-cutover overwrite parking.

use tape_crypto::{Address, Hash};
use tape_blocks::BlockRecord;
use tape_store_api::Column;

use crate::types::{BlockKey, BlockTurnKey, PendingObjectOverwrite};

/// Persisted certification block proposals keyed by `(epoch, group, block_id)`.
pub struct BlockCol;

impl Column for BlockCol {
    const CF_NAME: &'static str = "block_proposal";
    type Key = BlockKey;
    type Value = BlockRecord;
}

/// First-block-per-`(epoch, group, turn)` equivocation guard (`BlockTurnKey -> block_id`).
pub struct BlockTurnCol;

impl Column for BlockTurnCol {
    const CF_NAME: &'static str = "block_turn";
    type Key = BlockTurnKey;
    type Value = Hash;
}

/// Coded named-object overwrites parked until the replacement track reaches block finality.
pub struct PendingObjectOverwriteCol;

impl Column for PendingObjectOverwriteCol {
    const CF_NAME: &'static str = "pending_object_overwrite";
    type Key = Address;
    type Value = PendingObjectOverwrite;
}
