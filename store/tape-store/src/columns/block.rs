//! Block certification columns: track height index, block cuts, and per-spool bitmaps.

use tape_store_api::Column;

use crate::types::{
    BlockBitmapKey, BlockBitmapRecord, BlockCut, BlockNumberKey, TrackHeightEntry, TrackHeightKey,
};

/// Append-only global coded track height index (`track_height -> TrackHeightEntry`).
pub struct TrackHeightCol;

impl Column for TrackHeightCol {
    const CF_NAME: &'static str = "track_height";
    type Key = TrackHeightKey;
    type Value = TrackHeightEntry;
}

/// Global certification block cuts (`block_number -> BlockCut`).
pub struct BlockCol;

impl Column for BlockCol {
    const CF_NAME: &'static str = "block";
    type Key = BlockNumberKey;
    type Value = BlockCut;
}

/// First valid per-spool certification bitmap for a `(block_number, group, spool_index)`.
pub struct BlockBitmapCol;

impl Column for BlockBitmapCol {
    const CF_NAME: &'static str = "block_bitmap";
    type Key = BlockBitmapKey;
    type Value = BlockBitmapRecord;
}
