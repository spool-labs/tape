//! On-chain share grant column families (`share` and `share_by_reader`).

use tape_store_api::Column;

use crate::types::{ShareByReaderKey, ShareKey, ShareRecord};

/// Primary on-chain share index, ordered by `(tape, reader, key_hash)`.
///
/// Key: `ShareKey` (96 bytes: `[tape 32B][reader 32B][key_hash 32B]`)
/// Value: `ShareRecord`
pub struct ShareCol;

impl Column for ShareCol {
    const CF_NAME: &'static str = "share";
    type Key = ShareKey;
    type Value = ShareRecord;
}

/// Secondary share index by reader, ordered by `(reader, tape, key_hash)`.
///
/// Key: `ShareByReaderKey` (96 bytes: `[reader 32B][tape 32B][key_hash 32B]`)
/// Value: `()` (the key points into `ShareCol`)
pub struct ShareByReaderCol;

impl Column for ShareByReaderCol {
    const CF_NAME: &'static str = "share_by_reader";
    type Key = ShareByReaderKey;
    type Value = ();
}
