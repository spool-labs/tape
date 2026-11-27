//! The encrypted object: a fixed header, then encrypted metadata and segments

pub mod content_key;
pub mod errors;
pub mod header;
pub mod metadata;
pub mod reader;
pub mod salt;
pub mod types;

/// AES-GCM-SIV adds a tag of this many bytes to each encrypted piece
pub const TAG_BYTES: usize = 16;
