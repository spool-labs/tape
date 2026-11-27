//! The encrypted file: a fixed header, sealed metadata and sealed segments

pub mod content_digest;
pub mod content_key;
pub mod errors;
pub mod header;
pub mod metadata;
pub mod open;
pub mod reader;
pub mod salt;
pub mod seal;
pub mod types;

/// AES-GCM-SIV adds a tag of this many bytes to each sealed piece
pub const TAG_BYTES: usize = 16;
