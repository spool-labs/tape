//! The sealing and opening of one file's metadata and segments

// private: its seal call trusts the caller to use each segment index once
mod cipher;
pub mod opener;
pub mod sealer;
pub mod types;

/// HKDF info for the key that seals a file's segments
pub const SEGMENT_LABEL: &[u8] = b"tapedrive/privacy/v1/segment";

/// HKDF info for the key that seals a file's metadata
pub const METADATA_LABEL: &[u8] = b"tapedrive/privacy/v1/metadata";
