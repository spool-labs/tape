//! The cipher and the sizes behind one object's metadata and segments

// crate-only: its encrypt call trusts the caller to use each segment index once
pub(crate) mod cipher;
pub mod types;

/// HKDF info for the key that encrypts an object's segments
pub const SEGMENT_LABEL: &[u8] = b"tapedrive/privacy/v1/segment";

/// HKDF info for the key that encrypts an object's metadata
pub const METADATA_LABEL: &[u8] = b"tapedrive/privacy/v1/metadata";
