//! The reasons for refusing to hash a payload

use std::io;

use thiserror::Error;

use crate::types::BlockSize;

/// The reasons for refusing to hash a payload
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum DigestError {
    #[error("block size {} is zero or above the cap", .block_bytes.0)]
    BadBlockSize { block_bytes: BlockSize },

    #[error("reader length differs from the payload length")]
    LengthMismatch,

    #[error("io error: {0}")]
    Io(io::ErrorKind),
}

impl DigestError {
    /// Keep the kind of an io error, since a kind can be cloned and compared
    pub fn from_io(error: io::Error) -> Self {
        DigestError::Io(error.kind())
    }
}
