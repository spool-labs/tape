//! The reasons for refusing to seal or open an encrypted file

use std::io;

use thiserror::Error;

use crate::file::types::StoredLength;
use crate::segment::types::{SegmentIndex, SegmentSize};

/// The reasons for refusing to seal or open an encrypted file
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum FileError {
    #[error("file is shorter than its header")]
    ShortHeader,

    #[error("file marker does not match")]
    BadMarker,

    #[error("unsupported file version {version}")]
    BadVersion { version: u8 },

    #[error("unsupported cipher {cipher}")]
    BadCipher { cipher: u8 },

    #[error("header reserved bytes are not zero")]
    BadReserved,

    #[error("segment size {} is zero or above the cap", .segment_bytes.0)]
    BadSegmentSize { segment_bytes: SegmentSize },

    #[error("file was sealed under another content key")]
    WrongKey,

    #[error("file is {} bytes, its header implies {}", .actual.0, .expected.0)]
    LengthMismatch {
        expected: StoredLength,
        actual: StoredLength,
    },

    #[error("file holds bytes past its last segment")]
    TrailingBytes,

    #[error("metadata failed authentication")]
    MetadataAuthentication,

    #[error("segment {} is past the end of the file", .index.0)]
    SegmentOutOfBounds { index: SegmentIndex },

    #[error("segment {} does not have the length the header implies", .index.0)]
    SegmentLength { index: SegmentIndex },

    #[error("segment {} failed authentication", .index.0)]
    SegmentAuthentication { index: SegmentIndex },

    #[error("range runs past the end of the payload")]
    RangeOutOfBounds,

    #[error("payload does not fit in a file")]
    PayloadTooLarge,

    #[error("reader length differs from the payload length")]
    PayloadLength,

    #[error("payload changed since it was hashed")]
    ContentChanged,

    #[error("{} stored bytes hold no file", .stored_budget.0)]
    BudgetTooSmall { stored_budget: StoredLength },

    #[error("key derivation failed")]
    KeyDerivation,

    #[error("no random bytes are available")]
    Random,

    #[error("metadata could not be sealed")]
    MetadataSeal,

    #[error("segment {} could not be sealed", .index.0)]
    SegmentSeal { index: SegmentIndex },

    #[error("io error: {0}")]
    Io(io::ErrorKind),
}

impl FileError {
    /// Keep the kind of an io error, since a kind can be cloned and compared
    pub fn from_io(error: io::Error) -> Self {
        FileError::Io(error.kind())
    }
}
