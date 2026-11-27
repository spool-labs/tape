//! The reasons for refusing to encrypt or decrypt an object

use std::io;

use thiserror::Error;

use tape_digest::errors::DigestError;

use crate::object::types::EncryptedLength;
use crate::segment::types::{SegmentIndex, SegmentSize};

/// The reasons for refusing to encrypt or decrypt an object
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ObjectError {
    #[error("object is shorter than its header")]
    ShortHeader,

    #[error("object marker does not match")]
    BadMarker,

    #[error("unsupported object version {version}")]
    BadVersion { version: u8 },

    #[error("unsupported cipher {cipher}")]
    BadCipher { cipher: u8 },

    #[error("header reserved bytes are not zero")]
    BadReserved,

    #[error("segment size {} is zero or above the cap", .segment_bytes.0)]
    BadSegmentSize { segment_bytes: SegmentSize },

    #[error("object was encrypted under another content key")]
    WrongKey,

    #[error(
        "object is {} bytes, its header implies {}",
        .actual.0,
        .expected.0
    )]
    LengthMismatch {
        expected: EncryptedLength,
        actual: EncryptedLength,
    },

    #[error("object holds bytes past its last segment")]
    TrailingBytes,

    #[error("metadata failed authentication")]
    MetadataAuthentication,

    #[error("segment {} is past the end of the object", .index.0)]
    SegmentOutOfBounds { index: SegmentIndex },

    #[error("segment {} does not have the length the header implies", .index.0)]
    SegmentLength { index: SegmentIndex },

    #[error("segment {} failed authentication", .index.0)]
    SegmentAuthentication { index: SegmentIndex },

    #[error("range runs past the end of the payload")]
    RangeOutOfBounds,

    #[error("payload does not fit in an object")]
    PayloadTooLarge,

    #[error("reader length differs from the payload length")]
    PayloadLength,

    #[error("payload changed since it was hashed")]
    ContentChanged,

    #[error("{} encrypted bytes hold no object", .encrypted_budget.0)]
    BudgetTooSmall { encrypted_budget: EncryptedLength },

    #[error("key derivation failed")]
    KeyDerivation,

    #[error("no random bytes are available")]
    Random,

    #[error("metadata could not be encrypted")]
    MetadataEncryption,

    #[error("segment {} could not be encrypted", .index.0)]
    SegmentEncryption { index: SegmentIndex },

    #[error("io error: {0}")]
    Io(io::ErrorKind),
}

impl ObjectError {
    /// Keep the kind of an io error, since a kind can be cloned and compared
    pub fn from_io(error: io::Error) -> Self {
        ObjectError::Io(error.kind())
    }

    /// Give the object error for a hash pass that was refused
    pub fn from_digest(error: DigestError) -> Self {
        match error {
            DigestError::BadBlockSize { block_bytes } => {
                let segment_bytes = SegmentSize(block_bytes.0);
                ObjectError::BadSegmentSize { segment_bytes }
            }
            DigestError::LengthMismatch => ObjectError::PayloadLength,
            DigestError::Io(kind) => ObjectError::Io(kind),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_digest::types::BlockSize;

    // a refused hash pass gives the object error of the same cause
    #[test]
    fn digest_errors() {
        let block_bytes = BlockSize(0);
        let segment_bytes = SegmentSize(0);
        let kind = io::ErrorKind::NotFound;

        let size = DigestError::BadBlockSize { block_bytes };
        let size = ObjectError::from_digest(size);
        let length = ObjectError::from_digest(DigestError::LengthMismatch);
        let read = ObjectError::from_digest(DigestError::Io(kind));

        assert_eq!(size, ObjectError::BadSegmentSize { segment_bytes });
        assert_eq!(length, ObjectError::PayloadLength);
        assert_eq!(read, ObjectError::Io(kind));
    }
}
