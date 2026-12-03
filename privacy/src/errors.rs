//! The reasons a private write or read is refused

use thiserror::Error;

use crate::keys::errors::KeyError;
use crate::keys::read_key::MAX_NAME_BYTES;
use crate::names::errors::NameError;
use crate::object::errors::ObjectError;
use crate::share::errors::ShareError;

/// The reasons a private write or read is refused
#[derive(Debug, Error)]
pub enum PrivacyError {
    #[error(
        "a private write needs an encryption key, or bytes that are already \
         an encrypted object"
    )]
    PlainBytes,

    #[error("this operator holds no encryption key")]
    MissingKey,

    #[error("name is outside the path this read key covers")]
    OutsidePath,

    #[error("encrypted name is {length} bytes, the limit is {MAX_NAME_BYTES}")]
    NameTooLong { length: usize },

    #[error("object uses encryption index {index}, which this read key does not hold")]
    UnknownEncryptionIndex { index: u16 },

    #[error(
        "the track landed private with plain bytes, set the private flag on \
         writes to this tape"
    )]
    LandedPlain,

    #[error("a node holds no name for this track")]
    NameNotListed,

    #[error(transparent)]
    Key(#[from] KeyError),

    #[error(transparent)]
    Name(#[from] NameError),

    #[error(transparent)]
    Object(#[from] ObjectError),

    #[error(transparent)]
    Share(#[from] ShareError),
}

#[cfg(test)]
mod tests {
    use super::*;

    // the two long messages read as one line each, and the limit shows
    #[test]
    fn messages() {
        let plain = PrivacyError::PlainBytes.to_string();
        let landed = PrivacyError::LandedPlain.to_string();
        let long = PrivacyError::NameTooLong { length: 2000 }.to_string();

        assert_eq!(
            plain,
            "a private write needs an encryption key, or bytes that are \
             already an encrypted object"
        );
        assert_eq!(
            landed,
            "the track landed private with plain bytes, set the private flag \
             on writes to this tape"
        );
        assert_eq!(long, "encrypted name is 2000 bytes, the limit is 1024");
    }
}
