//! The reasons for refusing to encrypt or decrypt a share file

use thiserror::Error;

use crate::keys::errors::KeyError;
use crate::names::errors::NameError;

/// The reasons for refusing to encrypt or decrypt a share file
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ShareError {
    #[error(transparent)]
    Key(#[from] KeyError),

    #[error(transparent)]
    Name(#[from] NameError),

    #[error("unsupported share file version {version}")]
    BadVersion { version: u8 },

    #[error("share file is cut short")]
    Truncated,

    #[error("share file holds bytes past its end")]
    TrailingBytes,

    #[error("token is too long for a share file")]
    TokenTooLong,

    #[error("path is too long for a share file")]
    PathTooLong,

    #[error("key agreement gave a low-order point")]
    LowOrder,

    #[error("no random bytes are available")]
    Random,

    #[error("share file could not be encrypted")]
    Encryption,

    #[error("share file does not decrypt with this reader key")]
    DecryptionFailed,

    #[error("path ciphertext does not decrypt under the shared key")]
    PathDecryptionFailed,
}
