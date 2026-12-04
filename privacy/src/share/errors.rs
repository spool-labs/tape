//! The reasons for refusing to build or decrypt a keyring

use thiserror::Error;

use crate::keys::errors::KeyError;
use crate::names::errors::NameError;

/// The reasons for refusing to build or decrypt a keyring
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ShareError {
    #[error(transparent)]
    Key(#[from] KeyError),

    #[error(transparent)]
    Name(#[from] NameError),

    #[error("keyring marker does not match")]
    BadMarker,

    #[error("unsupported keyring version {version}")]
    BadVersion { version: u8 },

    #[error("unsupported keyring signature algorithm {alg}")]
    BadSigAlg { alg: u8 },

    #[error("unsupported keyring key algorithm {alg}")]
    BadKeyAlg { alg: u8 },

    #[error("keyring is cut short")]
    Truncated,

    #[error("keyring holds bytes past its end")]
    TrailingBytes,

    #[error("keyring is malformed")]
    Malformed,

    #[error("share scope path is invalid")]
    InvalidScope,

    #[error("path is too long for a keyring")]
    PathTooLong,

    #[error("keyring is for another tape")]
    WrongTape,

    #[error("keyring is for another tape number")]
    WrongTapeNumber,

    #[error("keyring is for another tape rewind count")]
    WrongTapeRewindCount,

    #[error("keyring is for another encryption index")]
    WrongEncryptionIndex,

    #[error("keyring scope does not match expected scope hash")]
    ScopeMismatch,

    #[error("keyring signer does not operate this tape")]
    SignerNotOperator,

    #[error("keyring signature is invalid")]
    BadSignature,

    #[error("reader has no entry in this keyring")]
    ReaderNotFound,

    #[error("key agreement gave a low-order point")]
    LowOrder,

    #[error("reader encryption key is invalid")]
    InvalidReaderKey,

    #[error("no random bytes are available")]
    Random,

    #[error("keyring could not be encrypted")]
    Encryption,

    #[error("keyring does not decrypt with this key")]
    DecryptionFailed,
}
