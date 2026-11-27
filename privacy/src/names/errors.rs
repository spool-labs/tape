//! The reasons for refusing to encrypt or decrypt a name

use thiserror::Error;

use crate::keys::errors::KeyError;

/// The reasons for refusing to encrypt or decrypt a name
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum NameError {
    #[error(transparent)]
    Key(#[from] KeyError),

    #[error("a single name part holds a separator")]
    Separator,

    #[error("name part could not be encrypted")]
    Encryption,

    #[error("encrypted name part is not unpadded base64url")]
    BadEncoding,

    #[error("encrypted name part does not decrypt under this key")]
    DecryptionFailed,

    #[error("encrypted name part decrypts to bytes no part can hold")]
    BadPart,
}
