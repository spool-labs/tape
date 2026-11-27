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
    Seal,

    #[error("encrypted name part is not unpadded base64url")]
    BadEncoding,

    #[error("encrypted name part does not open under this key")]
    OpenFailed,

    #[error("encrypted name part opens to bytes no part can hold")]
    BadPart,
}
