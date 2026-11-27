//! The reasons for a failed key derivation

use thiserror::Error;

/// The reasons for a failed key derivation
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum KeyError {
    #[error("key derivation failed")]
    Derivation,

    #[error("a single path part holds a separator")]
    Separator,
}
