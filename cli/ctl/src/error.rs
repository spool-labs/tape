use std::path::PathBuf;

use thiserror::Error;

pub use tape_cli_common::tape_error::{as_tape_error, is_already_initialized_runtime};

#[derive(Debug, Error)]
pub enum Error {
    #[error("rpc error: {0}")]
    Rpc(#[from] tape_rpc::RpcError),

    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("config: {0}")]
    Config(String),

    #[error("keypair: {0}")]
    Keypair(String),

    #[error("no payer keypair loaded (expected {0}; run `tape keygen` or pass -k/--keypair or --identity)")]
    MissingPayer(PathBuf),

    #[error("invalid network address: {0}")]
    Address(String),

    #[error("invalid input: {0}")]
    Invalid(String),

    #[error("http error: {0}")]
    Http(String),

    #[error("{0}")]
    Keygen(#[from] crate::keygen::KeygenError),

    #[error("{0}")]
    Vote(#[from] crate::vote::VoteError),

    #[error("{0}")]
    Other(String),
}

impl From<tape_cli_common::ConfigError> for Error {
    fn from(error: tape_cli_common::ConfigError) -> Self {
        Error::Config(error.to_string())
    }
}

impl From<tape_crypto::SigningError> for Error {
    fn from(error: tape_crypto::SigningError) -> Self {
        Error::Keypair(error.to_string())
    }
}

impl From<crate::node_config::NodeConfigError> for Error {
    fn from(error: crate::node_config::NodeConfigError) -> Self {
        Error::Config(error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
