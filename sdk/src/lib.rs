//! High-level SDK for tapedrive blob upload/download operations.

pub mod balance;
pub mod bootstrap;
pub mod codec;
pub mod config;
pub mod error;
pub mod gateway;
pub mod keys;
pub mod metrics;
pub mod object;
pub mod progress;
pub mod staking;
pub mod stream;
pub mod tape;
pub mod tapedrive;
#[cfg(test)]
pub(crate) mod testing;
pub mod track;
pub mod transfer;
pub(crate) mod utils;

pub use config::ReadOptions;
pub use config::WriteOptions;
pub use gateway::Gateway;
pub use tape::ShareInfo;
pub use tape_api::state::Reader;
pub use tape_crypto::{SignatureScheme, Signer, SigningKey};
pub use tape_peer_http::HybridApi;
pub use tape_protocol::api::ReadAuth;
pub use tapedrive::Tapedrive;
