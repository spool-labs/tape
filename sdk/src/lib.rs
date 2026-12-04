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

pub use gateway::Gateway;
pub use tape::ShareInfo;
pub use tape_api::state::ReaderKey;
pub use tape_protocol::api::ReadAuth;
pub use tape_peer_http::HybridApi;
pub use tapedrive::Tapedrive;
pub use config::ReadOptions;
pub use config::WriteOptions;
