//! `tape-ctl` — Tapedrive operator CLI and reusable operator library.
//!
//! Covers key generation and inspection, node lifecycle and configuration,
//! all 12 epoch preference votes, per-node blacklists, BFT governance
//! proposals/votes, and walletless read-only cluster/node status views.

pub mod blacklist;
pub mod context;
pub mod error;
pub mod keygen;
pub mod node;
pub mod node_config;
pub mod status;
pub mod tx_classify;
pub mod vote;

pub use context::Context;
pub use error::{Error, Result, as_tape_error, is_already_initialized_runtime};
pub use node_config::NodeConfig;

/// Package version paired with the build source revision.
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    "+",
    env!("TAPE_BUILD_SHA"),
    env!("TAPE_BUILD_SUFFIX"),
);
