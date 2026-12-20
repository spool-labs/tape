pub mod cassette;
pub mod commands;
pub mod context;
pub mod epoch_clock;
pub mod error;
pub mod funding;
pub mod metrics;
pub mod reader;
pub mod span;
pub mod ui;

// Shared plumbing comes from tape-cli-common. Re-export the modules and
// types the commands/main use so paths stay short and internal modules
// don't need to know about the common crate directly.
pub use tape_cli_common::{cluster, config, keys, output, style};
pub use tape_cli_common::{CliConfig, CliOutput, OutputFormat, emit};

pub use context::Context;
pub use error::{Error, Result};

/// Cargo version plus the runtime source revision stamped by `build.rs`.
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    "+",
    env!("TAPE_BUILD_SHA"),
    env!("TAPE_BUILD_SUFFIX"),
);
