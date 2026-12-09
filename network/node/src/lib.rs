/// Identifies this build in logs, `tape-node version`, and stats endpoints.
/// Built from the Cargo version plus a short git sha stamped at compile time
/// by `build.rs` (`-dirty` if the working tree had uncommitted changes).
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    "+",
    env!("TAPE_BUILD_SHA"),
    env!("TAPE_BUILD_SUFFIX"),
);

pub mod chain;
pub mod config;
pub mod context;
pub mod core;
pub mod features;
pub mod keygen;
#[cfg(feature = "metrics")]
pub mod observe;
pub mod runtime;
pub mod supervisor;

#[cfg(test)]
pub mod harness;
