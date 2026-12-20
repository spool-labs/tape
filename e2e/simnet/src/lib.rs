//! Simnet harness scaffold for multi-node Tapedrive e2e tests.
//!
//! This crate intentionally starts as a lightweight skeleton:
//! - network builder + fixture APIs
//! - LiteSVM chain helper utilities
//! - a reel volume per node fixture
//! - runtime lifecycle controls

use std::future::Future;
use std::path::Path;
use std::sync::Once;

use anyhow::{Context, Result};
use tape_core::encoding::TAPENET_PROFILE;
use tempfile::TempDir;

pub mod chain;
pub mod config;
pub mod fixtures;
pub mod gateway;
pub mod log;
pub mod node;
pub mod scenario;
pub mod simnet;
pub mod tls;

pub use chain::ChainFixture;
pub use config::{NodeRuntimeMode, SeededAccount, SimnetConfig};
pub use gateway::TestGateway;
pub use node::TestNode;
pub use scenario::SimnetScenario;
pub use simnet::{SimnetBuilder, SimnetHarness};

pub const SIMNET_TEST_STACK_SIZE: usize = 32 * 1024 * 1024;

/// Target open-file soft limit for in-process multi-node simnet tests.
///
/// A 20-to-40 node simnet opens reel stores, listeners, and full-mesh peer mTLS
/// sockets in one process, which exceeds macOS's default 256-FD soft limit.
const SIMNET_MIN_FDS: u64 = 65_536;

static RAISE_FD_LIMIT: Once = Once::new();

pub(crate) fn ensure_simnet_fd_limit() {
    RAISE_FD_LIMIT.call_once(|| {
        let _ = tape_node::core::limits::raise_fd_limit(SIMNET_MIN_FDS);
    });
}

/// Spools in a group on tapenet's profile, which a simnet runs on unless its
/// builder is given another network
pub const TAPENET_GROUP_SIZE: usize = TAPENET_PROFILE.n() as usize;

/// Directory under the workspace target that holds this run's node volumes
const VOLUME_SUBDIR: &str = "simnet";

/// Environment variable that leaves this run's volumes on disk, off by default
pub const KEEP_VOLUMES_VAR: &str = "SIMNET_KEEP_VOLUMES";

/// Environment variable that turns challenge rounds on for every cluster, off by default
pub const FORCE_CHALLENGE_VAR: &str = "SIMNET_CHALLENGE";

/// Whether this run keeps its volumes rather than deleting them
fn keep_volumes() -> bool {
    env_flag(KEEP_VOLUMES_VAR)
}

/// Whether every cluster of this run starts with challenge rounds on
pub(crate) fn force_challenge() -> bool {
    env_flag(FORCE_CHALLENGE_VAR)
}

fn env_flag(name: &str) -> bool {
    match std::env::var(name) {
        Ok(value) => matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => false,
    }
}

/// A fresh reel volume for one node or gateway, deleted when its owner drops
///
/// Under the workspace target rather than the system temp dir, so a volume left
/// behind by a run that died mid-test is swept by `cargo clean`.
///
/// `SIMNET_KEEP_VOLUMES=1` keeps every volume instead, which is the only way to
/// open what a node wrote after the test that wrote it has finished.
pub(crate) fn node_volume(label: &str) -> Result<TempDir> {
    let workspace = ChainFixture::workspace_root_from_manifest(Path::new(env!(
        "CARGO_MANIFEST_DIR"
    )))?;
    let parent = workspace.join("target").join(VOLUME_SUBDIR);
    std::fs::create_dir_all(&parent)
        .with_context(|| format!("create {}", parent.display()))?;

    let keep = keep_volumes();
    let prefix = format!("{label}-");
    let volume = tempfile::Builder::new()
        .prefix(&prefix)
        .disable_cleanup(keep)
        .tempdir_in(&parent)
        .with_context(|| format!("node volume under {}", parent.display()))?;

    // Said when the volume is made rather than when it survives, so the path is
    // on record even for a run that aborts before anything drops.
    if keep {
        println!("simnet volume kept: {}", volume.path().display());
    }

    Ok(volume)
}

pub fn run_simnet_test<T, F>(test: T)
where
    T: FnOnce() -> F + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    ensure_simnet_fd_limit();

    let thread = std::thread::Builder::new()
        .name("simnet-test".into())
        .stack_size(SIMNET_TEST_STACK_SIZE)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .thread_stack_size(SIMNET_TEST_STACK_SIZE)
                .enable_all()
                .build()
                .expect("build simnet test runtime")
                .block_on(test())
        })
        .expect("spawn simnet test thread");

    thread.join().expect("simnet test thread joins");
}
