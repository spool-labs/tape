mod vote;

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tape_crypto::hash::sha256_backend;
use tape_node::VERSION;
use tape_node::keygen;
use tape_node::config::node::{NodeConfig, default_config_path};
use tape_node::core::limits::check_fd_limit;
use tape_node::runtime::{build_runtime, init_tracing, run_application};
use tracing::info;

/// glibc keeps freed memory in its arenas, and jemalloc gives it back to the system
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Purge from a background thread, ten seconds after a page goes unused
#[cfg(target_os = "linux")]
#[export_name = "malloc_conf"]
static MALLOC_CONF: &[u8] = b"background_thread:true,dirty_decay_ms:10000\0";

#[derive(Parser)]
#[command(
    name = "tape-node",
    about = "Tapedrive storage node runtime",
    version = VERSION
)]
struct Cli {
    #[arg(short, long, default_value_t = default_config_path().to_string_lossy().into_owned(), global = true)]
    config: String,

    #[arg(long, global = true)]
    rpc_url: Option<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Generate a fresh per-node key bundle (identity, vote, TLS) and a
    /// starter node.yaml. Used by operators and by tape-network.
    Keygen(keygen::KeygenArgs),
    /// Propose and submit manual eviction, standby, or invalidation votes
    Vote(vote::VoteArgs),
    /// Print the boot marker (Cargo version + git sha).
    Version,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match cli.command {
        Some(Command::Keygen(args)) => match keygen::run(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("keygen failed: {error}");
                ExitCode::FAILURE
            }
        },
        Some(Command::Vote(args)) => match vote::run(&cli.config, cli.rpc_url, args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("vote failed: {error}");
                ExitCode::FAILURE
            }
        },
        Some(Command::Version) => {
            println!("{VERSION}");
            ExitCode::SUCCESS
        }
        None => run_node(&cli.config, cli.rpc_url),
    }
}

fn run_node(config_path: &str, rpc_url: Option<String>) -> ExitCode {
    check_fd_limit();

    let mut config = match NodeConfig::from_yaml_file(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("configuration failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    if let Some(rpc_url) = rpc_url {
        config.solana.rpc = vec![rpc_url];
    }

    if let Err(error) = init_tracing(&config.logging) {
        eprintln!("tracing initialization failed: {error}");
        return ExitCode::FAILURE;
    }

    let rpc_display = config.solana.rpc_display();

    // The hashing kernel is picked from what the CPU reports, and a box that
    // falls back to one lane looks identical otherwise. Name it at boot.
    let sha256 = sha256_backend();

    if let Some(host) = &config.network.host {
        info!(
            node_name = %config.node.name,
            listen = %config.http.listen,
            host = %host,
            port = config.network.port,
            rpc = rpc_display,
            boot_marker = VERSION,
            sha256,
            "starting node"
        );
    } else {
        info!(
            node_name = %config.node.name,
            listen = %config.http.listen,
            rpc = rpc_display,
            boot_marker = VERSION,
            sha256,
            "starting node"
        );
    }

    let runtime = match build_runtime() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("runtime build failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run_application(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("application failed: {error}");
            ExitCode::FAILURE
        }
    }
}
