use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tape_node::VERSION;
use tape_node::config::node::{default_config_path, NodeConfig};
use tape_node::core::limits::check_fd_limit;
use tape_node::runtime::{build_runtime, init_tracing};
use tracing::info;

#[derive(Parser)]
#[command(
    name = "tape-gateway",
    about = "Tapedrive gateway runtime",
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
    /// Print the boot marker (Cargo version + git sha).
    Version,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match cli.command {
        Some(Command::Version) => {
            println!("{VERSION}");
            ExitCode::SUCCESS
        }
        None => run_gateway(&cli.config, cli.rpc_url),
    }
}

fn run_gateway(config_path: &str, rpc_url: Option<String>) -> ExitCode {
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

    info!(
        node_name = %config.node.name,
        rpc = rpc_display,
        boot_marker = VERSION,
        "starting gateway"
    );

    let runtime = match build_runtime() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("runtime build failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(tape_gateway::runtime::run_application(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("application failed: {error}");
            ExitCode::FAILURE
        }
    }
}
