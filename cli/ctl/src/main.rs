use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::{ArgMatches, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use ratatui::text::Text;
use serde::Serialize;
use tape_api::program::tapedrive::node_pda;
use tape_cli_common::ui::console::Console;
use tape_cli_common::ui::format::group_amount;
use tape_cli_common::ui::receipt::{Receipt, Row};
use tape_cli_common::ui::styled::Styled;
use tape_cli_common::ui::theme::Theme;
use tape_cli_common::{
    CliConfig, CliOutput, ErrorReportContext, GlobalArgs, OutputFormat, cluster, load_signing_key,
    report_failure,
};
use tape_core::system::{NodeKind, NodePreferences};
use tape_core::types::coin::{Coin, CoinError, TAPE};
use tape_core::types::{BasisPoints, EpochDuration, StorageUnits};
use tape_crypto::Address;
use tape_ctl::blacklist::{self, BlacklistOutput, BlacklistTargetKind};
use tape_ctl::keygen::{self, KeygenArgs};
use tape_ctl::node::{self, GenesisPreset, PreferencePatch, RegisterParams};
use tape_ctl::node_config::{NodeConfig, default_node_config_path};
use tape_ctl::status;
use tape_ctl::vote::{self, VoteAction, VoteArgs};
use tape_ctl::{Context, Error, Result};
use tokio::signal::ctrl_c;
use tracing_subscriber::EnvFilter;

/// The exit code of a command stopped by Ctrl-C, as a shell reports one.
const INTERRUPTED: u8 = 130;

#[derive(Debug, Parser)]
#[command(name = "tape-ctl", about = "Tapedrive operator CLI", version = tape_ctl::VERSION)]
struct Cli {
    #[command(flatten)]
    globals: GlobalArgs,

    /// Path to a node.yaml file (defaults to ~/.tape/node.yaml when a command
    /// needs node keypaths or local HTTP URL and no explicit flag is passed).
    #[arg(long = "node-config", global = true, env = "TAPE_NODE_CONFIG")]
    node_config: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate identity, vote, and Ed25519 TLS keypairs plus starter node.yaml.
    Keygen(KeygenArgs),

    /// Inspect a signing key JSON file and print its address and signature scheme.
    KeyInfo {
        /// Path to the JSON keypair file.
        path: PathBuf,
    },

    /// Node lifecycle, identity, metadata, preferences, and status operations.
    Node {
        #[command(subcommand)]
        op: NodeOp,
    },

    /// Manage a node's on-chain content blacklist tape.
    Blacklist {
        #[command(subcommand)]
        op: BlacklistOp,
    },

    /// Propose and cast direct on-chain BFT governance votes (evict, standby, invalidate).
    Vote(VoteArgs),

    /// Print a cluster-wide snapshot (epoch, phase, groups, quorum, active preferences).
    #[command(alias = "stats")]
    Cluster,
}

#[derive(Debug, Subcommand)]
enum NodeOp {
    /// Register a storage node or gateway on-chain.
    Register {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Hot voting keypair path (falls back to node.yaml).
        #[arg(long = "vote", alias = "vote-keypair")]
        vote: Option<PathBuf>,

        /// Ed25519 TLS keypair path (falls back to node.yaml).
        #[arg(long)]
        tls: Option<PathBuf>,

        /// Advertised network address as `HOST:PORT` (falls back to node.yaml network.host:port).
        #[arg(long)]
        address: Option<String>,

        /// Pool commission rate in basis points (0..=10000; falls back to node.yaml or 0).
        #[arg(long)]
        commission_bp: Option<u16>,

        /// On-chain display name (max 32 bytes; falls back to node.yaml or "tape-node").
        #[arg(long)]
        name: Option<String>,

        /// Initial voting preference preset.
        #[arg(long, value_enum, default_value = "mainnet")]
        preset: GenesisPreset,

        /// Register as a read gateway instead of a storage node.
        #[arg(long)]
        gateway: bool,
    },

    /// Join the next epoch's committee as a registered storage node.
    JoinCommittee {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,
    },

    /// Advance a node's staking pool to the current epoch (permissionless).
    AdvancePool {
        /// Node identity keypair path (funds the tx and derives the Node PDA unless --node is set).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Target Node PDA address. When passed without --identity, uses the global -k/--keypair payer.
        #[arg(long)]
        node: Option<Address>,
    },

    /// Claim accrued pool commission into the authority's TAPE ATA.
    ClaimCommission {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,
    },

    /// Rotate the node's controlling authority (`node.authority`).
    SetAuthority {
        /// Current node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed if authority was previously rotated).
        #[arg(long)]
        node: Option<Address>,

        /// New authority address (base58).
        #[arg(long)]
        new_authority: Address,
    },

    /// Update the node's hot voting authority (`vote_authority`).
    SetVoteAuthority {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        #[command(flatten)]
        target: VoteAuthorityTarget,
    },

    /// Update the node's on-chain display name (max 32 bytes).
    SetName {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        /// New display name.
        #[arg(long)]
        name: String,
    },

    /// Update the node's advertised network address (`HOST:PORT`).
    SetAddress {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        /// New network address as `HOST:PORT`.
        #[arg(long)]
        address: String,
    },

    /// Update the node's on-chain Ed25519 TLS public key (`network_tls`).
    SetTls {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        #[command(flatten)]
        target: TlsTarget,
    },

    /// Schedule a new pool commission rate (activates two epochs ahead).
    SetCommission {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        /// Commission rate in basis points (10000 = 100%).
        #[arg(long)]
        bps: u64,
    },

    /// Patch one or more of the node's 12 future-epoch preference votes.
    ///
    /// Without `--preset`, only the flags you specify are submitted on-chain
    /// (untouched preferences are never clobbered). With `--preset`, all 12
    /// preferences are set from that preset plus any explicit overrides.
    Preferences {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        /// Optional base preset; when set, replaces all 12 preferences with preset + overrides.
        #[arg(long, value_enum)]
        preset: Option<GenesisPreset>,

        /// Preferred storage price in TAPE, e.g. `954` or `1.25`.
        #[arg(long)]
        storage_price: Option<String>,

        /// Preferred minimum staked Node balance for read access in TAPE, e.g. `100`.
        #[arg(long)]
        access_threshold: Option<String>,

        /// Preferred storage payment burn rate in basis points.
        #[arg(long)]
        burn_fee_bps: Option<u64>,

        /// Preferred subsidy decay rate in basis points per epoch.
        #[arg(long)]
        subsidy_decay_bps: Option<u64>,

        /// Preferred total archive size in bytes.
        #[arg(long)]
        network_capacity_bytes: Option<u64>,

        /// Preferred committee size.
        #[arg(long)]
        committee_size: Option<u64>,

        /// Preferred number of spool groups per epoch.
        #[arg(long)]
        spool_groups: Option<u64>,

        /// Preferred epoch duration in seconds.
        #[arg(long)]
        epoch_duration: Option<u64>,

        /// Preferred largest spool size in bytes (0 = no preference).
        #[arg(long)]
        spool_size_bytes: Option<u64>,

        /// Preferred longest reservation in epochs from the current one.
        #[arg(long)]
        max_reservation_epochs: Option<u64>,

        /// Preferred number of slots between challenge rounds.
        #[arg(long)]
        challenge_cadence: Option<u64>,

        /// Preferred leader turn window in Solana slots.
        #[arg(long)]
        leader_window_slots: Option<u64>,
    },

    /// Show one node's on-chain record, authority/vote SOL balances, and optional live /v1/stats.
    Show {
        /// Node authority address (base58).
        #[arg(long)]
        authority: Option<Address>,

        /// Explicit Node PDA address (base58).
        #[arg(long)]
        node: Option<Address>,

        /// Node identity keypair path (derives authority address).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Fetch live runtime stats from this node HTTP base URL (e.g. http://127.0.0.1:3420).
        #[arg(long)]
        node_url: Option<String>,

        /// Fetch live runtime stats from the local HTTP URL configured in `--node-config`.
        #[arg(long)]
        local_stats: bool,
    },

    /// List registered nodes discovered by replaying snapshots and recent blocks.
    List,
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false)]
struct VoteAuthorityTarget {
    /// New vote authority address (base58).
    #[arg(long)]
    vote_authority: Option<Address>,

    /// Path to the new vote keypair JSON file (extracts its address).
    #[arg(long = "vote", alias = "vote-keypair")]
    vote_keypair: Option<PathBuf>,
}

#[derive(Debug, Args)]
#[group(required = false, multiple = false)]
struct TlsTarget {
    /// Path to an Ed25519 TLS keypair JSON file (extracts its public key).
    #[arg(long)]
    tls: Option<PathBuf>,

    /// Ed25519 TLS public key as base58 or 64-character hex.
    #[arg(long)]
    tls_pubkey: Option<String>,
}

#[derive(Debug, Subcommand)]
enum BlacklistOp {
    /// Append a track or tape address to the node's on-chain blacklist tape.
    Add {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        /// Kind of target to blacklist (`track` or `tape`).
        #[arg(long, value_enum)]
        kind: BlacklistTargetKind,

        /// Target track or tape address (base58).
        #[arg(long)]
        target: Address,
    },

    /// Remove an entry from the node's on-chain blacklist tape using its Merkle proof.
    Remove {
        /// Node identity keypair path (falls back to node.yaml).
        #[arg(long)]
        identity: Option<PathBuf>,

        /// Explicit Node PDA (only needed after authority rotation).
        #[arg(long)]
        node: Option<Address>,

        #[command(flatten)]
        source: BlacklistRemoveSource,

        /// Node HTTP base URL for fetching track proofs (defaults to local http.listen).
        #[arg(long)]
        node_url: Option<String>,
    },
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false)]
struct BlacklistRemoveSource {
    /// Blacklist entry track address (base58); fetches proof from node HTTP API.
    #[arg(long)]
    track: Option<Address>,

    /// Path to a binary file containing a `PackedTrackProof`.
    #[arg(long)]
    proof_file: Option<PathBuf>,
}

/// Structured receipt for operator mutations that emit `{"ok": true, "message": ...}`
/// in JSON mode and a clean `✓` receipt block on live terminals.
#[derive(Serialize)]
struct ActionReceipt {
    ok: bool,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    explorer: Option<String>,
    #[serde(skip_serializing)]
    headline: String,
    #[serde(skip_serializing)]
    facts: Vec<String>,
    #[serde(skip_serializing)]
    rows: Vec<(String, String)>,
}

impl ActionReceipt {
    fn new(message: impl Into<String>, headline: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
            explorer: None,
            headline: headline.into(),
            facts: Vec::new(),
            rows: Vec::new(),
        }
    }

    fn with_fact(mut self, fact: impl Into<String>) -> Self {
        self.facts.push(fact.into());
        self
    }

    fn with_row(mut self, label: impl Into<String>, value: impl Into<String>) -> Self {
        self.rows.push((label.into(), value.into()));
        self
    }

    fn with_explorer(mut self, explorer: Option<String>) -> Self {
        self.explorer = explorer;
        self
    }
}

impl CliOutput for ActionReceipt {
    fn print_text(&self) {
        println!("{}", self.message);
        if let Some(url) = &self.explorer {
            println!("explorer: {url}");
        }
    }
}

impl Styled for ActionReceipt {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows: Vec<Row> = self
            .rows
            .iter()
            .map(|(label, value)| Row::text(label, value))
            .collect();
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        Receipt {
            headline: self.headline.clone(),
            facts: self.facts.clone(),
            rows,
        }
        .to_text(theme)
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let matches = Cli::command().get_matches();
    let name = command_name(&matches);
    let cli = match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(error) => error.exit(),
    };

    // JSON and debug logs are read by tools and by eye in full, so both run plain.
    let is_plain =
        cli.globals.is_plain || cli.globals.verbose || cli.globals.output == OutputFormat::Json;
    let console = Console::detect(is_plain);

    let default_filter = if cli.globals.verbose { "debug" } else { "error" };
    let _ = tracing_subscriber::fmt()
        .with_writer(console.logs())
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(default_filter)),
        )
        .try_init();

    // Honor `plain: true` from cli-config.yaml for both offline/online runs and failure reports.
    let config_path = cli
        .globals
        .config
        .clone()
        .unwrap_or_else(tape_cli_common::config::default_config_path);
    let console = match CliConfig::load(&config_path) {
        Ok(cfg) if cfg.is_plain => console.plain(),
        _ => console,
    };

    let verbose = cli.globals.verbose;
    let mut rpc_endpoints = cli
        .globals
        .rpc_url
        .as_deref()
        .map(cluster::user_endpoints)
        .unwrap_or_default();

    let started = Instant::now();
    let result = {
        let command = Box::pin(run(cli, console.clone(), &mut rpc_endpoints));
        tokio::select! {
            // Safe: a dropped command drops its live region, which hands the cursor back.
            result = command => Some(result),
            // Safe: ctrl_c holds nothing between polls.
            _ = ctrl_c() => None,
        }
    };
    let Some(result) = result else {
        return ExitCode::from(INTERRUPTED);
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let report_ctx = ErrorReportContext {
                rpc_endpoints: &rpc_endpoints,
                gateway_url: None,
                verbose,
            };
            report_failure(&console, &name, started.elapsed(), &error, &report_ctx);
            ExitCode::FAILURE
        }
    }
}

/// The command as the user typed it, such as `cluster`, `node show`, or `vote cast evict`.
fn command_name(matches: &ArgMatches) -> String {
    let mut parts = Vec::new();
    let mut current = matches;
    while let Some((name, inner)) = current.subcommand() {
        parts.push(name);
        current = inner;
    }
    parts.join(" ")
}

/// What a command's wait line says. Offline commands return `None`.
fn wait_text(command: &Command) -> Option<&'static str> {
    match command {
        Command::Keygen(_) | Command::KeyInfo { .. } => None,
        Command::Cluster => Some("reading cluster status"),
        Command::Node { op } => Some(match op {
            NodeOp::Register { gateway: true, .. } => "registering gateway",
            NodeOp::Register { gateway: false, .. } => "registering node",
            NodeOp::JoinCommittee { .. } => "joining committee",
            NodeOp::AdvancePool { .. } => "advancing pool",
            NodeOp::ClaimCommission { .. } => "claiming commission",
            NodeOp::SetAuthority { .. } => "updating node authority",
            NodeOp::SetVoteAuthority { .. } => "updating vote authority",
            NodeOp::SetName { .. } => "updating node name",
            NodeOp::SetAddress { .. } => "updating network address",
            NodeOp::SetTls { .. } => "updating TLS key",
            NodeOp::SetCommission { .. } => "scheduling commission rate",
            NodeOp::Preferences { .. } => "updating node preferences",
            NodeOp::Show { .. } => "reading node status",
            NodeOp::List => "listing cluster nodes",
        }),
        Command::Blacklist { op } => Some(match op {
            BlacklistOp::Add { .. } => "adding blacklist entry",
            BlacklistOp::Remove { .. } => "removing blacklist entry",
        }),
        Command::Vote(args) => Some(match args.action {
            VoteAction::Propose { .. } => "submitting proposal",
            VoteAction::Cast { .. } => "casting governance vote",
        }),
    }
}

async fn waiting<Work: Future>(console: &Console, wait: Option<&str>, work: Work) -> Work::Output {
    match wait {
        Some(text) => console.waiting(text, work).await,
        None => work.await,
    }
}

async fn run(cli: Cli, console: Console, rpc_endpoints: &mut Vec<String>) -> Result<()> {
    let Cli {
        globals,
        node_config: node_config_path,
        command,
    } = cli;

    // Local-only commands never require RPC or wallet initialization.
    match command {
        Command::Keygen(args) => {
            let out = keygen::run_output(&args)?;
            show_with_console(&out, &console, globals.output)
        }
        Command::KeyInfo { path } => {
            let out = keygen::inspect_key(&path)?;
            show_with_console(&out, &console, globals.output)
        }
        command => {
            let wait = wait_text(&command);
            let explicit_node_config = match &node_config_path {
                Some(path) => Some(NodeConfig::from_yaml_file(path)?),
                None => None,
            };

            let ctx = Context::from_global_args_with_console(
                globals.rpc_url,
                globals.keypair,
                globals.config,
                explicit_node_config.as_ref(),
                globals.output,
                console,
            )?;
            *rpc_endpoints = ctx.rpc_endpoints.clone();

            dispatch(&ctx, explicit_node_config.as_ref(), wait, command).await
        }
    }
}

async fn dispatch(
    ctx: &Context,
    explicit_node_config: Option<&NodeConfig>,
    wait: Option<&str>,
    command: Command,
) -> Result<()> {
    match command {
        Command::Keygen(_) | Command::KeyInfo { .. } => unreachable!("handled before context init"),
        Command::Cluster => {
            let out = waiting(&ctx.console, wait, status::cluster(ctx)).await?;
            show_output(&out, ctx)
        }
        Command::Node { op } => run_node(ctx, explicit_node_config, wait, op).await,
        Command::Blacklist { op } => run_blacklist(ctx, explicit_node_config, wait, op).await,
        Command::Vote(args) => run_vote(ctx, explicit_node_config, wait, args).await,
    }
}

async fn run_node(
    ctx: &Context,
    explicit_node_config: Option<&NodeConfig>,
    wait: Option<&str>,
    op: NodeOp,
) -> Result<()> {
    match op {
        NodeOp::Register {
            identity,
            vote,
            tls,
            address,
            commission_bp,
            name,
            preset,
            gateway,
        } => {
            let need_nc = identity.is_none()
                || vote.is_none()
                || tls.is_none()
                || address.is_none()
                || commission_bp.is_none()
                || name.is_none();
            let loaded_nc = load_node_config_if_needed(explicit_node_config, need_nc)?;
            let nc = loaded_nc.as_deref();

            let identity_path = resolve_path(
                identity,
                nc.map(|c| c.node.node_keypair.as_path()),
                "--identity",
            )?;
            let vote_path = resolve_path(
                vote,
                nc.map(|c| c.node.vote_keypair.as_path()),
                "--vote",
            )?;
            let tls_path = resolve_path(
                tls,
                nc.map(|c| c.https.identity_keypair.as_path()),
                "--tls",
            )?;
            let address = address
                .or_else(|| nc.and_then(NodeConfig::advertised_address))
                .ok_or_else(|| {
                    Error::Invalid(
                        "missing --address (and network.host is not set in node.yaml)".into(),
                    )
                })?;
            let commission_bp = match commission_bp {
                Some(bp) => bp,
                None => nc
                    .map(|c| {
                        u16::try_from(c.node.commission.0).map_err(|_| {
                            Error::Invalid(format!(
                                "node.commission {} exceeds u16::MAX",
                                c.node.commission.0
                            ))
                        })
                    })
                    .transpose()?
                    .unwrap_or(0),
            };
            let name = name
                .or_else(|| nc.map(|c| c.node.name.clone()))
                .unwrap_or_else(|| "tape-node".to_string());

            let kind = if gateway {
                NodeKind::Gateway
            } else {
                NodeKind::Storage
            };

            let name_for_reg = name.clone();
            let addr_for_reg = address.clone();
            let id_for_reg = identity_path.clone();
            waiting(&ctx.console, wait, async {
                let config = preset.resolve_config(ctx).await?;
                node::register_with_config(
                    ctx,
                    RegisterParams {
                        kind,
                        name: name_for_reg,
                        identity_path: id_for_reg,
                        vote_path,
                        tls_path,
                        address: addr_for_reg,
                        commission_bp,
                    },
                    &config,
                )
                .await
            })
            .await?;

            let node_address = resolve_node_address(&identity_path, None)?;
            let kind_label = if gateway { "gateway" } else { "storage node" };
            let mut receipt = ActionReceipt::new(
                format!("registered {kind_label} {name} at {address}"),
                format!("{kind_label} registered"),
            )
            .with_fact(name)
            .with_row("address", address);
            if !gateway {
                receipt = receipt.with_row("commission", format!("{commission_bp} bps"));
            }
            let receipt =
                receipt.with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::JoinCommittee { identity, node } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            waiting(
                &ctx.console,
                wait,
                node::join_committee_for_node(ctx, &identity_path, node),
            )
            .await?;
            let receipt = ActionReceipt::new("join_committee submitted", "joined committee")
                .with_row("node", node_address.to_string())
                .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::AdvancePool { identity, node } => {
            let node_address = match (identity, node) {
                (Some(id_path), Some(node_addr)) => {
                    let signer = load_signing_key(&tape_cli_common::config::expand(&id_path))?;
                    waiting(
                        &ctx.console,
                        wait,
                        node::advance_pool_for_node(ctx, &signer, node_addr),
                    )
                    .await?;
                    node_addr
                }
                (Some(id_path), None) => {
                    let expanded = tape_cli_common::config::expand(&id_path);
                    let node_addr = resolve_node_address(&expanded, None)?;
                    waiting(&ctx.console, wait, node::advance_pool(ctx, &expanded)).await?;
                    node_addr
                }
                (None, Some(node_addr)) => {
                    // Permissionless advance: prefer explicit --node-config identity if
                    // passed, otherwise fall back to the global payer (-k / default).
                    if let Some(nc) = explicit_node_config {
                        let signer = nc.load_identity_key()?;
                        waiting(
                            &ctx.console,
                            wait,
                            node::advance_pool_for_node(ctx, &signer, node_addr),
                        )
                        .await?;
                    } else {
                        let payer = ctx.payer()?;
                        waiting(
                            &ctx.console,
                            wait,
                            node::advance_pool_for_node(ctx, payer, node_addr),
                        )
                        .await?;
                    }
                    node_addr
                }
                (None, None) => {
                    let identity_path = resolve_identity_path(None, explicit_node_config)?;
                    let node_addr = resolve_node_address(&identity_path, None)?;
                    waiting(&ctx.console, wait, node::advance_pool(ctx, &identity_path)).await?;
                    node_addr
                }
            };
            let receipt = ActionReceipt::new("advance_pool submitted", "pool advanced")
                .with_row("node", node_address.to_string())
                .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::ClaimCommission { identity, node } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let claimed = waiting(
                &ctx.console,
                wait,
                node::claim_commission_for_node(ctx, &identity_path, node),
            )
            .await?;
            let amount = TAPE(claimed).as_string();
            let receipt = ActionReceipt::new(
                format!("claimed {amount} TAPE commission"),
                "commission claimed",
            )
            .with_fact(format!("{} TAPE", group_amount(&amount)))
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetAuthority {
            identity,
            node,
            new_authority,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            waiting(
                &ctx.console,
                wait,
                node::set_authority_for_node(ctx, &identity_path, node, new_authority),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("authority rotated to {new_authority}"),
                "authority rotated",
            )
            .with_row("authority", new_authority.to_string())
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetVoteAuthority {
            identity,
            node,
            target,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let vote_authority = match (target.vote_authority, target.vote_keypair) {
                (Some(addr), None) => addr,
                (None, Some(path)) => {
                    let key = load_signing_key(&tape_cli_common::config::expand(&path))?;
                    key.address()
                }
                _ => unreachable!("clap enforces exactly one of --vote-authority or --vote"),
            };
            waiting(
                &ctx.console,
                wait,
                node::set_vote_authority_for_node(ctx, &identity_path, node, vote_authority),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("vote_authority updated to {vote_authority}"),
                "vote authority updated",
            )
            .with_row("vote authority", vote_authority.to_string())
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetName {
            identity,
            node,
            name,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            waiting(
                &ctx.console,
                wait,
                node::set_name_for_node(ctx, &identity_path, node, &name),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("name updated to {name}"),
                "node name updated",
            )
            .with_row("name", name)
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetAddress {
            identity,
            node,
            address,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            waiting(
                &ctx.console,
                wait,
                node::set_address_for_node(ctx, &identity_path, node, &address),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("network_address updated to {address}"),
                "network address updated",
            )
            .with_row("address", address)
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetTls {
            identity,
            node,
            target,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let tls_pubkey = match (target.tls, target.tls_pubkey) {
                (Some(path), None) => node::load_tls_pubkey(&path)?,
                (None, Some(raw)) => node::parse_tls_pubkey(&raw)?,
                (None, None) => {
                    let loaded = load_node_config_if_needed(explicit_node_config, true)?;
                    let nc = loaded.as_deref().ok_or_else(|| {
                        Error::Invalid(
                            "specify --tls <KEYPAIR_PATH>, --tls-pubkey <BASE58|HEX>, or --node-config".into(),
                        )
                    })?;
                    node::load_tls_pubkey(&nc.https.identity_keypair)?
                }
                (Some(_), Some(_)) => unreachable!("clap group prevents both"),
            };
            waiting(
                &ctx.console,
                wait,
                node::set_tls_for_node(ctx, &identity_path, node, tls_pubkey),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("network_tls updated to {tls_pubkey}"),
                "TLS key updated",
            )
            .with_row("tls", tls_pubkey.to_string())
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::SetCommission {
            identity,
            node,
            bps,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            waiting(
                &ctx.console,
                wait,
                node::set_commission_for_node(ctx, &identity_path, node, BasisPoints(bps)),
            )
            .await?;
            let receipt = ActionReceipt::new(
                format!("commission rate {bps} bps scheduled (+2 epochs)"),
                "commission rate scheduled",
            )
            .with_fact("+2 epochs")
            .with_row("rate", format!("{bps} bps"))
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&receipt, ctx)
        }

        NodeOp::Preferences {
            identity,
            node,
            preset,
            storage_price,
            access_threshold,
            burn_fee_bps,
            subsidy_decay_bps,
            network_capacity_bytes,
            committee_size,
            spool_groups,
            epoch_duration,
            spool_size_bytes,
            max_reservation_epochs,
            challenge_cadence,
            leader_window_slots,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let patch = build_preference_patch(
                storage_price.as_deref(),
                access_threshold.as_deref(),
                burn_fee_bps,
                subsidy_decay_bps,
                network_capacity_bytes,
                committee_size,
                spool_groups,
                epoch_duration,
                spool_size_bytes,
                max_reservation_epochs,
                challenge_cadence,
                leader_window_slots,
            )?;

            let explorer = ctx.explorer_account_url(&node_address.to_string());
            if let Some(preset) = preset {
                waiting(&ctx.console, wait, async {
                    let config = preset.resolve_config(ctx).await?;
                    let prefs = patch.apply_to(NodePreferences::from(&config));
                    node::set_preferences_for_node(ctx, &identity_path, node, prefs).await
                })
                .await?;
                let receipt = ActionReceipt::new(
                    "all 12 node preferences updated from preset",
                    "preferences updated",
                )
                .with_fact("all 12 from preset")
                .with_explorer(explorer);
                show_output(&receipt, ctx)
            } else {
                let updated = waiting(
                    &ctx.console,
                    wait,
                    node::apply_preference_patch_for_node(ctx, &identity_path, node, &patch),
                )
                .await?;
                let receipt = ActionReceipt::new(
                    format!(
                        "updated {updated} node preference{}",
                        if updated == 1 { "" } else { "s" }
                    ),
                    "preferences updated",
                )
                .with_fact(format!("{updated} updated"))
                .with_explorer(explorer);
                show_output(&receipt, ctx)
            }
        }

        NodeOp::Show {
            authority,
            node,
            identity,
            node_url,
            local_stats,
        } => {
            let need_nc =
                (authority.is_none() && node.is_none() && identity.is_none()) || local_stats;
            let loaded_nc = load_node_config_if_needed(explicit_node_config, need_nc)?;
            let nc = loaded_nc.as_deref();

            let resolved_url = match node_url {
                Some(url) => Some(url),
                None if local_stats => Some(
                    nc.map(NodeConfig::local_http_url)
                        .unwrap_or_else(|| "http://127.0.0.1:3420".to_string()),
                ),
                None => None,
            };

            let out = if let Some(node_addr) = node {
                waiting(
                    &ctx.console,
                    wait,
                    status::show_node_by_address(ctx, &node_addr, resolved_url.as_deref()),
                )
                .await?
            } else {
                let auth = match (authority, identity) {
                    (Some(addr), _) => addr,
                    (None, Some(id_path)) => {
                        let key = load_signing_key(&tape_cli_common::config::expand(&id_path))?;
                        key.address()
                    }
                    (None, None) => {
                        let nc = nc.ok_or_else(|| {
                            Error::Invalid(
                                "specify --authority, --node, --identity, or --node-config".into(),
                            )
                        })?;
                        nc.load_identity_key()?.address()
                    }
                };
                waiting(
                    &ctx.console,
                    wait,
                    status::show_node(ctx, &auth, resolved_url.as_deref()),
                )
                .await?
            };

            show_output(&out, ctx)
        }

        NodeOp::List => {
            let out = waiting(&ctx.console, wait, status::list_nodes(ctx)).await?;
            show_output(&out, ctx)
        }
    }
}

async fn run_blacklist(
    ctx: &Context,
    explicit_node_config: Option<&NodeConfig>,
    wait: Option<&str>,
    op: BlacklistOp,
) -> Result<()> {
    match op {
        BlacklistOp::Add {
            identity,
            node,
            kind,
            target,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let entry = kind.into_entry(target);
            let txid = waiting(
                &ctx.console,
                wait,
                blacklist::add(ctx, &identity_path, node, entry),
            )
            .await?;
            let out = BlacklistOutput::added(node_address, kind, target, txid)
                .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&out, ctx)
        }
        BlacklistOp::Remove {
            identity,
            node,
            source,
            node_url,
        } => {
            let identity_path = resolve_identity_path(identity, explicit_node_config)?;
            let node_address = resolve_node_address(&identity_path, node)?;
            let out = if let Some(proof_file) = source.proof_file {
                let txid = waiting(
                    &ctx.console,
                    wait,
                    blacklist::remove_from_proof_file(ctx, &identity_path, node, &proof_file),
                )
                .await?;
                BlacklistOutput::removed_proof(node_address, &proof_file, txid)
            } else {
                let track = source
                    .track
                    .expect("clap enforces --track or --proof-file");
                let loaded_nc =
                    load_node_config_if_needed(explicit_node_config, node_url.is_none())?;
                let resolved_url = vote::resolve_node_url(loaded_nc.as_deref(), node_url.as_deref());
                let txid = waiting(
                    &ctx.console,
                    wait,
                    blacklist::remove_by_track(ctx, &identity_path, node, track, &resolved_url),
                )
                .await?;
                BlacklistOutput::removed_track(node_address, track, txid)
            }
            .with_explorer(ctx.explorer_account_url(&node_address.to_string()));
            show_output(&out, ctx)
        }
    }
}

async fn run_vote(
    ctx: &Context,
    explicit_node_config: Option<&NodeConfig>,
    wait: Option<&str>,
    args: VoteArgs,
) -> Result<()> {
    match args.action {
        VoteAction::Propose { target } => {
            let need_nc = args.identity.is_none()
                || matches!(
                    &target,
                    vote::ProposeCommand::Invalidate {
                        target: t,
                        node_url: None,
                    } if t.track.is_some()
                );
            let loaded_nc = load_node_config_if_needed(explicit_node_config, need_nc)?;
            let nc = loaded_nc.as_deref();
            let identity = vote::load_key_opt(
                args.identity.as_deref(),
                nc.map(|c| c.node.node_keypair.as_path()),
            )?;
            let out = waiting(
                &ctx.console,
                wait,
                vote::run_propose_command(&ctx.rpc, &identity, nc, target),
            )
            .await?;
            show_output(&out, ctx)
        }
        VoteAction::Cast { target } => {
            let need_nc = args.vote_keypair.is_none()
                || (args.node_pda.is_none() && args.identity.is_none())
                || matches!(
                    &target,
                    vote::VoteCommand::Invalidate {
                        target: t,
                        node_url: None,
                    } if t.track.is_some()
                );
            let loaded_nc = load_node_config_if_needed(explicit_node_config, need_nc)?;
            let nc = loaded_nc.as_deref();

            let vote_key = vote::load_key_opt(
                args.vote_keypair.as_deref(),
                nc.map(|c| c.node.vote_keypair.as_path()),
            )?;
            let node_address = vote::resolve_node_pda(
                args.node_pda,
                args.identity.as_deref(),
                nc.map(|c| c.node.node_keypair.as_path()),
            )?;
            let out = waiting(
                &ctx.console,
                wait,
                vote::run_cast_command(&ctx.rpc, node_address, &vote_key, nc, target),
            )
            .await?;
            show_output(&out, ctx)
        }
    }
}

fn parse_tape_flag(flag: &str, raw: &str) -> Result<Coin<TAPE>> {
    TAPE::parse(raw).map_err(|err| {
        let reason = match err {
            CoinError::InvalidFormat => {
                "expected a non-negative decimal amount such as `954` or `1.25`".to_string()
            }
            CoinError::Overflow => "amount overflows maximum TAPE value".to_string(),
            CoinError::DivisionByZero => "division by zero".to_string(),
            CoinError::Int(e) => format!("invalid integer part: {e}"),
        };
        Error::Invalid(format!("invalid {flag} `{raw}`: {reason}"))
    })
}

#[allow(clippy::too_many_arguments)]
fn build_preference_patch(
    storage_price: Option<&str>,
    access_threshold: Option<&str>,
    burn_fee_bps: Option<u64>,
    subsidy_decay_bps: Option<u64>,
    network_capacity_bytes: Option<u64>,
    committee_size: Option<u64>,
    spool_groups: Option<u64>,
    epoch_duration: Option<u64>,
    spool_size_bytes: Option<u64>,
    max_reservation_epochs: Option<u64>,
    challenge_cadence: Option<u64>,
    leader_window_slots: Option<u64>,
) -> Result<PreferencePatch> {
    let storage_price = storage_price
        .map(|s| parse_tape_flag("--storage-price", s))
        .transpose()?;
    let access_threshold = access_threshold
        .map(|s| parse_tape_flag("--access-threshold", s))
        .transpose()?;

    Ok(PreferencePatch {
        storage_price,
        access_threshold,
        burn_fee_bps: burn_fee_bps.map(BasisPoints),
        subsidy_decay_bps: subsidy_decay_bps.map(BasisPoints),
        network_capacity_bytes: network_capacity_bytes.map(StorageUnits::from_bytes),
        committee_size,
        spool_groups,
        epoch_duration: epoch_duration.map(EpochDuration),
        spool_size_bytes: spool_size_bytes.map(StorageUnits::from_bytes),
        max_reservation_epochs,
        challenge_cadence,
        leader_window_slots,
    })
}

enum LoadedNodeConfig<'a> {
    Borrowed(&'a NodeConfig),
    Owned(NodeConfig),
}

impl std::ops::Deref for LoadedNodeConfig<'_> {
    type Target = NodeConfig;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(c) => c,
            Self::Owned(c) => c,
        }
    }
}

/// If `explicit` was already loaded, return it. Otherwise, if `needed` is true
/// and `~/.tape/node.yaml` exists, load it; if absent, return `Ok(None)` so
/// callers can emit a clear flag-specific error message.
fn load_node_config_if_needed<'a>(
    explicit: Option<&'a NodeConfig>,
    needed: bool,
) -> Result<Option<LoadedNodeConfig<'a>>> {
    if let Some(cfg) = explicit {
        return Ok(Some(LoadedNodeConfig::Borrowed(cfg)));
    }
    if !needed {
        return Ok(None);
    }
    let default_path = default_node_config_path();
    if default_path.exists() {
        let cfg = NodeConfig::from_yaml_file(&default_path)?;
        return Ok(Some(LoadedNodeConfig::Owned(cfg)));
    }
    Ok(None)
}

fn resolve_identity_path(
    explicit: Option<PathBuf>,
    explicit_node_config: Option<&NodeConfig>,
) -> Result<PathBuf> {
    if let Some(path) = explicit {
        return Ok(tape_cli_common::config::expand(&path));
    }
    let loaded = load_node_config_if_needed(explicit_node_config, true)?;
    loaded
        .map(|nc| nc.node.node_keypair.clone())
        .ok_or_else(|| {
            Error::Invalid(format!(
                "missing --identity (and {} was not found; pass --identity or --node-config)",
                default_node_config_path().display()
            ))
        })
}

fn resolve_path(
    explicit: Option<PathBuf>,
    fallback: Option<&Path>,
    flag_name: &str,
) -> Result<PathBuf> {
    if let Some(path) = explicit {
        return Ok(tape_cli_common::config::expand(&path));
    }
    fallback.map(Path::to_path_buf).ok_or_else(|| {
        Error::Invalid(format!(
            "missing {flag_name} (pass {flag_name} or --node-config)"
        ))
    })
}

fn resolve_node_address(identity_path: &Path, node_override: Option<Address>) -> Result<Address> {
    if let Some(node) = node_override {
        return Ok(node);
    }
    let identity = load_signing_key(identity_path)?;
    Ok(node_pda(identity.address()).0)
}

fn show_output<T: CliOutput + Styled>(value: &T, ctx: &Context) -> Result<()> {
    show_with_console(value, &ctx.console, ctx.output)
}

fn show_with_console<T: CliOutput + Styled>(
    value: &T,
    console: &Console,
    output: OutputFormat,
) -> Result<()> {
    console
        .show(value, output)
        .map_err(|e| Error::Other(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_node_config_does_not_collide_with_global_config_flag() {
        let cli = Cli::try_parse_from([
            "tape-ctl",
            "-c",
            "/tmp/cli-config.yaml",
            "--node-config",
            "/etc/tape/node.yaml",
            "-u",
            "d",
            "-o",
            "json",
            "cluster",
        ])
        .expect("parse cluster with both -c and --node-config");

        assert_eq!(
            cli.globals.config,
            Some(PathBuf::from("/tmp/cli-config.yaml"))
        );
        assert_eq!(cli.node_config, Some(PathBuf::from("/etc/tape/node.yaml")));
        assert_eq!(cli.globals.rpc_url.as_deref(), Some("d"));
        assert_eq!(cli.globals.output, OutputFormat::Json);
        assert!(matches!(cli.command, Command::Cluster));
    }

    #[test]
    fn cli_parses_stats_alias_and_vote_cast_aliases() {
        let stats = Cli::try_parse_from(["tape-ctl", "stats"]).expect("stats alias");
        assert!(matches!(stats.command, Command::Cluster));

        let target = Address::new_unique().to_string();
        let cast = Cli::try_parse_from(["tape-ctl", "vote", "cast", "evict", "--node", &target])
            .expect("vote cast evict");
        assert!(matches!(
            cast.command,
            Command::Vote(VoteArgs {
                action: VoteAction::Cast { .. },
                ..
            })
        ));

        let vote_alias =
            Cli::try_parse_from(["tape-ctl", "vote", "vote", "evict", "--node", &target])
                .expect("vote vote evict alias");
        assert!(matches!(
            vote_alias.command,
            Command::Vote(VoteArgs {
                action: VoteAction::Cast { .. },
                ..
            })
        ));
    }

    #[test]
    fn cli_parses_partial_preferences_and_preset_preferences() {
        let cli = Cli::try_parse_from([
            "tape-ctl",
            "node",
            "preferences",
            "--identity",
            "/tmp/id.json",
            "--storage-price",
            "2.5",
            "--access-threshold",
            "100",
            "--leader-window-slots",
            "8",
        ])
        .expect("parse partial preferences");

        match cli.command {
            Command::Node {
                op:
                    NodeOp::Preferences {
                        preset,
                        storage_price,
                        access_threshold,
                        leader_window_slots,
                        committee_size,
                        ..
                    },
            } => {
                assert_eq!(preset, None);
                assert_eq!(storage_price.as_deref(), Some("2.5"));
                assert_eq!(access_threshold.as_deref(), Some("100"));
                assert_eq!(leader_window_slots, Some(8));
                assert_eq!(committee_size, None);

                let patch = build_preference_patch(
                    storage_price.as_deref(),
                    access_threshold.as_deref(),
                    None,
                    None,
                    None,
                    committee_size,
                    None,
                    None,
                    None,
                    None,
                    None,
                    leader_window_slots,
                )
                .unwrap();
                assert_eq!(patch.count(), 3);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_new_operator_commands() {
        let addr = Address::new_unique().to_string();

        // set-authority
        let cli = Cli::try_parse_from([
            "tape-ctl",
            "node",
            "set-authority",
            "--identity",
            "/tmp/id.json",
            "--new-authority",
            &addr,
        ])
        .expect("parse set-authority");
        assert!(matches!(
            cli.command,
            Command::Node {
                op: NodeOp::SetAuthority { .. }
            }
        ));

        // set-tls with --tls-pubkey
        let cli = Cli::try_parse_from([
            "tape-ctl",
            "node",
            "set-tls",
            "--identity",
            "/tmp/id.json",
            "--tls-pubkey",
            &addr,
        ])
        .expect("parse set-tls");
        assert!(matches!(
            cli.command,
            Command::Node {
                op: NodeOp::SetTls { .. }
            }
        ));

        // blacklist add & remove
        let cli = Cli::try_parse_from([
            "tape-ctl",
            "blacklist",
            "add",
            "--identity",
            "/tmp/id.json",
            "--kind",
            "tape",
            "--target",
            &addr,
        ])
        .expect("parse blacklist add");
        assert!(matches!(
            cli.command,
            Command::Blacklist {
                op: BlacklistOp::Add {
                    kind: BlacklistTargetKind::Tape,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "tape-ctl",
            "blacklist",
            "remove",
            "--identity",
            "/tmp/id.json",
            "--track",
            &addr,
        ])
        .expect("parse blacklist remove");
        assert!(matches!(
            cli.command,
            Command::Blacklist {
                op: BlacklistOp::Remove { .. }
            }
        ));

        // key-info
        let cli = Cli::try_parse_from(["tape-ctl", "key-info", "/tmp/id.json"])
            .expect("parse key-info");
        assert!(matches!(cli.command, Command::KeyInfo { .. }));
    }

    #[test]
    fn cli_parses_plain_and_json_flags_and_extracts_command_names() {
        let matches = Cli::command()
            .try_get_matches_from(["tape-ctl", "--plain", "-o", "json", "node", "show"])
            .expect("parse global plain and json flags");
        assert_eq!(command_name(&matches), "node show");

        let cli = Cli::from_arg_matches(&matches).expect("from arg matches");
        assert!(cli.globals.is_plain);
        assert_eq!(cli.globals.output, OutputFormat::Json);
        assert_eq!(wait_text(&cli.command), Some("reading node status"));

        let target = Address::new_unique().to_string();
        let vote_matches = Cli::command()
            .try_get_matches_from(["tape-ctl", "vote", "cast", "evict", "--node", &target])
            .expect("parse vote cast evict");
        assert_eq!(command_name(&vote_matches), "vote cast evict");

        let keygen = Cli::try_parse_from(["tape-ctl", "keygen", "--out", "/tmp/node"])
            .expect("parse keygen");
        assert_eq!(wait_text(&keygen.command), None);

        let key_info = Cli::try_parse_from(["tape-ctl", "key-info", "/tmp/id.json"])
            .expect("parse key-info");
        assert_eq!(wait_text(&key_info.command), None);
    }

    #[test]
    fn preference_tape_flag_errors_are_human_readable() {
        let err = build_preference_patch(
            Some("not-a-number"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .expect_err("invalid --storage-price should fail");
        let text = err.to_string();
        assert!(text.contains("--storage-price"), "{text}");
        assert!(text.contains("not-a-number"), "{text}");
        assert!(!text.contains("InvalidFormat"), "{text}");
        assert!(!text.contains("ParseIntError"), "{text}");

        let err = build_preference_patch(
            None,
            Some("99999999999999999999999"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .expect_err("overflowing --access-threshold should fail");
        let text = err.to_string();
        assert!(text.contains("--access-threshold"), "{text}");
        assert!(!text.contains("Overflow"), "{text}");
    }

    #[test]
    fn action_receipt_renders_styled_and_json() {
        let receipt = ActionReceipt::new(
            "registered storage node alpha-1 at 10.0.0.1:3420",
            "storage node registered",
        )
        .with_fact("alpha-1")
        .with_row("address", "10.0.0.1:3420")
        .with_row("commission", "500 bps")
        .with_explorer(Some(
            "https://explorer.tape.network/account/Node111".to_string(),
        ));

        let lines: Vec<String> = receipt
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "  ✓ storage node registered   alpha-1",
                "    address     10.0.0.1:3420",
                "    commission  500 bps",
                "    explorer    https://explorer.tape.network/account/Node111",
            ]
        );

        let json = serde_json::to_value(&receipt).expect("serialize action receipt");
        assert_eq!(json["ok"], true);
        assert_eq!(
            json["message"],
            "registered storage node alpha-1 at 10.0.0.1:3420"
        );
        assert_eq!(
            json["explorer"],
            "https://explorer.tape.network/account/Node111"
        );
        assert!(json.get("headline").is_none());

        let without = ActionReceipt::new("join_committee submitted", "joined committee");
        let without_json = serde_json::to_value(&without).expect("serialize without explorer");
        assert!(without_json.get("explorer").is_none());
    }
}
