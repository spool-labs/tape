//! Manual operator CLI & library for proposing and casting direct BFT
//! governance votes (eviction, standby, track invalidation).
//!
//! - `propose` is signed & fee-paid by the node's `identity` keypair.
//! - `cast` (alias `vote`) is strictly single-signer signed & fee-paid by the
//!   node's hot `vote` keypair so ML-DSA-44 V2 transactions stay within the
//!   transaction size limit.

use std::fs;
use std::future::Future;
use std::io;
use std::num::ParseIntError;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytemuck::Zeroable;
use clap::{Args, Subcommand};
use ratatui::text::Text;
use reqwest::Client;
use serde::Serialize;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::time::sleep;

use tape_api::compute::{
    PROPOSE_EVICTION_CU, PROPOSE_INVALIDATION_CU, PROPOSE_STANDBY_CU, VOTE_EVICTION_CU,
    VOTE_INVALIDATION_CU, VOTE_STANDBY_CU,
};
use tape_api::dynamic::DynamicState;
use tape_api::errors::TapeError;
use tape_api::instruction::{
    build_propose_eviction_ix, build_propose_invalidation_ix, build_propose_standby_ix,
    build_vote_eviction_ix, build_vote_invalidation_ix, build_vote_standby_ix,
};
use tape_api::program::tapedrive::{
    eviction_proposal_pda, invalidation_proposal_pda, node_pda, standby_proposal_pda,
};
use tape_api::state::{Group, Proposal};
use tape_cli_common::CliOutput;
use tape_cli_common::ui::receipt::{Receipt, Row};
use tape_cli_common::ui::styled::Styled;
use tape_cli_common::ui::theme::Theme;
use tape_core::bft::is_supermajority;
use tape_core::encoding::ErasureCode;
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::system::{invalidation_vote_hash, standby_vote_hash};
use tape_core::track::types::{CompressedTrackProof, PackedTrackProof};
use tape_core::types::{BitmapRead, BitmapView, EpochNumber, SpoolIndex, bytes_for_members};
use tape_crypto::tx::Txid;
use tape_crypto::{Address, Hash, SigningKey};
use tape_peer_tls::install_default_provider;
use tape_protocol::api::{TrackProofResponse, track_proof_url};
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::SolanaRpc;

use crate::node_config::{NodeConfig, NodeConfigError};
use crate::tx_classify::{TxRejectionKind, classify_rejection};

const PROOF_FETCH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_ERROR_BODY_BYTES: usize = 256;
const DEFAULT_MAX_SUBMIT_ATTEMPTS: usize = 4;
const DEFAULT_MAX_REFRESH_POLLS: usize = 6;
const DEFAULT_INITIAL_REFRESH_DELAY: Duration = Duration::from_millis(500);
const DEFAULT_STALE_POLL_DELAY: Duration = Duration::from_millis(750);
const DEFAULT_LOCAL_NODE_URL: &str = "http://127.0.0.1:3420";

/// Arguments for `tape-ctl vote`.
#[derive(Args, Debug)]
pub struct VoteArgs {
    /// Identity keypair path (signs `propose`, or derives Node PDA for `cast`).
    /// Falls back to `node.node_keypair` from `--node-config`.
    #[arg(long, global = true)]
    pub identity: Option<PathBuf>,

    /// Hot vote keypair path (strictly single-signer for `cast`).
    /// Falls back to `node.vote_keypair` from `--node-config`.
    #[arg(long = "vote", alias = "vote-keypair", global = true)]
    pub vote_keypair: Option<PathBuf>,

    /// Explicit Node PDA address for `cast` (allows casting votes with only
    /// `--vote` on a machine without `identity.json`, or after authority rotation).
    #[arg(long = "node-pda", global = true)]
    pub node_pda: Option<Address>,

    /// Vote step to run.
    #[command(subcommand)]
    pub action: VoteAction,
}

/// Top-level vote action.
#[derive(Debug, Subcommand)]
pub enum VoteAction {
    /// Open an eviction, standby, or invalidation `Proposal` account on chain.
    Propose {
        /// Kind of vote to propose.
        #[command(subcommand)]
        target: ProposeCommand,
    },
    /// Cast direct on-chain votes for every current-epoch group this node belongs to.
    #[command(alias = "vote")]
    Cast {
        /// Kind of vote to cast.
        #[command(subcommand)]
        target: VoteCommand,
    },
}

/// Target selector for `propose invalidate`.
#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub struct ProposeInvalidateTarget {
    /// Track account address (base58); fetches proof from node HTTP API.
    #[arg(long)]
    pub track: Option<Address>,

    /// Hex-encoded 32-byte `CompressedTrack::get_hash()`.
    #[arg(long, value_parser = parse_hash)]
    pub track_hash: Option<Hash>,
}

/// Target selector for `cast invalidate`.
#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub struct VoteInvalidateTarget {
    /// Track account address (base58); fetches proof from node HTTP API.
    #[arg(long)]
    pub track: Option<Address>,

    /// Path to a binary file containing a `PackedTrackProof`.
    #[arg(long)]
    pub proof_file: Option<PathBuf>,
}

/// Target subcommands for `propose`.
#[derive(Debug, Subcommand)]
pub enum ProposeCommand {
    /// Evict a node from the next epoch.
    Evict {
        /// Node account address to evict (base58).
        #[arg(long)]
        node: Address,
    },
    /// Vote a standby node for a live spool of the current epoch.
    Standby {
        /// Standby node account address (base58).
        #[arg(long)]
        standby: Address,

        /// Live spool index in the current epoch.
        #[arg(long, value_parser = parse_spool_index)]
        spool: SpoolIndex,
    },
    /// Propose invalidation of a track by address or leaf hash (hex).
    Invalidate {
        #[command(flatten)]
        target: ProposeInvalidateTarget,

        /// Node HTTP base URL for fetching track proofs (defaults to local http.listen).
        #[arg(long)]
        node_url: Option<String>,
    },
}

/// Target subcommands for `cast` (alias `vote`).
#[derive(Debug, Subcommand)]
pub enum VoteCommand {
    /// Evict a node from the next epoch.
    Evict {
        /// Node account address to evict (base58).
        #[arg(long)]
        node: Address,
    },
    /// Vote a standby node for a live spool of the current epoch.
    Standby {
        /// Standby node account address (base58).
        #[arg(long)]
        standby: Address,

        /// Live spool index in the current epoch.
        #[arg(long, value_parser = parse_spool_index)]
        spool: SpoolIndex,
    },
    /// Cast a direct invalidation vote using a track address or packed `CompressedTrackProof` file.
    Invalidate {
        #[command(flatten)]
        target: VoteInvalidateTarget,

        /// Node HTTP base URL for fetching track proofs (defaults to local http.listen).
        #[arg(long)]
        node_url: Option<String>,
    },
}

/// Target of a manual eviction, standby, or invalidation vote.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VoteTarget {
    /// Evict a node from the next epoch.
    Evict { node: Address },
    /// Vote a standby node for one live spool of the current epoch.
    Standby { standby: Address, spool: SpoolIndex },
    /// Invalidate a track leaf by its hash (propose) or full Merkle proof (cast).
    Invalidate {
        track_hash: Hash,
        proof: Option<CompressedTrackProof>,
    },
}

/// Structured result of `vote propose`.
#[derive(Debug, Clone, Serialize)]
pub struct ProposeOutput {
    pub description: String,
    pub epoch: u64,
    pub already_proposed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txid: Option<String>,
}

impl CliOutput for ProposeOutput {
    fn print_text(&self) {
        match &self.txid {
            Some(txid) => println!(
                "proposed {} in epoch {} (tx {txid})",
                self.description, self.epoch
            ),
            None => println!(
                "{} already proposed in epoch {}",
                self.description, self.epoch
            ),
        }
    }
}

impl Styled for ProposeOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let headline = if self.already_proposed {
            "proposal already submitted"
        } else {
            "proposal submitted"
        };
        let mut rows = vec![
            Row::text("epoch", &self.epoch.to_string()),
            Row::text("target", &self.description),
        ];
        if let Some(txid) = &self.txid {
            rows.push(Row::text("tx", txid));
        }
        let receipt = Receipt {
            headline: headline.to_string(),
            facts: Vec::new(),
            rows,
        };
        if self.txid.is_some() {
            receipt.to_text(theme)
        } else {
            receipt.to_view(theme)
        }
    }
}

/// Per-group submission detail returned by `vote cast`.
#[derive(Debug, Clone, Serialize)]
pub struct GroupVoteResult {
    pub group: u64,
    pub spool_index: u64,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txid: Option<String>,
}

/// Structured result of `vote cast`.
#[derive(Debug, Clone, Serialize)]
pub struct CastOutput {
    pub epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub votes: Vec<GroupVoteResult>,
    pub signed_groups: u64,
    pub total_groups: u64,
    pub landed: bool,
    pub already_invalidated: bool,
}

impl CliOutput for CastOutput {
    fn print_text(&self) {
        if self.already_invalidated && self.votes.is_empty() {
            println!("track already invalidated");
            return;
        }
        for v in &self.votes {
            match &v.txid {
                Some(txid) => println!(
                    "group {} spool {}: {} (tx {txid})",
                    v.group, v.spool_index, v.status
                ),
                None => println!("group {} spool {}: {}", v.group, v.spool_index, v.status),
            }
        }
        if self.already_invalidated {
            return;
        }
        if self.landed {
            println!(
                "vote landed ({}/{} groups)",
                self.signed_groups, self.total_groups
            );
        } else {
            println!(
                "vote pending ({}/{} groups)",
                self.signed_groups, self.total_groups
            );
        }
    }
}

impl Styled for CastOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let (headline, facts) = if self.already_invalidated {
            ("track already invalidated".to_string(), Vec::new())
        } else if self.landed {
            (
                "vote landed".to_string(),
                vec![format!("{}/{} groups", self.signed_groups, self.total_groups)],
            )
        } else {
            (
                "vote pending".to_string(),
                vec![format!("{}/{} groups", self.signed_groups, self.total_groups)],
            )
        };

        let mut rows = vec![Row::text("epoch", &self.epoch.to_string())];
        if let Some(target) = &self.target {
            rows.push(Row::text("target", target));
        }
        if self.votes.len() == 1 {
            let v = &self.votes[0];
            rows.push(Row::text(
                "group",
                &format!("{} (spool {}) · {}", v.group, v.spool_index, v.status),
            ));
            if let Some(txid) = &v.txid {
                rows.push(Row::text("tx", txid));
            }
        } else {
            for v in &self.votes {
                let value = match &v.txid {
                    Some(txid) => format!("{} (tx {txid})", v.status),
                    None => v.status.clone(),
                };
                rows.push(Row::text(
                    &format!("group {} spool {}", v.group, v.spool_index),
                    &value,
                ));
            }
        }

        let receipt = Receipt {
            headline,
            facts,
            rows,
        };
        if self.votes.iter().any(|v| v.txid.is_some()) {
            receipt.to_text(theme)
        } else {
            receipt.to_view(theme)
        }
    }
}

/// Resolved vote command before fetching any dynamic track proof.
enum VoteRequest {
    Static(Box<VoteTarget>),
    TrackInvalidation { track: Address, node_url: String },
}

/// Retry controls for active-tape `VoteInvalidation` proof refreshes.
#[derive(Clone, Copy, Debug)]
struct InvalidationRetryConfig {
    max_submit_attempts: usize,
    max_refresh_polls: usize,
    initial_refresh_delay: Duration,
    stale_poll_delay: Duration,
}

impl Default for InvalidationRetryConfig {
    fn default() -> Self {
        Self {
            max_submit_attempts: DEFAULT_MAX_SUBMIT_ATTEMPTS,
            max_refresh_polls: DEFAULT_MAX_REFRESH_POLLS,
            initial_refresh_delay: DEFAULT_INITIAL_REFRESH_DELAY,
            stale_poll_delay: DEFAULT_STALE_POLL_DELAY,
        }
    }
}

/// Outcome of one invalidation vote submission with stale-proof retry handling.
#[derive(Debug, PartialEq)]
enum InvalidationVoteOutcome {
    Submitted {
        txid: Txid,
        proof: CompressedTrackProof,
    },
    AlreadySigned {
        proof: CompressedTrackProof,
    },
    AlreadyInvalidated,
}

enum RefreshedProof {
    Updated(Box<CompressedTrackProof>),
    AlreadyInvalidated,
    Unchanged { polls: usize },
}

/// Errors produced by governance voting commands.
#[derive(Debug, Error)]
pub enum VoteError {
    #[error("{0}")]
    Config(#[from] NodeConfigError),

    #[error("keypair error: {0}")]
    Keypair(String),

    #[error("failed to build async runtime: {0}")]
    Runtime(io::Error),

    #[error("failed to build http client: {0}")]
    HttpClient(String),

    #[error("failed to read proof file {path}: {source}")]
    ProofFile { path: String, source: io::Error },

    #[error("failed to fetch track proof from {url}: {message}")]
    ProofFetch { url: String, message: String },

    #[error("invalid packed track proof length: expected {expected} bytes, got {actual}")]
    InvalidProofLen { expected: usize, actual: usize },

    #[error("track {track} is already invalidated")]
    AlreadyInvalidated { track: Address },

    #[error("track {track} is in non-invalidatable state {state}")]
    UnexpectedTrackState { track: Address, state: u8 },

    #[error(
        "track {track} proof stayed stale after {polls} refresh polls (local node may be behind RPC): {source}"
    )]
    StaleProof {
        track: Address,
        polls: usize,
        source: RpcError,
    },

    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),

    #[error("invalid system parameters: {0}")]
    InvalidSystem(String),

    #[error("invalid vote account: {0}")]
    InvalidVoteAccount(String),

    #[error("epoch {} has no live groups", epoch.0)]
    NoLiveGroups { epoch: EpochNumber },

    #[error("target address must be nonzero")]
    ZeroAddress,

    #[error(
        "spool {} is outside {} live groups of width {group_size}",
        spool.0,
        total_groups
    )]
    InvalidSpool {
        spool: SpoolIndex,
        total_groups: u64,
        group_size: u64,
    },

    #[error("node {signer} holds no eligible spool in epoch {}", epoch.0)]
    NotHolder {
        signer: Address,
        epoch: EpochNumber,
    },

    #[error("loaded vote_authority does not match group {} position {position}", group.0)]
    VoteAuthorityMismatch {
        group: GroupIndex,
        position: usize,
    },
}

/// Synchronous entry point using a `node.yaml` path.
pub fn run_from_node_config(
    config_path: &Path,
    rpc_url: Option<String>,
    args: VoteArgs,
) -> Result<(), VoteError> {
    let config = NodeConfig::from_yaml_file(config_path)?;
    let rpc = config
        .build_rpc_client(rpc_url.as_deref())
        .map_err(|err| VoteError::InvalidSystem(err.to_string()))?;

    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(VoteError::Runtime)?;

    runtime.block_on(async {
        match args.action {
            VoteAction::Propose { target } => {
                let identity = load_key_opt(args.identity.as_deref(), Some(&config.node.node_keypair))?;
                let out = run_propose_command(&rpc, &identity, Some(&config), target).await?;
                out.print_text();
                Ok(())
            }
            VoteAction::Cast { target } => {
                let vote_key = load_key_opt(args.vote_keypair.as_deref(), Some(&config.node.vote_keypair))?;
                let node_address = resolve_node_pda(
                    args.node_pda,
                    args.identity.as_deref(),
                    Some(&config.node.node_keypair),
                )?;
                let out =
                    run_cast_command(&rpc, node_address, &vote_key, Some(&config), target).await?;
                out.print_text();
                Ok(())
            }
        }
    })
}

/// Find a signer's spool position within a live group.
pub fn find_signer_position(
    group: &Group,
    signer: Address,
    profile: ErasureCode,
) -> Option<usize> {
    if signer == Address::zeroed() {
        return None;
    }

    let width = usize::from(profile.n());
    for (position, spool) in group.spools[..width].iter().enumerate() {
        if spool.node == signer {
            return Some(position);
        }
    }
    None
}

/// Execute a `vote propose` command using an already-constructed RPC client and
/// identity signing key.
pub async fn run_propose_command(
    rpc: &RpcClient<SolanaRpc>,
    identity: &SigningKey,
    node_config: Option<&NodeConfig>,
    command: ProposeCommand,
) -> Result<ProposeOutput, VoteError> {
    let resolved = resolve_propose_target(node_config, command).await?;
    propose(rpc, identity, resolved).await
}

/// Submit one on-chain governance proposal signed and fee-paid by `identity`.
pub async fn propose(
    rpc: &RpcClient<SolanaRpc>,
    identity: &SigningKey,
    target: VoteTarget,
) -> Result<ProposeOutput, VoteError> {
    let fee_payer = identity.address();
    let system = rpc.get_system().await?;
    let current_epoch = system.current_epoch;

    let (ix, compute_unit_limit) = match target {
        VoteTarget::Evict { node } => (
            build_propose_eviction_ix(fee_payer, current_epoch, node),
            PROPOSE_EVICTION_CU,
        ),
        VoteTarget::Standby { standby, spool } => (
            build_propose_standby_ix(fee_payer, current_epoch, standby, spool),
            PROPOSE_STANDBY_CU,
        ),
        VoteTarget::Invalidate { track_hash, .. } => (
            build_propose_invalidation_ix(fee_payer, current_epoch, track_hash),
            PROPOSE_INVALIDATION_CU,
        ),
    };

    let description = describe_target(target);
    match rpc
        .send_instructions_with_compute_unit_limit(identity, compute_unit_limit, vec![ix])
        .await
    {
        Ok(txid) => Ok(ProposeOutput {
            description,
            epoch: current_epoch.0,
            already_proposed: false,
            txid: Some(txid.to_string()),
        }),
        Err(error) if is_already_proposed(&error) => Ok(ProposeOutput {
            description,
            epoch: current_epoch.0,
            already_proposed: true,
            txid: None,
        }),
        Err(error) => Err(VoteError::Rpc(error)),
    }
}

/// Execute a `vote cast` command for `node_address` using the hot `vote_keypair`
/// as strict single signer and fee payer.
pub async fn run_cast_command(
    rpc: &RpcClient<SolanaRpc>,
    node_address: Address,
    vote_keypair: &SigningKey,
    node_config: Option<&NodeConfig>,
    command: VoteCommand,
) -> Result<CastOutput, VoteError> {
    let request = request_from_vote(node_config, command)?;
    cast_vote(rpc, node_address, vote_keypair, request).await
}

async fn cast_vote(
    rpc: &RpcClient<SolanaRpc>,
    signer: Address,
    vote_keypair: &SigningKey,
    request: VoteRequest,
) -> Result<CastOutput, VoteError> {
    let vote_authority = vote_keypair.address();

    let system = rpc.get_system().await?;
    let current_epoch = system.current_epoch;
    let params = system
        .params()
        .map_err(|error| VoteError::InvalidSystem(error.to_string()))?;
    let epoch = rpc.get_epoch(current_epoch).await?;
    if epoch.total_groups == 0 {
        return Err(VoteError::NoLiveGroups {
            epoch: current_epoch,
        });
    }
    if let VoteRequest::Static(target) = &request {
        validate_target(**target, epoch.total_groups, params.profile)?;
    }

    let groups = rpc.get_groups(current_epoch, epoch.total_groups).await?;

    // Fetch the track proof right before submitting so active tapes have the
    // smallest possible window for the Merkle root to advance.
    let (mut target, dynamic_source) = match request {
        VoteRequest::Static(target) => (*target, None),
        VoteRequest::TrackInvalidation { track, node_url } => {
            let http_client = build_http_client()?;
            let proof = fetch_track_proof(&http_client, &node_url, track).await?;
            if proof.state.is_invalidated() {
                return Ok(CastOutput {
                    epoch: current_epoch.0,
                    target: Some(format!("invalidation of track {track}")),
                    votes: Vec::new(),
                    signed_groups: 0,
                    total_groups: epoch.total_groups,
                    landed: true,
                    already_invalidated: true,
                });
            }
            if !proof.state.is_registered() && !proof.state.is_certified() {
                return Err(VoteError::UnexpectedTrackState {
                    track,
                    state: proof.state.state,
                });
            }
            let resolved = VoteTarget::Invalidate {
                track_hash: proof.state.get_hash(),
                proof: Some(proof),
            };
            validate_target(resolved, epoch.total_groups, params.profile)?;
            (resolved, Some((http_client, node_url, track)))
        }
    };

    let required_group = match target {
        VoteTarget::Invalidate {
            proof: Some(proof), ..
        } => GroupFold::new(epoch.total_groups).map(|fold| fold.live_group(proof.state.group)),
        _ => None,
    };

    let mut owned_positions = Vec::new();
    for group in &groups {
        if required_group.is_some_and(|required| required != group.id) {
            continue;
        }
        if let Some(position) = find_signer_position(group, signer, params.profile) {
            if group.spools[position].vote_authority != vote_authority {
                return Err(VoteError::VoteAuthorityMismatch {
                    group: group.id,
                    position,
                });
            }
            owned_positions.push((group.id, position as u64));
        }
    }

    if owned_positions.is_empty() {
        return Err(VoteError::NotHolder {
            signer,
            epoch: current_epoch,
        });
    }

    let mut votes = Vec::with_capacity(owned_positions.len());

    // The vote keypair pays its own fee so governance votes stay single-signer
    // and fit within the V2 transaction size limit for ML-DSA-44 signers.
    for (group, spool_index) in owned_positions {
        if let (
            VoteTarget::Invalidate {
                proof: Some(initial_proof),
                ..
            },
            Some((http_client, node_url, track)),
        ) = (target, dynamic_source.as_ref())
        {
            let track = *track;
            let outcome = submit_invalidation_vote_with_retry(
                track,
                group,
                spool_index,
                initial_proof,
                InvalidationRetryConfig::default(),
                || fetch_track_proof(http_client, node_url, track),
                |proof| {
                    let ix = build_vote_invalidation_ix(
                        vote_authority,
                        vote_authority,
                        current_epoch,
                        group,
                        spool_index,
                        proof,
                    );
                    rpc.simulate_then_send_with_compute_unit_limit(
                        vote_keypair,
                        VOTE_INVALIDATION_CU,
                        vec![ix],
                    )
                },
            )
            .await?;

            match outcome {
                InvalidationVoteOutcome::Submitted { txid, proof } => {
                    votes.push(GroupVoteResult {
                        group: group.0,
                        spool_index,
                        status: "vote submitted".into(),
                        txid: Some(txid.to_string()),
                    });
                    target = VoteTarget::Invalidate {
                        track_hash: proof.state.get_hash(),
                        proof: Some(proof),
                    };
                }
                InvalidationVoteOutcome::AlreadySigned { proof } => {
                    votes.push(GroupVoteResult {
                        group: group.0,
                        spool_index,
                        status: "already signed".into(),
                        txid: None,
                    });
                    target = VoteTarget::Invalidate {
                        track_hash: proof.state.get_hash(),
                        proof: Some(proof),
                    };
                }
                InvalidationVoteOutcome::AlreadyInvalidated => {
                    votes.push(GroupVoteResult {
                        group: group.0,
                        spool_index,
                        status: format!("track {track} already invalidated"),
                        txid: None,
                    });
                    return Ok(CastOutput {
                        epoch: current_epoch.0,
                        target: Some(format!("invalidation of track {track}")),
                        votes,
                        signed_groups: 0,
                        total_groups: epoch.total_groups,
                        landed: true,
                        already_invalidated: true,
                    });
                }
            }
            continue;
        }

        let (ix, compute_unit_limit) = match target {
            VoteTarget::Evict { node } => (
                build_vote_eviction_ix(
                    vote_authority,
                    vote_authority,
                    current_epoch,
                    node,
                    group,
                    spool_index,
                ),
                VOTE_EVICTION_CU,
            ),
            VoteTarget::Standby { standby, spool } => (
                build_vote_standby_ix(
                    vote_authority,
                    vote_authority,
                    current_epoch,
                    standby,
                    spool,
                    group,
                    spool_index,
                ),
                VOTE_STANDBY_CU,
            ),
            VoteTarget::Invalidate {
                proof: Some(proof), ..
            } => (
                build_vote_invalidation_ix(
                    vote_authority,
                    vote_authority,
                    current_epoch,
                    group,
                    spool_index,
                    proof,
                ),
                VOTE_INVALIDATION_CU,
            ),
            VoteTarget::Invalidate { proof: None, .. } => unreachable!("vote requires proof"),
        };

        match rpc
            .simulate_then_send_with_compute_unit_limit(vote_keypair, compute_unit_limit, vec![ix])
            .await
        {
            Ok(txid) => {
                votes.push(GroupVoteResult {
                    group: group.0,
                    spool_index,
                    status: "vote submitted".into(),
                    txid: Some(txid.to_string()),
                });
            }
            Err(error) if is_already_signed(&error) => {
                votes.push(GroupVoteResult {
                    group: group.0,
                    spool_index,
                    status: "already signed".into(),
                    txid: None,
                });
            }
            Err(error) if is_already_invalidated(&error) => {
                votes.push(GroupVoteResult {
                    group: group.0,
                    spool_index,
                    status: "track already invalidated".into(),
                    txid: None,
                });
                return Ok(CastOutput {
                    epoch: current_epoch.0,
                    target: Some(describe_target(target)),
                    votes,
                    signed_groups: 0,
                    total_groups: epoch.total_groups,
                    landed: true,
                    already_invalidated: true,
                });
            }
            Err(error) => return Err(VoteError::Rpc(error)),
        }
    }

    let signed_groups =
        fetch_signed_groups(rpc, current_epoch, epoch.total_groups, target).await?;
    let landed = match target {
        VoteTarget::Invalidate { .. } => signed_groups >= 1,
        _ => is_supermajority(signed_groups, epoch.total_groups),
    };

    Ok(CastOutput {
        epoch: current_epoch.0,
        target: Some(describe_target(target)),
        votes,
        signed_groups,
        total_groups: epoch.total_groups,
        landed,
        already_invalidated: false,
    })
}

/// Resolve a signing key from an explicit CLI path or a fallback path.
pub fn load_key_opt(explicit: Option<&Path>, fallback: Option<&Path>) -> Result<SigningKey, VoteError> {
    let path = explicit
        .or(fallback)
        .ok_or_else(|| VoteError::Keypair("no keypair path provided (pass --identity/--vote or --node-config)".into()))?;
    let expanded = tape_cli_common::config::expand(path);
    SigningKey::try_load_json_file(&expanded).map_err(|err| {
        VoteError::Keypair(format!(
            "failed to load keypair from {}: {err}",
            expanded.display()
        ))
    })
}

/// Resolve the Node PDA address for `cast`, preferring an explicit `--node-pda`
/// and falling back to `node_pda(identity.address())`.
pub fn resolve_node_pda(
    explicit_node: Option<Address>,
    explicit_identity: Option<&Path>,
    fallback_identity: Option<&Path>,
) -> Result<Address, VoteError> {
    if let Some(node) = explicit_node {
        if node == Address::zeroed() {
            return Err(VoteError::ZeroAddress);
        }
        return Ok(node);
    }
    let identity = load_key_opt(explicit_identity, fallback_identity)?;
    Ok(node_pda(identity.address()).0)
}

async fn submit_invalidation_vote_with_retry<FetchProof, FetchFuture, SubmitVote, SubmitFuture>(
    track: Address,
    group: GroupIndex,
    spool_index: u64,
    initial_proof: CompressedTrackProof,
    retry_config: InvalidationRetryConfig,
    mut fetch_proof: FetchProof,
    mut submit_vote: SubmitVote,
) -> Result<InvalidationVoteOutcome, VoteError>
where
    FetchProof: FnMut() -> FetchFuture,
    FetchFuture: Future<Output = Result<CompressedTrackProof, VoteError>>,
    SubmitVote: FnMut(CompressedTrackProof) -> SubmitFuture,
    SubmitFuture: Future<Output = Result<Txid, RpcError>>,
{
    let max_attempts = retry_config.max_submit_attempts.max(1);
    let mut current_proof = initial_proof;

    for attempt in 1..=max_attempts {
        if current_proof.state.is_invalidated() {
            return Ok(InvalidationVoteOutcome::AlreadyInvalidated);
        }
        if !current_proof.state.is_registered() && !current_proof.state.is_certified() {
            return Err(VoteError::UnexpectedTrackState {
                track,
                state: current_proof.state.state,
            });
        }

        match submit_vote(current_proof).await {
            Ok(txid) => {
                return Ok(InvalidationVoteOutcome::Submitted {
                    txid,
                    proof: current_proof,
                });
            }
            Err(error) if is_already_signed(&error) => {
                return Ok(InvalidationVoteOutcome::AlreadySigned {
                    proof: current_proof,
                });
            }
            Err(error) if is_already_invalidated(&error) => {
                return Ok(InvalidationVoteOutcome::AlreadyInvalidated);
            }
            Err(error) if is_bad_proof(&error) => {
                if attempt >= max_attempts {
                    return Err(VoteError::Rpc(error));
                }

                tracing::info!(
                    group = group.0,
                    spool = spool_index,
                    attempt,
                    max_attempts,
                    "proof went stale (BadProof), refreshing track proof"
                );

                let failed_packed = current_proof.pack();
                match wait_for_refreshed_proof(track, failed_packed, retry_config, &mut fetch_proof)
                    .await?
                {
                    RefreshedProof::Updated(next_proof) => {
                        current_proof = *next_proof;
                    }
                    RefreshedProof::AlreadyInvalidated => {
                        return Ok(InvalidationVoteOutcome::AlreadyInvalidated);
                    }
                    RefreshedProof::Unchanged { polls } => {
                        return Err(VoteError::StaleProof {
                            track,
                            polls,
                            source: error,
                        });
                    }
                }
            }
            Err(error) => return Err(VoteError::Rpc(error)),
        }
    }

    unreachable!("max_attempts is at least 1")
}

async fn wait_for_refreshed_proof<FetchProof, FetchFuture>(
    track: Address,
    failed_packed: PackedTrackProof,
    retry_config: InvalidationRetryConfig,
    fetch_proof: &mut FetchProof,
) -> Result<RefreshedProof, VoteError>
where
    FetchProof: FnMut() -> FetchFuture,
    FetchFuture: Future<Output = Result<CompressedTrackProof, VoteError>>,
{
    let max_polls = retry_config.max_refresh_polls.max(1);

    for poll in 0..max_polls {
        let delay = if poll == 0 {
            retry_config.initial_refresh_delay
        } else {
            retry_config.stale_poll_delay
        };
        if !delay.is_zero() {
            sleep(delay).await;
        }

        let refreshed = fetch_proof().await?;
        if refreshed.state.is_invalidated() {
            return Ok(RefreshedProof::AlreadyInvalidated);
        }
        if !refreshed.state.is_registered() && !refreshed.state.is_certified() {
            return Err(VoteError::UnexpectedTrackState {
                track,
                state: refreshed.state.state,
            });
        }
        if refreshed.pack() != failed_packed {
            return Ok(RefreshedProof::Updated(Box::new(refreshed)));
        }
    }

    Ok(RefreshedProof::Unchanged { polls: max_polls })
}

async fn fetch_signed_groups(
    rpc: &RpcClient<SolanaRpc>,
    voting_epoch: EpochNumber,
    total_groups: u64,
    target: VoteTarget,
) -> Result<u64, VoteError> {
    let vote_address = vote_account_address(voting_epoch, target);
    match rpc.rpc().get_account(&vote_address).await {
        Ok(account) => count_signed_groups(&account.data, total_groups),
        Err(RpcError::AccountNotFound(_)) => Ok(0),
        Err(error) => Err(VoteError::Rpc(error)),
    }
}

fn build_http_client() -> Result<Client, VoteError> {
    install_default_provider();
    Client::builder()
        .timeout(PROOF_FETCH_TIMEOUT)
        .build()
        .map_err(|source| VoteError::HttpClient(source.to_string()))
}

pub fn resolve_node_url(config: Option<&NodeConfig>, override_url: Option<&str>) -> String {
    if let Some(url) = override_url {
        return url.trim().trim_end_matches('/').to_string();
    }
    config
        .map(NodeConfig::local_http_url)
        .unwrap_or_else(|| DEFAULT_LOCAL_NODE_URL.to_string())
}

async fn fetch_track_proof(
    client: &Client,
    node_url: &str,
    track: Address,
) -> Result<CompressedTrackProof, VoteError> {
    let url = format!("{node_url}{}", track_proof_url(&track.to_string()));
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|source| VoteError::ProofFetch {
            url: url.clone(),
            message: source.to_string(),
        })?;

    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(|source| VoteError::ProofFetch {
            url: url.clone(),
            message: format!("failed reading response body: {source}"),
        })?;

    if !status.is_success() {
        let detail = String::from_utf8_lossy(&body[..body.len().min(MAX_ERROR_BODY_BYTES)]);
        let detail = detail.trim();
        let message = if detail.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {detail}")
        };
        return Err(VoteError::ProofFetch { url, message });
    }

    decode_track_proof_response(&url, &body)
}

fn decode_track_proof_response(
    url: &str,
    body: &[u8],
) -> Result<CompressedTrackProof, VoteError> {
    let wire: TrackProofResponse =
        wincode::deserialize(body).map_err(|source| VoteError::ProofFetch {
            url: url.to_string(),
            message: format!("failed to decode track proof response: {source}"),
        })?;
    Ok(CompressedTrackProof::unpack(wire.proof))
}

fn validate_propose_proof(
    track: Address,
    proof: CompressedTrackProof,
) -> Result<Hash, VoteError> {
    if proof.state.is_invalidated() {
        return Err(VoteError::AlreadyInvalidated { track });
    }
    if !proof.state.is_registered() && !proof.state.is_certified() {
        return Err(VoteError::UnexpectedTrackState {
            track,
            state: proof.state.state,
        });
    }
    Ok(proof.state.get_hash())
}

async fn resolve_propose_target(
    config: Option<&NodeConfig>,
    command: ProposeCommand,
) -> Result<VoteTarget, VoteError> {
    match command {
        ProposeCommand::Evict { node } => Ok(VoteTarget::Evict { node }),
        ProposeCommand::Standby { standby, spool } => Ok(VoteTarget::Standby { standby, spool }),
        ProposeCommand::Invalidate { target, node_url } => {
            if let Some(track_hash) = target.track_hash {
                return Ok(VoteTarget::Invalidate {
                    track_hash,
                    proof: None,
                });
            }
            let track = target
                .track
                .expect("clap requires either --track or --track-hash");
            if track == Address::zeroed() {
                return Err(VoteError::ZeroAddress);
            }
            let node_url = resolve_node_url(config, node_url.as_deref());
            let http_client = build_http_client()?;
            let proof = fetch_track_proof(&http_client, &node_url, track).await?;
            let track_hash = validate_propose_proof(track, proof)?;
            Ok(VoteTarget::Invalidate {
                track_hash,
                proof: None,
            })
        }
    }
}

fn request_from_vote(
    config: Option<&NodeConfig>,
    command: VoteCommand,
) -> Result<VoteRequest, VoteError> {
    match command {
        VoteCommand::Evict { node } => Ok(VoteRequest::Static(Box::new(VoteTarget::Evict { node }))),
        VoteCommand::Standby { standby, spool } => Ok(VoteRequest::Static(Box::new(
            VoteTarget::Standby { standby, spool },
        ))),
        VoteCommand::Invalidate { target, node_url } => {
            if let Some(proof_file) = target.proof_file {
                let expanded = tape_cli_common::config::expand(&proof_file);
                let bytes = fs::read(&expanded).map_err(|source| VoteError::ProofFile {
                    path: expanded.display().to_string(),
                    source,
                })?;
                let expected = core::mem::size_of::<PackedTrackProof>();
                let packed: PackedTrackProof =
                    bytes
                        .try_into()
                        .map_err(|actual_bytes: Vec<u8>| VoteError::InvalidProofLen {
                            expected,
                            actual: actual_bytes.len(),
                        })?;
                let proof = CompressedTrackProof::unpack(packed);
                return Ok(VoteRequest::Static(Box::new(VoteTarget::Invalidate {
                    track_hash: proof.state.get_hash(),
                    proof: Some(proof),
                })));
            }
            let track = target
                .track
                .expect("clap requires either --track or --proof-file");
            if track == Address::zeroed() {
                return Err(VoteError::ZeroAddress);
            }
            Ok(VoteRequest::TrackInvalidation {
                track,
                node_url: resolve_node_url(config, node_url.as_deref()),
            })
        }
    }
}

fn is_bad_proof(error: &RpcError) -> bool {
    matches!(
        classify_rejection(error),
        TxRejectionKind::Program(TapeError::BadProof)
    )
}

fn is_already_invalidated(error: &RpcError) -> bool {
    matches!(
        classify_rejection(error),
        TxRejectionKind::Program(TapeError::AlreadyInvalidated)
    )
}

fn is_already_signed(error: &RpcError) -> bool {
    matches!(
        classify_rejection(error),
        TxRejectionKind::Program(TapeError::AlreadySigned)
    )
}

fn vote_account_address(voting_epoch: EpochNumber, target: VoteTarget) -> Address {
    let target_epoch = voting_epoch.next();
    match target {
        VoteTarget::Evict { node } => eviction_proposal_pda(voting_epoch, target_epoch, node).0,
        VoteTarget::Standby { standby, spool } => {
            let vote_hash = standby_vote_hash(standby, spool);
            standby_proposal_pda(voting_epoch, target_epoch, vote_hash).0
        }
        VoteTarget::Invalidate { track_hash, .. } => {
            let vote_hash = invalidation_vote_hash(track_hash);
            invalidation_proposal_pda(voting_epoch, vote_hash).0
        }
    }
}

fn validate_target(
    target: VoteTarget,
    total_groups: u64,
    profile: ErasureCode,
) -> Result<(), VoteError> {
    match target {
        VoteTarget::Evict { node } => {
            if node == Address::zeroed() {
                return Err(VoteError::ZeroAddress);
            }
            Ok(())
        }
        VoteTarget::Standby { standby, spool } => {
            if standby == Address::zeroed() {
                return Err(VoteError::ZeroAddress);
            }
            let group = GroupIndex::containing(spool);
            let width = usize::from(profile.n());
            let position = group.position_of(spool);
            if group.0 >= total_groups || position.is_none_or(|index| index >= width) {
                return Err(VoteError::InvalidSpool {
                    spool,
                    total_groups,
                    group_size: u64::from(profile.n()),
                });
            }
            Ok(())
        }
        VoteTarget::Invalidate { track_hash, .. } => {
            if track_hash == Hash::zeroed() {
                return Err(VoteError::ZeroAddress);
            }
            Ok(())
        }
    }
}

fn count_signed_groups(data: &[u8], total_groups: u64) -> Result<u64, VoteError> {
    let bits = usize::try_from(total_groups)
        .map_err(|_| VoteError::InvalidVoteAccount("group count overflows usize".into()))?;
    let header_size = Proposal::size_for_capacity(0);
    let bitmap_bytes = bytes_for_members(bits);
    if data.len() < header_size + bitmap_bytes {
        return Err(VoteError::InvalidVoteAccount(format!(
            "vote account too small: {} bytes (expected at least {})",
            data.len(),
            header_size + bitmap_bytes,
        )));
    }
    let view = BitmapView::new(&data[header_size..header_size + bitmap_bytes], bits);
    Ok(view.count_ones() as u64)
}

fn is_already_proposed(error: &RpcError) -> bool {
    if matches!(classify_rejection(error), TxRejectionKind::KnownContention) {
        return true;
    }
    let text = format!("{error:?}");
    text.contains("AccountAlreadyInitialized")
        || text.contains("already initialized")
        || text.contains("Account already initialized")
        || text.contains("requires an uninitialized account")
}

fn describe_target(target: VoteTarget) -> String {
    match target {
        VoteTarget::Evict { node } => format!("eviction for {node}"),
        VoteTarget::Standby { standby, spool } => {
            format!("standby {standby} for spool {}", spool.0)
        }
        VoteTarget::Invalidate { track_hash, .. } => format!("invalidation for {track_hash}"),
    }
}

fn parse_spool_index(value: &str) -> Result<SpoolIndex, ParseIntError> {
    value.parse::<u64>().map(SpoolIndex)
}

fn parse_hash(value: &str) -> Result<Hash, String> {
    let raw = hex::decode(value.trim_start_matches("0x")).map_err(|e| e.to_string())?;
    let bytes: [u8; 32] = raw
        .try_into()
        .map_err(|v: Vec<u8>| format!("expected 32 bytes, got {}", v.len()))?;
    Ok(Hash(bytes))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::sync::{Arc, Mutex};

    use clap::Parser;
    use solana_signature::Signature;

    use tape_core::encoding::{ErasureCode, RSParams};
    use tape_core::thresholds::{NetworkParams, TrustModel};
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_core::track::types::{CompressedTrack, TrackState};
    use tape_rpc::{InstructionError, TransactionError};

    use super::*;

    #[derive(Parser, Debug)]
    struct TestVoteCli {
        #[command(flatten)]
        vote: VoteArgs,
    }

    fn small_params() -> NetworkParams {
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        NetworkParams::try_new(profile, TrustModel::Permissionless).expect("4-node group")
    }

    fn make_group(epoch: EpochNumber, id: GroupIndex, members: &[(Address, Address)]) -> Group {
        let mut group = Group {
            id,
            epoch,
            ..Group::zeroed()
        };
        for (position, (node, vote_authority)) in members.iter().enumerate() {
            group.spools[position].node = *node;
            group.spools[position].vote_authority = *vote_authority;
        }
        group
    }

    fn make_proof(state: TrackState, sibling_seed: u8) -> CompressedTrackProof {
        let track = CompressedTrack {
            tape: Address::new([1u8; 32]),
            state: state as u8,
            ..CompressedTrack::zeroed()
        };
        CompressedTrackProof {
            state: track,
            proof: [Hash([sibling_seed; 32]); TRACK_TREE_HEIGHT],
        }
    }

    fn test_txid(byte: u8) -> Txid {
        Signature::from([byte; 64]).into()
    }

    fn custom_program_error(code: u32) -> RpcError {
        RpcError::Transaction {
            err: Some(TransactionError::InstructionError(
                0,
                InstructionError::Custom(code),
            )),
            program: None,
            message: format!("custom program error: {code:#x}"),
            simulated: true,
        }
    }

    fn fast_retry_config(
        max_submit_attempts: usize,
        max_refresh_polls: usize,
    ) -> InvalidationRetryConfig {
        InvalidationRetryConfig {
            max_submit_attempts,
            max_refresh_polls,
            initial_refresh_delay: Duration::ZERO,
            stale_poll_delay: Duration::ZERO,
        }
    }

    #[test]
    fn signer_position() {
        let params = small_params();
        let width = params.n();
        let epoch = EpochNumber(3);
        let members: Vec<(Address, Address)> = (0..=width)
            .map(|_| (Address::new_unique(), Address::new_unique()))
            .collect();
        let group = make_group(epoch, GroupIndex(0), &members);
        let outsider = Address::new_unique();

        assert_eq!(find_signer_position(&group, members[0].0, params.profile), Some(0));
        assert_eq!(
            find_signer_position(&group, members[width - 1].0, params.profile),
            Some(width - 1)
        );
        assert_eq!(find_signer_position(&group, members[width].0, params.profile), None);
        assert_eq!(find_signer_position(&group, outsider, params.profile), None);
    }

    #[test]
    fn validate_target_bad_spool() {
        let params = small_params();
        assert!(matches!(
            validate_target(
                VoteTarget::Evict {
                    node: Address::zeroed(),
                },
                2,
                params.profile,
            ),
            Err(VoteError::ZeroAddress)
        ));
        assert!(matches!(
            validate_target(
                VoteTarget::Invalidate {
                    track_hash: Hash::zeroed(),
                    proof: None,
                },
                2,
                params.profile,
            ),
            Err(VoteError::ZeroAddress)
        ));
        assert!(matches!(
            validate_target(
                VoteTarget::Standby {
                    standby: Address::new_unique(),
                    spool: GroupIndex(2).spool_at(0),
                },
                2,
                params.profile,
            ),
            Err(VoteError::InvalidSpool { .. })
        ));
        assert!(
            validate_target(
                VoteTarget::Standby {
                    standby: Address::new_unique(),
                    spool: GroupIndex(1).spool_at(params.n() - 1),
                },
                2,
                params.profile,
            )
            .is_ok()
        );
    }

    #[test]
    fn cli_propose_and_cast_with_vote_alias_parsing() {
        let track = Address::new_unique();
        let track_str = track.to_string();
        let hash_hex = "ab".repeat(32);

        // `propose invalidate --track`
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "propose",
            "invalidate",
            "--track",
            &track_str,
        ])
        .expect("parse propose invalidate --track");
        assert!(matches!(
            parsed.vote.action,
            VoteAction::Propose {
                target: ProposeCommand::Invalidate { .. }
            }
        ));

        // `cast invalidate --track`
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "cast",
            "invalidate",
            "--track",
            &track_str,
            "--node-url",
            "http://127.0.0.1:4420",
        ])
        .expect("parse cast invalidate");
        assert!(matches!(
            parsed.vote.action,
            VoteAction::Cast {
                target: VoteCommand::Invalidate { .. }
            }
        ));

        // `vote` alias for `cast`
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "vote",
            "invalidate",
            "--proof-file",
            "/tmp/proof.bin",
        ])
        .expect("parse vote alias for cast");
        assert!(matches!(
            parsed.vote.action,
            VoteAction::Cast {
                target: VoteCommand::Invalidate { .. }
            }
        ));

        // Mutually exclusive targets rejected
        assert!(
            TestVoteCli::try_parse_from([
                "vote",
                "propose",
                "invalidate",
                "--track",
                &track_str,
                "--track-hash",
                &hash_hex,
            ])
            .is_err()
        );
        assert!(TestVoteCli::try_parse_from(["vote", "cast", "invalidate"]).is_err());
    }

    #[test]
    fn resolve_node_url_from_config_and_override() {
        let mut config = NodeConfig::default();

        config.http.listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 3420);
        assert_eq!(resolve_node_url(Some(&config), None), "http://127.0.0.1:3420");

        config.http.listen = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 3421);
        assert_eq!(resolve_node_url(Some(&config), None), "http://[::1]:3421");

        config.http.listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 9)), 8080);
        assert_eq!(resolve_node_url(Some(&config), None), "http://10.0.1.9:8080");

        assert_eq!(
            resolve_node_url(Some(&config), Some("http://node.internal:3420/")),
            "http://node.internal:3420"
        );
        assert_eq!(resolve_node_url(None, None), "http://127.0.0.1:3420");
    }

    #[test]
    fn decode_track_proof_response_and_validate_propose_state() {
        let track = Address::new_unique();
        let proof = make_proof(TrackState::Registered, 3);
        let wire = TrackProofResponse {
            proof: proof.pack(),
        };
        let bytes = wincode::serialize(&wire).expect("serialize proof response");

        let decoded = decode_track_proof_response("http://127.0.0.1:3420/v1/tracks/x/proof", &bytes)
            .expect("decode valid proof");
        assert_eq!(decoded, proof);
        assert_eq!(
            validate_propose_proof(track, decoded).expect("registered track valid"),
            proof.state.get_hash()
        );

        let invalidated = make_proof(TrackState::Invalidated, 5);
        assert!(matches!(
            validate_propose_proof(track, invalidated),
            Err(VoteError::AlreadyInvalidated { track: actual }) if actual == track
        ));
    }

    #[test]
    fn detects_bad_proof_and_already_invalidated_errors() {
        let structured_bad_proof = custom_program_error(TapeError::BadProof as u32);
        assert!(is_bad_proof(&structured_bad_proof));
        assert!(!is_already_invalidated(&structured_bad_proof));
        assert!(!is_already_signed(&structured_bad_proof));

        let flattened_bad_proof = RpcError::Transaction {
            err: None,
            program: None,
            message: "Transaction simulation failed: Error processing Instruction 1: custom program error: 0x70".to_string(),
            simulated: true,
        };
        assert!(is_bad_proof(&flattened_bad_proof));

        let already_invalidated = custom_program_error(TapeError::AlreadyInvalidated as u32);
        assert!(is_already_invalidated(&already_invalidated));

        let already_signed = custom_program_error(TapeError::AlreadySigned as u32);
        assert!(is_already_signed(&already_signed));

        let timeout = RpcError::Timeout(Duration::from_secs(5));
        assert!(!is_bad_proof(&timeout));
        assert!(!is_already_invalidated(&timeout));
        assert!(!is_already_signed(&timeout));
    }

    #[tokio::test]
    async fn retry_refreshes_stale_proof_after_indexer_lag_and_succeeds() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Registered, 1);
        let refreshed_proof = make_proof(TrackState::Registered, 2);
        let expected_txid = test_txid(9);

        let fetch_queue = Arc::new(Mutex::new(VecDeque::from([
            Ok(initial_proof),
            Ok(initial_proof),
            Ok(refreshed_proof),
        ])));
        let fetch_calls = Arc::new(Mutex::new(0usize));
        let submitted_proofs = Arc::new(Mutex::new(Vec::new()));

        let fetch_queue_clone = Arc::clone(&fetch_queue);
        let fetch_calls_clone = Arc::clone(&fetch_calls);
        let submitted_clone = Arc::clone(&submitted_proofs);

        let outcome = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(0),
            1,
            initial_proof,
            fast_retry_config(4, 5),
            move || {
                let queue = Arc::clone(&fetch_queue_clone);
                let calls = Arc::clone(&fetch_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    queue.lock().unwrap().pop_front().expect("fetch queued")
                }
            },
            move |proof| {
                let submitted = Arc::clone(&submitted_clone);
                async move {
                    let mut list = submitted.lock().unwrap();
                    list.push(proof);
                    if list.len() == 1 {
                        Err(custom_program_error(TapeError::BadProof as u32))
                    } else {
                        Ok(expected_txid)
                    }
                }
            },
        )
        .await
        .expect("should succeed on refreshed proof");

        assert_eq!(
            outcome,
            InvalidationVoteOutcome::Submitted {
                txid: expected_txid,
                proof: refreshed_proof,
            }
        );
        assert_eq!(*fetch_calls.lock().unwrap(), 3);
        let submitted = submitted_proofs.lock().unwrap();
        assert_eq!(submitted.as_slice(), &[initial_proof, refreshed_proof]);
    }

    #[tokio::test]
    async fn retry_stops_cleanly_when_refreshed_proof_is_already_invalidated() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Certified, 1);
        let invalidated_proof = make_proof(TrackState::Invalidated, 2);

        let submit_calls = Arc::new(Mutex::new(0usize));
        let submit_calls_clone = Arc::clone(&submit_calls);

        let outcome = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(1),
            2,
            initial_proof,
            fast_retry_config(4, 4),
            move || async move { Ok(invalidated_proof) },
            move |_proof| {
                let calls = Arc::clone(&submit_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Err(custom_program_error(TapeError::BadProof as u32))
                }
            },
        )
        .await
        .expect("already invalidated should finish cleanly");

        assert_eq!(outcome, InvalidationVoteOutcome::AlreadyInvalidated);
        assert_eq!(*submit_calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn retry_fails_with_stale_proof_when_node_never_advances() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Registered, 7);
        let fetch_calls = Arc::new(Mutex::new(0usize));
        let submit_calls = Arc::new(Mutex::new(0usize));
        let fetch_calls_clone = Arc::clone(&fetch_calls);
        let submit_calls_clone = Arc::clone(&submit_calls);

        let result = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(0),
            0,
            initial_proof,
            fast_retry_config(4, 3),
            move || {
                let calls = Arc::clone(&fetch_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Ok(initial_proof)
                }
            },
            move |_proof| {
                let calls = Arc::clone(&submit_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Err(custom_program_error(TapeError::BadProof as u32))
                }
            },
        )
        .await;

        assert!(matches!(
            result,
            Err(VoteError::StaleProof {
                track: actual,
                polls: 3,
                ..
            }) if actual == track
        ));
        assert_eq!(*fetch_calls.lock().unwrap(), 3);
        assert_eq!(*submit_calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn retry_does_not_retry_non_bad_proof_errors() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Registered, 1);
        let fetch_calls = Arc::new(Mutex::new(0usize));
        let submit_calls = Arc::new(Mutex::new(0usize));
        let fetch_calls_clone = Arc::clone(&fetch_calls);
        let submit_calls_clone = Arc::clone(&submit_calls);

        let result = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(0),
            0,
            initial_proof,
            fast_retry_config(4, 3),
            move || {
                let calls = Arc::clone(&fetch_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Ok(make_proof(TrackState::Registered, 2))
                }
            },
            move |_proof| {
                let calls = Arc::clone(&submit_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Err(RpcError::Timeout(Duration::from_secs(5)))
                }
            },
        )
        .await;

        assert!(matches!(result, Err(VoteError::Rpc(RpcError::Timeout(_)))));
        assert_eq!(*fetch_calls.lock().unwrap(), 0);
        assert_eq!(*submit_calls.lock().unwrap(), 1);
    }

    #[test]
    fn styled_receipts_for_propose_and_cast() {
        let propose = ProposeOutput {
            description: "eviction of Node111".to_string(),
            epoch: 42,
            already_proposed: false,
            txid: Some("TxPropose111".to_string()),
        };
        let lines: Vec<String> = propose
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "  ✓ proposal submitted",
                "    epoch   42",
                "    target  eviction of Node111",
                "    tx      TxPropose111",
            ]
        );

        let landed = CastOutput {
            epoch: 42,
            target: Some("eviction of Node111".to_string()),
            votes: vec![GroupVoteResult {
                group: 0,
                spool_index: 2,
                status: "vote submitted".to_string(),
                txid: Some("TxVote111".to_string()),
            }],
            signed_groups: 3,
            total_groups: 4,
            landed: true,
            already_invalidated: false,
        };
        let landed_lines: Vec<String> = landed
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            landed_lines,
            [
                "  ✓ vote landed   3/4 groups",
                "    epoch   42",
                "    target  eviction of Node111",
                "    group   0 (spool 2) · vote submitted",
                "    tx      TxVote111",
            ]
        );

        let pending = CastOutput {
            epoch: 42,
            target: Some("eviction of Node111".to_string()),
            votes: vec![
                GroupVoteResult {
                    group: 0,
                    spool_index: 1,
                    status: "vote submitted".to_string(),
                    txid: Some("TxA".to_string()),
                },
                GroupVoteResult {
                    group: 1,
                    spool_index: 0,
                    status: "already signed".to_string(),
                    txid: None,
                },
            ],
            signed_groups: 1,
            total_groups: 4,
            landed: false,
            already_invalidated: false,
        };
        let pending_lines: Vec<String> = pending
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(pending_lines[0], "  ✓ vote pending   1/4 groups");
        assert!(pending_lines.iter().any(|l| l.contains("group 0 spool 1") && l.contains("TxA")));
        assert!(pending_lines.iter().any(|l| l.contains("group 1 spool 0") && l.contains("already signed")));

        let already_proposed = ProposeOutput {
            description: "eviction of Node111".to_string(),
            epoch: 42,
            already_proposed: true,
            txid: None,
        };
        let already_proposed_lines: Vec<String> = already_proposed
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            already_proposed_lines,
            [
                "  proposal already submitted",
                "    epoch   42",
                "    target  eviction of Node111",
            ]
        );

        let already_signed = CastOutput {
            epoch: 42,
            target: Some("eviction of Node111".to_string()),
            votes: vec![GroupVoteResult {
                group: 0,
                spool_index: 2,
                status: "already signed".to_string(),
                txid: None,
            }],
            signed_groups: 2,
            total_groups: 4,
            landed: false,
            already_invalidated: false,
        };
        let already_signed_lines: Vec<String> = already_signed
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            already_signed_lines,
            [
                "  vote pending   2/4 groups",
                "    epoch   42",
                "    target  eviction of Node111",
                "    group   0 (spool 2) · already signed",
            ]
        );

        let already_invalidated = CastOutput {
            epoch: 42,
            target: Some("invalidation of track Track111".to_string()),
            votes: Vec::new(),
            signed_groups: 0,
            total_groups: 4,
            landed: true,
            already_invalidated: true,
        };
        let already_invalidated_lines: Vec<String> = already_invalidated
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            already_invalidated_lines,
            [
                "  track already invalidated",
                "    epoch   42",
                "    target  invalidation of track Track111",
            ]
        );
    }
}
