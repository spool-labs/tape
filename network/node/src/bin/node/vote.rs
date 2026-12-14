//! Manual operator CLI for proposing and casting direct eviction, standby, and invalidation votes.

use std::fs;
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::ParseIntError;
use std::path::PathBuf;
use std::time::Duration;

use bytemuck::Zeroable;
use clap::{Args, Subcommand};
use reqwest::Client;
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
use tape_core::bft::is_supermajority;
use tape_core::encoding::ErasureCode;
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::system::{invalidation_vote_hash, standby_vote_hash};
use tape_core::track::types::{CompressedTrackProof, PackedTrackProof};
use tape_core::types::{BitmapRead, BitmapView, EpochNumber, SpoolIndex, bytes_for_members};
use tape_crypto::signer::Signer;
use tape_crypto::tx::Txid;
use tape_crypto::{Address, Hash};
use tape_node::config::node::{ConfigError, NodeConfig};
use tape_node::core::chain_tx::{TxRejectionKind, classify_rejection};
use tape_node::core::error::NodeError;
use tape_peer_tls::install_default_provider;
use tape_protocol::api::{TrackProofResponse, track_proof_url};
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};

const PROOF_FETCH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_ERROR_BODY_BYTES: usize = 256;
const DEFAULT_MAX_SUBMIT_ATTEMPTS: usize = 4;
const DEFAULT_MAX_REFRESH_POLLS: usize = 6;
const DEFAULT_INITIAL_REFRESH_DELAY: Duration = Duration::from_millis(500);
const DEFAULT_STALE_POLL_DELAY: Duration = Duration::from_millis(750);

/// Arguments for `tape-node vote`
#[derive(Args, Debug)]
pub struct VoteArgs {
    /// Vote step to run
    #[command(subcommand)]
    pub action: VoteAction,
}

/// Top-level vote action
#[derive(Debug, Subcommand)]
pub enum VoteAction {
    /// Open an eviction, standby, or invalidation `Proposal` account on chain
    Propose {
        /// Kind of vote to propose
        #[command(subcommand)]
        target: ProposeCommand,
    },
    /// Cast direct on-chain votes for every current-epoch group this node belongs to
    Vote {
        /// Kind of vote to cast
        #[command(subcommand)]
        target: VoteCommand,
    },
}

/// Target selector for `propose invalidate`
#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub struct ProposeInvalidateTarget {
    /// Track account address (base58); fetches proof from node HTTP API
    #[arg(long)]
    pub track: Option<Address>,

    /// Hex-encoded 32-byte `CompressedTrack::get_hash()`
    #[arg(long, value_parser = parse_hash)]
    pub track_hash: Option<Hash>,
}

/// Target selector for `vote invalidate`
#[derive(Args, Debug)]
#[group(required = true, multiple = false)]
pub struct VoteInvalidateTarget {
    /// Track account address (base58); fetches proof from node HTTP API
    #[arg(long)]
    pub track: Option<Address>,

    /// Path to a binary file containing a `PackedTrackProof`
    #[arg(long)]
    pub proof_file: Option<PathBuf>,
}

/// Target subcommands for `propose`
#[derive(Debug, Subcommand)]
pub enum ProposeCommand {
    /// Evict a node from the next epoch
    Evict {
        /// Node account address to evict (base58)
        #[arg(long)]
        node: Address,
    },
    /// Vote a standby node for a live spool of the current epoch
    Standby {
        /// Standby node account address (base58)
        #[arg(long)]
        standby: Address,

        /// Live spool index in the current epoch
        #[arg(long, value_parser = parse_spool_index)]
        spool: SpoolIndex,
    },
    /// Propose invalidation of a track by address or leaf hash (hex)
    Invalidate {
        #[command(flatten)]
        target: ProposeInvalidateTarget,

        /// Node HTTP base URL for fetching track proofs (defaults to local http.listen)
        #[arg(long)]
        node_url: Option<String>,
    },
}

/// Target subcommands for `vote`
#[derive(Debug, Subcommand)]
pub enum VoteCommand {
    /// Evict a node from the next epoch
    Evict {
        /// Node account address to evict (base58)
        #[arg(long)]
        node: Address,
    },
    /// Vote a standby node for a live spool of the current epoch
    Standby {
        /// Standby node account address (base58)
        #[arg(long)]
        standby: Address,

        /// Live spool index in the current epoch
        #[arg(long, value_parser = parse_spool_index)]
        spool: SpoolIndex,
    },
    /// Cast a direct invalidation vote using a track address or packed `CompressedTrackProof` file
    Invalidate {
        #[command(flatten)]
        target: VoteInvalidateTarget,

        /// Node HTTP base URL for fetching track proofs (defaults to local http.listen)
        #[arg(long)]
        node_url: Option<String>,
    },
}

/// Target of a manual eviction, standby, or invalidation vote
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VoteTarget {
    /// Evict a node from the next epoch
    Evict { node: Address },
    /// Vote a standby node for one live spool of the current epoch
    Standby { standby: Address, spool: SpoolIndex },
    /// Invalidate a track leaf by its hash (propose) or full Merkle proof (vote)
    Invalidate {
        track_hash: Hash,
        proof: Option<CompressedTrackProof>,
    },
}

/// Resolved vote command before fetching any dynamic track proof
enum VoteRequest {
    Static(Box<VoteTarget>),
    TrackInvalidation { track: Address, node_url: String },
}

/// Retry controls for active-tape `VoteInvalidation` proof refreshes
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

/// Outcome of one invalidation vote submission with stale-proof retry handling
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

/// Errors produced by `tape-node vote`
#[derive(Debug, Error)]
pub enum VoteError {
    #[error("{0}")]
    Config(#[from] ConfigError),

    #[error("{0}")]
    Node(#[from] NodeError),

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

/// Run one `tape-node vote` command
pub fn run(config_path: &str, rpc_url: Option<String>, args: VoteArgs) -> Result<(), VoteError> {
    let config = load_config(config_path, rpc_url)?;
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(VoteError::Runtime)?;

    runtime.block_on(run_async(&config, args))
}

/// Find a signer's spool position within a live group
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

async fn run_async(config: &NodeConfig, args: VoteArgs) -> Result<(), VoteError> {
    match args.action {
        VoteAction::Propose { target } => {
            let resolved = resolve_propose_target(config, target).await?;
            run_propose(config, resolved).await
        }
        VoteAction::Vote { target } => run_vote(config, request_from_vote(config, target)?).await,
    }
}

async fn run_propose(config: &NodeConfig, target: VoteTarget) -> Result<(), VoteError> {
    let keypair = config.load_node_keypair()?;
    let fee_payer: Address = keypair.pubkey().into();
    let rpc = build_rpc_client(config)?;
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

    match rpc
        .send_instructions_with_compute_unit_limit(&keypair, compute_unit_limit, vec![ix])
        .await
    {
        Ok(txid) => {
            print_proposed(target, current_epoch, Some(&txid.to_string()));
            Ok(())
        }
        Err(error) if is_already_proposed(&error) => {
            print_proposed(target, current_epoch, None);
            Ok(())
        }
        Err(error) => Err(VoteError::Rpc(error)),
    }
}

async fn run_vote(config: &NodeConfig, request: VoteRequest) -> Result<(), VoteError> {
    let keypair = config.load_node_keypair()?;
    let vote_keypair = config.load_vote_keypair()?;
    let fee_payer: Address = keypair.pubkey().into();
    let vote_authority: Address = vote_keypair.pubkey().into();
    let (signer, _) = node_pda(fee_payer);

    let rpc = build_rpc_client(config)?;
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
                println!("track {track}: already invalidated");
                return Ok(());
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

    let extra_signers: Vec<&dyn Signer> = if vote_authority == fee_payer {
        Vec::new()
    } else {
        vec![&vote_keypair]
    };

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
                        fee_payer,
                        vote_authority,
                        current_epoch,
                        group,
                        spool_index,
                        proof,
                    );
                    rpc.simulate_then_send_with_signers_and_compute_unit_limit(
                        &keypair,
                        &extra_signers,
                        VOTE_INVALIDATION_CU,
                        vec![ix],
                    )
                },
            )
            .await?;

            match outcome {
                InvalidationVoteOutcome::Submitted { txid, proof } => {
                    println!(
                        "group {} spool {}: vote submitted (tx {txid})",
                        group.0, spool_index
                    );
                    target = VoteTarget::Invalidate {
                        track_hash: proof.state.get_hash(),
                        proof: Some(proof),
                    };
                }
                InvalidationVoteOutcome::AlreadySigned { proof } => {
                    println!("group {} spool {}: already signed", group.0, spool_index);
                    target = VoteTarget::Invalidate {
                        track_hash: proof.state.get_hash(),
                        proof: Some(proof),
                    };
                }
                InvalidationVoteOutcome::AlreadyInvalidated => {
                    println!(
                        "group {} spool {}: track {track} already invalidated",
                        group.0, spool_index
                    );
                    return Ok(());
                }
            }
            continue;
        }

        let (ix, compute_unit_limit) = match target {
            VoteTarget::Evict { node } => (
                build_vote_eviction_ix(
                    fee_payer,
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
                    fee_payer,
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
                    fee_payer,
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
            .simulate_then_send_with_signers_and_compute_unit_limit(
                &keypair,
                &extra_signers,
                compute_unit_limit,
                vec![ix],
            )
            .await
        {
            Ok(txid) => {
                println!(
                    "group {} spool {}: vote submitted (tx {txid})",
                    group.0, spool_index
                );
            }
            Err(error) if is_already_signed(&error) => {
                println!("group {} spool {}: already signed", group.0, spool_index);
            }
            Err(error) if is_already_invalidated(&error) => {
                println!(
                    "group {} spool {}: track already invalidated",
                    group.0, spool_index
                );
                return Ok(());
            }
            Err(error) => return Err(VoteError::Rpc(error)),
        }
    }

    let signed_groups =
        fetch_signed_groups(&rpc, current_epoch, epoch.total_groups, target).await?;
    let landed = match target {
        VoteTarget::Invalidate { .. } => signed_groups >= 1,
        _ => is_supermajority(signed_groups, epoch.total_groups),
    };
    if landed {
        println!("vote landed ({signed_groups}/{} groups)", epoch.total_groups);
    } else {
        println!(
            "vote pending ({signed_groups}/{} groups)",
            epoch.total_groups
        );
    }

    Ok(())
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

                println!(
                    "group {} spool {}: proof went stale (BadProof) on attempt {attempt}/{max_attempts}, refreshing track proof",
                    group.0, spool_index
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

fn load_config(config_path: &str, rpc_url: Option<String>) -> Result<NodeConfig, VoteError> {
    let mut config = NodeConfig::from_yaml_file(config_path)?;
    if let Some(rpc_url) = rpc_url {
        config.solana.rpc = vec![rpc_url];
    }
    Ok(config)
}

fn build_rpc_client(config: &NodeConfig) -> Result<RpcClient<SolanaRpc>, VoteError> {
    let rpc_config = RpcConfig {
        endpoints: config.solana.rpc.clone(),
        strategy: config.solana.rpc_strategy,
        ..RpcConfig::default()
    };
    RpcClient::new(rpc_config).map_err(VoteError::Rpc)
}

fn build_http_client() -> Result<Client, VoteError> {
    install_default_provider();
    Client::builder()
        .timeout(PROOF_FETCH_TIMEOUT)
        .build()
        .map_err(|source| VoteError::HttpClient(source.to_string()))
}

fn resolve_node_url(config: &NodeConfig, override_url: Option<&str>) -> String {
    if let Some(url) = override_url {
        return url.trim().trim_end_matches('/').to_string();
    }
    local_node_url(config.http.listen)
}

fn local_node_url(listen: SocketAddr) -> String {
    match listen {
        SocketAddr::V4(address) => {
            let host = if address.ip().is_unspecified() {
                Ipv4Addr::LOCALHOST
            } else {
                *address.ip()
            };
            format!("http://{host}:{}", address.port())
        }
        SocketAddr::V6(address) => {
            let host = if address.ip().is_unspecified() {
                Ipv6Addr::LOCALHOST
            } else {
                *address.ip()
            };
            format!("http://[{host}]:{}", address.port())
        }
    }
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
    config: &NodeConfig,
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
    config: &NodeConfig,
    command: VoteCommand,
) -> Result<VoteRequest, VoteError> {
    match command {
        VoteCommand::Evict { node } => Ok(VoteRequest::Static(Box::new(VoteTarget::Evict { node }))),
        VoteCommand::Standby { standby, spool } => {
            Ok(VoteRequest::Static(Box::new(VoteTarget::Standby { standby, spool })))
        }
        VoteCommand::Invalidate { target, node_url } => {
            if let Some(proof_file) = target.proof_file {
                let bytes = fs::read(&proof_file).map_err(|source| VoteError::ProofFile {
                    path: proof_file.display().to_string(),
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

fn print_proposed(target: VoteTarget, epoch: EpochNumber, txid: Option<&str>) {
    let description = match target {
        VoteTarget::Evict { node } => format!("eviction for {node}"),
        VoteTarget::Standby { standby, spool } => {
            format!("standby {standby} for spool {}", spool.0)
        }
        VoteTarget::Invalidate { track_hash, .. } => format!("invalidation for {track_hash}"),
    };
    match txid {
        Some(txid) => println!("proposed {description} in epoch {} (tx {txid})", epoch.0),
        None => println!("{description} already proposed in epoch {}", epoch.0),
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
            message: format!("custom program error: {code:#x}"),
            simulated: true,
        }
    }

    fn fast_retry_config(max_submit_attempts: usize, max_refresh_polls: usize) -> InvalidationRetryConfig {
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

        let first = find_signer_position(&group, members[0].0, params.profile);
        let last_active = find_signer_position(&group, members[width - 1].0, params.profile);
        let past_width = find_signer_position(&group, members[width].0, params.profile);
        let missing = find_signer_position(&group, outsider, params.profile);

        assert_eq!(first, Some(0));
        assert_eq!(last_active, Some(width - 1));
        assert_eq!(past_width, None);
        assert_eq!(missing, None);
    }

    // Target validation rejects spool 0 and out-of-range spool indices.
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
        assert!(validate_target(
            VoteTarget::Standby {
                standby: Address::new_unique(),
                spool: GroupIndex(1).spool_at(params.n() - 1),
            },
            2,
            params.profile,
        )
        .is_ok());
    }

    #[test]
    fn cli_propose_invalidate_parsing() {
        let track = Address::new_unique();
        let track_str = track.to_string();
        let hash_hex = "ab".repeat(32);

        // --track with default node URL
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "propose",
            "invalidate",
            "--track",
            &track_str,
        ])
        .expect("parse propose invalidate --track");
        match parsed.vote.action {
            VoteAction::Propose {
                target: ProposeCommand::Invalidate { target, node_url },
            } => {
                assert_eq!(target.track, Some(track));
                assert_eq!(target.track_hash, None);
                assert_eq!(node_url, None);
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // --track with explicit --node-url
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "propose",
            "invalidate",
            "--track",
            &track_str,
            "--node-url",
            "http://10.0.0.8:3420",
        ])
        .expect("parse propose invalidate --track --node-url");
        match parsed.vote.action {
            VoteAction::Propose {
                target: ProposeCommand::Invalidate { target, node_url },
            } => {
                assert_eq!(target.track, Some(track));
                assert_eq!(target.track_hash, None);
                assert_eq!(node_url.as_deref(), Some("http://10.0.0.8:3420"));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // legacy --track-hash
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "propose",
            "invalidate",
            "--track-hash",
            &hash_hex,
        ])
        .expect("parse propose invalidate --track-hash");
        match parsed.vote.action {
            VoteAction::Propose {
                target: ProposeCommand::Invalidate { target, .. },
            } => {
                assert_eq!(target.track, None);
                assert_eq!(target.track_hash, Some(Hash([0xab; 32])));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // missing both is rejected
        assert!(TestVoteCli::try_parse_from(["vote", "propose", "invalidate"]).is_err());

        // passing both is mutually exclusive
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
    }

    #[test]
    fn cli_vote_invalidate_parsing() {
        let track = Address::new_unique();
        let track_str = track.to_string();

        // --track with explicit --node-url
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "vote",
            "invalidate",
            "--track",
            &track_str,
            "--node-url",
            "http://127.0.0.1:4420",
        ])
        .expect("parse vote invalidate --track");
        match parsed.vote.action {
            VoteAction::Vote {
                target: VoteCommand::Invalidate { target, node_url },
            } => {
                assert_eq!(target.track, Some(track));
                assert_eq!(target.proof_file, None);
                assert_eq!(node_url.as_deref(), Some("http://127.0.0.1:4420"));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // legacy --proof-file
        let parsed = TestVoteCli::try_parse_from([
            "vote",
            "vote",
            "invalidate",
            "--proof-file",
            "/tmp/proof.bin",
        ])
        .expect("parse vote invalidate --proof-file");
        match parsed.vote.action {
            VoteAction::Vote {
                target: VoteCommand::Invalidate { target, node_url },
            } => {
                assert_eq!(target.track, None);
                assert_eq!(target.proof_file, Some(PathBuf::from("/tmp/proof.bin")));
                assert_eq!(node_url, None);
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // missing both is rejected
        assert!(TestVoteCli::try_parse_from(["vote", "vote", "invalidate"]).is_err());

        // passing both is mutually exclusive
        assert!(
            TestVoteCli::try_parse_from([
                "vote",
                "vote",
                "invalidate",
                "--track",
                &track_str,
                "--proof-file",
                "/tmp/proof.bin",
            ])
            .is_err()
        );
    }

    #[test]
    fn resolve_node_url_from_config_and_override() {
        let mut config = NodeConfig::default();

        // 0.0.0.0:PORT maps to http://127.0.0.1:PORT
        config.http.listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 3420);
        assert_eq!(resolve_node_url(&config, None), "http://127.0.0.1:3420");

        // [::]:PORT maps to http://[::1]:PORT
        config.http.listen = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 3421);
        assert_eq!(resolve_node_url(&config, None), "http://[::1]:3421");

        // explicit IPv4 stays verbatim
        config.http.listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 1, 9)), 8080);
        assert_eq!(resolve_node_url(&config, None), "http://10.0.1.9:8080");

        // explicit IPv6 stays bracketed
        config.http.listen = SocketAddr::new(
            IpAddr::V6("2001:db8::5".parse().expect("ipv6")),
            9090,
        );
        assert_eq!(resolve_node_url(&config, None), "http://[2001:db8::5]:9090");

        // explicit --node-url override wins and strips trailing slash
        assert_eq!(
            resolve_node_url(&config, Some("http://node.internal:3420/")),
            "http://node.internal:3420"
        );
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

        let certified = make_proof(TrackState::Certified, 4);
        assert_eq!(
            validate_propose_proof(track, certified).expect("certified track valid"),
            certified.state.get_hash()
        );

        let invalidated = make_proof(TrackState::Invalidated, 5);
        assert!(matches!(
            validate_propose_proof(track, invalidated),
            Err(VoteError::AlreadyInvalidated { track: actual }) if actual == track
        ));

        assert!(matches!(
            decode_track_proof_response("http://127.0.0.1:3420/v1/tracks/x/proof", &[1, 2, 3]),
            Err(VoteError::ProofFetch { .. })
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
            message: "Transaction simulation failed: Error processing Instruction 1: custom program error: 0x70".to_string(),
            simulated: true,
        };
        assert!(is_bad_proof(&flattened_bad_proof));

        let already_invalidated = custom_program_error(TapeError::AlreadyInvalidated as u32);
        assert!(is_already_invalidated(&already_invalidated));
        assert!(!is_bad_proof(&already_invalidated));

        let already_signed = custom_program_error(TapeError::AlreadySigned as u32);
        assert!(is_already_signed(&already_signed));
        assert!(!is_bad_proof(&already_signed));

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

        // Local node returns identical proof twice (1-2 slots behind RPC), then updated proof.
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
        // Only 2 submit attempts used (identical polls did not burn attempts), 3 fetches total.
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
    async fn retry_stops_cleanly_on_rpc_already_invalidated() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Registered, 1);
        let fetch_calls = Arc::new(Mutex::new(0usize));
        let fetch_calls_clone = Arc::clone(&fetch_calls);

        let outcome = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(0),
            0,
            initial_proof,
            fast_retry_config(4, 4),
            move || {
                let calls = Arc::clone(&fetch_calls_clone);
                async move {
                    *calls.lock().unwrap() += 1;
                    Ok(initial_proof)
                }
            },
            |_proof| async move { Err(custom_program_error(TapeError::AlreadyInvalidated as u32)) },
        )
        .await
        .expect("rpc already invalidated should finish cleanly");

        assert_eq!(outcome, InvalidationVoteOutcome::AlreadyInvalidated);
        assert_eq!(*fetch_calls.lock().unwrap(), 0);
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
    async fn retry_bounds_submit_attempts_on_persistent_bad_proof() {
        let track = Address::new_unique();
        let initial_proof = make_proof(TrackState::Registered, 1);
        let next_seed = Arc::new(Mutex::new(2u8));
        let submit_calls = Arc::new(Mutex::new(0usize));
        let next_seed_clone = Arc::clone(&next_seed);
        let submit_calls_clone = Arc::clone(&submit_calls);

        let result = submit_invalidation_vote_with_retry(
            track,
            GroupIndex(0),
            0,
            initial_proof,
            fast_retry_config(4, 2),
            move || {
                let seed = Arc::clone(&next_seed_clone);
                async move {
                    let mut current = seed.lock().unwrap();
                    let value = *current;
                    *current += 1;
                    Ok(make_proof(TrackState::Registered, value))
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

        assert!(matches!(result, Err(VoteError::Rpc(_))));
        assert_eq!(*submit_calls.lock().unwrap(), 4);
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
}
