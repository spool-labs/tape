//! Manual operator CLI for proposing, signing, and submitting eviction and standby votes

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::num::ParseIntError;
use std::path::PathBuf;

use bytemuck::Zeroable;
use clap::{Args, Subcommand};
use thiserror::Error;
use tokio::runtime::Builder;

use tape_api::compute::{
    PROPOSE_EVICTION_CU, PROPOSE_STANDBY_CU, VOTE_EVICTION_CU, VOTE_STANDBY_CU,
};
use tape_api::dynamic::DynamicState;
use tape_api::errors::TapeError;
use tape_api::instruction::{
    build_propose_eviction_ix, build_propose_standby_ix, build_vote_eviction_ix,
    build_vote_standby_ix,
};
use tape_api::program::tapedrive::{eviction_vote_pda, node_pda, standby_vote_pda};
use tape_api::state::{Group, Vote};
use tape_core::bft::is_supermajority;
use tape_core::bls::BlsSignature;
use tape_core::cert::{NodeEvictMessage, StandbyVoteMessage, standby_vote_hash};
use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::thresholds::NetworkParams;
use tape_core::types::{BitmapRead, BitmapView, EpochNumber, SpoolBitmap, SpoolIndex, bytes_for_members};
use tape_crypto::bls12254::min_sig::G1CompressedPoint;
use tape_crypto::{Address, Hash};
use tape_node::config::node::{ConfigError, NodeConfig};
use tape_node::core::chain_tx::{TxRejectionKind, classify_rejection};
use tape_node::core::error::NodeError;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};

const EVICT_KIND: &str = "evict";
const STANDBY_KIND: &str = "standby";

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
    /// Open an eviction or standby vote account on chain
    Propose {
        /// Kind of vote to propose
        #[command(subcommand)]
        target: TargetCommand,
    },
    /// Sign a vote share with this node's BLS key
    Sign {
        /// Kind of vote to sign
        #[command(subcommand)]
        target: TargetCommand,
    },
    /// Aggregate valid shares per group and submit vote transactions
    Submit {
        /// Kind of vote to submit
        #[command(subcommand)]
        target: SubmitCommand,
    },
}

/// Target subcommands shared by propose and sign
#[derive(Debug, Subcommand)]
pub enum TargetCommand {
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
}

/// Target subcommands for submit
#[derive(Debug, Subcommand)]
pub enum SubmitCommand {
    /// Submit eviction vote aggregates
    Evict {
        /// Node account address to evict (base58)
        #[arg(long)]
        node: Address,

        /// File containing one signed share per line
        #[arg(long)]
        shares: PathBuf,
    },
    /// Submit standby vote aggregates
    Standby {
        /// Standby node account address (base58)
        #[arg(long)]
        standby: Address,

        /// Live spool index in the current epoch
        #[arg(long, value_parser = parse_spool_index)]
        spool: SpoolIndex,

        /// File containing one signed share per line
        #[arg(long)]
        shares: PathBuf,
    },
}

/// Target of a manual eviction or standby vote
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VoteTarget {
    /// Evict a node from the next epoch
    Evict {
        /// Node account address being evicted
        node: Address,
    },
    /// Vote a standby node for one live spool of the current epoch
    Standby {
        /// Standby node account address
        standby: Address,
        /// Live spool index in the current epoch
        spool: SpoolIndex,
    },
}

/// One operator's signed vote share
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VoteShare {
    /// Epoch the share was signed in
    pub epoch: EpochNumber,
    /// Target covered by the signature
    pub target: VoteTarget,
    /// Signer's Node account address
    pub signer: Address,
    /// Compressed BLS signature over the epoch vote message
    pub signature: BlsSignature,
}

/// One group's ready aggregate vote
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupVote {
    /// Live group index in the current epoch
    pub group: GroupIndex,
    /// Signer positions within the group
    pub bitmap: SpoolBitmap,
    /// Aggregated BLS signature over the group's signers
    pub signature: BlsSignature,
    /// Number of valid signers included in the aggregate
    pub signer_count: u64,
}

/// One group that did not reach the per-group signature threshold
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShortGroup {
    /// Live group index in the current epoch
    pub group: GroupIndex,
    /// Valid shares verified for this group
    pub valid_shares: u64,
    /// Required valid shares to submit
    pub required: u64,
}

/// Result of verifying and aggregating shares across all live groups
#[derive(Debug, Eq, PartialEq)]
pub struct CollectedVotes {
    /// Groups that met the threshold and are ready to submit
    pub ready: Vec<GroupVote>,
    /// Groups that fell below the threshold
    pub short: Vec<ShortGroup>,
    /// Shares skipped because their epoch, kind, or target differed
    pub dropped: u64,
    /// Matching shares whose signature failed verification
    pub invalid_signatures: u64,
}

/// Errors produced by `tape-node vote`
#[derive(Debug, Error)]
pub enum VoteError {
    /// Node configuration loading failed
    #[error("{0}")]
    Config(#[from] ConfigError),

    /// Keypair loading failed
    #[error("{0}")]
    Node(#[from] NodeError),

    /// Tokio runtime failed to start
    #[error("failed to build async runtime: {0}")]
    Runtime(io::Error),

    /// Reading the shares file failed
    #[error("failed to read shares from {path}: {source}")]
    ReadShares {
        /// Path that failed to read
        path: String,
        /// Underlying IO error
        source: io::Error,
    },

    /// RPC query or transaction failed
    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),

    /// System account parameters could not be decoded
    #[error("invalid system parameters: {0}")]
    InvalidSystem(String),

    /// Vote account on chain could not be decoded
    #[error("invalid vote account: {0}")]
    InvalidVoteAccount(String),

    /// Current epoch has no live groups
    #[error("epoch {} has no live groups", epoch.0)]
    NoLiveGroups {
        /// Epoch number with zero live groups
        epoch: EpochNumber,
    },

    /// Target address is the zero address
    #[error("target address must be nonzero")]
    ZeroAddress,

    /// Requested spool is outside the current epoch's live spools
    #[error("spool {} is outside {} live groups of width {group_size}", spool.0, total_groups)]
    InvalidSpool {
        /// Requested spool index
        spool: SpoolIndex,
        /// Live group count in the current epoch
        total_groups: u64,
        /// Active spools per group
        group_size: u64,
    },

    /// Signer does not hold any spool in the current epoch
    #[error("node {signer} holds no spool in epoch {}", epoch.0)]
    NotHolder {
        /// Signer's Node account address
        signer: Address,
        /// Current epoch number
        epoch: EpochNumber,
    },

    /// Loaded BLS key does not match the on-chain group entry
    #[error("loaded BLS key does not match group {} position {position}", group.0)]
    BlsKeyMismatch {
        /// Group index where the mismatch was found
        group: GroupIndex,
        /// Position within the group
        position: usize,
    },

    /// BLS signing or aggregation failed
    #[error("bls operation failed: {0}")]
    Bls(String),

    /// Share line could not be parsed
    #[error("line {line}: {reason}")]
    InvalidShare {
        /// 1-based line number
        line: usize,
        /// Parse failure detail
        reason: String,
    },
}

impl VoteShare {
    /// Format one share line for operators to exchange as plain text
    pub fn format_line(&self) -> String {
        let signature = hex::encode(self.signature.0.0);
        match self.target {
            VoteTarget::Evict { node } => {
                format!("{EVICT_KIND} {} {node} {} {signature}", self.epoch.0, self.signer)
            }
            VoteTarget::Standby { standby, spool } => {
                format!(
                    "{STANDBY_KIND} {} {standby} {} {} {signature}",
                    self.epoch.0, spool.0, self.signer
                )
            }
        }
    }

    /// Parse one plain-text share line
    pub fn parse_line(line: &str) -> Result<Self, String> {
        let parts: Vec<&str> = line.split_whitespace().collect();
        match parts.as_slice() {
            [EVICT_KIND, epoch_text, node_text, signer_text, signature_text] => {
                let epoch = parse_epoch_token(epoch_text)?;
                let node = parse_address_token("node", node_text)?;
                let signer = parse_address_token("signer", signer_text)?;
                let signature = parse_signature_token(signature_text)?;
                Ok(Self {
                    epoch,
                    target: VoteTarget::Evict { node },
                    signer,
                    signature,
                })
            }
            [STANDBY_KIND, epoch_text, standby_text, spool_text, signer_text, signature_text] => {
                let epoch = parse_epoch_token(epoch_text)?;
                let standby = parse_address_token("standby", standby_text)?;
                let spool = parse_spool_token(spool_text)?;
                let signer = parse_address_token("signer", signer_text)?;
                let signature = parse_signature_token(signature_text)?;
                Ok(Self {
                    epoch,
                    target: VoteTarget::Standby { standby, spool },
                    signer,
                    signature,
                })
            }
            _ => Err(
                "expected 'evict <epoch> <node> <signer> <signature>' or 'standby <epoch> <standby> <spool> <signer> <signature>'"
                    .into(),
            ),
        }
    }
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

/// Parse every non-empty, non-comment share line from a shares file
pub fn parse_shares(contents: &str) -> Result<Vec<VoteShare>, VoteError> {
    let mut shares = Vec::new();
    for (index, raw_line) in contents.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let share = VoteShare::parse_line(trimmed).map_err(|reason| VoteError::InvalidShare {
            line: index + 1,
            reason,
        })?;
        shares.push(share);
    }
    Ok(shares)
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

/// Filter shares to one epoch and target, verify them per group, and aggregate ready groups
pub fn collect_group_votes(
    shares: &[VoteShare],
    epoch: EpochNumber,
    nonce: Hash,
    target: VoteTarget,
    groups: &[Group],
    params: NetworkParams,
) -> Result<CollectedVotes, VoteError> {
    let mut matching = Vec::new();
    let mut dropped = 0u64;
    for share in shares {
        if share.epoch == epoch && share.target == target {
            matching.push(*share);
        } else {
            dropped += 1;
        }
    }

    let message = vote_message(epoch, nonce, target);
    let required = params.thresholds.evict;
    let mut ready = Vec::new();
    let mut short = Vec::new();
    let mut invalid_signatures = 0u64;

    for group in groups {
        let mut verified: BTreeMap<usize, BlsSignature> = BTreeMap::new();
        for share in &matching {
            let Some(position) = find_signer_position(group, share.signer, params.profile) else {
                continue;
            };
            if verified.contains_key(&position) {
                continue;
            }
            let pubkey = group.spools[position].bls_pubkey;
            if share.signature.verify_aggregate(&message, &[pubkey]).is_ok() {
                verified.insert(position, share.signature);
            } else {
                invalid_signatures += 1;
            }
        }

        let valid_shares = verified.len() as u64;
        if valid_shares >= required {
            let mut indices = Vec::with_capacity(verified.len());
            let mut partials = Vec::with_capacity(verified.len());
            for (position, signature) in verified {
                indices.push(position);
                partials.push(signature);
            }
            let aggregate = BlsSignature::aggregate(&partials)
                .map_err(|error| VoteError::Bls(format!("{error:?}")))?;
            ready.push(GroupVote {
                group: group.id,
                bitmap: SpoolBitmap::from_indices(&indices),
                signature: aggregate,
                signer_count: valid_shares,
            });
        } else {
            short.push(ShortGroup {
                group: group.id,
                valid_shares,
                required,
            });
        }
    }

    Ok(CollectedVotes {
        ready,
        short,
        dropped,
        invalid_signatures,
    })
}

async fn run_async(config: &NodeConfig, args: VoteArgs) -> Result<(), VoteError> {
    match args.action {
        VoteAction::Propose { target } => run_propose(config, target_from_command(target)).await,
        VoteAction::Sign { target } => run_sign(config, target_from_command(target)).await,
        VoteAction::Submit { target } => {
            let (vote_target, shares_path) = submit_from_command(target);
            run_submit(config, vote_target, shares_path).await
        }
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

async fn run_sign(config: &NodeConfig, target: VoteTarget) -> Result<(), VoteError> {
    let keypair = config.load_node_keypair()?;
    let bls_keypair = config.load_bls_keypair()?;
    let bls_pubkey = bls_keypair
        .public_key()
        .map_err(|error| VoteError::Bls(format!("{error:?}")))?;
    let authority: Address = keypair.pubkey().into();
    let (signer, _) = node_pda(authority);

    let rpc = build_rpc_client(config)?;
    let system = rpc.get_system().await?;
    let current_epoch = system.current_epoch;
    let params = system
        .params()
        .map_err(|error| VoteError::InvalidSystem(error.to_string()))?;
    let epoch = rpc.get_epoch(current_epoch).await?;
    if epoch.total_groups == 0 {
        return Err(VoteError::NoLiveGroups { epoch: current_epoch });
    }
    validate_target(target, epoch.total_groups, params.profile)?;

    // This CLI runs independently of any live node block stream, so it reads
    // the current epoch's Group accounts directly over RPC.
    let groups = rpc.get_groups(current_epoch, epoch.total_groups).await?;
    let mut signer_groups = Vec::new();
    for group in &groups {
        if let Some(position) = find_signer_position(group, signer, params.profile) {
            if group.spools[position].bls_pubkey != bls_pubkey {
                return Err(VoteError::BlsKeyMismatch {
                    group: group.id,
                    position,
                });
            }
            signer_groups.push(group.id.0);
        }
    }

    if signer_groups.is_empty() {
        return Err(VoteError::NotHolder {
            signer,
            epoch: current_epoch,
        });
    }

    let message = vote_message(current_epoch, epoch.nonce, target);
    let signature = bls_keypair
        .sign(&message)
        .map_err(|error| VoteError::Bls(format!("{error:?}")))?;
    let share = VoteShare {
        epoch: current_epoch,
        target,
        signer,
        signature,
    };

    eprintln!(
        "signed epoch {} for groups {:?}",
        current_epoch.0, signer_groups
    );
    println!("{}", share.format_line());
    Ok(())
}

async fn run_submit(
    config: &NodeConfig,
    target: VoteTarget,
    shares_path: PathBuf,
) -> Result<(), VoteError> {
    let contents = fs::read_to_string(&shares_path).map_err(|source| VoteError::ReadShares {
        path: shares_path.display().to_string(),
        source,
    })?;
    let shares = parse_shares(&contents)?;

    let keypair = config.load_node_keypair()?;
    let fee_payer: Address = keypair.pubkey().into();
    let rpc = build_rpc_client(config)?;
    let system = rpc.get_system().await?;
    let current_epoch = system.current_epoch;
    let params = system
        .params()
        .map_err(|error| VoteError::InvalidSystem(error.to_string()))?;
    let epoch = rpc.get_epoch(current_epoch).await?;
    if epoch.total_groups == 0 {
        return Err(VoteError::NoLiveGroups { epoch: current_epoch });
    }
    validate_target(target, epoch.total_groups, params.profile)?;

    // This CLI runs independently of any live node block stream, so it reads
    // the current epoch's Group accounts directly over RPC.
    let groups = rpc.get_groups(current_epoch, epoch.total_groups).await?;
    let collected = collect_group_votes(
        &shares,
        current_epoch,
        epoch.nonce,
        target,
        &groups,
        params,
    )?;

    if collected.dropped > 0 {
        println!(
            "dropped {} share(s) for another epoch or target",
            collected.dropped
        );
    }
    if collected.invalid_signatures > 0 {
        println!(
            "ignored {} share(s) with an invalid signature",
            collected.invalid_signatures
        );
    }

    for vote in &collected.ready {
        let (ix, compute_unit_limit) = match target {
            VoteTarget::Evict { node } => (
                build_vote_eviction_ix(
                    fee_payer,
                    current_epoch,
                    node,
                    vote.group,
                    vote.bitmap,
                    vote.signature,
                ),
                VOTE_EVICTION_CU,
            ),
            VoteTarget::Standby { standby, spool } => (
                build_vote_standby_ix(
                    fee_payer,
                    current_epoch,
                    standby,
                    spool,
                    vote.group,
                    vote.bitmap,
                    vote.signature,
                ),
                VOTE_STANDBY_CU,
            ),
        };

        match rpc
            .send_instructions_with_compute_unit_limit(&keypair, compute_unit_limit, vec![ix])
            .await
        {
            Ok(txid) => {
                println!(
                    "group {}: submitted ({} signers, tx {txid})",
                    vote.group.0, vote.signer_count
                );
            }
            Err(error)
                if matches!(
                    classify_rejection(&error),
                    TxRejectionKind::Program(TapeError::AlreadySigned)
                ) =>
            {
                println!("group {}: already signed", vote.group.0);
            }
            Err(error) => return Err(VoteError::Rpc(error)),
        }
    }

    for short in &collected.short {
        println!(
            "group {}: short ({}/{} valid shares)",
            short.group.0, short.valid_shares, short.required
        );
    }

    let signed_groups = fetch_signed_groups(&rpc, current_epoch, epoch.total_groups, target).await?;
    if is_supermajority(signed_groups, epoch.total_groups) {
        println!("vote landed ({signed_groups}/{} groups)", epoch.total_groups);
    } else {
        println!("vote pending ({signed_groups}/{} groups)", epoch.total_groups);
    }

    Ok(())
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

fn target_from_command(command: TargetCommand) -> VoteTarget {
    match command {
        TargetCommand::Evict { node } => VoteTarget::Evict { node },
        TargetCommand::Standby { standby, spool } => VoteTarget::Standby { standby, spool },
    }
}

fn submit_from_command(command: SubmitCommand) -> (VoteTarget, PathBuf) {
    match command {
        SubmitCommand::Evict { node, shares } => (VoteTarget::Evict { node }, shares),
        SubmitCommand::Standby {
            standby,
            spool,
            shares,
        } => (VoteTarget::Standby { standby, spool }, shares),
    }
}

fn vote_message(epoch: EpochNumber, nonce: Hash, target: VoteTarget) -> Vec<u8> {
    match target {
        VoteTarget::Evict { node } => NodeEvictMessage::new(epoch, nonce, node).to_bytes().to_vec(),
        VoteTarget::Standby { standby, spool } => StandbyVoteMessage::new(epoch, nonce, standby, spool)
            .to_bytes()
            .to_vec(),
    }
}

fn vote_account_address(voting_epoch: EpochNumber, target: VoteTarget) -> Address {
    let target_epoch = voting_epoch.next();
    match target {
        VoteTarget::Evict { node } => eviction_vote_pda(voting_epoch, target_epoch, node).0,
        VoteTarget::Standby { standby, spool } => {
            let vote_hash = standby_vote_hash(standby, spool);
            standby_vote_pda(voting_epoch, target_epoch, vote_hash).0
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
    }
}

fn count_signed_groups(data: &[u8], total_groups: u64) -> Result<u64, VoteError> {
    let bits = usize::try_from(total_groups)
        .map_err(|_| VoteError::InvalidVoteAccount("group count overflows usize".into()))?;
    let header_size = Vote::size_for_capacity(0);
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
    };
    match txid {
        Some(txid) => println!("proposed {description} in epoch {} (tx {txid})", epoch.0),
        None => println!("{description} already proposed in epoch {}", epoch.0),
    }
}

fn parse_spool_index(value: &str) -> Result<SpoolIndex, ParseIntError> {
    value.parse::<u64>().map(SpoolIndex)
}

fn parse_epoch_token(token: &str) -> Result<EpochNumber, String> {
    token
        .parse::<u64>()
        .map(EpochNumber)
        .map_err(|_| format!("invalid epoch '{token}'"))
}

fn parse_spool_token(token: &str) -> Result<SpoolIndex, String> {
    token
        .parse::<u64>()
        .map(SpoolIndex)
        .map_err(|_| format!("invalid spool '{token}'"))
}

fn parse_address_token(label: &str, token: &str) -> Result<Address, String> {
    token
        .parse::<Address>()
        .map_err(|_| format!("invalid {label} address '{token}'"))
}

fn parse_signature_token(token: &str) -> Result<BlsSignature, String> {
    let bytes = hex::decode(token).map_err(|error| format!("invalid signature hex: {error}"))?;
    let array: [u8; 32] = bytes
        .try_into()
        .map_err(|bad: Vec<u8>| format!("expected 32-byte signature, got {} bytes", bad.len()))?;
    Ok(BlsSignature(G1CompressedPoint(array)))
}

#[cfg(test)]
mod tests {
    use tape_core::bls::BlsPrivateKey;
    use tape_core::encoding::{ErasureCode, RSParams};
    use tape_core::thresholds::{NetworkParams, TrustModel};

    use super::*;

    fn small_params() -> NetworkParams {
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        NetworkParams::try_new(profile, TrustModel::Permissionless).expect("4-node group")
    }

    fn make_group(
        epoch: EpochNumber,
        id: GroupIndex,
        members: &[(Address, BlsPrivateKey)],
    ) -> Group {
        let mut group = Group {
            id,
            epoch,
            ..Group::zeroed()
        };
        for (position, (node, key)) in members.iter().enumerate() {
            group.spools[position].node = *node;
            group.spools[position].bls_pubkey = key.public_key().expect("derive pubkey");
        }
        group
    }

    fn sign_share(
        epoch: EpochNumber,
        nonce: Hash,
        target: VoteTarget,
        signer: Address,
        key: &BlsPrivateKey,
    ) -> VoteShare {
        let message = vote_message(epoch, nonce, target);
        let signature = key.sign(&message).expect("sign share");
        VoteShare {
            epoch,
            target,
            signer,
            signature,
        }
    }

    // eviction and standby share lines format and parse back identically
    #[test]
    fn share_round_trip() {
        let key = BlsPrivateKey::from_random();
        let signer = Address::new_unique();
        let epoch = EpochNumber(7);
        let nonce = Hash([0x42; 32]);
        let evict = sign_share(
            epoch,
            nonce,
            VoteTarget::Evict {
                node: Address::new_unique(),
            },
            signer,
            &key,
        );
        let standby = sign_share(
            epoch,
            nonce,
            VoteTarget::Standby {
                standby: Address::new_unique(),
                spool: SpoolIndex(23),
            },
            signer,
            &key,
        );

        let text = format!("# comment\n\n{}\n{}\n", evict.format_line(), standby.format_line());
        let parsed = parse_shares(&text).expect("parse formatted shares");

        assert_eq!(parsed, vec![evict, standby]);
    }

    // signer lookup finds positions below n and ignores positions at or past n
    #[test]
    fn signer_position() {
        let params = small_params();
        let width = params.n();
        let epoch = EpochNumber(3);
        let members: Vec<(Address, BlsPrivateKey)> = (0..=width)
            .map(|_| (Address::new_unique(), BlsPrivateKey::from_random()))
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

    // a group below the eviction threshold is reported as short while a quorum group aggregates
    #[test]
    fn short_group_skipped() {
        let params = small_params();
        let epoch = EpochNumber(5);
        let nonce = Hash([0x11; 32]);
        let target = VoteTarget::Standby {
            standby: Address::new_unique(),
            spool: SpoolIndex(2),
        };
        let group_zero_members: Vec<(Address, BlsPrivateKey)> = (0..params.n())
            .map(|_| (Address::new_unique(), BlsPrivateKey::from_random()))
            .collect();
        let group_one_members: Vec<(Address, BlsPrivateKey)> = (0..params.n())
            .map(|_| (Address::new_unique(), BlsPrivateKey::from_random()))
            .collect();
        let groups = vec![
            make_group(epoch, GroupIndex(0), &group_zero_members),
            make_group(epoch, GroupIndex(1), &group_one_members),
        ];

        let required = params.thresholds.evict as usize;
        let mut shares = Vec::new();
        for (node, key) in &group_zero_members[..required] {
            shares.push(sign_share(epoch, nonce, target, *node, key));
        }
        for (node, key) in &group_one_members[..required - 1] {
            shares.push(sign_share(epoch, nonce, target, *node, key));
        }

        let collected =
            collect_group_votes(&shares, epoch, nonce, target, &groups, params).expect("collect");

        assert_eq!(collected.ready.len(), 1);
        assert_eq!(collected.ready[0].group, GroupIndex(0));
        assert_eq!(collected.ready[0].signer_count, params.thresholds.evict);
        assert_eq!(collected.short.len(), 1);
        assert_eq!(
            collected.short[0],
            ShortGroup {
                group: GroupIndex(1),
                valid_shares: params.thresholds.evict - 1,
                required: params.thresholds.evict,
            }
        );

        let message = vote_message(epoch, nonce, target);
        let pubkeys: Vec<_> = group_zero_members[..required]
            .iter()
            .map(|(_, key)| key.public_key().expect("pubkey"))
            .collect();
        assert!(collected.ready[0]
            .signature
            .verify_aggregate(&message, &pubkeys)
            .is_ok());
    }

    // shares signed for another epoch, kind, or target are dropped before group counting
    #[test]
    fn wrong_epoch_dropped() {
        let params = small_params();
        let epoch = EpochNumber(9);
        let nonce = Hash([0x99; 32]);
        let node = Address::new_unique();
        let target = VoteTarget::Evict { node };
        let members: Vec<(Address, BlsPrivateKey)> = (0..params.n())
            .map(|_| (Address::new_unique(), BlsPrivateKey::from_random()))
            .collect();
        let groups = vec![make_group(epoch, GroupIndex(0), &members)];

        let shares = vec![
            sign_share(epoch.prev(), nonce, target, members[0].0, &members[0].1),
            sign_share(
                epoch,
                nonce,
                VoteTarget::Evict {
                    node: Address::new_unique(),
                },
                members[1].0,
                &members[1].1,
            ),
            sign_share(
                epoch,
                nonce,
                VoteTarget::Standby {
                    standby: node,
                    spool: SpoolIndex(0),
                },
                members[2].0,
                &members[2].1,
            ),
            sign_share(epoch, nonce, target, members[3].0, &members[3].1),
        ];

        let collected =
            collect_group_votes(&shares, epoch, nonce, target, &groups, params).expect("collect");

        assert_eq!(collected.dropped, 3);
        assert!(collected.ready.is_empty());
        assert_eq!(collected.short.len(), 1);
        assert_eq!(collected.short[0].valid_shares, 1);
    }
}
