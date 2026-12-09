//! Manual operator CLI for proposing and casting direct eviction, standby, and invalidation votes.

use std::fs;
use std::io;
use std::num::ParseIntError;
use std::path::PathBuf;

use bytemuck::Zeroable;
use clap::{Args, Subcommand};
use thiserror::Error;
use tokio::runtime::Builder;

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
use tape_crypto::{Address, Hash};
use tape_node::config::node::{ConfigError, NodeConfig};
use tape_node::core::chain_tx::{TxRejectionKind, classify_rejection};
use tape_node::core::error::NodeError;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};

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
    /// Propose invalidation of a track by its leaf hash (hex)
    Invalidate {
        /// Hex-encoded 32-byte `CompressedTrack::get_hash()`
        #[arg(long, value_parser = parse_hash)]
        track_hash: Hash,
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
    /// Cast a direct invalidation vote using a packed `CompressedTrackProof` file
    Invalidate {
        /// Path to a binary file containing a `PackedTrackProof`
        #[arg(long)]
        proof_file: PathBuf,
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

/// Errors produced by `tape-node vote`
#[derive(Debug, Error)]
pub enum VoteError {
    #[error("{0}")]
    Config(#[from] ConfigError),

    #[error("{0}")]
    Node(#[from] NodeError),

    #[error("failed to build async runtime: {0}")]
    Runtime(io::Error),

    #[error("failed to read proof file {path}: {source}")]
    ProofFile { path: String, source: io::Error },

    #[error("invalid packed track proof length: expected {expected} bytes, got {actual}")]
    InvalidProofLen { expected: usize, actual: usize },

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
        VoteAction::Propose { target } => run_propose(config, target_from_propose(target)).await,
        VoteAction::Vote { target } => run_vote(config, target_from_vote(target)?).await,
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

async fn run_vote(config: &NodeConfig, target: VoteTarget) -> Result<(), VoteError> {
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
    validate_target(target, epoch.total_groups, params.profile)?;

    let groups = rpc.get_groups(current_epoch, epoch.total_groups).await?;
    let required_group = match target {
        VoteTarget::Invalidate {
            proof: Some(proof), ..
        } => GroupFold::new(epoch.total_groups).map(|fold| fold.live_group(proof.state.group)),
        _ => None,
    };

    let mut owned_positions = Vec::new();
    for group in &groups {
        if required_group.is_some_and(|req| req != group.id) {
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
            Err(error)
                if matches!(
                    classify_rejection(&error),
                    TxRejectionKind::Program(TapeError::AlreadySigned)
                ) =>
            {
                println!("group {} spool {}: already signed", group.0, spool_index);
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

fn target_from_propose(command: ProposeCommand) -> VoteTarget {
    match command {
        ProposeCommand::Evict { node } => VoteTarget::Evict { node },
        ProposeCommand::Standby { standby, spool } => VoteTarget::Standby { standby, spool },
        ProposeCommand::Invalidate { track_hash } => VoteTarget::Invalidate {
            track_hash,
            proof: None,
        },
    }
}

fn target_from_vote(command: VoteCommand) -> Result<VoteTarget, VoteError> {
    match command {
        VoteCommand::Evict { node } => Ok(VoteTarget::Evict { node }),
        VoteCommand::Standby { standby, spool } => Ok(VoteTarget::Standby { standby, spool }),
        VoteCommand::Invalidate { proof_file } => {
            let bytes = fs::read(&proof_file).map_err(|source| VoteError::ProofFile {
                path: proof_file.display().to_string(),
                source,
            })?;
            let expected = core::mem::size_of::<PackedTrackProof>();
            let packed: PackedTrackProof =
                bytes.try_into().map_err(|v: Vec<u8>| VoteError::InvalidProofLen {
                    expected,
                    actual: v.len(),
                })?;
            let proof = CompressedTrackProof::unpack(packed);
            Ok(VoteTarget::Invalidate {
                track_hash: proof.state.get_hash(),
                proof: Some(proof),
            })
        }
    }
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
    use tape_core::encoding::{ErasureCode, RSParams};
    use tape_core::thresholds::{NetworkParams, TrustModel};

    use super::*;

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
}
