//! Stake with a node's pool, request the unlock and unstake, printing each rate span leaf.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use reqwest::Url;
use solana_client::nonblocking::rpc_client::RpcClient as SolRpcClient;
use solana_commitment_config::CommitmentConfig;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_api::program::tapedrive::{TrackAddress, history_pda, node_pda};
use tape_api::state::Stake;
use tape_core::staking::RateSpan;
use tape_core::system::ExchangeRate;
use tape_core::track::types::CompressedTrack;
use tape_core::types::EpochNumber;
use tape_core::types::coin::{Coin, TAPE};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_protocol::Api;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::helpers::{load_ed25519_keypair, load_solana_keypair};
use tape_sdk::keys::stake_key::StakeKey;
use tape_sdk::tapedrive::Tapedrive;

const DEFAULT_STAKE_TAPE: f64 = 1.0;
const DEFAULT_WAIT_SECS: u64 = 900;
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const SIGNATURE_TIMEOUT: Duration = Duration::from_secs(30);
const HISTORY_PAGE_SIZE: u32 = 128;

// A packed `RateSpan` opens with its node and its two epochs.
const SPAN_START_OFFSET: usize = size_of::<Address>();
const SPAN_END_OFFSET: usize = SPAN_START_OFFSET + size_of::<EpochNumber>();
const SPAN_RATE_OFFSET: usize = SPAN_END_OFFSET + size_of::<EpochNumber>();

#[derive(Parser, Debug)]
#[command(
    name = "cycle-stake",
    about = "Stake with a localnet node's pool, request the unlock, and unstake"
)]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:8899")]
    rpc_url: String,

    #[arg(long, default_value = "target/localnet/admin.json")]
    admin_keypair: PathBuf,

    #[arg(long, default_value = "target/localnet")]
    data_dir: PathBuf,

    /// The localnet node whose pool takes the stake.
    #[arg(long, default_value_t = 0)]
    node_index: usize,

    /// Stake key file. A missing file is made, and a run with an existing one resumes its stake.
    #[arg(long, default_value = "target/localnet/stake.json")]
    stake_keypair: PathBuf,

    /// Whole TAPE to stake. Fractional values are accepted.
    #[arg(long, default_value_t = DEFAULT_STAKE_TAPE)]
    amount: f64,

    /// Seconds to wait for an epoch, a pool advance or a rate span.
    #[arg(long, default_value_t = DEFAULT_WAIT_SECS)]
    wait_secs: u64,
}

struct SpanLeaf {
    leaf: CompressedTrack,
    start_epoch: EpochNumber,
    end_epoch: EpochNumber,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(
        is_local_rpc(&cli.rpc_url)?,
        "--rpc-url must point at 127.0.0.1 or localhost"
    );
    ensure!(cli.amount > 0.0, "--amount must be greater than zero");

    let admin = load_solana_keypair(&cli.admin_keypair)
        .with_context(|| format!("load admin keypair: {}", cli.admin_keypair.display()))?;
    let rpc = SolanaRpc::new(RpcConfig {
        endpoints: vec![cli.rpc_url.clone()],
        ..Default::default()
    })
    .context("create rpc client")?;
    let admin = CryptoKeypair::from_solana_keypair(&admin)
        .context("convert admin keypair")?;
    let sdk = Tapedrive::new(rpc, admin);
    let sol_rpc = SolRpcClient::new_with_commitment(
        cli.rpc_url.clone(),
        CommitmentConfig::confirmed(),
    );

    let authority_path = cli
        .data_dir
        .join(format!("node-{}", cli.node_index))
        .join("id.json");
    let authority = load_ed25519_keypair(&authority_path)
        .with_context(|| format!("load node authority: {}", authority_path.display()))?;
    let (pool, _) = node_pda(authority.address());

    let stake_key = load_stake_key(&cli.stake_keypair)?;
    let staker: Address = stake_key.authority();
    let amount = TAPE::from_f64(cli.amount);
    let timeout = Duration::from_secs(cli.wait_secs);

    println!("pool {pool}");
    println!("stake account {}", stake_key.address());

    let stake = match sdk.rpc().get_stake(&staker).await {
        Ok(stake) => stake,
        Err(RpcError::AccountNotFound(_)) => {
            open_stake(&sdk, &sol_rpc, &stake_key, pool, amount, timeout).await?
        }
        Err(error) => return Err(error).context("get stake"),
    };
    ensure!(
        stake.pool == pool,
        "the stake key is staked with pool {}",
        stake.pool
    );

    if !stake.inner.is_withdrawing() {
        request_unlock(&sdk, &sol_rpc, &stake_key, &stake, timeout).await?;
    }
    unstake(&sdk, &sol_rpc, &stake_key, pool, timeout).await?;

    println!("stake cycle ok");
    Ok(())
}

async fn open_stake<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    sol_rpc: &SolRpcClient,
    stake_key: &StakeKey,
    pool: Address,
    amount: Coin<TAPE>,
    timeout: Duration,
) -> Result<Stake> {
    wait_pool_advanced(sdk, pool, timeout).await?;

    let before = get_latest_signature(sol_rpc, stake_key.address()).await?;
    sdk.stake_with_pool(stake_key, pool, amount)
        .await
        .context("stake with pool")?;
    print_signature(sol_rpc, stake_key.address(), "stake", before).await;

    let stake = sdk
        .rpc()
        .get_stake(&stake_key.authority())
        .await
        .context("stake account after stake")?;
    println!(
        "staked {amount}, activation epoch {}",
        stake.inner.activation_epoch.0
    );
    Ok(stake)
}

async fn request_unlock<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    sol_rpc: &SolRpcClient,
    stake_key: &StakeKey,
    stake: &Stake,
    timeout: Duration,
) -> Result<()> {
    let activation_epoch = stake.inner.activation_epoch;
    println!("waiting for activation epoch {}", activation_epoch.0);
    wait_epoch(sdk, activation_epoch, timeout).await?;

    // The unlock proves the rate of the span that closed at the activation epoch.
    let span = wait_span_leaf(sdk, stake.pool, activation_epoch.prev(), timeout).await?;
    print_span_leaf("request unlock", &span);
    wait_pool_advanced(sdk, stake.pool, timeout).await?;

    let before = get_latest_signature(sol_rpc, stake_key.address()).await?;
    sdk.request_stake_unlock(stake_key)
        .await
        .context("request stake unlock")?;
    print_signature(sol_rpc, stake_key.address(), "request unlock", before).await;
    Ok(())
}

async fn unstake<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    sol_rpc: &SolRpcClient,
    stake_key: &StakeKey,
    pool: Address,
    timeout: Duration,
) -> Result<()> {
    let staker: Address = stake_key.authority();
    let stake = sdk
        .rpc()
        .get_stake(&staker)
        .await
        .context("stake account after unlock")?;
    let withdraw_epoch = stake
        .inner
        .withdraw_epoch()
        .context("stake is not unlocking")?;
    println!("waiting for withdraw epoch {}", withdraw_epoch.0);
    wait_epoch(sdk, withdraw_epoch, timeout).await?;

    // The unstake proves the rate of the span that closed at the withdraw epoch.
    let span = wait_span_leaf(sdk, pool, withdraw_epoch.prev(), timeout).await?;
    print_span_leaf("unstake", &span);
    wait_pool_advanced(sdk, pool, timeout).await?;

    let before = get_latest_signature(sol_rpc, stake_key.address()).await?;
    sdk.unstake_from_pool(stake_key)
        .await
        .context("unstake from pool")?;
    print_signature(sol_rpc, stake_key.address(), "unstake", before).await;

    let closed = sdk.rpc().get_stake(&staker).await;
    ensure!(
        matches!(closed, Err(RpcError::AccountNotFound(_))),
        "the unstake should close the stake account"
    );
    Ok(())
}

fn is_local_rpc(rpc_url: &str) -> Result<bool> {
    let url = Url::parse(rpc_url).with_context(|| format!("parse rpc url: {rpc_url}"))?;
    Ok(matches!(url.host_str(), Some("127.0.0.1" | "localhost")))
}

fn load_stake_key(path: &Path) -> Result<StakeKey> {
    if path.exists() {
        return StakeKey::load(path)
            .with_context(|| format!("load stake keypair: {}", path.display()));
    }

    let stake_key = StakeKey::generate_ed25519().expect("stake key");
    stake_key
        .save(path)
        .with_context(|| format!("save stake keypair: {}", path.display()))?;
    Ok(stake_key)
}

fn print_span_leaf(step: &str, span: &SpanLeaf) {
    println!("{step} rate span leaf");
    println!("  track address: {}", span.leaf.address());
    println!("  track number: {}", span.leaf.track_number.as_u64());
    println!("  key_kind: {}", span.leaf.key_kind);
    println!("  key_hash: {}", span.leaf.key_hash);
    println!("  state: {}", span.leaf.state);
    println!("  span epochs: [{}, {})", span.start_epoch.0, span.end_epoch.0);
}

async fn wait_epoch<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    epoch: EpochNumber,
    timeout: Duration,
) -> Result<()> {
    let start = Instant::now();
    loop {
        let system = sdk.rpc().get_system().await.context("get system")?;
        if system.current_epoch >= epoch {
            return Ok(());
        }
        if start.elapsed() >= timeout {
            bail!(
                "timed out in epoch {} waiting for epoch {}",
                system.current_epoch.0,
                epoch.0
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// The program refuses a stake call while the pool is behind the previous epoch
async fn wait_pool_advanced<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    pool: Address,
    timeout: Duration,
) -> Result<()> {
    let start = Instant::now();
    loop {
        let system = sdk.rpc().get_system().await.context("get system")?;
        let node = sdk
            .rpc()
            .get_node_by_address(&pool)
            .await
            .context("get pool node")?;
        if node.latest_advance_epoch >= system.current_epoch.prev() {
            return Ok(());
        }
        if start.elapsed() >= timeout {
            bail!(
                "timed out waiting for the pool to advance in epoch {}",
                system.current_epoch.0
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn wait_span_leaf<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    pool: Address,
    epoch: EpochNumber,
    timeout: Duration,
) -> Result<SpanLeaf> {
    let start = Instant::now();
    loop {
        let last_error = match find_span_leaf(sdk, pool, epoch).await {
            Ok(Some(span)) => return Ok(span),
            Ok(None) => None,
            Err(error) => Some(error.to_string()),
        };
        if start.elapsed() >= timeout {
            bail!(
                "timed out waiting for a rate span leaf for epoch {}, last error: {}",
                epoch.0,
                last_error.as_deref().unwrap_or("none")
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Find the history leaf whose span holds the epoch, the way the SDK's stake calls do
async fn find_span_leaf<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    pool: Address,
    epoch: EpochNumber,
) -> Result<Option<SpanLeaf>, TapedriveError> {
    let (history, _) = history_pda(pool);
    let mut cursor = None;

    loop {
        let (tracks, next_cursor) = sdk
            .list_tracks_by_tape(&history, cursor, HISTORY_PAGE_SIZE)
            .await?;

        for track in tracks {
            let data = match sdk.read(&track.address()).await {
                Ok(data) => data,
                Err(TapedriveError::NotFound) => continue,
                Err(error) => return Err(error),
            };
            let Some(span) = unpack_span_leaf(track, pool, &data) else {
                continue;
            };
            if span.start_epoch <= epoch && epoch < span.end_epoch {
                return Ok(Some(span));
            }
        }

        match next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(None),
        }
    }
}

fn unpack_span_leaf(leaf: CompressedTrack, pool: Address, data: &[u8]) -> Option<SpanLeaf> {
    if data.len() != size_of::<RateSpan>() {
        return None;
    }
    let start = data[SPAN_START_OFFSET..SPAN_END_OFFSET].try_into().ok()?;
    let end = data[SPAN_END_OFFSET..SPAN_RATE_OFFSET].try_into().ok()?;
    let start_epoch = EpochNumber::unpack(start);
    let end_epoch = EpochNumber::unpack(end);

    // The leaf's key covers the node and the two epochs, so any rate gives the same key.
    let span = RateSpan::new(pool, start_epoch, end_epoch, ExchangeRate::flat());
    if span.key() != leaf.key_hash {
        return None;
    }

    Some(SpanLeaf { leaf, start_epoch, end_epoch })
}

/// The newest transaction that landed on the stake account
async fn get_latest_signature(sol_rpc: &SolRpcClient, stake: Address) -> Result<Option<String>> {
    let statuses = sol_rpc
        .get_signatures_for_address(&stake.into())
        .await
        .context("get stake account signatures")?;

    for status in statuses {
        if status.err.is_none() {
            return Ok(Some(status.signature));
        }
    }
    Ok(None)
}

/// The SDK's stake calls return no signature, so it is read back from the stake account
async fn print_signature(
    sol_rpc: &SolRpcClient,
    stake: Address,
    step: &str,
    before: Option<String>,
) {
    let start = Instant::now();
    loop {
        match get_latest_signature(sol_rpc, stake).await {
            Ok(Some(signature)) if Some(&signature) != before.as_ref() => {
                println!("{step} signature: {signature}");
                return;
            }
            Ok(Some(_)) | Ok(None) | Err(_) => {}
        }
        if start.elapsed() >= SIGNATURE_TIMEOUT {
            println!("{step} signature: lookup timed out");
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
