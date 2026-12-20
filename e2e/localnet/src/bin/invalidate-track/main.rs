use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use rand::RngCore;
use solana_keypair::Keypair;
use solana_signer::Signer as _;
use tape_api::compute::{PROPOSE_INVALIDATION_CU, VOTE_INVALIDATION_CU};
use tape_api::instruction::{build_propose_invalidation_ix, build_vote_invalidation_ix};
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof};
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_rpc::Rpc;
use tape_rpc_solana::RpcConfig;
use tape_sdk::keys::helpers::load_solana_keypair;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tapedrive::Tapedrive;

const DEFAULT_BLOB_SIZE_BYTES: usize = 1 << 20;
const DEFAULT_UPLOAD_EPOCHS: u64 = 4;
const PROOF_TIMEOUT: Duration = Duration::from_secs(240);

#[derive(Parser, Debug)]
#[command(
    name = "invalidate-track",
    about = "Write a track, invalidate it with the localnet node vote keys, and verify the refund"
)]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:8899")]
    rpc_url: String,

    #[arg(long, default_value = "target/localnet/admin.json")]
    admin_keypair: PathBuf,

    #[arg(long, default_value = "target/localnet")]
    data_dir: PathBuf,

    #[arg(long, default_value_t = DEFAULT_BLOB_SIZE_BYTES)]
    size_bytes: usize,

    #[arg(long, default_value_t = DEFAULT_UPLOAD_EPOCHS)]
    epochs: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(cli.size_bytes > 0, "--size-bytes must be greater than zero");

    let admin = load_solana_keypair(&cli.admin_keypair)
        .with_context(|| format!("load admin keypair: {}", cli.admin_keypair.display()))?;
    let rpc = tape_rpc_solana::SolanaRpc::new(RpcConfig {
        endpoints: vec![cli.rpc_url.clone()],
        ..Default::default()
    })
    .context("create rpc client")?;
    let admin =
        CryptoKeypair::from_solana_keypair(&admin).context("convert admin keypair")?;
    let sdk = Tapedrive::new(rpc, admin);

    let vote_keys = load_vote_keys(&cli.data_dir)?;
    println!("loaded {} node vote keys", vote_keys.len());

    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    let tape_address = tape_key.address();
    let reserve_capacity =
        StorageUnits::from_bytes(4 * cli.size_bytes as u64) + StorageUnits::mb(2);

    println!("reserving tape {tape_address}");
    sdk.reserve(&tape_key, reserve_capacity, cli.epochs)
        .await
        .context("reserve tape")?;

    let mut blob = vec![0u8; cli.size_bytes];
    rand::thread_rng().fill_bytes(&mut blob);

    println!("writing {} byte track", cli.size_bytes);
    let track = sdk
        .write_track(&tape_key, &blob)
        .await
        .context("write track")?;
    let track_address = track.address();
    println!(
        "track {track_address} uploaded in group {}, waiting for block certification",
        track.group.0
    );

    wait_track(&sdk, &track_address, |track| track.is_certified()).await?;
    println!("track {track_address} certified");

    // `get_track_proof` returns the on-chain `Tape.tracks` leaf (`onchain_leaf`),
    // which stays `Registered` for non-system coded tracks even after off-chain
    // block certification marks the track `Certified`.
    let proof = wait_track_proof(&sdk, &track_address, |proof| {
        proof.state.is_registered() || proof.state.is_certified()
    })
    .await?;

    let tape_before = sdk.get_tape(&tape_address).await.context("tape before")?;
    ensure!(
        tape_before.used == track.size,
        "tape should charge the track size, used {} size {}",
        tape_before.used,
        track.size
    );

    let system = sdk.rpc().get_system().await.context("get system")?;
    let epoch = system.current_epoch;
    let profile = system
        .code()
        .map_err(|_| anyhow::anyhow!("System holds no valid encoding profile"))?;
    let threshold = system
        .thresholds()
        .map_err(|error| anyhow::anyhow!("System thresholds: {error:?}"))?
        .invalidate as usize;
    // The members of the live group that carries the track vote for it.
    let live_group = system
        .live_group(proof.state.group)
        .map_err(|_| anyhow::anyhow!("no spool group is live"))?;
    let group = sdk
        .rpc()
        .get_group(epoch, live_group)
        .await
        .context("get group")?;

    let payer = sdk.payer().context("payer")?;
    let propose_ix = build_propose_invalidation_ix(
        payer.address(),
        epoch,
        proof.state.get_hash(),
    );
    sdk.rpc()
        .send_instructions_with_compute_unit_limit(
            payer,
            PROPOSE_INVALIDATION_CU,
            vec![propose_ix],
        )
        .await
        .context("submit propose_invalidation")?;

    let width = usize::from(profile.n());
    let mut submitted = 0usize;
    for (spool_index, spool) in group.spools[..width].iter().enumerate() {
        if submitted >= threshold {
            break;
        }
        let Some(vote_key) = vote_keys
            .iter()
            .find(|key| Address::from(key.pubkey()) == spool.vote_authority)
        else {
            continue;
        };

        let vote_signer =
            CryptoKeypair::from_solana_keypair(vote_key).context("convert vote keypair")?;
        let vote_ix = build_vote_invalidation_ix(
            spool.vote_authority,
            spool.vote_authority,
            epoch,
            live_group,
            spool_index as u64,
            proof,
        );
        sdk.rpc()
            .send_instructions_with_signers_and_compute_unit_limit(
                &vote_signer,
                VOTE_INVALIDATION_CU,
                vec![vote_ix],
                &[],
                sdk.rpc().rpc().commitment(),
                true,
            )
            .await
            .with_context(|| format!("submit vote_invalidation for spool {spool_index}"))?;
        submitted += 1;
    }
    ensure!(
        submitted >= threshold,
        "expected at least {threshold} group vote keys locally, submitted {submitted}"
    );
    println!("submitted {submitted} direct VoteInvalidation txs");

    let tape_after = sdk.get_tape(&tape_address).await.context("tape after")?;
    ensure!(
        tape_after.used == StorageUnits(0),
        "invalidation should return capacity, used {}",
        tape_after.used
    );
    println!(
        "capacity returned: used {} -> {}",
        tape_before.used, tape_after.used
    );

    println!("waiting for nodes to serve the invalidated leaf");
    let start = Instant::now();
    wait_track_proof(&sdk, &track_address, |proof| proof.state.is_invalidated()).await?;
    println!("nodes converged in {:.2?}", start.elapsed());

    let mut second = vec![0u8; cli.size_bytes];
    rand::thread_rng().fill_bytes(&mut second);
    let track_b = sdk
        .write_track(&tape_key, &second)
        .await
        .context("write track after invalidate")?;
    wait_track(&sdk, &track_b.address(), |track| track.is_certified()).await?;

    let tape_final = sdk.get_tape(&tape_address).await.context("tape final")?;
    ensure!(
        tape_final.used == track_b.size,
        "returned capacity should be reusable, used {}",
        tape_final.used
    );

    println!("invalidate flow ok");
    Ok(())
}

async fn wait_track<Blockchain, Cluster>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    accept: impl Fn(&CompressedTrack) -> bool,
) -> Result<CompressedTrack>
where
    Blockchain: tape_rpc::Rpc,
    Cluster: tape_protocol::Api,
{
    let start = Instant::now();
    loop {
        if let Ok(found) = sdk.get_track(track).await {
            if accept(&found) {
                return Ok(found);
            }
        }
        if start.elapsed() >= PROOF_TIMEOUT {
            bail!("timed out waiting for track {track}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn wait_track_proof<Blockchain, Cluster>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    accept: impl Fn(&CompressedTrackProof) -> bool,
) -> Result<CompressedTrackProof>
where
    Blockchain: tape_rpc::Rpc,
    Cluster: tape_protocol::Api,
{
    let start = Instant::now();
    loop {
        if let Ok(proof) = sdk.get_track_proof(track).await {
            if accept(&proof) {
                return Ok(proof);
            }
        }
        if start.elapsed() >= PROOF_TIMEOUT {
            bail!("timed out waiting for track proof");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn load_vote_keys(data_dir: &PathBuf) -> Result<Vec<Keypair>> {
    let mut keys = Vec::new();
    for id in 0.. {
        let path = data_dir.join(format!("node-{id}")).join("vote.key");
        if !path.exists() {
            break;
        }
        let key = load_solana_keypair(&path)
            .with_context(|| format!("load vote key: {}", path.display()))?;
        keys.push(key);
    }
    ensure!(!keys.is_empty(), "no node vote keys under {}", data_dir.display());
    Ok(keys)
}
