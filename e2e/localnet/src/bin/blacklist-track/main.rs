//! Add a track entry to a node's on-chain blacklist, then remove it with the leaf's proof.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use reqwest::Url;
use tape_rpc::Rpc;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_api::instruction::{build_add_to_blacklist_ix, build_remove_from_blacklist_ix};
use tape_api::program::tapedrive::{TrackAddress, blacklist_pda, node_pda};
use tape_core::system::BlacklistEntry;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof, KeyKind};
use tape_core::types::TrackNumber;
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_protocol::Api;
use tape_sdk::keys::helpers::{load_ed25519_keypair, load_solana_keypair};
use tape_sdk::tapedrive::Tapedrive;

const LEAF_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Parser, Debug)]
#[command(
    name = "blacklist-track",
    about = "Blacklist a track on a localnet node, print the entry's leaf, and remove the entry"
)]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:8899")]
    rpc_url: String,

    #[arg(long, default_value = "target/localnet/admin.json")]
    admin_keypair: PathBuf,

    #[arg(long, default_value = "target/localnet")]
    data_dir: PathBuf,

    /// The localnet node whose blacklist takes the entry.
    #[arg(long, default_value_t = 0)]
    node_index: usize,

    /// Address of the track to blacklist.
    #[arg(long)]
    track: Address,

    /// Seconds to keep the entry on chain before removing it.
    #[arg(long, default_value_t = 0)]
    hold_secs: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(
        is_local_rpc(&cli.rpc_url)?,
        "--rpc-url must point at 127.0.0.1 or localhost"
    );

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

    let authority_path = cli
        .data_dir
        .join(format!("node-{}", cli.node_index))
        .join("id.json");
    let authority = load_ed25519_keypair(&authority_path)
        .with_context(|| format!("load node authority: {}", authority_path.display()))?;
    let (node, _) = node_pda(authority.address());
    let (blacklist, _) = blacklist_pda(node);

    let entry = BlacklistEntry::track(cli.track);
    ensure!(entry.is_valid(), "--track must be a real track address");

    let tape_before = sdk
        .get_tape(&blacklist)
        .await
        .context("blacklist tape before")?;
    let count_before = tape_before.tracks.num_tracks();
    let entry_number = tape_before.tracks.next_number();

    println!("node {node}");
    println!("blacklist tape {blacklist}");
    println!("track count before: {count_before}");

    let payer = sdk.payer().context("payer")?;
    let add_ix = build_add_to_blacklist_ix(
        payer.pubkey().into(),
        authority.address(),
        node,
        entry,
    );
    let add_txid = sdk
        .rpc()
        .send_instructions_with_signers(payer, vec![add_ix], &[&authority])
        .await
        .context("submit blacklist add")?;
    println!("blacklist add: {add_txid}");

    let tape_added = sdk
        .get_tape(&blacklist)
        .await
        .context("blacklist tape after add")?;
    println!("track count after add: {}", tape_added.tracks.num_tracks());

    println!("waiting for nodes to serve the entry's leaf");
    let leaf = wait_entry_leaf(&sdk, &blacklist, entry_number).await?;
    print_leaf(&leaf);
    ensure!(
        leaf.key_hash == entry.key(),
        "leaf {} holds another entry",
        leaf.address()
    );
    ensure!(
        leaf.key_kind_enum() == Some(KeyKind::System),
        "a blacklist leaf should have the system key kind, found {}",
        leaf.key_kind
    );

    if cli.hold_secs > 0 {
        println!("holding the entry for {} s", cli.hold_secs);
        tokio::time::sleep(Duration::from_secs(cli.hold_secs)).await;
    }

    let proof = wait_track_proof(&sdk, &leaf.address()).await?;
    let remove_ix = build_remove_from_blacklist_ix(
        payer.pubkey().into(),
        authority.address(),
        node,
        proof,
    );
    let remove_txid = sdk
        .rpc()
        .send_instructions_with_signers(payer, vec![remove_ix], &[&authority])
        .await
        .context("submit blacklist remove")?;
    println!("blacklist remove: {remove_txid}");

    let tape_after = sdk
        .get_tape(&blacklist)
        .await
        .context("blacklist tape after remove")?;
    let count_after = tape_after.tracks.num_tracks();
    println!("track count after remove: {count_after}");
    ensure!(
        count_after == count_before,
        "the remove should return the track count to {count_before}, found {count_after}"
    );

    println!("blacklist flow ok");
    Ok(())
}

fn is_local_rpc(rpc_url: &str) -> Result<bool> {
    let url = Url::parse(rpc_url).with_context(|| format!("parse rpc url: {rpc_url}"))?;
    Ok(matches!(url.host_str(), Some("127.0.0.1" | "localhost")))
}

fn print_leaf(leaf: &CompressedTrack) {
    println!("entry leaf");
    println!("  track address: {}", leaf.address());
    println!("  track number: {}", leaf.track_number.as_u64());
    println!("  key_kind: {}", leaf.key_kind);
    println!("  key_hash: {}", leaf.key_hash);
    println!("  value_kind: {}", leaf.value_kind);
    println!("  state: {}", leaf.state);
}

async fn wait_entry_leaf<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    blacklist: &Address,
    track_number: TrackNumber,
) -> Result<CompressedTrack> {
    let start = Instant::now();
    loop {
        if let Ok(leaf) = sdk.get_track_by_number(blacklist, track_number).await {
            return Ok(leaf);
        }
        if start.elapsed() >= LEAF_TIMEOUT {
            bail!("timed out waiting for the entry's leaf");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn wait_track_proof<Blockchain: Rpc, Cluster: Api>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
) -> Result<CompressedTrackProof> {
    let start = Instant::now();
    loop {
        if let Ok(proof) = sdk.get_track_proof(track).await {
            return Ok(proof);
        }
        if start.elapsed() >= LEAF_TIMEOUT {
            bail!("timed out waiting for track proof");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
