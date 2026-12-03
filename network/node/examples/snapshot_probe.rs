//! Fetch epoch snapshots with the node's bootstrap code and report where the
//! time goes.
//!
//! It runs as an existing node's identity, so peers answer it as they answer
//! that node, and keeps a memory store it throws away. It picks the epochs
//! with the bootstrap's discovery and fetches each one with the bootstrap's
//! `fetch_and_decode_epoch`, one after another, with one set of peer scores
//! across the run, as a fresh node does. It applies nothing to the store. A
//! layer over the node's peer client times every peer call, and each epoch's
//! time splits into:
//!
//! - rpc: the time before the first peer call, which reads the snapshot tape
//! - list: the track list calls
//! - fetch: the encoding and slice calls for every chunk track
//! - decode: the time after the last peer call, which runs the outer decode
//!
//! ```text
//! snapshot_probe --config /etc/tape/0/node.yaml --from 280 --to 300 \
//!   --calls calls.tsv
//! ```
//!
//! `--slow-peer tape-hz-02-0=5000` holds every call to that committee member
//! for 5 s before sending it, as a slow server would, to measure what one slow
//! member adds to each epoch.
//!
//! A failed epoch stops a node's bootstrap. The probe reports it and goes on
//! to the next one. Ctrl-C stops at the current epoch and still prints the
//! summary.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::fs::File;
use std::future::Future;
use std::io::{BufWriter, Write};
use std::num::ParseIntError;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

use tape_api::utils::from_name;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_node::config::node::NodeConfig;
use tape_node::context::{NodeContext, NodeContextBuilder};
use tape_node::core::atlas::AtlasBuffer;
use tape_node::features::bootstrap::{discovery, fetch};
use tape_peer_http::{HttpApi, HttpApiBuilder, TRANSFER_CEILING};
use tape_peer_manager::PeerManager;
use tape_protocol::api::{
    CertifyReq, CertifyRes, ChallengeReq, ChallengeRes, FindTrackByNameReq,
    FindTrackByNameRes, FindTrackReq, FindTrackRes, GetHealthReq, GetHealthRes,
    GetSliceReq, GetSliceRes, GetSliceWindowReq, GetSliceWindowRes, GetTrackByNumberReq,
    GetTrackByNumberRes, GetTrackDataReq, GetTrackDataRes, GetTrackNameReq,
    GetTrackNameRes, GetTrackProofReq, GetTrackProofRes, GetTrackReq, GetTrackRes,
    InvalidateReq, InvalidateRes, ListObjectsReq, ListObjectsRes, ListSharesByReaderReq,
    ListSharesByReaderRes, ListSharesByTapeReq, ListSharesByTapeRes, ListTracksByTapeReq,
    ListTracksByTapeRes, PutSliceReq, PutSliceRes, RepairReq, RepairRes, SyncSlicesReq,
    SyncSlicesRes, SyncTrackDataReq, SyncTrackDataRes, VoteReq, VoteRes,
};
use tape_protocol::fetch::fetch_state_with_commitment;
use tape_protocol::{Api, ApiError, ReaderScores};
use tape_rpc::CommitmentLevel;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_store::ops::MetaOps;
use tape_store::TapeStore;
use tape_store_memory::MemoryStore;

type Probe = NodeContext<MemoryStore, TimedApi, SolanaRpc>;
type Failure = Box<dyn std::error::Error + Send + Sync>;

/// The reader lists a snapshot tape's tracks with this call
const LIST_OP: &str = "list_tracks_by_tape";

/// The reader fetches a chunk track's encoding and slices with these calls
const FETCH_OPS: [&str; 2] = ["get_track_data", "get_slice"];

/// The summary lists this many of the slowest epochs
const SLOWEST_EPOCHS: usize = 10;

/// A duration under a second prints in milliseconds
const SECOND: Duration = Duration::from_secs(1);

/// Fetch totals print in megabytes
const MEGABYTE: f64 = 1e6;

/// Fetch epoch snapshots with the node's bootstrap code and time every peer
/// call
#[derive(Parser)]
struct Args {
    /// The node.yaml of a registered, staked node. The probe runs as that node
    #[arg(long)]
    config: PathBuf,

    /// The first snapshot epoch to fetch. Bootstrap starts at epoch 0
    #[arg(long, value_parser = parse_epoch)]
    from: Option<EpochNumber>,

    /// The last snapshot epoch to fetch. Bootstrap stops at the newest
    /// finalized snapshot
    #[arg(long, value_parser = parse_epoch)]
    to: Option<EpochNumber>,

    /// Write every peer call to this file as tab-separated rows
    #[arg(long)]
    calls: Option<PathBuf>,

    /// Hold every call to this committee member for this many milliseconds,
    /// as NAME=MS. Repeatable
    #[arg(long, value_parser = parse_slow_peer)]
    slow_peer: Vec<SlowPeer>,
}

/// A committee member whose calls the probe holds back
#[derive(Clone)]
struct SlowPeer {
    name: String,
    delay: Duration,
}

/// The node's peer client, with every call timed
struct TimedApi {
    inner: HttpApi,
    calls: Mutex<Vec<Call>>,
    delays: Mutex<HashMap<Address, Duration>>,
}

/// One timed peer call
struct Call {
    op: &'static str,
    peer: Address,
    began: Instant,
    took: Duration,
    /// Tracks a listing returned, or bytes a slice held, and zero otherwise
    size: u64,
    error: Option<CallError>,
}

/// A failed call's error, with a short kind to group by
struct CallError {
    kind: String,
    text: String,
}

/// One epoch's fetch and the peer calls it made
struct EpochReport {
    epoch: EpochNumber,
    began: Instant,
    took: Duration,
    outcome: Result<Fetched, String>,
    calls: Vec<Call>,
}

/// What a fetched snapshot held
struct Fetched {
    tracks: usize,
    entries: usize,
}

/// One epoch's peer calls of some kinds
struct Span<'a> {
    calls: Vec<&'a Call>,
    /// From the first call's start to the last call's end
    wall: Duration,
}

/// One peer's calls over every epoch
#[derive(Default)]
struct PeerTotals {
    list: OpTotals,
    fetch: OpTotals,
    errors: HashMap<String, usize>,
}

/// One peer's calls of one kind
#[derive(Default)]
struct OpTotals {
    calls: usize,
    failed: usize,
    total: Duration,
    max: Duration,
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let filter = EnvFilter::from_default_env();
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let config = NodeConfig::from_yaml_file(&args.config)?;
    let context = build_probe(&config).await?;
    set_slow_peers(&context, &args.slow_peer)?;
    let epochs = get_epochs(&context, &args).await?;
    let state = context.state();
    println!(
        "epoch {}, committee {}, {} snapshot epochs to fetch as {}",
        state.epoch().0,
        state.current.holder_count(),
        epochs.len(),
        context.node_address()
    );

    let mut reports = Vec::with_capacity(epochs.len());
    let mut scores = ReaderScores::default();
    for epoch in epochs {
        let report = tokio::select! {
            report = fetch_epoch(&context, epoch, &mut scores) => report,
            _ = tokio::signal::ctrl_c() => {
                println!("interrupted during epoch {}", epoch.0);
                break;
            }
        };
        println!("{}", report.describe(&context.peer_manager));
        reports.push(report);
    }

    print_summary(&context.peer_manager, &reports);
    if let Some(path) = &args.calls {
        write_calls(path, &context.peer_manager, &reports)?;
        println!("calls written to {}", path.display());
    }
    Ok(())
}

/// A node context on a memory store with the config's identity, the peer
/// client the node builds, and the chain's finalized state as bootstrap
/// reads it
async fn build_probe(config: &NodeConfig) -> Result<Arc<Probe>, Failure> {
    let keypair = config.load_node_keypair()?;
    let bls_keypair = config.load_bls_keypair()?;
    let tls_keypair = Arc::new(config.load_or_generate_tls_keypair()?);
    let rpc_config = RpcConfig {
        endpoints: config.solana.rpc.clone(),
        strategy: config.solana.rpc_strategy,
        ..RpcConfig::default()
    };
    let rpc = RpcClient::new(rpc_config)?;
    let peer_manager = Arc::new(PeerManager::new());

    // The node builds its peer client with these settings in `build_peer_api`
    let http = HttpApiBuilder::new()
        .local_identity(tls_keypair.clone())
        .get_slice_timeout(TRANSFER_CEILING)
        .build(peer_manager.clone())?;
    let api = Arc::new(TimedApi::new(http));

    let store = TapeStore::new(MemoryStore::new());
    let atlas = Arc::new(AtlasBuffer::new(Vec::new()));
    let context = NodeContextBuilder::new(
        config.clone(),
        keypair,
        bls_keypair,
        tls_keypair,
        store,
        rpc,
        peer_manager,
        api,
        atlas,
    )
    .build()
    .await?;

    let finalized = CommitmentLevel::Finalized;
    let state = fetch_state_with_commitment(&context.rpc, finalized).await?;
    context.set_state(state)?;
    if let Err(error) = context.refresh_peers().await {
        println!("peer resolution failed, going on as bootstrap does: {error}");
    }
    Ok(context)
}

/// Hold back calls to each named committee member
fn set_slow_peers(context: &Arc<Probe>, slow: &[SlowPeer]) -> Result<(), Failure> {
    let state = context.state();
    let mut delays = HashMap::new();
    for peer in slow {
        let mut found = None;
        for holder in state.current.holders() {
            if get_peer_name(&context.peer_manager, holder.node) == peer.name {
                found = Some(holder.node);
            }
        }
        let Some(node) = found else {
            return Err(format!("{} is not in the committee", peer.name).into());
        };
        println!("holding every call to {} for {}", peer.name, format_duration(peer.delay));
        delays.insert(node, peer.delay);
    }
    context.api.set_delays(delays);
    Ok(())
}

/// The snapshot epochs a fresh node replays, cut to `--from` and `--to`
async fn get_epochs(
    context: &Arc<Probe>,
    args: &Args,
) -> Result<Vec<EpochNumber>, Failure> {
    // Discovery starts after the last snapshot epoch the store applied
    let applied = args.from.and_then(|from| from.checked_prev());
    if let Some(applied) = applied {
        context.store.set_bootstrap_target_epoch(applied)?;
    }

    let current = context.state().epoch();
    let mut epochs =
        discovery::discover_missing_epochs(context.as_ref(), current).await?;
    if let Some(to) = args.to {
        epochs.retain(|epoch| *epoch <= to);
    }
    Ok(epochs)
}

/// Fetch and decode one epoch's snapshot as bootstrap does, and collect the
/// peer calls it made
async fn fetch_epoch(
    context: &Arc<Probe>,
    epoch: EpochNumber,
    scores: &mut ReaderScores,
) -> EpochReport {
    let cancel = CancellationToken::new();
    let began = Instant::now();
    let fetched = fetch::fetch_and_decode_epoch(context, epoch, scores, &cancel).await;
    let took = began.elapsed();
    let outcome = match fetched {
        Ok(decoded) => Ok(Fetched {
            tracks: decoded.tracks.len(),
            entries: decoded.log.entries.len(),
        }),
        Err(error) => Err(error.to_string()),
    };
    EpochReport {
        epoch,
        began,
        took,
        outcome,
        calls: context.api.take_calls(),
    }
}

/// Totals over every epoch, then the slowest epochs and the peers that took
/// longest
fn print_summary(peers: &PeerManager, reports: &[EpochReport]) {
    let mut took = Duration::ZERO;
    let mut rpc = Duration::ZERO;
    let mut list = Duration::ZERO;
    let mut fetch = Duration::ZERO;
    let mut decode = Duration::ZERO;
    let mut failed = 0;
    for report in reports {
        took += report.took;
        rpc += report.get_rpc_time();
        list += report.get_span(&[LIST_OP]).wall;
        fetch += report.get_span(&FETCH_OPS).wall;
        decode += report.get_decode_time();
        if report.outcome.is_err() {
            failed += 1;
        }
    }
    let other = took.saturating_sub(rpc + list + fetch + decode);

    println!();
    println!(
        "{} epochs in {}, {failed} failed",
        reports.len(),
        format_duration(took)
    );
    println!("  rpc     {}", format_duration(rpc));
    println!("  list    {}", format_duration(list));
    println!("  fetch   {}", format_duration(fetch));
    println!("  decode  {}", format_duration(decode));
    println!("  other   {}", format_duration(other));

    let mut slowest: Vec<&EpochReport> = reports.iter().collect();
    slowest.sort_by_key(|report| Reverse(report.took));
    println!();
    println!("slowest epochs:");
    for report in slowest.iter().take(SLOWEST_EPOCHS) {
        println!("  {}", report.describe(peers));
    }

    print_peer_table(peers, reports);
}

/// Every peer's calls over every epoch, the peer with the most time first
fn print_peer_table(peers: &PeerManager, reports: &[EpochReport]) {
    let mut totals: HashMap<Address, PeerTotals> = HashMap::new();
    for report in reports {
        for call in &report.calls {
            totals.entry(call.peer).or_default().add(call);
        }
    }
    let mut rows: Vec<(Address, PeerTotals)> = totals.into_iter().collect();
    rows.sort_by_key(|(_, totals)| Reverse(totals.list.total + totals.fetch.total));

    println!();
    println!("peers, most time first (list and fetch: calls failed total max):");
    for (peer, totals) in rows {
        println!(
            "  {:<24} {:<24} list {}  fetch {}  {}",
            get_peer_name(peers, peer),
            get_peer_address(peers, peer),
            totals.list.describe(),
            totals.fetch.describe(),
            totals.describe_errors(),
        );
    }
}

/// Every peer call, one tab-separated row each
fn write_calls(
    path: &Path,
    peers: &PeerManager,
    reports: &[EpochReport],
) -> Result<(), Failure> {
    let mut out = BufWriter::new(File::create(path)?);
    writeln!(out, "epoch\top\tname\tpeer\tstart_ms\ttook_ms\tsize\terror")?;
    for report in reports {
        for call in &report.calls {
            let start = call.began.duration_since(report.began);
            let error = match &call.error {
                Some(error) => error.text.replace(['\t', '\n'], " "),
                None => String::new(),
            };
            writeln!(
                out,
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{error}",
                report.epoch.0,
                call.op,
                get_peer_name(peers, call.peer),
                call.peer,
                start.as_millis(),
                call.took.as_millis(),
                call.size,
            )?;
        }
    }
    out.flush()?;
    Ok(())
}

fn parse_epoch(raw: &str) -> Result<EpochNumber, ParseIntError> {
    raw.parse().map(EpochNumber)
}

fn parse_slow_peer(raw: &str) -> Result<SlowPeer, String> {
    let Some((name, millis)) = raw.split_once('=') else {
        return Err(format!("{raw}: NAME=MS"));
    };
    let millis: u64 = millis.parse().map_err(|error| format!("{raw}: {error}"))?;
    Ok(SlowPeer {
        name: name.to_string(),
        delay: Duration::from_millis(millis),
    })
}

/// A peer's registered name, or its address when it has none
fn get_peer_name(peers: &PeerManager, peer: Address) -> String {
    let name = match peers.get(peer) {
        Some(node) => from_name(&node.name),
        None => String::new(),
    };
    match name.is_empty() {
        true => peer.to_string(),
        false => name,
    }
}

/// A peer's network address as the client dials it
fn get_peer_address(peers: &PeerManager, peer: Address) -> String {
    let Some(node) = peers.get(peer) else {
        return "unresolved".to_string();
    };
    match node.network_address.authority() {
        Ok(authority) => authority,
        Err(error) => error.to_string(),
    }
}

fn get_call_error(error: &ApiError) -> CallError {
    let kind = match error {
        ApiError::NodeUnresolved(_) => "unresolved".to_string(),
        ApiError::NotFound => "not found".to_string(),
        ApiError::ConnectionFailed(_) => "connect".to_string(),
        ApiError::Timeout => "timeout".to_string(),
        ApiError::Serialization(_) => "decode".to_string(),
        ApiError::ServerError { status, .. } => format!("status {status}"),
        ApiError::RateLimited { .. } => "rate limited".to_string(),
        ApiError::NotResponsible => "not responsible".to_string(),
        ApiError::BlacklistedObject => "blacklisted".to_string(),
        ApiError::NotInCommittee => "not in committee".to_string(),
        ApiError::StaleTrackProof => "stale proof".to_string(),
        ApiError::Other(_) => "other".to_string(),
    };
    CallError {
        kind,
        text: error.to_string(),
    }
}

fn format_duration(duration: Duration) -> String {
    match duration < SECOND {
        true => format!("{} ms", duration.as_millis()),
        false => format!("{:.2} s", duration.as_secs_f64()),
    }
}

fn get_no_size<T>(_: &T) -> u64 {
    0
}

fn count_tracks(res: &ListTracksByTapeRes) -> u64 {
    res.tracks.len() as u64
}

fn count_bytes(res: &GetSliceRes) -> u64 {
    res.data.len() as u64
}

impl TimedApi {
    fn new(inner: HttpApi) -> Self {
        Self {
            inner,
            calls: Mutex::new(Vec::new()),
            delays: Mutex::new(HashMap::new()),
        }
    }

    fn set_delays(&self, delays: HashMap<Address, Duration>) {
        *self.delays.lock().unwrap_or_else(PoisonError::into_inner) = delays;
    }

    fn get_delay(&self, peer: Address) -> Option<Duration> {
        let delays = self.delays.lock().unwrap_or_else(PoisonError::into_inner);
        delays.get(&peer).copied()
    }

    /// Every call recorded since the last take
    fn take_calls(&self) -> Vec<Call> {
        let mut calls = self.calls.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *calls)
    }

    async fn time<T>(
        &self,
        op: &'static str,
        peer: Address,
        pending: impl Future<Output = Result<T, ApiError>>,
    ) -> Result<T, ApiError> {
        self.time_sized(op, peer, pending, get_no_size).await
    }

    async fn time_sized<T>(
        &self,
        op: &'static str,
        peer: Address,
        pending: impl Future<Output = Result<T, ApiError>>,
        size: fn(&T) -> u64,
    ) -> Result<T, ApiError> {
        let began = Instant::now();
        if let Some(delay) = self.get_delay(peer) {
            tokio::time::sleep(delay).await;
        }
        let res = pending.await;
        let took = began.elapsed();
        let (size, error) = match &res {
            Ok(value) => (size(value), None),
            Err(error) => (0, Some(get_call_error(error))),
        };
        let call = Call {
            op,
            peer,
            began,
            took,
            size,
            error,
        };
        let mut calls = self.calls.lock().unwrap_or_else(PoisonError::into_inner);
        calls.push(call);
        res
    }
}

#[async_trait]
impl Api for TimedApi {
    async fn put_slice(
        &self,
        node: Address,
        req: &PutSliceReq,
    ) -> Result<PutSliceRes, ApiError> {
        self.time("put_slice", node, self.inner.put_slice(node, req)).await
    }

    async fn get_slice(
        &self,
        node: Address,
        req: &GetSliceReq,
    ) -> Result<GetSliceRes, ApiError> {
        let pending = self.inner.get_slice(node, req);
        self.time_sized("get_slice", node, pending, count_bytes).await
    }

    async fn get_slice_window(
        &self,
        node: Address,
        req: &GetSliceWindowReq,
    ) -> Result<GetSliceWindowRes, ApiError> {
        let pending = self.inner.get_slice_window(node, req);
        self.time("get_slice_window", node, pending).await
    }

    async fn get_track(
        &self,
        node: Address,
        req: &GetTrackReq,
    ) -> Result<GetTrackRes, ApiError> {
        self.time("get_track", node, self.inner.get_track(node, req)).await
    }

    async fn get_track_by_number(
        &self,
        node: Address,
        req: &GetTrackByNumberReq,
    ) -> Result<GetTrackByNumberRes, ApiError> {
        let pending = self.inner.get_track_by_number(node, req);
        self.time("get_track_by_number", node, pending).await
    }

    async fn find_track(
        &self,
        node: Address,
        req: &FindTrackReq,
    ) -> Result<FindTrackRes, ApiError> {
        self.time("find_track", node, self.inner.find_track(node, req)).await
    }

    async fn find_track_by_name(
        &self,
        node: Address,
        req: &FindTrackByNameReq,
    ) -> Result<FindTrackByNameRes, ApiError> {
        let pending = self.inner.find_track_by_name(node, req);
        self.time("find_track_by_name", node, pending).await
    }

    async fn list_tracks_by_tape(
        &self,
        node: Address,
        req: &ListTracksByTapeReq,
    ) -> Result<ListTracksByTapeRes, ApiError> {
        let pending = self.inner.list_tracks_by_tape(node, req);
        self.time_sized(LIST_OP, node, pending, count_tracks).await
    }

    async fn list_objects(
        &self,
        node: Address,
        req: &ListObjectsReq,
    ) -> Result<ListObjectsRes, ApiError> {
        let pending = self.inner.list_objects(node, req);
        self.time("list_objects", node, pending).await
    }

    async fn list_shares_by_tape(
        &self,
        node: Address,
        req: &ListSharesByTapeReq,
    ) -> Result<ListSharesByTapeRes, ApiError> {
        let pending = self.inner.list_shares_by_tape(node, req);
        self.time("list_shares_by_tape", node, pending).await
    }

    async fn list_shares_by_reader(
        &self,
        node: Address,
        req: &ListSharesByReaderReq,
    ) -> Result<ListSharesByReaderRes, ApiError> {
        let pending = self.inner.list_shares_by_reader(node, req);
        self.time("list_shares_by_reader", node, pending).await
    }

    async fn get_track_data(
        &self,
        node: Address,
        req: &GetTrackDataReq,
    ) -> Result<GetTrackDataRes, ApiError> {
        let pending = self.inner.get_track_data(node, req);
        self.time("get_track_data", node, pending).await
    }

    async fn get_track_proof(
        &self,
        node: Address,
        req: &GetTrackProofReq,
    ) -> Result<GetTrackProofRes, ApiError> {
        let pending = self.inner.get_track_proof(node, req);
        self.time("get_track_proof", node, pending).await
    }

    async fn get_track_name(
        &self,
        node: Address,
        req: &GetTrackNameReq,
    ) -> Result<GetTrackNameRes, ApiError> {
        let pending = self.inner.get_track_name(node, req);
        self.time("get_track_name", node, pending).await
    }

    async fn sync_slices(
        &self,
        node: Address,
        req: &SyncSlicesReq,
    ) -> Result<SyncSlicesRes, ApiError> {
        let pending = self.inner.sync_slices(node, req);
        self.time("sync_slices", node, pending).await
    }

    async fn sync_track_data(
        &self,
        node: Address,
        req: &SyncTrackDataReq,
    ) -> Result<SyncTrackDataRes, ApiError> {
        let pending = self.inner.sync_track_data(node, req);
        self.time("sync_track_data", node, pending).await
    }

    async fn repair(
        &self,
        node: Address,
        req: &RepairReq,
    ) -> Result<RepairRes, ApiError> {
        self.time("repair", node, self.inner.repair(node, req)).await
    }

    async fn certify(
        &self,
        node: Address,
        req: &CertifyReq,
    ) -> Result<CertifyRes, ApiError> {
        self.time("certify", node, self.inner.certify(node, req)).await
    }

    async fn invalidate(
        &self,
        node: Address,
        req: &InvalidateReq,
    ) -> Result<InvalidateRes, ApiError> {
        self.time("invalidate", node, self.inner.invalidate(node, req)).await
    }

    async fn vote(&self, node: Address, req: &VoteReq) -> Result<VoteRes, ApiError> {
        self.time("vote", node, self.inner.vote(node, req)).await
    }

    async fn challenge(
        &self,
        node: Address,
        req: &ChallengeReq,
    ) -> Result<ChallengeRes, ApiError> {
        self.time("challenge", node, self.inner.challenge(node, req)).await
    }

    async fn get_health(
        &self,
        node: Address,
        req: &GetHealthReq,
    ) -> Result<GetHealthRes, ApiError> {
        self.time("get_health", node, self.inner.get_health(node, req)).await
    }

    fn accepted_bytes(&self) -> u64 {
        self.inner.accepted_bytes()
    }

    fn is_gateway(&self) -> bool {
        self.inner.is_gateway()
    }
}

impl EpochReport {
    /// One line with the epoch's outcome and where its time went
    fn describe(&self, peers: &PeerManager) -> String {
        let outcome = match &self.outcome {
            Ok(fetched) => {
                format!("tracks {} entries {}", fetched.tracks, fetched.entries)
            }
            Err(error) => format!("FAILED {error}"),
        };
        let list = self.get_span(&[LIST_OP]);
        let fetch = self.get_span(&FETCH_OPS);
        format!(
            "epoch {}  {}  {outcome}  rpc {}  list {} ({} calls, {} failed, \
             {} empty, slowest {})  fetch {} ({} calls, {} failed, {:.1} MB, \
             slowest {})  decode {}",
            self.epoch.0,
            format_duration(self.took),
            format_duration(self.get_rpc_time()),
            format_duration(list.wall),
            list.calls.len(),
            list.count_failed(),
            list.count_empty(),
            list.describe_slowest(peers),
            format_duration(fetch.wall),
            fetch.calls.len(),
            fetch.count_failed(),
            fetch.get_size() as f64 / MEGABYTE,
            fetch.describe_slowest(peers),
            format_duration(self.get_decode_time()),
        )
    }

    /// The time before the first peer call, which reads the snapshot tape
    fn get_rpc_time(&self) -> Duration {
        let first = self.calls.iter().map(|call| call.began).min();
        match first {
            Some(began) => began.duration_since(self.began),
            None => self.took,
        }
    }

    /// The time after the last peer call, which runs the outer decode
    fn get_decode_time(&self) -> Duration {
        let ended = self.began + self.took;
        let last = self.calls.iter().map(|call| call.began + call.took).max();
        match last {
            Some(last) => ended.saturating_duration_since(last),
            None => Duration::ZERO,
        }
    }

    /// The calls of these kinds and the wall time they covered
    fn get_span(&self, ops: &[&str]) -> Span<'_> {
        let mut calls = Vec::new();
        for call in &self.calls {
            if ops.contains(&call.op) {
                calls.push(call);
            }
        }
        let first = calls.iter().map(|call| call.began).min();
        let last = calls.iter().map(|call| call.began + call.took).max();
        let wall = match (first, last) {
            (Some(first), Some(last)) => last.duration_since(first),
            (Some(_), None) | (None, Some(_)) | (None, None) => Duration::ZERO,
        };
        Span { calls, wall }
    }
}

impl Span<'_> {
    fn count_failed(&self) -> usize {
        self.calls.iter().filter(|call| call.error.is_some()).count()
    }

    /// Calls that worked and returned nothing, as a listing from a peer that
    /// holds none of the tape
    fn count_empty(&self) -> usize {
        let mut empty = 0;
        for call in &self.calls {
            if call.error.is_none() && call.size == 0 {
                empty += 1;
            }
        }
        empty
    }

    fn get_size(&self) -> u64 {
        self.calls.iter().map(|call| call.size).sum()
    }

    /// The slowest call's peer, time and error
    fn describe_slowest(&self, peers: &PeerManager) -> String {
        let Some(call) = self.calls.iter().max_by_key(|call| call.took) else {
            return "none".to_string();
        };
        let name = get_peer_name(peers, call.peer);
        let took = format_duration(call.took);
        match &call.error {
            Some(error) => format!("{name} {took} {}", error.kind),
            None => format!("{name} {took}"),
        }
    }
}

impl PeerTotals {
    fn add(&mut self, call: &Call) {
        match call.op == LIST_OP {
            true => self.list.add(call),
            false => self.fetch.add(call),
        }
        if let Some(error) = &call.error {
            *self.errors.entry(error.kind.clone()).or_default() += 1;
        }
    }

    /// Error kinds, the most frequent first
    fn describe_errors(&self) -> String {
        let mut kinds: Vec<(&String, &usize)> = self.errors.iter().collect();
        kinds.sort_by_key(|(_, count)| Reverse(**count));
        let mut parts = Vec::with_capacity(kinds.len());
        for (kind, count) in kinds {
            parts.push(format!("{kind} {count}"));
        }
        parts.join(", ")
    }
}

impl OpTotals {
    fn add(&mut self, call: &Call) {
        self.calls += 1;
        self.total += call.took;
        self.max = self.max.max(call.took);
        if call.error.is_some() {
            self.failed += 1;
        }
    }

    fn describe(&self) -> String {
        format!(
            "{:>5} {:>4} {:>9} {:>9}",
            self.calls,
            self.failed,
            format_duration(self.total),
            format_duration(self.max)
        )
    }
}
