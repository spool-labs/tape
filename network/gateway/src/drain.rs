//! Applies queued S3 writes to the chain, one in-flight write per bucket.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::join_all;
use tape_rpc::{Rpc, RpcError};
use tape_store_api::Store;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::ContentType;
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_node::context::NodeContext;
use tape_node::core::error::NodeError;
use tape_protocol::Api;
use tape_sdk::error::TapedriveError;
use tape_sdk::object::{MAX_OBJECT_BATCH_BYTES, MAX_OBJECT_BATCH_ITEMS, ObjectBatchItem};
use tape_sdk::stream::manifest::{max_track_size, ChunkManifest};
use tape_store::TapeStore;
use tape_store::ops::{TapeOps, TrackOps, track_has_left};
use tape_store::types::{PendingOp, PendingState, PendingWrite, TapeInfo};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::http::handlers::resolve::{ResolvedObject, resolve_object};
use crate::http::handlers::s3::write::S3WriteContext;
use crate::http::handlers::share::is_private_queued;
use crate::metrics;
use crate::staging::StagingStore;

/// How often the drain looks for work regardless of an enqueue signal.
const DRAIN_TICK: Duration = Duration::from_millis(500);
/// First retry delay after a failed chain write.
const RETRY_MIN: Duration = Duration::from_secs(1);
/// Ceiling on the exponential retry delay.
const RETRY_MAX: Duration = Duration::from_secs(60);
/// Retry interval once an entry has been marked failed.
const FAILED_RETRY: Duration = Duration::from_secs(300);
/// Retry delay while the chain is between writers
const CHAIN_BUSY_RETRY: Duration = Duration::from_millis(500);
/// Consecutive permanent failures before an entry is parked.
const MAX_ATTEMPTS: u32 = 3;
/// An entry waits out this many busy refusals at the floor before it joins the transient curve
const MAX_BUSY_HOLDS: u32 = 20;
/// How often one bucket's transient outage is logged, however many entries hit it.
const OUTAGE_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// How often the delegate's SOL balance is read.
const BALANCE_INTERVAL: Duration = Duration::from_secs(60);
/// Balance below which chain attempts pause, since an underfunded payer only shows up as timeouts.
const DELEGATE_LAMPORTS_FLOOR: u64 = 50_000_000;
/// One delete runs this long in a pass, so a large file's chunks don't hold every bucket's work
const DELETE_PASS_LIMIT: Duration = Duration::from_secs(20);

/// Program errors that fail the same way until an operator acts.
const PERMANENT_TRANSACTION_ERRORS: &[&str] = &[
    "insufficient funds",
    "insufficient lamports",
    "insufficient capacity",
    "account already in use",
    "invalid account data for instruction",
    "invalid instruction data",
];

/// Transport and cluster failures the typed variants do not separate.
const TRANSIENT_TRANSACTION_ERRORS: &[&str] = &[
    "blockhash",
    "unreachable",
    "connection",
    "timed out",
    "timeout",
    "quorum",
];

/// Chain messages that mean a write lease is changing hands
const CHAIN_BUSY_ERRORS: &[&str] = &["not the writer", "write token", "short of a quorum"];

/// What a failure does to an entry's next attempt
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    /// The chain is between writers and takes the write again within milliseconds.
    Busy,
    /// Clears on its own once the cluster or a peer is back.
    Transient,
    /// Fails the same way until an operator acts.
    Permanent,
}

/// Sort one failure into the class that decides its retry
fn classify(error: &TapedriveError) -> Failure {
    match error {
        TapedriveError::Rpc(rpc_error) => classify_rpc(rpc_error),
        TapedriveError::Network(_) => Failure::Transient,
        TapedriveError::Peer(_) => Failure::Transient,
        TapedriveError::RateLimited { .. } => Failure::Transient,
        TapedriveError::Io(_) => Failure::Transient,
        TapedriveError::Certification(_) => Failure::Transient,
        TapedriveError::Upload(_) => Failure::Transient,
        TapedriveError::Download(_) => Failure::Transient,
        TapedriveError::NotFound => Failure::Transient,
        TapedriveError::Immutable => Failure::Permanent,
        TapedriveError::TrackLeftTape => Failure::Permanent,
        TapedriveError::InsufficientCapacity { .. } => Failure::Permanent,
        TapedriveError::CommitmentMismatch => Failure::Permanent,
        TapedriveError::MissingPayer => Failure::Permanent,
        TapedriveError::Encoding(_) => Failure::Permanent,
        TapedriveError::InvalidArgument(_) => Failure::Permanent,
        TapedriveError::Stream(_) => Failure::Permanent,
        TapedriveError::Privacy(_) => Failure::Permanent,
    }
}

/// Sort one RPC failure
fn classify_rpc(error: &RpcError) -> Failure {
    match error {
        RpcError::Transaction { message, .. }
        | RpcError::Request(message)
        | RpcError::Internal(message) => classify_message(message),
        RpcError::Timeout(_) => Failure::Transient,
        RpcError::BlockNotAvailable => Failure::Transient,
        RpcError::BlockPruned => Failure::Transient,
        RpcError::AllEndpointsFailed { .. } => Failure::Transient,
        RpcError::AccountNotFound(_) => Failure::Transient,
        RpcError::TransactionNotFound(_) => Failure::Transient,
        RpcError::BlockhashExpired => Failure::Transient,
        RpcError::TransactionExpired(_) => Failure::Transient,
        RpcError::SlotSkipped => Failure::Permanent,
        RpcError::Deserialization(_) => Failure::Permanent,
    }
}

/// Sort a chain failure by its message; an unrecognised one stays transient
fn classify_message(message: &str) -> Failure {
    if is_chain_busy(message) {
        return Failure::Busy;
    }
    let message = message.to_lowercase();
    for permanent in PERMANENT_TRANSACTION_ERRORS {
        if message.contains(permanent) {
            return Failure::Permanent;
        }
    }
    for transient in TRANSIENT_TRANSACTION_ERRORS {
        if message.contains(transient) {
            return Failure::Transient;
        }
    }
    Failure::Transient
}

/// Whether a chain message reports a write lease changing hands
fn is_chain_busy(message: &str) -> bool {
    let message = message.to_lowercase();
    for busy in CHAIN_BUSY_ERRORS {
        if message.contains(busy) {
            return true;
        }
    }
    false
}

/// Retry state for one entry.
struct Retry {
    /// Failures of any kind, for the backoff curve.
    steps: u32,
    /// Permanent failures only; a transient one never parks the entry.
    attempts: u32,
    /// Busy refusals in a row, so a chain with no writer stops getting 2 Hz retries.
    busy_holds: u32,
    next_attempt: Instant,
}

impl Retry {
    /// Fresh state for an entry with nothing held against it.
    fn new() -> Self {
        Self {
            steps: 0,
            attempts: 0,
            busy_holds: 0,
            next_attempt: Instant::now(),
        }
    }

    /// Push the next attempt out for one failure, returning the permanent-failure count.
    fn back_off(&mut self, failure: Failure) -> u32 {
        match failure {
            Failure::Busy => {
                self.busy_holds = self.busy_holds.saturating_add(1);
                if self.busy_holds <= MAX_BUSY_HOLDS {
                    self.next_attempt = Instant::now() + CHAIN_BUSY_RETRY;
                    return self.attempts;
                }
                self.steps = self.steps.saturating_add(1);
            }
            Failure::Transient => {
                self.busy_holds = 0;
                self.steps = self.steps.saturating_add(1);
            }
            Failure::Permanent => {
                self.busy_holds = 0;
                self.steps = self.steps.saturating_add(1);
                self.attempts = self.attempts.saturating_add(1);
            }
        }
        let is_parked = matches!(failure, Failure::Permanent) && self.attempts >= MAX_ATTEMPTS;
        self.next_attempt = Instant::now() + retry_delay(self.steps, is_parked);
        self.attempts
    }
}

/// What the drain reports about its own health.
#[derive(Clone, Debug, Default)]
pub struct DrainHealth {
    /// Delegate signer balance in lamports, once it has been read.
    pub delegate_lamports: Option<u64>,
    /// Why chain attempts are held, when they are.
    pub paused_reason: Option<String>,
}

/// The drain's health, published for the admin control plane.
#[derive(Default)]
pub struct DrainStatus {
    health: Mutex<DrainHealth>,
}

impl DrainStatus {
    /// An empty status.
    pub fn new() -> Self {
        Self::default()
    }

    /// The last published health.
    pub fn health(&self) -> DrainHealth {
        match self.health.lock() {
            Ok(health) => health.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// Replace the published health.
    fn publish(&self, health: DrainHealth) {
        match self.health.lock() {
            Ok(mut current) => *current = health,
            Err(poisoned) => *poisoned.into_inner() = health,
        }
    }
}

/// One retry state per queued entry, keyed by bucket and key
#[derive(Default)]
struct RetryTable {
    entries: Mutex<HashMap<(Address, Vec<u8>), Retry>>,
}

impl RetryTable {
    /// Push the next attempt out, returning the consecutive permanent-failure count
    fn back_off(&self, tape: Address, key: &[u8], failure: Failure) -> u32 {
        let Ok(mut entries) = self.entries.lock() else {
            return 0;
        };
        entries
            .entry((tape, key.to_vec()))
            .or_insert_with(Retry::new)
            .back_off(failure)
    }

    /// Forget an entry's retry state once it stops needing one
    fn clear(&self, tape: Address, key: &[u8]) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.remove(&(tape, key.to_vec()));
        }
    }

    /// Whether an entry's backoff has elapsed
    fn is_due(&self, tape: Address, key: &[u8]) -> bool {
        let Ok(entries) = self.entries.lock() else {
            return false;
        };
        match entries.get(&(tape, key.to_vec())) {
            Some(retry) => Instant::now() >= retry.next_attempt,
            None => true,
        }
    }
}

/// Drains the durable S3 write queue onto the chain.
pub struct WriteDrain<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    write_ctx: Arc<S3WriteContext>,
    staging: Arc<StagingStore<Db>>,
    retries: RetryTable,
    /// When each bucket's outage was last logged.
    outage_logged: Mutex<HashMap<Address, Instant>>,
    status: Arc<DrainStatus>,
    cancel: CancellationToken,
}

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Build the drain over the queue the S3 listener writes into.
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        write_ctx: Arc<S3WriteContext>,
        staging: Arc<StagingStore<Db>>,
        status: Arc<DrainStatus>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            write_ctx,
            staging,
            retries: RetryTable::default(),
            outage_logged: Mutex::new(HashMap::new()),
            status,
            cancel,
        }
    }

    /// Drain until cancelled, waking on each enqueue and ticking regardless.
    pub async fn run(self) -> Result<(), NodeError> {
        let mut balance_read_at = Instant::now() - BALANCE_INTERVAL;
        loop {
            tokio::select! {
                // Safe: cancellation carries no partial state.
                _ = self.cancel.cancelled() => return Ok(()),
                // Safe: a missed notification is picked up by the next tick.
                _ = self.staging.queued() => {}
                // Safe: sleep is cancellation-safe.
                _ = tokio::time::sleep(DRAIN_TICK) => {}
            }
            if balance_read_at.elapsed() >= BALANCE_INTERVAL {
                self.read_delegate_balance().await;
                balance_read_at = Instant::now();
            }
            self.pass().await;
        }
    }

    /// Read the delegate's balance and hold chain attempts while it is under the floor.
    async fn read_delegate_balance(&self) {
        let delegate = self.write_ctx.delegate_address();
        let lamports = match self.context.rpc.rpc().get_account(&delegate).await {
            Ok(account) => account.lamports,
            // A missing account holds nothing, which is exactly what the floor catches.
            Err(RpcError::AccountNotFound(_)) => 0,
            Err(error) => {
                warn!(%error, %delegate, "s3 drain: delegate balance unavailable");
                return;
            }
        };
        metrics::set_delegate_lamports(lamports);

        let was_paused = self.status.health().paused_reason.is_some();
        let paused_reason = match lamports < DELEGATE_LAMPORTS_FLOOR {
            true => Some(format!(
                "delegate {delegate} holds {lamports} lamports, under the {DELEGATE_LAMPORTS_FLOOR} floor"
            )),
            false => None,
        };
        if let Some(reason) = &paused_reason {
            if !was_paused {
                warn!(%reason, "s3 drain: chain writes paused, queue holding");
            }
        }
        self.status.publish(DrainHealth {
            delegate_lamports: Some(lamports),
            paused_reason,
        });
    }

    /// Whether chain attempts are held right now.
    fn is_paused(&self) -> bool {
        self.status.health().paused_reason.is_some()
    }

    /// One sweep of every bucket with queued work.
    async fn pass(&self) {
        let tapes = match self.staging.tapes() {
            Ok(tapes) => tapes,
            Err(error) => {
                warn!(%error, "s3 drain: listing queued buckets failed");
                return;
            }
        };

        let mut passes = Vec::with_capacity(tapes.len());
        for tape in tapes {
            passes.push(self.drain_tape(tape));
        }
        let remaining: u64 = join_all(passes).await.into_iter().sum();
        metrics::set_pending_writes_queued(remaining);
        metrics::set_pending_writes_queued_bytes(self.staging.queued_bytes());
    }

    /// Apply one bucket's entries in queue order, returning how many are left.
    async fn drain_tape(&self, tape: Address) -> u64 {
        let entries = match self.staging.entries(tape) {
            Ok(entries) => entries,
            Err(error) => {
                warn!(%error, %tape, "s3 drain: reading a bucket's queue failed");
                return 0;
            }
        };

        let mut remaining = 0;
        let mut run = Vec::new();
        for (key, write) in entries {
            if self.cancel.is_cancelled() {
                remaining += 1;
                continue;
            }
            if matches!(write.state, PendingState::Landed { .. }) {
                // the entry knows the file its put replaced, so it stays until that file is gone
                if !self.clean_up(tape, &key, &write).await || !self.reap(tape, &key, &write) {
                    remaining += 1;
                }
                continue;
            }
            // An attempted entry stays until the index catches up and it is reaped.
            remaining += 1;
            if self.is_paused() || !self.retries.is_due(tape, &key) {
                continue;
            }
            match self.batch_candidate(tape, &key, &write) {
                Some(candidate) => run.push(candidate),
                None => {
                    // Queue order holds, so everything before this entry goes first.
                    self.write_run(tape, std::mem::take(&mut run)).await;
                    self.attempt(tape, &key, &write).await;
                }
            }
        }
        self.write_run(tape, run).await;
        remaining
    }

    /// A queued put that can share a batch: a fresh object of one track, or one replacing different content
    fn batch_candidate(&self, tape: Address, key: &[u8], write: &PendingWrite) -> Option<Candidate> {
        let PendingOp::Put { etag, size, old_track, .. } = write.op else {
            return None;
        };
        let name = String::from_utf8(key.to_vec()).ok()?;
        let max_size = max_track_size(self.context.params().profile) as u64;
        if name.is_empty() || name.contains(['\0', '\n', '\r']) || size > max_size {
            return None;
        }
        // The single path handles matching content, whether landed or left to finish.
        let indexed = resolve_object(self.context.store.as_ref(), tape, key).ok()?;
        if indexed.as_ref().is_some_and(|object| object.etag == etag) {
            return None;
        }
        Some(Candidate {
            name,
            write: write.clone(),
            old_track: old_track.or(indexed.map(|object| object.track_address)),
        })
    }

    /// Write consecutive batchable puts in runs within the batch limits, each run with one set of flags
    async fn write_run(&self, tape: Address, candidates: Vec<Candidate>) {
        let mut sizes = Vec::with_capacity(candidates.len());
        let mut flags = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            sizes.push(candidate.size());
            flags.push(candidate.flags());
        }
        let mut candidates = candidates.into_iter();
        for run in split_runs(&sizes, &flags) {
            let run_flags = flags.get(run.start).copied().unwrap_or(TrackFlags::NONE);
            let batch: Vec<Candidate> = candidates.by_ref().take(run.len()).collect();
            self.write_batch(tape, batch, run_flags).await;
        }
    }

    /// One batch through the SDK pipeline, every track with `flags`; a rejected batch retries its entries one by one
    async fn write_batch(&self, tape: Address, candidates: Vec<Candidate>, flags: u64) {
        let mut items = Vec::with_capacity(candidates.len());
        let mut entries = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let key = candidate.name.as_bytes().to_vec();
            let Ok(Some(data)) = self.staging.bytes(tape, &key) else {
                // A row without bytes gets the single path's error.
                self.attempt(tape, &key, &candidate.write).await;
                continue;
            };
            let PendingOp::Put { content_type, etag, .. } = candidate.write.op else {
                continue;
            };
            items.push(ObjectBatchItem {
                name: candidate.name,
                data,
                content_type,
                plan: self.staging.take_plan(&etag),
            });
            entries.push((key, candidate.write, candidate.old_track));
        }
        if items.is_empty() {
            return;
        }

        let written = self
            .write_ctx
            .write_objects(self.context.as_ref(), tape, items, flags)
            .await;
        match written {
            Ok(receipts) => {
                for ((key, write, old_track), receipt) in entries.iter().zip(receipts) {
                    let replaced = old_track.filter(|old_track| *old_track != receipt.address);
                    self.set_replaced(tape, key, write, replaced);
                    self.landed(tape, key, write, receipt.address);
                }
            }
            // The whole batch was in flight when its tape was cleared.
            Err(TapedriveError::TrackLeftTape) => {
                for (key, write, _) in &entries {
                    self.drop_left(tape, key, write);
                }
            }
            Err(error) if entries.len() == 1 || !matches!(classify(&error), Failure::Permanent) => {
                for (key, write, _) in &entries {
                    self.record_failure(tape, key, write, &error);
                }
            }
            Err(error) => {
                warn!(%error, %tape, entries = entries.len(), "s3 drain: batch rejected, writing its entries one by one");
                for (key, write, _) in &entries {
                    self.attempt(tape, key, write).await;
                }
            }
        }
    }

    /// Record the file a put replaced, so `clean_up` deletes it before the entry is reaped
    ///
    /// A put that replaced nothing, or kept the track its key held, records nothing.
    fn set_replaced(&self, tape: Address, key: &[u8], write: &PendingWrite, replaced: Option<Address>) {
        if let Err(error) = self.staging.set_old_track(tape, key, write.seq, replaced) {
            warn!(%error, %tape, "s3 drain: recording a replaced file failed");
        }
    }

    /// Delete the file a landed put replaced, returning whether nothing is left to clean up
    ///
    /// A large file takes several passes. A cleanup that fails is given up,
    /// and the old file stays on the tape for a sweep.
    async fn clean_up(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        let PendingOp::Put { old_track: Some(old_track), .. } = write.op else {
            return true;
        };
        if self.is_paused() {
            return false;
        }

        match self.delete_file(tape, old_track).await {
            Ok(false) => return false,
            Ok(true) => {}
            Err(error) => {
                debug!(%error, %tape, %old_track, "s3 drain: overwrite delete failed, old file left for a sweep");
            }
        }
        self.set_replaced(tape, key, write, None);
        true
    }

    /// Delete the file at `track` with its chunks, returning whether the delete finished
    ///
    /// An upload holds the bucket's lock for its whole write, so a delete
    /// under the same lock never runs against one that reuses the file's
    /// chunks, and a busy bucket is left for a later pass. A large file stops
    /// at `DELETE_PASS_LIMIT` and carries on in a later pass, since its
    /// manifest goes last.
    async fn delete_file(&self, tape: Address, track: Address) -> Result<bool, TapedriveError> {
        let Some(_guard) = self.staging.try_lock_tape(tape) else {
            return Ok(false);
        };
        let delete = self.write_ctx.delete_object(self.context.as_ref(), tape, track);
        match timeout(DELETE_PASS_LIMIT, delete).await {
            Ok(Ok(())) | Ok(Err(TapedriveError::NotFound)) => Ok(true),
            Ok(Err(error)) => Err(error),
            Err(_) => Ok(false),
        }
    }

    /// Drop a landed entry once the object index agrees with it.
    fn reap(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        let indexed = match resolve_object(self.context.store.as_ref(), tape, key) {
            Ok(indexed) => indexed,
            Err(error) => {
                warn!(%error, %tape, "s3 drain: object index lookup failed");
                return false;
            }
        };
        let flags = get_flags(write);
        let is_served = match &indexed {
            Some(resolved) => self.is_serving(tape, resolved.track_address, flags),
            None => false,
        };
        let store = self.context.store.as_ref();
        if !reap_landed(&self.staging, store, tape, key, write, indexed.as_ref(), is_served) {
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Whether readers get a write with `flags` from this track
    ///
    /// The track is certified, which the read path checks the same way, and it is as
    /// private as the write lands. A put of the same bytes with other flags goes to a
    /// new track, and the old one would answer for it until the index moves on.
    fn is_serving(&self, tape: Address, track: Address, flags: u64) -> bool {
        let (serving, tape_row) = match self.get_track_and_tape(tape, track) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, %track, "s3 drain: track lookup failed");
                return false;
            }
        };
        let is_certified = serving.as_ref().is_some_and(CompressedTrack::is_certified);
        is_certified && is_same_privacy(serving.as_ref(), tape_row.as_ref(), flags)
    }

    /// A track and its tape as the store and the confirmed blocks have them
    fn get_track_and_tape(
        &self,
        tape: Address,
        track: Address,
    ) -> Result<(Option<CompressedTrack>, Option<TapeInfo>), TapedriveError> {
        let store = self.context.store.as_ref();
        let track_row = store
            .get_track(track)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        let tape_row = store
            .get_tape(tape)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        Ok((
            self.context.pending.apply_to_track(track, track_row),
            self.context.pending.apply_to_tape(tape, tape_row),
        ))
    }

    /// Try the chain write for one entry, honouring its backoff.
    async fn attempt(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        if self.is_paused() || !self.retries.is_due(tape, key) {
            return false;
        }

        match self.write_chain(tape, key, write).await {
            Ok(Some(track)) => self.landed(tape, key, write, track),
            // a delete that found its bucket busy, or ran to its limit, carries on in the next pass
            Ok(None) => {}
            Err(TapedriveError::Immutable) => return self.drop_refused(tape, key, write),
            Err(TapedriveError::TrackLeftTape) => return self.drop_left(tape, key, write),
            Err(error) => self.record_failure(tape, key, write, &error),
        }
        // The index has not seen the write yet, so the entry stays.
        false
    }

    /// Drop a queued delete of an immutable track. The chain never takes it,
    /// and the entry would hide the object for as long as it stayed.
    fn drop_refused(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        warn!(
            %tape,
            key = %String::from_utf8_lossy(key),
            "s3 drain: delete dropped, the track is immutable"
        );
        if let Err(error) = self.staging.remove(tape, key, write.seq) {
            warn!(%error, %tape, "s3 drain: dropping a refused delete failed");
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Drop a queued write whose tape was closed, rewound or renewed while the
    /// write was in flight. Its track left the tape before it certified, and
    /// the write was accepted for the tape as it was.
    fn drop_left(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        warn!(
            %tape,
            key = %String::from_utf8_lossy(key),
            "s3 drain: write dropped, its tape was closed, rewound or renewed in mid-write"
        );
        if let Err(error) = self.staging.remove(tape, key, write.seq) {
            warn!(%error, %tape, "s3 drain: dropping a write its tape left behind failed");
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Record that an entry's write reached the chain as `track`
    fn landed(&self, tape: Address, key: &[u8], write: &PendingWrite, track: Address) {
        self.retries.clear(tape, key);
        metrics::inc_pending_write("landed");
        // Superseded in flight: the track went to the entry that replaced it.
        if let Err(error) =
            self.staging.set_state(tape, key, write.seq, PendingState::Landed { track })
        {
            warn!(%error, %tape, "s3 drain: marking an entry landed failed");
        }
    }

    /// Perform one entry's chain operation, returning the track it settled on, or nothing for a delete that is not finished
    async fn write_chain(
        &self,
        tape: Address,
        key: &[u8],
        write: &PendingWrite,
    ) -> Result<Option<Address>, TapedriveError> {
        match write.op {
            PendingOp::Put { content_type, old_track, etag, flags, .. } => {
                let (track, replaced) =
                    self.put(tape, key, content_type, old_track, etag, flags).await?;
                self.set_replaced(tape, key, write, replaced);
                Ok(Some(track))
            }
            PendingOp::Delete { track } => self.delete(tape, key, track).await,
        }
    }

    /// Write a queued object with its `flags`, returning its track and the file it replaced
    ///
    /// The replaced file is one the write could not reuse. It is deleted
    /// later, by `clean_up`.
    async fn put(
        &self,
        tape: Address,
        key: &[u8],
        content_type: ContentType,
        old_track: Option<Address>,
        etag: Hash,
        flags: u64,
    ) -> Result<(Address, Option<Address>), TapedriveError> {
        // A queued Put with no payload is a corrupt row, not an outage.
        let bytes = self
            .staging
            .bytes(tape, key)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?
            .ok_or_else(|| {
                TapedriveError::InvalidArgument(format!(
                    "queued object {} on {tape} has no stored payload",
                    String::from_utf8_lossy(key)
                ))
            })?;

        let existing = match old_track {
            Some(track) => Some(track),
            None => self.indexed_track(tape, key)?,
        };
        let mut reused = None;
        if let Some(track) = existing {
            if self.can_reuse(tape, track, flags)? {
                reused = Some(track);
            }
        }
        let plan = self.staging.take_plan(&etag);
        let (_etag, track) = self
            .write_ctx
            .write_object(self.context.as_ref(), tape, key, content_type, &bytes, reused, plan, flags)
            .await?;
        // a track the write could not reuse was replaced, unless the write settled on that very track
        let replaced = match reused {
            Some(_) => None,
            None => existing.filter(|existing| *existing != track),
        };
        Ok((track, replaced))
    }

    /// Whether a put with `flags` may finish or keep the track its key holds
    ///
    /// The SDK reuses a track that holds the same bytes whatever its flags, so a put
    /// marked private would stay on a public track. It also deletes a track
    /// it replaces on the spot, so a large file's manifest is kept from it:
    /// that file is deleted by `clean_up`, a pass at a time.
    fn can_reuse(&self, tape: Address, track: Address, flags: u64) -> Result<bool, TapedriveError> {
        let (existing, tape_row) = self.get_track_and_tape(tape, track)?;
        let is_manifest_size = existing
            .as_ref()
            .is_some_and(|existing| ChunkManifest::is_size(existing.size));

        Ok(!is_manifest_size && is_same_privacy(existing.as_ref(), tape_row.as_ref(), flags))
    }

    /// Delete the file a queued delete is for, returning its track once the delete is finished
    ///
    /// A key that is already gone is a success.
    async fn delete(
        &self,
        tape: Address,
        key: &[u8],
        landed: Option<Address>,
    ) -> Result<Option<Address>, TapedriveError> {
        let track = match landed {
            Some(track) => Some(track),
            None => self.indexed_track(tape, key)?,
        };
        let Some(track) = track else {
            return Ok(Some(Address::default()));
        };

        match self.delete_file(tape, track).await? {
            true => Ok(Some(track)),
            false => Ok(None),
        }
    }

    /// The track the object index binds this key to right now.
    fn indexed_track(&self, tape: Address, key: &[u8]) -> Result<Option<Address>, TapedriveError> {
        let resolved = resolve_object(self.context.store.as_ref(), tape, key)
            .map_err(|error| TapedriveError::InvalidArgument(error.to_string()))?;
        Ok(resolved.map(|object| object.track_address))
    }

    /// Record a failed attempt and back off; only permanent failures count towards parking.
    fn record_failure(
        &self,
        tape: Address,
        key: &[u8],
        write: &PendingWrite,
        error: &TapedriveError,
    ) {
        let failure = classify(error);
        let attempts = self.retries.back_off(tape, key, failure);
        match failure {
            Failure::Busy | Failure::Transient => {
                self.log_outage(tape, error);
                return;
            }
            Failure::Permanent => {}
        }

        warn!(
            %error,
            %tape,
            key = %String::from_utf8_lossy(key),
            attempts,
            "s3 drain: chain write rejected, will retry"
        );
        if attempts < MAX_ATTEMPTS {
            return;
        }
        if matches!(write.state, PendingState::Failed { .. }) {
            return;
        }
        metrics::inc_pending_write("failed");
        let state = PendingState::Failed {
            error: error.to_string(),
            attempts,
        };
        if let Err(store_error) = self.staging.set_state(tape, key, write.seq, state) {
            warn!(%store_error, %tape, "s3 drain: marking an entry failed did not stick");
        }
    }

    /// Log one bucket's outage at most once a minute.
    fn log_outage(&self, tape: Address, error: &TapedriveError) {
        let Ok(mut logged) = self.outage_logged.lock() else {
            return;
        };
        let now = Instant::now();
        match logged.get(&tape) {
            Some(last) if now.duration_since(*last) < OUTAGE_LOG_INTERVAL => return,
            Some(_) => {}
            None => {}
        }
        logged.insert(tape, now);
        warn!(%error, %tape, "s3 drain: chain unreachable, queue holding");
    }

}

/// A queued put headed for a batch
struct Candidate {
    name: String,
    write: PendingWrite,
    old_track: Option<Address>,
}

impl Candidate {
    fn size(&self) -> u64 {
        match self.write.op {
            PendingOp::Put { size, .. } => size,
            PendingOp::Delete { .. } => 0,
        }
    }

    fn flags(&self) -> u64 {
        get_flags(&self.write)
    }
}

/// The track flags a queued write adds to its tape's; a delete adds none
fn get_flags(write: &PendingWrite) -> u64 {
    match write.op {
        PendingOp::Put { flags, .. } => flags,
        PendingOp::Delete { .. } => TrackFlags::NONE,
    }
}

/// Whether a write with `flags` lands with the privacy the `existing` track has
///
/// The write lands private when its tape is private or its flags say so. A track
/// this gateway has yet to see counts as different, so the write goes to a new track.
fn is_same_privacy(
    existing: Option<&CompressedTrack>,
    tape: Option<&TapeInfo>,
    flags: u64,
) -> bool {
    existing.is_some_and(|existing| existing.is_private() == is_private_queued(tape, flags))
}

/// Whether a landed entry's track has left its tape: the tape was rewound,
/// renewed or closed after the write landed. The index will never show the
/// object, so the entry would wait for good.
fn is_stranded<Db: Store>(store: &TapeStore<Db>, tape: Address, write: &PendingWrite) -> bool {
    let PendingState::Landed { track } = write.state else {
        return false;
    };
    let (Ok(Some(track)), Ok(tape_row)) = (store.get_track(track), store.get_tape(tape)) else {
        return false;
    };
    track_has_left(tape_row.as_ref(), &track)
}

/// Drop a landed entry from the queue once the object index agrees with it, which frees its bytes
///
/// A put stays until its indexed track serves it, certified and as private as the put lands,
/// since reads serve the staged copy until then.
/// An entry whose track left its tape goes too, since the index will never show it.
fn reap_landed<Db: Store>(
    staging: &StagingStore<Db>,
    store: &TapeStore<Db>,
    tape: Address,
    key: &[u8],
    write: &PendingWrite,
    indexed: Option<&ResolvedObject>,
    is_served: bool,
) -> bool {
    // A stream's index ETag is its manifest's, so a put also shows once the index binds the key to the track it landed on.
    let landed = match write.state {
        PendingState::Landed { track } => Some(track),
        PendingState::Queued | PendingState::Failed { .. } => None,
    };
    let is_visible = match write.op {
        PendingOp::Put { etag, .. } => is_served && indexed.is_some_and(|resolved| {
            resolved.etag == etag || landed == Some(resolved.track_address)
        }),
        PendingOp::Delete { .. } => indexed.is_none(),
    };
    if !is_visible && !is_stranded(store, tape, write) {
        return false;
    }

    if let Err(error) = staging.remove(tape, key, write.seq) {
        warn!(%error, %tape, "s3 drain: dropping a landed entry failed");
        return false;
    }
    true
}

/// Cut consecutive puts into runs within the batch's item and byte limits, in queue order
///
/// A run also ends where the flags change, since one batch writes every track with one set.
fn split_runs(sizes: &[u64], flags: &[u64]) -> Vec<Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    let mut bytes = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        let is_full = index - start == MAX_OBJECT_BATCH_ITEMS
            || bytes + size > MAX_OBJECT_BATCH_BYTES;
        let is_flagged_apart = flags.get(index) != flags.get(start);
        if (is_full || is_flagged_apart) && index > start {
            runs.push(start..index);
            start = index;
            bytes = 0;
        }
        bytes += size;
    }
    if start < sizes.len() {
        runs.push(start..sizes.len());
    }
    runs
}

/// The wait before the next attempt: exponential to a minute, or the slow beat once parked.
fn retry_delay(steps: u32, is_parked: bool) -> Duration {
    if is_parked {
        return FAILED_RETRY;
    }
    let doubled = RETRY_MIN.saturating_mul(1u32 << steps.saturating_sub(1).min(6));
    doubled.min(RETRY_MAX)
}

#[cfg(test)]
mod tests {
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::spooler::VirtualGroup;
    use tape_core::tape::TapeFlags;
    use tape_core::track::types::{TrackKind, TrackState};
    use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::tx::Txid;
    use tape_privacy::errors::PrivacyError;
    use tape_sdk::error::UploadError;
    use tape_sdk::stream::manifest::MAX_TRACK_SIZE;
    use tape_store_memory::MemoryStore;

    use super::*;

    /// A certified track on `tape` with `flags`
    fn track_with(tape: Address, flags: u64) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key: Hash::new_unique(),
            track_number: TrackNumber(0),
            kind: TrackKind::Coded as u64,
            state: TrackState::Certified as u64,
            flags,
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup(0),
            value_hash: Hash::new_unique(),
        }
    }

    // a landed write is stranded once its tape is rewound past its track or
    // closed, and a queued write never is
    #[test]
    fn stranded_by_rewind() {
        let store = TapeStore::new(MemoryStore::new());
        let tape = Address::new_unique();
        let tape_number = TapeNumber(1);
        let row = TapeInfo::new(tape_number, 0, EpochNumber(100), TrackNumber(1));
        store.put_tape(tape, row.clone()).expect("tape row");

        let written = track_with(tape, TrackFlags::NONE);
        let track = written.address();
        store.put_track(track, written).expect("track");

        let put = PendingOp::Put {
            content_type: ContentType::Unknown,
            etag: Hash::new_unique(),
            size: 1024,
            block_time: 1_700_000_000,
            old_track: None,
            flags: TrackFlags::NONE,
        };
        let landed = PendingWrite { seq: 1, op: put.clone(), state: PendingState::Landed { track } };
        let queued = PendingWrite { seq: 2, op: put, state: PendingState::Queued };
        assert!(!is_stranded(&store, tape, &landed));

        let rewound = TapeInfo { tree_start: TrackNumber(1), ..row };
        store.put_tape(tape, rewound).expect("tape row");
        assert!(is_stranded(&store, tape, &landed));
        assert!(!is_stranded(&store, tape, &queued));

        store.delete_tape(tape).expect("close tape");
        assert!(is_stranded(&store, tape, &landed));
    }

    // a landed stream is reaped once the index binds its key to the manifest the drain wrote, which frees its bytes
    #[tokio::test]
    async fn landed_stream_is_reaped() {
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let tape = Address::new([5u8; 32]);
        let manifest = Address::new([6u8; 32]);
        let etag = Hash([1u8; 32]);
        let flags = TrackFlags::NONE;
        staging
            .enqueue_put(tape, b"big", vec![7u8; 16], ContentType::Unknown, etag, 1_700_000_000, flags)
            .await
            .expect("enqueue put");
        let seq = staging.entry(tape, b"big").expect("entry").expect("queued").seq;
        staging
            .set_state(tape, b"big", seq, PendingState::Landed { track: manifest })
            .expect("land");
        let write = staging.entry(tape, b"big").expect("entry").expect("landed");
        // The index holds the manifest's ETag, and the queue holds the whole body's.
        let indexed = ResolvedObject {
            track_address: manifest,
            size: 16,
            etag: Hash([2u8; 32]),
            block_time: None,
            content_type: ContentType::Unknown,
        };

        assert!(reap_landed(&staging, &store, tape, b"big", &write, Some(&indexed), true), "the landed stream stays queued");
        assert_eq!(staging.queued_bytes(), 0);
    }

    // a landed put keeps its staged bytes until its indexed track is certified, then the reap frees them
    #[tokio::test]
    async fn landed_put_waits_for_certify() {
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let tape = Address::new([5u8; 32]);
        let track = Address::new([6u8; 32]);
        let etag = Hash([1u8; 32]);
        let flags = TrackFlags::NONE;
        staging
            .enqueue_put(tape, b"key", vec![7u8; 16], ContentType::Unknown, etag, 1_700_000_000, flags)
            .await
            .expect("enqueue put");
        let seq = staging.entry(tape, b"key").expect("entry").expect("queued").seq;
        staging
            .set_state(tape, b"key", seq, PendingState::Landed { track })
            .expect("land");
        let write = staging.entry(tape, b"key").expect("entry").expect("landed");
        let indexed = ResolvedObject {
            track_address: track,
            size: 16,
            etag,
            block_time: None,
            content_type: ContentType::Unknown,
        };

        assert!(!reap_landed(&staging, &store, tape, b"key", &write, Some(&indexed), false), "an uncertified put was reaped");
        assert_eq!(staging.queued_bytes(), 16);
        assert!(reap_landed(&staging, &store, tape, b"key", &write, Some(&indexed), true), "a certified put stays queued");
        assert_eq!(staging.queued_bytes(), 0);
    }

    // backoff doubles from a second to a minute, and a parked entry gets the slow beat
    // a burst of small puts goes out in runs of the batch's item limit
    #[test]
    fn item_runs() {
        let sizes = vec![4096; 40];
        let flags = vec![TrackFlags::NONE; 40];

        assert_eq!(split_runs(&sizes, &flags), vec![0..32, 32..40]);
    }

    // large puts cut a run at the batch's byte limit
    #[test]
    fn byte_runs() {
        let chunk = MAX_TRACK_SIZE as u64;
        let sizes = vec![chunk, chunk, chunk, chunk, chunk, 1];
        let flags = vec![TrackFlags::NONE; 6];

        assert_eq!(split_runs(&sizes, &flags), vec![0..4, 4..6]);
        assert!(split_runs(&[], &[]).is_empty());
    }

    // a run ends where the flags change, so no batch mixes marked and unmarked puts
    #[test]
    fn flag_runs() {
        let private = TrackFlags::PRIVATE;
        let none = TrackFlags::NONE;
        let sizes = vec![4096; 5];
        let flags = vec![none, none, private, private, none];

        assert_eq!(split_runs(&sizes, &flags), vec![0..2, 2..4, 4..5]);
    }

    // a put reuses the track its key holds only when it lands as private, or as public, as that track
    #[test]
    fn reuse_privacy() {
        let tape = Address::new_unique();
        let ordinary = TapeInfo::new(TapeNumber(1), TapeFlags::NONE, EpochNumber(100), TrackNumber(1));
        let public = track_with(tape, TrackFlags::NONE);
        let private = track_with(tape, TrackFlags::PRIVATE);

        assert!(is_same_privacy(Some(&public), Some(&ordinary), TrackFlags::NONE));
        assert!(is_same_privacy(Some(&private), Some(&ordinary), TrackFlags::PRIVATE));
        assert!(!is_same_privacy(Some(&public), Some(&ordinary), TrackFlags::PRIVATE));
        assert!(!is_same_privacy(Some(&private), Some(&ordinary), TrackFlags::NONE));
        assert!(!is_same_privacy(None, Some(&ordinary), TrackFlags::NONE));
    }

    // on a private tape a put reuses its key's track whether or not the upload marked it
    #[test]
    fn private_tape_reuse() {
        let tape = Address::new_unique();
        let private_tape = TapeInfo::new(TapeNumber(1), TapeFlags::PRIVATE, EpochNumber(100), TrackNumber(1));
        let private = track_with(tape, TrackFlags::PRIVATE);

        assert!(is_same_privacy(Some(&private), Some(&private_tape), TrackFlags::NONE));
        assert!(is_same_privacy(Some(&private), Some(&private_tape), TrackFlags::PRIVATE));
    }

    #[test]
    fn backoff_curve() {
        assert_eq!(retry_delay(1, false), Duration::from_secs(1));
        assert_eq!(retry_delay(2, false), Duration::from_secs(2));
        assert_eq!(retry_delay(5, false), Duration::from_secs(16));
        assert_eq!(retry_delay(7, false), Duration::from_secs(60));
        assert_eq!(retry_delay(99, false), RETRY_MAX, "an outage never exceeds the ceiling");
        assert_eq!(retry_delay(4, true), FAILED_RETRY);
    }

    // transport, cluster and peer failures clear on their own
    #[test]
    fn transient_errors() {
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Timeout(RETRY_MIN))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::AllEndpointsFailed { attempts: 3 })),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request("502".into()))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request("connection reset".into()))),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Upload(UploadError::InsufficientQuorum {
                got: 1,
                need: 14,
            })),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::BlockhashExpired)),
            Failure::Transient
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::TransactionExpired(Txid::default()))),
            Failure::Transient
        );
        assert_eq!(classify(&TapedriveError::NotFound), Failure::Transient);
        assert_eq!(classify(&transaction_error("Blockhash not found")), Failure::Transient);
        assert_eq!(classify(&transaction_error("peer was unreachable")), Failure::Transient);
    }

    // funds, capacity and authorization failures need an operator
    #[test]
    fn permanent_errors() {
        assert_eq!(
            classify(&TapedriveError::InsufficientCapacity {
                need: StorageUnits::from_bytes(2),
                available: StorageUnits::from_bytes(1),
            }),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::InvalidArgument("name too long".into())),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::InvalidArgument(
                "queued object a.txt has no stored payload".into()
            )),
            Failure::Permanent
        );
        assert_eq!(classify(&TapedriveError::MissingPayer), Failure::Permanent);
        assert_eq!(classify(&TapedriveError::Immutable), Failure::Permanent);
        assert_eq!(classify(&TapedriveError::TrackLeftTape), Failure::Permanent);
        assert_eq!(
            classify(&TapedriveError::Privacy(PrivacyError::PlainBytes)),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::SlotSkipped)),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error("Transfer: insufficient lamports 100, need 5000")),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error(
                "Error processing Instruction 0: invalid account data for instruction"
            )),
            Failure::Permanent
        );
        assert_eq!(
            classify(&transaction_error("Allocate: account already in use")),
            Failure::Permanent
        );
    }

    // the chain refuses its own writes while its lease flaps, then takes them milliseconds later
    #[test]
    fn busy_errors() {
        assert_eq!(
            classify(&transaction_error("the log is short of a quorum")),
            Failure::Busy
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Internal(
                "nobody holds the write token".into()
            ))),
            Failure::Busy
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request(
                "RPC request failed: not the writer".into()
            ))),
            Failure::Busy
        );
        assert_eq!(
            classify(&transaction_error("Transfer: insufficient funds 1, need 5000")),
            Failure::Permanent
        );
        assert_eq!(classify(&transaction_error("request timed out")), Failure::Transient);
    }

    // a program refusal reaching the drain untyped still parks the entry
    #[test]
    fn program_refusal_parks() {
        let refusal = "RPC error: RPC request failed: RPC response error -32002: Error processing \
                       Instruction 0: invalid instruction data; Program 4iG5 failed: invalid \
                       instruction data;  tape=7vQf";

        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Request(refusal.into()))),
            Failure::Permanent
        );
        assert_eq!(
            classify(&TapedriveError::Rpc(RpcError::Internal(
                "Transfer: insufficient funds 1, need 5000".into()
            ))),
            Failure::Permanent
        );
    }

    // a busy chain holds an entry at the floor, and the next transient failure starts the curve
    #[test]
    fn busy_holds_the_curve() {
        let mut retry = Retry::new();
        for _ in 0..3 {
            assert_eq!(retry.back_off(Failure::Busy), 0);
        }
        assert_eq!(retry.steps, 0, "a busy chain leaves the curve alone");
        assert_eq!(retry.attempts, 0, "a busy chain never parks an entry");
        let busy_wait = retry.next_attempt.saturating_duration_since(Instant::now());
        assert!(busy_wait <= CHAIN_BUSY_RETRY);

        retry.back_off(Failure::Transient);
        assert_eq!(retry.steps, 1);
        assert_eq!(retry.attempts, 0);
        let transient_wait = retry.next_attempt.saturating_duration_since(Instant::now());
        assert!(transient_wait > CHAIN_BUSY_RETRY && transient_wait <= RETRY_MIN);
    }

    // a chain with no writer stops holding an entry at the floor, and a landed write starts it over
    #[test]
    fn busy_escalates() {
        let table = RetryTable::default();
        let tape = Address::new_unique();
        let key = b"objects/a.txt".as_slice();

        for _ in 0..MAX_BUSY_HOLDS {
            assert_eq!(table.back_off(tape, key, Failure::Busy), 0);
        }
        assert_eq!(steps(&table, tape, key), 0, "the last hold stays at the floor");
        assert!(wait(&table, tape, key) <= CHAIN_BUSY_RETRY);
        assert!(!table.is_due(tape, key), "a held entry waits out the floor");

        table.back_off(tape, key, Failure::Busy);
        assert_eq!(steps(&table, tape, key), 1, "one past the ceiling joins the curve");
        assert_eq!(attempts(&table, tape, key), 0, "a busy chain never parks an entry");
        let escalated = wait(&table, tape, key);
        assert!(escalated > CHAIN_BUSY_RETRY && escalated <= RETRY_MIN);

        // A landed write drops the entry's retry state, so the next refusal is
        // held at the floor again.
        table.clear(tape, key);
        assert!(table.is_due(tape, key), "a cleared entry is due at once");

        assert_eq!(table.back_off(tape, key, Failure::Busy), 0);
        assert_eq!(steps(&table, tape, key), 0);
        assert!(wait(&table, tape, key) <= CHAIN_BUSY_RETRY);
    }

    /// The backoff curve position the table holds for one entry
    fn steps(table: &RetryTable, tape: Address, key: &[u8]) -> u32 {
        with_entry(table, tape, key, |retry| retry.steps)
    }

    /// The parking count the table holds for one entry
    fn attempts(table: &RetryTable, tape: Address, key: &[u8]) -> u32 {
        with_entry(table, tape, key, |retry| retry.attempts)
    }

    /// How long the table still holds one entry back
    fn wait(table: &RetryTable, tape: Address, key: &[u8]) -> Duration {
        with_entry(table, tape, key, |retry| {
            retry.next_attempt.saturating_duration_since(Instant::now())
        })
    }

    fn with_entry<Value>(
        table: &RetryTable,
        tape: Address,
        key: &[u8],
        read: impl FnOnce(&Retry) -> Value,
    ) -> Value {
        let entries = table.entries.lock().expect("retry table");
        let retry = entries.get(&(tape, key.to_vec())).expect("entry held");
        read(retry)
    }

    fn transaction_error(message: &str) -> TapedriveError {
        TapedriveError::Rpc(RpcError::Transaction {
            err: None,
            message: message.to_string(),
            simulated: false,
        })
    }
}
