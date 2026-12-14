//! Recover is the method we use when repair has failed. It rebuilds the whole
//! track from any 7 of its slices and keeps our slice, so it works as long as
//! 7 slices of the track survive anywhere in the spool group.
//!
//! ```text
//! ask peers in waves at distinct positions until each track has 7 good slices
//! keep each slice that matches its hash in the encoding across waves
//! for each track that has 7 good slices:
//!   rebuild the track, and cut our slice out of it
//!   keep our slice if it matches its hash
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use tokio::task::spawn_blocking;
use tracing::warn;

use tape_core::encoding::ErasureCode;
use tape_core::erasure::leaf_position;
use tape_core::spooler::GroupIndex;
use tape_core::types::{SpoolIndex, StorageUnits};
use tape_crypto::address::Address;
use tape_peer::score::PeerOutcome;
use tape_protocol::api::{get_call_outcome, ApiError, SyncSlicesReq, SyncSlicesRes};
use tape_protocol::Api;
use tape_recover::attempt::AttemptFailure;
use tape_recover::fetch::{FetchReq, FetchRes, FetchTrack};
use tape_recover::history::PositionPeer;
use tape_rpc::Rpc;
use tape_slicer::{ErasureCoder, Slicer};
use tape_store_api::Store;

use crate::context::NodeContext;
use crate::features::spool::error::SpoolError;
use crate::features::spool::fetch::{
    get_call_failure, is_slice_of, send_with_time_limit, write_slice_once,
};

/// Cap total elapsed time across waves so sequential hung peers cannot stall forever
const MAX_WAVE_BUDGET_MULTIPLIER: u32 = 3;

/// One peer selected for a recovery wave and the request to send it
struct WaveCall {
    peer: PositionPeer,
    request: SyncSlicesReq,
}

/// Run one recovery fetch in waves across its peers
pub async fn run<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    req: FetchReq,
    limit: Duration,
) -> FetchRes {
    let required = usize::from(context.params().profile.k());
    let mut res = FetchRes::new(req);
    let mut slices = WholeSlices::default();
    run_waves(&context, &mut res, &mut slices, required, limit).await;

    for index in 0..res.req.tracks.len() {
        let track = &res.req.tracks[index];
        let address = track.missing_track.track;
        let written = write_recovered_slice(&context, track, &mut slices);
        let outcome = written.await;
        res.add_track_result(address, outcome);
    }
    add_recover_metrics(&context, &slices, &res);
    res
}

/// Ask unasked peers in waves until every track has `required` distinct
/// verified slices, no eligible peer remains, or the wave budget runs out
async fn run_waves<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    res: &mut FetchRes,
    slices: &mut WholeSlices,
    required: usize,
    limit: Duration,
) {
    let mut asked = vec![false; res.req.peers.len()];
    let mut failed_peers = HashSet::new();
    let started = Instant::now();
    let total_budget = limit.saturating_mul(MAX_WAVE_BUDGET_MULTIPLIER);
    let mut wave_count = 0usize;

    loop {
        let remaining = get_remaining_tracks(&res.req, slices, required);
        if remaining.is_empty() {
            break;
        }
        let Some(wave_limit) = get_wave_limit(wave_count, started, limit, total_budget) else {
            break;
        };
        let wave = select_wave(
            &res.req,
            slices,
            &remaining,
            required,
            &mut asked,
            &failed_peers,
        );
        if wave.is_empty() {
            break;
        }
        let answers = send_wave(context, &wave, wave_limit).await;
        fold_wave_answers(res, slices, &wave, answers, &mut failed_peers);
        wave_count += 1;
    }
}

/// First wave gets `limit`; later waves share the remaining total budget
fn get_wave_limit(
    wave_count: usize,
    started: Instant,
    limit: Duration,
    total_budget: Duration,
) -> Option<Duration> {
    if wave_count == 0 {
        return Some(limit);
    }
    let left = total_budget.saturating_sub(started.elapsed());
    if left.is_zero() {
        return None;
    }
    Some(limit.min(left))
}

/// Tracks that still have fewer than `required` distinct verified slices
fn get_remaining_tracks(
    req: &FetchReq,
    slices: &WholeSlices,
    required: usize,
) -> Vec<Address> {
    let mut remaining = Vec::new();
    for track in &req.tracks {
        let address = track.missing_track.track;
        if slices.count(address) < required {
            remaining.push(address);
        }
    }
    remaining
}

/// Pick up to `needed` unasked peers at distinct positions for this wave,
/// asking each only for remaining tracks that lack a slice at its position
fn select_wave(
    req: &FetchReq,
    slices: &WholeSlices,
    remaining: &[Address],
    required: usize,
    asked: &mut [bool],
    failed_peers: &HashSet<Address>,
) -> Vec<WaveCall> {
    let mut needed = 0usize;
    for address in remaining {
        needed = needed.max(required.saturating_sub(slices.count(*address)));
    }
    if needed == 0 {
        return Vec::new();
    }

    let group = GroupIndex::containing(req.spool);
    let mut wave = Vec::with_capacity(needed);
    let mut wave_positions = HashSet::with_capacity(needed);
    for (index, peer) in req.peers.iter().enumerate() {
        if wave.len() >= needed {
            break;
        }
        if asked[index] || failed_peers.contains(&peer.peer) {
            continue;
        }
        if wave_positions.contains(&peer.position) {
            continue;
        }
        let tracks = get_missing_for_position(slices, remaining, peer.position);
        if tracks.is_empty() {
            continue;
        }
        asked[index] = true;
        wave_positions.insert(peer.position);
        let request = SyncSlicesReq {
            spool_index: group.spool_at(peer.position),
            live_groups: req.live_groups,
            tracks,
            max_bytes: req.bytes,
        };
        wave.push(WaveCall { peer: *peer, request });
    }
    wave
}

/// Remaining tracks that do not yet have a verified slice at `position`
fn get_missing_for_position(
    slices: &WholeSlices,
    remaining: &[Address],
    position: usize,
) -> Vec<Address> {
    let mut tracks = Vec::with_capacity(remaining.len());
    for address in remaining {
        if !slices.has_position(*address, position) {
            tracks.push(*address);
        }
    }
    tracks
}

/// Send each selected peer in one wave its request at once
async fn send_wave<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    wave: &[WaveCall],
    limit: Duration,
) -> Vec<(Result<SyncSlicesRes, ApiError>, Duration)> {
    let mut calls = Vec::with_capacity(wave.len());
    for call in wave {
        let request = context.api.sync_slices(call.peer.peer, &call.request);
        calls.push(send_with_time_limit(limit, request));
    }
    join_all(calls).await
}

/// Keep each contacted peer's slices that match its position's leaves, and
/// record how each contacted peer did
fn fold_wave_answers(
    res: &mut FetchRes,
    slices: &mut WholeSlices,
    wave: &[WaveCall],
    answers: Vec<(Result<SyncSlicesRes, ApiError>, Duration)>,
    failed_peers: &mut HashSet<Address>,
) {
    for (call, answer) in wave.iter().zip(answers) {
        let (response, elapsed) = answer;
        let outcome = match response {
            Ok(response) => slices.add_answer(&res.req, call.peer, response, elapsed),
            Err(error) => slices.add_failure(&error, elapsed),
        };
        if !matches!(outcome, PeerOutcome::Worked { .. }) {
            failed_peers.insert(call.peer.peer);
        }
        res.add_peer_result(call.peer.peer, outcome);
    }
}

/// Rebuild one track from the slices that passed, check our slice and keep
/// it
async fn write_recovered_slice<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    track: &FetchTrack,
    slices: &mut WholeSlices,
) -> Result<(), AttemptFailure> {
    let profile = context.params().profile;
    let address = track.missing_track.track;
    let found = slices.by_track.remove(&address).unwrap_or_default();
    if found.len() < usize::from(profile.k()) {
        return Err(slices.get_short_failure(address));
    }

    let ours = leaf_position(track.missing_track.spool);
    let position = ours.as_usize();
    let rebuild = move || rebuild_slice(profile, found, position);
    let rebuilt = match spawn_blocking(rebuild).await {
        Ok(Ok(slice)) => slice,
        Ok(Err(error)) => return log_wrong_data(address, error.to_string()),
        Err(error) => return log_wrong_data(address, error.to_string()),
    };
    if !is_slice_of(track, ours, &rebuilt) {
        let error = "rebuilt slice fails its leaf".to_string();
        return log_wrong_data(address, error);
    }

    let spool = track.missing_track.spool;
    let store = &context.store;
    if let Err(error) = write_slice_once(store, spool, address, &rebuilt) {
        return log_wrong_data(address, error.to_string());
    }
    context.metrics.add_recover_persisted(rebuilt.len() as u64);
    Ok(())
}

/// Decode the track from k slices and encode it again for our slice
fn rebuild_slice(
    profile: ErasureCode,
    slices: Vec<(usize, Vec<u8>)>,
    position: usize,
) -> Result<Vec<u8>, SpoolError> {
    let slicer = Slicer::try_from_profile(profile)?;
    let mut chunks = Vec::with_capacity(slices.len());
    for (from, bytes) in &slices {
        chunks.push((*from, bytes.as_slice()));
    }
    let data = slicer.decode(&chunks)?;
    let mut encoded = slicer.encode(&data)?;
    if position >= encoded.len() {
        let error = "position past the encoding".to_string();
        return Err(SpoolError::Slicer(error));
    }
    Ok(encoded.swap_remove(position))
}

fn log_wrong_data(
    track: Address,
    error: String,
) -> Result<(), AttemptFailure> {
    warn!(%track, %error, "spool: recovery failed");
    Err(AttemptFailure::WrongData)
}

fn add_recover_metrics<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    slices: &WholeSlices,
    res: &FetchRes,
) {
    let metrics = &context.metrics;
    metrics.add_recover_fetched(slices.bytes.as_u64());
    metrics.add_recover_rejected(slices.wrong.len() as u64);
    for (_, outcome) in &res.tracks {
        match outcome {
            Ok(()) => metrics.inc_recover_recovered(),
            Err(_) => metrics.inc_recover_put_back(),
        }
    }
}

/// What the peers sent: each track's slices that passed, by position, the
/// tracks a peer sent a wrong slice of, and the last peer failure
#[derive(Debug, Default)]
struct WholeSlices {
    by_track: HashMap<Address, Vec<(usize, Vec<u8>)>>,
    wrong: Vec<Address>,
    failure: Option<AttemptFailure>,
    bytes: StorageUnits,
}

impl WholeSlices {
    /// Number of distinct verified positions held for `track`
    fn count(&self, track: Address) -> usize {
        self.by_track.get(&track).map_or(0, Vec::len)
    }

    /// Whether `track` already has a verified slice at `position`
    fn has_position(&self, track: Address, position: usize) -> bool {
        let Some(found) = self.by_track.get(&track) else {
            return false;
        };
        has_slice_at(found, position)
    }

    /// Keep one peer's slices that match its position's leaves, and say how
    /// the peer did
    fn add_answer(
        &mut self,
        req: &FetchReq,
        peer: PositionPeer,
        response: SyncSlicesRes,
        elapsed: Duration,
    ) -> PeerOutcome {
        let position = SpoolIndex(peer.position as u64);
        let mut received = StorageUnits(0);
        let mut is_wrong = false;
        for entry in response.entries {
            let address = Address::new(entry.track_address);
            let Some(track) = req.get_track(address) else {
                continue;
            };
            let size = StorageUnits(entry.slice_data.len() as u64);
            received = received.saturating_add(size);
            if !is_slice_of(track, position, &entry.slice_data) {
                self.wrong.push(address);
                is_wrong = true;
                continue;
            }
            let found = self.by_track.entry(address).or_default();
            if !has_slice_at(found, peer.position) {
                found.push((peer.position, entry.slice_data));
            }
        }
        self.bytes = self.bytes.saturating_add(received);
        if is_wrong {
            return PeerOutcome::WrongData;
        }
        PeerOutcome::Worked { bytes: received, elapsed }
    }

    /// Remember a peer's failure, and say how the peer did
    fn add_failure(
        &mut self,
        error: &ApiError,
        elapsed: Duration,
    ) -> PeerOutcome {
        let failure = get_call_failure(error);
        if failure != AttemptFailure::NotHeld {
            self.failure = Some(failure);
        }
        get_call_outcome(error, elapsed)
    }

    /// Too few slices: wrong data when a peer sent a bad one, a peer's
    /// failure when one failed, and doesn't have it otherwise
    fn get_short_failure(&self, track: Address) -> AttemptFailure {
        if self.wrong.contains(&track) {
            return AttemptFailure::WrongData;
        }
        self.failure.unwrap_or(AttemptFailure::NotHeld)
    }
}

fn has_slice_at(found: &[(usize, Vec<u8>)], position: usize) -> bool {
    for (existing, _) in found {
        if *existing == position {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use peer_memory::MemoryApi;
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::spooler::VirtualGroup;
    use tape_core::types::{EpochNumber, WallTime};
    use tape_protocol::api::{PeerReq, PeerRes, SyncSliceEntry};
    use tape_recover::attempt::Method;
    use tape_recover::track::MissingTrack;
    use tape_store::ops::SliceOps;

    use super::*;
    use crate::features::challenge::fixture::{coded, payload, Coded};
    use crate::harness::{NodeHarness, TestContext};

    const OURS: usize = 0;

    fn peer_address(byte: u8) -> Address {
        Address::new([byte; 32])
    }

    fn make_track(seed: u8, number: u64) -> Coded {
        let data = payload(seed, number, 40_000);
        coded(TAPENET_PROFILE, seed, number, VirtualGroup(0), &data)
    }

    fn make_fetch_track(coded: &Coded, ours: usize) -> FetchTrack {
        let spool = VirtualGroup(0).spool_at(ours);
        let address = coded.track.address();
        let missing_track =
            MissingTrack::new_handover(spool, address, WallTime(1));
        FetchTrack {
            missing_track,
            track: coded.track,
            encoding: Some(coded.blob),
            holder_epoch: EpochNumber(0),
        }
    }

    fn make_recover_req(
        ours: usize,
        peers: Vec<PositionPeer>,
        tracks: &[&Coded],
    ) -> FetchReq {
        let spool = GroupIndex(0).spool_at(ours);
        let mut req = FetchReq::new(Method::Recover, spool, 1, peers);
        for track in tracks {
            let slice_bytes = track.slices[ours].len() as u64;
            let bytes = StorageUnits(slice_bytes * u64::from(TAPENET_PROFILE.k()));
            req.add_track(make_fetch_track(track, ours), bytes);
        }
        req
    }

    fn entry_for(track: &Coded, position: usize) -> SyncSliceEntry {
        SyncSliceEntry {
            track_address: track.track.address().to_bytes(),
            slice_data: track.slices[position].clone(),
        }
    }

    async fn context_with_api(api: MemoryApi) -> TestContext {
        let width = usize::from(TAPENET_PROFILE.n());
        let harness = NodeHarness::builder()
            .nodes(width)
            .api(api)
            .build()
            .await
            .expect("build harness");
        harness.ctx_for(0)
    }

    fn unsupported_req() -> PeerRes {
        PeerRes::GetHealth(Err(ApiError::Other("unused in test".into())))
    }

    #[cfg(feature = "metrics")]
    static METRICS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[cfg(feature = "metrics")]
    fn rejected_slices_total() -> u64 {
        tape_metrics::metrics().recover_rejected_slices_total.get()
    }

    #[cfg(not(feature = "metrics"))]
    fn rejected_slices_total() -> u64 {
        0
    }

    // seven slices rebuild the track and give back the very slice we lack
    #[test]
    fn rebuilds_slice() {
        let data = payload(1, 0, 50_000);
        let track = coded(TAPENET_PROFILE, 1, 0, VirtualGroup(0), &data);
        let mut slices = Vec::new();
        for position in [1, 4, 7, 9, 12, 15, 19] {
            slices.push((position, track.slices[position].clone()));
        }

        let rebuilt = rebuild_slice(TAPENET_PROFILE, slices, 3);
        let rebuilt = rebuilt.expect("rebuild");

        assert_eq!(rebuilt, track.slices[3]);
        assert!(track.blob.verify_slice(SpoolIndex(3), &rebuilt));
    }

    // ten holding peers interleaved with nine empty peers recover on the first
    // attempt, fetching exact 7 slices and rejecting none
    #[tokio::test]
    async fn recovers_when_holding_peers_interleaved_with_empty() {
        let track = Arc::new(make_track(11, 0));
        let address = track.track.address();
        let mut peers = Vec::new();
        let mut holding = HashSet::new();
        for (index, position) in (1..20).enumerate() {
            let peer = peer_address((position + 10) as u8);
            peers.push(PositionPeer { position, peer });
            if index % 2 == 0 {
                holding.insert(peer);
            }
        }
        assert_eq!(holding.len(), 10);

        let served_slices = Arc::new(AtomicUsize::new(0));
        let served_counter = Arc::clone(&served_slices);
        let shared_track = Arc::clone(&track);
        let holding_set = Arc::new(holding);
        let api = MemoryApi::new(move |peer: Address, req: PeerReq| {
            let PeerReq::SyncSlices(sync) = req else {
                return unsupported_req();
            };
            if !holding_set.contains(&peer) {
                return PeerRes::SyncSlices(Ok(SyncSlicesRes {
                    entries: Vec::new(),
                    missing: Vec::new(),
                }));
            }
            let position = leaf_position(sync.spool_index).as_usize();
            served_counter.fetch_add(1, Ordering::SeqCst);
            PeerRes::SyncSlices(Ok(SyncSlicesRes {
                entries: vec![entry_for(&shared_track, position)],
                missing: Vec::new(),
            }))
        });

        let ctx = context_with_api(api).await;
        #[cfg(feature = "metrics")]
        let _metrics_guard = METRICS_LOCK.lock().await;
        let rejected_before = rejected_slices_total();
        let req = make_recover_req(OURS, peers.clone(), &[&track]);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(5)).await;

        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        assert_eq!(served_slices.load(Ordering::SeqCst), 7);
        assert_eq!(rejected_slices_total() - rejected_before, 0);
        assert!(res
            .peers
            .iter()
            .all(|(_, outcome)| matches!(outcome, PeerOutcome::Worked { .. })));
        // Reserve peers past the 13th (7 holding + 6 empty) were never contacted
        assert_eq!(res.peers.len(), 13);
        let stored = VirtualGroup(0).spool_at(OURS);
        let written = ctx
            .store
            .get_slice(stored, address)
            .expect("read slice")
            .expect("slice stored");
        assert_eq!(written, track.slices[OURS]);
    }

    // when a current owner returns empty, wave 2 fetches from the epoch 1 past
    // holder at that position and skips past holders of already-satisfied positions
    #[tokio::test]
    async fn recovers_from_past_holder_when_current_owner_empty() {
        let track = Arc::new(make_track(12, 0));
        let address = track.track.address();
        let empty_primary = peer_address(17);
        let past_holder_pos7 = peer_address(107);
        let unneeded_past_holder = peer_address(101);

        // 7 primaries (positions 1..=7), then secondary past holders for pos 1 and pos 7
        let mut peers = Vec::new();
        for position in 1..=7 {
            peers.push(PositionPeer {
                position,
                peer: peer_address((position + 10) as u8),
            });
        }
        peers.push(PositionPeer { position: 1, peer: unneeded_past_holder });
        peers.push(PositionPeer { position: 7, peer: past_holder_pos7 });

        let shared_track = Arc::clone(&track);
        let api = MemoryApi::new(move |peer: Address, req: PeerReq| {
            let PeerReq::SyncSlices(sync) = req else {
                return unsupported_req();
            };
            if peer == empty_primary {
                return PeerRes::SyncSlices(Ok(SyncSlicesRes {
                    entries: Vec::new(),
                    missing: Vec::new(),
                }));
            }
            let position = leaf_position(sync.spool_index).as_usize();
            PeerRes::SyncSlices(Ok(SyncSlicesRes {
                entries: vec![entry_for(&shared_track, position)],
                missing: Vec::new(),
            }))
        });

        let ctx = context_with_api(api).await;
        let req = make_recover_req(OURS, peers, &[&track]);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(5)).await;

        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        let contacted: HashSet<Address> = res.peers.iter().map(|(peer, _)| *peer).collect();
        assert!(contacted.contains(&empty_primary));
        assert!(contacted.contains(&past_holder_pos7));
        assert!(!contacted.contains(&unneeded_past_holder));
        let stored = VirtualGroup(0).spool_at(OURS);
        assert!(ctx.store.has_slice(stored, address).expect("has slice"));
    }

    // duplicate slices at the same position are deduplicated and never falsely
    // satisfy k
    #[tokio::test]
    async fn dedups_same_position_slices() {
        let track = Arc::new(make_track(13, 0));
        let address = track.track.address();

        // Direct WholeSlices check: same position twice counts as 1
        let dup_peer = PositionPeer { position: 1, peer: peer_address(11) };
        let req = make_recover_req(OURS, vec![dup_peer], &[&track]);
        let mut slices = WholeSlices::default();
        let dup_response = SyncSlicesRes {
            entries: vec![entry_for(&track, 1), entry_for(&track, 1)],
            missing: Vec::new(),
        };
        slices.add_answer(&req, dup_peer, dup_response, Duration::from_millis(5));
        assert_eq!(slices.count(address), 1);

        // End-to-end run: only 6 distinct positions, where pos 1 sends its slice
        // twice and a second peer at pos 1 also exists -> still short of k = 7
        let mut peers = Vec::new();
        for position in 1..=6 {
            peers.push(PositionPeer {
                position,
                peer: peer_address((position + 20) as u8),
            });
        }
        peers.push(PositionPeer { position: 1, peer: peer_address(99) });

        let shared_track = Arc::clone(&track);
        let api = MemoryApi::new(move |_: Address, req: PeerReq| {
            let PeerReq::SyncSlices(sync) = req else {
                return unsupported_req();
            };
            let position = leaf_position(sync.spool_index).as_usize();
            let mut entries = vec![entry_for(&shared_track, position)];
            if position == 1 {
                entries.push(entry_for(&shared_track, position));
            }
            PeerRes::SyncSlices(Ok(SyncSlicesRes {
                entries,
                missing: Vec::new(),
            }))
        });

        let ctx = context_with_api(api).await;
        let req = make_recover_req(OURS, peers, &[&track]);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(5)).await;

        assert_eq!(res.tracks, vec![(address, Err(AttemptFailure::NotHeld))]);
        let stored = VirtualGroup(0).spool_at(OURS);
        assert!(!ctx.store.has_slice(stored, address).expect("has slice"));
    }

    // when track B gets k slices in wave 1 and track A still needs 2, wave 2
    // asks only for track A
    #[tokio::test]
    async fn multi_track_batch_partial_waves() {
        let track_a = Arc::new(make_track(14, 0));
        let track_b = Arc::new(make_track(14, 1));
        let addr_a = track_a.track.address();
        let addr_b = track_b.track.address();

        let mut peers = Vec::new();
        for position in 1..=9 {
            peers.push(PositionPeer {
                position,
                peer: peer_address((position + 30) as u8),
            });
        }

        let wave2_peers: HashSet<Address> = [peer_address(38), peer_address(39)]
            .into_iter()
            .collect();
        let asked_log = Arc::new(Mutex::new(Vec::<(Address, Vec<Address>)>::new()));
        let asked_ref = Arc::clone(&asked_log);
        let shared_a = Arc::clone(&track_a);
        let shared_b = Arc::clone(&track_b);
        let api = MemoryApi::new(move |peer: Address, req: PeerReq| {
            let PeerReq::SyncSlices(sync) = req else {
                return unsupported_req();
            };
            asked_ref
                .lock()
                .expect("lock")
                .push((peer, sync.tracks.clone()));
            let position = leaf_position(sync.spool_index).as_usize();
            let mut entries = Vec::new();
            for asked in &sync.tracks {
                if *asked == addr_b {
                    entries.push(entry_for(&shared_b, position));
                } else if *asked == addr_a && position != 6 && position != 7 {
                    entries.push(entry_for(&shared_a, position));
                }
            }
            PeerRes::SyncSlices(Ok(SyncSlicesRes {
                entries,
                missing: Vec::new(),
            }))
        });

        let ctx = context_with_api(api).await;
        let req = make_recover_req(OURS, peers, &[&track_a, &track_b]);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(5)).await;

        assert_eq!(res.tracks, vec![(addr_a, Ok(())), (addr_b, Ok(()))]);
        let recorded = asked_log.lock().expect("lock");
        let wave2_requests: Vec<&Vec<Address>> = recorded
            .iter()
            .filter(|(peer, _)| wave2_peers.contains(peer))
            .map(|(_, tracks)| tracks)
            .collect();
        assert_eq!(wave2_requests.len(), 2);
        for tracks in wave2_requests {
            assert_eq!(tracks, &vec![addr_a]);
        }
        let stored = VirtualGroup(0).spool_at(OURS);
        assert!(ctx.store.has_slice(stored, addr_a).expect("slice a"));
        assert!(ctx.store.has_slice(stored, addr_b).expect("slice b"));
    }

    // a corrupt slice in wave 1 is rejected and counted, then replaced by wave
    // 2 on the same attempt
    #[tokio::test]
    async fn corrupt_slice_in_wave_1_replaced_by_wave_2() {
        let track = Arc::new(make_track(15, 0));
        let address = track.track.address();
        let corrupt_peer = peer_address(41);
        let replacement_peer = peer_address(48);

        let mut peers = Vec::new();
        for position in 1..=8 {
            peers.push(PositionPeer {
                position,
                peer: peer_address((position + 40) as u8),
            });
        }

        let shared_track = Arc::clone(&track);
        let api = MemoryApi::new(move |peer: Address, req: PeerReq| {
            let PeerReq::SyncSlices(sync) = req else {
                return unsupported_req();
            };
            let position = leaf_position(sync.spool_index).as_usize();
            let entry = if peer == corrupt_peer {
                // Send another position's slice so leaf verification fails
                entry_for(&shared_track, (position + 1) % shared_track.slices.len())
            } else {
                entry_for(&shared_track, position)
            };
            PeerRes::SyncSlices(Ok(SyncSlicesRes {
                entries: vec![entry],
                missing: Vec::new(),
            }))
        });

        let ctx = context_with_api(api).await;
        #[cfg(feature = "metrics")]
        let _metrics_guard = METRICS_LOCK.lock().await;
        let rejected_before = rejected_slices_total();
        let req = make_recover_req(OURS, peers, &[&track]);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(5)).await;

        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        assert!(res
            .peers
            .iter()
            .any(|(peer, outcome)| *peer == corrupt_peer && *outcome == PeerOutcome::WrongData));
        assert!(res.peers.iter().any(|(peer, outcome)| {
            *peer == replacement_peer && matches!(outcome, PeerOutcome::Worked { .. })
        }));
        #[cfg(feature = "metrics")]
        assert_eq!(rejected_slices_total() - rejected_before, 1);
        #[cfg(not(feature = "metrics"))]
        let _ = rejected_before;
        let stored = VirtualGroup(0).spool_at(OURS);
        let written = ctx
            .store
            .get_slice(stored, address)
            .expect("read slice")
            .expect("slice stored");
        assert_eq!(written, track.slices[OURS]);
    }
}
