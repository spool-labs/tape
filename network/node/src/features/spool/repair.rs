//! Repair is the method we use when none of the spool's past owners can give
//! us our slice. It rebuilds the slice from small parts of helper slices of
//! the same track, which reads far fewer bytes than rebuilding the whole
//! track.
//!
//! ```text
//! wave 1: plan across all available positions at optimal d*beta cost
//!   ask each needed position's primary peer, falling back to any past holder
//!   for that position if the primary fails
//! wave 2: if any stripe is short, replan short stripes with answered positions
//!   first and unasked spares after, fetching only the missing delta sub-chunks
//!   if an unasked spare fails in wave 2 while proven holders can finish, run
//!   one final answered-only replan and delta fetch
//! rebuild our slice from what they sent
//! keep the slice if it matches its hash in the encoding
//! if a helper sent wrong data, the track goes to recovery next
//! ```

use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use tokio::task::spawn_blocking;
use tracing::warn;

use tape_core::encoding::ErasureCode;
use tape_core::erasure::leaf_position;
use tape_core::track::blob::BlobEncoding;
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_peer::score::PeerOutcome;
use tape_protocol::api::{
    get_call_outcome, ApiError, RepairReq, RepairRes, StripeSubChunkRequest,
};
use tape_protocol::Api;
use tape_recover::attempt::AttemptFailure;
use tape_recover::fetch::{FetchReq, FetchRes, FetchTrack};
use tape_recover::history::PositionPeer;
use tape_rpc::Rpc;
use tape_slicer::{
    ClayCoder, HelperData, HelperRequest, RepairError, RepairPlan,
    SliceIndex, SliceMetadata, Slicer, StripeSubChunks,
};
use tape_store_api::Store;

use crate::context::NodeContext;
use crate::features::spool::fetch::{
    get_call_failure, is_slice_of, send_with_time_limit, write_slice_once,
};

/// Run one repair fetch for its one track
pub async fn run<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    req: FetchReq,
    limit: Duration,
) -> FetchRes {
    let mut res = FetchRes::new(req);
    let Some(track) = res.req.tracks.first().cloned() else {
        return res;
    };
    let profile = context.params().profile;
    let position = leaf_position(res.req.spool).as_usize();
    let encoding = track.encoding.as_ref();
    let Some(mut planner) = RepairPlanner::try_new(
        profile,
        position,
        encoding,
        &res.req.peers,
    ) else {
        res.fail_every_track(AttemptFailure::NotHeld);
        return res;
    };

    let mut book = HelperBook::new(&res.req.peers, position);
    let mut data = HelperData::new(&planner.plan);
    let mut failures = Vec::new();

    let wave_one = planner.plan.requests(&data);
    send_wave(
        &context,
        &track,
        &mut res,
        &mut book,
        wave_one,
        &mut data,
        &mut failures,
        limit,
    )
    .await;

    run_replan_waves(
        &context,
        &track,
        &mut res,
        &mut planner,
        &mut book,
        &mut data,
        &mut failures,
        limit,
    )
    .await;

    let outcome = if planner.plan.short_stripes(&data).is_empty() {
        write_repaired_slice(&context, &track, planner, data).await
    } else {
        Err(get_repair_failure(&failures))
    };
    add_repair_metrics(&context, &res, &failures, outcome);
    res.add_track_result(track.missing_track.track, outcome);
    res
}

/// Replan any stripes left short after Wave 1, fetching only missing delta
/// sub-chunks, with one answered-only fallback if a Wave 2 spare fails
#[allow(clippy::too_many_arguments)]
async fn run_replan_waves<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    track: &FetchTrack,
    res: &mut FetchRes,
    planner: &mut RepairPlanner,
    book: &mut HelperBook,
    data: &mut HelperData,
    failures: &mut Vec<AttemptFailure>,
    limit: Duration,
) {
    let short = planner.plan.short_stripes(data);
    if short.is_empty() {
        return;
    }

    let available = book.replan_positions(true);
    if !planner.replan(&available, &short) {
        return;
    }

    let wave_two = planner.plan.requests(data);
    let unasked = collect_unasked_positions(book, &wave_two);
    send_wave(context, track, res, book, wave_two, data, failures, limit).await;

    // On single or few-stripe tracks, Wave 2 may pick an unasked spare that
    // also lacks the slice while proven Wave 1 holders can still finish it.
    let remaining = planner.plan.short_stripes(data);
    if !remaining.is_empty() && has_failed_position(book, &unasked) {
        let answered = book.replan_positions(false);
        if planner.replan(&answered, &remaining) {
            let fallback = planner.plan.requests(data);
            send_wave(context, track, res, book, fallback, data, failures, limit)
                .await;
        }
    }
}

/// Send one wave of helper requests concurrently, falling back to any unasked
/// secondary/past-holder peer for positions whose primary peer failed
#[allow(clippy::too_many_arguments)]
async fn send_wave<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    track: &FetchTrack,
    res: &mut FetchRes,
    book: &mut HelperBook,
    requests: Vec<HelperRequest>,
    data: &mut HelperData,
    failures: &mut Vec<AttemptFailure>,
    limit: Duration,
) {
    let mut pending = Vec::with_capacity(requests.len());
    for request in requests {
        let position = *request.slice;
        match book.pick_peer(position) {
            Some(peer) => pending.push(HelperCall { request, peer }),
            None => book.mark_failed(position),
        }
    }

    while !pending.is_empty() {
        let answers = send_repair_calls(context, track, &pending, limit).await;
        let mut retries = Vec::new();
        for (call, (response, elapsed)) in pending.into_iter().zip(answers) {
            let position = *call.request.slice;
            let checked = check_helper_answer(
                data,
                &call.request,
                response,
                elapsed,
            );
            res.add_peer_result(call.peer, checked.peer_outcome);
            match checked.failure {
                None => book.mark_answered(position, call.peer),
                Some(AttemptFailure::WrongData) => {
                    failures.push(AttemptFailure::WrongData);
                    book.mark_failed(position);
                }
                Some(
                    failure @ (AttemptFailure::NotHeld
                    | AttemptFailure::Down
                    | AttemptFailure::Refused
                    | AttemptFailure::TooSlow),
                ) => {
                    failures.push(failure);
                    if let Some(fallback) = book.take_next_peer(position) {
                        retries.push(HelperCall {
                            request: call.request,
                            peer: fallback,
                        });
                    }
                }
            }
        }
        pending = retries;
    }
}

/// One helper request paired with the specific peer it targets
struct HelperCall {
    request: HelperRequest,
    peer: Address,
}

/// Result of checking one helper's RPC response
struct CallOutcome {
    peer_outcome: PeerOutcome,
    failure: Option<AttemptFailure>,
}

/// Send each helper call at once with the wave time limit
async fn send_repair_calls<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    track: &FetchTrack,
    calls: &[HelperCall],
    limit: Duration,
) -> Vec<(Result<RepairRes, ApiError>, Duration)> {
    let mut wire = Vec::with_capacity(calls.len());
    for call in calls {
        wire.push(build_repair_request(track, &call.request));
    }
    let mut futures = Vec::with_capacity(calls.len());
    for (call, request) in calls.iter().zip(&wire) {
        let rpc = context.api.repair(call.peer, request);
        futures.push(send_with_time_limit(limit, rpc));
    }
    join_all(futures).await
}

/// One helper's request on the wire, asking at its own stored spool
fn build_repair_request(
    track: &FetchTrack,
    request: &HelperRequest,
) -> RepairReq {
    RepairReq {
        track: track.missing_track.track,
        helper_spool: track.track.group.spool_at(*request.slice),
        stripes: get_wire_stripes(&request.stripes),
    }
}

fn get_wire_stripes(
    stripes: &[StripeSubChunks],
) -> Vec<StripeSubChunkRequest> {
    let mut wire = Vec::with_capacity(stripes.len());
    for stripe in stripes {
        let sub_chunks = stripe.sub_chunks.clone();
        let stripe = stripe.stripe;
        wire.push(StripeSubChunkRequest { stripe, sub_chunks });
    }
    wire
}

/// Keep one helper's sub-chunks, and report both its peer outcome and any
/// failure reason (wrong data when bytes don't fit the plan)
fn check_helper_answer(
    data: &mut HelperData,
    request: &HelperRequest,
    response: Result<RepairRes, ApiError>,
    elapsed: Duration,
) -> CallOutcome {
    let sent = match response {
        Ok(sent) => sent,
        Err(error) => {
            return CallOutcome {
                peer_outcome: get_call_outcome(&error, elapsed),
                failure: Some(get_call_failure(&error)),
            };
        }
    };
    let bytes = StorageUnits(sent.data.len() as u64);
    if data.insert(request, sent.data).is_err() {
        return CallOutcome {
            peer_outcome: PeerOutcome::WrongData,
            failure: Some(AttemptFailure::WrongData),
        };
    }
    CallOutcome {
        peer_outcome: PeerOutcome::Worked { bytes, elapsed },
        failure: None,
    }
}

/// Positions in `requests` that have not been contacted before this wave
fn collect_unasked_positions(
    book: &HelperBook,
    requests: &[HelperRequest],
) -> Vec<usize> {
    let mut unasked = Vec::new();
    for request in requests {
        let position = *request.slice;
        if book.is_unasked(position) {
            unasked.push(position);
        }
    }
    unasked
}

/// Whether any position in `positions` ended up failed
fn has_failed_position(book: &HelperBook, positions: &[usize]) -> bool {
    for &position in positions {
        if book.is_failed(position) {
            return true;
        }
    }
    false
}

/// The track's failure when repair left stripes short: wrong data first, then
/// doesn't have it, then the last peer failure
fn get_repair_failure(failures: &[AttemptFailure]) -> AttemptFailure {
    if failures.contains(&AttemptFailure::WrongData) {
        return AttemptFailure::WrongData;
    }
    if failures.contains(&AttemptFailure::NotHeld) {
        return AttemptFailure::NotHeld;
    }
    failures.last().copied().unwrap_or(AttemptFailure::NotHeld)
}

/// Rebuild our slice from what the helpers sent, check it, and keep it
async fn write_repaired_slice<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    track: &FetchTrack,
    planner: RepairPlanner,
    data: HelperData,
) -> Result<(), AttemptFailure> {
    let address = track.missing_track.track;
    let Some(encoding) = track.encoding else {
        return log_wrong_data(address, "no encoding".to_string());
    };
    let rebuild = move || planner.rebuild(&encoding, data);
    let rebuilt = match spawn_blocking(rebuild).await {
        Ok(Ok(slice)) => slice,
        Ok(Err(error)) => return log_wrong_data(address, error.to_string()),
        Err(error) => return log_wrong_data(address, error.to_string()),
    };

    let ours = leaf_position(track.missing_track.spool);
    if !is_slice_of(track, ours, &rebuilt) {
        let error = "repaired slice fails its leaf".to_string();
        return log_wrong_data(address, error);
    }
    let spool = track.missing_track.spool;
    let store = &context.store;
    if let Err(error) = write_slice_once(store, spool, address, &rebuilt) {
        return log_wrong_data(address, error.to_string());
    }
    context.metrics.add_repair_persisted(rebuilt.len() as u64);
    Ok(())
}

fn log_wrong_data(
    track: Address,
    error: String,
) -> Result<(), AttemptFailure> {
    warn!(%track, %error, "spool: repair failed");
    Err(AttemptFailure::WrongData)
}

fn add_repair_metrics<Db: Store, Cluster: Api, Blockchain: Rpc>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    res: &FetchRes,
    failures: &[AttemptFailure],
    outcome: Result<(), AttemptFailure>,
) {
    let metrics = &context.metrics;
    let mut fetched = StorageUnits(0);
    for (_, outcome) in &res.peers {
        if let PeerOutcome::Worked { bytes, .. } = outcome {
            fetched = fetched.saturating_add(*bytes);
        }
    }
    metrics.add_repair_fetched(fetched.as_u64());
    for failure in failures {
        metrics.inc_repair_missing(get_miss_cause(*failure));
    }
    match outcome {
        Ok(()) => metrics.inc_repair_repaired(),
        Err(_) => metrics.inc_repair_put_back(),
    }
}

/// The cause a helper that fell short counts under
fn get_miss_cause(failure: AttemptFailure) -> &'static str {
    match failure {
        AttemptFailure::WrongData => "wrong_data",
        AttemptFailure::NotHeld => "not_held",
        AttemptFailure::TooSlow => "deadline",
        AttemptFailure::Down => "down",
        AttemptFailure::Refused => "refused",
    }
}

/// Per-position status across the repair attempt
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PositionState {
    Unasked,
    Answered,
    Failed,
}

/// Ordered candidate peers and outcome state for one helper position
struct PositionEntry {
    position: usize,
    peers: Vec<Address>,
    next_peer: usize,
    active_peer: Option<Address>,
    state: PositionState,
}

/// Tracks deduplicated helper positions in priority order, their primary and
/// secondary/past-holder peers, and which positions have answered or failed
struct HelperBook {
    entries: Vec<PositionEntry>,
}

impl HelperBook {
    fn new(helpers: &[PositionPeer], lost: usize) -> Self {
        let mut entries: Vec<PositionEntry> = Vec::new();
        for helper in helpers {
            if helper.position == lost {
                continue;
            }
            let existing = entries
                .iter_mut()
                .find(|entry| entry.position == helper.position);
            match existing {
                Some(entry) => {
                    if !entry.peers.contains(&helper.peer) {
                        entry.peers.push(helper.peer);
                    }
                }
                None => {
                    entries.push(PositionEntry {
                        position: helper.position,
                        peers: vec![helper.peer],
                        next_peer: 0,
                        active_peer: None,
                        state: PositionState::Unasked,
                    });
                }
            }
        }
        Self { entries }
    }

    fn find(&self, position: usize) -> Option<&PositionEntry> {
        self.entries
            .iter()
            .find(|entry| entry.position == position)
    }

    fn find_mut(&mut self, position: usize) -> Option<&mut PositionEntry> {
        self.entries
            .iter_mut()
            .find(|entry| entry.position == position)
    }

    /// Peer to contact for `position`: reuses a proven working peer if one
    /// answered earlier, otherwise takes the next unasked candidate peer
    fn pick_peer(&mut self, position: usize) -> Option<Address> {
        let entry = self.find_mut(position)?;
        if let Some(peer) = entry.active_peer {
            return Some(peer);
        }
        let peer = entry.peers.get(entry.next_peer).copied()?;
        entry.next_peer += 1;
        Some(peer)
    }

    /// Advance past a failed peer to the next unasked candidate for `position`,
    /// or mark the position failed when no candidates remain
    fn take_next_peer(&mut self, position: usize) -> Option<Address> {
        let entry = self.find_mut(position)?;
        entry.active_peer = None;
        if let Some(peer) = entry.peers.get(entry.next_peer).copied() {
            entry.next_peer += 1;
            return Some(peer);
        }
        entry.state = PositionState::Failed;
        None
    }

    fn mark_answered(&mut self, position: usize, peer: Address) {
        if let Some(entry) = self.find_mut(position) {
            entry.active_peer = Some(peer);
            entry.state = PositionState::Answered;
        }
    }

    fn mark_failed(&mut self, position: usize) {
        if let Some(entry) = self.find_mut(position) {
            entry.active_peer = None;
            entry.state = PositionState::Failed;
        }
    }

    fn is_unasked(&self, position: usize) -> bool {
        matches!(
            self.find(position).map(|entry| entry.state),
            Some(PositionState::Unasked)
        )
    }

    fn is_failed(&self, position: usize) -> bool {
        matches!(
            self.find(position).map(|entry| entry.state),
            Some(PositionState::Failed)
        )
    }

    /// Positions for replanning: answered positions first (preserving priority
    /// order so Wave 1 sub-chunks are reused), optionally followed by unasked
    /// spares
    fn replan_positions(&self, is_including_unasked: bool) -> Vec<SliceIndex> {
        let mut available = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            if entry.state == PositionState::Answered {
                available.push(SliceIndex::new(entry.position));
            }
        }
        if is_including_unasked {
            for entry in &self.entries {
                if entry.state == PositionState::Unasked {
                    available.push(SliceIndex::new(entry.position));
                }
            }
        }
        available
    }
}

/// Deduplicated available helper positions in priority order, excluding `lost`
fn get_available_positions(
    helpers: &[PositionPeer],
    lost: usize,
) -> Vec<SliceIndex> {
    let mut available = Vec::with_capacity(helpers.len());
    for helper in helpers {
        if helper.position == lost {
            continue;
        }
        let slice = SliceIndex::new(helper.position);
        if !available.contains(&slice) {
            available.push(slice);
        }
    }
    available
}

/// The Clay plan for one track's slice at one position
struct RepairPlanner {
    slicer: Slicer<ClayCoder>,
    plan: RepairPlan,
}

impl RepairPlanner {
    /// The plan from these helpers, or nothing off a Clay code, without the
    /// track's encoding, or when the helpers give no plan for every stripe
    fn try_new(
        profile: ErasureCode,
        position: usize,
        encoding: Option<&BlobEncoding>,
        helpers: &[PositionPeer],
    ) -> Option<Self> {
        let ErasureCode::Clay(params) = profile else {
            return None;
        };
        let encoding = encoding?;
        let slicer = Slicer::with_rotation(ClayCoder::from_params(params));
        let available = get_available_positions(helpers, position);
        let lost = SliceIndex::new(position);
        let size = encoding.size.as_usize();
        let stripe_size = encoding.stripe_size.as_usize();
        let planned = slicer.repair_plan(lost, &available, size, stripe_size);
        let plan = planned.ok()?;
        for stripe in &plan.stripes {
            stripe.helpers.as_ref()?;
        }
        Some(Self { slicer, plan })
    }

    /// What the plan asks of each helper it needs from an empty cache
    #[cfg(test)]
    fn get_requests(&self) -> Vec<HelperRequest> {
        self.plan.requests(&HelperData::new(&self.plan))
    }

    /// Replan `stripes` using `available`; returns true only when every stripe
    /// in the plan has a valid helper set
    fn replan(&mut self, available: &[SliceIndex], stripes: &[u32]) -> bool {
        if self.slicer.replan(&mut self.plan, available, stripes).is_err() {
            return false;
        }
        for stripe in &self.plan.stripes {
            if stripe.helpers.is_none() {
                return false;
            }
        }
        true
    }

    /// Rebuild the lost slice from the sub-chunks the helpers sent
    fn rebuild(
        self,
        encoding: &BlobEncoding,
        data: HelperData,
    ) -> Result<Vec<u8>, RepairError> {
        let size = encoding.size.as_usize();
        let stripe_size = encoding.stripe_size.as_usize();
        let metadata = SliceMetadata::new(size, stripe_size).to_bytes();
        self.slicer.repair(&self.plan, &data, &metadata)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use peer_memory::MemoryApi;
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::encoding::{RSParams, TAPENET_CLAY, TAPENET_PROFILE};
    use tape_core::erasure::{slice_root, SLICE_TREE_HEIGHT};
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::types::{
        CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind,
    };
    use tape_core::types::{
        EpochNumber, SpoolIndex, StorageUnits, StripeCount, TapeNumber,
        TrackNumber, WallTime,
    };
    use tape_crypto::hash::hash;
    use tape_crypto::merkle::root_from_leaf_hashes;
    use tape_crypto::Hash;
    use tape_protocol::api::{PeerReq, PeerRes};
    use tape_recover::attempt::Method;
    use tape_recover::track::MissingTrack;
    use tape_slicer::{num_stripes, ErasureCoder};
    use tape_store::ops::SliceOps;

    use super::*;
    use crate::features::challenge::fixture::{coded, payload, Coded};
    use crate::features::http::handlers::track::repair::extract_repair_data;
    use crate::harness::NodeHarness;

    const LOST: usize = 3;
    const MULTI_STRIPES: usize = 20;

    fn has_position(helpers: &[PositionPeer], position: usize) -> bool {
        for helper in helpers {
            if helper.position == position {
                return true;
            }
        }
        false
    }

    /// d helpers of a tapenet group, none at the lost position
    fn helpers() -> Vec<PositionPeer> {
        let d = usize::from(TAPENET_CLAY.d());
        let mut helpers = Vec::new();
        for position in 0..usize::from(TAPENET_PROFILE.n()) {
            if position != LOST && helpers.len() < d {
                let peer = Address::new([position as u8; 32]);
                helpers.push(PositionPeer { position, peer });
            }
        }
        helpers
    }

    fn peer_address(tag: u8, position: usize) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = tag;
        bytes[1] = position as u8;
        Address::new(bytes)
    }

    /// All n - 1 primary helpers in ascending position order, skipping `lost`
    fn all_primary_helpers(lost: usize) -> Vec<PositionPeer> {
        let n = usize::from(TAPENET_PROFILE.n());
        let mut peers = Vec::with_capacity(n - 1);
        for position in 0..n {
            if position != lost {
                peers.push(PositionPeer {
                    position,
                    peer: peer_address(1, position),
                });
            }
        }
        peers
    }

    fn track(seed: u8) -> Coded {
        let data = payload(seed, 0, 50_000);
        coded(TAPENET_PROFILE, seed, 0, VirtualGroup(0), &data)
    }

    /// Build a multi-stripe Clay coded track with `stripe_count` rotated stripes
    fn multi_stripe_track(seed: u8, stripe_count: usize) -> Coded {
        let coder = ClayCoder::from_params(TAPENET_CLAY);
        let unit = coder.stripe_alignment();
        let mut slicer = Slicer::with_rotation(coder);
        slicer.set_stripe_cap(unit);
        let bytes = payload(seed, 0, stripe_count * unit);
        let slices = slicer.encode(&bytes).expect("encode multi-stripe");
        let stripe_size = SliceMetadata::parse(&slices[0])
            .expect("slice metadata")
            .stripe_size();
        let leaves = core::array::from_fn(|position| match slices.get(position) {
            Some(slice) => slice_root(slice).expect("slice within capacity"),
            None => Hash::default(),
        });
        let blob = BlobEncoding {
            size: StorageUnits::from_bytes(bytes.len() as u64),
            commitment: root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(
                &leaves[..slices.len()],
            ),
            stripe_size: StorageUnits::from_bytes(stripe_size as u64),
            stripe_count: StripeCount(num_stripes(bytes.len(), stripe_size) as u64),
            leaves,
        };
        let track = CompressedTrack {
            tape: Address::from([seed; 32]),
            tape_number: TapeNumber(u64::from(seed)),
            track_number: TrackNumber(0),
            key_hash: hash(&[seed, 0]),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: blob.size,
            group: VirtualGroup(0),
            value_hash: blob.get_hash(),
        };
        Coded { track, blob, slices }
    }

    #[derive(Clone, Copy)]
    enum PeerReply {
        Serve,
        NotFound,
        NotResponsible,
    }

    #[derive(Default)]
    struct RepairTrace {
        calls: Vec<(Address, usize, Vec<StripeSubChunkRequest>)>,
    }

    impl RepairTrace {
        fn total_sub_chunks(&self) -> usize {
            let mut total = 0;
            for (_, _, stripes) in &self.calls {
                for stripe in stripes {
                    total += stripe.sub_chunks.len();
                }
            }
            total
        }

        fn assert_no_duplicate_sub_chunks(&self) {
            let mut seen: HashSet<(Address, usize, u32, u32)> = HashSet::new();
            for (peer, position, stripes) in &self.calls {
                for stripe in stripes {
                    for &sub_chunk in &stripe.sub_chunks {
                        let is_new = seen.insert((
                            *peer,
                            *position,
                            stripe.stripe,
                            sub_chunk,
                        ));
                        assert!(
                            is_new,
                            "duplicate sub-chunk requested from peer {peer} pos {position} stripe {} sc {sub_chunk}",
                            stripe.stripe,
                        );
                    }
                }
            }
        }
    }

    fn build_mock_api(
        coded_track: Arc<Coded>,
        replies: Arc<HashMap<Address, PeerReply>>,
        trace: Arc<Mutex<RepairTrace>>,
    ) -> MemoryApi {
        MemoryApi::new(move |peer: Address, req: PeerReq| match req {
            PeerReq::Repair(repair_req) => {
                let position = leaf_position(repair_req.helper_spool).as_usize();
                trace.lock().expect("trace lock").calls.push((
                    peer,
                    position,
                    repair_req.stripes.clone(),
                ));
                let reply = replies.get(&peer).copied().unwrap_or(PeerReply::NotFound);
                let result = match reply {
                    PeerReply::Serve => {
                        let helper = &coded_track.slices[position];
                        extract_repair_data(
                            TAPENET_PROFILE,
                            &repair_req.stripes,
                            helper,
                        )
                        .map(|data| RepairRes { data })
                        .map_err(ApiError::Other)
                    }
                    PeerReply::NotFound => Err(ApiError::NotFound),
                    PeerReply::NotResponsible => Err(ApiError::NotResponsible),
                };
                PeerRes::Repair(result)
            }
            PeerReq::SyncSlices(_)
            | PeerReq::PutSlice(_)
            | PeerReq::GetSlice(_)
            | PeerReq::GetTrack(_)
            | PeerReq::GetTrackByNumber(_)
            | PeerReq::FindTrack(_)
            | PeerReq::FindTrackByName(_)
            | PeerReq::ListTracksByTape(_)
            | PeerReq::ListObjects(_)
            | PeerReq::ListSharesByTape(_)
            | PeerReq::ListSharesByReader(_)
            | PeerReq::GetTrackData(_)
            | PeerReq::GetTrackProof(_)
            | PeerReq::GetTrackName(_)
            | PeerReq::SyncTrackData(_)
            | PeerReq::Challenge(_)
            | PeerReq::SubmitBlockReceipts(_)
            | PeerReq::GetBlock(_)
            | PeerReq::GetHealth(_) => {
                PeerRes::GetHealth(Err(ApiError::Other("not served".into())))
            }
        })
    }

    fn make_fetch_req(
        coded_track: &Coded,
        lost: usize,
        peers: Vec<PositionPeer>,
    ) -> FetchReq {
        let spool = coded_track.track.group.spool_at(lost);
        let address = coded_track.track.address();
        let missing = MissingTrack::new_handover(spool, address, WallTime(1));
        let fetch_track = FetchTrack {
            missing_track: missing,
            track: coded_track.track,
            encoding: Some(coded_track.blob),
            holder_epoch: EpochNumber(0),
        };
        let mut req = FetchReq::new(Method::Repair, spool, 1, peers);
        req.add_track(fetch_track, coded_track.blob.size);
        req
    }

    async fn build_test_harness(api: MemoryApi) -> NodeHarness {
        NodeHarness::builder()
            .nodes(usize::from(TAPENET_PROFILE.n()))
            .no_prev_snapshot_tape()
            .api(api)
            .build()
            .await
            .expect("build harness")
    }

    // a plan from d helpers asks only the helpers it was given
    #[test]
    fn plans_helpers() {
        let track = track(1);
        let helpers = helpers();
        let blob = Some(&track.blob);

        let planner = RepairPlanner::try_new(TAPENET_PROFILE, LOST, blob, &helpers);

        let requests = planner.expect("a plan").get_requests();
        assert!(!requests.is_empty());
        for request in requests {
            let position = *request.slice;
            assert_ne!(position, LOST);
            assert!(has_position(&helpers, position));
        }
    }

    // what each helper cuts from its slice rebuilds the slice we lack
    #[test]
    fn repairs_slice() {
        let track = track(2);
        let blob = Some(&track.blob);
        let planner = RepairPlanner::try_new(TAPENET_PROFILE, LOST, blob, &helpers());
        let planner = planner.expect("a plan");
        let mut data = HelperData::new(&planner.plan);

        for request in planner.get_requests() {
            let wire = get_wire_stripes(&request.stripes);
            let helper = &track.slices[*request.slice];
            let cut = extract_repair_data(TAPENET_PROFILE, &wire, helper);
            data.insert(&request, cut.expect("cut")).expect("insert");
        }
        let rebuilt = planner.rebuild(&track.blob, data).expect("repair");

        assert_eq!(rebuilt, track.slices[LOST]);
        let lost = SpoolIndex(LOST as u64);
        assert!(track.blob.verify_slice(lost, &rebuilt));
    }

    // a network with no Clay code has no repair plan
    #[test]
    fn needs_clay() {
        let track = track(3);
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let blob = Some(&track.blob);

        let planner = RepairPlanner::try_new(profile, LOST, blob, &helpers());

        assert!(planner.is_none());
    }

    // ten holding helpers and nine 404s replan in Wave 2 and repair byte-for-byte on Attempt 1
    #[tokio::test]
    async fn repairs_with_ten_holding_and_nine_not_found() {
        let coded_track = Arc::new(multi_stripe_track(11, MULTI_STRIPES));
        let peers = all_primary_helpers(LOST);
        let mut replies = HashMap::new();
        for (index, helper) in peers.iter().enumerate() {
            let reply = if index < 10 {
                PeerReply::Serve
            } else {
                PeerReply::NotFound
            };
            replies.insert(helper.peer, reply);
        }
        let trace = Arc::new(Mutex::new(RepairTrace::default()));
        let api = build_mock_api(
            Arc::clone(&coded_track),
            Arc::new(replies),
            Arc::clone(&trace),
        );
        let harness = build_test_harness(api).await;
        let ctx = harness.ctx_for(0);
        let req = make_fetch_req(&coded_track, LOST, peers);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(10)).await;

        let address = coded_track.track.address();
        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        let spool = coded_track.track.group.spool_at(LOST);
        let stored = ctx
            .store
            .get_slice(spool, address)
            .expect("read slice")
            .expect("repaired slice stored");
        assert_eq!(stored, coded_track.slices[LOST]);
        trace.lock().expect("trace lock").assert_no_duplicate_sub_chunks();
    }

    // failing primary owners (404/403) fall back to secondary past holders at the same position
    #[tokio::test]
    async fn repairs_from_past_holder_when_current_owner_not_found() {
        let coded_track = Arc::new(multi_stripe_track(12, MULTI_STRIPES));
        let primaries = all_primary_helpers(LOST);
        let mut peers = primaries.clone();
        let mut replies = HashMap::new();
        let mut unasked_secondaries = HashSet::new();

        for (index, primary) in primaries.iter().enumerate() {
            let secondary = peer_address(2, primary.position);
            peers.push(PositionPeer {
                position: primary.position,
                peer: secondary,
            });
            replies.insert(secondary, PeerReply::Serve);

            if index < 5 {
                replies.insert(primary.peer, PeerReply::NotFound);
            } else if index < 10 {
                replies.insert(primary.peer, PeerReply::NotResponsible);
            } else {
                replies.insert(primary.peer, PeerReply::Serve);
                unasked_secondaries.insert(secondary);
            }
        }

        let trace = Arc::new(Mutex::new(RepairTrace::default()));
        let api = build_mock_api(
            Arc::clone(&coded_track),
            Arc::new(replies),
            Arc::clone(&trace),
        );
        let harness = build_test_harness(api).await;
        let ctx = harness.ctx_for(0);
        let req = make_fetch_req(&coded_track, LOST, peers);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(10)).await;

        let address = coded_track.track.address();
        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        let spool = coded_track.track.group.spool_at(LOST);
        let stored = ctx
            .store
            .get_slice(spool, address)
            .expect("read slice")
            .expect("repaired slice stored");
        assert_eq!(stored, coded_track.slices[LOST]);

        let guard = trace.lock().expect("trace lock");
        guard.assert_no_duplicate_sub_chunks();
        for (peer, _, _) in &guard.calls {
            assert!(
                !unasked_secondaries.contains(peer),
                "secondary peer {peer} contacted despite healthy primary",
            );
        }
        // Every failing primary fell back in Wave 1 without needing Wave 2
        assert_eq!(guard.calls.len(), 19 + 10);
    }

    // single-stripe repair completes via answered-only fallback when Wave 2 spare returns 404
    #[tokio::test]
    async fn repairs_single_stripe_when_wave2_spare_fails() {
        let lost = 0;
        let coded_track = Arc::new(track(13));
        assert_eq!(coded_track.blob.stripe_count.as_usize(), 1);
        let peers = all_primary_helpers(lost);

        // On stripe 0 with lost=0, Wave 1 asks same-section 1..10 and other-section 10..17,
        // leaving 17, 18, 19 as unasked spares. Fail position 10 and all spares 17..20.
        let mut replies = HashMap::new();
        for helper in &peers {
            let reply = if helper.position == 10 || helper.position >= 17 {
                PeerReply::NotFound
            } else {
                PeerReply::Serve
            };
            replies.insert(helper.peer, reply);
        }

        let trace = Arc::new(Mutex::new(RepairTrace::default()));
        let api = build_mock_api(
            Arc::clone(&coded_track),
            Arc::new(replies),
            Arc::clone(&trace),
        );
        let harness = build_test_harness(api).await;
        let ctx = harness.ctx_for(0);
        let req = make_fetch_req(&coded_track, lost, peers);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(10)).await;

        let address = coded_track.track.address();
        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        let spool = coded_track.track.group.spool_at(lost);
        let stored = ctx
            .store
            .get_slice(spool, address)
            .expect("read slice")
            .expect("repaired slice stored");
        assert_eq!(stored, coded_track.slices[lost]);

        let guard = trace.lock().expect("trace lock");
        guard.assert_no_duplicate_sub_chunks();
        let contacted_spare = guard.calls.iter().any(|(_, pos, _)| *pos == 17);
        assert!(contacted_spare, "Wave 2 should have tried unasked spare 17");
    }

    // with all 19 positions free, Wave 1 asks every position at optimal d*beta = 160 sub-chunks/stripe
    #[tokio::test]
    async fn normal_repair_uses_all_19_positions_at_optimal_cost() {
        let coded_track = Arc::new(multi_stripe_track(14, MULTI_STRIPES));
        let peers = all_primary_helpers(LOST);
        let mut replies = HashMap::new();
        for helper in &peers {
            replies.insert(helper.peer, PeerReply::Serve);
        }

        let trace = Arc::new(Mutex::new(RepairTrace::default()));
        let api = build_mock_api(
            Arc::clone(&coded_track),
            Arc::new(replies),
            Arc::clone(&trace),
        );
        let harness = build_test_harness(api).await;
        let ctx = harness.ctx_for(0);
        let req = make_fetch_req(&coded_track, LOST, peers);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(10)).await;

        let address = coded_track.track.address();
        assert_eq!(res.tracks, vec![(address, Ok(()))]);
        let spool = coded_track.track.group.spool_at(LOST);
        let stored = ctx
            .store
            .get_slice(spool, address)
            .expect("read slice")
            .expect("repaired slice stored");
        assert_eq!(stored, coded_track.slices[LOST]);

        let guard = trace.lock().expect("trace lock");
        let contacted: HashSet<usize> =
            guard.calls.iter().map(|(_, pos, _)| *pos).collect();
        assert_eq!(contacted.len(), 19);
        assert_eq!(guard.calls.len(), 19);
        let expected_sub_chunks = MULTI_STRIPES * usize::from(TAPENET_CLAY.d()) * 10;
        assert_eq!(guard.total_sub_chunks(), expected_sub_chunks);
    }

    // when fewer than k helpers answer, Wave 2 sends zero requests and repair fails with NotHeld
    #[tokio::test]
    async fn fewer_than_k_answering_fails_without_wave2_fetches() {
        let coded_track = Arc::new(multi_stripe_track(15, MULTI_STRIPES));
        let peers = all_primary_helpers(LOST);
        let k = usize::from(TAPENET_PROFILE.k());
        let mut replies = HashMap::new();
        for (index, helper) in peers.iter().enumerate() {
            let reply = if index < k - 1 {
                PeerReply::Serve
            } else {
                PeerReply::NotFound
            };
            replies.insert(helper.peer, reply);
        }

        let trace = Arc::new(Mutex::new(RepairTrace::default()));
        let api = build_mock_api(
            Arc::clone(&coded_track),
            Arc::new(replies),
            Arc::clone(&trace),
        );
        let harness = build_test_harness(api).await;
        let ctx = harness.ctx_for(0);
        let req = make_fetch_req(&coded_track, LOST, peers);

        let res = run(Arc::clone(&ctx), req, Duration::from_secs(10)).await;

        let address = coded_track.track.address();
        assert_eq!(res.tracks, vec![(address, Err(AttemptFailure::NotHeld))]);
        let spool = coded_track.track.group.spool_at(LOST);
        assert!(
            ctx.store.get_slice(spool, address).expect("read").is_none(),
            "failed repair must not store a slice",
        );
        // Only the 19 Wave 1 requests should have been sent (0 Wave 2 requests)
        assert_eq!(trace.lock().expect("trace lock").calls.len(), 19);
    }
}
