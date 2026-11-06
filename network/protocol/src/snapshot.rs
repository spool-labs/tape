//! Transport-generic snapshot reader.
//!
//! Reconstructs an epoch's [`SnapshotLog`] from peer-served chunk-track data,
//! verifying everything against the consensus-committed track-merkle root. It is
//! the shared `list -> verify -> fetch -> decode` pipeline used by both the
//! node (bootstrap) and external readers (the epoch explorer): the caller supplies
//! an [`Api`] transport, the current [`ProtocolState`] for routing, the
//! committed [`TrackArchive`] (from the on-chain snapshot tape), and the
//! [`ReaderScores`] it keeps across the epochs it reads. No consensus, Solana,
//! or store deps live here; decode/verify is delegated to `tape-snapshot`.
//!
//! ```text
//! get the track list: ask the best committee member, one more each 500 ms
//!   with no list that matches the root, and the next at once after a failure
//! for each chunk track, all at once:
//!   get its encoding from its holders the same way
//!   get k slices: ask the k best holders at once, one more each 2 s with
//!     fewer than k checked, and the next at once after a failure
//!   inner decode the slices into one piece of the log
//! record how every peer did, then assemble the log
//! ```

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tape_api::program::tapedrive::TrackAddress;
use tape_core::encoding::ErasureCode;
use tape_core::snapshot::replay::SnapshotLog;
use tape_core::spooler::VirtualGroup;
use tape_core::track::archive::TrackArchive;
use tape_core::track::blob::BlobEncoding;
use tape_core::track::data::BlobData;
use tape_core::track::types::CompressedTrack;
use tape_core::types::{ChunkNumber, EpochNumber, SpoolIndex, StorageUnits, TrackNumber, WallTime};
use tape_crypto::address::Address;
use tape_peer::score::{Candidate, PeerOutcome, PeerScores};
use tape_snapshot::{
    assemble_snapshot_log, decode_chunk_payload, snapshot_track_group_count,
    validate_snapshot_track_list, verify_snapshot_track_set, SnapshotError,
};
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::api::{get_call_outcome, GetSliceReq, GetTrackDataReq, ListTracksByTapeReq};
use crate::{Api, ApiError, ProtocolState};

const LIST_TRACKS_LIMIT: u32 = 256;

/// With no checked answer this long after its last ask, the reader asks one
/// more peer for a track list or an encoding
const LOOKUP_HEDGE: Duration = Duration::from_millis(500);

/// With fewer than k checked slices this long after its last ask, the reader
/// asks one more holder
const SLICE_HEDGE: Duration = Duration::from_secs(2);

/// Bytes one track takes in a track list
const TRACK_BYTES: u64 = size_of::<CompressedTrack>() as u64;

/// Bytes one encoding takes
const ENCODING_BYTES: u64 = size_of::<BlobEncoding>() as u64;

/// What the reader knows about peers, kept across the epochs it reads
#[derive(Debug, Default)]
pub struct ReaderScores {
    /// Track lists and encodings, one round trip each
    pub lookups: PeerScores,
    /// Slices, which move bytes
    pub transfers: PeerScores,
}

/// A reconstructed epoch snapshot: the decoded log plus the verified chunk tracks
/// that were fetched and decoded from the committed snapshot tape.
pub struct DecodedSnapshot {
    pub log: SnapshotLog,
    pub tracks: Vec<DecodedSnapshotTrack>,
}

/// A verified snapshot chunk track and the blob metadata used to decode it.
#[derive(Debug, Clone, Copy)]
pub struct DecodedSnapshotTrack {
    pub state: CompressedTrack,
    pub blob: BlobEncoding,
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotReaderError {
    #[error("snapshot codec: {0}")]
    Codec(#[from] SnapshotError),

    #[error("no committee peers available to list snapshot tracks for tape {0}")]
    NoCandidatePeers(Address),

    #[error("no peer returned a track list that matches the committed root for tape {0}")]
    NoTrackList(Address),

    #[error("no peer returned blob metadata for track {0}")]
    NoBlob(Address),

    #[error("only {got}/{need} verified slices for group {group}")]
    SliceShortfall { group: u64, got: usize, need: usize },

    #[error("protocol state holds no valid encoding profile")]
    NoProfile,

    #[error("snapshot read cancelled")]
    Cancelled,

    #[error("decode task join: {0}")]
    Join(String),
}

/// Fetch chunk tracks for an epoch's snapshot tape from peers, verify the served
/// track list against `committed`, decode, and return the reconstructed
/// [`SnapshotLog`] alongside the verified chunk records used to decode it.
///
/// `state` provides routing (committee peers + group ownership) for the *current*
/// epoch, which holds custody of every historical snapshot's spool data. Its
/// `System` also holds the profile every chunk was encoded with. `scores` picks
/// the peers to ask, and learns how each one did.
pub async fn read_snapshot_epoch<A: Api + 'static>(
    api: &Arc<A>,
    state: &ProtocolState,
    committed: &TrackArchive,
    tape: Address,
    epoch: EpochNumber,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
) -> Result<DecodedSnapshot, SnapshotReaderError> {
    let profile = state
        .system
        .code()
        .map_err(|_| SnapshotReaderError::NoProfile)?;
    let mut committee = Vec::with_capacity(state.current.committee.len());
    for member in &state.current.committee {
        committee.push(member.node);
    }
    if committee.is_empty() {
        return Err(SnapshotReaderError::NoCandidatePeers(tape));
    }

    let lookups = &mut scores.lookups;
    let tracks = get_track_list(api, &committee, tape, committed, lookups, cancel).await?;
    decode_snapshot_tracks(api, state, tape, epoch, tracks, profile, scores, cancel).await
}

/// How an answer did against the reader's check
enum Verdict {
    /// It passed, and carried this many bytes
    Passed { bytes: StorageUnits },
    /// It held nothing, as a peer without the data answers
    Empty,
    /// It failed the check
    Failed,
}

/// Why an ask loop ended without enough checked answers
enum AskFailure {
    /// Every candidate was asked, and this many answers passed
    Shortfall { got: usize },
    Cancelled,
    Join(String),
}

/// One answer, with the candidate that gave it and how long it took
struct Answer<C, T> {
    candidate: C,
    result: Result<T, ApiError>,
    elapsed: Duration,
}

/// A track's holder at one position of its group
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Holder {
    spool: SpoolIndex,
    leaf: usize,
    node: Address,
}

/// The order each of a track's asks goes through its holders
struct TrackAsks {
    encoding: Vec<Holder>,
    slices: Vec<Holder>,
}

/// How each peer a track task asked did, for the reader's tables
#[derive(Default)]
struct Outcomes {
    lookups: Vec<(Address, PeerOutcome)>,
    transfers: Vec<(Address, PeerOutcome)>,
}

/// A track task's decoded piece, or why it failed, and how its peers did
struct Fetched {
    decoded: Result<Decoded, SnapshotReaderError>,
    outcomes: Outcomes,
}

struct Decoded {
    group: VirtualGroup,
    chunk: ChunkNumber,
    symbol: Vec<u8>,
    track: CompressedTrack,
    blob: BlobEncoding,
}

impl Candidate for Holder {
    fn get_peer(&self) -> Address {
        self.node
    }
}

/// One committee member's track list that matches the committed root
async fn get_track_list<A: Api + 'static>(
    api: &Arc<A>,
    committee: &[Address],
    tape: Address,
    committed: &TrackArchive,
    scores: &mut PeerScores,
    cancel: &CancellationToken,
) -> Result<Vec<CompressedTrack>, SnapshotReaderError> {
    let order = get_ask_order(scores, committee, WallTime::now());
    let ask = |peer: Address| list_tracks_from_peer(api.clone(), peer, tape);
    let check = |_: &Address, tracks: &Vec<CompressedTrack>| {
        check_track_list(tracks, committed)
    };
    let mut outcomes = Vec::new();
    let asked = get_checked_answers(
        order,
        1,
        LOOKUP_HEDGE,
        ask,
        check,
        "track list",
        &mut outcomes,
        cancel,
    )
    .await;
    record_outcomes(scores, &outcomes);

    match asked {
        Ok(mut passed) => match passed.pop() {
            Some((_, tracks)) => Ok(tracks),
            None => Err(SnapshotReaderError::NoTrackList(tape)),
        },
        Err(AskFailure::Shortfall { .. }) => Err(SnapshotReaderError::NoTrackList(tape)),
        Err(AskFailure::Cancelled) => Err(SnapshotReaderError::Cancelled),
        Err(AskFailure::Join(error)) => Err(SnapshotReaderError::Join(error)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn decode_snapshot_tracks<A: Api + 'static>(
    api: &Arc<A>,
    state: &ProtocolState,
    tape: Address,
    epoch: EpochNumber,
    tracks: Vec<CompressedTrack>,
    profile: ErasureCode,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
) -> Result<DecodedSnapshot, SnapshotReaderError> {
    validate_snapshot_track_list(epoch, tape, &tracks)?;
    let total_groups = snapshot_track_group_count(epoch, &tracks)?;

    debug!(
        epoch = epoch.0,
        ?tape,
        tracks = tracks.len(),
        "snapshot reader: decoding chunk-track list"
    );

    // Fan out: fetch + inner-decode every track in parallel. Each task returns the
    // `(group, chunk, outer-symbol)` triple recovered from the inner payload. Tasks
    // that fail are logged and skipped; outer RS recovers as long as enough groups
    // succeed per segment for this snapshot's group count.
    let now = WallTime::now();
    let mut join = JoinSet::new();
    for track in tracks {
        let holders = get_holders(state, track.group);
        if holders.is_empty() {
            warn!(group = track.group.0, "snapshot reader: no peers for group");
            continue;
        }
        let asks = TrackAsks {
            encoding: get_ask_order(&scores.lookups, &holders, now),
            slices: get_ask_order(&scores.transfers, &holders, now),
        };
        let api = api.clone();
        let cancel = cancel.clone();
        join.spawn(fetch_and_decode_track(api, epoch, track, asks, profile, cancel));
    }

    let mut symbols_by_segment: BTreeMap<ChunkNumber, Vec<(usize, Vec<u8>)>> = BTreeMap::new();
    let mut snapshot_tracks = Vec::new();
    while let Some(result) = join.join_next().await {
        if cancel.is_cancelled() {
            join.abort_all();
            return Err(SnapshotReaderError::Cancelled);
        }
        let fetched = result.map_err(|e| SnapshotReaderError::Join(e.to_string()))?;
        record_outcomes(&mut scores.lookups, &fetched.outcomes.lookups);
        record_outcomes(&mut scores.transfers, &fetched.outcomes.transfers);
        match fetched.decoded {
            Ok(Decoded { group, chunk, symbol, track, blob }) => {
                symbols_by_segment
                    .entry(chunk)
                    .or_default()
                    .push((group.0 as usize, symbol));
                snapshot_tracks.push(DecodedSnapshotTrack { state: track, blob });
            }
            Err(error) => {
                warn!(?error, "snapshot reader: track decode failed");
            }
        }
    }

    snapshot_tracks.sort_by_key(|track| track.state.track_number.0);
    Ok(DecodedSnapshot {
        log: assemble_snapshot_log(&symbols_by_segment, epoch, total_groups)?,
        tracks: snapshot_tracks,
    })
}

/// Fetch one chunk track's encoding and slices, inner-decode them, and hand
/// back how each peer asked did
async fn fetch_and_decode_track<A: Api>(
    api: Arc<A>,
    epoch: EpochNumber,
    track: CompressedTrack,
    asks: TrackAsks,
    profile: ErasureCode,
    cancel: CancellationToken,
) -> Fetched {
    let mut outcomes = Outcomes::default();
    let decoded = decode_track(&api, epoch, track, asks, profile, &cancel, &mut outcomes).await;
    Fetched { decoded, outcomes }
}

async fn decode_track<A: Api>(
    api: &Arc<A>,
    epoch: EpochNumber,
    track: CompressedTrack,
    asks: TrackAsks,
    profile: ErasureCode,
    cancel: &CancellationToken,
    outcomes: &mut Outcomes,
) -> Result<Decoded, SnapshotReaderError> {
    let group = track.group;
    let track_address = track.address();

    let lookups = &mut outcomes.lookups;
    let blob = get_encoding(api, track, asks.encoding, lookups, cancel).await?;
    let transfers = &mut outcomes.transfers;
    let slices = get_slices(api, track, &blob, asks.slices, profile, transfers, cancel).await?;

    let refs: Vec<(usize, &[u8])> = slices.iter().map(|(i, d)| (*i, d.as_slice())).collect();
    let (chunk, symbol) = decode_chunk_payload(&refs, profile)?;

    debug!(
        epoch = epoch.0,
        group = group.0,
        track = %track_address,
        chunk = chunk.0,
        "snapshot reader: chunk decoded"
    );

    Ok(Decoded {
        group,
        chunk,
        symbol,
        track,
        blob,
    })
}

/// A holder's encoding for the track, one whose hash is the track's value hash
async fn get_encoding<A: Api>(
    api: &Arc<A>,
    track: CompressedTrack,
    order: Vec<Holder>,
    outcomes: &mut Vec<(Address, PeerOutcome)>,
    cancel: &CancellationToken,
) -> Result<BlobEncoding, SnapshotReaderError> {
    let track_address = track.address();
    let ask = |holder: Holder| get_holder_encoding(api.clone(), holder, track_address);
    let check = |_: &Holder, data: &BlobData| check_encoding(data, &track);
    let asked =
        get_checked_answers(order, 1, LOOKUP_HEDGE, ask, check, "encoding", outcomes, cancel)
            .await;

    match asked {
        Ok(mut passed) => match passed.pop() {
            Some((_, BlobData::Coded(blob))) => Ok(blob),
            Some((_, BlobData::Inline(_))) | None => {
                Err(SnapshotReaderError::NoBlob(track_address))
            }
        },
        Err(AskFailure::Shortfall { .. }) => Err(SnapshotReaderError::NoBlob(track_address)),
        Err(AskFailure::Cancelled) => Err(SnapshotReaderError::Cancelled),
        Err(AskFailure::Join(error)) => Err(SnapshotReaderError::Join(error)),
    }
}

/// k of the track's slices, each checked against its leaf in the encoding
async fn get_slices<A: Api>(
    api: &Arc<A>,
    track: CompressedTrack,
    blob: &BlobEncoding,
    order: Vec<Holder>,
    profile: ErasureCode,
    outcomes: &mut Vec<(Address, PeerOutcome)>,
    cancel: &CancellationToken,
) -> Result<Vec<(usize, Vec<u8>)>, SnapshotReaderError> {
    let needed = usize::from(profile.k());
    let track_address = track.address();
    let ask = |holder: Holder| get_holder_slice(api.clone(), holder, track_address);
    let check = |holder: &Holder, data: &Vec<u8>| check_slice(holder, data, blob);
    let asked =
        get_checked_answers(order, needed, SLICE_HEDGE, ask, check, "slice", outcomes, cancel)
            .await;

    match asked {
        Ok(passed) => {
            let mut slices = Vec::with_capacity(passed.len());
            for (holder, data) in passed {
                slices.push((holder.leaf, data));
            }
            Ok(slices)
        }
        Err(AskFailure::Shortfall { got }) => Err(SnapshotReaderError::SliceShortfall {
            group: track.group.0,
            got,
            need: needed,
        }),
        Err(AskFailure::Cancelled) => Err(SnapshotReaderError::Cancelled),
        Err(AskFailure::Join(error)) => Err(SnapshotReaderError::Join(error)),
    }
}

/// Ask candidates in order until `needed` answers pass their check: `needed`
/// at once, one more each `hedge` with fewer passed, and the next at once
/// after a failure. Every answer's outcome goes on `outcomes`; the asks still
/// running once enough have passed are dropped and record nothing.
#[allow(clippy::too_many_arguments)]
async fn get_checked_answers<C, T, Call>(
    order: Vec<C>,
    needed: usize,
    hedge: Duration,
    ask: impl Fn(C) -> Call,
    check: impl Fn(&C, &T) -> Verdict,
    what: &'static str,
    outcomes: &mut Vec<(Address, PeerOutcome)>,
    cancel: &CancellationToken,
) -> Result<Vec<(C, T)>, AskFailure>
where
    C: Candidate + Send + 'static,
    T: Send + 'static,
    Call: Future<Output = Result<T, ApiError>> + Send + 'static,
{
    let mut passed = Vec::with_capacity(needed);
    let mut waiting = order.into_iter();
    let mut asks = JoinSet::new();
    for candidate in waiting.by_ref().take(needed) {
        asks.spawn(time_answer(candidate, ask(candidate)));
    }

    while passed.len() < needed {
        if asks.is_empty() {
            let Some(candidate) = waiting.next() else {
                return Err(AskFailure::Shortfall { got: passed.len() });
            };
            asks.spawn(time_answer(candidate, ask(candidate)));
        }
        tokio::select! {
            _ = cancel.cancelled() => return Err(AskFailure::Cancelled),
            _ = sleep(hedge) => {
                if let Some(candidate) = waiting.next() {
                    asks.spawn(time_answer(candidate, ask(candidate)));
                }
            }
            Some(joined) = asks.join_next() => {
                let answer = joined.map_err(|error| AskFailure::Join(error.to_string()))?;
                match record_answer(answer, &check, what, outcomes) {
                    Some(value) => passed.push(value),
                    None => {
                        if let Some(candidate) = waiting.next() {
                            asks.spawn(time_answer(candidate, ask(candidate)));
                        }
                    }
                }
            }
        }
    }
    Ok(passed)
}

/// Put how the candidate did on `outcomes`, and give the answer back when it
/// passed its check
fn record_answer<C: Candidate, T>(
    answer: Answer<C, T>,
    check: &impl Fn(&C, &T) -> Verdict,
    what: &'static str,
    outcomes: &mut Vec<(Address, PeerOutcome)>,
) -> Option<(C, T)> {
    let peer = answer.candidate.get_peer();
    let elapsed = answer.elapsed;
    let value = match answer.result {
        Ok(value) => value,
        Err(error) => {
            outcomes.push((peer, get_call_outcome(&error, elapsed)));
            return None;
        }
    };
    match check(&answer.candidate, &value) {
        Verdict::Passed { bytes } => {
            outcomes.push((peer, PeerOutcome::Worked { bytes, elapsed }));
            Some((answer.candidate, value))
        }
        Verdict::Empty => {
            let bytes = StorageUnits(0);
            outcomes.push((peer, PeerOutcome::Worked { bytes, elapsed }));
            None
        }
        Verdict::Failed => {
            warn!(node = %peer, what, "snapshot reader: answer failed its check");
            outcomes.push((peer, PeerOutcome::WrongData));
            None
        }
    }
}

async fn time_answer<C, T>(
    candidate: C,
    call: impl Future<Output = Result<T, ApiError>>,
) -> Answer<C, T> {
    let started = Instant::now();
    let result = call.await;
    Answer { candidate, result, elapsed: started.elapsed() }
}

/// The candidates in the order the reader asks them: the ones worth calling
/// now, best first, then the rest in the order given, so a read can still
/// finish when every peer rests
fn get_ask_order<C>(scores: &PeerScores, candidates: &[C], now: WallTime) -> Vec<C>
where
    C: Candidate + PartialEq,
{
    let mut order = scores.rank_peers(candidates, now);
    for candidate in candidates {
        if !order.contains(candidate) {
            order.push(*candidate);
        }
    }
    order
}

/// The holders of a track's group that hold a slice position in it
fn get_holders(state: &ProtocolState, group: VirtualGroup) -> Vec<Holder> {
    let mut holders = Vec::new();
    for (spool, node) in state.group_peers(group) {
        if let Some(leaf) = group.position_of(spool) {
            holders.push(Holder { spool, leaf, node });
        }
    }
    holders
}

fn record_outcomes(scores: &mut PeerScores, outcomes: &[(Address, PeerOutcome)]) {
    let now = WallTime::now();
    for (peer, outcome) in outcomes {
        scores.record_peer_outcome(*peer, *outcome, now);
    }
}

fn check_track_list(tracks: &[CompressedTrack], committed: &TrackArchive) -> Verdict {
    if tracks.is_empty() {
        return Verdict::Empty;
    }
    match verify_snapshot_track_set(tracks, committed) {
        Ok(()) => {
            let bytes = StorageUnits(TRACK_BYTES * tracks.len() as u64);
            Verdict::Passed { bytes }
        }
        Err(error) => {
            debug!(%error, "snapshot reader: track list failed root verification");
            Verdict::Failed
        }
    }
}

fn check_encoding(data: &BlobData, track: &CompressedTrack) -> Verdict {
    match data {
        BlobData::Coded(blob) if blob.get_hash() == track.value_hash => {
            Verdict::Passed { bytes: StorageUnits(ENCODING_BYTES) }
        }
        BlobData::Coded(_) | BlobData::Inline(_) => Verdict::Failed,
    }
}

fn check_slice(holder: &Holder, data: &[u8], blob: &BlobEncoding) -> Verdict {
    let leaf = SpoolIndex::from(holder.leaf as u64);
    match blob.verify_slice(leaf, data) {
        true => Verdict::Passed { bytes: StorageUnits(data.len() as u64) },
        false => Verdict::Failed,
    }
}

async fn get_holder_encoding<A: Api>(
    api: Arc<A>,
    holder: Holder,
    track: Address,
) -> Result<BlobData, ApiError> {
    let res = api.get_track_data(holder.node, &GetTrackDataReq { track }).await?;
    Ok(res.data)
}

async fn get_holder_slice<A: Api>(
    api: Arc<A>,
    holder: Holder,
    track: Address,
) -> Result<Vec<u8>, ApiError> {
    let req = GetSliceReq { track, spool: holder.spool };
    let res = api.get_slice(holder.node, &req).await?;
    Ok(Vec::from(res.data))
}

async fn list_tracks_from_peer<A: Api>(
    api: Arc<A>,
    peer: Address,
    tape: Address,
) -> Result<Vec<CompressedTrack>, ApiError> {
    let mut out = Vec::new();
    let mut cursor: Option<TrackNumber> = None;
    loop {
        let req = ListTracksByTapeReq { tape, cursor, limit: LIST_TRACKS_LIMIT };
        let res = api.list_tracks_by_tape(peer, &req).await?;

        out.extend(res.tracks);
        match res.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(out),
        }
    }
}
