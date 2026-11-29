//! The snapshot reader against in-memory peers, some slow or wrong
//!
//! Lives outside the crate because `peer-memory` depends on `tape-protocol`, so
//! unit tests would see two copies of the `Api` trait.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytemuck::Zeroable;
use peer_memory::MemoryApi;
use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::{Epoch, Group, System};
use tape_core::encoding::TAPENET_PROFILE;
use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::snapshot::replay::{ReplayRecord, ReplayableEvent, SnapshotEntry, SnapshotLog};
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::system::{Member, Spool};
use tape_core::thresholds::TrustModel;
use tape_core::track::archive::TrackArchive;
use tape_core::track::blob::BlobEncoding;
use tape_core::track::data::BlobData;
use tape_core::track::types::CompressedTrack;
use tape_core::types::coin::TAPE;
use tape_core::types::{EpochNumber, SlotNumber, StorageUnits, TapeNumber, WallTime};
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;
use tape_crypto::tx::Txid;
use tape_peer::score::PeerStatus;
use tape_protocol::api::{
    ApiError, GetSliceRes, GetTrackDataRes, ListTracksByTapeRes, PeerReq, PeerRes,
};
use tape_protocol::{
    read_snapshot_epoch, DecodedSnapshot, EpochBundle, ProtocolState, ReaderScores,
    SnapshotReaderError,
};
use tape_snapshot::encode_snapshot;
use tokio_util::sync::CancellationToken;

const TOTAL_GROUPS: usize = 3;
const EPOCH: EpochNumber = EpochNumber(7);

/// How the member at `bad` misbehaves
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    WrongList,
    EmptyList,
    WrongEncoding,
    BadSlice,
}

/// One chunk track as its holders serve it
#[derive(Clone)]
struct Served {
    blob: BlobEncoding,
    slices: Vec<Vec<u8>>,
    group: VirtualGroup,
}

/// An encoded snapshot, its committed root, and the state that routes it
struct Fixture {
    log: SnapshotLog,
    tracks: Vec<CompressedTrack>,
    served: HashMap<Address, Served>,
    committed: TrackArchive,
    state: ProtocolState,
    tape: Address,
}

/// Every call the members got, by member and kind
type Calls = Arc<Mutex<Vec<(Address, &'static str)>>>;

fn address(byte: u8) -> Address {
    let mut bytes = [0u8; 32];
    bytes[0] = byte;
    Address::new(bytes)
}

/// The member at a group position: position 0 is address 1
fn member_at(position: usize) -> Address {
    address(position as u8 + 1)
}

fn sample_log() -> SnapshotLog {
    let event = ReplayableEvent::ReserveTape {
        tape: address(100),
        id: TapeNumber(42),
        flags: 0,
        authority: address(101),
        capacity: StorageUnits::from_bytes(4096),
        active_epoch: EPOCH,
        expiry_epoch: EPOCH.next(),
        cost: TAPE(0),
        burned: TAPE(0),
        scheduled: TAPE(0),
        nonce: Hash::default(),
    };
    let record = ReplayRecord { tx_id: Txid::new([9; Txid::LEN]), actor: None, event };
    SnapshotLog {
        epoch: EPOCH,
        start_slot: SlotNumber(100),
        end_slot: SlotNumber(100),
        entries: vec![SnapshotEntry {
            slot: SlotNumber(100),
            block_time: Some(1_700_000_000),
            records: vec![record],
        }],
    }
}

/// Every live group has the member at position i at its position i
fn routing_state() -> ProtocolState {
    let size = usize::from(TAPENET_PROFILE.n()).min(MAX_GROUP_SIZE);
    let mut groups = Vec::new();
    for index in 0..TOTAL_GROUPS {
        let id = GroupIndex(index as u64);
        let mut group = Group { epoch: EPOCH, id, ..Group::zeroed() };
        for position in 0..size {
            group.spools[position] = Spool { node: member_at(position), ..Spool::zeroed() };
        }
        groups.push(group);
    }
    let mut committee = Vec::new();
    for position in 0..size {
        committee.push(Member::new(member_at(position), TAPE(100)));
    }
    ProtocolState {
        system: System {
            profile: TAPENET_PROFILE.into(),
            trust_model: TrustModel::Permissionless.into(),
            ..System::zeroed()
        },
        current: EpochBundle {
            epoch: Epoch {
                id: EPOCH,
                nonce: Hash::from([7; 32]),
                total_groups: TOTAL_GROUPS as u64,
                ..Epoch::zeroed()
            },
            committee,
            groups,
        },
        ..ProtocolState::default()
    }
}

fn fixture() -> Fixture {
    let tape = address(200);
    let log = sample_log();
    let chunks =
        encode_snapshot(tape, EPOCH, &log, TOTAL_GROUPS, TAPENET_PROFILE).expect("encode");

    let mut ordered: Vec<_> = chunks.iter().collect();
    ordered.sort_by_key(|chunk| chunk.track.track_number.0);
    let mut committed = TrackArchive::zeroed();
    let mut tracks = Vec::new();
    for chunk in ordered {
        committed.append(&chunk.track).expect("append committed track");
        tracks.push(chunk.track);
    }

    let mut served = HashMap::new();
    for chunk in chunks {
        let entry = Served { blob: chunk.blob, slices: chunk.slices, group: chunk.group };
        served.insert(chunk.track.address(), entry);
    }
    let state = routing_state();
    Fixture { log, tracks, served, committed, state, tape }
}

/// Serve the fixture from every member, with `fault` at `bad`
fn serving_api(fixture: &Fixture, bad: Address, fault: Fault, calls: Calls) -> MemoryApi {
    let tracks = fixture.tracks.clone();
    let served = fixture.served.clone();
    MemoryApi::new(move |node, req| {
        let fault = if node == bad { fault } else { Fault::None };
        serve(node, req, &tracks, &served, fault, &calls)
    })
}

fn serve(
    node: Address,
    req: PeerReq,
    tracks: &[CompressedTrack],
    served: &HashMap<Address, Served>,
    fault: Fault,
    calls: &Calls,
) -> PeerRes {
    let mut log = calls.lock().expect("calls");
    match req {
        PeerReq::ListTracksByTape(_) => {
            log.push((node, "list"));
            let mut listed = tracks.to_vec();
            match fault {
                Fault::WrongList => listed[0].size = StorageUnits::from_bytes(1),
                Fault::EmptyList => listed.clear(),
                Fault::None | Fault::WrongEncoding | Fault::BadSlice => {}
            }
            let res = ListTracksByTapeRes { tracks: listed, next_cursor: None };
            PeerRes::ListTracksByTape(Ok(res))
        }
        PeerReq::GetTrackData(req) => {
            log.push((node, "encoding"));
            let Some(entry) = served.get(&req.track) else {
                return PeerRes::GetTrackData(Err(ApiError::NotFound));
            };
            let mut blob = entry.blob;
            if fault == Fault::WrongEncoding {
                blob.commitment = Hash::from([9; 32]);
            }
            PeerRes::GetTrackData(Ok(GetTrackDataRes { data: BlobData::Coded(blob) }))
        }
        PeerReq::GetSlice(req) => {
            log.push((node, "slice"));
            let Some(entry) = served.get(&req.track) else {
                return PeerRes::GetSlice(Err(ApiError::NotFound));
            };
            let Some(leaf) = entry.group.position_of(req.spool) else {
                return PeerRes::GetSlice(Err(ApiError::NotResponsible));
            };
            let mut data = entry.slices[leaf].clone();
            if fault == Fault::BadSlice {
                data[0] ^= 0xff;
            }
            PeerRes::GetSlice(Ok(GetSliceRes { data: data.into() }))
        }
        PeerReq::PutSlice(_)
        | PeerReq::GetTrack(_)
        | PeerReq::GetTrackByNumber(_)
        | PeerReq::FindTrack(_)
        | PeerReq::FindTrackByName(_)
        | PeerReq::ListObjects(_)
        | PeerReq::GetTrackProof(_)
        | PeerReq::GetTrackName(_)
        | PeerReq::SyncSlices(_)
        | PeerReq::SyncTrackData(_)
        | PeerReq::Repair(_)
        | PeerReq::Certify(_)
        | PeerReq::Invalidate(_)
        | PeerReq::Vote(_)
        | PeerReq::Challenge(_)
        | PeerReq::GetHealth(_) => {
            PeerRes::GetHealth(Err(ApiError::Other("unexpected request".into())))
        }
    }
}

async fn read(
    fixture: &Fixture,
    api: MemoryApi,
    scores: &mut ReaderScores,
) -> Result<DecodedSnapshot, SnapshotReaderError> {
    let api = Arc::new(api);
    let cancel = CancellationToken::new();
    let Fixture { state, committed, tape, .. } = fixture;
    read_snapshot_epoch(&api, state, committed, *tape, EPOCH, scores, &cancel).await
}

/// Calls of `kind`, to `node` when one is given
fn count(calls: &Calls, node: Option<Address>, kind: &str) -> usize {
    let log = calls.lock().expect("calls");
    let mut counted = 0;
    for (asked, what) in log.iter() {
        let is_node = node.is_none_or(|node| node == *asked);
        if is_node && *what == kind {
            counted += 1;
        }
    }
    counted
}

// a healthy committee gives the log back after one track list call
#[tokio::test(start_paused = true)]
async fn one_list_call() {
    let fixture = fixture();
    let calls = Calls::default();
    let api = serving_api(&fixture, member_at(0), Fault::None, calls.clone());
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api, &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
    assert_eq!(decoded.tracks.len(), fixture.tracks.len());
    assert_eq!(count(&calls, None, "list"), 1);
}

// a member that never answers holds the read only until the hedges ask
// others, and its unfinished asks record nothing
#[tokio::test(start_paused = true)]
async fn hung_member() {
    let fixture = fixture();
    let calls = Calls::default();
    let hung = member_at(0);
    let api = serving_api(&fixture, hung, Fault::None, calls.clone());
    let is_hung = move |node: Address, _: &PeerReq| node == hung;
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api.hanging(is_hung), &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
    assert_eq!(count(&calls, Some(member_at(1)), "list"), 1);
    let unseen = PeerStatus::Free { speed: None };
    assert_eq!(scores.lookups.get_peer_status(hung, WallTime::now()), unseen);
    assert_eq!(scores.transfers.get_peer_status(hung, WallTime::now()), unseen);
}

// a track list that fails the root rests its member, and the next read asks
// someone else
#[tokio::test(start_paused = true)]
async fn wrong_list() {
    let fixture = fixture();
    let calls = Calls::default();
    let wrong = member_at(0);
    let mut scores = ReaderScores::default();

    let api = serving_api(&fixture, wrong, Fault::WrongList, calls.clone());
    let first = read(&fixture, api, &mut scores).await.expect("first read");
    let api = serving_api(&fixture, wrong, Fault::WrongList, calls.clone());
    let second = read(&fixture, api, &mut scores).await.expect("second read");

    assert_eq!(first.log, fixture.log);
    assert_eq!(second.log, fixture.log);
    assert_eq!(count(&calls, Some(wrong), "list"), 1);
    let status = scores.lookups.get_peer_status(wrong, WallTime::now());
    assert_eq!(status, PeerStatus::Resting);
}

// a member without the snapshot answers an empty list, and the read moves on
#[tokio::test(start_paused = true)]
async fn empty_list() {
    let fixture = fixture();
    let calls = Calls::default();
    let api = serving_api(&fixture, member_at(0), Fault::EmptyList, calls.clone());
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api, &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
    assert_eq!(count(&calls, None, "list"), 2);
}

// a holder serving the wrong encoding is passed over for the next holder, and
// rests. Member 0 answers the track list, so member 1 is the first holder
// never measured, and every encoding goes to it first.
#[tokio::test(start_paused = true)]
async fn wrong_encoding() {
    let fixture = fixture();
    let calls = Calls::default();
    let wrong = member_at(1);
    let api = serving_api(&fixture, wrong, Fault::WrongEncoding, calls.clone());
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api, &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
    let status = scores.lookups.get_peer_status(wrong, WallTime::now());
    assert_eq!(status, PeerStatus::Resting);
}

// a holder that never sends its slice holds a track only until the hedge asks
// one more holder
#[tokio::test(start_paused = true)]
async fn slow_slice() {
    let fixture = fixture();
    let calls = Calls::default();
    let slow = member_at(0);
    let api = serving_api(&fixture, slow, Fault::None, calls.clone());
    let is_slice = move |node: Address, req: &PeerReq| {
        node == slow && matches!(req, PeerReq::GetSlice(_))
    };
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api.hanging(is_slice), &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
}

// a slice that fails its leaf rests its holder, and one more holder is asked
// in its place
#[tokio::test(start_paused = true)]
async fn bad_slice() {
    let fixture = fixture();
    let calls = Calls::default();
    let bad = member_at(0);
    let api = serving_api(&fixture, bad, Fault::BadSlice, calls.clone());
    let mut scores = ReaderScores::default();

    let decoded = read(&fixture, api, &mut scores).await.expect("read");

    assert_eq!(decoded.log, fixture.log);
    let status = scores.transfers.get_peer_status(bad, WallTime::now());
    assert_eq!(status, PeerStatus::Resting);
    let per_track = usize::from(TAPENET_PROFILE.k()) + 1;
    assert_eq!(count(&calls, None, "slice"), per_track * fixture.tracks.len());
}
