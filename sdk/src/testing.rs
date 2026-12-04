//! A cluster in memory for the tests of this crate: one peer that lists objects and serves inline tracks, and a liar beside it when a test asks for one

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use bytemuck::Zeroable;
use peer_memory::MemoryApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::{Epoch, Group, System, Tape};
use tape_core::encoding::{ErasureCode, TAPENET_PROFILE};
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::system::Spool;
use tape_core::thresholds::TrustModel;
use tape_core::track::data::BlobData;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackState, ValueKind};
use tape_core::types::{
    ContentType, EpochNumber, SlotNumber, StorageUnits, TapeNumber, TrackNumber,
};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair;
use tape_crypto::hash::{hash, Hash};
use tape_peer_manager::PeerManager;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::share::keyring::{
    build_keyring, decrypt_keyring_as_reader, KeyringHeader, ReaderEncryptionKey,
};
use tape_protocol::api::{
    current_object_name, current_read_auth, ApiError, FindTrackByNameReq, FindTrackByNameRes,
    FindTrackReq, FindTrackRes, FindTrackVersion, GetTrackDataRes, GetTrackNameRes, GetTrackRes,
    ListObjectsReq, ListObjectsRes, ListSharesByReaderReq, ListSharesByReaderRes,
    ListSharesByTapeReq, ListSharesByTapeRes, ListTracksByTapeReq, ListTracksByTapeRes,
    ObjectListItem, PeerReq, PeerRes, ReadAuth, ShareListItem,
};
use tape_protocol::{EpochBundle, ProtocolState};
use tape_rpc_client::RpcClient;

use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;

use crate::stream::layout::chunk_entry;
use crate::stream::manifest::ChunkEntry;
use crate::tapedrive::Tapedrive;

/// A node lists this many rows at most in one page
const NODE_LIST_LIMIT: usize = 1_000;

/// `Cluster::count` counts requests by these kinds
pub const LIST_OBJECTS: &str = "list_objects";
pub const LIST_TRACKS: &str = "list_tracks_by_tape";
pub const GET_TRACK: &str = "get_track";
pub const FIND_TRACK: &str = "find_track";
pub const FIND_TRACK_BY_NAME: &str = "find_track_by_name";
pub const GET_TRACK_NAME: &str = "get_track_name";
pub const GET_TRACK_DATA: &str = "get_track_data";
pub const LIST_SHARES_BY_TAPE: &str = "list_shares_by_tape";
pub const LIST_SHARES_BY_READER: &str = "list_shares_by_reader";
pub const OTHER: &str = "other";

/// The liar's first answer took this long, so a query ranks it ahead of a peer never timed
const LIAR_LATENCY: Duration = Duration::from_millis(1);

/// Every fixture state is at this epoch
const EPOCH: EpochNumber = EpochNumber(1);

pub type Client = Tapedrive<LiteSvmRpc, MemoryApi>;

/// The peer holds these objects, tracks and names, and notes the kind of every request
#[derive(Default)]
pub struct Shelf {
    pub objects: Vec<ObjectListItem>,
    pub tracks: Vec<CompressedTrack>,
    pub data: HashMap<Address, BlobData>,
    pub names: HashMap<Address, Vec<u8>>,
    pub shares: Vec<ShareListItem>,
    pub requests: Vec<&'static str>,
    pub seen_read_auths: Vec<(&'static str, Option<ReadAuth>)>,
    pub seen_object_names: Vec<(&'static str, Option<Vec<u8>>)>,
    /// A peer that is down times out on every listing
    pub is_down: bool,
}

/// A client that talks to one peer, or to a liar and then to that peer
pub struct Cluster {
    pub client: Client,
    pub shelf: Arc<Mutex<Shelf>>,
    pub liar: Arc<Mutex<Shelf>>,
    pub liar_node: Option<Address>,
}

impl Cluster {
    pub fn new() -> Self {
        Self::start(None)
    }

    /// Start a cluster of two peers, where a query asks the liar first and the honest peer after it
    pub fn with_liar() -> Self {
        let liar = Address::new_unique();
        let mut cluster = Self::start(Some(liar));
        // a query asks a timed peer ahead of one never timed, and a fan-out of one asks them in turn
        cluster.client.reputation.record_success(liar, LIAR_LATENCY);
        cluster.client.read_options.query_fan_out = 1;

        cluster
    }

    fn start(liar_node: Option<Address>) -> Self {
        let shelf = Arc::new(Mutex::new(Shelf::default()));
        let liar = Arc::new(Mutex::new(Shelf::default()));
        let held = shelf.clone();
        let told = liar.clone();
        let handler = move |asked: Address, request: PeerReq| match Some(asked) == liar_node {
            true => answer(&told, request),
            false => answer(&held, request),
        };
        let api = MemoryApi::new(handler);

        // every track sits in the first group, so the liar answers queries and holds no track's data
        let mut groups = vec![held_group(GroupIndex(0), Address::new_unique())];
        if let Some(liar_node) = liar_node {
            groups.push(held_group(GroupIndex(1), liar_node));
        }

        let client = Tapedrive::from_parts(
            ArcSwap::from_pointee(fresh_state(groups)),
            Arc::new(PeerManager::new()),
            Arc::new(api),
            Arc::new(RpcClient::from_rpc(LiteSvmRpc::new())),
            None,
        );

        Self { client, shelf, liar, liar_node }
    }

    /// List an object under a stored name, at a stored size
    pub fn list(&self, name: &[u8], size: StorageUnits) -> ObjectListItem {
        let object = listed(name, size);
        self.shelf.lock().expect("shelf").objects.push(object.clone());

        object
    }

    /// Hold an inline track with these bytes, and return its address
    pub fn hold(&self, track: CompressedTrack, bytes: &[u8]) -> Address {
        self.hold_data(track, BlobData::Inline(bytes.to_vec()))
    }

    /// Hold a track with the data a node keeps for it, and return its address
    pub fn hold_data(&self, track: CompressedTrack, data: BlobData) -> Address {
        let address = track.address();
        let mut shelf = self.shelf.lock().expect("shelf");
        shelf.tracks.push(track);
        shelf.data.insert(address, data);

        address
    }

    /// Hold a name for a track, as a node does for a track written with one
    pub fn hold_name(&self, track: Address, name: &[u8]) {
        let mut shelf = self.shelf.lock().expect("shelf");
        shelf.names.insert(track, name.to_vec());
    }

    /// Make the liar hold a track under a name, with no data for it
    pub fn hold_lie(&self, track: CompressedTrack, name: &[u8]) {
        let mut liar = self.liar.lock().expect("liar");
        liar.names.insert(track.address(), name.to_vec());
        liar.tracks.push(track);
    }

    /// Count the requests of one kind the honest peer got
    pub fn count(&self, kind: &str) -> usize {
        count_requests(&self.shelf, kind)
    }

    /// Count the requests of one kind the liar got
    pub fn count_lies(&self, kind: &str) -> usize {
        count_requests(&self.liar, kind)
    }
}

/// The read key a share of a folder gives its reader, built via a keyring
pub fn share_folder(cassette: &TapeKey, tape: &Tape, folder: &[u8]) -> ReadKey {
    share_scope(cassette, tape, folder, true)
}

/// The read key a share of a single file gives its reader, built via a keyring
pub fn share_file(cassette: &TapeKey, tape: &Tape, file: &[u8]) -> ReadKey {
    share_scope(cassette, tape, file, false)
}

fn share_scope(cassette: &TapeKey, tape: &Tape, path: &[u8], is_folder: bool) -> ReadKey {
    let reader = Keypair::new(&mut rand::thread_rng());
    let enc = cassette
        .encryption_key()
        .expect("enc")
        .expect("cassette has encryption key");
    let encryption_index = u16::try_from(tape.encryption_index).expect("encryption_index fits u16");
    let keyring = build_keyring(
        cassette.keypair(),
        &enc,
        cassette.address(),
        tape.id.as_u64(),
        tape.rewind_count,
        encryption_index,
        path,
        is_folder,
        &[ReaderEncryptionKey::from_keypair(&reader)],
    )
    .expect("build keyring");
    let header = KeyringHeader::unpack(&keyring).expect("header");

    decrypt_keyring_as_reader(
        &keyring,
        &reader,
        cassette.address(),
        tape.id.as_u64(),
        tape.rewind_count,
        encryption_index,
        header.scope_hash,
        cassette.pubkey().address(),
        Address::default(),
    )
    .expect("decrypt keyring")
}

/// An object as a node lists it, with an etag made from its name
pub fn listed(name: &[u8], size: StorageUnits) -> ObjectListItem {
    ObjectListItem {
        name: name.to_vec(),
        size,
        etag: hash(name),
        block_time: None,
        slot: SlotNumber(0),
        data_tape: Address::default(),
        track_number: TrackNumber(0),
        track: Address::default(),
        value_kind: ValueKind::Inline as u64,
        content_type: ContentType::Unknown,
    }
}

/// A certified inline track that holds these bytes under a `key_hash` of one `key_kind`
pub fn inline_track(
    tape: Address,
    key_kind: KeyKind,
    key_hash: Hash,
    number: u64,
    flags: u64,
    bytes: &[u8],
) -> CompressedTrack {
    CompressedTrack {
        tape,
        tape_number: TapeNumber(1),
        track_number: TrackNumber(number),
        size: StorageUnits::from_bytes(bytes.len() as u64),
        group: VirtualGroup(0),
        key_hash,
        value_hash: hash(bytes),
        key_kind: key_kind as u8,
        value_kind: ValueKind::Inline as u8,
        state: TrackState::Certified as u8,
        flags: u8::try_from(flags).expect("flags fit a leaf"),
        reserved: [0; 4],
    }
}

pub fn blob(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 + 7) as u8).collect()
}

pub fn manifest_client(track: CompressedTrack) -> Tapedrive<LiteSvmRpc, MemoryApi> {
    let api = MemoryApi::new(move |_, request| {
        if let PeerReq::GetTrack(request) = request {
            assert_eq!(request.track, track.address());
            return PeerRes::GetTrack(Ok(GetTrackRes { track }));
        }
        PeerRes::GetTrack(Err(ApiError::Other("unexpected request".into())))
    });
    let groups = vec![held_group(GroupIndex(0), Address::new_unique())];
    Tapedrive::from_parts(
        ArcSwap::from_pointee(fresh_state(groups)),
        Arc::new(PeerManager::new()),
        Arc::new(api),
        Arc::new(RpcClient::from_rpc(LiteSvmRpc::new())),
        None,
    )
}

pub fn entries(chunk_count: TrackNumber, total_size: StorageUnits, profile: ErasureCode) -> Vec<ChunkEntry> {
    (0..chunk_count.as_usize())
        .map(|index| {
            chunk_entry(index, chunk_count, total_size, profile, Address::new_unique())
                .expect("chunk entry")
        })
        .collect()
}

/// A tapenet state at epoch 1 with these groups, marked fresh
fn fresh_state(groups: Vec<Group>) -> ProtocolState {
    let system = System {
        profile: TAPENET_PROFILE.into(),
        trust_model: TrustModel::Permissionless.into(),
        ..System::zeroed()
    };
    let epoch = Epoch {
        id: EPOCH,
        total_groups: groups.len() as u64,
        ..Epoch::zeroed()
    };
    let state = ProtocolState::new(system, EpochBundle::new(epoch, groups));
    // a state built by hand reads as stale until it is marked fresh
    state.touch();

    state
}

/// One node holds every spool of this group
fn held_group(id: GroupIndex, node: Address) -> Group {
    let mut group = Group {
        id,
        epoch: EPOCH,
        ..Group::zeroed()
    };
    for position in 0..usize::from(TAPENET_PROFILE.n()) {
        group.spools[position] = Spool { node, ..Spool::zeroed() };
    }

    group
}

/// Count the requests of one kind a shelf noted
fn count_requests(shelf: &Mutex<Shelf>, kind: &str) -> usize {
    let shelf = shelf.lock().expect("shelf");
    let mut count = 0;
    for request in &shelf.requests {
        if *request == kind {
            count += 1;
        }
    }

    count
}

/// Answer one request from the shelf, and note its kind
fn answer(shelf: &Mutex<Shelf>, request: PeerReq) -> PeerRes {
    let mut shelf = shelf.lock().expect("shelf");
    let kind = get_kind(&request);
    shelf.requests.push(kind);
    shelf.seen_read_auths.push((kind, current_read_auth()));
    shelf.seen_object_names.push((kind, current_object_name()));
    match request {
        PeerReq::ListObjects(_) if shelf.is_down => {
            PeerRes::ListObjects(Err(ApiError::Timeout))
        }
        PeerReq::ListObjects(request) => {
            let page = list_objects(&shelf.objects, &request);
            PeerRes::ListObjects(Ok(page))
        }
        PeerReq::ListTracksByTape(request) => {
            let page = list_tracks(&shelf.tracks, &request);
            PeerRes::ListTracksByTape(Ok(page))
        }
        PeerReq::GetTrack(request) => {
            PeerRes::GetTrack(get_track(&shelf.tracks, request.track))
        }
        PeerReq::FindTrack(request) => {
            PeerRes::FindTrack(find_track(&shelf.tracks, &request))
        }
        PeerReq::FindTrackByName(request) => {
            PeerRes::FindTrackByName(find_track_by_name(&shelf, &request))
        }
        PeerReq::GetTrackName(request) => {
            PeerRes::GetTrackName(get_track_name(&shelf.names, request.track))
        }
        PeerReq::GetTrackData(request) => {
            PeerRes::GetTrackData(get_track_data(&shelf.data, request.track))
        }
        PeerReq::ListSharesByTape(request) => {
            PeerRes::ListSharesByTape(Ok(list_shares_by_tape(&shelf.shares, &request)))
        }
        PeerReq::ListSharesByReader(request) => {
            PeerRes::ListSharesByReader(Ok(list_shares_by_reader(&shelf.shares, &request)))
        }
        PeerReq::PutSlice(_)
        | PeerReq::GetSlice(_)
        | PeerReq::GetTrackByNumber(_)
        | PeerReq::GetTrackProof(_)
        | PeerReq::SyncSlices(_)
        | PeerReq::SyncTrackData(_)
        | PeerReq::Repair(_)
        | PeerReq::Certify(_)
        | PeerReq::Invalidate(_)
        | PeerReq::Vote(_)
        | PeerReq::Challenge(_)
        | PeerReq::GetHealth(_) => {
            let unexpected = ApiError::Other("unexpected request".into());
            PeerRes::GetHealth(Err(unexpected))
        }
    }
}

/// Get the kind of a request, as `Cluster::count` takes it
fn get_kind(request: &PeerReq) -> &'static str {
    match request {
        PeerReq::ListObjects(_) => LIST_OBJECTS,
        PeerReq::ListTracksByTape(_) => LIST_TRACKS,
        PeerReq::GetTrack(_) => GET_TRACK,
        PeerReq::FindTrack(_) => FIND_TRACK,
        PeerReq::FindTrackByName(_) => FIND_TRACK_BY_NAME,
        PeerReq::GetTrackName(_) => GET_TRACK_NAME,
        PeerReq::GetTrackData(_) => GET_TRACK_DATA,
        PeerReq::ListSharesByTape(_) => LIST_SHARES_BY_TAPE,
        PeerReq::ListSharesByReader(_) => LIST_SHARES_BY_READER,
        PeerReq::PutSlice(_)
        | PeerReq::GetSlice(_)
        | PeerReq::GetTrackByNumber(_)
        | PeerReq::GetTrackProof(_)
        | PeerReq::SyncSlices(_)
        | PeerReq::SyncTrackData(_)
        | PeerReq::Repair(_)
        | PeerReq::Certify(_)
        | PeerReq::Invalidate(_)
        | PeerReq::Vote(_)
        | PeerReq::Challenge(_)
        | PeerReq::GetHealth(_) => OTHER,
    }
}

/// List objects as a node does: stored names in order from an inclusive start, folders rolled up, a row limit
fn list_objects(objects: &[ObjectListItem], request: &ListObjectsReq) -> ListObjectsRes {
    let mut sorted: Vec<&ObjectListItem> = objects.iter().collect();
    sorted.sort_by(compare_names);
    let start = request.cursor.as_deref().unwrap_or_default();
    let limit = (request.limit as usize).clamp(1, NODE_LIST_LIMIT);

    let mut page = ListObjectsRes {
        objects: Vec::new(),
        common_prefixes: Vec::new(),
        next_cursor: None,
        is_truncated: false,
    };
    for object in sorted {
        let name = object.name.as_slice();
        if name < start || !name.starts_with(&request.prefix) {
            continue;
        }
        let folder = find_folder(name, request.prefix.len(), request.delimiter.as_deref());
        if folder.is_some() && page.common_prefixes.last() == folder.as_ref() {
            continue;
        }
        if page.objects.len() + page.common_prefixes.len() == limit {
            page.is_truncated = true;
            page.next_cursor = Some(name.to_vec());
            break;
        }

        match folder {
            Some(folder) => page.common_prefixes.push(folder),
            None => page.objects.push(object.clone()),
        }
    }

    page
}

fn compare_names(left: &&ObjectListItem, right: &&ObjectListItem) -> core::cmp::Ordering {
    left.name.cmp(&right.name)
}

/// Find the folder of a name: the name up to its first delimiter past the prefix
fn find_folder(name: &[u8], prefix_length: usize, delimiter: Option<&[u8]>) -> Option<Vec<u8>> {
    let delimiter = delimiter?;
    let rest = &name[prefix_length..];
    for at in 0..rest.len() {
        if rest[at..].starts_with(delimiter) {
            return Some(name[..prefix_length + at + delimiter.len()].to_vec());
        }
    }

    None
}

/// List a tape's tracks in track-number order, after an exclusive cursor
fn list_tracks(tracks: &[CompressedTrack], request: &ListTracksByTapeReq) -> ListTracksByTapeRes {
    let mut sorted = Vec::new();
    for track in tracks {
        let is_after = match request.cursor {
            Some(cursor) => track.track_number > cursor,
            None => true,
        };
        if track.tape == request.tape && is_after {
            sorted.push(*track);
        }
    }
    sorted.sort_by_key(get_track_number);

    let limit = request.limit as usize;
    let next_cursor = match sorted.len() > limit {
        true => Some(sorted[limit - 1].track_number),
        false => None,
    };
    sorted.truncate(limit);

    ListTracksByTapeRes {
        tracks: sorted,
        next_cursor,
    }
}

fn get_track_number(track: &CompressedTrack) -> TrackNumber {
    track.track_number
}

fn get_track(tracks: &[CompressedTrack], address: Address) -> Result<GetTrackRes, ApiError> {
    for track in tracks {
        if track.address() == address {
            return Ok(GetTrackRes { track: *track });
        }
    }

    Err(ApiError::NotFound)
}

/// Find the track with the highest number under a `key_hash` of the `key_kind` asked for
fn find_track(tracks: &[CompressedTrack], request: &FindTrackReq) -> Result<FindTrackRes, ApiError> {
    let mut found: Option<CompressedTrack> = None;
    for track in tracks {
        let is_match = track.tape == request.tape
            && track.key_hash == request.key_hash
            && track.key_kind_enum() == Some(request.key_kind);
        if !is_match {
            continue;
        }
        let is_asked = match (&request.version, found) {
            (FindTrackVersion::Latest, Some(held)) => track.track_number > held.track_number,
            (FindTrackVersion::Latest, None) => true,
            (FindTrackVersion::Number(number), _) => track.track_number == *number,
        };
        if is_asked {
            found = Some(*track);
        }
    }

    match found {
        Some(track) => Ok(FindTrackRes { track }),
        None => Err(ApiError::NotFound),
    }
}

/// Find the track with the highest number that the shelf holds this name for
///
/// The shelf goes by the names it was told, as a node goes by its name
/// index, so a name held for the wrong track is answered with that track.
fn find_track_by_name(
    shelf: &Shelf,
    request: &FindTrackByNameReq,
) -> Result<FindTrackByNameRes, ApiError> {
    let mut found: Option<CompressedTrack> = None;
    for track in &shelf.tracks {
        let is_named = shelf.names.get(&track.address()) == Some(&request.name);
        if track.tape != request.tape || !is_named {
            continue;
        }
        let is_latest = match found {
            Some(held) => track.track_number > held.track_number,
            None => true,
        };
        if is_latest {
            found = Some(*track);
        }
    }

    match found {
        Some(track) => Ok(FindTrackByNameRes { track }),
        None => Err(ApiError::NotFound),
    }
}

fn get_track_name(
    names: &HashMap<Address, Vec<u8>>,
    address: Address,
) -> Result<GetTrackNameRes, ApiError> {
    match names.get(&address) {
        Some(name) => Ok(GetTrackNameRes {
            name: name.clone(),
            content_type: ContentType::Unknown,
        }),
        None => Err(ApiError::NotFound),
    }
}

fn get_track_data(
    held: &HashMap<Address, BlobData>,
    address: Address,
) -> Result<GetTrackDataRes, ApiError> {
    match held.get(&address) {
        Some(data) => Ok(GetTrackDataRes { data: data.clone() }),
        None => Err(ApiError::NotFound),
    }
}

fn list_shares_by_tape(
    shares: &[ShareListItem],
    request: &ListSharesByTapeReq,
) -> ListSharesByTapeRes {
    let shares = shares
        .iter()
        .copied()
        .filter(|item| item.tape == request.tape)
        .collect();
    ListSharesByTapeRes { shares }
}

fn list_shares_by_reader(
    shares: &[ShareListItem],
    request: &ListSharesByReaderReq,
) -> ListSharesByReaderRes {
    let shares = shares
        .iter()
        .copied()
        .filter(|item| item.reader == request.reader)
        .collect();
    ListSharesByReaderRes { shares }
}
