//! Request/response types for peer operations.

use bytes::Bytes;
use tape_core::bls::BlsSignature;
use tape_core::prelude::{BlobData, CompressedTrack, EpochNumber, SpoolIndex, TrackNumber};
use tape_core::types::{ContentType, RoundNumber, StorageUnits};
use tape_core::spooler::GroupIndex;
use tape_core::track::types::{CompressedTrackProof, KeyKind};
use tape_crypto::prelude::{Address, Hash};

use crate::api::types::{
    ChallengeProof, InconsistencyProof, ObjectListItem, ShareListItem, StripeSubChunkRequest,
    SyncSliceEntry, SyncTrackDataEntry, VoteCandidate,
};
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::api::ApiError;

/// A slice push, its payload already in wire form so every attempt sends the same bytes
#[derive(Clone, Debug)]
pub struct PutSliceReq {
    pub track: Address,
    pub spool: SpoolIndex,
    pub body: Bytes,
}

/// A stored slice comes back with the certify signature for its track, so the
/// write path does not have to ask the same node again.
#[derive(Clone, Debug)]
pub struct PutSliceRes {
    pub receipt: CertifyRes,
}

#[derive(Clone, Debug)]
pub struct GetSliceReq {
    pub track: Address,
    pub spool: SpoolIndex,
}

#[derive(Clone, Debug)]
pub struct GetSliceRes {
    pub data: Bytes,
}

#[derive(Clone, Debug)]
pub struct GetSliceWindowReq {
    pub track: Address,
    pub spool: SpoolIndex,
    pub offset: StorageUnits,
    pub len: StorageUnits,
}

/// Part of a slice with the sidecar that ties it to the slice root
#[derive(Clone, Debug)]
pub struct GetSliceWindowRes {
    pub sidecar: Vec<Hash>,
    pub data: Bytes,
}

#[derive(Clone, Debug)]
pub struct GetTrackReq {
    pub track: Address,
}

#[derive(Clone, Debug)]
pub struct GetTrackRes {
    pub track: CompressedTrack,
}

#[derive(Clone, Debug)]
pub struct GetTrackByNumberReq {
    pub tape: Address,
    pub track_number: TrackNumber,
}

#[derive(Clone, Debug)]
pub struct GetTrackByNumberRes {
    pub track: CompressedTrack,
}

#[derive(Clone, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
pub enum FindTrackVersion {
    Latest,
    Number(TrackNumber),
}

#[derive(Clone, Debug)]
pub struct FindTrackReq {
    pub tape: Address,
    pub key_hash: Hash,
    pub key_kind: KeyKind,
    pub version: FindTrackVersion,
}

#[derive(Clone, Debug)]
pub struct FindTrackRes {
    pub track: CompressedTrack,
}

#[derive(Clone, Debug)]
pub struct FindTrackByNameReq {
    pub tape: Address,
    pub name: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct FindTrackByNameRes {
    pub track: CompressedTrack,
}

#[derive(Clone, Debug)]
pub struct ListTracksByTapeReq {
    pub tape: Address,
    pub cursor: Option<TrackNumber>,
    pub limit: u32,
}

#[derive(Clone, Debug)]
pub struct ListTracksByTapeRes {
    pub tracks: Vec<CompressedTrack>,
    pub next_cursor: Option<TrackNumber>,
}

#[derive(Clone, Debug)]
pub struct ListObjectsReq {
    pub bucket: Address,
    pub prefix: Vec<u8>,
    pub delimiter: Option<Vec<u8>>,
    pub cursor: Option<Vec<u8>>,
    pub limit: u32,
}

#[derive(Clone, Debug)]
pub struct ListObjectsRes {
    pub objects: Vec<ObjectListItem>,
    pub common_prefixes: Vec<Vec<u8>>,
    pub next_cursor: Option<Vec<u8>>,
    pub is_truncated: bool,
}

#[derive(Clone, Debug)]
pub struct ListSharesByTapeReq {
    pub tape: Address,
}

#[derive(Clone, Debug)]
pub struct ListSharesByTapeRes {
    pub shares: Vec<ShareListItem>,
}

#[derive(Clone, Debug)]
pub struct ListSharesByReaderReq {
    pub reader: Address,
}

#[derive(Clone, Debug)]
pub struct ListSharesByReaderRes {
    pub shares: Vec<ShareListItem>,
}

#[derive(Clone, Debug)]
pub struct GetTrackDataReq {
    pub track: Address,
}

#[derive(Clone, Debug)]
pub struct GetTrackDataRes {
    pub data: BlobData,
}

#[derive(Clone, Debug)]
pub struct GetTrackProofReq {
    pub track: Address,
}

#[derive(Clone, Debug)]
pub struct GetTrackProofRes {
    pub proof: CompressedTrackProof,
}

#[derive(Clone, Debug)]
pub struct GetTrackNameReq {
    pub track: Address,
}

#[derive(Clone, Debug)]
pub struct GetTrackNameRes {
    pub name: Vec<u8>,
    pub content_type: ContentType,
}

#[derive(Clone, Debug)]
pub struct SyncSlicesReq {
    pub spool_index: SpoolIndex,
    pub live_groups: u64,
    pub tracks: Vec<Address>,
    pub max_bytes: StorageUnits,
}

#[derive(Clone, Debug)]
pub struct SyncSlicesRes {
    pub entries: Vec<SyncSliceEntry>,
    pub missing: Vec<Address>,
}

#[derive(Clone, Debug)]
pub struct SyncTrackDataReq {
    pub tracks: Vec<Address>,
    pub max_bytes: StorageUnits,
}

#[derive(Clone, Debug)]
pub struct SyncTrackDataRes {
    pub entries: Vec<SyncTrackDataEntry>,
    pub missing: Vec<Address>,
}

#[derive(Clone, Debug)]
pub struct RepairReq {
    pub track: Address,
    pub helper_spool: SpoolIndex,
    pub stripes: Vec<StripeSubChunkRequest>,
}

#[derive(Clone, Debug)]
pub struct RepairRes {
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct CertifyReq {
    pub track: Address,
}

#[derive(Clone, Debug)]
pub struct CertifyRes {
    pub signature: BlsSignature,
    pub node: Address,
    pub epoch: EpochNumber,
}

#[derive(Clone, Debug)]
pub struct InvalidateReq {
    pub track: Address,
    pub proof: InconsistencyProof,
}

#[derive(Clone, Debug)]
pub struct InvalidateRes {
    pub signature: BlsSignature,
    pub node: Address,
    pub epoch: EpochNumber,
}

#[derive(Clone, Debug)]
pub struct VoteReq {
    pub signer: Address,
    pub candidate: VoteCandidate,
    pub group: GroupIndex,
    pub signature: BlsSignature,
}

#[derive(Clone, Debug)]
pub struct VoteRes;

#[derive(Clone, Debug)]
pub struct ChallengeReq {
    pub epoch: EpochNumber,
    pub round: RoundNumber,
    pub proofs: Vec<ChallengeProof>,
}

#[derive(Clone, Debug)]
pub struct ChallengeRes;

#[derive(Clone, Debug)]
pub struct GetHealthReq;

#[derive(Clone, Debug)]
pub struct GetHealthRes {
    pub ok: bool,
}


pub enum PeerReq {
    PutSlice(PutSliceReq),
    GetSlice(GetSliceReq),
    GetTrack(GetTrackReq),
    GetTrackByNumber(GetTrackByNumberReq),
    FindTrack(FindTrackReq),
    FindTrackByName(FindTrackByNameReq),
    ListTracksByTape(ListTracksByTapeReq),
    ListObjects(ListObjectsReq),
    ListSharesByTape(ListSharesByTapeReq),
    ListSharesByReader(ListSharesByReaderReq),
    GetTrackData(GetTrackDataReq),
    GetTrackProof(GetTrackProofReq),
    GetTrackName(GetTrackNameReq),
    SyncSlices(SyncSlicesReq),
    SyncTrackData(SyncTrackDataReq),
    Repair(RepairReq),
    Certify(CertifyReq),
    Invalidate(InvalidateReq),
    Vote(VoteReq),
    Challenge(ChallengeReq),
    GetHealth(GetHealthReq),
}

pub enum PeerRes {
    PutSlice(Result<PutSliceRes, ApiError>),
    GetSlice(Result<GetSliceRes, ApiError>),
    GetTrack(Result<GetTrackRes, ApiError>),
    GetTrackByNumber(Result<GetTrackByNumberRes, ApiError>),
    FindTrack(Result<FindTrackRes, ApiError>),
    FindTrackByName(Result<FindTrackByNameRes, ApiError>),
    ListTracksByTape(Result<ListTracksByTapeRes, ApiError>),
    ListObjects(Result<ListObjectsRes, ApiError>),
    ListSharesByTape(Result<ListSharesByTapeRes, ApiError>),
    ListSharesByReader(Result<ListSharesByReaderRes, ApiError>),
    GetTrackData(Result<GetTrackDataRes, ApiError>),
    GetTrackProof(Result<GetTrackProofRes, ApiError>),
    GetTrackName(Result<GetTrackNameRes, ApiError>),
    SyncSlices(Result<SyncSlicesRes, ApiError>),
    SyncTrackData(Result<SyncTrackDataRes, ApiError>),
    Repair(Result<RepairRes, ApiError>),
    Certify(Result<CertifyRes, ApiError>),
    Invalidate(Result<InvalidateRes, ApiError>),
    Vote(Result<VoteRes, ApiError>),
    Challenge(Result<ChallengeRes, ApiError>),
    GetHealth(Result<GetHealthRes, ApiError>),
}
