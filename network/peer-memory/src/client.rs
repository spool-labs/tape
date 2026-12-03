use std::sync::Arc;

use async_trait::async_trait;
use tape_protocol::api::{
    Api, ApiError, CertifyReq, CertifyRes, ChallengeReq, ChallengeRes, FindTrackByNameReq,
    FindTrackByNameRes, FindTrackReq, FindTrackRes, GetHealthReq, GetHealthRes, GetSliceReq,
    GetSliceRes, GetSliceWindowReq, GetSliceWindowRes, GetTrackByNumberReq, GetTrackByNumberRes,
    GetTrackDataReq, GetTrackDataRes, GetTrackNameReq, GetTrackNameRes, GetTrackProofReq,
    GetTrackProofRes, GetTrackReq, GetTrackRes, InvalidateReq, InvalidateRes, ListObjectsReq,
    ListObjectsRes, ListSharesByReaderReq, ListSharesByReaderRes, ListSharesByTapeReq,
    ListSharesByTapeRes, ListTracksByTapeReq, ListTracksByTapeRes, PeerReq, PeerRes, PutSliceReq,
    PutSliceRes, RepairReq, RepairRes, SyncSlicesReq, SyncSlicesRes, SyncTrackDataReq,
    SyncTrackDataRes, VoteReq, VoteRes,
};
use tape_crypto::Address;

pub struct MemoryApi {
    handler: Arc<dyn Fn(Address, PeerReq) -> PeerRes + Send + Sync>,
    hangs: Arc<Hangs>,
}

impl MemoryApi {
    pub fn new(handler: impl Fn(Address, PeerReq) -> PeerRes + Send + Sync + 'static) -> Self {
        Self {
            handler: Arc::new(handler),
            hangs: Arc::new(|_, _| false),
        }
    }

    /// Creates a client where every call returns `ApiError::Other("not implemented")`.
    pub fn noop() -> Self {
        Self::new(|_, req| match req {
            PeerReq::PutSlice(_) => PeerRes::PutSlice(Err(not_impl())),
            PeerReq::GetSlice(_) => PeerRes::GetSlice(Err(not_impl())),
            PeerReq::GetTrack(_) => PeerRes::GetTrack(Err(not_impl())),
            PeerReq::GetTrackByNumber(_) => PeerRes::GetTrackByNumber(Err(not_impl())),
            PeerReq::FindTrack(_) => PeerRes::FindTrack(Err(not_impl())),
            PeerReq::FindTrackByName(_) => PeerRes::FindTrackByName(Err(not_impl())),
            PeerReq::ListTracksByTape(_) => PeerRes::ListTracksByTape(Err(not_impl())),
            PeerReq::ListObjects(_) => PeerRes::ListObjects(Err(not_impl())),
            PeerReq::ListSharesByTape(_) => PeerRes::ListSharesByTape(Err(not_impl())),
            PeerReq::ListSharesByReader(_) => PeerRes::ListSharesByReader(Err(not_impl())),
            PeerReq::GetTrackData(_) => PeerRes::GetTrackData(Err(not_impl())),
            PeerReq::GetTrackProof(_) => PeerRes::GetTrackProof(Err(not_impl())),
            PeerReq::GetTrackName(_) => PeerRes::GetTrackName(Err(not_impl())),
            PeerReq::SyncSlices(_) => PeerRes::SyncSlices(Err(not_impl())),
            PeerReq::SyncTrackData(_) => PeerRes::SyncTrackData(Err(not_impl())),
            PeerReq::Repair(_) => PeerRes::Repair(Err(not_impl())),
            PeerReq::Certify(_) => PeerRes::Certify(Err(not_impl())),
            PeerReq::Invalidate(_) => PeerRes::Invalidate(Err(not_impl())),
            PeerReq::Vote(_) => PeerRes::Vote(Err(not_impl())),
            PeerReq::Challenge(_) => PeerRes::Challenge(Err(not_impl())),
            PeerReq::GetHealth(_) => PeerRes::GetHealth(Err(not_impl())),
        })
    }

    /// Make the calls `hangs` picks wait forever, as a peer that never answers
    pub fn hanging(mut self, hangs: impl Fn(Address, &PeerReq) -> bool + Send + Sync + 'static) -> Self {
        self.hangs = Arc::new(hangs);
        self
    }
}

/// Returns true for a call that should never answer
type Hangs = dyn Fn(Address, &PeerReq) -> bool + Send + Sync;

fn not_impl() -> ApiError {
    ApiError::Other("not implemented".into())
}

macro_rules! dispatch {
    ($self:ident, $node:ident, $req:expr, $variant:ident) => {{
        let req = PeerReq::$variant($req);
        if ($self.hangs)($node, &req) {
            std::future::pending::<()>().await;
        }
        let res = ($self.handler)($node, req);
        match res {
            PeerRes::$variant(r) => r,
            _ => Err(ApiError::Other("handler returned wrong variant".into())),
        }
    }};
}

#[async_trait]
impl Api for MemoryApi {
    async fn put_slice(&self, node: Address, req: &PutSliceReq) -> Result<PutSliceRes, ApiError> {
        dispatch!(self, node, PutSliceReq { track: req.track, spool: req.spool, body: req.body.clone() }, PutSlice)
    }

    async fn get_slice(&self, node: Address, req: &GetSliceReq) -> Result<GetSliceRes, ApiError> {
        dispatch!(self, node, GetSliceReq { track: req.track, spool: req.spool }, GetSlice)
    }

    async fn get_slice_window(&self, _node: Address, _req: &GetSliceWindowReq) -> Result<GetSliceWindowRes, ApiError> {
        Err(ApiError::Other("slice windows unsupported in memory api".into()))
    }

    async fn get_track(&self, node: Address, req: &GetTrackReq) -> Result<GetTrackRes, ApiError> {
        dispatch!(self, node, GetTrackReq { track: req.track }, GetTrack)
    }

    async fn get_track_by_number(&self, node: Address, req: &GetTrackByNumberReq) -> Result<GetTrackByNumberRes, ApiError> {
        dispatch!(self, node, GetTrackByNumberReq { tape: req.tape, track_number: req.track_number }, GetTrackByNumber)
    }

    async fn find_track(&self, node: Address, req: &FindTrackReq) -> Result<FindTrackRes, ApiError> {
        dispatch!(self, node, FindTrackReq { tape: req.tape, key_hash: req.key_hash, key_kind: req.key_kind, version: req.version.clone() }, FindTrack)
    }

    async fn find_track_by_name(&self, node: Address, req: &FindTrackByNameReq) -> Result<FindTrackByNameRes, ApiError> {
        dispatch!(self, node, FindTrackByNameReq { tape: req.tape, name: req.name.clone() }, FindTrackByName)
    }

    async fn list_tracks_by_tape(&self, node: Address, req: &ListTracksByTapeReq) -> Result<ListTracksByTapeRes, ApiError> {
        dispatch!(self, node, ListTracksByTapeReq { tape: req.tape, cursor: req.cursor, limit: req.limit }, ListTracksByTape)
    }

    async fn list_objects(
        &self,
        node: Address,
        req: &ListObjectsReq,
    ) -> Result<ListObjectsRes, ApiError> {
        dispatch!(
            self,
            node,
            ListObjectsReq {
                bucket: req.bucket,
                prefix: req.prefix.clone(),
                delimiter: req.delimiter.clone(),
                cursor: req.cursor.clone(),
                limit: req.limit,
            },
            ListObjects
        )
    }

    async fn list_shares_by_tape(
        &self,
        node: Address,
        req: &ListSharesByTapeReq,
    ) -> Result<ListSharesByTapeRes, ApiError> {
        dispatch!(self, node, ListSharesByTapeReq { tape: req.tape }, ListSharesByTape)
    }

    async fn list_shares_by_reader(
        &self,
        node: Address,
        req: &ListSharesByReaderReq,
    ) -> Result<ListSharesByReaderRes, ApiError> {
        dispatch!(
            self,
            node,
            ListSharesByReaderReq { reader: req.reader },
            ListSharesByReader
        )
    }

    async fn get_track_data(&self, node: Address, req: &GetTrackDataReq) -> Result<GetTrackDataRes, ApiError> {
        dispatch!(self, node, GetTrackDataReq { track: req.track }, GetTrackData)
    }

    async fn get_track_proof(&self, node: Address, req: &GetTrackProofReq) -> Result<GetTrackProofRes, ApiError> {
        dispatch!(self, node, GetTrackProofReq { track: req.track }, GetTrackProof)
    }

    async fn get_track_name(&self, node: Address, req: &GetTrackNameReq) -> Result<GetTrackNameRes, ApiError> {
        dispatch!(self, node, GetTrackNameReq { track: req.track }, GetTrackName)
    }

    async fn sync_slices(&self, node: Address, req: &SyncSlicesReq) -> Result<SyncSlicesRes, ApiError> {
        dispatch!(self, node, SyncSlicesReq { spool_index: req.spool_index, live_groups: req.live_groups, tracks: req.tracks.clone(), max_bytes: req.max_bytes }, SyncSlices)
    }

    async fn sync_track_data(&self, node: Address, req: &SyncTrackDataReq) -> Result<SyncTrackDataRes, ApiError> {
        dispatch!(self, node, SyncTrackDataReq { tracks: req.tracks.clone(), max_bytes: req.max_bytes }, SyncTrackData)
    }

    async fn repair(&self, node: Address, req: &RepairReq) -> Result<RepairRes, ApiError> {
        dispatch!(self, node, RepairReq { track: req.track, helper_spool: req.helper_spool, stripes: req.stripes.clone() }, Repair)
    }

    async fn certify(&self, node: Address, req: &CertifyReq) -> Result<CertifyRes, ApiError> {
        dispatch!(self, node, CertifyReq { track: req.track }, Certify)
    }

    async fn vote(&self, node: Address, req: &VoteReq) -> Result<VoteRes, ApiError> {
        dispatch!(
            self,
            node,
            VoteReq {
                signer: req.signer,
                candidate: req.candidate,
                group: req.group,
                signature: req.signature,
            },
            Vote
        )
    }

    async fn challenge(&self, node: Address, req: &ChallengeReq) -> Result<ChallengeRes, ApiError> {
        dispatch!(
            self,
            node,
            ChallengeReq {
                epoch: req.epoch,
                round: req.round,
                proofs: req.proofs.clone(),
            },
            Challenge
        )
    }

    async fn invalidate(&self, node: Address, req: &InvalidateReq) -> Result<InvalidateRes, ApiError> {
        dispatch!(self, node, InvalidateReq { track: req.track, proof: req.proof.clone() }, Invalidate)
    }

    async fn get_health(&self, node: Address, _req: &GetHealthReq) -> Result<GetHealthRes, ApiError> {
        dispatch!(self, node, GetHealthReq, GetHealth)
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::bls::BlsPrivateKey;
    use tape_core::bls::BlsSignature;
    use tape_core::spooler::GroupIndex;
    use tape_core::system::VoteKind;
    use tape_core::types::{ContentType, EpochNumber, RoundNumber, SpoolIndex};
    use tape_crypto::Hash;
    use tape_protocol::api::{ChallengeData, ChallengeProof, VoteCandidate};

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    fn vote_signature(message: &[u8]) -> BlsSignature {
        BlsPrivateKey::from_random().sign(message).unwrap()
    }

    fn candidate(kind: VoteKind) -> VoteCandidate {
        VoteCandidate {
            kind,
            voting_epoch: EpochNumber(11),
            target_epoch: EpochNumber(10),
            hash: Hash::from([0xAB; 32]),
        }
    }

    #[tokio::test]
    async fn noop_returns_error() {
        let client = MemoryApi::noop();
        let res = client.get_health(address(1), &GetHealthReq).await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn custom_handler() {
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::GetHealth(_) => PeerRes::GetHealth(Ok(GetHealthRes {
                ok: node == address(1),
            })),
            PeerReq::Vote(req) => {
                assert_eq!(req.signer, address(9));
                PeerRes::Vote(Ok(VoteRes))
            }
            _ => PeerRes::GetHealth(Err(ApiError::Other("unexpected".into()))),
        });

        let res = client.get_health(address(1), &GetHealthReq).await.unwrap();
        assert!(res.ok);

        let res = client.get_health(address(2), &GetHealthReq).await.unwrap();
        assert!(!res.ok);
    }

    #[tokio::test]
    async fn vote_dispatches_snapshot_candidate() {
        let signature = vote_signature(b"snapshot");
        let expected_candidate = candidate(VoteKind::Snapshot);
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::Vote(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.signer, address(9));
                assert_eq!(req.candidate, expected_candidate);
                assert_eq!(req.group, GroupIndex(4));
                assert_eq!(req.signature, signature);
                PeerRes::Vote(Ok(VoteRes))
            }
            _ => PeerRes::Vote(Err(ApiError::Other("unexpected".into()))),
        });

        client
            .vote(
                address(7),
                &VoteReq {
                    signer: address(9),
                    candidate: expected_candidate,
                    group: GroupIndex(4),
                    signature,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn challenge_dispatches() {
        let proof = ChallengeProof {
            spool: SpoolIndex(64),
            track: address(3),
            data: ChallengeData::Inline(vec![1, 2, 3]),
        };
        let expected = proof.clone();
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::Challenge(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.epoch, EpochNumber(11));
                assert_eq!(req.round, RoundNumber(40));
                assert_eq!(req.proofs, vec![expected.clone()]);
                PeerRes::Challenge(Ok(ChallengeRes))
            }
            _ => PeerRes::Challenge(Err(ApiError::Other("unexpected".into()))),
        });

        client
            .challenge(
                address(7),
                &ChallengeReq {
                    epoch: EpochNumber(11),
                    round: RoundNumber(40),
                    proofs: vec![proof],
                },
            )
            .await
            .unwrap();
    }

    // a lookup by name reaches the handler with the tape and the name bytes
    #[tokio::test]
    async fn find_by_name() {
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::FindTrackByName(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.tape, address(4));
                assert_eq!(req.name, vec![0x00, 0xFF, b'/']);
                PeerRes::FindTrackByName(Err(ApiError::NotFound))
            }
            _ => PeerRes::FindTrackByName(Err(ApiError::Other("unexpected".into()))),
        });
        let request = FindTrackByNameReq {
            tape: address(4),
            name: vec![0x00, 0xFF, b'/'],
        };

        let found = client.find_track_by_name(address(7), &request).await;

        assert!(matches!(found, Err(ApiError::NotFound)));
    }

    // a request for a track's name returns the handler's name and content type
    #[tokio::test]
    async fn track_name() {
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::GetTrackName(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.track, address(9));
                PeerRes::GetTrackName(Ok(GetTrackNameRes {
                    name: b"photos/june.png".to_vec(),
                    content_type: ContentType::ImagePng,
                }))
            }
            _ => PeerRes::GetTrackName(Err(ApiError::Other("unexpected".into()))),
        });

        let named = client
            .get_track_name(address(7), &GetTrackNameReq { track: address(9) })
            .await
            .expect("name");

        assert_eq!(named.name, b"photos/june.png".to_vec());
        assert_eq!(named.content_type, ContentType::ImagePng);
    }

    #[tokio::test]
    async fn vote_dispatches_assignment_candidate() {
        let signature = vote_signature(b"assignment");
        let expected_candidate = candidate(VoteKind::Assignment);
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::Vote(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.signer, address(9));
                assert_eq!(req.candidate, expected_candidate);
                assert_eq!(req.group, GroupIndex(8));
                assert_eq!(req.signature, signature);
                PeerRes::Vote(Ok(VoteRes))
            }
            _ => PeerRes::Vote(Err(ApiError::Other("unexpected".into()))),
        });

        client
            .vote(
                address(7),
                &VoteReq {
                    signer: address(9),
                    candidate: expected_candidate,
                    group: GroupIndex(8),
                    signature,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn list_shares_dispatches() {
        use tape_core::types::TapeNumber;
        use tape_protocol::api::ShareListItem;

        let item = ShareListItem {
            tape: address(2),
            tape_number: TapeNumber(3),
            tape_rewind_count: 1,
            reader: address(4),
            key_hash: Hash::from([0x55; 32]),
            signer: address(6),
            rent_payer: address(8),
            expiry: 1_900_000_000,
        };
        let client = MemoryApi::new(move |node, req| match req {
            PeerReq::ListSharesByTape(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.tape, address(2));
                PeerRes::ListSharesByTape(Ok(ListSharesByTapeRes { shares: vec![item] }))
            }
            PeerReq::ListSharesByReader(req) => {
                assert_eq!(node, address(7));
                assert_eq!(req.reader, address(4));
                PeerRes::ListSharesByReader(Ok(ListSharesByReaderRes { shares: vec![item] }))
            }
            _ => PeerRes::GetHealth(Err(ApiError::Other("unexpected".into()))),
        });

        let by_tape = client
            .list_shares_by_tape(address(7), &ListSharesByTapeReq { tape: address(2) })
            .await
            .expect("list_shares_by_tape");
        assert_eq!(by_tape.shares, vec![item]);

        let by_reader = client
            .list_shares_by_reader(address(7), &ListSharesByReaderReq { reader: address(4) })
            .await
            .expect("list_shares_by_reader");
        assert_eq!(by_reader.shares, vec![item]);
    }
}
