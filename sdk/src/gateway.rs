//! Gateway-backed read client.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use arc_swap::ArcSwap;
use tape_peer_http::GatewayApi;
use tape_peer_manager::PeerManager;
use tape_rpc::Rpc;
use tape_rpc_client::RpcClient;
use tape_crypto::prelude::{Address, Keypair};
use tape_protocol::api::{current_read_auth, with_read_auth, ApiError, ReadAuth};
use tape_protocol::ProtocolState;
use tokio::io::AsyncWrite;

use crate::config::ReadOptions;
use crate::error::TapedriveError;
use crate::metrics::{Metrics, Operation, Phase};
use crate::tapedrive::Tapedrive;

/// Read-only client for gateway-backed reads.
///
/// The inner `GatewayApi` still implements the node `Api` trait for metadata
/// and compatibility, but whole-track and whole-object reads use the gateway's
/// decoded byte endpoints directly.
pub struct Gateway<Blockchain: Rpc> {
    inner: Tapedrive<Blockchain, GatewayApi>,
}

impl<Blockchain: Rpc> Gateway<Blockchain> {
    pub fn inner(&self) -> &Tapedrive<Blockchain, GatewayApi> {
        &self.inner
    }

    pub fn into_inner(self) -> Tapedrive<Blockchain, GatewayApi> {
        self.inner
    }

    pub fn api(&self) -> &GatewayApi {
        self.inner.api.as_ref()
    }

    /// Attach or replace the metrics recorder.
    pub fn with_metrics(mut self, metrics: Arc<dyn Metrics>) -> Self {
        self.inner.metrics = metrics;
        self
    }

    /// Set the default signing identity used to auto-sign `ReadAuth` on private reads.
    pub fn with_identity(mut self, identity: Arc<Keypair>) -> Self {
        self.inner = self.inner.with_identity(identity);
        self
    }

    /// Replace the read concurrency knobs and optional `ReadAuth`.
    pub fn with_read_options(mut self, options: ReadOptions) -> Self {
        self.inner.read_options = options;
        self
    }

    /// Resolve `ReadAuth` for a decoded track/object endpoint that only takes a track address.
    ///
    /// Skips metadata lookups when an outer `ReadAuth` is already in scope, when
    /// `read_options.read_auth` is explicitly configured, or when no client `identity` is set.
    async fn read_auth_for_track_addr(
        &self,
        track: &Address,
    ) -> Result<Option<ReadAuth>, TapedriveError> {
        if current_read_auth().is_some() {
            return Ok(None);
        }
        if let Some(auth) = self.inner.read_options.read_auth {
            return Ok(Some(auth));
        }
        let Some(identity) = self.inner.identity.as_deref() else {
            return Ok(None);
        };
        let record = self.inner.get_track(track).await?;
        Ok(record
            .is_private()
            .then(|| ReadAuth::issue_default(identity, record.tape)))
    }

    /// Read exact decoded bytes for one track through the gateway.
    pub async fn read(&self, track: &Address) -> Result<Vec<u8>, TapedriveError> {
        self.read_track(track).await
    }

    /// Read exact decoded bytes for one track through the gateway.
    pub async fn read_track(&self, track: &Address) -> Result<Vec<u8>, TapedriveError> {
        let auth = self.read_auth_for_track_addr(track).await?;
        with_read_auth(
            auth,
            self.timed_bytes(Operation::ReadTrack, self.inner.api.get_track_bytes(*track)),
        )
        .await
    }

    /// Time a gateway byte fetch, recording the byte count on success.
    async fn timed_bytes<Request>(
        &self,
        operation: Operation,
        request: Request,
    ) -> Result<Vec<u8>, TapedriveError>
    where
        Request: Future<Output = Result<Vec<u8>, ApiError>>,
    {
        let timer = self.inner.timer(operation, Phase::Total);
        let result = request.await.map_err(TapedriveError::from);
        let timer = match &result {
            Ok(bytes) => timer.bytes(bytes.len() as u64),
            Err(_) => timer,
        };
        timer.finish_result(&result);
        result
    }

    /// Read logical object bytes for a representing track through the gateway.
    ///
    /// If the track is a stream manifest, the gateway follows its chunk tracks
    /// and returns the full object.
    pub async fn read_object_by_track(&self, track: &Address) -> Result<Vec<u8>, TapedriveError> {
        let auth = self.read_auth_for_track_addr(track).await?;
        with_read_auth(
            auth,
            self.timed_bytes(Operation::ReadStream, self.inner.api.get_object_bytes(*track)),
        )
        .await
    }

    /// Read a stored stream by its manifest track address through the gateway.
    pub async fn read_bytes(&self, manifest: &Address) -> Result<Vec<u8>, TapedriveError> {
        self.read_object_by_track(manifest).await
    }

    /// Read a byte window of a logical object through the gateway: `len` bytes
    /// starting at `start`. A window whose end runs past the object is
    /// clamped, so the result can be shorter than `len`; a `start` at or past
    /// the object end is an error. A stream manifest decodes only the chunks
    /// the window touches.
    pub async fn read_range(
        &self,
        track: &Address,
        start: u64,
        len: u64,
    ) -> Result<Vec<u8>, TapedriveError> {
        let auth = self.read_auth_for_track_addr(track).await?;
        with_read_auth(
            auth,
            self.timed_bytes(
                Operation::ReadStream,
                self.inner.api.get_object_bytes_range(*track, start, len),
            ),
        )
        .await
    }

    /// Copy logical object bytes for a representing track into a sink as they arrive
    pub async fn read_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        track: &Address,
        writer: &mut Writer,
    ) -> Result<u64, TapedriveError> {
        let auth = self.read_auth_for_track_addr(track).await?;
        let timer = self.inner.timer(Operation::ReadStream, Phase::Total);
        let result = with_read_auth(auth, self.inner.api.copy_object_into(*track, writer))
            .await
            .map_err(TapedriveError::from);
        let timer = match &result {
            Ok(copied) => timer.bytes(*copied),
            Err(_) => timer,
        };
        timer.finish_result(&result);
        result
    }

    /// Copy an object from a bucket by key into a sink as its bytes arrive.
    ///
    /// Because `/bucket/{tape}/{key}` is a single-request fetch with no prior
    /// metadata lookup, setting [`Self::with_identity`] attaches a signed
    /// `ReadAuth` for `bucket` unconditionally (even if the bucket is public).
    /// Track-addressed methods such as [`Self::read_track`] only auto-sign when
    /// `track.is_private()`.
    pub async fn get_object_into<Writer: AsyncWrite + Unpin>(
        &self,
        bucket: &Address,
        name: &str,
        writer: &mut Writer,
    ) -> Result<u64, TapedriveError> {
        let auth = self.inner.effective_read_auth(*bucket);
        let timer = self.inner.timer(Operation::ReadStream, Phase::Total);
        let result = with_read_auth(
            auth,
            self.inner.api.copy_bucket_object_into(*bucket, name, writer),
        )
        .await
        .map_err(TapedriveError::from);
        let timer = match &result {
            Ok(copied) => timer.bytes(*copied),
            Err(_) => timer,
        };
        timer.finish_result(&result);
        result
    }

    /// Read a named object from a bucket through the gateway.
    ///
    /// Because `/bucket/{tape}/{key}` is a single-request fetch with no prior
    /// metadata lookup, setting [`Self::with_identity`] attaches a signed
    /// `ReadAuth` for `bucket` unconditionally (even if the bucket is public).
    /// Track-addressed methods such as [`Self::read_track`] only auto-sign when
    /// `track.is_private()`.
    pub async fn get_object(&self, bucket: &Address, name: &str) -> Result<Vec<u8>, TapedriveError> {
        let auth = self.inner.effective_read_auth(*bucket);
        with_read_auth(
            auth,
            self.timed_bytes(
                Operation::ReadStream,
                self.inner.api.get_bucket_object_bytes(*bucket, name),
            ),
        )
        .await
    }
}

impl<Blockchain: Rpc> Deref for Gateway<Blockchain> {
    type Target = Tapedrive<Blockchain, GatewayApi>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<Blockchain: Rpc> DerefMut for Gateway<Blockchain> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// Read-only constructor using a public gateway endpoint.
impl<Blockchain: Rpc> Tapedrive<Blockchain, GatewayApi> {
    /// Create a read-only gateway client that uses decoded gateway endpoints
    /// for whole-track and whole-object reads.
    pub fn new_gateway_read_only(
        rpc: Blockchain,
        gateway_url: impl Into<String>,
    ) -> Result<Gateway<Blockchain>, TapedriveError> {
        let rpc_client = Arc::new(RpcClient::from_rpc(rpc));
        let peer_manager = Arc::new(PeerManager::new());
        let api = Arc::new(GatewayApi::new(gateway_url)?);
        Ok(Gateway {
            inner: Self::from_parts(
                ArcSwap::from_pointee(ProtocolState::default()),
                peer_manager,
                api,
                rpc_client,
                None,
            ),
        })
    }

    /// Set the default signing identity used to auto-sign `ReadAuth` on private reads.
    pub fn with_identity(mut self, identity: Arc<Keypair>) -> Self {
        self.identity = Some(identity);
        self
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::routing::{get, post};
    use bytemuck::Zeroable;
    use rpc_litesvm::LiteSvmRpc;
    use tape_core::track::types::{CompressedTrack, KeyKind};
    use tape_crypto::hash::hash;
    use tape_crypto::prelude::Address;
    use tape_protocol::api::{FindTrackVersion, TAPE_TRACK_FIND_PATH, TrackResponse};

    use crate::bootstrap::HEDGE_DELAY;
    use crate::tapedrive::Tapedrive;

    /// Serve find-track and bucket reads slower than the hedge delay, counting every request
    async fn slow_gateway(requests: Arc<AtomicUsize>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let (finds, reads) = (requests.clone(), requests);
        let router = Router::new()
            .route(
                TAPE_TRACK_FIND_PATH,
                post(move || async move {
                    finds.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(HEDGE_DELAY * 3).await;
                    let response = TrackResponse { track: CompressedTrack::zeroed().pack() };
                    wincode::serialize(&response).expect("encode track")
                }),
            )
            .route(
                "/bucket/{tape}/{*key}",
                get(move || async move {
                    reads.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(HEDGE_DELAY * 3).await;
                    b"object bytes".to_vec()
                }),
            );
        tokio::spawn(async move { axum::serve(listener, router).await });
        base
    }

    // a slow gateway still gets one request per lookup
    #[tokio::test]
    async fn one_request_lookup() {
        let requests = Arc::new(AtomicUsize::new(0));
        let base = slow_gateway(requests.clone()).await;
        let gateway = Tapedrive::new_gateway_read_only(LiteSvmRpc::new(), base).expect("client");

        let found = gateway
            .find_track(&Address::new_unique(), hash(b"name"), KeyKind::Name, FindTrackVersion::Latest)
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(found.is_ok());
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    // a read by bucket and key through a gateway is one request
    #[tokio::test]
    async fn one_request_object() {
        let requests = Arc::new(AtomicUsize::new(0));
        let base = slow_gateway(requests.clone()).await;
        let gateway = Tapedrive::new_gateway_read_only(LiteSvmRpc::new(), base).expect("client");

        let read = gateway.get_object(&Address::new_unique(), "photos/june.png").await;

        assert_eq!(read.expect("read"), b"object bytes");
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn gateway_constructor_builds_read_client() {
        let client =
            Tapedrive::new_gateway_read_only(LiteSvmRpc::new(), "http://127.0.0.1:8080///")
                .unwrap();

        assert_eq!(client.api.base_url(), "http://127.0.0.1:8080");
        assert!(client.payer.is_none());
        assert!(client.identity.is_none());
    }

    // Gateway::with_identity and ReadOptions::read_auth stamp Authorization: Tapedrive <ReadAuth>
    // on decoded endpoints and on Deref private object reads (without x-tape-object-name for owner KeyKind::Name reads)
    #[tokio::test]
    async fn gateway_private_reads_stamp_read_auth_and_object_name() {
        use std::sync::Mutex;

        use axum::http::HeaderMap;
        use tape_api::program::tapedrive::TrackAddress;
        use tape_api::state::Tape;
        use tape_core::types::unix_now;
        use tape_core::track::data::BlobData;
        use tape_core::track::types::{TrackFlags, TrackState, ValueKind};
        use tape_core::types::{ContentType, StorageUnits, TapeNumber, TrackNumber};
        use tape_crypto::ed25519::Keypair;
        use tape_privacy::encrypt::object::encrypt_object;
        use tape_protocol::api::{
            decode_object_name, parse_authorization_header, ReadAuth, TrackDataResponse,
            AUTHORIZATION_HEADER, OBJECT_NAME_HEADER, TAPE_TRACK_FIND_BY_NAME_PATH,
        };

        use crate::config::ReadOptions;
        use crate::keys::operator::TapeOperator;
        use crate::keys::tape_key::TapeKey;

        let cassette = TapeKey::generate();
        let tape_addr = cassette.address();
        let read_key = cassette
            .derive_read_key(&Tape::zeroed())
            .expect("derive")
            .expect("read key");
        let plain_name = b"photos/a.txt";
        let plain_body = b"secret gateway payload";
        let encrypted =
            encrypt_object(&read_key, plain_name, ContentType::TextPlain, plain_body)
                .expect("encrypt");
        let track = CompressedTrack {
            tape: tape_addr,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(0),
            size: StorageUnits::from_bytes(encrypted.data.len() as u64),
            group: tape_core::spooler::VirtualGroup(0),
            key_hash: hash(encrypted.name.as_bytes()),
            value_hash: hash(&encrypted.data),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::PRIVATE as u8,
            reserved: [0; 4],
        };
        let track_addr = track.address();

        let captured_auth: Arc<Mutex<Vec<Option<ReadAuth>>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_names: Arc<Mutex<Vec<Option<Vec<u8>>>>> = Arc::new(Mutex::new(Vec::new()));
        let auth_bucket = captured_auth.clone();
        let auth_track_bytes = captured_auth.clone();
        let auth_data = captured_auth.clone();
        let names_data = captured_names.clone();
        let data_bytes = encrypted.data.clone();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let router = Router::new()
            .route(
                "/bucket/{tape}/{*key}",
                get(move |headers: HeaderMap| {
                    let captured = auth_bucket.clone();
                    async move {
                        let parsed = headers
                            .get(AUTHORIZATION_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| parse_authorization_header(s).ok().flatten());
                        captured.lock().unwrap().push(parsed);
                        b"ciphertext".to_vec()
                    }
                }),
            )
            .route(
                "/v1/tracks/{id}",
                get(move || async move {
                    let response = TrackResponse { track: track.pack() };
                    wincode::serialize(&response).expect("encode track")
                }),
            )
            .route(
                "/track/{id}",
                get(move |headers: HeaderMap| {
                    let captured = auth_track_bytes.clone();
                    async move {
                        let parsed = headers
                            .get(AUTHORIZATION_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| parse_authorization_header(s).ok().flatten());
                        captured.lock().unwrap().push(parsed);
                        b"track bytes".to_vec()
                    }
                }),
            )
            .route(
                TAPE_TRACK_FIND_BY_NAME_PATH,
                post(move || async move {
                    let response = TrackResponse { track: track.pack() };
                    wincode::serialize(&response).expect("encode track")
                }),
            )
            .route(
                "/v1/tracks/{id}/data",
                get(move |headers: HeaderMap| {
                    let captured_a = auth_data.clone();
                    let captured_n = names_data.clone();
                    let data = data_bytes.clone();
                    async move {
                        let parsed = headers
                            .get(AUTHORIZATION_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| parse_authorization_header(s).ok().flatten());
                        let obj_name = headers
                            .get(OBJECT_NAME_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| decode_object_name(s).ok());
                        captured_a.lock().unwrap().push(parsed);
                        captured_n.lock().unwrap().push(obj_name);
                        let resp = TrackDataResponse {
                            data: BlobData::Inline(data),
                        };
                        wincode::serialize(&resp).expect("encode data")
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, router).await });

        let reader = Arc::new(Keypair::new(&mut rand::thread_rng()));
        let state = {
            use tape_api::state::{Epoch, Group, System};
            use tape_core::encoding::TAPENET_PROFILE;
            use tape_core::spooler::GroupIndex;
            use tape_core::thresholds::TrustModel;
            use tape_core::types::EpochNumber;
            use tape_protocol::{EpochBundle, ProtocolState};
            let system = System {
                profile: TAPENET_PROFILE.into(),
                trust_model: TrustModel::Permissionless.into(),
                ..System::zeroed()
            };
            let epoch = Epoch {
                id: EpochNumber(1),
                total_groups: 1,
                ..Epoch::zeroed()
            };
            let group = Group {
                id: GroupIndex(0),
                epoch: EpochNumber(1),
                ..Group::zeroed()
            };
            ProtocolState::new(system, EpochBundle::new(epoch, vec![group]))
        };
        let gateway = Tapedrive::new_gateway_read_only(LiteSvmRpc::new(), base.clone())
            .expect("gateway")
            .with_identity(reader.clone());
        gateway.store_state(state);

        // 1. Decoded bucket read auto-signs ReadAuth for bucket
        let raw = gateway.get_object(&tape_addr, &encrypted.name).await.expect("get_object");
        assert_eq!(raw, b"ciphertext");

        // 2. Decoded track read resolves tape via get_track and auto-signs ReadAuth
        let track_raw = gateway.read_track(&track_addr).await.expect("read_track");
        assert_eq!(track_raw, b"track bytes");

        // 3. Deref get_private_object_into stamps ReadAuth (and omits x-tape-object-name for owner KeyKind::Name reads)
        let mut out = Vec::new();
        gateway
            .get_private_object_into(&read_key, plain_name, &mut out)
            .await
            .expect("get_private_object_into");
        assert_eq!(out, plain_body);

        {
            let auths = captured_auth.lock().unwrap();
            assert_eq!(auths.len(), 3);
            for auth in auths.iter() {
                let auth = auth.expect("ReadAuth stamped");
                assert_eq!(auth.signer, reader.pubkey().address());
                assert!(auth.verify(tape_addr, unix_now()).is_ok());
            }
            let names = captured_names.lock().unwrap();
            assert_eq!(names.as_slice(), &[None]);
        }

        // 4. Explicit ReadOptions::read_auth works without identity
        captured_auth.lock().unwrap().clear();
        let explicit_kp = Keypair::new(&mut rand::thread_rng());
        let explicit_auth = ReadAuth::issue_default(&explicit_kp, tape_addr);
        let explicit_gw = Tapedrive::new_gateway_read_only(LiteSvmRpc::new(), base)
            .expect("gateway")
            .with_read_options(ReadOptions {
                read_auth: Some(explicit_auth),
                ..Default::default()
            });
        explicit_gw.read_track(&track_addr).await.expect("explicit read_track");
        assert_eq!(
            captured_auth.lock().unwrap().as_slice(),
            &[Some(explicit_auth)]
        );
    }
}
