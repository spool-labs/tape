//! Hybrid `Api` transport combining an optional gateway for read/catalog/proof/share
//! queries with direct `HttpApi` connections to storage nodes for writes and node-protocol calls.
//!
//! When a gateway is configured, reads, catalog queries, proofs, share listings, and health
//! route through `gateway` while writes (`put_slice`, `certify`) and node-protocol calls
//! (`get_slice_window`, `invalidate`, `sync_*`, `repair`, `vote`, `challenge`) go directly
//! to storage nodes via `direct`. When `gateway` is `None`, all calls go through `direct`.

use std::sync::Arc;

use async_trait::async_trait;
use tape_crypto::Address;
use tape_protocol::Api;
use tape_protocol::api::*;

use crate::client::HttpApi;
use crate::gateway::GatewayApi;

/// Routes read/catalog/proof/share calls to an optional `GatewayApi` (falling back
/// to `direct` when no gateway is configured) and write/node-protocol calls directly
/// to storage nodes via `HttpApi`.
#[derive(Clone)]
pub struct HybridApi {
    direct: Arc<HttpApi>,
    gateway: Option<GatewayApi>,
}

impl HybridApi {
    /// Wrap a direct `HttpApi` with no gateway (`is_gateway() == false`).
    pub fn direct_only(direct: Arc<HttpApi>) -> Self {
        Self {
            direct,
            gateway: None,
        }
    }

    /// Wrap an existing direct `HttpApi` and optional `GatewayApi`.
    pub fn new(direct: Arc<HttpApi>, gateway: Option<GatewayApi>) -> Self {
        Self { direct, gateway }
    }

    /// Build a `HybridApi` from a direct `HttpApi` and a gateway base URL.
    pub fn from_gateway_url(
        direct: Arc<HttpApi>,
        gateway_url: impl Into<String>,
    ) -> Result<Self, ApiError> {
        let gateway = GatewayApi::new(gateway_url)?;
        Ok(Self {
            direct,
            gateway: Some(gateway),
        })
    }

    /// Return a copy configured to route read/catalog/proof/share calls through `gateway`.
    pub fn with_gateway(&self, gateway: GatewayApi) -> Self {
        Self {
            direct: self.direct.clone(),
            gateway: Some(gateway),
        }
    }

    /// Return a copy configured to route read/catalog/proof/share calls through `gateway_url`.
    pub fn with_gateway_url(&self, gateway_url: impl Into<String>) -> Result<Self, ApiError> {
        Ok(self.with_gateway(GatewayApi::new(gateway_url)?))
    }

    /// Return a copy using a replacement direct `HttpApi` (for example after setting a
    /// local mTLS identity) while preserving any configured gateway client.
    pub fn with_direct(&self, direct: Arc<HttpApi>) -> Self {
        Self {
            direct,
            gateway: self.gateway.clone(),
        }
    }

    /// Access the underlying direct storage-node client.
    pub fn direct(&self) -> &Arc<HttpApi> {
        &self.direct
    }

    /// Access the underlying gateway client, if configured.
    pub fn gateway(&self) -> Option<&GatewayApi> {
        self.gateway.as_ref()
    }
}

#[async_trait]
impl Api for HybridApi {
    fn accepted_bytes(&self) -> u64 {
        self.direct.accepted_bytes()
    }

    fn is_gateway(&self) -> bool {
        self.gateway.is_some()
    }

    async fn put_slice(&self, node: Address, req: &PutSliceReq) -> Result<PutSliceRes, ApiError> {
        self.direct.put_slice(node, req).await
    }

    async fn get_slice(&self, node: Address, req: &GetSliceReq) -> Result<GetSliceRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_slice(node, req).await,
            None => self.direct.get_slice(node, req).await,
        }
    }

    async fn get_slice_window(
        &self,
        node: Address,
        req: &GetSliceWindowReq,
    ) -> Result<GetSliceWindowRes, ApiError> {
        self.direct.get_slice_window(node, req).await
    }

    async fn get_track(&self, node: Address, req: &GetTrackReq) -> Result<GetTrackRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_track(node, req).await,
            None => self.direct.get_track(node, req).await,
        }
    }

    async fn get_track_by_number(
        &self,
        node: Address,
        req: &GetTrackByNumberReq,
    ) -> Result<GetTrackByNumberRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_track_by_number(node, req).await,
            None => self.direct.get_track_by_number(node, req).await,
        }
    }

    async fn find_track(
        &self,
        node: Address,
        req: &FindTrackReq,
    ) -> Result<FindTrackRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.find_track(node, req).await,
            None => self.direct.find_track(node, req).await,
        }
    }

    async fn find_track_by_name(
        &self,
        node: Address,
        req: &FindTrackByNameReq,
    ) -> Result<FindTrackByNameRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.find_track_by_name(node, req).await,
            None => self.direct.find_track_by_name(node, req).await,
        }
    }

    async fn list_tracks_by_tape(
        &self,
        node: Address,
        req: &ListTracksByTapeReq,
    ) -> Result<ListTracksByTapeRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.list_tracks_by_tape(node, req).await,
            None => self.direct.list_tracks_by_tape(node, req).await,
        }
    }

    async fn list_objects(
        &self,
        node: Address,
        req: &ListObjectsReq,
    ) -> Result<ListObjectsRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.list_objects(node, req).await,
            None => self.direct.list_objects(node, req).await,
        }
    }

    async fn list_shares_by_tape(
        &self,
        node: Address,
        req: &ListSharesByTapeReq,
    ) -> Result<ListSharesByTapeRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.list_shares_by_tape(node, req).await,
            None => self.direct.list_shares_by_tape(node, req).await,
        }
    }

    async fn list_shares_by_reader(
        &self,
        node: Address,
        req: &ListSharesByReaderReq,
    ) -> Result<ListSharesByReaderRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.list_shares_by_reader(node, req).await,
            None => self.direct.list_shares_by_reader(node, req).await,
        }
    }

    async fn get_track_data(
        &self,
        node: Address,
        req: &GetTrackDataReq,
    ) -> Result<GetTrackDataRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_track_data(node, req).await,
            None => self.direct.get_track_data(node, req).await,
        }
    }

    async fn get_track_proof(
        &self,
        node: Address,
        req: &GetTrackProofReq,
    ) -> Result<GetTrackProofRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_track_proof(node, req).await,
            None => self.direct.get_track_proof(node, req).await,
        }
    }

    async fn get_track_name(
        &self,
        node: Address,
        req: &GetTrackNameReq,
    ) -> Result<GetTrackNameRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_track_name(node, req).await,
            None => self.direct.get_track_name(node, req).await,
        }
    }

    async fn sync_slices(
        &self,
        node: Address,
        req: &SyncSlicesReq,
    ) -> Result<SyncSlicesRes, ApiError> {
        self.direct.sync_slices(node, req).await
    }

    async fn sync_track_data(
        &self,
        node: Address,
        req: &SyncTrackDataReq,
    ) -> Result<SyncTrackDataRes, ApiError> {
        self.direct.sync_track_data(node, req).await
    }

    async fn repair(&self, node: Address, req: &RepairReq) -> Result<RepairRes, ApiError> {
        self.direct.repair(node, req).await
    }

    async fn certify(&self, node: Address, req: &CertifyReq) -> Result<CertifyRes, ApiError> {
        self.direct.certify(node, req).await
    }

    async fn invalidate(
        &self,
        node: Address,
        req: &InvalidateReq,
    ) -> Result<InvalidateRes, ApiError> {
        self.direct.invalidate(node, req).await
    }

    async fn vote(&self, node: Address, req: &VoteReq) -> Result<VoteRes, ApiError> {
        self.direct.vote(node, req).await
    }

    async fn challenge(
        &self,
        node: Address,
        req: &ChallengeReq,
    ) -> Result<ChallengeRes, ApiError> {
        self.direct.challenge(node, req).await
    }

    async fn get_health(
        &self,
        node: Address,
        req: &GetHealthReq,
    ) -> Result<GetHealthRes, ApiError> {
        match &self.gateway {
            Some(gw) => gw.get_health(node, req).await,
            None => self.direct.get_health(node, req).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::body::Bytes;
    use axum::http::HeaderMap;
    use axum::routing::{get, put};
    use axum::Router;
    use axum_server::tls_rustls::RustlsConfig;
    use rand::thread_rng;
    use tape_core::bls::{BlsPrivateKey, BlsPubkey};
    use tape_core::system::NodePreferences;
    use tape_core::types::coin::TAPE;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::{BasisPoints, EpochDuration, EpochNumber, SpoolIndex, StorageUnits};
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair as EdKeypair;
    use tape_peer_manager::{PeerManager, PeerNode};
    use tape_peer_tls::{build_server_config, install_default_provider};
    use tape_protocol::api::*;
    use tape_protocol::Api;

    use super::HybridApi;
    use crate::HttpApi;

    fn test_preferences() -> NodePreferences {
        NodePreferences {
            network_capacity: StorageUnits::zero(),
            storage_price: TAPE(0),
            committee_size: 0,
            spool_groups: 0,
            burn_fee_bps: BasisPoints(0),
            subsidy_decay_bps: BasisPoints(0),
            epoch_duration: EpochDuration(0),
            access_threshold: TAPE(0),
            spool_size: StorageUnits::zero(),
            max_reservation_epochs: 0,
            challenge_cadence: 0,
        }
    }

    async fn serve_tls(
        tls_keypair: EdKeypair,
        router: Router,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let addr = std_listener.local_addr().unwrap();

        let server_config =
            build_server_config(&tls_keypair, &[IpAddr::V4(Ipv4Addr::LOCALHOST)]).expect("cfg");
        let rustls = RustlsConfig::from_config(server_config);

        let handle = tokio::spawn(async move {
            axum_server::from_tcp_rustls(std_listener, rustls)
                .serve(router.into_make_service())
                .await
                .unwrap();
        });
        (addr, handle)
    }

    // reads route to the gateway (with ReadAuth + x-tape-object-name) while writes route direct to nodes
    #[tokio::test]
    async fn hybrid_routes_reads_to_gateway_and_writes_direct() {
        install_default_provider();
        let mut rng = thread_rng();
        let node_tls = EdKeypair::new(&mut rng);
        let node_tls_pubkey = NetworkTlsPubkey::new(node_tls.pubkey().to_bytes());
        let node_addr = Address::new_unique();
        let track = Address::new_unique();
        let tape = Address::new_unique();

        let receipt = wincode::serialize(&BlsSignResponse {
            signature: BlsPrivateKey::from_random().sign(b"cert").unwrap(),
            node: node_addr,
            epoch: EpochNumber(1),
        })
        .unwrap();

        let direct_puts = Arc::new(AtomicUsize::new(0));
        let direct_certs = Arc::new(AtomicUsize::new(0));
        let direct_gets = Arc::new(AtomicUsize::new(0));
        let direct_router = Router::new()
            .route(
                "/v1/tracks/{track}/slices/{spool}",
                put({
                    let direct_puts = direct_puts.clone();
                    let receipt = receipt.clone();
                    move |_body: Bytes| {
                        let direct_puts = direct_puts.clone();
                        let receipt = receipt.clone();
                        async move {
                            direct_puts.fetch_add(1, Ordering::Relaxed);
                            receipt
                        }
                    }
                })
                .get({
                    let direct_gets = direct_gets.clone();
                    move || {
                        let direct_gets = direct_gets.clone();
                        async move {
                            direct_gets.fetch_add(1, Ordering::Relaxed);
                            b"wrong-route".to_vec()
                        }
                    }
                }),
            )
            .route(
                "/v1/tracks/{track}/sign",
                get({
                    let direct_certs = direct_certs.clone();
                    let receipt = receipt.clone();
                    move || {
                        let direct_certs = direct_certs.clone();
                        let receipt = receipt.clone();
                        async move {
                            direct_certs.fetch_add(1, Ordering::Relaxed);
                            receipt
                        }
                    }
                }),
            );
        let (node_sock, node_handle) = serve_tls(node_tls, direct_router).await;

        let gw_gets = Arc::new(AtomicUsize::new(0));
        let gw_auth = Arc::new(Mutex::new(None::<String>));
        let gw_name = Arc::new(Mutex::new(None::<String>));
        let gw_router = Router::new().route(
            "/v1/tracks/{track}/slices/{spool}",
            get({
                let gw_gets = gw_gets.clone();
                let gw_auth = gw_auth.clone();
                let gw_name = gw_name.clone();
                move |headers: HeaderMap| {
                    let gw_gets = gw_gets.clone();
                    let gw_auth = gw_auth.clone();
                    let gw_name = gw_name.clone();
                    async move {
                        gw_gets.fetch_add(1, Ordering::Relaxed);
                        *gw_auth.lock().unwrap() = headers
                            .get(AUTHORIZATION_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        *gw_name.lock().unwrap() = headers
                            .get(OBJECT_NAME_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        b"gateway-slice".to_vec()
                    }
                }
            }),
        );
        let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let gw_base = format!("http://{}", gw_listener.local_addr().expect("addr"));
        let gw_handle = tokio::spawn(async move { axum::serve(gw_listener, gw_router).await });

        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(PeerNode {
            node: node_addr,
            bls_pubkey: BlsPubkey::new_unique(),
            tls_pubkey: node_tls_pubkey,
            network_address: NetworkAddress::new_ipv4([127, 0, 0, 1], node_sock.port()),
            preferences: test_preferences(),
            stake: TAPE(0),
            name: [0u8; 32],
        });
        let direct = Arc::new(HttpApi::with_default_timeouts(peer_manager));
        let hybrid = HybridApi::from_gateway_url(direct, gw_base).expect("hybrid");

        assert!(hybrid.is_gateway());
        assert!(hybrid.gateway().is_some());

        // Write: put_slice + certify go to direct storage node, and accepted_bytes updates.
        let payload = vec![0xabu8; 128];
        hybrid
            .put_slice(
                node_addr,
                &PutSliceReq {
                    track,
                    spool: SpoolIndex(0),
                    body: Bytes::from(payload.clone()),
                },
            )
            .await
            .expect("put_slice");
        hybrid
            .certify(node_addr, &CertifyReq { track })
            .await
            .expect("certify");

        assert_eq!(hybrid.accepted_bytes(), payload.len() as u64);
        assert_eq!(direct_puts.load(Ordering::Relaxed), 1);
        assert_eq!(direct_certs.load(Ordering::Relaxed), 1);

        // Read: get_slice goes to gateway with Authorization + x-tape-object-name.
        let signer = EdKeypair::new(&mut rng);
        let auth = ReadAuth::issue(&signer, tape, 1_900_000_000);
        let object_name = b"photos/a.jpg".to_vec();
        let slice = with_read_auth(
            Some(auth),
            with_object_name(
                Some(object_name.clone()),
                hybrid.get_slice(node_addr, &GetSliceReq { track, spool: SpoolIndex(0) }),
            ),
        )
        .await
        .expect("get_slice");

        node_handle.abort();
        gw_handle.abort();

        assert_eq!(slice.data.as_ref(), b"gateway-slice");
        assert_eq!(gw_gets.load(Ordering::Relaxed), 1);
        assert_eq!(direct_gets.load(Ordering::Relaxed), 0);
        assert_eq!(
            parse_authorization_header(gw_auth.lock().unwrap().as_deref().unwrap()),
            Ok(Some(auth))
        );
        assert_eq!(
            decode_object_name(gw_name.lock().unwrap().as_deref().unwrap()),
            Ok(object_name)
        );
    }

    // direct-only HybridApi routes both reads and writes to direct storage nodes,
    // reports is_gateway() == false, and supports upgrading via with_gateway_url
    #[tokio::test]
    async fn hybrid_direct_only_routes_all_calls_to_direct() {
        install_default_provider();
        let mut rng = thread_rng();
        let node_tls = EdKeypair::new(&mut rng);
        let node_tls_pubkey = NetworkTlsPubkey::new(node_tls.pubkey().to_bytes());
        let node_addr = Address::new_unique();
        let track = Address::new_unique();

        let receipt = wincode::serialize(&BlsSignResponse {
            signature: BlsPrivateKey::from_random().sign(b"cert").unwrap(),
            node: node_addr,
            epoch: EpochNumber(1),
        })
        .unwrap();

        let direct_puts = Arc::new(AtomicUsize::new(0));
        let direct_gets = Arc::new(AtomicUsize::new(0));
        let direct_health = Arc::new(AtomicUsize::new(0));
        let direct_router = Router::new()
            .route(
                "/v1/tracks/{track}/slices/{spool}",
                put({
                    let direct_puts = direct_puts.clone();
                    let receipt = receipt.clone();
                    move |_body: Bytes| {
                        let direct_puts = direct_puts.clone();
                        let receipt = receipt.clone();
                        async move {
                            direct_puts.fetch_add(1, Ordering::Relaxed);
                            receipt
                        }
                    }
                })
                .get({
                    let direct_gets = direct_gets.clone();
                    move || {
                        let direct_gets = direct_gets.clone();
                        async move {
                            direct_gets.fetch_add(1, Ordering::Relaxed);
                            b"direct-slice".to_vec()
                        }
                    }
                }),
            )
            .route(
                NODE_HEALTH_PATH,
                get({
                    let direct_health = direct_health.clone();
                    move || {
                        let direct_health = direct_health.clone();
                        async move {
                            direct_health.fetch_add(1, Ordering::Relaxed);
                            axum::http::StatusCode::OK
                        }
                    }
                }),
            );
        let (node_sock, node_handle) = serve_tls(node_tls, direct_router).await;

        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(PeerNode {
            node: node_addr,
            bls_pubkey: BlsPubkey::new_unique(),
            tls_pubkey: node_tls_pubkey,
            network_address: NetworkAddress::new_ipv4([127, 0, 0, 1], node_sock.port()),
            preferences: test_preferences(),
            stake: TAPE(0),
            name: [0u8; 32],
        });
        let direct = Arc::new(HttpApi::with_default_timeouts(peer_manager));
        let hybrid = HybridApi::direct_only(direct);

        assert!(!hybrid.is_gateway());
        assert!(hybrid.gateway().is_none());

        let payload = vec![0x55u8; 64];
        hybrid
            .put_slice(
                node_addr,
                &PutSliceReq {
                    track,
                    spool: SpoolIndex(0),
                    body: Bytes::from(payload.clone()),
                },
            )
            .await
            .expect("put_slice");
        let slice = hybrid
            .get_slice(node_addr, &GetSliceReq { track, spool: SpoolIndex(0) })
            .await
            .expect("get_slice");
        let health = hybrid
            .get_health(node_addr, &GetHealthReq)
            .await
            .expect("get_health");

        assert_eq!(slice.data.as_ref(), b"direct-slice");
        assert!(health.ok);
        assert_eq!(hybrid.accepted_bytes(), payload.len() as u64);
        assert_eq!(direct_puts.load(Ordering::Relaxed), 1);
        assert_eq!(direct_gets.load(Ordering::Relaxed), 1);
        assert_eq!(direct_health.load(Ordering::Relaxed), 1);

        let upgraded = hybrid
            .with_gateway_url("http://127.0.0.1:9999")
            .expect("with_gateway_url");
        assert!(upgraded.is_gateway());
        assert_eq!(
            upgraded.gateway().map(|g| g.base_url()),
            Some("http://127.0.0.1:9999")
        );

        node_handle.abort();
    }
}
