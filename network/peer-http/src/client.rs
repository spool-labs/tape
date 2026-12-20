use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tape_peer_manager::{PeerManager, PeerNode};
use tape_core::track::types::{CompressedTrack, CompressedTrackProof};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_protocol::api::*;
use tape_crypto::Address;
use tape_crypto::ed25519::Keypair;

use crate::builder::HttpApiBuilder;
use crate::http_util::{
    check_status, map_reqwest, stamp_private_read_headers, stamp_request_id,
};
use crate::metrics::ApiMetrics;
use crate::body::{
    get_object_list_limit, get_track_list_limit, read_body, read_slice_body,
    touched_body, BLOCK_ANSWER_LIMIT, SHARE_LIST_ANSWER_LIMIT, SLICE_ANSWER_LIMIT,
    SMALL_ANSWER_LIMIT, SYNC_ANSWER_LIMIT,
};
use crate::watch::{Watch, current_slice_watch, paced_body, silence};

/// Per-request timeout for a challenge round's proofs.
const CHALLENGE_TIMEOUT: Duration = Duration::from_secs(3);

/// Connections a peer's slice bodies spread over; one h2 client holds one socket.
const SLICE_CONNECTIONS: usize = 8;

/// A push or a sync goes quiet before this unless it trickles for a day, so it only stops a stuck one
pub const TRANSFER_CEILING: Duration = Duration::from_secs(24 * 60 * 60);

/// A push, a sync or a recovery fetch gives up once its body moves no byte for this long
pub const TRANSFER_IDLE: Duration = Duration::from_secs(30);

/// Receive windows wide enough for a whole slice body in one round trip.
const H2_STREAM_WINDOW: u32 = 16 * 1024 * 1024;
const H2_CONNECTION_WINDOW: u32 = 64 * 1024 * 1024;

/// TCP keepalive idle time so dead sockets are detected even on quiet links.
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);

/// HTTP/2 PING cadence and ACK deadline; `while_idle` ensures restarted peers
/// are detected and recycled before the next request lands on a dead socket.
const H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const H2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// The clients pinned to one peer's TLS public key. Cached on the `HttpApi` and
/// invalidated when PeerManager observes a change to the peer's on-chain
/// `network_tls` field.
#[derive(Clone)]
pub struct PinnedPeerClient {
    pub ring: Arc<Vec<reqwest::Client>>,
    pub cursor: Arc<AtomicUsize>,
    pub in_flight: Arc<Vec<AtomicUsize>>,
    pub tls_pubkey: NetworkTlsPubkey,
    pub network_address: NetworkAddress,
}

/// Keeps a ring connection counted busy until the slice push on it ends
pub struct SlotLease {
    in_flight: Arc<Vec<AtomicUsize>>,
    slot: usize,
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        self.in_flight[self.slot].fetch_sub(1, Ordering::Relaxed);
    }
}

impl PinnedPeerClient {
    /// The connection every call outside a slice body speaks over.
    pub fn first(&self) -> reqwest::Client {
        self.ring[0].clone()
    }

    /// The next connection in the ring, for one slice body.
    pub fn next(&self) -> reqwest::Client {
        let step = self.cursor.fetch_add(1, Ordering::Relaxed);
        self.ring[step % self.ring.len()].clone()
    }

    /// The first idle connection for one slice push, so a later slot opens only when the earlier ones are busy
    pub fn lease(&self) -> (reqwest::Client, SlotLease) {
        let mut chosen = 0;
        let mut least = usize::MAX;
        for (slot, count) in self.in_flight.iter().enumerate() {
            let busy = count.load(Ordering::Relaxed);
            if busy < least {
                chosen = slot;
                least = busy;
            }
            if busy == 0 {
                break;
            }
        }
        self.in_flight[chosen].fetch_add(1, Ordering::Relaxed);
        let lease = SlotLease {
            in_flight: self.in_flight.clone(),
            slot: chosen,
        };
        (self.ring[chosen].clone(), lease)
    }
}

/// One completed peer call that moved payload bytes.
#[derive(Clone, Copy, Debug)]
pub struct PeerTransfer {
    /// The remote node.
    pub node: Address,
    /// Which api call moved the bytes.
    pub op: &'static str,
    /// True when this node sent the bytes, false when it received them.
    pub sent: bool,
    /// Payload bytes moved.
    pub bytes: u64,
}

/// Callback receiving every byte-moving peer call, for live traffic feeds.
pub type TransferSink = Arc<dyn Fn(PeerTransfer) + Send + Sync>;

pub struct HttpApi {
    pub peer_manager: Arc<PeerManager>,
    pub clients: Arc<DashMap<Address, PinnedPeerClient>>,
    pub metrics: Option<Arc<ApiMetrics>>,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub transfer_idle: Duration,
    pub accepted_bytes: Arc<AtomicU64>,
    pub get_slice_timeout: Duration,
    pub local_identity: Option<Arc<Keypair>>,
    pub transfer_sink: Option<TransferSink>,
}

impl HttpApi {
    /// Build an HttpApi with default timeouts. Equivalent to
    /// `HttpApiBuilder::new().build(peer_manager)` and cannot fail in practice
    /// since the builder installs the rustls crypto provider once.
    pub fn with_default_timeouts(peer_manager: Arc<PeerManager>) -> Self {
        HttpApiBuilder::new()
            .build(peer_manager)
            .expect("default peer HTTP client config should build")
    }

    /// Return a copy of this client presenting `identity` over mTLS, with a fresh
    /// pinned connection pool and shared peer manager, metrics, and counters.
    pub fn with_local_identity(&self, identity: Arc<Keypair>) -> Self {
        tape_peer_tls::install_default_provider();
        Self {
            peer_manager: self.peer_manager.clone(),
            clients: Arc::new(DashMap::new()),
            metrics: self.metrics.clone(),
            connect_timeout: self.connect_timeout,
            request_timeout: self.request_timeout,
            transfer_idle: self.transfer_idle,
            accepted_bytes: self.accepted_bytes.clone(),
            get_slice_timeout: self.get_slice_timeout,
            local_identity: Some(identity),
            transfer_sink: self.transfer_sink.clone(),
        }
    }

    /// Get-or-build a pinned HTTPS client for the given peer. Rebuilds when the
    /// cached entry's TLS pubkey or network address differ from the current
    /// PeerNode snapshot (which is how we handle peer key rotations).
    fn client_for(&self, peer: &PeerNode) -> Result<(PinnedPeerClient, String), ApiError> {
        let url = https_base_url(peer.network_address)?;
        // Callers racing on a new peer share one ring, and so its connections.
        let pinned = match self.clients.entry(peer.node) {
            Entry::Occupied(entry)
                if entry.get().tls_pubkey == peer.tls_pubkey
                    && entry.get().network_address == peer.network_address =>
            {
                entry.get().clone()
            }
            Entry::Occupied(mut entry) => {
                let pinned = self.build_ring(peer)?;
                entry.insert(pinned.clone());
                pinned
            }
            Entry::Vacant(entry) => entry.insert(self.build_ring(peer)?).clone(),
        };
        Ok((pinned, url))
    }

    fn build_ring(&self, peer: &PeerNode) -> Result<PinnedPeerClient, ApiError> {
        let mut ring = Vec::with_capacity(SLICE_CONNECTIONS);
        let mut in_flight = Vec::with_capacity(SLICE_CONNECTIONS);
        for _ in 0..SLICE_CONNECTIONS {
            ring.push(self.build_pinned_client(peer.tls_pubkey)?);
            in_flight.push(AtomicUsize::new(0));
        }
        Ok(PinnedPeerClient {
            ring: Arc::new(ring),
            cursor: Arc::new(AtomicUsize::new(0)),
            in_flight: Arc::new(in_flight),
            tls_pubkey: peer.tls_pubkey,
            network_address: peer.network_address,
        })
    }

    fn build_pinned_client(&self, tls_pubkey: NetworkTlsPubkey) -> Result<reqwest::Client, ApiError> {
        let builder = reqwest::Client::builder()
            .connect_timeout(self.connect_timeout)
            .timeout(self.request_timeout)
            .tcp_keepalive(TCP_KEEPALIVE)
            .http2_keep_alive_interval(H2_KEEPALIVE_INTERVAL)
            .http2_keep_alive_timeout(H2_KEEPALIVE_TIMEOUT)
            .http2_keep_alive_while_idle(true)
            .http2_initial_stream_window_size(H2_STREAM_WINDOW)
            .http2_initial_connection_window_size(H2_CONNECTION_WINDOW);
        let builder = match &self.local_identity {
            Some(identity) => {
                tape_peer_tls::apply_pinned_tls_with_identity(builder, tls_pubkey, identity.as_ref())
                    .map_err(|e| ApiError::Other(format!("tls build: {e}")))?
            }
            None => tape_peer_tls::apply_pinned_tls(builder, tls_pubkey)
                .map_err(|e| ApiError::Other(format!("tls build: {e}")))?,
        };
        builder
            .build()
            .map_err(|e| ApiError::Other(format!("client build: {e}")))
    }

    fn resolve(&self, node: Address) -> Result<(reqwest::Client, String), ApiError> {
        let peer = self.resolve_peer(node)?;
        let (pinned, url) = self.client_for(&peer)?;
        Ok((pinned.first(), url))
    }

    /// A peer's first idle connection, for one slice push.
    fn lease_slice(&self, node: Address) -> Result<(reqwest::Client, SlotLease, String), ApiError> {
        let peer = self.resolve_peer(node)?;
        let (pinned, url) = self.client_for(&peer)?;
        let (client, lease) = pinned.lease();
        Ok((client, lease, url))
    }

    /// A peer's next connection, for one slice body in either direction.
    fn resolve_slice(&self, node: Address) -> Result<(reqwest::Client, String), ApiError> {
        let peer = self.resolve_peer(node)?;
        let (pinned, url) = self.client_for(&peer)?;
        Ok((pinned.next(), url))
    }

    fn resolve_peer(&self, node: Address) -> Result<PeerNode, ApiError> {
        self.peer_manager
            .get(node)
            .ok_or(ApiError::NodeUnresolved(node))
    }

    fn record(&self, node: Address, op: &'static str, resp: &reqwest::Response, start: Instant, bytes_sent: u64) {
        if let Some(m) = &self.metrics {
            let duration = start.elapsed().as_secs_f64();
            let status = resp.status().as_u16().to_string();
            m.record_request(op, &status, duration);
            if bytes_sent > 0 {
                m.record_bytes_sent(op, bytes_sent);
            }
        }
        if bytes_sent > 0 && resp.status().is_success() {
            if let Some(sink) = &self.transfer_sink {
                sink(PeerTransfer { node, op, sent: true, bytes: bytes_sent });
            }
        }
    }

    fn record_rx(&self, node: Address, op: &'static str, bytes: u64) {
        if let Some(m) = &self.metrics {
            m.record_bytes_received(op, bytes);
        }
        if bytes > 0 {
            if let Some(sink) = &self.transfer_sink {
                sink(PeerTransfer { node, op, sent: false, bytes });
            }
        }
    }
}

fn https_base_url(addr: NetworkAddress) -> Result<String, ApiError> {
    let authority = addr
        .authority()
        .map_err(|e| ApiError::ConnectionFailed(e.to_string()))?;
    Ok(format!("https://{authority}"))
}

#[async_trait]
impl Api for HttpApi {
    fn accepted_bytes(&self) -> u64 {
        self.accepted_bytes.load(Ordering::Relaxed)
    }

    async fn put_slice(&self, node: Address, req: &PutSliceReq) -> Result<PutSliceRes, ApiError> {
        let (client, _lease, base) = self.lease_slice(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", slice_url(&track_id, req.spool));
        let bytes_sent = req.body.len() as u64;
        let watch = Watch::new();
        let body = paced_body(req.body.clone(), watch.clone(), current_slice_watch());
        let start = Instant::now();
        // A slow link moves the push along slowly, so only a push that goes quiet gives up
        let exchange = async {
            let resp = stamp_request_id(
                client
                    .put(&url)
                    .timeout(TRANSFER_CEILING)
                    .header("content-type", BINARY_CONTENT)
                    .header("content-length", bytes_sent)
                    .body(body),
            )
            .send()
            .await
            .map_err(map_reqwest)?;
            watch.touch();
            self.record(node, "put_slice", &resp, start, bytes_sent);
            let resp = check_status(resp).await?;
            let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
            self.accepted_bytes.fetch_add(bytes_sent, Ordering::Relaxed);
            Ok::<_, ApiError>(bytes)
        };
        let bytes = tokio::select! {
            bytes = exchange => bytes?,
            () = silence(&watch, self.transfer_idle) => return Err(ApiError::Timeout),
        };
        self.record_rx(node, "put_slice", bytes.len() as u64);

        Ok(PutSliceRes)
    }

    async fn get_slice(&self, node: Address, req: &GetSliceReq) -> Result<GetSliceRes, ApiError> {
        let (client, base) = self.resolve_slice(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", slice_url(&track_id, req.spool));

        let watch = Watch::new();
        let slice_watch = current_slice_watch();
        let start = Instant::now();
        // A slow holder keeps touching the watch as chunks arrive; a stalled or
        // half-open socket gives up once `transfer_idle` elapses without progress.
        let exchange = async {
            let resp = stamp_private_read_headers(client.get(&url).timeout(self.get_slice_timeout))
                .send()
                .await
                .map_err(map_reqwest)?;
            watch.touch();
            self.record(node, "get_slice", &resp, start, 0);
            let resp = check_status(resp).await?;
            read_slice_body(resp, SLICE_ANSWER_LIMIT, &watch, slice_watch.as_ref()).await
        };
        let bytes = tokio::select! {
            bytes = exchange => bytes?,
            () = silence(&watch, self.transfer_idle) => return Err(ApiError::Timeout),
        };
        self.record_rx(node, "get_slice", bytes.len() as u64);
        Ok(GetSliceRes { data: bytes })
    }

    async fn get_slice_window(
        &self,
        node: Address,
        req: &GetSliceWindowReq,
    ) -> Result<GetSliceWindowRes, ApiError> {
        let (client, base) = self.resolve_slice(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", slice_window_url(&track_id, req.spool, req.offset, req.len));

        let watch = Watch::new();
        let start = Instant::now();
        let exchange = async {
            let resp = stamp_private_read_headers(client.get(&url).timeout(self.get_slice_timeout))
                .send()
                .await
                .map_err(map_reqwest)?;
            watch.touch();
            self.record(node, "get_slice_window", &resp, start, 0);
            let resp = check_status(resp).await?;
            touched_body(resp, SLICE_ANSWER_LIMIT, &watch).await
        };
        let bytes = tokio::select! {
            bytes = exchange => bytes?,
            () = silence(&watch, self.transfer_idle) => return Err(ApiError::Timeout),
        };
        self.record_rx(node, "get_slice_window", bytes.len() as u64);
        let (sidecar, data) = decode_slice_window(bytes)?;
        Ok(GetSliceWindowRes { sidecar, data })
    }

    async fn get_track(&self, node: Address, req: &GetTrackReq) -> Result<GetTrackRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", track_url(&track_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_track", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_track", bytes.len() as u64);
        let wire: TrackResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn get_track_by_number(
        &self,
        node: Address,
        req: &GetTrackByNumberReq,
    ) -> Result<GetTrackByNumberRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.tape.to_string();
        let url = format!("{base}{}", tape_track_url(&tape_id, req.track_number));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_track_by_number", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_track_by_number", bytes.len() as u64);
        let wire: TrackResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetTrackByNumberRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn find_track(&self, node: Address, req: &FindTrackReq) -> Result<FindTrackRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.tape.to_string();
        let url = format!("{base}{}", find_track_url(&tape_id));
        let wire_req = FindTrackRequest {
            key_hash: req.key_hash,
            key_kind: req.key_kind.into(),
            version: req.version.clone(),
        };
        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "find_track", &resp, start, bytes_sent);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "find_track", bytes.len() as u64);
        let wire: TrackResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(FindTrackRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn find_track_by_name(
        &self,
        node: Address,
        req: &FindTrackByNameReq,
    ) -> Result<FindTrackByNameRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.tape.to_string();
        let url = format!("{base}{}", find_track_by_name_url(&tape_id));
        let wire_req = FindTrackByNameRequest {
            name: req.name.clone(),
        };
        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "find_track_by_name", &resp, start, bytes_sent);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "find_track_by_name", bytes.len() as u64);
        let wire: TrackResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(FindTrackByNameRes {
            track: CompressedTrack::unpack(wire.track),
        })
    }

    async fn list_tracks_by_tape(
        &self,
        node: Address,
        req: &ListTracksByTapeReq,
    ) -> Result<ListTracksByTapeRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.tape.to_string();
        let url = format!("{base}{}", list_tracks_by_tape_url(&tape_id));
        let wire_req = ListTracksByTapeRequest {
            cursor: req.cursor,
            limit: req.limit,
        };
        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "list_tracks_by_tape", &resp, start, bytes_sent);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, get_track_list_limit(req.limit)).await?;
        self.record_rx(node, "list_tracks_by_tape", bytes.len() as u64);
        let wire: ListTracksByTapeResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(ListTracksByTapeRes {
            tracks: wire
                .tracks
                .into_iter()
                .map(CompressedTrack::unpack)
                .collect(),
            next_cursor: wire.next_cursor,
        })
    }

    async fn list_objects(
        &self,
        node: Address,
        req: &ListObjectsReq,
    ) -> Result<ListObjectsRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.bucket.to_string();
        let url = format!("{base}{}", list_objects_url(&tape_id));
        let wire_req = ListObjectsRequest {
            prefix: req.prefix.clone(),
            delimiter: req.delimiter.clone(),
            cursor: req.cursor.clone(),
            limit: req.limit,
        };
        let body = wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "list_objects", &resp, start, bytes_sent);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, get_object_list_limit(req.limit)).await?;
        self.record_rx(node, "list_objects", bytes.len() as u64);
        let wire: ListObjectsResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(ListObjectsRes {
            objects: wire.objects,
            common_prefixes: wire.common_prefixes,
            next_cursor: wire.next_cursor,
            is_truncated: wire.is_truncated,
        })
    }

    async fn list_shares_by_tape(
        &self,
        node: Address,
        req: &ListSharesByTapeReq,
    ) -> Result<ListSharesByTapeRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let tape_id = req.tape.to_string();
        let url = format!("{base}{}", list_shares_by_tape_url(&tape_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "list_shares_by_tape", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SHARE_LIST_ANSWER_LIMIT).await?;
        self.record_rx(node, "list_shares_by_tape", bytes.len() as u64);
        let wire: ListSharesResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(ListSharesByTapeRes {
            shares: wire.shares,
        })
    }

    async fn list_shares_by_reader(
        &self,
        node: Address,
        req: &ListSharesByReaderReq,
    ) -> Result<ListSharesByReaderRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let reader_id = req.reader.to_string();
        let url = format!("{base}{}", list_shares_by_reader_url(&reader_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "list_shares_by_reader", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SHARE_LIST_ANSWER_LIMIT).await?;
        self.record_rx(node, "list_shares_by_reader", bytes.len() as u64);
        let wire: ListSharesResponse =
            wincode::deserialize(&bytes).map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(ListSharesByReaderRes {
            shares: wire.shares,
        })
    }

    async fn get_track_data(
        &self,
        node: Address,
        req: &GetTrackDataReq,
    ) -> Result<GetTrackDataRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", track_data_url(&track_id));

        let start = Instant::now();
        let resp = stamp_private_read_headers(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_track_data", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_track_data", bytes.len() as u64);
        let wire: TrackDataResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(GetTrackDataRes { data: wire.data })
    }

    async fn get_track_proof(
        &self,
        node: Address,
        req: &GetTrackProofReq,
    ) -> Result<GetTrackProofRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", track_proof_url(&track_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_track_proof", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_track_proof", bytes.len() as u64);
        let wire: TrackProofResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(GetTrackProofRes {
            proof: CompressedTrackProof::unpack(wire.proof),
        })
    }

    async fn get_track_name(
        &self,
        node: Address,
        req: &GetTrackNameReq,
    ) -> Result<GetTrackNameRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", track_name_url(&track_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_track_name", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SMALL_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_track_name", bytes.len() as u64);
        let wire: TrackNameResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(GetTrackNameRes {
            name: wire.name,
            content_type: wire.content_type,
        })
    }

    async fn sync_slices(
        &self,
        node: Address,
        req: &SyncSlicesReq,
    ) -> Result<SyncSlicesRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let url = format!("{base}{}", SYNC_SLICES_PATH);
        let wire_req = SyncSlicesRequest {
            spool_index: req.spool_index,
            live_groups: req.live_groups,
            tracks: req.tracks.clone(),
            max_bytes: req.max_bytes,
        };
        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let watch = Watch::new();
        let start = Instant::now();
        // A slow owner moves the response along slowly, so only one that goes quiet gives up
        let exchange = async {
            let resp = stamp_request_id(
                client
                    .post(&url)
                    .timeout(TRANSFER_CEILING)
                    .header("content-type", BINARY_CONTENT)
                    .body(body),
            )
            .send()
            .await
            .map_err(map_reqwest)?;
            watch.touch();
            self.record(node, "sync_slices", &resp, start, bytes_sent);
            let resp = check_status(resp).await?;
            touched_body(resp, SYNC_ANSWER_LIMIT, &watch).await
        };
        let bytes = tokio::select! {
            bytes = exchange => bytes?,
            () = silence(&watch, self.transfer_idle) => return Err(ApiError::Timeout),
        };
        self.record_rx(node, "sync_slices", bytes.len() as u64);
        let wire_res: SyncSlicesResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(SyncSlicesRes {
            entries: wire_res.entries,
            missing: wire_res.missing,
        })
    }

    async fn sync_track_data(
        &self,
        node: Address,
        req: &SyncTrackDataReq,
    ) -> Result<SyncTrackDataRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let url = format!("{base}{}", SYNC_TRACK_DATA_PATH);
        let wire_req = SyncTrackDataRequest {
            tracks: req.tracks.clone(),
            max_bytes: req.max_bytes,
        };
        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let watch = Watch::new();
        let start = Instant::now();
        // A slow holder moves the response along slowly, so only one that goes quiet gives up
        let exchange = async {
            let resp = stamp_request_id(
                client
                    .post(&url)
                    .timeout(TRANSFER_CEILING)
                    .header("content-type", BINARY_CONTENT)
                    .body(body),
            )
            .send()
            .await
            .map_err(map_reqwest)?;
            watch.touch();
            self.record(node, "sync_track_data", &resp, start, bytes_sent);
            let resp = check_status(resp).await?;
            touched_body(resp, SYNC_ANSWER_LIMIT, &watch).await
        };
        let bytes = tokio::select! {
            bytes = exchange => bytes?,
            () = silence(&watch, self.transfer_idle) => return Err(ApiError::Timeout),
        };
        self.record_rx(node, "sync_track_data", bytes.len() as u64);
        let wire_res: SyncTrackDataResponse =
            wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        Ok(SyncTrackDataRes {
            entries: wire_res.entries,
            missing: wire_res.missing,
        })
    }

    async fn repair(&self, node: Address, req: &RepairReq) -> Result<RepairRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let track_id = req.track.to_string();
        let url = format!("{base}{}", repair_url(&track_id));
        let wire_req = RepairRequest {
            helper_spool: req.helper_spool,
            stripes: req.stripes.clone(),
        };

        let body =
            wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "repair", &resp, start, bytes_sent);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, SLICE_ANSWER_LIMIT).await?;
        self.record_rx(node, "repair", bytes.len() as u64);
        Ok(RepairRes {
            data: bytes.to_vec(),
        })
    }

    async fn challenge(&self, node: Address, req: &ChallengeReq) -> Result<ChallengeRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let url = format!("{base}{CHALLENGE_PATH}");
        let wire_req = ChallengeRequest {
            epoch: req.epoch,
            round: req.round,
            proofs: req.proofs.clone(),
        };
        let body = wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .timeout(CHALLENGE_TIMEOUT)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "challenge", &resp, start, bytes_sent);
        check_status(resp).await?;
        Ok(ChallengeRes)
    }

    async fn submit_block_receipts(
        &self,
        node: Address,
        req: &SubmitBlockReceiptsReq,
    ) -> Result<SubmitBlockReceiptsRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let url = format!("{base}{BLOCK_RECEIPTS_PATH}");
        let wire_req = SubmitReceiptsRequest {
            receipts: req.receipts.clone(),
        };
        let body = wincode::serialize(&wire_req)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;

        let bytes_sent = body.len() as u64;
        let start = Instant::now();
        let resp = stamp_request_id(
            client
                .post(&url)
                .timeout(CHALLENGE_TIMEOUT)
                .header("content-type", BINARY_CONTENT)
                .body(body),
        )
        .send()
        .await
        .map_err(map_reqwest)?;

        self.record(node, "submit_block_receipts", &resp, start, bytes_sent);
        check_status(resp).await?;
        Ok(SubmitBlockReceiptsRes)
    }

    async fn get_block(
        &self,
        node: Address,
        req: &GetBlockReq,
    ) -> Result<GetBlockRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let block_id = req.block_id.to_string();
        let url = format!("{base}{}", block_url(&block_id));

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url).timeout(CHALLENGE_TIMEOUT))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_block", &resp, start, 0);
        let resp = check_status(resp).await?;
        let bytes = read_body(resp, BLOCK_ANSWER_LIMIT).await?;
        self.record_rx(node, "get_block", bytes.len() as u64);
        let wire: BlockResponse = wincode::deserialize(&bytes)
            .map_err(|e| ApiError::Serialization(e.to_string()))?;
        Ok(GetBlockRes {
            block_id: wire.block_id,
            receipts: wire.receipts,
        })
    }

    async fn get_health(
        &self,
        node: Address,
        _req: &GetHealthReq,
    ) -> Result<GetHealthRes, ApiError> {
        let (client, base) = self.resolve(node)?;
        let url = format!("{base}{}", NODE_HEALTH_PATH);

        let start = Instant::now();
        let resp = stamp_request_id(client.get(&url))
            .send()
            .await
            .map_err(map_reqwest)?;

        self.record(node, "get_health", &resp, start, 0);
        Ok(GetHealthRes {
            ok: resp.status().is_success(),
        })
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watch::{SliceWatch, with_slice_watch};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;

    use std::collections::HashSet;

    use axum::body::Bytes;
    use axum::extract::ConnectInfo;
    use axum::http::{StatusCode, Uri};
    use axum::routing::post;
    use axum::Router;
    use axum_server::tls_rustls::RustlsConfig;
    use tape_peer_manager::PeerNode;
    use tape_peer_tls::{build_server_config, install_default_provider};
    use tape_api::program::prelude::Zeroable;
    use rand::thread_rng;
    use tape_core::spooler::VirtualGroup;
    use tape_core::system::NodePreferences;
    use tape_core::track::types::{KeyKind, TrackState, ValueKind};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{ContentType, SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair as EdKeypair;
    use tape_crypto::Hash;
    use tokio::net::TcpListener;

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    fn test_preferences() -> NodePreferences {
        NodePreferences::zeroed()
    }

    fn make_peer(node: Address, port: u16, tls_pubkey: NetworkTlsPubkey) -> PeerNode {
        PeerNode {
            node,
            vote_authority: Address::default(),
            tls_pubkey,
            network_address: NetworkAddress::new_ipv4([127, 0, 0, 1], port),
            preferences: test_preferences(),
            stake: TAPE(0),
            name: [0u8; 32],
        }
    }

    fn pubkey_of(kp: &EdKeypair) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new(kp.pubkey().to_bytes())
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

    // Resolves peers added to PeerManager after HttpApi construction.
    #[test]
    fn resolves_later_peers() {
        install_default_provider();
        let peer_manager = Arc::new(PeerManager::new());
        let api = HttpApi::with_default_timeouts(peer_manager.clone());
        let node = address(7);

        assert!(matches!(
            api.resolve_peer(node),
            Err(ApiError::NodeUnresolved(unresolved)) if unresolved == node
        ));

        peer_manager.add_peer(make_peer(node, 8080, NetworkTlsPubkey::new_unique()));
        let peer = api.resolve_peer(node).expect("resolve");
        assert_eq!(peer.node, node);
    }

    // HttpApi::with_default_timeouts constructs a working client.
    #[test]
    fn default_timeout_builder() {
        install_default_provider();
        let peer_manager = Arc::new(PeerManager::new());
        let api = HttpApi::with_default_timeouts(peer_manager.clone());
        assert!(Arc::ptr_eq(&api.peer_manager, &peer_manager));
    }

    // https_base_url formats both IP and domain authorities.
    #[test]
    fn https_base_url_authority() {
        let ipv4 = NetworkAddress::new_ipv4([127, 0, 0, 1], 3430);
        let domain = NetworkAddress::new_domain("node07.devnet.tape.network", 3430)
            .expect("domain");

        assert_eq!(
            https_base_url(ipv4).expect("url"),
            "https://127.0.0.1:3430"
        );
        assert_eq!(
            https_base_url(domain).expect("url"),
            "https://node07.devnet.tape.network:3430"
        );
    }

    // HTTP 410 on put_slice maps to ApiError::UploadWindowExpired.
    #[tokio::test]
    async fn put_slice_410_expired() {
        install_default_provider();
        let mut rng = thread_rng();
        let tls = EdKeypair::new(&mut rng);
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);

        let router = Router::new().fallback(|_: Bytes| async move { StatusCode::GONE });
        let (addr, _handle) = serve_tls(tls, router).await;

        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        let err = api
            .put_slice(
                target,
                &PutSliceReq {
                    track: address(9),
                    spool: SpoolIndex(0),
                    body: Bytes::from(vec![1u8; 32]),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApiError::UploadWindowExpired));
    }

    // Rebuilds the pinned TLS client when a peer rotates its TLS key.
    #[tokio::test]
    async fn rebuilds_on_tls_rotation() {
        install_default_provider();
        let mut rng = thread_rng();
        let original_tls = EdKeypair::new(&mut rng);
        let new_tls = EdKeypair::new(&mut rng);

        let router = Router::new().route(
            CHALLENGE_PATH,
            post(|_: Bytes| async move { StatusCode::OK }),
        );

        let (addr, _handle) = serve_tls(original_tls, router).await;
        let target = address(7);

        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(
            target,
            addr.port(),
            NetworkTlsPubkey::new_unique(),
        ));
        let api = HttpApi::with_default_timeouts(peer_manager.clone());

        // Snapshot the client with a wrong pin — request should fail.
        assert!(api.get_health(target, &GetHealthReq).await.is_err());

        // Rotate the peer's tls_pubkey to an also-wrong key; cache must
        // reflect the rotation (still mismatched, but the cached entry is
        // fresh).
        peer_manager.add_peer(make_peer(target, addr.port(), pubkey_of(&new_tls)));
        let peer = peer_manager.get(target).unwrap();
        api.client_for(&peer).expect("build fresh client");
        let cached = api.clients.get(&target).unwrap();
        assert_eq!(cached.tls_pubkey, pubkey_of(&new_tls));
    }

    /// Answer every slice push with 200 OK and record the client port it came from
    async fn serve_receipts(tls_keypair: EdKeypair) -> (SocketAddr, Arc<std::sync::Mutex<HashSet<u16>>>) {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let addr = std_listener.local_addr().unwrap();
        let server_config =
            build_server_config(&tls_keypair, &[IpAddr::V4(Ipv4Addr::LOCALHOST)]).expect("cfg");
        let rustls = RustlsConfig::from_config(server_config);
        let ports = Arc::new(std::sync::Mutex::new(HashSet::new()));
        let router = Router::new().fallback({
            let ports = ports.clone();
            move |ConnectInfo(peer): ConnectInfo<SocketAddr>, _: Bytes| {
                let ports = ports.clone();
                async move {
                    ports.lock().unwrap().insert(peer.port());
                    vec![0x5Au8; 64]
                }
            }
        });
        tokio::spawn(async move {
            axum_server::from_tcp_rustls(std_listener, rustls)
                .serve(router.into_make_service_with_connect_info::<SocketAddr>())
                .await
                .unwrap();
        });
        (addr, ports)
    }

    // slice pushes one after another reuse one warm connection
    #[tokio::test]
    async fn warm_connection() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let (addr, ports) = serve_receipts(tls).await;
        let target = address(7);
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        for spool in 0..6u64 {
            let request = PutSliceReq {
                track: address(9),
                spool: SpoolIndex::from(spool),
                body: Bytes::from(vec![1u8; 64]),
            };
            api.put_slice(target, &request).await.expect("push");
        }

        assert_eq!(ports.lock().unwrap().len(), 1);
    }

    // a watched push hears each piece the connection takes, up to the whole body
    #[tokio::test]
    async fn watched_push() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let (addr, _ports) = serve_receipts(tls).await;
        let target = address(7);
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);
        let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
        let watch: SliceWatch = {
            let heard = heard.clone();
            Arc::new(move |moved, _size| heard.lock().expect("heard lock").push(moved.to_bytes()))
        };
        let request = PutSliceReq {
            track: address(9),
            spool: SpoolIndex::from(0u64),
            body: Bytes::from(vec![1u8; 200 * 1024]),
        };

        with_slice_watch(Some(watch), api.put_slice(target, &request)).await.expect("push");

        assert_eq!(*heard.lock().expect("heard lock"), [65_536, 131_072, 196_608, 204_800]);
    }

    // a watched fetch hears the slice arrive, and ends having heard all of it
    #[tokio::test]
    async fn watched_fetch() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let (addr, _ports) = serve_receipts(tls).await;
        let target = address(7);
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);
        let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
        let watch: SliceWatch = {
            let heard = heard.clone();
            Arc::new(move |moved, size| heard.lock().expect("heard lock").push((moved, size)))
        };
        let request = GetSliceReq { track: address(9), spool: SpoolIndex::from(0u64) };

        let fetched = with_slice_watch(Some(watch), api.get_slice(target, &request)).await.expect("fetch");

        let whole = StorageUnits::from_bytes(fetched.data.len() as u64);
        let last = heard.lock().expect("heard lock").last().copied().expect("a piece was heard");
        assert_eq!(last, (whole, whole));
    }

    /// Answer a sync with `body` split into one piece per pause, each sent after its pause
    async fn serve_sync(tls_keypair: EdKeypair, body: Vec<u8>, pauses: Vec<Duration>) -> SocketAddr {
        use futures::StreamExt;

        let piece = body.len().div_ceil(pauses.len());
        let router = Router::new().route(
            SYNC_SLICES_PATH,
            post(move |_: Bytes| {
                let pieces: Vec<(Bytes, Duration)> = body
                    .chunks(piece)
                    .map(Bytes::copy_from_slice)
                    .zip(pauses.clone())
                    .collect();
                async move {
                    let stream = futures::stream::iter(pieces).then(|(piece, pause)| async move {
                        tokio::time::sleep(pause).await;
                        Ok::<Bytes, std::io::Error>(piece)
                    });
                    axum::body::Body::from_stream(stream)
                }
            }),
        );
        serve_tls(tls_keypair, router).await.0
    }

    fn sync_response() -> SyncSlicesResponse {
        SyncSlicesResponse {
            entries: vec![SyncSliceEntry {
                track_address: [9; 32],
                slice_data: vec![5u8; 64 * 1024],
            }],
            missing: vec![address(3)],
        }
    }

    fn sync_request() -> SyncSlicesReq {
        SyncSlicesReq {
            spool_index: SpoolIndex::from(0u64),
            live_groups: 1,
            tracks: vec![address(9), address(3)],
            max_bytes: SYNC_MAX_BYTES,
        }
    }

    fn sync_api(addr: SocketAddr, tls_pubkey: NetworkTlsPubkey, idle: Duration) -> HttpApi {
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(address(7), addr.port(), tls_pubkey));
        HttpApiBuilder::new()
            .request_timeout(Duration::from_millis(250))
            .transfer_idle(idle)
            .build(peer_manager)
            .expect("api")
    }

    // a sync that keeps moving outlasts the client's request timeout
    #[tokio::test]
    async fn slow_sync_arrives() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = wincode::serialize(&sync_response()).unwrap();
        let addr = serve_sync(tls, body, vec![Duration::from_millis(100); 6]).await;
        let api = sync_api(addr, tls_pubkey, Duration::from_secs(2));

        let synced = api.sync_slices(address(7), &sync_request()).await.expect("sync");

        assert_eq!(synced.entries, sync_response().entries);
        assert_eq!(synced.missing, vec![address(3)]);
    }

    // a sync that goes quiet for the idle limit gives up
    #[tokio::test]
    async fn quiet_sync_times_out() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = wincode::serialize(&sync_response()).unwrap();
        let addr = serve_sync(tls, body, vec![Duration::ZERO, Duration::from_secs(30)]).await;
        let api = sync_api(addr, tls_pubkey, Duration::from_millis(300));

        let synced = api.sync_slices(address(7), &sync_request()).await;

        assert!(matches!(synced, Err(ApiError::Timeout)));
    }

    type Seen = Arc<std::sync::Mutex<Vec<(String, Bytes)>>>;

    /// Answer every request with `answer` and keep each request's path and body
    async fn serve_answer(tls_keypair: EdKeypair, answer: Vec<u8>) -> (SocketAddr, Seen) {
        let seen = Seen::default();
        let router = Router::new().fallback({
            let seen = seen.clone();
            move |uri: Uri, body: Bytes| {
                let seen = seen.clone();
                let answer = answer.clone();
                async move {
                    seen.lock().expect("seen lock").push((uri.path().to_string(), body));
                    answer
                }
            }
        });
        let (addr, _handle) = serve_tls(tls_keypair, router).await;
        (addr, seen)
    }

    fn leaf(tape: Address) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            track_number: TrackNumber(5),
            size: StorageUnits::from_bytes(64),
            group: VirtualGroup(3),
            key_hash: Hash::from([0x11; 32]),
            value_hash: Hash::from([0x22; 32]),
            key_kind: KeyKind::Name.into(),
            value_kind: ValueKind::Inline.into(),
            state: TrackState::Certified.into(),
            flags: 0,
            reserved: [0; 4],
        }
    }

    // a lookup by key hash sends the `key_kind` asked for and returns the node's leaf
    #[tokio::test]
    async fn find_request() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let track = leaf(address(4));
        let answer = wincode::serialize(&TrackResponse { track: track.pack() }).expect("encode");
        let (addr, seen) = serve_answer(tls, answer).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);
        let request = FindTrackReq {
            tape: track.tape,
            key_hash: track.key_hash,
            key_kind: KeyKind::Chunk,
            version: FindTrackVersion::Number(TrackNumber(5)),
        };

        let found = api.find_track(target, &request).await.expect("find");

        let (path, body) = seen.lock().expect("seen lock").pop().expect("one request");
        let sent: FindTrackRequest = wincode::deserialize(&body).expect("decode");
        assert_eq!(found.track, track);
        assert_eq!(path, find_track_url(&track.tape.to_string()));
        assert_eq!(sent.key_hash, track.key_hash);
        assert_eq!(sent.key_kind_enum(), Some(KeyKind::Chunk));
        assert_eq!(sent.version, FindTrackVersion::Number(TrackNumber(5)));
    }

    // a lookup by name sends the name bytes as given and returns the node's leaf
    #[tokio::test]
    async fn find_by_name() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let track = leaf(address(4));
        let answer = wincode::serialize(&TrackResponse { track: track.pack() }).expect("encode");
        let (addr, seen) = serve_answer(tls, answer).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);
        let request = FindTrackByNameReq {
            tape: track.tape,
            name: vec![0x00, 0xFF, 0x80, b'/', 0xC3],
        };

        let found = api.find_track_by_name(target, &request).await.expect("find");

        let (path, body) = seen.lock().expect("seen lock").pop().expect("one request");
        let sent: FindTrackByNameRequest = wincode::deserialize(&body).expect("decode");
        assert_eq!(found.track, track);
        assert_eq!(path, find_track_by_name_url(&track.tape.to_string()));
        assert_eq!(sent.name, request.name);
    }

    // a track's name and content type come back from the track's own path
    #[tokio::test]
    async fn track_name() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let track = address(9);
        let wire = TrackNameResponse {
            name: b"photos/june.png".to_vec(),
            content_type: ContentType::ImagePng,
        };
        let answer = wincode::serialize(&wire).expect("encode");
        let (addr, seen) = serve_answer(tls, answer).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        let named = api.get_track_name(target, &GetTrackNameReq { track }).await.expect("name");

        let (path, body) = seen.lock().expect("seen lock").pop().expect("one request");
        assert_eq!(named.name, wire.name);
        assert_eq!(named.content_type, wire.content_type);
        assert_eq!(path, track_name_url(&track.to_string()));
        assert!(body.is_empty());
    }

    // a node that holds no name for the track answers not found
    #[tokio::test]
    async fn missing_name() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let (addr, _handle) = serve_tls(tls, Router::new()).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        let named = api.get_track_name(target, &GetTrackNameReq { track: address(9) }).await;

        assert!(matches!(named, Err(ApiError::NotFound)));
    }

    // share listings round-trip by tape and by reader over TLS
    #[tokio::test]
    async fn list_shares_roundtrip() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let tape = address(4);
        let reader = address(5);
        let item = ShareListItem {
            tape,
            tape_number: TapeNumber(11),
            tape_rewind_count: 2,
            reader,
            key_hash: Hash::from([0x33; 32]),
            signer: address(6),
            rent_payer: address(8),
            expiry: 1_900_000_000,
        };
        let answer =
            wincode::serialize(&ListSharesResponse { shares: vec![item] }).expect("encode");
        let (addr, seen) = serve_answer(tls, answer).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        let by_tape = api
            .list_shares_by_tape(target, &ListSharesByTapeReq { tape })
            .await
            .expect("list by tape");
        assert_eq!(by_tape.shares, vec![item]);
        let (path, body) = seen.lock().expect("seen lock").pop().expect("one request");
        assert_eq!(path, list_shares_by_tape_url(&tape.to_string()));
        assert!(body.is_empty());

        let by_reader = api
            .list_shares_by_reader(target, &ListSharesByReaderReq { reader })
            .await
            .expect("list by reader");
        assert_eq!(by_reader.shares, vec![item]);
        let (path, body) = seen.lock().expect("seen lock").pop().expect("one request");
        assert_eq!(path, list_shares_by_reader_url(&reader.to_string()));
        assert!(body.is_empty());
    }

    // read auth and object name are stamped on private reads, while non-private endpoints
    // (health, catalog) carry x-request-id only and never leak Authorization or x-tape-object-name
    #[tokio::test]
    async fn stamps_private_headers() {
        use axum::http::HeaderMap;
        use axum::routing::get;
        use tape_protocol::api::ReadAuth;

        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let target = address(7);
        let signer = EdKeypair::new(&mut thread_rng());
        let auth = ReadAuth::issue(&signer, address(4), 1_900_000_000);
        let object_name = b"photos/vacation.jpg".to_vec();
        let track = leaf(address(4));
        let track_body =
            wincode::serialize(&TrackResponse { track: track.pack() }).expect("encode");
        let track_data_body = wincode::serialize(&TrackDataResponse {
            data: tape_core::prelude::BlobData::Inline(b"inline".to_vec()),
        })
        .expect("encode");

        type CapturedHeaders = (Option<String>, Option<String>, Option<String>);
        let captured = Arc::new(std::sync::Mutex::new(Vec::<(&'static str, CapturedHeaders)>::new()));
        let record = {
            let captured = captured.clone();
            move |tag: &'static str, headers: &HeaderMap| {
                let req_id = headers
                    .get(REQUEST_ID_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let auth_val = headers
                    .get(AUTHORIZATION_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let name_val = headers
                    .get(OBJECT_NAME_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                captured
                    .lock()
                    .expect("header lock")
                    .push((tag, (req_id, auth_val, name_val)));
            }
        };

        let r1 = record.clone();
        let r2 = record.clone();
        let r3 = record.clone();
        let r4 = record.clone();
        let router = Router::new()
            .route(
                "/v1/tracks/{track}/slices/{spool}",
                get(move |headers: HeaderMap| async move {
                    r1("get_slice", &headers);
                    Bytes::from_static(b"slice-bytes")
                }),
            )
            .route(
                "/v1/tracks/{track}/data",
                get(move |headers: HeaderMap| {
                    let body = track_data_body.clone();
                    async move {
                        r2("get_track_data", &headers);
                        body
                    }
                }),
            )
            .route(
                "/v1/tracks/{track}",
                get(move |headers: HeaderMap| {
                    let body = track_body.clone();
                    async move {
                        r3("get_track", &headers);
                        body
                    }
                }),
            )
            .route(
                NODE_HEALTH_PATH,
                get(move |headers: HeaderMap| async move {
                    r4("get_health", &headers);
                    StatusCode::OK
                }),
            );
        let (addr, _handle) = serve_tls(tls, router).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(target, addr.port(), tls_pubkey));
        let api = HttpApi::with_default_timeouts(peer_manager);

        with_request_id(
            "req-123".to_string(),
            with_read_auth(
                Some(auth.clone()),
                with_object_name(Some(object_name.clone()), async {
                    let res = api
                        .get_slice(target, &GetSliceReq { track: address(9), spool: SpoolIndex(0) })
                        .await
                        .expect("get_slice");
                    assert_eq!(res.data, Bytes::from_static(b"slice-bytes"));

                    let data = api
                        .get_track_data(target, &GetTrackDataReq { track: address(9) })
                        .await
                        .expect("get_track_data");
                    assert_eq!(
                        data.data,
                        tape_core::prelude::BlobData::Inline(b"inline".to_vec())
                    );

                    let found = api
                        .get_track(target, &GetTrackReq { track: address(9) })
                        .await
                        .expect("get_track");
                    assert_eq!(found.track, track);

                    let health = api
                        .get_health(target, &GetHealthReq)
                        .await
                        .expect("get_health");
                    assert!(health.ok);
                }),
            ),
        )
        .await;

        let seen = captured.lock().expect("header lock");
        assert_eq!(seen.len(), 4);
        for (tag, (req_id, auth_hdr, name_hdr)) in seen.iter() {
            assert_eq!(req_id.as_deref(), Some("req-123"), "{tag} missing x-request-id");
            match *tag {
                "get_slice" | "get_track_data" => {
                    let auth_hdr = auth_hdr.as_deref().expect("Authorization present");
                    let name_hdr = name_hdr.as_deref().expect("x-tape-object-name present");
                    assert_eq!(parse_authorization_header(auth_hdr), Ok(Some(auth.clone())));
                    assert_eq!(decode_object_name(name_hdr), Ok(object_name.clone()));
                }
                "get_track" | "get_health" => {
                    assert!(auth_hdr.is_none(), "{tag} must not leak Authorization");
                    assert!(name_hdr.is_none(), "{tag} must not leak x-tape-object-name");
                }
                other => panic!("unexpected tag {other}"),
            }
        }
    }

    /// Answer any GET with `body` split into one piece per pause, each sent after its pause.
    async fn serve_paced_get(tls_keypair: EdKeypair, body: Vec<u8>, pauses: Vec<Duration>) -> SocketAddr {
        use futures::StreamExt;

        let piece = body.len().div_ceil(pauses.len());
        let router = Router::new().fallback(move || {
            let pieces: Vec<(Bytes, Duration)> = body
                .chunks(piece)
                .map(Bytes::copy_from_slice)
                .zip(pauses.clone())
                .collect();
            async move {
                let stream = futures::stream::iter(pieces).then(|(piece, pause)| async move {
                    tokio::time::sleep(pause).await;
                    Ok::<Bytes, std::io::Error>(piece)
                });
                axum::body::Body::from_stream(stream)
            }
        });
        serve_tls(tls_keypair, router).await.0
    }

    // a slow slice fetch that keeps moving outlasts request_timeout and arrives whole
    #[tokio::test]
    async fn slow_get_slice_arrives() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = vec![0x42u8; 64 * 1024];
        let addr = serve_paced_get(tls, body.clone(), vec![Duration::from_millis(100); 6]).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(address(7), addr.port(), tls_pubkey));
        let api = HttpApiBuilder::new()
            .request_timeout(Duration::from_millis(250))
            .get_slice_timeout(TRANSFER_CEILING)
            .transfer_idle(Duration::from_secs(2))
            .build(peer_manager)
            .expect("api");

        let res = api
            .get_slice(address(7), &GetSliceReq { track: address(9), spool: SpoolIndex(0) })
            .await
            .expect("slow slice");

        assert_eq!(res.data, body);
    }

    // a slice fetch that stalls mid-body gives up after transfer_idle even under TRANSFER_CEILING
    #[tokio::test]
    async fn quiet_get_slice_times_out() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = vec![0x42u8; 64 * 1024];
        let addr = serve_paced_get(tls, body, vec![Duration::ZERO, Duration::from_secs(30)]).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(address(7), addr.port(), tls_pubkey));
        let api = HttpApiBuilder::new()
            .get_slice_timeout(TRANSFER_CEILING)
            .transfer_idle(Duration::from_millis(300))
            .build(peer_manager)
            .expect("api");

        let res = api
            .get_slice(address(7), &GetSliceReq { track: address(9), spool: SpoolIndex(0) })
            .await;

        assert!(matches!(res, Err(ApiError::Timeout)), "{res:?}");
    }

    // a trickling slice fetch still hits the bounded get_slice_timeout ceiling
    #[tokio::test]
    async fn trickling_get_slice_hits_ceiling() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = vec![0x42u8; 64 * 1024];
        let addr = serve_paced_get(tls, body, vec![Duration::from_millis(120); 10]).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(address(7), addr.port(), tls_pubkey));
        let api = HttpApiBuilder::new()
            .get_slice_timeout(Duration::from_millis(350))
            .transfer_idle(Duration::from_secs(2))
            .build(peer_manager)
            .expect("api");

        let res = api
            .get_slice(address(7), &GetSliceReq { track: address(9), spool: SpoolIndex(0) })
            .await;

        assert!(matches!(res, Err(ApiError::Timeout)), "{res:?}");
    }

    // a slice window fetch that stalls gives up after transfer_idle
    #[tokio::test]
    async fn quiet_get_slice_window_times_out() {
        install_default_provider();
        let tls = EdKeypair::new(&mut thread_rng());
        let tls_pubkey = pubkey_of(&tls);
        let body = vec![0x42u8; 4096];
        let addr = serve_paced_get(tls, body, vec![Duration::ZERO, Duration::from_secs(30)]).await;
        let peer_manager = Arc::new(PeerManager::new());
        peer_manager.add_peer(make_peer(address(7), addr.port(), tls_pubkey));
        let api = HttpApiBuilder::new()
            .get_slice_timeout(TRANSFER_CEILING)
            .transfer_idle(Duration::from_millis(300))
            .build(peer_manager)
            .expect("api");

        let res = api
            .get_slice_window(
                address(7),
                &GetSliceWindowReq {
                    track: address(9),
                    spool: SpoolIndex(0),
                    offset: StorageUnits::from_bytes(0),
                    len: StorageUnits::from_bytes(1024),
                },
            )
            .await;

        assert!(matches!(res, Err(ApiError::Timeout)), "{res:?}");
    }

    // Plain-TcpListener warning suppression — tokio's import can otherwise go
    // unused in test-only builds where only axum_server is used.
    #[allow(dead_code)]
    fn _tcp_listener_ref(_: TcpListener) {}
}
