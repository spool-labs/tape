//! High-level client for the Tapedrive storage network.

use std::sync::Arc;

use arc_swap::ArcSwap;
use tape_peer_http::{HttpApi, HttpApiBuilder, HybridApi};
use tape_peer_manager::PeerManager;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_api::program::tapedrive;
use tape_core::prelude::{CompressedTrack, StorageUnits};
use tape_core::thresholds::NetworkParams;
use tape_core::types::coin::{SOL, TAPE};
use tape_core::types::ContentType;
use tape_crypto::prelude::{Address, Keypair};
use tape_digest::content_digest::ContentDigest;
use tape_protocol::api::{current_read_auth, ReadAuth};
use tape_protocol::{Api, ProtocolState};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::balance::{sol_balance_of, tape_balance_of};
use crate::transfer::gate::PushGate;
use crate::bootstrap::{BootstrapStore, Reputation};
use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Metrics, Noop, Operation, Phase, Timer};
use crate::progress::{Progress, Step};
use crate::config::{ReadOptions, WriteOptions};
use crate::stream::{
    read::{read_bytes, read_into},
    receipt::StreamReceipt,
    write::{
        write_bytes as write_stream_bytes, write_digest_stream,
        write_stream as write_reader_stream,
    },
};
use crate::track::helpers::{
    can_store_name, derive_write_read_key, encrypt_if_private_with_key, get_write_size,
    is_encrypted_write,
};
use crate::track::network_params;
use crate::track::resume::resume_track;
use crate::track::write::{write_stored_track, UNNAMED_TRACK, UNTYPED_TRACK};

/// High-level client for the Tapedrive storage network.
///
/// Generic over `Blockchain: Rpc` (on-chain) and `Cluster: Api` (storage nodes).
pub struct Tapedrive<Blockchain: Rpc, Cluster: Api> {
    pub state: ArcSwap<ProtocolState>,
    pub peer_manager: Arc<PeerManager>,
    pub api: Arc<Cluster>,
    pub rpc: Arc<RpcClient<Blockchain>>,
    pub payer: Option<Keypair>,
    pub identity: Option<Arc<Keypair>>,
    pub metrics: Arc<dyn Metrics>,
    pub progress: Option<Arc<dyn Progress>>,
    pub write_options: WriteOptions,
    pub read_options: ReadOptions,
    pub reputation: Arc<Reputation>,
    pub push_gate: Arc<PushGate>,
}

/// Default constructors using `HybridApi` (direct `HttpApi` by default,
/// upgradeable in place via `.with_gateway(url)` without changing type).
impl<Blockchain: Rpc> Tapedrive<Blockchain, HybridApi> {
    /// Create a new Tapedrive client.
    ///
    /// Takes an RPC backend and a payer keypair. Uses direct HTTP peer
    /// communication by default; call [`Self::with_gateway`] to route reads,
    /// catalog queries, proofs, and share listings through a gateway.
    pub fn new(rpc: Blockchain, payer: Keypair) -> Self {
        Self::new_read_only(rpc).with_payer(payer)
    }

    /// Create a read-only client that presents a reader identity over mTLS
    /// and uses it to auto-sign `ReadAuth` on private reads.
    pub fn new_with_identity(
        rpc: Blockchain,
        identity: Arc<Keypair>,
    ) -> Result<Self, tape_peer_tls::TlsError> {
        let rpc_client = Arc::new(RpcClient::from_rpc(rpc));
        let peer_manager = Arc::new(PeerManager::new());
        let direct = Arc::new(
            HttpApiBuilder::new()
                .local_identity(identity.clone())
                .build(peer_manager.clone())?,
        );
        let api = Arc::new(HybridApi::direct_only(direct));

        let mut client = Self::from_parts(
            ArcSwap::from_pointee(ProtocolState::default()),
            peer_manager,
            api,
            rpc_client,
            None,
        );
        client.identity = Some(identity);
        Ok(client)
    }

    /// Create a read-only Tapedrive client.
    pub fn new_read_only(rpc: Blockchain) -> Self {
        let rpc_client = Arc::new(RpcClient::from_rpc(rpc));
        let peer_manager = Arc::new(PeerManager::new());
        let direct = Arc::new(HttpApi::with_default_timeouts(peer_manager.clone()));
        let api = Arc::new(HybridApi::direct_only(direct));
        Self::from_parts(
            ArcSwap::from_pointee(ProtocolState::default()),
            peer_manager,
            api,
            rpc_client,
            None,
        )
    }

    /// Route reads, catalog queries, proofs, and share listings through a
    /// gateway while continuing to send writes (`put_slice`, `certify`) directly
    /// to storage nodes.
    pub fn with_gateway(mut self, url: impl Into<String>) -> Result<Self, TapedriveError> {
        self.api = Arc::new(self.api.with_gateway_url(url)?);
        Ok(self)
    }

    /// Set the default signing identity used to auto-sign `ReadAuth` on private
    /// reads and present over direct mTLS to storage nodes.
    pub fn with_identity(mut self, identity: Arc<Keypair>) -> Self {
        let direct = Arc::new(self.api.direct().with_local_identity(identity.clone()));
        self.api = Arc::new(self.api.with_direct(direct));
        self.identity = Some(identity);
        self
    }
}

/// Direct `HttpApi` helpers for callers constructed via [`Tapedrive::from_parts`].
impl<Blockchain: Rpc> Tapedrive<Blockchain, HttpApi> {
    /// Route reads, catalog queries, proofs, and share listings through a
    /// gateway while continuing to send writes (`put_slice`, `certify`) directly
    /// to storage nodes.
    pub fn with_gateway(
        self,
        url: impl Into<String>,
    ) -> Result<Tapedrive<Blockchain, HybridApi>, TapedriveError> {
        let api = Arc::new(HybridApi::from_gateway_url(self.api, url)?);
        Ok(Tapedrive {
            state: self.state,
            peer_manager: self.peer_manager,
            api,
            rpc: self.rpc,
            payer: self.payer,
            identity: self.identity,
            metrics: self.metrics,
            progress: self.progress,
            write_options: self.write_options,
            read_options: self.read_options,
            reputation: self.reputation,
            push_gate: self.push_gate,
        })
    }

    /// Set the default signing identity used to auto-sign `ReadAuth` on private
    /// reads and present over direct mTLS to storage nodes.
    pub fn with_identity(mut self, identity: Arc<Keypair>) -> Self {
        self.api = Arc::new(self.api.with_local_identity(identity.clone()));
        self.identity = Some(identity);
        self
    }
}

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Create a Tapedrive client from existing parts.
    pub fn from_parts(
        state: ArcSwap<ProtocolState>,
        peer_manager: Arc<PeerManager>,
        api: Arc<Cluster>,
        rpc: Arc<RpcClient<Blockchain>>,
        payer: Option<Keypair>,
    ) -> Self {
        Self {
            state,
            peer_manager,
            api,
            rpc,
            payer,
            identity: None,
            metrics: Arc::new(Noop),
            progress: None,
            write_options: WriteOptions::default(),
            read_options: ReadOptions::default(),
            reputation: Arc::new(Reputation::detached()),
            push_gate: Arc::new(PushGate::new()),
        }
    }

    /// Replace the cached network state, freshly verified.
    ///
    /// The mark goes on before the store, so the state is never visible in the
    /// distrusted window between the two.
    pub fn store_state(&self, state: ProtocolState) {
        state.touch();
        self.state.store(Arc::new(state));
    }

    /// Share an existing reputation table rather than starting a fresh one.
    ///
    /// A long-lived caller that rebuilds a client per request must pass its own
    /// here, otherwise every request starts with an empty table and the peer
    /// ordering never learns anything.
    pub fn with_reputation(mut self, reputation: Arc<Reputation>) -> Self {
        self.reputation = reputation;
        self
    }

    /// Persist peer reputation and bootstrap hints to this store.
    pub fn with_bootstrap_cache(mut self, store: BootstrapStore) -> Self {
        self.reputation = Arc::new(Reputation::attach(store, tapedrive::id().into()));
        self
    }

    /// Attach or replace the payer used for mutating operations.
    pub fn with_payer(mut self, payer: Keypair) -> Self {
        self.payer = Some(payer);
        self
    }

    /// Replace the write concurrency knobs.
    pub fn with_write_options(mut self, options: WriteOptions) -> Self {
        self.write_options = options;
        self
    }

    /// Replace the read concurrency knobs.
    pub fn with_read_options(mut self, options: ReadOptions) -> Self {
        self.read_options = options;
        self
    }

    /// Attach or replace the metrics recorder.
    pub fn with_metrics(mut self, metrics: Arc<dyn Metrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Report every step of this client's writes to `progress`.
    pub fn with_progress(mut self, progress: Arc<dyn Progress>) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Tell the installed progress, if any, about a step.
    pub(crate) fn report(&self, step: Step) {
        if let Some(progress) = &self.progress {
            progress.report(step);
        }
    }

    /// Access the underlying RPC client.
    pub fn rpc(&self) -> &RpcClient<Blockchain> {
        &self.rpc
    }

    /// Load the current protocol state (lock-free).
    pub fn state(&self) -> arc_swap::Guard<Arc<ProtocolState>> {
        self.state.load()
    }

    /// The network's profile, trust model and thresholds, fetching the
    /// network state first if this client has none yet.
    pub async fn params(&self) -> Result<NetworkParams, TapedriveError> {
        network_params(self, None).await
    }

    /// Return the payer keypair required for mutating operations.
    pub fn payer(&self) -> Result<&Keypair, TapedriveError> {
        self.payer.as_ref().ok_or(TapedriveError::MissingPayer)
    }

    /// The payer's SOL balance in lamports. A missing account reads as zero.
    pub async fn sol_balance(&self) -> Result<SOL, TapedriveError> {
        sol_balance_of(&self.rpc, &self.payer()?.address()).await
    }

    /// The payer's TAPE balance in flux. A missing token account reads as zero.
    pub async fn tape_balance(&self) -> Result<TAPE, TapedriveError> {
        tape_balance_of(&self.rpc, &self.payer()?.address()).await
    }

    pub(crate) fn timer(&self, operation: Operation, phase: Phase) -> Timer<'_> {
        Timer::start(self.metrics.as_ref(), operation, phase)
    }

    /// Resolve `ReadAuth` for a private request targeting `tape`, preserving
    /// any outer task-local `ReadAuth` already in scope.
    pub(crate) fn effective_read_auth(&self, tape: Address) -> Option<ReadAuth> {
        if current_read_auth().is_some() {
            return None;
        }
        if let Some(auth) = self.read_options.read_auth {
            return Some(auth);
        }
        self.identity
            .as_deref()
            .map(|kp| ReadAuth::issue_default(kp, tape))
    }

    /// Resolve `ReadAuth` for a known track, preserving any outer task-local
    /// `ReadAuth` already in scope. Explicit `read_options.read_auth` is always
    /// honored; auto-signing from `self.identity` runs only for private tracks.
    pub(crate) fn effective_track_read_auth(&self, track: &CompressedTrack) -> Option<ReadAuth> {
        if current_read_auth().is_some() {
            return None;
        }
        if let Some(auth) = self.read_options.read_auth {
            return Some(auth);
        }
        if !track.is_private() {
            return None;
        }
        self.identity
            .as_deref()
            .map(|kp| ReadAuth::issue_default(kp, track.tape))
    }

    /// Write unnamed content-addressed data to the network in one call.
    ///
    /// Reserves the tape controlled by `tape_key` sized to fit `data`, registers
    /// a track, uploads erasure-coded slices to storage nodes, and certifies the
    /// track with BLS signatures. Unnamed tracks are excluded from object
    /// listings.
    ///
    /// The caller owns the tape key: generate and durably persist it before
    /// calling, so an interrupted write leaves the reserved tape recoverable.
    pub async fn write(
        &self,
        tape_key: &TapeKey,
        data: &[u8],
        epochs: u64,
    ) -> Result<CompressedTrack, TapedriveError> {
        self.write_named(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            data,
            epochs,
        )
        .await
    }

    /// Write named data to the network in one call.
    ///
    /// Named tracks on non-system tapes are materialized into object listings.
    /// The caller owns the tape key, same as write.
    pub async fn write_named(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
        epochs: u64,
    ) -> Result<CompressedTrack, TapedriveError> {
        let total = self
            .timer(Operation::Write, Phase::Total)
            .bytes(data.len() as u64);

        let result = async {
            let flags = self.write_options.flags;
            let name = name.as_ref();
            // Validate name and compute stored size before touching the chain.
            if !is_encrypted_write(tape_key, flags, name)? {
                can_store_name(name)?;
            }
            let stored_size =
                get_write_size(tape_key, flags, name, StorageUnits::from_bytes(data.len() as u64))?;

            // Reserve or fetch the tape BEFORE encrypting so live `(tape.id, rewind_count, encryption_index)`
            // are bound into the object encryption key.
            let (tape, was_reserved) = match self.get_tape(&tape_key.address()).await {
                Ok(tape) => (tape, false),
                Err(TapedriveError::Rpc(RpcError::AccountNotFound(_))) => {
                    let reserve_capacity = stored_size + StorageUnits::mb(1);
                    let reserve = self.timer(Operation::Write, Phase::Reserve);
                    let reserved = self.reserve(tape_key, reserve_capacity, epochs).await;
                    reserve.finish_result(&reserved);
                    (reserved?, true)
                }
                Err(other) => return Err(other),
            };

            let read_key = derive_write_read_key(tape_key, &tape, flags)?;
            let stored = encrypt_if_private_with_key(
                read_key.as_ref(),
                flags,
                name,
                content_type,
                data,
            )
            .await?;

            let track = if was_reserved || !self.write_options.resume {
                write_stored_track(
                    self,
                    tape_key,
                    &stored.name,
                    stored.content_type,
                    stored.payload.as_slice(),
                    None,
                    flags,
                )
                .await?
            } else {
                resume_track(
                    self,
                    tape_key,
                    &stored.name,
                    stored.content_type,
                    stored.payload.as_slice(),
                    flags,
                )
                .await?
            };
            stored.encrypted_by.check_landed(&track)?;

            Ok(track)
        }
        .await;
        total.finish_result(&result);

        result
    }

    /// Write unnamed in-memory bytes to an existing tape as a logical stream.
    ///
    /// Always writes a manifest track as the last track. For streams that fit
    /// in a single chunk, one data track and one manifest track are written.
    /// The manifest track is written with no name and takes the hash of the
    /// bytes as its `key_hash`, or the hash of the encrypted object's fixed
    /// header when the SDK encrypts them. The chunk tracks carry the same
    /// `key_hash`, and none of them shows in object listings.
    pub async fn write_bytes(
        &self,
        tape_key: &TapeKey,
        data: &[u8],
    ) -> Result<StreamReceipt, TapedriveError> {
        self.write_named_bytes(
            tape_key,
            UNNAMED_TRACK,
            UNTYPED_TRACK,
            data,
        )
        .await
    }

    /// Write named in-memory bytes to an existing tape as a logical stream.
    ///
    /// The manifest track carries the object's name and content type, and
    /// the chunk tracks carry the manifest track's `key_hash`.
    pub async fn write_named_bytes(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
    ) -> Result<StreamReceipt, TapedriveError> {
        self.write_named_bytes_as(tape_key, name, content_type, data)
            .await
    }

    /// Write named in-memory bytes as a stream.
    pub async fn write_named_bytes_as(
        &self,
        operator: &impl TapeOperator,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        data: &[u8],
    ) -> Result<StreamReceipt, TapedriveError> {
        let timer = self
            .timer(Operation::WriteStream, Phase::Total)
            .bytes(data.len() as u64);
        let result = write_stream_bytes(self, operator, name.as_ref(), content_type, data).await;
        timer.finish_result(&result);
        result
    }

    /// Write a named byte stream from an async reader into an existing tape.
    ///
    /// The manifest track carries the object's name and content type, and
    /// the chunk tracks carry the manifest track's `key_hash`.
    /// A stream needs a name: a reader can't be hashed ahead of its chunks,
    /// so a large payload with no name goes through `write_bytes` or
    /// `put_file`.
    pub async fn write_named_stream<Reader: AsyncRead + Unpin>(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
    ) -> Result<StreamReceipt, TapedriveError> {
        self.write_named_stream_as(tape_key, name, content_type, size, reader)
            .await
    }

    /// Write a named byte stream from an async reader.
    pub async fn write_named_stream_as<Reader: AsyncRead + Unpin>(
        &self,
        operator: &impl TapeOperator,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
    ) -> Result<StreamReceipt, TapedriveError> {
        let timer = self
            .timer(Operation::WriteStream, Phase::Total)
            .bytes(size.to_bytes());
        let result =
            write_reader_stream(self, operator, name.as_ref(), content_type, size, reader).await;
        timer.finish_result(&result);
        result
    }

    /// Write a private byte stream that encrypts to the same bytes every time.
    ///
    /// `digest` is `tape_digest`'s hash pass over the same payload, and the
    /// stream's size comes from it. The same payload under the same name and
    /// content type gives the same tracks, so `WriteOptions.resume` finds the
    /// chunks an earlier write of it landed. A payload that changed since the
    /// hash pass fails with `PrivacyError::Object`.
    ///
    /// A digest is only for an encrypted write, so the write must carry the
    /// private flag and the operator must give a read key. A write with no private flag is refused
    /// with `TapedriveError::InvalidArgument`, and an operator with no read
    /// key fails with `PrivacyError::MissingKey`. Both fail before any
    /// transaction is sent.
    pub async fn write_named_stream_with_digest<Reader: AsyncRead + Unpin>(
        &self,
        operator: &impl TapeOperator,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        digest: ContentDigest,
        reader: Reader,
    ) -> Result<StreamReceipt, TapedriveError> {
        let timer = self
            .timer(Operation::WriteStream, Phase::Total)
            .bytes(digest.payload_length().0);
        let result =
            write_digest_stream(self, operator, name.as_ref(), content_type, digest, reader).await;
        timer.finish_result(&result);
        result
    }

    /// Read a stored stream by its manifest track address into memory.
    pub async fn read_bytes(
        &self,
        manifest: &Address,
    ) -> Result<Vec<u8>, TapedriveError> {
        let timer = self.timer(Operation::ReadStream, Phase::Total);
        let result = read_bytes(self, manifest).await;
        let timer = match &result {
            Ok(bytes) => timer.bytes(bytes.len() as u64),
            Err(_) => timer,
        };
        timer.finish_result(&result);
        result
    }

    /// Read a stored stream by its manifest track address into an async sink.
    pub async fn read_into<Writer: AsyncWrite + Unpin>(
        &self,
        manifest: &Address,
        writer: Writer,
    ) -> Result<(), TapedriveError> {
        let timer = self.timer(Operation::ReadStream, Phase::Total);
        let result = read_into(self, manifest, writer).await;
        timer.finish_result(&result);
        result
    }
}

#[cfg(test)]
mod tests {
    use rpc_litesvm::LiteSvmRpc;
    use tape_crypto::prelude::Keypair;

    use super::*;

    // fresh accounts read zero and an airdrop shows up in the sol balance
    #[tokio::test]
    async fn balances() {
        let rpc = LiteSvmRpc::new();
        let payer = Keypair::new(&mut rand::thread_rng());
        let address = payer.address();
        let client = Tapedrive::new(rpc.clone(), payer);

        assert_eq!(client.sol_balance().await.expect("sol balance"), SOL(0));
        assert_eq!(client.tape_balance().await.expect("tape balance"), TAPE(0));

        rpc.airdrop(&address.into(), 5_000_000_000).expect("airdrop");
        assert_eq!(
            client.sol_balance().await.expect("sol balance"),
            SOL(5_000_000_000)
        );
    }

    // with_identity and with_gateway preserve identity, payer, and direct mTLS config in either order
    #[test]
    fn with_gateway_and_with_identity() {
        let rpc = LiteSvmRpc::new();
        let payer = Keypair::new(&mut rand::thread_rng());
        let payer_pub = payer.pubkey();
        let id1 = Arc::new(Keypair::new(&mut rand::thread_rng()));
        let id2 = Arc::new(Keypair::new(&mut rand::thread_rng()));

        // Order 1: new -> with_identity -> with_gateway (same Tapedrive<_, HybridApi> type throughout)
        let direct: Tapedrive<LiteSvmRpc, HybridApi> =
            Tapedrive::new(rpc.clone(), payer).with_identity(id1.clone());
        assert!(!direct.api.is_gateway());
        assert!(direct.api.gateway().is_none());
        assert_eq!(direct.identity.as_ref().map(|k| k.pubkey()), Some(id1.pubkey()));
        assert_eq!(
            direct.api.direct().local_identity.as_ref().map(|k| k.pubkey()),
            Some(id1.pubkey())
        );

        let hybrid: Tapedrive<LiteSvmRpc, HybridApi> = direct
            .with_gateway("http://127.0.0.1:8080///")
            .expect("with_gateway");
        assert!(hybrid.api.is_gateway());
        assert_eq!(
            hybrid.api.gateway().map(|g| g.base_url()),
            Some("http://127.0.0.1:8080")
        );
        assert_eq!(hybrid.payer().expect("payer").pubkey(), payer_pub);
        assert_eq!(hybrid.identity.as_ref().map(|k| k.pubkey()), Some(id1.pubkey()));
        assert_eq!(
            hybrid.api.direct().local_identity.as_ref().map(|k| k.pubkey()),
            Some(id1.pubkey())
        );

        // Order 2: hybrid -> with_identity replaces both identity and direct mTLS identity
        let hybrid = hybrid.with_identity(id2.clone());
        assert_eq!(hybrid.identity.as_ref().map(|k| k.pubkey()), Some(id2.pubkey()));
        assert_eq!(
            hybrid.api.direct().local_identity.as_ref().map(|k| k.pubkey()),
            Some(id2.pubkey())
        );

        // Order 3: new_with_identity -> with_gateway preserves identity
        let via_ctor = Tapedrive::new_with_identity(rpc, id1.clone())
            .expect("new_with_identity")
            .with_gateway("http://127.0.0.1:8081")
            .expect("with_gateway");
        assert!(via_ctor.api.is_gateway());
        assert_eq!(via_ctor.identity.as_ref().map(|k| k.pubkey()), Some(id1.pubkey()));
        assert_eq!(
            via_ctor.api.direct().local_identity.as_ref().map(|k| k.pubkey()),
            Some(id1.pubkey())
        );
    }
}
