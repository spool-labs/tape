use std::cmp::Ordering;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tape_peer_http::HttpApi;
use tape_peer_manager::PeerManager;
use tape_rpc::{Rpc, RpcError};
use tape_rpc_client::RpcClient;
use tape_rpc_solana::{RpcConfig, SolanaRpc};
use tape_api::program::tapedrive::node_pda;
use tape_api::state::Node;
use tape_api::utils::to_name;
use tape_core::system::{NodeKind, NodePreferences};
use tape_core::types::network::NetworkAddress;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::ed25519::Keypair;
use tape_crypto::SigningKey;
use tape_store::error::TapeStoreError;
use tape_store::ops::MetaOps;
use tape_store::{TapeStore, SCHEMA_VERSION};
use tape_store_api::Store;
use tracing::{info, warn};

use crate::chain::register_node::submit_register_node;
use crate::chain::set_network_tls::submit_set_network_tls;
use crate::config::node::NodeConfig;
use crate::context::{fetch_network_params, AppContext, NodeContextBuilder, NodeStore};
use crate::core::error::NodeError;
use crate::core::restarts;

/// The lock file the reel keeps in a volume's root
const REEL_LOCK_FILE: &str = "reel.lock";

/// The extension of a reel segment file
const REEL_SEGMENT_EXTENSION: &str = "reel";

/// The file RocksDB keeps in every database directory
const ROCKS_CURRENT_FILE: &str = "CURRENT";

/// Whether a store root holds a reel volume
pub fn holds_reel_volume(root: &Path) -> bool {
    if root.join(REEL_LOCK_FILE).exists() {
        return true;
    }

    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    for entry in entries.flatten() {
        if entry.path().extension().is_some_and(|extension| extension == REEL_SEGMENT_EXTENSION) {
            return true;
        }
    }
    false
}

/// Whether a store root holds the two RocksDB volumes, or one of them
pub fn holds_rocks_store(root: &Path) -> bool {
    let meta = root.join(tape_store::config::META_SUBDIR).join(ROCKS_CURRENT_FILE);
    let bulk = root.join(tape_store::config::BULK_SUBDIR).join(ROCKS_CURRENT_FILE);
    meta.is_file() || bulk.is_file()
}

/// Refuse a store root that holds the other engine's store
///
/// The two engines keep their files under one root without touching each
/// other's. A node started on the wrong binary would open an empty store beside
/// the full one and sync everything again.
#[cfg(not(feature = "rocks"))]
fn refuse_other_engine(root: &Path) -> Result<(), NodeError> {
    match holds_rocks_store(root) {
        true => Err(NodeError::Store(format!(
            "store at {} holds a RocksDB store, and this binary serves the reel",
            root.display()
        ))),
        false => Ok(()),
    }
}

#[cfg(feature = "rocks")]
fn refuse_other_engine(root: &Path) -> Result<(), NodeError> {
    match holds_reel_volume(root) {
        true => Err(NodeError::Store(format!(
            "store at {} holds a reel volume, and this binary serves RocksDB",
            root.display()
        ))),
        false => Ok(()),
    }
}

#[cfg(not(feature = "rocks"))]
pub fn open_primary_store(config: &NodeConfig) -> Result<TapeStore<NodeStore>, NodeError> {
    let root = &config.store.path;
    refuse_other_engine(root)?;

    // The first open replays the tail of every unsealed segment and rebuilds the
    // resident index, so the gap between these two lines can run minutes.
    info!(
        root = %root.display(),
        requested = ?config.store.io_backend,
        sync_bytes = config.store.sync_bytes,
        reserve = ?config.store.reserve,
        "opening store",
    );
    let opened_at = Instant::now();

    let store = tape_store_reel::open_node_store(
        root,
        tape_store_reel::NodeStoreOptions {
            compaction_mbps: config.store.compaction_mb_per_sec,
            sync_bytes: config.store.sync_bytes,
            backend: config.store.io_backend,
            reserve: config.store.reserve,
            segment_bytes: config.store.segment_bytes,
        },
    )
    .map_err(|error| {
        NodeError::Store(format!(
            "failed to open storage (root={}): {error}",
            root.display()
        ))
    })?;

    // The backend that took the volume beside the one the config asked for. The
    // two differ whenever a ring was configured and the kernel would not give
    // one, and this line is where an operator finds out.
    info!(
        elapsed_ms = opened_at.elapsed().as_millis() as u64,
        requested = ?config.store.io_backend,
        serving = %store.inner().inner().serving_backend(),
        "store opened",
    );

    Ok(store)
}

/// The same store on RocksDB, two volumes under the one configured root
///
/// The reel's own knobs have no opposite number here and are ignored. Compaction
/// is paced the same on both volumes, since one root means one device.
#[cfg(feature = "rocks")]
pub fn open_primary_store(config: &NodeConfig) -> Result<TapeStore<NodeStore>, NodeError> {
    let root = &config.store.path;
    refuse_other_engine(root)?;

    let meta_dir = root.join(tape_store::config::META_SUBDIR);
    let bulk_dir = root.join(tape_store::config::BULK_SUBDIR);

    info!(
        root = %root.display(),
        compaction_mb_per_sec = config.store.compaction_mb_per_sec,
        "opening store",
    );
    let opened_at = Instant::now();

    let store = TapeStore::open_primary_split(
        &meta_dir,
        &bulk_dir,
        config.store.compaction_mb_per_sec,
        config.store.compaction_mb_per_sec,
    )
    .map_err(|error| {
        NodeError::Store(format!(
            "failed to open storage (root={}): {error}",
            root.display()
        ))
    })?;

    info!(
        elapsed_ms = opened_at.elapsed().as_millis() as u64,
        "store opened",
    );

    Ok(store)
}

/// Stamp a fresh store with the schema version, and refuse any other version
///
/// A store with no version key and no sync cursor is fresh. Any other store
/// at an older version goes through tape-migrate before this build runs on it.
pub fn ensure_schema_version<S: Store>(
    store: &TapeStore<S>,
) -> Result<(), NodeError> {
    let to_node_error = |error: TapeStoreError| {
        NodeError::Store(format!("schema version: {error}"))
    };
    let version = store.get_schema_version().map_err(to_node_error)?;
    let cursor = store.get_sync_cursor().map_err(to_node_error)?;

    if version.is_none() && cursor.is_none() {
        info!(version = SCHEMA_VERSION, "fresh store gets the schema version");
        return store.set_schema_version(SCHEMA_VERSION).map_err(to_node_error);
    }

    let found = version.unwrap_or_default();
    let advice = match found.cmp(&SCHEMA_VERSION) {
        Ordering::Equal => return Ok(()),
        Ordering::Less => "run tape-migrate",
        Ordering::Greater => "run a newer build",
    };
    let message = format!(
        "store is at schema version {found}, \
         this build needs {SCHEMA_VERSION}: {advice}"
    );
    Err(NodeError::Store(message))
}

/// Close the volume once every service has joined
///
/// Syncs the tails and journals, and trims each segment to its written end. A
/// failure is only logged, since the process is on its way out.
#[cfg(not(feature = "rocks"))]
pub fn close_primary_store(store: &TapeStore<NodeStore>) {
    let started = Instant::now();
    match store.inner().inner().close() {
        Ok(()) => info!(elapsed_ms = started.elapsed().as_millis() as u64, "store closed"),
        Err(error) => warn!(error = %error, "store close failed"),
    }
}

/// RocksDB closes itself when the last handle drops
#[cfg(feature = "rocks")]
pub fn close_primary_store(_store: &TapeStore<NodeStore>) {}

fn build_rpc_client(config: &NodeConfig) -> Result<RpcClient<SolanaRpc>, NodeError> {
    let rpc_config = RpcConfig {
        endpoints: config.solana.rpc.clone(),
        strategy: config.solana.rpc_strategy,
        ..RpcConfig::default()
    };

    #[cfg(feature = "metrics")]
    if config.metrics.enabled {
        return RpcClient::new_with_metrics(rpc_config).map_err(NodeError::from);
    }

    RpcClient::new(rpc_config).map_err(NodeError::from)
}

/// Bounds a single gateway upstream slice fetch so primary + previous-holder
/// fallback fit inside the gateway's HTTP request timeout while still giving
/// large slices room to stream on slower links.
fn gateway_get_slice_timeout(http_timeout_secs: u64) -> Duration {
    let bounded = (http_timeout_secs.saturating_sub(2) / 2)
        .clamp(5, 25)
        .min(http_timeout_secs.max(1));
    Duration::from_secs(bounded)
}

fn build_peer_api(
    config: &NodeConfig,
    kind: NodeKind,
    peer_manager: Arc<PeerManager>,
    tls_identity: Arc<Keypair>,
) -> Result<Arc<HttpApi>, NodeError> {
    // Storage nodes fetch slices only for recovery, where a slow holder that
    // keeps sending finishes (while `transfer_idle` stops stalled sockets).
    // Gateways serve bounded HTTP requests and may fall back to a previous
    // holder, so each upstream slice attempt stays well inside `http.timeout_secs`.
    let get_slice_timeout = match kind {
        NodeKind::Storage => tape_peer_http::TRANSFER_CEILING,
        NodeKind::Gateway => gateway_get_slice_timeout(config.http.timeout_secs),
    };
    let builder = tape_peer_http::HttpApiBuilder::new()
        .local_identity(tls_identity)
        .get_slice_timeout(get_slice_timeout);

    #[cfg(feature = "metrics")]
    if config.metrics.enabled {
        if let Some(registry) = tape_metrics::MetricsRegistry::get() {
            let metrics = Arc::new(
                tape_peer_http::ApiMetrics::new(registry.prometheus_registry()),
            );
            let api = builder.metrics(metrics).build(peer_manager)?;
            return Ok(Arc::new(api));
        }
    }

    let api = builder.build(peer_manager)?;
    Ok(Arc::new(api))
}

fn init_metrics(config: &NodeConfig) {
    #[cfg(feature = "metrics")]
    if config.metrics.enabled {
        tape_metrics::MetricsRegistry::init();
        tape_store_api::metrics::init_metrics();
        info!("prometheus metrics initialized");
        return;
    }

    #[cfg(not(feature = "metrics"))]
    if config.metrics.enabled {
        tracing::warn!(
            "metrics.enabled = true but binary was built without the 'metrics' feature"
        );
    }
}

/// Load the vote signing key for startup.
///
/// Storage nodes always require `node.vote_keypair` on disk. Gateways never
/// join a committee or cast votes, so when `node.vote_keypair` does not exist
/// on disk we default `vote_authority` to the gateway's own `identity` key
/// (existing gateway configs with a `vote.json` file continue to load it).
fn load_vote_keypair(
    config: &NodeConfig,
    kind: NodeKind,
    identity: &SigningKey,
) -> Result<SigningKey, NodeError> {
    if kind == NodeKind::Gateway && !config.node.vote_keypair.exists() {
        info!(
            path = %config.node.vote_keypair.display(),
            vote_authority = %identity.address(),
            "gateway vote_keypair not present; defaulting vote_authority to node identity"
        );
        return Ok(identity.clone());
    }
    config.load_vote_keypair()
}

pub async fn build_context(config: &NodeConfig, kind: NodeKind) -> Result<AppContext, NodeError> {
    let keypair = config.load_node_keypair()?;
    let vote_keypair = load_vote_keypair(config, kind, &keypair)?;
    let tls_keypair = config.load_or_generate_tls_keypair()?;

    init_metrics(config);

    let store = open_primary_store(config)?;
    // After the open, which is what creates the root the tally sits in.
    restarts::record(&config.store.path);
    ensure_schema_version(&store)?;

    let rpc = build_rpc_client(config)?;

    ensure_registered(
        config,
        kind,
        &rpc,
        &keypair,
        &vote_keypair,
        &tls_keypair,
    )
    .await?;

    let peer_manager = Arc::new(PeerManager::new());
    let tls_identity = Arc::new(tls_keypair);

    let api = build_peer_api(config, kind, peer_manager.clone(), tls_identity.clone())?;

    NodeContextBuilder::new(
        config.clone(),
        keypair,
        vote_keypair,
        tls_identity,
        store,
        rpc,
        peer_manager,
        api,
    )
    .build()
    .await
}

pub fn resolve_network_address(config: &NodeConfig) -> Result<NetworkAddress, NodeError> {
    if let Some(host) = &config.network.host {
        if let Ok(ip) = host.parse::<IpAddr>() {
            let addr = SocketAddr::new(ip, config.network.port);
            return Ok(NetworkAddress::from_socket_addr(addr));
        }

        return NetworkAddress::new_domain(host, config.network.port)
            .map_err(|error| NodeError::Config(format!("invalid network.host: {error}")));
    }

    if !config.http.listen.ip().is_unspecified() {
        return Ok(NetworkAddress::from_socket_addr(config.http.listen));
    }

    Err(NodeError::Config(
        "cannot determine advertised address: set network.host to an IP address or hostname \
         or use a concrete http.listen address"
            .into(),
    ))
}

async fn reconcile_network_tls<Blockchain: Rpc>(
    config: &NodeConfig,
    rpc: &RpcClient<Blockchain>,
    authority: &SigningKey,
    local_tls_pubkey: NetworkTlsPubkey,
    on_chain: NetworkTlsPubkey,
) -> Result<(), NodeError> {
    if on_chain == local_tls_pubkey {
        return Ok(());
    }

    if !config.https.auto_update {
        return Err(NodeError::Config(format!(
            "on-chain network_tls {on_chain} does not match local TLS keypair {local_tls_pubkey}; \
             rotate on-chain via `tape-ctl node set-tls` (SetNetworkTls), or enable https.auto_update to overwrite"
        )));
    }

    let (node_address, _) = node_pda(authority.address());

    info!(
        local = %local_tls_pubkey,
        on_chain = %on_chain,
        node = %node_address,
        "updating on-chain network_tls to match local keypair (https.auto_update=true)"
    );

    submit_set_network_tls(rpc, authority, node_address, local_tls_pubkey)
        .await
        .map_err(NodeError::Rpc)?;

    Ok(())
}

fn validate_node_metadata(
    node: &Node,
    config: &NodeConfig,
    vote_keypair: &SigningKey,
) -> Result<(), NodeError> {
    let local_vote_authority = vote_keypair.address();

    if node.metadata.vote_authority != local_vote_authority {
        return Err(NodeError::Config(
            "on-chain vote_authority does not match local vote keypair".into(),
        ));
    }

    let expected_address = resolve_network_address(config)?;
    if node.metadata.network_address != expected_address {
        return Err(NodeError::Config(
            "on-chain network address does not match config; \
             update on-chain address via `tape-ctl node set-address` (SetNetworkAddress) or fix config"
                .into(),
        ));
    }

    Ok(())
}

pub async fn ensure_registered<Blockchain: Rpc>(
    config: &NodeConfig,
    kind: NodeKind,
    rpc: &RpcClient<Blockchain>,
    keypair: &SigningKey,
    vote_keypair: &SigningKey,
    tls_keypair: &Keypair,
) -> Result<(), NodeError> {
    let authority = keypair.address();
    let local_tls_pubkey = NetworkTlsPubkey::new(tls_keypair.pubkey().to_bytes());

    match rpc.get_node(&authority).await {
        Ok(node) => {
            info!(authority = %authority, "node already registered on-chain");
            validate_node_metadata(&node, config, vote_keypair)?;
            reconcile_network_tls(
                config,
                rpc,
                keypair,
                local_tls_pubkey,
                node.metadata.network_tls,
            )
            .await?;
            return Ok(());
        }
        Err(RpcError::AccountNotFound(_)) => {}
        Err(err) => return Err(NodeError::Rpc(err)),
    }

    let network_address = resolve_network_address(config)?;
    let vote_authority = vote_keypair.address();

    let name = to_name(&config.node.name);
    let commission = config.node.commission;

    // A custom preset takes its profile from the chain the node is joining.
    let params = fetch_network_params(rpc).await?;
    let genesis = config
        .genesis_preset
        .config(&params)
        .map_err(|error| NodeError::Config(format!("genesis preset: {error}")))?;

    info!(
        name = %config.node.name,
        authority = %authority,
        vote_authority = %vote_authority,
        network_tls = %local_tls_pubkey,
        "registering node on-chain"
    );

    let result = submit_register_node(
        rpc,
        keypair,
        kind,
        name,
        commission,
        network_address,
        local_tls_pubkey,
        vote_authority,
        NodePreferences::from(&genesis),
    )
    .await;

    match result {
        Ok(txid) => {
            info!(%txid, "node registered successfully");
            Ok(())
        }
        Err(reg_err) => {
            // Registration failed, re-fetch to handle concurrent registration.
            match rpc.get_node(&authority).await {
                Ok(node) => {
                    info!("node appeared on-chain after failed registration tx");
                    validate_node_metadata(&node, config, vote_keypair)?;
                    if node.metadata.network_tls != local_tls_pubkey {
                        warn!(
                            on_chain = %node.metadata.network_tls,
                            local = %local_tls_pubkey,
                            "node appeared on-chain with different TLS key; attempting reconcile"
                        );
                        reconcile_network_tls(
                            config,
                            rpc,
                            keypair,
                            local_tls_pubkey,
                            node.metadata.network_tls,
                        )
                        .await?;
                    }
                    Ok(())
                }
                Err(_) => Err(NodeError::Rpc(reg_err)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;

    use tape_rpc_client::RpcClient;
    use tape_api::genesis::GenesisConfig;
    use tape_api::utils::to_name;
    use tape_core::system::{NodeKind, NodePreferences};
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_core::types::{BasisPoints, EpochNumber, SlotNumber};
    use tape_crypto::ed25519::Keypair;
    use tape_crypto::{SignatureScheme, SigningKey};
    use tape_store::ops::MetaOps;
    use tape_store::{TapeStore, SCHEMA_VERSION};
    use tape_store_memory::MemoryStore;

    use super::{
        ensure_registered, ensure_schema_version, resolve_network_address,
    };
    use crate::chain::register_node::submit_register_node;
    use crate::config::node::{GenesisPreset, NodeConfig};
    use crate::core::error::NodeError;
    use crate::harness::NodeHarness;

    fn tls_pubkey(kp: &Keypair) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new(kp.pubkey().to_bytes())
    }

    fn test_config_with_address(ip: [u8; 4], port: u16) -> NodeConfig {
        let mut config = NodeConfig::default();
        // The harness chain runs on simnet's epoch bounds, and the program
        // refuses a registration whose preferences fall outside them.
        config.genesis_preset = GenesisPreset::Simnet;
        config.node.name = "test-node".into();
        config.node.node_keypair = PathBuf::from("/dev/null");
        config.node.vote_keypair = PathBuf::from("/dev/null");
        config.solana.rpc = vec!["http://localhost:8899".into()];
        config.solana.start_slot = Some(SlotNumber(0));
        config.store.path = PathBuf::from("/tmp");
        config.network.host = Some(format!(
            "{}.{}.{}.{}",
            ip[0], ip[1], ip[2], ip[3]
        ));
        config.network.port = port;
        config
    }

    // the node's own store opens on the reel, under the shipped defaults
    #[cfg(not(feature = "rocks"))]
    #[test]
    fn opens_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = NodeConfig::default();
        config.store.path = dir.path().join("volume");

        let store = super::open_primary_store(&config).expect("open the node store");
        let opened = store.inner().inner().engine().config();

        assert!(opened.map_above.is_none());
        assert_eq!(
            opened.sync,
            reel::SyncPolicy::Bytes(reel::ByteCount::from_bytes(16 * 1024 * 1024)),
        );
    }

    // a rocks build puts its two volumes under the one configured root
    #[cfg(feature = "rocks")]
    #[test]
    fn opens_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = NodeConfig::default();
        config.store.path = dir.path().join("volume");

        super::open_primary_store(&config).expect("open the node store");

        assert!(config.store.path.join(tape_store::config::META_SUBDIR).is_dir());
        assert!(config.store.path.join(tape_store::config::BULK_SUBDIR).is_dir());
    }

    // each engine's files are told apart, and an empty root holds neither
    #[test]
    fn engine_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let empty = dir.path().join("empty");
        let locked = dir.path().join("locked");
        let segmented = dir.path().join("segmented");
        let rocks = dir.path().join("rocks");
        let meta = rocks.join(tape_store::config::META_SUBDIR);
        for root in [&empty, &locked, &segmented, &meta] {
            std::fs::create_dir_all(root).expect("root");
        }
        std::fs::write(locked.join("reel.lock"), b"").expect("lock");
        std::fs::write(segmented.join("000001.reel"), b"").expect("segment");
        std::fs::write(meta.join("CURRENT"), b"").expect("current");

        assert!(!super::holds_reel_volume(&empty) && !super::holds_rocks_store(&empty));
        assert!(super::holds_reel_volume(&locked) && !super::holds_rocks_store(&locked));
        assert!(super::holds_reel_volume(&segmented));
        assert!(super::holds_rocks_store(&rocks) && !super::holds_reel_volume(&rocks));
    }

    // the reel build refuses a root a RocksDB node wrote, and leaves it alone
    #[cfg(not(feature = "rocks"))]
    #[test]
    fn refuses_rocks_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = NodeConfig::default();
        config.store.path = dir.path().join("volume");
        let meta = config.store.path.join(tape_store::config::META_SUBDIR);
        std::fs::create_dir_all(&meta).expect("meta");
        std::fs::write(meta.join("CURRENT"), b"").expect("current");

        let opened = super::open_primary_store(&config);

        assert!(opened.is_err_and(|error| error.to_string().contains("RocksDB")));
        assert!(!super::holds_reel_volume(&config.store.path));
    }

    // the RocksDB build refuses a root a reel node wrote, and leaves it alone
    #[cfg(feature = "rocks")]
    #[test]
    fn refuses_reel_volume() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = NodeConfig::default();
        config.store.path = dir.path().join("volume");
        std::fs::create_dir_all(&config.store.path).expect("volume");
        std::fs::write(config.store.path.join("reel.lock"), b"").expect("lock");

        let opened = super::open_primary_store(&config);

        assert!(opened.is_err_and(|error| error.to_string().contains("reel")));
        assert!(!super::holds_rocks_store(&config.store.path));
    }

    // a fresh store gets the schema version this build needs
    #[test]
    fn fresh_store() {
        let store = TapeStore::new(MemoryStore::new());

        ensure_schema_version(&store).expect("fresh store starts");

        let version = store.get_schema_version().expect("read version");
        assert_eq!(version, Some(SCHEMA_VERSION));
    }

    // a store that has synced and holds no version is sent to tape-migrate
    #[test]
    fn unversioned_store() {
        let store = TapeStore::new(MemoryStore::new());
        store.set_sync_cursor(SlotNumber(100), None).expect("set cursor");

        let refused = ensure_schema_version(&store).expect_err("refused");

        assert!(refused.to_string().contains("run tape-migrate"));
        assert!(store.get_schema_version().expect("read version").is_none());
    }

    // a store at this build's version starts
    #[test]
    fn matching_version() {
        let store = TapeStore::new(MemoryStore::new());
        store.set_sync_cursor(SlotNumber(100), None).expect("set cursor");
        store.set_schema_version(SCHEMA_VERSION).expect("set version");

        ensure_schema_version(&store).expect("matching store starts");
    }

    // -- resolve_network_address tests --

    #[test]
    fn resolves_host_ip() {
        let config = test_config_with_address([10, 0, 0, 1], 443);
        let addr = resolve_network_address(&config).expect("resolve");
        let expected = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );
        assert_eq!(addr, expected);
    }

    #[test]
    fn resolves_hostname_host() {
        let mut config = NodeConfig::default();
        config.node.name = "test".into();
        config.network.host = Some("example.com".into());
        config.network.port = 443;

        let addr = resolve_network_address(&config).expect("resolve");
        let expected = NetworkAddress::new_domain("example.com", 443).expect("domain");
        assert_eq!(addr, expected);
    }

    #[test]
    fn resolves_listen_fallback() {
        let mut config = NodeConfig::default();
        config.node.name = "test".into();
        config.network.host = None;
        config.http.listen = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            3000,
        );
        let addr = resolve_network_address(&config).expect("resolve");
        let expected = NetworkAddress::from_socket_addr(config.http.listen);
        assert_eq!(addr, expected);
    }

    #[test]
    fn rejects_unspecified_address() {
        let mut config = NodeConfig::default();
        config.node.name = "test".into();
        config.network.host = None;
        config.http.listen = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            3000,
        );
        let err = resolve_network_address(&config).unwrap_err();
        assert!(matches!(err, NodeError::Config(_)));
    }

    // -- ensure_registered tests --

    async fn register_fresh_node(
        harness: &NodeHarness,
        keypair: &SigningKey,
        vote_keypair: &SigningKey,
        address: NetworkAddress,
        tls_pubkey: NetworkTlsPubkey,
    ) {
        let authority = keypair.address().into();
        harness
            .rpc()
            .airdrop(&authority, 10_000_000_000)
            .expect("airdrop");

        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        submit_register_node(
            &rpc,
            keypair,
            NodeKind::Storage,
            to_name("test-node"),
            BasisPoints(0),
            address,
            tls_pubkey,
            vote_keypair.address(),
            NodePreferences::from(&GenesisConfig::simnet()),
        )
        .await
        .expect("register node");
    }

    #[tokio::test]
    async fn registers_new_node() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let authority = keypair.address().into();
        harness
            .rpc()
            .airdrop(&authority, 10_000_000_000)
            .expect("airdrop");

        let vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let tls = Keypair::new(&mut rng);
        let config = test_config_with_address([10, 0, 0, 1], 443);
        let rpc = RpcClient::from_rpc(harness.rpc().clone());

        ensure_registered(&config, NodeKind::Storage, &rpc, &keypair, &vote, &tls)
            .await
            .expect("ensure_registered");

        let node = rpc.get_node(&keypair.address()).await.expect("get node");
        assert_eq!(node.metadata.vote_authority, vote.address());
        assert_eq!(node.metadata.network_tls, tls_pubkey(&tls));
    }

    // Existing node registration is skipped when the TLS key matches.
    #[tokio::test]
    async fn skips_matching_tls() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let tls = Keypair::new(&mut rng);
        let address = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );

        register_fresh_node(
            &harness,
            &keypair,
            &vote,
            address,
            tls_pubkey(&tls),
        )
        .await;

        let config = test_config_with_address([10, 0, 0, 1], 443);
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        ensure_registered(&config, NodeKind::Storage, &rpc, &keypair, &vote, &tls)
            .await
            .expect("ensure_registered idempotent");
    }

    // Mismatched network TLS key is auto-updated when enabled.
    #[tokio::test]
    async fn auto_updates_tls_mismatch() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let old_tls = Keypair::new(&mut rng);
        let new_tls = Keypair::new(&mut rng);
        let address = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );

        register_fresh_node(
            &harness,
            &keypair,
            &vote,
            address,
            tls_pubkey(&old_tls),
        )
        .await;

        let mut config = test_config_with_address([10, 0, 0, 1], 443);
        config.https.auto_update = true;
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        ensure_registered(&config, NodeKind::Storage, &rpc, &keypair, &vote, &new_tls)
            .await
            .expect("auto-update");

        let node = rpc.get_node(&keypair.address()).await.expect("get node");
        assert_eq!(node.metadata.network_tls, tls_pubkey(&new_tls));
    }

    // Mismatched network TLS key fails startup when auto-update is disabled.
    #[tokio::test]
    async fn rejects_tls_mismatch() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let old_tls = Keypair::new(&mut rng);
        let new_tls = Keypair::new(&mut rng);
        let address = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );

        register_fresh_node(
            &harness,
            &keypair,
            &vote,
            address,
            tls_pubkey(&old_tls),
        )
        .await;

        let mut config = test_config_with_address([10, 0, 0, 1], 443);
        config.https.auto_update = false;
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        let err = ensure_registered(&config, NodeKind::Storage, &rpc, &keypair, &vote, &new_tls)
            .await
            .unwrap_err();

        match err {
            NodeError::Config(msg) => assert!(msg.contains("network_tls")),
            other => panic!("expected Config error, got: {other}"),
        }
    }

    #[tokio::test]
    async fn rejects_vote_authority_mismatch() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let vote_original = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let tls = Keypair::new(&mut rng);
        let address = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );

        register_fresh_node(
            &harness,
            &keypair,
            &vote_original,
            address,
            tls_pubkey(&tls),
        )
        .await;

        let vote_different = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let config = test_config_with_address([10, 0, 0, 1], 443);
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        let err = ensure_registered(
            &config,
            NodeKind::Storage,
            &rpc,
            &keypair,
            &vote_different,
            &tls,
        )
        .await
        .unwrap_err();

        match err {
            NodeError::Config(msg) => assert!(msg.contains("vote_authority")),
            other => panic!("expected Config error, got: {other}"),
        }
    }

    #[tokio::test]
    async fn rejects_address_mismatch() {
        let harness = NodeHarness::builder()
            .nodes(20)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");

        let mut rng = rand::thread_rng();
        let keypair = SigningKey::generate(SignatureScheme::Ed25519).expect("keypair");
        let vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let tls = Keypair::new(&mut rng);
        let address = NetworkAddress::from_socket_addr(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443),
        );

        register_fresh_node(
            &harness,
            &keypair,
            &vote,
            address,
            tls_pubkey(&tls),
        )
        .await;

        let config = test_config_with_address([10, 0, 0, 2], 443);
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        let err = ensure_registered(&config, NodeKind::Storage, &rpc, &keypair, &vote, &tls)
            .await
            .unwrap_err();

        match err {
            NodeError::Config(msg) => assert!(msg.contains("network address")),
            other => panic!("expected Config error, got: {other}"),
        }
    }

    #[test]
    fn build_peer_api_bounds_gateway_slice_timeout() {
        let mut rng = rand::thread_rng();
        let tls = std::sync::Arc::new(Keypair::new(&mut rng));
        let peers = std::sync::Arc::new(tape_peer_manager::PeerManager::new());

        let mut config = NodeConfig::default();
        config.http.timeout_secs = 30;
        let storage_api = super::build_peer_api(&config, NodeKind::Storage, peers.clone(), tls.clone())
            .expect("storage api");
        assert_eq!(storage_api.get_slice_timeout, tape_peer_http::TRANSFER_CEILING);

        let gateway_30 = super::build_peer_api(&config, NodeKind::Gateway, peers.clone(), tls.clone())
            .expect("gateway api 30s");
        assert_eq!(gateway_30.get_slice_timeout, std::time::Duration::from_secs(14));

        config.http.timeout_secs = 60;
        let gateway_60 = super::build_peer_api(&config, NodeKind::Gateway, peers.clone(), tls.clone())
            .expect("gateway api 60s");
        assert_eq!(gateway_60.get_slice_timeout, std::time::Duration::from_secs(25));

        config.http.timeout_secs = 10;
        let gateway_10 = super::build_peer_api(&config, NodeKind::Gateway, peers.clone(), tls.clone())
            .expect("gateway api 10s");
        assert_eq!(gateway_10.get_slice_timeout, std::time::Duration::from_secs(5));

        config.http.timeout_secs = 3;
        let gateway_3 = super::build_peer_api(&config, NodeKind::Gateway, peers, tls)
            .expect("gateway api 3s");
        assert_eq!(gateway_3.get_slice_timeout, std::time::Duration::from_secs(3));
    }

    #[test]
    fn gateway_vote_keypair_defaults_to_identity_when_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_vote = dir.path().join("missing-vote.json");
        let identity = SigningKey::generate(SignatureScheme::Ed25519).expect("identity");

        let mut config = NodeConfig::default();
        config.node.vote_keypair = missing_vote;

        // Gateway falls back to identity when vote.json is absent.
        let gw_vote = super::load_vote_keypair(&config, NodeKind::Gateway, &identity)
            .expect("gateway fallback");
        assert_eq!(gw_vote.address(), identity.address());

        // Storage node still requires vote.json on disk.
        let storage_err = super::load_vote_keypair(&config, NodeKind::Storage, &identity)
            .expect_err("storage requires vote keypair");
        assert!(matches!(storage_err, NodeError::Keypair(_)));

        // Existing gateway configs with a vote.json continue loading it.
        let explicit_vote = SigningKey::generate(SignatureScheme::Ed25519).expect("vote");
        let vote_path = dir.path().join("vote.json");
        explicit_vote.write_keypair_file(&vote_path).expect("write vote");
        config.node.vote_keypair = vote_path;

        let loaded = super::load_vote_keypair(&config, NodeKind::Gateway, &identity)
            .expect("gateway loads explicit vote.json");
        assert_eq!(loaded.address(), explicit_vote.address());
    }
}
