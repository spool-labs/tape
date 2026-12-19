use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::watch::Receiver;

use tape_peer_manager::{PeerManager, PeerManagerError};
use tape_peer_http::HttpApi;
use tape_rpc::Rpc;
use tape_rpc_client::RpcClient;
use tape_rpc_solana::SolanaRpc;
#[cfg(not(feature = "rocks"))]
use tape_store_reel::ReelStore;
use tape_store_api::{DiskVolume, Store};
#[cfg(feature = "rocks")]
use tape_store_rocks::SplitStore;
use tape_api::program::tapedrive::node_pda;
use tape_core::prelude::{EpochPhase, NetworkParams, NodeId, NodeStatus, SpoolIndex};
use tape_core::types::coin::SOL;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_crypto::prelude::{Address, Keypair, Signature};
use tape_crypto::ed25519::Pubkey;
use tape_observe_api::SpoolProgress;
use tape_protocol::{Api, ProtocolState};
use tape_store::{TapeStore, ops::MetaOps};

use crate::config::node::NodeConfig;
use crate::core::bootstrap::BootstrapBus;
use crate::core::error::NodeError;
use crate::core::ingest::{IngestBus, IngestState};
use crate::core::metrics::NodeMetrics;
use crate::core::state::StateBus;
use crate::core::store_epoch::StoreEpoch;
use crate::features::blacklist::BlacklistCache;
use crate::features::block::handle::BlockHandle;
use crate::features::ingest::pending_tracks::PendingTracks;
use crate::features::challenge::handle::ChallengeHandle;
use crate::features::http::admission::AdmissionLimiter;

/// The store the node was built against, the reel unless `rocks` was asked for
#[cfg(not(feature = "rocks"))]
pub type NodeStore = ReelStore;

#[cfg(feature = "rocks")]
pub type NodeStore = SplitStore;

pub type AppContext = Arc<NodeContext<NodeStore, HttpApi, SolanaRpc>>;

pub struct NodeContext<Db: Store, Cluster: Api, Blockchain: Rpc> {
    pub config: Arc<NodeConfig>,
    pub store: Arc<TapeStore<Db>>,
    pub rpc: Arc<RpcClient<Blockchain>>,
    pub state: StateBus,
    pub store_epoch: StoreEpoch,
    pub ingest: IngestBus,
    pub bootstrap: BootstrapBus,
    pub pending: Arc<PendingTracks>,
    pub blacklist: Arc<BlacklistCache>,
    pub peer_manager: Arc<PeerManager>,
    pub api: Arc<Cluster>,
    pub admission: Arc<AdmissionLimiter>,
    pub challenge: Arc<ChallengeHandle>,
    pub blocks: Arc<BlockHandle>,
    pub metrics: NodeMetrics,

    node_id: NodeId,
    node_address: Address,
    params: NetworkParams,
    keypair: Arc<Keypair>,
    vote_keypair: Arc<Keypair>,
    tls_keypair: Arc<Keypair>,
    reclaim_pending: AtomicBool,
    fee_payer_balance: AtomicU64,
    vote_payer_balance: AtomicU64,
    spool_progress: RwLock<Option<SpoolProgress>>,
}

/// Sentinel for a balance the monitor has not sampled yet
const UNSAMPLED_BALANCE: u64 = u64::MAX;

impl<Db: Store, Cluster: Api, Blockchain: Rpc> NodeContext<Db, Cluster, Blockchain> {
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn node_address(&self) -> Address {
        self.node_address
    }

    /// The network's profile, trust model and thresholds.
    pub fn params(&self) -> &NetworkParams {
        &self.params
    }

    pub fn pubkey(&self) -> Pubkey {
        self.keypair.pubkey()
    }

    pub fn signer(&self) -> &Keypair {
        self.keypair.as_ref()
    }

    pub fn sign(&self, message: &[u8]) -> Signature {
        self.keypair.sign(message)
    }

    pub fn vote_keypair(&self) -> &Keypair {
        self.vote_keypair.as_ref()
    }

    pub fn vote_authority(&self) -> Address {
        self.vote_keypair.address()
    }

    pub fn tls_keypair(&self) -> &Keypair {
        self.tls_keypair.as_ref()
    }

    pub fn tls_pubkey(&self) -> NetworkTlsPubkey {
        NetworkTlsPubkey::new(self.tls_keypair.pubkey().to_bytes())
    }

    pub fn state(&self) -> Arc<ProtocolState> {
        self.state.current()
    }

    pub fn phase(&self) -> EpochPhase {
        self.state().phase()
    }

    pub fn set_state(&self, state: ProtocolState) -> Result<(), NodeError> {
        self.state.publish(state)
    }

    pub fn update_phase(&self, phase: EpochPhase) -> Result<(), NodeError> {
        let mut state = (*self.state()).clone();
        state.current.epoch.state.phase = phase as u64;
        self.set_state(state)
    }

    pub fn subscribe_state(&self) -> Receiver<Arc<ProtocolState>> {
        self.state.subscribe()
    }

    pub fn ingest_state(&self) -> IngestState {
        self.ingest.current()
    }

    pub fn subscribe_ingest(&self) -> Receiver<IngestState> {
        self.ingest.subscribe()
    }

    pub fn is_at_tip(&self) -> bool {
        self.ingest.is_at_tip()
    }

    /// Current time in unix seconds as the chain sees it
    ///
    /// The timestamp of the latest dispatched block, or the wall clock until
    /// one arrives. Epoch gates compare against on-chain timestamps, so they
    /// must use this rather than a local clock that can drift from the cluster.
    pub fn chain_now(&self) -> i64 {
        self.ingest.progress().chain_time().unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        })
    }

    /// Add the holders the peer directory does not know, then load live `Node`
    /// accounts for self, holders, and replay-discovered registered nodes via
    /// batched `getMultipleAccounts`.
    ///
    /// A Node account that loads replaces the entry. A peer the directory
    /// knows keeps its entry until then, since an address or key patched from
    /// an instruction is newer than the Group entry. When the load fails, a
    /// holder the directory did not know stays reachable at its Group entry.
    pub async fn refresh_peers(&self) -> Result<(), PeerManagerError> {
        self.peer_manager.add_unknown_holders(&self.state());
        let mut registered = match self.store.registered_nodes() {
            Ok(nodes) => nodes,
            Err(error) => {
                tracing::warn!(%error, "failed to list registered nodes from store; hydrating cached peers only");
                Vec::new()
            }
        };
        registered.push(self.node_address);
        self.peer_manager
            .refresh_nodes_by_address(&self.rpc, &registered)
            .await
    }

    pub fn node_status(&self) -> NodeStatus {
        let state = self.state();
        let in_committee = state.find_holder(self.node_address).is_some();
        let bootstrap_in_next = state.current.holder_count() == 0
            && state.next_joined.get(self.node_address).is_some();

        if in_committee || bootstrap_in_next {
            NodeStatus::Active
        } else {
            NodeStatus::Standby
        }
    }

    pub fn my_spools(&self) -> HashSet<SpoolIndex> {
        let state = self.state();
        match state.find_holder(self.node_address) {
            Some(_) => state.member_spools(self.node_address).into_iter().collect(),
            None => HashSet::new(),
        }
    }

    pub fn is_reclaim_pending(&self) -> bool {
        self.reclaim_pending.load(Ordering::Relaxed)
    }

    pub fn set_reclaim_pending(&self, is_pending: bool) {
        self.reclaim_pending.store(is_pending, Ordering::Relaxed);
    }

    /// Last observed fee payer balance
    ///
    /// Sampled off the request path by the balance monitor, so this is stale by
    /// up to one refresh interval. There is no reading until the first sample
    /// lands, which keeps an unsampled node distinguishable from one that is
    /// actually broke.
    pub fn fee_payer_balance(&self) -> Option<SOL> {
        match self.fee_payer_balance.load(Ordering::Relaxed) {
            UNSAMPLED_BALANCE => None,
            lamports => Some(SOL(lamports)),
        }
    }

    /// Record a fresh sample from the balance monitor
    pub fn set_fee_payer_balance(&self, balance: SOL) {
        self.fee_payer_balance.store(balance.0, Ordering::Relaxed);
    }

    /// Last observed vote authority (`vote.json`) balance
    ///
    /// Sampled alongside `fee_payer_balance` by the balance monitor because
    /// `vote.json` pays transaction fees for `ProposeBlock` and governance
    /// `Vote*` transactions.
    pub fn vote_payer_balance(&self) -> Option<SOL> {
        match self.vote_payer_balance.load(Ordering::Relaxed) {
            UNSAMPLED_BALANCE => None,
            lamports => Some(SOL(lamports)),
        }
    }

    /// Record a fresh vote authority balance sample from the balance monitor
    pub fn set_vote_payer_balance(&self, balance: SOL) {
        self.vote_payer_balance.store(balance.0, Ordering::Relaxed);
    }

    /// Last sampled spool sync/repair progress across owned live spools
    pub fn spool_progress(&self) -> Option<SpoolProgress> {
        *self.spool_progress.read().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Record a fresh sample from the spool progress sampler
    pub fn set_spool_progress(&self, progress: SpoolProgress) {
        *self.spool_progress.write().unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(progress);
    }

    /// Whether new uploads should be rejected because a volume is low on space.
    ///
    /// Disabled (always false) unless a free-space floor is configured.
    pub fn is_write_throttled(&self) -> bool {
        let min_free = self.config.store.min_free_bytes;
        if min_free == 0 {
            return false;
        }
        match self.store.inner().inner().disk_volumes() {
            Ok(volumes) => volume_below_threshold(&volumes, min_free),
            Err(_) => false,
        }
    }
}

/// Whether any volume's free space sits below the configured floor. A zero
/// floor or an unknown free figure never throttles.
fn volume_below_threshold(volumes: &[DiskVolume], min_free: u64) -> bool {
    if min_free == 0 {
        return false;
    }
    volumes
        .iter()
        .any(|volume| volume.free_bytes.is_some_and(|free| free < min_free))
}

/// Read the profile, trust model and thresholds the chain was created with.
pub async fn fetch_network_params<Blockchain: Rpc>(
    rpc: &RpcClient<Blockchain>,
) -> Result<NetworkParams, NodeError> {
    let system = rpc.get_system().await?;
    system.params().map_err(|_| {
        NodeError::Config(
            "the chain's system account holds no valid encoding profile and trust model".into(),
        )
    })
}

pub struct NodeContextBuilder<Db: Store, Cluster: Api, Blockchain: Rpc> {
    config: NodeConfig,
    keypair: Keypair,
    vote_keypair: Keypair,
    tls_keypair: Arc<Keypair>,
    store: TapeStore<Db>,
    rpc: RpcClient<Blockchain>,
    peer_manager: Arc<PeerManager>,
    api: Arc<Cluster>,
}

impl<Db: Store, Cluster: Api, Blockchain: Rpc> NodeContextBuilder<Db, Cluster, Blockchain> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: NodeConfig,
        keypair: Keypair,
        vote_keypair: Keypair,
        tls_keypair: Arc<Keypair>,
        store: TapeStore<Db>,
        rpc: RpcClient<Blockchain>,
        peer_manager: Arc<PeerManager>,
        api: Arc<Cluster>,
    ) -> Self {
        Self {
            config,
            keypair,
            vote_keypair,
            tls_keypair,
            store,
            rpc,
            peer_manager,
            api,
        }
    }

    async fn resolve_node_id(
        rpc: &RpcClient<Blockchain>,
        keypair: &Keypair,
    ) -> Result<NodeId, NodeError> {
        let authority = keypair.address();
        let node = rpc.get_node(&authority).await?;
        Ok(node.id)
    }

    pub async fn build(self) -> Result<Arc<NodeContext<Db, Cluster, Blockchain>>, NodeError> {
        self.config
            .validate()
            .map_err(|error| NodeError::Config(error.to_string()))?;

        let node_id = Self::resolve_node_id(&self.rpc, &self.keypair).await?;
        let params = fetch_network_params(&self.rpc).await?;
        let (node_address, _) = node_pda(self.keypair.address());
        let is_tapesvm = self.rpc.rpc().is_tapesvm().await;
        let admitted = self.config.http.admission(is_tapesvm);
        tracing::info!(is_tapesvm, ?admitted, "http admission resolved");
        let admission = Arc::new(AdmissionLimiter::new(admitted));

        self.store
            .set_node_id(node_id)
            .map_err(|error| NodeError::Store(format!("set_node_id: {error}")))?;

        self.store
            .set_node_address(node_address)
            .map_err(|error| NodeError::Store(format!("set_node_address: {error}")))?;

        let challenge = ChallengeHandle::new(
            node_address,
            params.profile,
            self.config.challenge_enabled(),
        );
        let vote_keypair = Arc::new(self.vote_keypair);
        let blocks = Arc::new(BlockHandle::new(
            node_address,
            Arc::clone(&vote_keypair),
            params.thresholds.certify as u8,
        ));

        Ok(Arc::new(NodeContext {
            node_id,
            node_address,
            params,
            config: Arc::new(self.config),
            keypair: Arc::new(self.keypair),
            vote_keypair,
            tls_keypair: self.tls_keypair,
            store: Arc::new(self.store),
            rpc: Arc::new(self.rpc),
            state: StateBus::default(),
            store_epoch: StoreEpoch::default(),
            ingest: IngestBus::default(),
            bootstrap: BootstrapBus::default(),
            pending: Arc::new(PendingTracks::new()),
            blacklist: Arc::new(BlacklistCache::default()),
            peer_manager: self.peer_manager,
            api: self.api,
            admission,
            challenge: Arc::new(challenge),
            blocks,
            metrics: NodeMetrics,
            reclaim_pending: AtomicBool::new(false),
            fee_payer_balance: AtomicU64::new(UNSAMPLED_BALANCE),
            vote_payer_balance: AtomicU64::new(UNSAMPLED_BALANCE),
            spool_progress: RwLock::new(None),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use tape_peer_manager::{PeerManager, PeerNode};
    use peer_memory::MemoryApi;
    use tape_rpc_client::RpcClient;
    use tape_store_memory::MemoryStore;
    use tape_api::program::tapedrive;
    use tape_api::state::AccountType;
    use tape_chain_harness::ChainHarness;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::{EpochNumber, SlotNumber};
    use tape_crypto::address::Address;
    use tape_crypto::ed25519::Keypair;
    use tape_store::ops::MetaOps;
    use tape_store::TapeStore;

    use super::{volume_below_threshold, NodeConfig, NodeContextBuilder};
    use crate::harness::NodeHarness;
    use tape_store_api::{DiskVolume, StoreVolume};

    fn volume(role: StoreVolume, free: Option<u64>) -> DiskVolume {
        DiskVolume { volume: role, used_bytes: 0, free_bytes: free }
    }

    // a volume below the floor throttles, zero floor or unknown free never does
    #[test]
    fn throttle_thresholds() {
        let volumes = vec![volume(StoreVolume::Bulk, Some(500))];

        assert!(!volume_below_threshold(&volumes, 0));
        assert!(volume_below_threshold(&volumes, 1_000));
        assert!(!volume_below_threshold(&volumes, 400));
        assert!(!volume_below_threshold(&[volume(StoreVolume::Bulk, None)], 1_000));
    }

    #[tokio::test]
    async fn resolves_identity() {
        let harness = ChainHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let node = harness.node(7);
        let store = TapeStore::new(MemoryStore::new());
        let rpc = RpcClient::from_rpc(harness.rpc().clone());
        let mut rng = rand::thread_rng();
        let tls = Arc::new(Keypair::new(&mut rng));
        let ctx = NodeContextBuilder::new(
            test_config(),
            clone_keypair(node.keypair()),
            clone_keypair(node.vote_keypair()),
            tls,
            store,
            rpc,
            Arc::new(PeerManager::new()),
            Arc::new(MemoryApi::noop()),
        )
        .build()
        .await
        .expect("build context");

        assert_eq!(ctx.node_id(), node.node_id);
        assert_eq!(ctx.node_address(), node.node_address.into());
        assert_eq!(ctx.store.get_node_id().expect("get node id"), Some(node.node_id));
        assert_eq!(
            ctx.store.get_node_address().expect("get node address"),
            Some(node.node_address.into())
        );
    }

    // a failed Node account load leaves the holders in the directory
    #[tokio::test]
    async fn holders_without_nodes() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(7);
        let state = ctx.state();
        assert!(state.current.holder_count() > 0);
        assert_eq!(ctx.peer_manager.count(), 0);

        // one account the Node batch can't decode fails the whole load
        let bad = Address::new_unique();
        ctx.store
            .add_registered_node(bad)
            .expect("register bad node");
        harness
            .rpc()
            .set_account_data(bad, tapedrive::ID, &[AccountType::Node as u8])
            .expect("write a short node account");

        assert!(ctx.refresh_peers().await.is_err());

        for holder in state.current.holders() {
            assert!(ctx.peer_manager.contains(holder.node), "holder {}", holder.node);
        }
    }

    // an address patched from an instruction outlives a refresh whose Node
    // account load fails, and a holder the directory did not know is added
    #[tokio::test]
    async fn keeps_patched_peer() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(7);
        let state = ctx.state();
        let patched: Address = harness.node(0).node_address.into();
        let unknown: Address = harness.node(1).node_address.into();
        let moved = NetworkAddress::new_ipv4([127, 0, 0, 1], 9001);
        let entry = state.find_holder(patched).expect("holder");
        assert_ne!(entry.network_address, moved);
        assert!(state.find_holder(unknown).is_some());

        let mut peer = PeerNode::from_holder(entry);
        peer.network_address = moved;
        ctx.peer_manager.add_peer(peer);
        let bad = Address::new_unique();
        ctx.store
            .add_registered_node(bad)
            .expect("register bad node");
        harness
            .rpc()
            .set_account_data(bad, tapedrive::ID, &[AccountType::Node as u8])
            .expect("write a short node account");

        assert!(ctx.refresh_peers().await.is_err());

        assert_eq!(ctx.peer_manager.resolve(patched), Some(moved));
        assert!(ctx.peer_manager.contains(unknown));
    }

    // a Node account that loads replaces what the Group entry said
    #[tokio::test]
    async fn node_account_wins() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(3))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(7);
        let holder: Address = harness.node(0).node_address.into();
        let authority = harness.node(0).authority.into();
        let moved = NetworkAddress::new_ipv4([127, 0, 0, 1], 9001);
        let mut account = ctx.rpc.get_node(&authority).await.expect("fetch node");
        account.metadata.network_address = moved;
        harness
            .rpc()
            .set_account_data(holder, tapedrive::ID, &account.pack())
            .expect("write node account");
        let entry = ctx.state().find_holder(holder).copied().expect("holder");
        assert_ne!(entry.network_address, moved);

        ctx.refresh_peers().await.expect("refresh peers");

        let peer = ctx.peer_manager.get(holder).expect("peer");
        assert_eq!(peer.network_address, moved);
        assert_eq!(peer.stake, account.pool.stake);
    }

    fn clone_keypair(keypair: &solana_keypair::Keypair) -> Keypair {
        Keypair::from_solana_keypair(keypair).expect("clone keypair")
    }

    fn test_config() -> NodeConfig {
        let mut config = NodeConfig::default();
        config.node.node_keypair = PathBuf::from("/dev/null");
        config.node.vote_keypair = PathBuf::from("/dev/null");
        config.solana.rpc = vec!["http://localhost:8899".into()];
        config.solana.start_slot = Some(SlotNumber(0));
        config.store.path = PathBuf::from("/tmp");
        config
    }
}
