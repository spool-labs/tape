use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::future::join_all;
use nix::sys::signal::Signal;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tape_store_reel::Reserve;
use tape_store_api::{Column, Store};
use tape_core::types::EpochNumber;
use tape_node::core::startup::holds_rocks_store;
use tape_sdk::keys::helpers::load_solana_keypair;
use tape_store::columns::SliceCol;
use tracing::{debug, info};

use crate::chain::ChainManager;
use crate::config::LocalnetConfig;
use crate::observer::NodeRef;
use crate::process::{ProcessSupervisor, RemoveNodeError, write_solana_keypair};

pub struct Orchestrator {
    config: LocalnetConfig,
    chain: Arc<ChainManager>,
    processes: ProcessSupervisor,
    stalled: HashSet<usize>,
    flapping: HashSet<usize>,
    flap_paused: HashSet<usize>,
}

struct NodeSetupContext {
    id: usize,
    authority_pubkey: Pubkey,
    vote_authority_pubkey: Pubkey,
    authority_keypair: Keypair,
}

impl Orchestrator {
    pub fn new(config: LocalnetConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir)
            .with_context(|| format!("create localnet data dir: {}", config.data_dir.display()))?;

        let admin_path = config.data_dir.join("admin.json");
        let (admin, created) = load_or_create_admin_keypair(&admin_path)?;
        if created {
            info!(admin = %admin.pubkey(), path = %admin_path.display(), "created localnet admin keypair");
        } else {
            info!(admin = %admin.pubkey(), path = %admin_path.display(), "loaded localnet admin keypair");
        }

        let genesis = config
            .genesis()
            .map_err(|error| anyhow::anyhow!("localnet profile: {error}"))?;
        info!(profile = %genesis.profile, trust_model = %genesis.trust_model, "localnet genesis");
        let chain =
            ChainManager::new(&config.rpc_url, admin, genesis).context("create chain manager")?;

        let mut processes = ProcessSupervisor::new(
            config.node_binary.clone(),
            config.node_binary_overrides.clone(),
            config.data_dir.clone(),
            config.rpc_url.clone(),
            config.base_port,
            config.is_admission_open,
            config.is_challenge_enabled,
        );
        let existing_nodes = processes
            .load_existing_nodes()
            .context("load existing localnet nodes")?;
        if existing_nodes > 0 {
            info!(count = existing_nodes, "loaded existing localnet node identities");
        }

        Ok(Self {
            config,
            chain: Arc::new(chain),
            processes,
            stalled: HashSet::new(),
            flapping: HashSet::new(),
            flap_paused: HashSet::new(),
        })
    }

    pub async fn init(&self) -> Result<()> {
        self.chain
            .ensure_chain_initialized(self.config.sol_airdrop)
            .await
    }

    pub async fn add_node(&mut self) -> Result<usize> {
        let setup = self.prepare_node_setup().context("prepare node")?;
        let id = setup.id;

        // Fund node authority (registration/ops) and vote_authority (ProposeBlock tx fees).
        self.chain
            .airdrop(&setup.authority_pubkey, self.config.sol_airdrop)
            .await
            .context("airdrop SOL for node")?;
        self.chain
            .airdrop(&setup.vote_authority_pubkey, self.config.sol_airdrop)
            .await
            .context("airdrop SOL for node vote authority")?;
        info!(id, "airdropped SOL");

        self.processes
            .spawn_node(id)
            .context("spawn node process")?;
        self.stalled.remove(&id);
        info!(id, "spawned process");

        // Everything after spawn must clean up on failure
        if let Err(setup_err) = self.complete_node_setup(setup).await {
            info!(id, error = %setup_err, "node setup failed, stopping process");
            if let Err(stop_err) = self.processes.stop_node(id).await {
                return Err(setup_err.context(format!("cleanup also failed: {stop_err:#}")));
            }
            return Err(setup_err);
        }

        self.maybe_start_genesis_network().await?;

        Ok(id)
    }

    fn prepare_node_setup(&mut self) -> Result<NodeSetupContext> {
        match self.processes.first_stopped_node_id() {
            Some(id) => self.build_node_setup(id, true),
            None => self.create_new_node_setup(),
        }
    }

    fn create_new_node_setup(&mut self) -> Result<NodeSetupContext> {
        let id = self.processes.prepare_node().context("prepare node")?;
        self.build_node_setup(id, false)
    }

    fn build_node_setup(&self, id: usize, reused: bool) -> Result<NodeSetupContext> {
        if reused {
            info!(id, "reusing existing node identity");
        }
        let node = self.processes.node(id);
        let authority_pubkey = node.authority.pubkey();
        let vote_authority_pubkey = node.vote_keypair.pubkey();
        info!(id, authority = %authority_pubkey, vote_authority = %vote_authority_pubkey, "prepared node");

        Ok(NodeSetupContext {
            id,
            authority_pubkey,
            vote_authority_pubkey,
            authority_keypair: clone_keypair(&node.authority),
        })
    }

    async fn complete_node_setup(&self, setup: NodeSetupContext) -> Result<()> {
        let live = self.chain.current_epoch().await? != EpochNumber(0);
        Self::complete_node_setup_inner(
            &self.processes,
            &self.chain,
            self.config.stake_amount,
            live,
            setup,
        )
        .await
    }

    async fn complete_node_setup_inner(
        processes: &ProcessSupervisor,
        chain: &ChainManager,
        stake_amount: u64,
        live: bool,
        setup: NodeSetupContext,
    ) -> Result<()> {
        let id = setup.id;
        // Wait for full bootstrap: registration, context build, HTTP bind
        processes
            .wait_healthy(id, Duration::from_secs(60))
            .await
            .context("wait for node health")?;

        // Stake TAPE with the node's pool (requires node authority as cosigner)
        chain
            .ensure_node_staked(&setup.authority_keypair, stake_amount)
            .await
            .context("stake node")?;
        info!(id, "stake ensured");

        if !live {
            info!(id, "genesis node staged");
            return Ok(());
        }

        match chain.advance_pool(setup.authority_pubkey).await {
            Ok(()) => info!(id, "pool advanced"),
            Err(error) => info!(id, %error, "pool advance left to the node"),
        }
        match chain.join_committee(&setup.authority_keypair).await {
            Ok(()) => info!(id, "joined committee"),
            Err(error) => info!(id, %error, "join left to the node"),
        }

        Ok(())
    }

    pub async fn add_nodes(&mut self, count: usize) -> Result<()> {
        let current = self.processes.running_node_count();
        if current >= count {
            self.maybe_start_genesis_network().await?;
            return Ok(());
        }

        let to_add = count - current;
        let mut setups = Vec::with_capacity(to_add);
        let mut reusable_ids = self.processes.stopped_node_ids().into_iter();

        for index in 0..to_add {
            let setup = if let Some(id) = reusable_ids.next() {
                self.build_node_setup(id, true)
            } else {
                self.create_new_node_setup()
            }
            .with_context(|| format!("prepare node {}", current + index))?;
            setups.push(setup);
        }

        let airdrop_results = join_all(setups.iter().map(|setup| async {
            self.chain
                .airdrop(&setup.authority_pubkey, self.config.sol_airdrop)
                .await
                .with_context(|| format!("airdrop SOL for node {}", setup.id))?;
            self.chain
                .airdrop(&setup.vote_authority_pubkey, self.config.sol_airdrop)
                .await
                .with_context(|| format!("airdrop SOL for node {} vote authority", setup.id))
        }))
        .await;

        for result in airdrop_results {
            result?;
        }

        for setup in &setups {
            self.processes
                .spawn_node(setup.id)
                .with_context(|| format!("spawn node {}", setup.id))?;
            self.stalled.remove(&setup.id);
            info!(id = setup.id, "spawned process");
        }

        let chain = &self.chain;
        let processes = &self.processes;
        let stake_amount = self.config.stake_amount;
        let live = chain.current_epoch().await? != EpochNumber(0);
        let setup_results = join_all(setups.into_iter().map(|setup| async move {
            let id = setup.id;
            let result = Self::complete_node_setup_inner(processes, chain, stake_amount, live, setup)
                .await
                .with_context(|| format!("complete node setup {id}"));
            (id, result)
        }))
        .await;

        let mut first_error = None;
        for (id, result) in setup_results {
            if let Err(error) = result {
                info!(id, error = %error, "node setup failed, stopping process");
                let cleanup = self.processes.stop_node(id).await;
                let error = match cleanup {
                    Ok(_) => error,
                    Err(stop_err) => error.context(format!("cleanup also failed: {stop_err:#}")),
                };
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }

        if let Some(error) = first_error {
            return Err(error);
        }

        self.maybe_start_genesis_network().await?;

        Ok(())
    }

    async fn maybe_start_genesis_network(&self) -> Result<()> {
        if self.chain.current_epoch().await? != EpochNumber(0) {
            return Ok(());
        }

        // Genesis seats one node on each spool of the first group.
        let genesis_nodes = usize::from(self.chain.genesis().profile.n());
        let running = self.processes.running_node_ids();
        if running.len() < genesis_nodes {
            info!(
                running = running.len(),
                required = genesis_nodes,
                "genesis network not ready to start"
            );
            return Ok(());
        }

        let genesis_ids = running.into_iter().take(genesis_nodes).collect::<Vec<_>>();
        let genesis_authorities = genesis_ids
            .iter()
            .map(|id| clone_keypair(&self.processes.node(*id).authority))
            .collect::<Vec<_>>();

        self.chain
            .start_network(&genesis_authorities, self.config.spool_groups)
            .await
            .context("start genesis network")?;

        for id in genesis_ids {
            let keypair = clone_keypair(&self.processes.node(id).authority);
            self.chain
                .join_committee(&keypair)
                .await
                .with_context(|| format!("join genesis node {id} into next committee"))?;
        }

        Ok(())
    }

    pub fn node_refs(&self) -> Vec<NodeRef> {
        let mut refs = self.processes.node_refs();
        for node in &mut refs {
            node.stalled = self.stalled.contains(&node.id);
            node.flapping = self.flapping.contains(&node.id);
        }
        refs
    }

    /// Stop the last running node's process but keep its seat.
    pub async fn stall_last_node(&mut self) -> Result<Option<usize>> {
        let Some(id) = self.processes.last_running_node_id() else {
            return Ok(None);
        };
        self.unflap(id).await;
        self.processes
            .stop_node(id)
            .await
            .with_context(|| format!("stop node {id} for stall"))?;
        self.stalled.insert(id);
        info!(id, "stalled node, its crank keeps the seat");
        Ok(Some(id))
    }

    pub fn stalled_targets(&self) -> Vec<(usize, Pubkey, Keypair)> {
        self.stalled
            .iter()
            .map(|id| {
                let node = self.processes.node(*id);
                (*id, node.authority.pubkey(), clone_keypair(&node.authority))
            })
            .collect()
    }

    pub fn chain_handle(&self) -> Arc<ChainManager> {
        self.chain.clone()
    }

    /// Toggle flapping on the last running node.
    pub fn toggle_flap_last_node(&mut self) -> Result<Option<(usize, bool)>> {
        let Some(id) = self.processes.last_running_node_id() else {
            return Ok(None);
        };

        if self.flapping.remove(&id) {
            if self.flap_paused.remove(&id) {
                self.processes.signal_node(id, Signal::SIGCONT)?;
            }
            info!(id, "flap off");
            return Ok(Some((id, false)));
        }

        self.flapping.insert(id);
        info!(id, "flap on, pausing and resuming with the crank");
        Ok(Some((id, true)))
    }

    pub fn crank_flapping(&mut self) {
        for id in self.flapping.clone() {
            let signal = if self.flap_paused.contains(&id) {
                Signal::SIGCONT
            } else {
                Signal::SIGSTOP
            };
            match self.processes.signal_node(id, signal) {
                Ok(()) => {
                    if signal == Signal::SIGSTOP {
                        self.flap_paused.insert(id);
                    } else {
                        self.flap_paused.remove(&id);
                    }
                }
                Err(error) => debug!(id, %error, "flap signal failed"),
            }
        }
    }

    /// Silently lose a tenth of the last running node's slice payloads.
    pub async fn lose_slices_last_node(&mut self) -> Result<Option<(usize, usize)>> {
        let Some(id) = self.processes.last_running_node_id() else {
            return Ok(None);
        };

        // The loss opens the node's store as a reel volume, and would start one
        // inside a RocksDB store.
        let store_path = self.processes.node(id).data_dir.join("data");
        if holds_rocks_store(&store_path) {
            anyhow::bail!("node {id} runs on RocksDB, and slices are lost from a reel volume only");
        }

        self.unflap(id).await;
        self.processes
            .stop_node(id)
            .await
            .with_context(|| format!("stop node {id} for slice loss"))?;

        let dropped = tokio::task::block_in_place(|| lose_slices(&store_path, 10))
            .with_context(|| format!("lose slices on node {id}"))?;

        self.processes
            .spawn_node(id)
            .with_context(|| format!("restart node {id} after slice loss"))?;
        info!(id, dropped, "lost slices, node restarted unaware");
        Ok(Some((id, dropped)))
    }

    async fn unflap(&mut self, id: usize) {
        if self.flapping.remove(&id) && self.flap_paused.remove(&id) {
            let _ = self.processes.signal_node(id, Signal::SIGCONT);
        }
    }

    pub async fn remove_node(&mut self, id: usize) -> Result<(), RemoveNodeError> {
        self.stalled.remove(&id);
        self.unflap(id).await;
        self.processes.remove_node(id).await
    }

    pub async fn remove_last_node(&mut self) -> Result<Option<usize>, RemoveNodeError> {
        let Some(id) = self.processes.last_running_node_id() else {
            return Ok(None);
        };
        self.remove_node(id).await?;
        Ok(Some(id))
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        info!("shutting down all nodes");
        self.processes.shutdown_all().await
    }
}

fn clone_keypair(keypair: &Keypair) -> Keypair {
    Keypair::try_from(keypair.to_bytes().as_ref()).expect("keypair round-trip")
}

fn lose_slices(store_path: &std::path::Path, one_in: usize) -> Result<usize> {
    // The stopped node's own volume, opened the way the node opens it, down to
    // the reservation the generated config gives it.
    let store = tape_store_reel::open_node_store(
        store_path,
        tape_store_reel::NodeStoreOptions {
            reserve: Reserve::Small,
            ..tape_store_reel::NodeStoreOptions::default()
        },
    )
    .context("open stopped node store")?;
    let raw = store.inner().inner();

    let mut batch = tape_store_api::WriteBatch::new();
    let mut dropped = 0usize;
    for (index, key) in raw.iter_keys_prefix(SliceCol::CF_NAME, &[])?.into_iter().enumerate() {
        if index % one_in != 0 {
            continue;
        }
        batch.delete_owned(SliceCol::CF_NAME, key);
        dropped += 1;
    }

    if dropped > 0 {
        raw.write_batch(batch)?;
    }
    Ok(dropped)
}

fn load_or_create_admin_keypair(path: &std::path::Path) -> Result<(Keypair, bool)> {
    if path.exists() {
        return Ok((
            load_solana_keypair(path)
                .with_context(|| format!("load localnet admin keypair: {}", path.display()))?,
            false,
        ));
    }

    let keypair = Keypair::new();
    write_solana_keypair(path, &keypair)?;
    Ok((keypair, true))
}
