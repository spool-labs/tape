use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::track::types::CompressedTrack;
use tape_core::types::{BlockNumber, EpochNumber};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tapedrive::Tapedrive;
use tape_store::ops::{BlockOps, SliceOps, SpoolOps, TrackOps};
use tape_store::types::BlockCut;

use crate::gateway::TestGateway;
use crate::scenario::SimnetScenario;

impl SimnetScenario<'_> {
    /// Create an SDK client backed by the simnet chain using an arbitrary keypair.
    pub fn sdk(&self, keypair: &Keypair) -> Tapedrive<LiteSvmRpc, HybridApi> {
        let rpc = self.harness.chain().rpc().clone();
        let payer = CryptoKeypair::from_solana_keypair(keypair)
            .expect("convert simnet payer to crypto keypair");
        Tapedrive::new(rpc, payer)
    }

    /// Create an SDK client that presents a reader identity over mTLS
    pub fn reader_sdk(
        &self,
        identity: Arc<CryptoKeypair>,
    ) -> Result<Tapedrive<LiteSvmRpc, HybridApi>> {
        let rpc = self.harness.chain().rpc().clone();

        Tapedrive::new_with_identity(rpc, identity).context("build reader sdk")
    }

    /// Upload a content-addressed blob: reserve tape, register track, upload slices.
    ///
    /// Coded tracks return as `Registered` (immediately readable) and certify
    /// asynchronously once their `Block` freezes and `>= quorum` `ProposeBlock`
    /// bitmaps land on Solana.
    pub async fn upload(
        &self,
        keypair: &Keypair,
        data: &[u8],
        epochs: u64,
    ) -> Result<(TapeKey, Address, CompressedTrack)> {
        let sdk = self.sdk(keypair);
        let tape_key = TapeKey::generate();
        let track = sdk
            .write(&tape_key, data, epochs)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let track_address = track.address();
        Ok((tape_key, track_address, track))
    }

    /// Download and reconstruct a blob from its track address.
    pub async fn download(&self, keypair: &Keypair, track: &Address) -> Result<Vec<u8>> {
        let sdk = self.sdk(keypair);
        sdk.read(track)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))
    }

    /// Count slices stored across all nodes for a track's group.
    pub fn count_slices(&self, track: &Address, group: VirtualGroup) -> Result<usize> {
        let track_store_key = *track;
        let mut count = 0usize;

        for i in 0..usize::from(self.harness.config().profile.n()) {
            let spool_id = group.spool_at(i);

            for node in self.harness.nodes() {
                if !node.is_running() {
                    continue;
                }
                let ctx = node.context();
                let row = ctx
                    .store
                    .get_spool_state(spool_id)
                    .with_context(|| format!("get_spool_state node {}", node.id()))?;

                if row.is_none() {
                    continue;
                }

                if ctx
                    .store
                    .has_slice(spool_id, track_store_key)
                    .with_context(|| {
                        format!("has_slice node {} spool {spool_id}", node.id())
                    })?
                {
                    count += 1;
                }
            }
        }

        Ok(count)
    }

    /// Count slices stored by the canonical current owners of a track's group:
    /// the nodes of the live group that carries it.
    pub async fn count_current_owner_slices(
        &self,
        track: &Address,
        group: VirtualGroup,
    ) -> Result<usize> {
        let system = self.read_system().await?;
        let live_group = system
            .live_group(group)
            .map_err(|_| anyhow::anyhow!("no spool group is live"))?;
        let group_account = self.read_group(system.current_epoch, live_group).await?;
        let mut count = 0usize;

        for (position, spool) in group_account.spools.iter().enumerate() {
            let owner = spool.node;
            if owner == Address::default() {
                continue;
            }

            let Some(node) = self
                .harness
                .nodes()
                .iter()
                .find(|node| {
                    node.is_running() && Address::from(self.node_address(node.id())) == owner
                })
            else {
                continue;
            };

            let spool_id = group.spool_at(position);
            if node
                .context()
                .store
                .has_slice(spool_id, *track)
                .with_context(|| {
                    format!(
                        "has_slice node {} spool {spool_id} current owner",
                        node.id()
                    )
                })?
            {
                count += 1;
            }
        }

        Ok(count)
    }

    /// Wait until every running storage node marks `track` as `Certified` via
    /// async `ProposeBlock` tallying (or inline immediate certification).
    ///
    /// Returns the certified `CompressedTrack` from the first running node.
    pub async fn wait_for_certified_track(
        &self,
        track: &Address,
        timeout: Duration,
    ) -> Result<CompressedTrack> {
        let start = Instant::now();
        loop {
            let mut running = 0usize;
            let mut certified_sample: Option<CompressedTrack> = None;
            let mut all_certified = true;

            for node in self.harness.nodes() {
                if !node.is_running() {
                    continue;
                }
                running += 1;
                match node.context().store.get_track(*track)? {
                    Some(stored) if stored.is_certified() => {
                        if certified_sample.is_none() {
                            certified_sample = Some(stored);
                        }
                    }
                    _ => {
                        all_certified = false;
                    }
                }
            }

            if running > 0 && all_certified {
                if let Some(sample) = certified_sample {
                    return Ok(sample);
                }
            }

            if start.elapsed() >= timeout {
                let diag = self.track_certification_diagnostics(track).await;
                bail!(
                    "timed out after {:?} waiting for track {track} to certify across running nodes:\n{diag}",
                    timeout
                );
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Wait until a running gateway's local store marks `track` as `Certified`.
    pub async fn wait_for_gateway_certified_track(
        &self,
        gateway: &TestGateway,
        track: &Address,
        timeout: Duration,
    ) -> Result<CompressedTrack> {
        let start = Instant::now();
        loop {
            if let Some(stored) = gateway.context().store.get_track(*track)? {
                if stored.is_certified() {
                    return Ok(stored);
                }
            }
            if start.elapsed() >= timeout {
                let gw_state = gateway
                    .context()
                    .store
                    .get_track(*track)
                    .ok()
                    .flatten()
                    .map(|t| format!("{:?}", t.state))
                    .unwrap_or_else(|| "missing".into());
                let diag = self.track_certification_diagnostics(track).await;
                bail!(
                    "timed out after {:?} waiting for gateway {} to see track {track} certified (gw={gw_state}):\n{diag}",
                    timeout,
                    gateway.id()
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Wait until every running storage node has cut `block_number`.
    pub async fn wait_for_block_cut(
        &self,
        block_number: BlockNumber,
        timeout: Duration,
    ) -> Result<BlockCut> {
        let start = Instant::now();
        loop {
            let mut running = 0usize;
            let mut sample: Option<BlockCut> = None;
            let mut all_have = true;

            for node in self.harness.nodes() {
                if !node.is_running() {
                    continue;
                }
                running += 1;
                match node.context().store.get_block_cut(block_number)? {
                    Some(cut) => {
                        if sample.is_none() {
                            sample = Some(cut);
                        }
                    }
                    None => {
                        all_have = false;
                    }
                }
            }

            if running > 0 && all_have {
                if let Some(cut) = sample {
                    return Ok(cut);
                }
            }

            if start.elapsed() >= timeout {
                let slot = self.harness.chain().current_slot().await.unwrap_or(0);
                bail!(
                    "timed out after {:?} waiting for block_number {block_number} cut (slot={slot})",
                    timeout
                );
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Wait until at least `min_bitmaps` distinct `ProposeBlock` bitmaps are
    /// recorded for `(block_number, group)` on all running storage nodes.
    pub async fn wait_for_block_bitmaps(
        &self,
        block_number: BlockNumber,
        group: GroupIndex,
        min_bitmaps: usize,
        timeout: Duration,
    ) -> Result<usize> {
        let start = Instant::now();
        loop {
            let mut running = 0usize;
            let mut min_seen = usize::MAX;

            for node in self.harness.nodes() {
                if !node.is_running() {
                    continue;
                }
                running += 1;
                let count = node
                    .context()
                    .store
                    .iter_block_bitmaps(block_number, group)?
                    .len();
                min_seen = min_seen.min(count);
            }

            if running > 0 && min_seen >= min_bitmaps {
                return Ok(min_seen);
            }

            if start.elapsed() >= timeout {
                let slot = self.harness.chain().current_slot().await.unwrap_or(0);
                bail!(
                    "timed out after {:?} waiting for >= {min_bitmaps} bitmaps on (block={block_number}, group={}) (slot={slot}, min_seen={min_seen})",
                    timeout,
                    group.0
                );
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn track_certification_diagnostics(&self, track: &Address) -> String {
        let slot = self.harness.chain().current_slot().await.unwrap_or(0);
        let epoch_info = match self.read_epoch().await {
            Ok(e) => format!(
                "epoch={} phase={:?} start_slot={} block_size={} upload_window={}",
                e.id.0,
                e.state.phase(),
                e.start_slot.0,
                e.preferences.block_size,
                e.preferences.upload_window,
            ),
            Err(err) => format!("epoch=<err: {err}>"),
        };
        let mut lines = vec![format!("chain: slot={slot} {epoch_info}")];
        let epoch_id = self.read_epoch().await.map(|e| e.id).unwrap_or(EpochNumber(0));
        for node in self.harness.nodes() {
            if !node.is_running() {
                continue;
            }
            let ctx = node.context();
            let track_state = ctx
                .store
                .get_track(*track)
                .ok()
                .flatten()
                .map(|t| format!("state={:?} group={} track={}", t.state, t.group.0, t.track_number.0))
                .unwrap_or_else(|| "missing".into());
            let cursor = ctx.store.get_block_cursor().unwrap_or_default();
            let blocks = ctx.store.iter_blocks_for_epoch(epoch_id).unwrap_or_default();
            let block_summary: Vec<String> = blocks
                .iter()
                .map(|(num, cut)| {
                    let bms = ctx
                        .store
                        .iter_block_bitmaps(*num, GroupIndex(0))
                        .map(|v| v.len())
                        .unwrap_or(0);
                    format!(
                        "#{num}[{}..{},freeze={},g0_bms={bms}]",
                        cut.start_height, cut.end_height, cut.freeze_slot.0
                    )
                })
                .collect();
            lines.push(format!(
                "  node-{}: {track_state} cursor=(blk={},h={},open={}) blocks=[{}]",
                node.id(),
                cursor.next_block_number,
                cursor.next_track_height,
                cursor.open_block_start_height,
                block_summary.join(", "),
            ));
        }
        lines.join("\n")
    }
}
