use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::track::types::CompressedTrack;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::SigningKey;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tapedrive::Tapedrive;
use tape_store::ops::{BlockOps, ObjectInfoOps, SliceOps, SpoolOps, TrackOps};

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

    /// Create an SDK client that auto-signs ReadAuth (and presents mTLS when Ed25519).
    pub fn reader_sdk(
        &self,
        identity: Arc<SigningKey>,
    ) -> Result<Tapedrive<LiteSvmRpc, HybridApi>> {
        let rpc = self.harness.chain().rpc().clone();
        let mut client = Tapedrive::new_with_identity(rpc, identity.clone());
        if let Some(ed) = identity.as_ed25519() {
            let tls_kp = CryptoKeypair::from_keypair_bytes(ed.to_keypair_bytes())
                .context("clone reader ed25519 keypair for mTLS")?;
            client = client.with_tls_identity(Arc::new(tls_kp));
        }
        Ok(client)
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
        let tape_key = TapeKey::generate_ed25519().context("generate tape key")?;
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

    /// Wait until every running storage node has ingested at least `min_blocks`
    /// block proposals for `(epoch, group)`.
    pub async fn wait_for_blocks(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        min_blocks: usize,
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
                    .iter_group_blocks(epoch, group)?
                    .len();
                min_seen = min_seen.min(count);
            }

            if running > 0 && min_seen >= min_blocks {
                return Ok(min_seen);
            }

            if start.elapsed() >= timeout {
                let slot = self.harness.chain().current_slot().await.unwrap_or(0);
                bail!(
                    "timed out after {:?} waiting for >= {min_blocks} blocks on (epoch={}, group={}) (slot={slot}, min_seen={min_seen})",
                    timeout,
                    epoch.0,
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
                "epoch={} phase={:?} start_slot={} leader_window_slots={}",
                e.id.0,
                e.state.phase(),
                e.start_slot.0,
                e.preferences.leader_window_slots,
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
            let track_row = ctx.store.get_track(*track).ok().flatten();
            let obj_info = ctx.store.get_object_info(*track).ok().flatten();
            let track_state = track_row
                .as_ref()
                .map(|t| format!("state={:?} vg={} track={}", t.state, t.group.0, t.track_number.0))
                .unwrap_or_else(|| "missing".into());
            let obj_summary = match &obj_info {
                Some(tape_store::types::ObjectInfo::Valid {
                    registered_epoch,
                    certified_epoch,
                    ..
                }) => format!("reg_ep={} cert_ep={:?}", registered_epoch.0, certified_epoch.map(|e| e.0)),
                Some(other) => format!("{other:?}"),
                None => "obj=none".into(),
            };
            let live_group = track_row
                .as_ref()
                .and_then(|t| {
                    let st = ctx.state();
                    tape_core::spooler::GroupFold::new(st.current.epoch.total_groups)
                        .map(|f| f.live_group(t.group))
                })
                .unwrap_or(GroupIndex(0));
            let blocks = ctx.store.iter_group_blocks(epoch_id, live_group).unwrap_or_default();
            let block_summary: Vec<String> = blocks
                .iter()
                .map(|(_, rec)| {
                    format!(
                        "t{}(s{},p={},tr={},d={},fin={})",
                        rec.turn,
                        rec.leader_spool,
                        rec.parents.len(),
                        rec.tracks.len(),
                        rec.leader_count(),
                        rec.finalized,
                    )
                })
                .collect();
            let reg_ep_blocks = match obj_info {
                Some(tape_store::types::ObjectInfo::Valid { registered_epoch, .. })
                    if registered_epoch != epoch_id =>
                {
                    let prev_blocks = ctx
                        .store
                        .iter_group_blocks(registered_epoch, live_group)
                        .unwrap_or_default();
                    let bs: Vec<String> = prev_blocks
                        .iter()
                        .map(|(_, rec)| {
                            format!(
                                "t{}(s{},tr={},d={},fin={})",
                                rec.turn,
                                rec.leader_spool,
                                rec.tracks.len(),
                                rec.leader_count(),
                                rec.finalized,
                            )
                        })
                        .collect();
                    format!(" reg_ep_blocks=[{}]", bs.join(", "))
                }
                _ => String::new(),
            };
            let has_local_slice = track_row.as_ref().is_some_and(|t| {
                (0..ctx.params().n()).any(|pos| {
                    ctx.store
                        .has_slice(t.group.spool_at(pos), *track)
                        .unwrap_or(false)
                })
            });
            lines.push(format!(
                "  node-{}: {track_state} {obj_summary} lg={} has_slice={has_local_slice} cur_blocks=[{}]{reg_ep_blocks}",
                node.id(),
                live_group.0,
                block_summary.join(", "),
            ));
        }
        lines.join("\n")
    }
}
