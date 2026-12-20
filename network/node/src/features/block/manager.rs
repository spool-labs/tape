//! Block certification manager (`ProposeBlock`).
//!
//! # Core Verification Invariant
//!
//! A block `B` is valid iff this node holds **any** cryptographically valid receipt
//! bundle matching `B.tracks` whose canonical hash equals `B.receipts_root`.
//!
//! - Gossiped receipts in [`BlockCertCache`] (`TrackReceiptBook`) are strictly a
//!   **0-RPC fast-path cache** for assembling `B`'s bundle locally. Neither Ed25519
//!   nor post-quantum signatures are unique against a Byzantine signer, so a local
//!   `receipts_root` mismatch is a fast-path miss — never proof that `B` is invalid.
//! - Missing receipts, a local root mismatch, or a failed/bad peer pull leave `B` in
//!   [`BlockVerdict::Pending`] (never permanently `Invalid`). `B` is retried locally
//!   as receipts arrive and via `GET /v1/blocks/{B}` against `B`'s proposer and any
//!   endorsing descendant leader in the DAG (`BlockRecord::descendant_leaders`),
//!   verifying fetched bundles directly against `B.receipts_root`.
//! - Valid receipt bundles for unfinalized blocks stay pinned until finality so every
//!   honest endorser can serve `GET /v1/blocks/{B}` to peers that missed a broadcast.
//!
//! Responsibilities:
//! 1. Flush locally signed slice receipts (signed with `vote_authority`)
//!    in 100ms batches to the 19 group peers.
//! 2. Admit incoming peer receipts only for certifiable registered coded tracks
//!    (isolating not-yet-ingested track addresses in a small evictable staging buffer).
//! 3. Verify incoming block receipts commitments (local fast path, falling back
//!    to fetching bundles from the proposer and endorsing peers).
//! 4. On each scheduled leader turn:
//!    - Merge up to 8 locally-valid block tips.
//!    - Pack up to 36 uncertified ready tracks.
//!    - Emit empty confirmation blocks only while unfinalized tracks remain,
//!      and emit zero transactions when idle.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use tape_api::errors::TapeError;
use tape_blocks::{
    compute_receipts_root, fold_cross_epoch_parents, has_unfinalized_tracks, seal_epoch_lineage,
    tracks_in_ancestors, unfinalized_tips, EpochLineage,
};
use tape_core::block::{
    compute_block_id, receipt_message, scheduled_leader, BlockTrackEntry,
    DEFAULT_LEADER_WINDOW_SLOTS, MAX_TRACKS_PER_BLOCK,
};
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::{Address, Hash};
use tape_protocol::api::{GetBlockReq, SignedTrackReceipt, SubmitBlockReceiptsReq};
use tape_protocol::{Api, EpochBundle, ProtocolState};
use tape_replay::ParsedInstruction;
use tape_rpc::Rpc;
use tape_store::ops::{
    BlockOps, MetaOps, ObjectInfoOps, SliceOps, TapeBlockStore, TrackOps,
};
use tape_store::types::ObjectInfo;
use tape_store_api::Store;
use tokio::sync::{broadcast, mpsc};
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain::submit_propose_block;
use crate::context::NodeContext;
use crate::core::chain_tx::{submit_if_at_tip, TxOutcome, TxRejectionKind};
use crate::core::error::NodeError;
use crate::core::ingest::store_caught_up_slot;
use crate::features::block::cache::{BlockVerdict, MAX_OUTBOUND_QUEUE, MAX_TRACKS_PER_GROUP};
use crate::features::block::handle::IncomingReceipts;
use crate::features::block::{
    is_certifiable_epoch, is_stored_track_certifiable, min_certifiable_epoch,
    owned_group_positions,
};
use crate::features::ingest::ingestor::ParsedBlock;

const BLOCK_MANAGER_TICK: Duration = Duration::from_millis(200);
const OUTBOUND_FLUSH_TICK: Duration = Duration::from_millis(100);
const PULL_PEER_COOLDOWN: Duration = Duration::from_secs(10);

/// Maximum receipts per outbound batch push so ML-DSA-44 batches stay well under the HTTP body limit.
const MAX_RECEIPTS_PER_PUSH: usize = 512;

pub struct BlockManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    blocks: broadcast::Receiver<Arc<ParsedBlock>>,
    incoming_rx: Option<mpsc::Receiver<IncomingReceipts>>,
    cancel: CancellationToken,
    submitted_turns: HashSet<(EpochNumber, GroupIndex, u64)>,
    pull_attempts: HashMap<(EpochNumber, Hash, Address), Instant>,
    receipts_emitted: Option<EpochNumber>,
}

impl<Db, Cluster, Blockchain> BlockManager<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        blocks: broadcast::Receiver<Arc<ParsedBlock>>,
        cancel: CancellationToken,
    ) -> Self {
        let incoming_rx = context.blocks.take_incoming_rx();
        Self {
            context,
            blocks,
            incoming_rx,
            cancel,
            submitted_turns: HashSet::new(),
            pull_attempts: HashMap::new(),
            receipts_emitted: None,
        }
    }

    pub async fn run(mut self) -> Result<(), NodeError> {
        let mut ticker = interval(BLOCK_MANAGER_TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let mut flush_ticker = interval(OUTBOUND_FLUSH_TICK);
        flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let mut incoming_rx = self.incoming_rx.take();
        let notify = Arc::clone(self.context.blocks.outbound_notify());

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => return Ok(()),

                incoming = recv_incoming(&mut incoming_rx), if incoming_rx.is_some() => {
                    match incoming {
                        Some(batch) => {
                            let _ = self.ingest_peer_receipts(Some(batch.sender), batch.receipts).await;
                        }
                        None => {
                            incoming_rx = None;
                        }
                    }
                }

                _ = notify.notified() => {
                    self.flush_outbound_receipts().await;
                }

                _ = flush_ticker.tick() => {
                    self.flush_outbound_receipts().await;
                }

                received = self.blocks.recv() => {
                    match received {
                        Ok(block) => {
                            self.on_parsed_block(&block).await;
                            if let Err(error) = self.tick().await {
                                warn!(%error, "block manager tick failed");
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if let Err(error) = self.tick().await {
                                warn!(%error, "block manager tick failed after lag");
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            return Ok(());
                        }
                    }
                }

                _ = ticker.tick() => {
                    if let Err(error) = self.tick().await {
                        warn!(%error, "block manager periodic tick failed");
                    }
                }
            }
        }
    }

    /// Flush all queued locally signed receipts to the other 19 members of each group.
    pub async fn flush_outbound_receipts(&self) {
        let batch = {
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.drain_outbound()
        };
        if batch.is_empty() {
            return;
        }

        let state = self.context.state();
        let width = self.context.params().n();
        let me = self.context.node_address();

        let mut by_group: BTreeMap<(EpochNumber, GroupIndex), Vec<SignedTrackReceipt>> =
            BTreeMap::new();
        for receipt in batch {
            by_group
                .entry((receipt.epoch, receipt.group))
                .or_default()
                .push(receipt);
        }

        let mut futs = Vec::new();
        for ((epoch, group_id), receipts) in by_group {
            let Some(bundle) = bundle_for_epoch(&state, epoch) else {
                continue;
            };
            let Some(group) = bundle.groups().iter().find(|g| g.id == group_id) else {
                continue;
            };

            let mut peers: Vec<Address> = group
                .spools
                .iter()
                .take(width)
                .map(|s| s.node)
                .filter(|&node| node != Address::default() && node != me)
                .collect();
            peers.sort();
            peers.dedup();

            for chunk in receipts.chunks(MAX_RECEIPTS_PER_PUSH) {
                let req = Arc::new(SubmitBlockReceiptsReq {
                    receipts: chunk.to_vec(),
                });
                for &peer in &peers {
                    let api = Arc::clone(&self.context.api);
                    let req = Arc::clone(&req);
                    futs.push(async move {
                        if let Err(error) = api.submit_block_receipts(peer, &req).await {
                            debug!(%peer, %error, "block receipt push failed");
                        }
                    });
                }
            }
        }

        join_all(futs).await;
    }

    /// Verify and admit incoming receipts pushed by an active group peer.
    ///
    /// Receipts for already-certified, prior-epoch, non-coded, or value-hash-mismatched
    /// tracks are rejected before signature verification. Receipts for tracks not yet
    /// visible in local `store`/`pending` are isolated in a small evictable staging buffer
    /// so unknown/bogus addresses can never fill the main receipt cache.
    pub async fn ingest_peer_receipts(
        &self,
        expected_sender: Option<Address>,
        receipts: Vec<SignedTrackReceipt>,
    ) -> usize {
        let state = self.context.state();
        let width = self.context.params().n();
        let mut accepted = 0usize;

        for receipt in receipts {
            let spool_idx = usize::from(receipt.spool_index);
            if spool_idx >= width {
                continue;
            }
            if receipt.epoch != state.current.epoch.id {
                continue;
            }
            let bundle = &state.current;
            let Some(group) = bundle.groups().iter().find(|g| g.id == receipt.group) else {
                continue;
            };
            let spool = &group.spools[spool_idx];
            if spool.node == Address::default() || spool.vote_authority == Address::default() {
                continue;
            }
            if let Some(sender) = expected_sender {
                if spool.node != sender {
                    continue;
                }
            }

            let admission =
                self.track_admission(receipt.epoch, receipt.group, receipt.track, receipt.value_hash);
            if matches!(admission, TrackAdmission::Reject) {
                continue;
            }

            let msg = receipt_message(receipt.epoch, receipt.group, &receipt.track);
            if receipt
                .signature
                .verify(&spool.vote_authority, msg.as_ref())
                .is_err()
            {
                continue;
            }

            let inserted = {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                match admission {
                    TrackAdmission::CurrentRegistered => cache.insert_receipt(receipt),
                    TrackAdmission::UnknownYet => cache.insert_unknown_receipt(receipt),
                    TrackAdmission::Reject => false,
                }
            };
            if inserted {
                accepted += 1;
            }
        }

        accepted
    }

    async fn on_parsed_block(&mut self, block: &ParsedBlock) {
        let state = self.context.state();
        let width = self.context.params().n();
        let me = self.context.node_address();

        for ix in &block.instructions {
            let ParsedInstruction::BlockProposed {
                event,
                parents,
                tracks,
                ..
            } = ix
            else {
                continue;
            };
            let Some(bundle) = bundle_for_epoch(&state, event.epoch) else {
                continue;
            };
            let Some(group) = bundle.groups().iter().find(|g| g.id == event.group) else {
                continue;
            };
            let in_group = group.spools.iter().take(width).any(|s| s.node == me);
            if !in_group {
                continue;
            }

            self.promote_unknown_receipts(event.epoch, event.group);

            let needs_verify = {
                let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                matches!(
                    cache.block_verdict(event.epoch, event.group, &event.block_id),
                    None | Some(BlockVerdict::Pending)
                )
            };
            if needs_verify {
                let candidates = if event.node != Address::default() && event.node != me {
                    vec![event.node]
                } else {
                    Vec::new()
                };
                let _ = self
                    .verify_block_receipts(
                        event.epoch,
                        event.group,
                        event.block_id,
                        event.turn,
                        block.slot,
                        parents,
                        event.receipts_root,
                        tracks,
                        &candidates,
                        None,
                    )
                    .await;
            }

            // If this new block endorses any parent that is still Pending locally,
            // immediately try pulling the parent's receipt bundle from this new endorser.
            if event.node != Address::default() && event.node != me {
                for &parent_id in parents {
                    let needs_retry = {
                        let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                        matches!(
                            cache.block_verdict(event.epoch, event.group, &parent_id),
                            None | Some(BlockVerdict::Pending)
                        )
                    };
                    if !needs_retry {
                        continue;
                    }
                    if let Ok(Some(parent_rec)) =
                        self.context
                            .store
                            .get_block_proposal(event.epoch, event.group, &parent_id)
                    {
                        if parent_rec.finalized {
                            let mut cache =
                                self.context.blocks.cache().lock().expect("block cert cache lock");
                            cache.mark_block_finalized(
                                event.epoch,
                                event.group,
                                parent_id,
                                &parent_rec.tracks,
                            );
                            continue;
                        }
                        let parent_candidates =
                            candidate_peers_for_block(group, width, me, &parent_rec, Some(event.node));
                        let _ = self
                            .verify_block_receipts(
                                event.epoch,
                                event.group,
                                parent_id,
                                parent_rec.turn,
                                parent_rec.slot,
                                &parent_rec.parents,
                                parent_rec.receipts_root,
                                &parent_rec.tracks,
                                &parent_candidates,
                                None,
                            )
                            .await;
                    }
                }
            }
        }
    }

    pub async fn tick(&mut self) -> Result<(), NodeError> {
        if !self.context.is_at_tip() {
            return Ok(());
        }

        let progress = self.context.ingest.progress();
        let Some((sync_slot, caught_up_slot)) = store_caught_up_slot(&progress, || {
            self.context
                .store
                .get_sync_cursor()
                .map_err(|e| NodeError::Store(format!("get_sync_cursor: {e}")))
        })?
        else {
            return Ok(());
        };

        // Skipped Solana slots do not dispatch a block batch to StoreManager, so
        // `sync_cursor` stays at the last produced slot. Advance `curr_slot` with
        // live ingest progress when at tip so leader turns never freeze on skips.
        let curr_slot = effective_turn_slot(sync_slot, &progress);

        let state = self.context.state();
        let current_epoch = state.current.epoch.id;
        if current_epoch.is_zero() {
            return Ok(());
        }

        let min_retained_epoch = state
            .previous
            .as_ref()
            .map(|p| p.epoch.id)
            .unwrap_or(current_epoch);
        self.submitted_turns
            .retain(|&(epoch, _, _)| epoch >= min_retained_epoch);
        self.pull_attempts
            .retain(|&(epoch, _, _), _| epoch >= min_retained_epoch);
        {
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.prune_before_epoch(min_retained_epoch);
        }

        // Wait until the store has caught up through the new epoch's start slot so
        // all previous-epoch blocks and the epoch advance have been applied.
        if current_epoch.0 <= 1 || caught_up_slot >= state.current.epoch.start_slot {
            if self.receipts_emitted != Some(current_epoch)
                && sync_slot.0 >= progress.last_produced_dispatched_slot()
            {
                let (_, completed) = self.emit_local_receipts(&state)?;
                if completed {
                    self.receipts_emitted = Some(current_epoch);
                }
            }

            self.process_epoch_turn(&state, &state.current, curr_slot, caught_up_slot)
                .await?;
        }

        Ok(())
    }

    async fn process_epoch_turn(
        &mut self,
        state: &ProtocolState,
        bundle: &EpochBundle,
        curr_slot: SlotNumber,
        caught_up_slot: SlotNumber,
    ) -> Result<(), NodeError> {
        let epoch = bundle.epoch.id;
        let width = self.context.params().n();
        let certify = self.context.params().thresholds.certify as u32;
        let me = self.context.node_address();

        let leader_window = effective_leader_window(bundle.epoch.preferences.leader_window_slots);
        let turn = curr_slot.0 / leader_window;

        for group in bundle.groups() {
            let in_group = group.spools.iter().take(width).any(|s| s.node == me);
            if !in_group {
                continue;
            }

            // Promote any staged receipts whose `TrackWrite` has now landed in store/pending.
            self.promote_unknown_receipts(epoch, group.id);

            let all_blocks = self
                .context
                .store
                .iter_group_blocks(epoch, group.id)
                .map_err(|e| NodeError::Store(format!("iter_group_blocks: {e}")))?;

            // Reconcile finalized blocks (pruning certified tracks and unpinning bundles)
            // and re-check any unfinalized `None | Pending` blocks against local receipts
            // and endorsing descendant peers — even on non-leader turns so every honest peer
            // converges immediately when another honest peer endorses a Pending block.
            for (block_id, record) in &all_blocks {
                if record.finalized {
                    let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                    cache.mark_block_finalized(epoch, group.id, *block_id, &record.tracks);
                    drop(cache);
                    self.clear_pull_attempts(*block_id);
                    continue;
                }
                let verdict = {
                    let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                    cache.block_verdict(epoch, group.id, block_id)
                };
                if matches!(verdict, None | Some(BlockVerdict::Pending)) {
                    let candidates = candidate_peers_for_block(group, width, me, record, None);
                    let _ = self
                        .verify_block_receipts(
                            epoch,
                            group.id,
                            *block_id,
                            record.turn,
                            record.slot,
                            &record.parents,
                            record.receipts_root,
                            &record.tracks,
                            &candidates,
                            Some(caught_up_slot),
                        )
                        .await;
                }
            }

            let leader_spool = scheduled_leader(&bundle.epoch.nonce, group.id, turn, width as u8);
            let is_my_turn = group
                .spools
                .get(usize::from(leader_spool))
                .is_some_and(|s| s.node == me);
            if !is_my_turn {
                continue;
            }
            if self.submitted_turns.contains(&(epoch, group.id, turn)) {
                continue;
            }
            if self
                .context
                .store
                .get_block_turn(epoch, group.id, turn)
                .map_err(|e| NodeError::Store(format!("get_block_turn: {e}")))?
                .is_some()
            {
                self.submitted_turns.insert((epoch, group.id, turn));
                continue;
            }

            let validity_snapshot: HashMap<Hash, bool> = {
                let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                all_blocks
                    .iter()
                    .map(|(id, rec)| {
                        let valid = rec.finalized
                            || cache.block_verdict(epoch, group.id, id) == Some(BlockVerdict::Valid);
                        (*id, valid)
                    })
                    .collect()
            };
            let is_valid = |id: &Hash, _rec: &tape_blocks::BlockRecord| {
                validity_snapshot.get(id).copied().unwrap_or(false)
            };

            let block_store = TapeBlockStore::new(self.context.store.as_ref());
            let same_epoch_tips = unfinalized_tips(&block_store, epoch, group.id, is_valid)
                .map_err(|e| NodeError::Store(format!("unfinalized_tips: {e}")))?;
            let next_live = effective_total_groups(bundle);
            let parents = if same_epoch_tips.is_empty() && epoch.0 > 1 {
                self.expected_cross_epoch_parents(state, epoch, group.id, next_live)?
            } else {
                same_epoch_tips
            };
            let active_tail = has_unfinalized_tracks(&block_store, epoch, group.id, is_valid)
                .map_err(|e| NodeError::Store(format!("has_unfinalized_tracks: {e}")))?;

            let mut tracks: Vec<BlockTrackEntry> = Vec::new();
            let mut receipts_root = Hash::default();
            let mut block_receipts: Vec<SignedTrackReceipt> = Vec::new();

            let already_covered = tracks_in_ancestors(&block_store, epoch, group.id, &parents)
                .map_err(|e| NodeError::Store(format!("tracks_in_ancestors: {e}")))?;
            let candidates = {
                let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.ready_tracks(epoch, group.id, certify)
            };

            for (track, receipt_vh, mask) in candidates {
                if tracks.len() >= MAX_TRACKS_PER_BLOCK {
                    break;
                }
                if already_covered.contains(&track) {
                    continue;
                }
                match self.track_packability(epoch, group.id, track, receipt_vh)? {
                    TrackPackability::Packable => {
                        tracks.push(BlockTrackEntry::new(track, mask));
                    }
                    TrackPackability::NotReadyYet => {
                        // Local ingest has not seen the registration yet; keep cached receipts.
                        continue;
                    }
                    TrackPackability::Obsolete => {
                        // Drop certified / stale tracks from cache to keep it tidy.
                        let mut cache =
                            self.context.blocks.cache().lock().expect("block cert cache lock");
                        cache.remove_track(epoch, group.id, &track);
                        continue;
                    }
                }
            }

            if !tracks.is_empty() {
                let computed = {
                    let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                    let root = cache.compute_receipts_root(epoch, group.id, &tracks);
                    let recs = cache.collect_block_receipts(epoch, group.id, &tracks);
                    (root, recs)
                };
                match computed {
                    (Some(root), Some(recs)) => {
                        receipts_root = root;
                        block_receipts = recs;
                    }
                    _ => {
                        tracks.clear();
                    }
                }
            }

            // Quiet-idle rule: when there are no new tracks to pack and no unfinalized
            // valid track-bearing blocks left, post zero L1 transactions.
            if tracks.is_empty() && !active_tail {
                continue;
            }

            // Pre-cache our own block QC under `block_id` before submitting so peers
            // calling `GET /v1/blocks/{block_id}` immediately receive 200 OK.
            let block_id = compute_block_id(
                epoch,
                group.id,
                turn,
                leader_spool,
                &me,
                &receipts_root,
                &parents,
                &tracks,
            );
            {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                if !block_receipts.is_empty() {
                    cache.store_block_receipts(epoch, block_id, block_receipts);
                }
                cache.set_block_verdict(epoch, group.id, block_id, BlockVerdict::Valid);
            }

            let outcome = submit_if_at_tip(
                &self.context.ingest,
                "propose_block",
                submit_propose_block(
                    &self.context,
                    epoch,
                    group.id,
                    turn,
                    receipts_root,
                    &parents,
                    &tracks,
                ),
            )
            .await;

            match outcome {
                TxOutcome::Confirmed(txid) => {
                    self.submitted_turns.insert((epoch, group.id, turn));
                    info!(
                        epoch = epoch.0,
                        group = group.id.0,
                        turn,
                        leader_spool,
                        parents = parents.len(),
                        tracks = tracks.len(),
                        %txid,
                        "block proposed"
                    );
                }
                TxOutcome::Rejected {
                    kind: TxRejectionKind::Program(code),
                    err,
                } => {
                    if matches!(
                        code,
                        TapeError::TooLate | TapeError::BadSchedule | TapeError::BadMember
                    ) {
                        self.submitted_turns.insert((epoch, group.id, turn));
                    }
                    debug!(
                        epoch = epoch.0,
                        group = group.id.0,
                        turn,
                        error = %err,
                        "block rejected on-chain"
                    );
                }
                TxOutcome::Rejected { err, .. } => {
                    warn!(
                        epoch = epoch.0,
                        group = group.id.0,
                        turn,
                        error = %err,
                        "block submission failed"
                    );
                }
                TxOutcome::SkippedStale => {}
            }
        }

        Ok(())
    }

    fn read_or_compute_epoch_lineage(
        &self,
        epoch: EpochNumber,
        prev_live: u64,
    ) -> Result<EpochLineage, NodeError> {
        if epoch.is_zero() {
            return Ok(EpochLineage::default());
        }
        if let Some(sealed) = self
            .context
            .store
            .get_epoch_lineage(epoch)
            .map_err(|e| NodeError::Store(format!("get_epoch_lineage: {e}")))?
        {
            return Ok(sealed);
        }

        let mut anchor = epoch.prev();
        let mut prev_lineage = None;
        while !anchor.is_zero() {
            if let Some(sealed) = self
                .context
                .store
                .get_epoch_lineage(anchor)
                .map_err(|e| NodeError::Store(format!("get_epoch_lineage: {e}")))?
            {
                prev_lineage = Some(sealed);
                break;
            }
            anchor = anchor.prev();
        }

        let mut cur = anchor.next();
        let mut lineage = EpochLineage::default();
        while cur <= epoch {
            if let Some(sealed) = self
                .context
                .store
                .get_epoch_lineage(cur)
                .map_err(|e| NodeError::Store(format!("get_epoch_lineage: {e}")))?
            {
                lineage = sealed;
                prev_lineage = Some(lineage.clone());
                cur = cur.next();
                continue;
            }

            let max_group_plus_one = self
                .context
                .store
                .iter_epoch_blocks(cur)
                .map_err(|e| NodeError::Store(format!("iter_epoch_blocks: {e}")))?
                .into_iter()
                .map(|(g, _, _)| g.0.saturating_add(1))
                .max()
                .unwrap_or(0);
            let hint = if cur == epoch { prev_live } else { 0 };
            let base = if cur.0 == 1 {
                1
            } else {
                self.context
                    .store
                    .get_epoch_group_count(cur)
                    .map_err(|e| NodeError::Store(format!("get_epoch_group_count: {e}")))?
                    .unwrap_or(0)
                    .max(hint)
            };
            let group_count = base.max(max_group_plus_one).max(1);
            let computed = seal_epoch_lineage(
                &TapeBlockStore::new(self.context.store.as_ref()),
                cur,
                group_count,
                prev_lineage.as_ref(),
            )
            .map_err(|e| NodeError::Store(format!("seal_epoch_lineage: {e}")))?;

            lineage = match self
                .context
                .store
                .get_epoch_lineage(cur)
                .map_err(|e| NodeError::Store(format!("get_epoch_lineage: {e}")))?
            {
                Some(sealed) => sealed,
                None => computed,
            };
            prev_lineage = Some(lineage.clone());
            cur = cur.next();
        }

        Ok(lineage)
    }

    fn expected_cross_epoch_parents(
        &self,
        state: &ProtocolState,
        epoch: EpochNumber,
        group: GroupIndex,
        next_live: u64,
    ) -> Result<Vec<Hash>, NodeError> {
        if epoch.0 <= 1 {
            return Ok(Vec::new());
        }
        let prev_epoch = epoch.prev();
        let prev_live = if let Some(prev) =
            state.previous.as_ref().filter(|p| p.epoch.id == prev_epoch)
        {
            effective_total_groups(prev)
        } else if prev_epoch.0 == 1 {
            1
        } else {
            self.context
                .store
                .get_epoch_group_count(prev_epoch)
                .map_err(|e| NodeError::Store(format!("get_epoch_group_count: {e}")))?
                .unwrap_or(1)
                .max(1)
        };
        let prev_lineage = self.read_or_compute_epoch_lineage(prev_epoch, prev_live)?;
        Ok(fold_cross_epoch_parents(Some(&prev_lineage), next_live, group))
    }

    fn verify_block_parents(
        &self,
        block_epoch: EpochNumber,
        block_group: GroupIndex,
        block_turn: u64,
        block_slot: SlotNumber,
        parents: &[Hash],
        caught_up_slot_override: Option<SlotNumber>,
    ) -> ParentCheck {
        let state = self.context.state();
        let Some(bundle) = bundle_for_epoch(&state, block_epoch) else {
            return ParentCheck::Pending;
        };

        let caught_up_slot = match caught_up_slot_override {
            Some(slot) => slot,
            None => match store_caught_up_slot(&self.context.ingest.progress(), || {
                self.context.store.get_sync_cursor()
            }) {
                Ok(Some((_, caught_up))) => caught_up,
                Ok(None) | Err(_) => return ParentCheck::Pending,
            },
        };

        if caught_up_slot < block_slot
            || (block_epoch.0 > 1 && caught_up_slot < bundle.epoch.start_slot)
        {
            return ParentCheck::Pending;
        }

        let zero = Hash::default();
        let mut seen = HashSet::with_capacity(parents.len());
        for &p in parents {
            if p == zero || !seen.insert(p) {
                return ParentCheck::Invalid;
            }
        }

        let next_live = effective_total_groups(bundle);
        let expected = if block_epoch.0 <= 1 {
            Vec::new()
        } else {
            match self.expected_cross_epoch_parents(&state, block_epoch, block_group, next_live) {
                Ok(exp) => exp,
                Err(error) => {
                    warn!(
                        epoch = block_epoch.0,
                        group = block_group.0,
                        %error,
                        "failed to resolve expected cross-epoch parents"
                    );
                    return ParentCheck::Pending;
                }
            }
        };

        let mut same_count = 0usize;
        let mut cross_count = 0usize;
        for &p in parents {
            let is_same_epoch = match self
                .context
                .store
                .get_block_proposal(block_epoch, block_group, &p)
            {
                Ok(Some(p_rec)) => p_rec.turn < block_turn && p_rec.slot <= block_slot,
                Ok(None) => false,
                Err(_) => return ParentCheck::Pending,
            };
            let is_expected_cross = expected.contains(&p);
            if is_same_epoch {
                same_count += 1;
            } else if is_expected_cross {
                cross_count += 1;
            } else {
                return ParentCheck::Invalid;
            }
        }

        let ok = if same_count == 0 {
            cross_count == expected.len()
        } else {
            cross_count == 0
        };
        if ok {
            ParentCheck::Valid
        } else {
            ParentCheck::Invalid
        }
    }

    /// Enforce the core verification invariant for `block_id`:
    ///
    /// 1. Parent lineage checks (same-epoch causality and cross-epoch `GroupFold` root links).
    /// 2. Structural on-chain checks (permanent `Invalid` on failure, `Pending` if a track's
    ///    registration hasn't reached local ingest yet).
    /// 3. 0-RPC fast path using local `TrackReceiptBook` (only returns `Valid` on exact
    ///    `receipts_root` match; missing receipts OR root mismatch fall through to Step 4).
    /// 4. Fallback pull `GET /v1/blocks/{block_id}` from the proposer and endorsing peers
    ///    (subject to per-`(block_id, peer)` cooldown), verifying each returned bundle directly
    ///    against `receipts_root` rather than routing through `TrackReceiptBook`'s single-slot
    ///    cache.
    #[allow(clippy::too_many_arguments)]
    async fn verify_block_receipts(
        &mut self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        block_turn: u64,
        block_slot: SlotNumber,
        parents: &[Hash],
        receipts_root: Hash,
        tracks: &[BlockTrackEntry],
        candidate_peers: &[Address],
        caught_up_slot: Option<SlotNumber>,
    ) -> bool {
        match self.verify_block_parents(
            epoch,
            group,
            block_turn,
            block_slot,
            parents,
            caught_up_slot,
        ) {
            ParentCheck::Valid => {}
            ParentCheck::Pending => {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Pending);
                return false;
            }
            ParentCheck::Invalid => {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Invalid);
                drop(cache);
                self.clear_pull_attempts(block_id);
                return false;
            }
        }

        if tracks.is_empty() {
            let valid = receipts_root == Hash::default();
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.set_block_verdict(
                epoch,
                group,
                block_id,
                if valid {
                    BlockVerdict::Valid
                } else {
                    BlockVerdict::Invalid
                },
            );
            drop(cache);
            self.clear_pull_attempts(block_id);
            return valid;
        }

        let certify = self.context.params().thresholds.certify as u32;
        let mut has_unknown_track = false;
        for entry in tracks {
            if u32::from(entry.signer_mask.count()) < certify {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Invalid);
                drop(cache);
                self.clear_pull_attempts(block_id);
                return false;
            }
            match self.track_epoch_status(epoch, group, entry.track) {
                TrackEpochStatus::ValidForEpoch => {}
                TrackEpochStatus::UnknownYet => {
                    has_unknown_track = true;
                }
                TrackEpochStatus::InvalidForEpoch => {
                    let mut cache =
                        self.context.blocks.cache().lock().expect("block cert cache lock");
                    cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Invalid);
                    drop(cache);
                    self.clear_pull_attempts(block_id);
                    return false;
                }
            }
        }
        if has_unknown_track {
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Pending);
            return false;
        }

        // Fast path: check if our local TrackReceiptBook already yields a matching root.
        // A missing receipt OR a root mismatch (e.g. a Byzantine signer sent different
        // valid Ed25519 signatures to different peers) is a fast-path miss — NOT invalidity.
        if self.try_local_receipts(epoch, group, block_id, receipts_root, tracks) {
            self.clear_pull_attempts(block_id);
            return true;
        }

        // Fallback: pull the exact receipt bundle committed by `receipts_root` from the
        // proposer or any endorsing descendant leader in the DAG.
        let now = Instant::now();
        for &peer in candidate_peers {
            if let Some(&last_attempt) = self.pull_attempts.get(&(epoch, block_id, peer)) {
                if now.saturating_duration_since(last_attempt) < PULL_PEER_COOLDOWN {
                    continue;
                }
            }
            self.pull_attempts.insert((epoch, block_id, peer), now);

            match self
                .context
                .api
                .get_block(peer, &GetBlockReq { block_id })
                .await
            {
                Ok(res) => {
                    if self.verify_fetched_bundle(
                        epoch,
                        group,
                        block_id,
                        receipts_root,
                        tracks,
                        res.receipts,
                    ) {
                        self.clear_pull_attempts(block_id);
                        return true;
                    }
                    debug!(
                        epoch = epoch.0,
                        group = group.0,
                        %block_id,
                        %peer,
                        "fetched block receipt bundle did not match receipts_root"
                    );
                }
                Err(error) => {
                    debug!(
                        epoch = epoch.0,
                        group = group.0,
                        %block_id,
                        %peer,
                        %error,
                        "block receipts fetch failed; keeping block Pending for endorser retry"
                    );
                }
            }
        }

        let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
        cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Pending);
        false
    }

    /// 0-RPC fast path: returns `true` iff local cached receipts hash to `receipts_root`.
    /// Never marks the block `Invalid` on miss or mismatch.
    fn try_local_receipts(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        receipts_root: Hash,
        tracks: &[BlockTrackEntry],
    ) -> bool {
        let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
        let Some(computed) = cache.compute_receipts_root(epoch, group, tracks) else {
            return false;
        };
        if computed != receipts_root {
            return false;
        }
        if let Some(recs) = cache.collect_block_receipts(epoch, group, tracks) {
            cache.store_block_receipts(epoch, block_id, recs);
        }
        cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Valid);
        true
    }

    /// Verify a fetched `GET /v1/blocks/{block_id}` bundle directly against `receipts_root`.
    ///
    /// Bypasses `TrackReceiptBook`'s single-slot cache so a Byzantine member handing out
    /// distinct valid signatures to different peers cannot break verification of an honest
    /// proposer's block. Any spool caught producing two distinct valid signatures for the
    /// same `(epoch, group, track)` is flagged as an equivocator for the rest of the epoch.
    fn verify_fetched_bundle(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        receipts_root: Hash,
        tracks: &[BlockTrackEntry],
        receipts: Vec<SignedTrackReceipt>,
    ) -> bool {
        let state = self.context.state();
        let width = self.context.params().n();
        let Some(bundle) = bundle_for_epoch(&state, epoch) else {
            return false;
        };
        let Some(group_info) = bundle.groups().iter().find(|g| g.id == group) else {
            return false;
        };

        let mut required: HashSet<(Address, u8)> = HashSet::new();
        for entry in tracks {
            for spool in entry.signer_mask.iter_spools() {
                required.insert((entry.track, spool));
            }
        }

        let mut verified: HashMap<(Address, u8), SignedTrackReceipt> =
            HashMap::with_capacity(required.len());
        for receipt in receipts {
            if receipt.epoch != epoch || receipt.group != group {
                continue;
            }
            let key = (receipt.track, receipt.spool_index);
            if !required.contains(&key) || verified.contains_key(&key) {
                continue;
            }
            let spool_idx = usize::from(receipt.spool_index);
            if spool_idx >= width {
                continue;
            }
            let spool = &group_info.spools[spool_idx];
            if spool.node == Address::default() || spool.vote_authority == Address::default() {
                continue;
            }
            if let Some(expected_vh) = self.track_value_hash(receipt.track) {
                if receipt.value_hash != expected_vh {
                    continue;
                }
            }
            let msg = receipt_message(epoch, group, &receipt.track);
            if receipt
                .signature
                .verify(&spool.vote_authority, msg.as_ref())
                .is_err()
            {
                continue;
            }
            verified.insert(key, receipt);
        }

        let computed = compute_receipts_root(tracks, |track, spool| {
            verified
                .get(&(*track, spool))
                .map(|r| r.signature.to_bytes())
        });
        if computed != Some(receipts_root) {
            return false;
        }

        // Canonical bundle ordering matching `tracks` and each `signer_mask`.
        let mut canonical_bundle = Vec::with_capacity(required.len());
        for entry in tracks {
            for spool in entry.signer_mask.iter_spools() {
                if let Some(receipt) = verified.remove(&(entry.track, spool)) {
                    canonical_bundle.push(receipt);
                }
            }
        }

        // Pre-classify admission outside the cache lock.
        let admissions: Vec<TrackAdmission> = canonical_bundle
            .iter()
            .map(|r| self.track_admission(epoch, group, r.track, r.value_hash))
            .collect();

        let mut newly_flagged = Vec::new();
        {
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            for (receipt, admission) in canonical_bundle.iter().zip(admissions) {
                if let Some(existing_sig) =
                    cache.get_sig(epoch, group, &receipt.track, receipt.spool_index)
                {
                    if !existing_sig.matches_typed(&receipt.signature)
                        && cache.record_equivocator(epoch, group, receipt.spool_index)
                    {
                        newly_flagged.push((receipt.spool_index, receipt.track));
                    }
                } else if matches!(admission, TrackAdmission::CurrentRegistered) {
                    cache.insert_receipt(receipt.clone());
                }
            }
            cache.store_block_receipts(epoch, block_id, canonical_bundle);
            cache.set_block_verdict(epoch, group, block_id, BlockVerdict::Valid);
        }

        for (spool_index, track) in newly_flagged {
            warn!(
                epoch = epoch.0,
                group = group.0,
                spool_index,
                %track,
                "spool produced distinct valid signatures for the same receipt; excluding from future signer masks"
            );
        }

        true
    }

    fn promote_unknown_receipts(&self, epoch: EpochNumber, group: GroupIndex) {
        let staged = {
            let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.unknown_tracks(epoch, group)
        };
        if staged.is_empty() {
            return;
        }

        let mut to_promote = Vec::new();
        let mut to_drop = Vec::new();
        for (track, value_hash) in staged {
            match self.track_admission(epoch, group, track, value_hash) {
                TrackAdmission::CurrentRegistered => to_promote.push(track),
                TrackAdmission::Reject => to_drop.push(track),
                TrackAdmission::UnknownYet => {}
            }
        }

        if to_promote.is_empty() && to_drop.is_empty() {
            return;
        }

        let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
        for track in to_promote {
            cache.promote_unknown_track(epoch, group, &track);
        }
        for track in to_drop {
            cache.drop_unknown_track(epoch, group, &track);
        }
    }

    fn clear_pull_attempts(&mut self, block_id: Hash) {
        self.pull_attempts.retain(|&(_, id, _), _| id != block_id);
    }

    fn track_value_hash(&self, track: Address) -> Option<Hash> {
        if let Some(t) = self.context.pending.apply_to_track(track, None) {
            return Some(t.value_hash);
        }
        self.context
            .store
            .get_track(track)
            .ok()
            .flatten()
            .map(|t| t.value_hash)
    }

    fn fold_for_epoch(&self, epoch: EpochNumber) -> Option<GroupFold> {
        let state = self.context.state();
        let bundle = bundle_for_epoch(&state, epoch)?;
        GroupFold::new(effective_total_groups(bundle))
    }

    fn track_admission(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: Address,
        receipt_vh: Hash,
    ) -> TrackAdmission {
        match self.track_packability(epoch, group, track, receipt_vh) {
            Ok(TrackPackability::Packable) => TrackAdmission::CurrentRegistered,
            Ok(TrackPackability::NotReadyYet) => TrackAdmission::UnknownYet,
            Ok(TrackPackability::Obsolete) | Err(_) => TrackAdmission::Reject,
        }
    }

    fn track_epoch_status(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: Address,
    ) -> TrackEpochStatus {
        let Some(fold) = self.fold_for_epoch(epoch) else {
            return TrackEpochStatus::UnknownYet;
        };

        if let Ok(Some(track_info)) = self.context.store.get_track(track) {
            if !track_info.is_coded() || fold.live_group(track_info.group) != group {
                return TrackEpochStatus::InvalidForEpoch;
            }
        }
        match self.context.store.get_object_info(track) {
            Ok(Some(ObjectInfo::Valid {
                registered_epoch,
                certified_epoch,
                ..
            })) => {
                // Reject tracks already certified in an earlier epoch, while keeping
                // same-epoch certifications valid so replay never splits verifier views.
                if is_certifiable_epoch(registered_epoch, epoch)
                    && certified_epoch.is_none_or(|ce| ce >= epoch)
                {
                    TrackEpochStatus::ValidForEpoch
                } else {
                    TrackEpochStatus::InvalidForEpoch
                }
            }
            Ok(Some(_)) => TrackEpochStatus::InvalidForEpoch,
            Ok(None) | Err(_) => match self.context.pending.apply_to_track(track, None) {
                Some(pending)
                    if pending.is_coded() && fold.live_group(pending.group) == group =>
                {
                    TrackEpochStatus::ValidForEpoch
                }
                Some(_) => TrackEpochStatus::InvalidForEpoch,
                None => TrackEpochStatus::UnknownYet,
            },
        }
    }

    fn track_packability(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        track: Address,
        receipt_vh: Hash,
    ) -> Result<TrackPackability, NodeError> {
        let Some(fold) = self.fold_for_epoch(epoch) else {
            return Ok(TrackPackability::NotReadyYet);
        };

        if let Some(track_info) = self
            .context
            .store
            .get_track(track)
            .map_err(|e| NodeError::Store(format!("get_track: {e}")))?
        {
            if track_info.value_hash != receipt_vh
                || fold.live_group(track_info.group) != group
                || !is_stored_track_certifiable(
                    self.context.store.as_ref(),
                    track,
                    &track_info,
                    epoch,
                )
                .map_err(|e| NodeError::Store(format!("is_stored_track_certifiable: {e}")))?
            {
                return Ok(TrackPackability::Obsolete);
            }
            return Ok(TrackPackability::Packable);
        }

        // Fallback: track was confirmed on-chain and slices were already uploaded,
        // while finalized store replay hasn't reached its registration slot yet.
        if let Some(pending) = self.context.pending.apply_to_track(track, None) {
            if pending.is_coded()
                && pending.is_registered()
                && pending.value_hash == receipt_vh
                && fold.live_group(pending.group) == group
            {
                return Ok(TrackPackability::Packable);
            }
            return Ok(TrackPackability::Obsolete);
        }

        Ok(TrackPackability::NotReadyYet)
    }

    /// Sign and queue local slice receipts for stored uncertified tracks in the
    /// certifiable epoch window whose local slice is already on disk.
    ///
    /// Runs after startup catch-up and after each epoch advance, prioritizing the
    /// current epoch first. Returns whether the full scan finished without hitting
    /// the outbound queue cap so a partial pass resumes on the next tick.
    pub(crate) fn emit_local_receipts(
        &self,
        state: &ProtocolState,
    ) -> Result<(usize, bool), NodeError> {
        let outbound_len = self
            .context
            .blocks
            .cache()
            .lock()
            .expect("block cert cache lock")
            .outbound_len();
        let mut remaining_outbound = MAX_OUTBOUND_QUEUE.saturating_sub(outbound_len);
        if remaining_outbound == 0 {
            return Ok((0, false));
        }

        let (emitted, completed) =
            self.emit_epoch_receipts(state, &mut remaining_outbound)?;

        if emitted > 0 {
            info!(
                epoch = state.current.epoch.id.0,
                emitted,
                completed,
                "emitted local receipts for stored uncertified tracks"
            );
        } else {
            debug!(
                epoch = state.current.epoch.id.0,
                "local receipt scan found no stored uncertified tracks"
            );
        }

        Ok((emitted, completed))
    }

    fn emit_epoch_receipts(
        &self,
        state: &ProtocolState,
        remaining_outbound: &mut usize,
    ) -> Result<(usize, bool), NodeError> {
        if *remaining_outbound == 0 {
            return Ok((0, false));
        }

        let bundle = &state.current;
        let epoch = bundle.epoch.id;
        if epoch.is_zero() {
            return Ok((0, true));
        }
        let Some(fold) = GroupFold::new(effective_total_groups(bundle)) else {
            return Ok((0, true));
        };

        let owned_positions = owned_group_positions(
            state,
            self.context.node_address(),
            self.context.params().profile,
        );
        if owned_positions.is_empty() {
            return Ok((0, true));
        }

        let min_epoch = min_certifiable_epoch(epoch);
        let candidates = self
            .context
            .store
            .iter_uncertified_tracks_in_epoch_range(min_epoch, epoch)
            .map_err(|e| NodeError::Store(format!("iter_uncertified_tracks_in_epoch_range: {e}")))?;

        let mut group_tracks: HashMap<GroupIndex, usize> =
            HashMap::with_capacity(owned_positions.len());
        let mut active_groups = owned_positions.len();
        let mut emitted = 0usize;
        let mut completed = true;

        // Prioritize the current epoch ahead of carryover previous-epoch tracks so a
        // burst of abandoned prior-epoch uploads cannot starve fresh tracks.
        let ordered = candidates
            .iter()
            .filter(|&&(reg_epoch, _)| reg_epoch == epoch)
            .chain(
                candidates
                    .iter()
                    .filter(|&&(reg_epoch, _)| reg_epoch != epoch),
            );

        for &(_, track_addr) in ordered {
            if active_groups == 0 {
                break;
            }
            if *remaining_outbound == 0 {
                completed = false;
                break;
            }
            let Some(current_track) = self
                .context
                .store
                .get_track(track_addr)
                .map_err(|e| NodeError::Store(format!("get_track: {e}")))?
            else {
                continue;
            };

            let live_group = fold.live_group(current_track.group);
            let Some(positions) = owned_positions.get(&live_group) else {
                continue;
            };
            if group_tracks.get(&live_group).copied().unwrap_or(0) >= MAX_TRACKS_PER_GROUP {
                continue;
            }
            if !is_stored_track_certifiable(
                self.context.store.as_ref(),
                track_addr,
                &current_track,
                epoch,
            )
            .map_err(|e| NodeError::Store(format!("is_stored_track_certifiable: {e}")))?
            {
                continue;
            }

            let mut emitted_for_track = false;
            for &leaf_pos in positions {
                if *remaining_outbound == 0 {
                    completed = false;
                    break;
                }
                let stored_spool = current_track.group.spool_at(leaf_pos);
                if !self
                    .context
                    .store
                    .has_slice(stored_spool, track_addr)
                    .map_err(|e| NodeError::Store(format!("has_slice: {e}")))?
                {
                    continue;
                }
                if self.context.blocks.record_local_slice_for_bundle(
                    bundle,
                    track_addr,
                    current_track.group,
                    leaf_pos,
                    current_track.value_hash,
                ) {
                    emitted += 1;
                    *remaining_outbound = remaining_outbound.saturating_sub(1);
                    emitted_for_track = true;
                }
            }

            if emitted_for_track {
                let count = group_tracks.entry(live_group).or_insert(0);
                *count += 1;
                if *count >= MAX_TRACKS_PER_GROUP {
                    active_groups = active_groups.saturating_sub(1);
                }
            }
            if !completed {
                break;
            }
        }

        Ok((emitted, completed))
    }
}

enum ParentCheck {
    Valid,
    Pending,
    Invalid,
}

enum TrackAdmission {
    CurrentRegistered,
    UnknownYet,
    Reject,
}

enum TrackEpochStatus {
    ValidForEpoch,
    UnknownYet,
    InvalidForEpoch,
}

enum TrackPackability {
    Packable,
    NotReadyYet,
    Obsolete,
}

fn candidate_peers_for_block(
    group: &tape_api::state::Group,
    width: usize,
    me: Address,
    record: &tape_blocks::BlockRecord,
    extra_endorser: Option<Address>,
) -> Vec<Address> {
    let mut peers = Vec::new();
    let mut push_unique = |node: Address| {
        if node != Address::default() && node != me && !peers.contains(&node) {
            peers.push(node);
        }
    };

    push_unique(record.leader_node);
    if let Some(node) = extra_endorser {
        push_unique(node);
    }
    for spool_idx in record.descendant_leaders.iter_spools() {
        let idx = usize::from(spool_idx);
        if idx < width {
            if let Some(spool) = group.spools.get(idx) {
                push_unique(spool.node);
            }
        }
    }
    peers
}

async fn recv_incoming(
    rx: &mut Option<mpsc::Receiver<IncomingReceipts>>,
) -> Option<IncomingReceipts> {
    match rx.as_mut() {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

fn bundle_for_epoch(state: &tape_protocol::ProtocolState, epoch: EpochNumber) -> Option<&EpochBundle> {
    if state.current.epoch.id == epoch {
        return Some(&state.current);
    }
    state
        .previous
        .as_ref()
        .filter(|prev| prev.epoch.id == epoch)
}

fn effective_total_groups(bundle: &EpochBundle) -> u64 {
    if bundle.epoch.total_groups > 0 {
        bundle.epoch.total_groups
    } else {
        (bundle.groups().len() as u64).max(1)
    }
}

fn effective_leader_window(raw: u64) -> u64 {
    if raw == 0 {
        DEFAULT_LEADER_WINDOW_SLOTS
    } else {
        raw
    }
}

fn effective_turn_slot(
    sync_slot: SlotNumber,
    progress: &crate::core::ingest::IngestProgress,
) -> SlotNumber {
    let progress_slot = progress
        .last_dispatched_slot()
        .max(progress.known_tip().unwrap_or(0));
    SlotNumber(sync_slot.0.max(progress_slot))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use bytemuck::Zeroable;
    use curve25519_dalek::constants::ED25519_BASEPOINT_POINT;
    use curve25519_dalek::scalar::Scalar;
    use peer_memory::MemoryApi;
    use sha2::{Digest, Sha512};
    use tape_api::program::TrackAddress;
    use tape_api::state::{Epoch, Group, System};
    use tape_blocks::{BlockRecord, BlockStore};
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::spooler::VirtualGroup;
    use tape_core::system::{EpochPhase, Spool};
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{SpoolMask, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::ed25519::{Keypair, Pubkey, Signature};
    use tape_crypto::{SignatureScheme, SigningKey, TypedSignatureData};
    use tape_protocol::api::{ApiError, GetBlockRes, PeerReq, PeerRes};
    use tape_protocol::{EpochBundle, ProtocolState};
    use tape_store_memory::MemoryStore;
    use rpc_litesvm::LiteSvmRpc;

    use crate::core::ingest::IngestState;
    use crate::features::block::cache::MAX_UNKNOWN_TRACKS_PER_GROUP;
    use crate::harness::{NodeHarness, TestContext};

    type TestCtx = TestContext;

    struct GroupFixture {
        epoch: EpochNumber,
        group: GroupIndex,
        nodes: Vec<Address>,
        vote_keys: Vec<Keypair>,
        state: ProtocolState,
    }

    impl GroupFixture {
        fn new(epoch: EpochNumber, group: GroupIndex) -> Self {
            let mut rng = rand::thread_rng();
            let mut nodes = Vec::with_capacity(MAX_GROUP_SIZE);
            let mut vote_keys = Vec::with_capacity(MAX_GROUP_SIZE);
            let mut spools = [Spool::zeroed(); MAX_GROUP_SIZE];

            for i in 0..MAX_GROUP_SIZE {
                let node_kp = Keypair::new(&mut rng);
                let vote_kp = Keypair::new(&mut rng);
                let node_addr = node_kp.pubkey().address();
                let vote_addr = vote_kp.pubkey().address();
                spools[i].node = node_addr;
                spools[i].vote_authority = vote_addr;
                nodes.push(node_addr);
                vote_keys.push(vote_kp);
            }

            let mut ep = Epoch::zeroed();
            ep.id = epoch;
            ep.total_groups = 1;
            ep.state.phase = EpochPhase::Active as u64;
            ep.preferences.leader_window_slots = 4;

            let mut grp = Group::zeroed();
            grp.id = group;
            grp.epoch = epoch;
            grp.spools = spools;

            let mut sys = System::zeroed();
            sys.current_epoch = epoch;

            let state = ProtocolState::new(sys, EpochBundle::new(ep, vec![grp]));

            Self {
                epoch,
                group,
                nodes,
                vote_keys,
                state,
            }
        }

        async fn build_node(&self, idx: usize, api: MemoryApi) -> TestCtx {
            let harness = NodeHarness::builder()
                .nodes(25)
                .no_prev_snapshot_tape()
                .api(api)
                .build()
                .await
                .expect("build harness");
            let ctx = harness.ctx_for(0);

            // Point spool `idx` at `ctx`'s own node & vote keys so `in_group`,
            // `is_my_turn`, and `record_local_slice` align with `ctx`.
            let mut state = self.state.clone();
            let mut groups = state.current.groups().to_vec();
            groups[0].spools[idx].node = ctx.node_address();
            groups[0].spools[idx].vote_authority = ctx.vote_authority();
            state.current = EpochBundle::new(state.current.epoch, groups);
            ctx.set_state(state).expect("set state");
            ctx.store
                .set_sync_cursor(SlotNumber(100), None)
                .expect("set sync cursor");
            ctx.ingest.publish(IngestState::AtTip);
            ctx
        }

        fn sign_receipt(
            &self,
            spool_idx: usize,
            track: Address,
            value_hash: Hash,
        ) -> SignedTrackReceipt {
            let msg = receipt_message(self.epoch, self.group, &track);
            let sig = self.vote_keys[spool_idx].sign(msg.as_ref());
            SignedTrackReceipt {
                epoch: self.epoch,
                group: self.group,
                spool_index: spool_idx as u8,
                track,
                value_hash,
                signature: TypedSignatureData::Ed25519(sig.to_bytes()),
            }
        }

        /// Produce a cryptographically valid Ed25519 signature for `spool_idx` using a
        /// non-standard nonce derived from `nonce_tag`, mimicking a Byzantine key holder
        /// sending distinct valid signatures to different peers for the same receipt message.
        fn sign_receipt_alt_nonce(
            &self,
            spool_idx: usize,
            track: Address,
            value_hash: Hash,
            nonce_tag: u8,
        ) -> SignedTrackReceipt {
            let msg = receipt_message(self.epoch, self.group, &track);
            let kp = &self.vote_keys[spool_idx];
            let seed: [u8; 32] = kp.to_keypair_bytes()[..32].try_into().unwrap();
            let pubkey_bytes = kp.pubkey().to_bytes();

            let h = Sha512::digest(seed);
            let mut clamped = [0u8; 32];
            clamped.copy_from_slice(&h[..32]);
            clamped[0] &= 248;
            clamped[31] &= 63;
            clamped[31] |= 64;
            let a = Scalar::from_bytes_mod_order(clamped);

            let mut r_hash = Sha512::new();
            r_hash.update(&h[32..]);
            r_hash.update([nonce_tag]);
            r_hash.update(msg.as_ref());
            let r = Scalar::from_bytes_mod_order_wide(&r_hash.finalize().into());

            let r_point = (r * ED25519_BASEPOINT_POINT).compress().to_bytes();

            let mut k_hash = Sha512::new();
            k_hash.update(r_point);
            k_hash.update(pubkey_bytes);
            k_hash.update(msg.as_ref());
            let k = Scalar::from_bytes_mod_order_wide(&k_hash.finalize().into());

            let s = r + k * a;
            let mut sig_bytes = [0u8; 64];
            sig_bytes[..32].copy_from_slice(&r_point);
            sig_bytes[32..].copy_from_slice(&s.to_bytes());

            // Sanity-check that the verifier accepts this alternate-nonce signature.
            let pk = Pubkey::try_from(kp.pubkey().address()).unwrap();
            let sig = Signature::from_bytes(sig_bytes).unwrap();
            pk.verify(msg.as_ref(), &sig)
                .expect("alternate-nonce ed25519 signature must verify");

            SignedTrackReceipt {
                epoch: self.epoch,
                group: self.group,
                spool_index: spool_idx as u8,
                track,
                value_hash,
                signature: TypedSignatureData::Ed25519(sig_bytes),
            }
        }
    }

    fn seed_live_tape(ctx: &TestCtx, tape: Address, next_track_number: TrackNumber) {
        use tape_store::ops::TapeOps;
        use tape_store::types::TapeInfo;

        ctx.store
            .put_tape(
                tape,
                TapeInfo {
                    id: TapeNumber(1),
                    flags: 0,
                    end_epoch: EpochNumber(u64::MAX),
                    next_track_number,
                    tree_start: TrackNumber(0),
                    authority: Address::default(),
                    delegate: Address::default(),
                    rewind_count: 0,
                    encryption_index: 0,
                },
            )
            .expect("put tape");
    }

    fn seed_track(
        ctx: &TestCtx,
        group: GroupIndex,
        registered_epoch: EpochNumber,
        certified_epoch: Option<EpochNumber>,
        n: u64,
    ) -> (Address, Hash) {
        let mut vh_bytes = [0u8; 32];
        vh_bytes[..8].copy_from_slice(&n.to_le_bytes());
        let value_hash = Hash::from(vh_bytes);
        let tape = Address::new_unique();
        seed_live_tape(ctx, tape, TrackNumber(n + 1));
        let track = CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::from(vh_bytes),
            track_number: TrackNumber(n),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: if certified_epoch.is_some() {
                TrackState::Certified as u8
            } else {
                TrackState::Registered as u8
            },
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup(group.0),
            value_hash,
        };
        let addr = track.address();
        ctx.store.put_track(addr, track).expect("put track");
        ctx.store
            .put_object_info(
                addr,
                ObjectInfo::Valid {
                    track_address: addr,
                    registered_epoch,
                    certified_epoch,
                    slot: SlotNumber(10),
                },
            )
            .expect("put object info");
        if certified_epoch.is_none() {
            ctx.store
                .put_uncertified_track(registered_epoch, addr)
                .expect("put uncertified track");
        }
        (addr, value_hash)
    }

    fn new_manager(ctx: &TestCtx) -> BlockManager<MemoryStore, MemoryApi, LiteSvmRpc> {
        let (_tx, rx) = broadcast::channel(16);
        BlockManager::new(Arc::clone(ctx), rx, CancellationToken::new())
    }

    // Peer receipts for certified and expired-window (`epoch - 2`) tracks are rejected,
    // unknown addresses stay isolated in the tiny staging buffer, and 4,096 incomplete
    // tracks are evicted so a new track can still reach quorum and broadcast its local receipt.
    #[tokio::test]
    async fn cache_evicts_stale_entries() {
        let fixture = GroupFixture::new(EpochNumber(5), GroupIndex(0));
        let ctx = fixture.build_node(19, MemoryApi::noop()).await;
        let mgr = new_manager(&ctx);

        // 1. Already-certified current-epoch track & epoch-2 track must be rejected.
        let (cert_track, cert_vh) =
            seed_track(&ctx, fixture.group, fixture.epoch, Some(fixture.epoch), 1);
        let (old_track, old_vh) =
            seed_track(&ctx, fixture.group, EpochNumber(3), None, 2);
        let rejected = mgr
            .ingest_peer_receipts(
                Some(fixture.nodes[0]),
                vec![
                    fixture.sign_receipt(0, cert_track, cert_vh),
                    fixture.sign_receipt(0, old_track, old_vh),
                ],
            )
            .await;
        assert_eq!(rejected, 0, "certified and expired-window receipts must be rejected");
        assert_eq!(
            ctx.blocks
                .cache()
                .lock()
                .unwrap()
                .tracked_count(fixture.epoch, fixture.group),
            0
        );

        // 2. Flood of unknown/fake track addresses must stay isolated from the main cache.
        let unknown_batch: Vec<SignedTrackReceipt> = (0..(MAX_UNKNOWN_TRACKS_PER_GROUP + 50))
            .map(|i| {
                let mut vh = [0u8; 32];
                vh[..8].copy_from_slice(&(i as u64).to_le_bytes());
                fixture.sign_receipt(0, Address::new_unique(), Hash::from(vh))
            })
            .collect();
        let _ = mgr
            .ingest_peer_receipts(Some(fixture.nodes[0]), unknown_batch)
            .await;
        {
            let cache = ctx.blocks.cache().lock().unwrap();
            assert_eq!(
                cache.tracked_count(fixture.epoch, fixture.group),
                0,
                "unknown addresses must never consume main receipt cache slots"
            );
            assert_eq!(
                cache.unknown_count(fixture.epoch, fixture.group),
                MAX_UNKNOWN_TRACKS_PER_GROUP,
                "unknown staging buffer must remain bounded"
            );
        }

        // 3. Fill the main cache to capacity with 4,096 incomplete (<14) current-epoch tracks.
        let mut partial_batch = Vec::with_capacity(MAX_TRACKS_PER_GROUP);
        for i in 0..MAX_TRACKS_PER_GROUP {
            let (t, vh) = seed_track(&ctx, fixture.group, fixture.epoch, None, 100 + i as u64);
            partial_batch.push(fixture.sign_receipt(0, t, vh));
        }
        let accepted = mgr
            .ingest_peer_receipts(Some(fixture.nodes[0]), partial_batch)
            .await;
        assert_eq!(accepted, MAX_TRACKS_PER_GROUP);

        // 4. A brand-new Registered track still evicts a stale <14 entry, broadcasts its own
        // local receipt, and reaches 14 receipts in `ready_tracks`.
        let (fresh_track, fresh_vh) =
            seed_track(&ctx, fixture.group, fixture.epoch, None, 999_999);
        ctx.blocks.record_local_slice(
            &ctx.state(),
            fixture.epoch,
            fresh_track,
            VirtualGroup(fixture.group.0),
            19,
            fresh_vh,
        );
        {
            let mut cache = ctx.blocks.cache().lock().unwrap();
            let outbound = cache.drain_outbound();
            assert_eq!(outbound.len(), 1);
            assert_eq!(outbound[0].track, fresh_track);
        }

        for spool in 0..13 {
            let r = fixture.sign_receipt(spool, fresh_track, fresh_vh);
            assert_eq!(
                mgr.ingest_peer_receipts(Some(fixture.nodes[spool]), vec![r])
                    .await,
                1
            );
        }

        let ready = ctx
            .blocks
            .cache()
            .lock()
            .unwrap()
            .ready_tracks(fixture.epoch, fixture.group, 14);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, fresh_track);
        assert_eq!(ready[0].2.count(), 14);
    }

    // Issue 2: a Byzantine member sending distinct valid Ed25519 signatures (different nonces)
    // to different peers cannot break verification of an honest leader's block, and gets
    // quarantined from future honest signer masks.
    #[tokio::test]
    async fn equivocating_nonce_pulls_bundle() {
        let fixture = GroupFixture::new(EpochNumber(3), GroupIndex(0));

        let leader_idx = 1;
        let verifier_idx = 18;
        let leader_addr = fixture.nodes[leader_idx];

        let bundles: Arc<Mutex<HashMap<Hash, Vec<SignedTrackReceipt>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let bundles_reader = Arc::clone(&bundles);
        let api = MemoryApi::new(move |peer, req| match req {
            PeerReq::GetBlock(req) => {
                if peer == leader_addr {
                    if let Some(receipts) = bundles_reader.lock().unwrap().get(&req.block_id) {
                        return PeerRes::GetBlock(Ok(GetBlockRes {
                            block_id: req.block_id,
                            receipts: receipts.clone(),
                        }));
                    }
                }
                PeerRes::GetBlock(Err(ApiError::NotFound))
            }
            _ => PeerRes::GetBlock(Err(ApiError::Other("unexpected".into()))),
        });

        let verifier = fixture.build_node(verifier_idx, api).await;
        let mut mgr = new_manager(&verifier);

        let (track, vh) = seed_track(&verifier, fixture.group, fixture.epoch, None, 1);

        // Byzantine spool 0 generates TWO distinct cryptographically valid signatures.
        let sig_for_leader = fixture.sign_receipt_alt_nonce(0, track, vh, 1);
        let sig_for_verifier = fixture.sign_receipt_alt_nonce(0, track, vh, 2);
        assert_ne!(sig_for_leader.signature, sig_for_verifier.signature);

        // Honest spools 1..14 sign deterministically; leader builds B with spools 0..14.
        let mut leader_receipts = vec![sig_for_leader];
        let mut verifier_receipts = vec![sig_for_verifier];
        for spool in 1..14 {
            let r = fixture.sign_receipt(spool, track, vh);
            leader_receipts.push(r.clone());
            verifier_receipts.push(r);
        }

        // Verifier already holds all 14 receipts locally (including spool 0's conflicting sig).
        for r in verifier_receipts {
            let sender = fixture.nodes[usize::from(r.spool_index)];
            assert_eq!(mgr.ingest_peer_receipts(Some(sender), vec![r]).await, 1);
        }

        let mask = SpoolMask::first_n(14);
        let entries = vec![BlockTrackEntry::new(track, mask)];
        let leader_root = compute_receipts_root(&entries, |t, s| {
            leader_receipts
                .iter()
                .find(|r| r.track == *t && r.spool_index == s)
                .map(|r| r.signature.to_bytes())
        })
        .expect("leader root");

        // Confirm local fast-path root genuinely mismatches `leader_root` due to spool 0.
        let local_root = verifier
            .blocks
            .cache()
            .lock()
            .unwrap()
            .compute_receipts_root(fixture.epoch, fixture.group, &entries)
            .expect("local root");
        assert_ne!(local_root, leader_root);

        let block_id = compute_block_id(
            fixture.epoch,
            fixture.group,
            1,
            leader_idx as u8,
            &leader_addr,
            &leader_root,
            &[],
            &entries,
        );
        bundles
            .lock()
            .unwrap()
            .insert(block_id, leader_receipts.clone());

        // Verifier misses fast path, pulls `leader_receipts` from leader, verifies directly,
        // marks the block Valid, pins its bundle, and flags spool 0 as an equivocator.
        let valid = mgr
            .verify_block_receipts(
                fixture.epoch,
                fixture.group,
                block_id,
                1,
                SlotNumber(50),
                &[],
                leader_root,
                &entries,
                &[leader_addr],
                None,
            )
            .await;
        assert!(valid, "honest leader's block must verify despite Byzantine nonce malleability");

        {
            let cache = verifier.blocks.cache().lock().unwrap();
            assert_eq!(
                cache.block_verdict(fixture.epoch, fixture.group, &block_id),
                Some(BlockVerdict::Valid)
            );
            assert!(cache.get_block_receipts(&block_id).is_some());
            assert!(
                cache.is_equivocator(fixture.epoch, fixture.group, 0),
                "spool 0 must be quarantined as an equivocator"
            );
        }

        // Next track with 15 signers (0..15): verifier's `ready_tracks` drops spool 0
        // from the proposed `signer_mask` so spool 0 cannot keep forcing fallback pulls.
        let (track2, vh2) = seed_track(&verifier, fixture.group, fixture.epoch, None, 2);
        for spool in 0..15 {
            let r = fixture.sign_receipt(spool, track2, vh2);
            mgr.ingest_peer_receipts(Some(fixture.nodes[spool]), vec![r])
                .await;
        }
        let ready = verifier
            .blocks
            .cache()
            .lock()
            .unwrap()
            .ready_tracks(fixture.epoch, fixture.group, 14);
        let (_, _, mask2) = ready
            .iter()
            .find(|(t, _, _)| *t == track2)
            .expect("track2 ready");
        assert!(
            !mask2.contains(0),
            "quarantined equivocator spool 0 must be excluded when >=14 honest signers exist"
        );
        assert_eq!(mask2.count(), 14);
    }

    // Issue 3A: a failed receipt check leaves the block Pending (not permanently false),
    // and succeeds once the missing receipt arrives locally and tick() runs again.
    #[tokio::test]
    async fn pending_recovers_on_receipt() {
        let fixture = GroupFixture::new(EpochNumber(4), GroupIndex(0));
        let verifier = fixture.build_node(18, MemoryApi::noop()).await;
        let mut mgr = new_manager(&verifier);

        let (track, vh) = seed_track(&verifier, fixture.group, fixture.epoch, None, 1);
        let all_receipts: Vec<SignedTrackReceipt> = (0..14)
            .map(|s| fixture.sign_receipt(s, track, vh))
            .collect();

        // Verifier initially receives only 13 of the 14 receipts.
        for r in &all_receipts[..13] {
            let sender = fixture.nodes[usize::from(r.spool_index)];
            mgr.ingest_peer_receipts(Some(sender), vec![r.clone()])
                .await;
        }

        let mask = SpoolMask::first_n(14);
        let entries = vec![BlockTrackEntry::new(track, mask)];
        let root = compute_receipts_root(&entries, |t, s| {
            all_receipts
                .iter()
                .find(|r| r.track == *t && r.spool_index == s)
                .map(|r| r.signature.to_bytes())
        })
        .expect("root");
        let proposer = fixture.nodes[0];
        let block_id = compute_block_id(
            fixture.epoch,
            fixture.group,
            1,
            0,
            &proposer,
            &root,
            &[],
            &entries,
        );

        let record = BlockRecord {
            parents: Vec::new(),
            leader_spool: 0,
            leader_node: proposer,
            turn: 1,
            slot: SlotNumber(4),
            seq: 0,
            receipts_root: root,
            tracks: entries.clone(),
            descendant_leaders: SpoolMask::from_spool(0),
            finalized: false,
        };
        TapeBlockStore::new(verifier.store.as_ref())
            .put_block(fixture.epoch, fixture.group, block_id, &record)
            .expect("store block");

        // First tick: pull from proposer fails (noop API), so verdict must be Pending.
        mgr.tick().await.expect("tick 1");
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &block_id),
            Some(BlockVerdict::Pending)
        );

        // Missing 14th receipt arrives; next tick re-checks via 0-RPC fast path and flips Valid.
        mgr.ingest_peer_receipts(Some(fixture.nodes[13]), vec![all_receipts[13].clone()])
            .await;
        mgr.tick().await.expect("tick 2");
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &block_id),
            Some(BlockVerdict::Valid)
        );
    }

    // Issue 3B (4-set withholding halt): malicious proposer M gives its receipt to honest H1
    // only, refuses pulls from verifier V (and even sends V a conflicting valid signature).
    // V keeps B1 Pending until H1 endorses B1 in B2, then pulls B1 from H1, verifies B1,
    // and includes B2 in `unfinalized_tips`.
    #[tokio::test]
    async fn pending_recovers_via_endorser() {
        let fixture = GroupFixture::new(EpochNumber(6), GroupIndex(0));

        let malicious_spool = 0usize;
        let endorser_spool = 1usize;
        let verifier_spool = 18usize;
        let malicious_addr = fixture.nodes[malicious_spool];
        let endorser_addr = fixture.nodes[endorser_spool];

        let endorser_bundles: Arc<Mutex<HashMap<Hash, Vec<SignedTrackReceipt>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let reader = Arc::clone(&endorser_bundles);
        let api = MemoryApi::new(move |peer, req| match req {
            PeerReq::GetBlock(req) => {
                // Malicious proposer ALWAYS refuses pulls from V.
                if peer == malicious_addr {
                    return PeerRes::GetBlock(Err(ApiError::Other("withheld".into())));
                }
                // Honest endorser H1 serves B1's verified bundle once it endorsed B1.
                if peer == endorser_addr {
                    if let Some(recs) = reader.lock().unwrap().get(&req.block_id) {
                        return PeerRes::GetBlock(Ok(GetBlockRes {
                            block_id: req.block_id,
                            receipts: recs.clone(),
                        }));
                    }
                }
                PeerRes::GetBlock(Err(ApiError::NotFound))
            }
            _ => PeerRes::GetBlock(Err(ApiError::Other("unexpected".into()))),
        });

        let verifier = fixture.build_node(verifier_spool, api).await;
        let mut mgr = new_manager(&verifier);
        let (track, vh) = seed_track(&verifier, fixture.group, fixture.epoch, None, 1);

        // M gives `sig_for_h1` to H1 (and commits to it in B1), while withholding from V
        // (and even handing V a conflicting valid signature `sig_for_v`).
        let sig_for_h1 = fixture.sign_receipt_alt_nonce(malicious_spool, track, vh, 10);
        let sig_for_v = fixture.sign_receipt_alt_nonce(malicious_spool, track, vh, 20);
        let mut b1_bundle = vec![sig_for_h1];
        for spool in 1..14 {
            let r = fixture.sign_receipt(spool, track, vh);
            b1_bundle.push(r.clone());
            mgr.ingest_peer_receipts(Some(fixture.nodes[spool]), vec![r])
                .await;
        }
        mgr.ingest_peer_receipts(Some(malicious_addr), vec![sig_for_v])
            .await;

        let mask = SpoolMask::first_n(14);
        let entries = vec![BlockTrackEntry::new(track, mask)];
        let b1_root = compute_receipts_root(&entries, |t, s| {
            b1_bundle
                .iter()
                .find(|r| r.track == *t && r.spool_index == s)
                .map(|r| r.signature.to_bytes())
        })
        .expect("b1 root");
        let b1_id = compute_block_id(
            fixture.epoch,
            fixture.group,
            1,
            malicious_spool as u8,
            &malicious_addr,
            &b1_root,
            &[],
            &entries,
        );

        let b1_record = BlockRecord {
            parents: Vec::new(),
            leader_spool: malicious_spool as u8,
            leader_node: malicious_addr,
            turn: 1,
            slot: SlotNumber(4),
            seq: 0,
            receipts_root: b1_root,
            tracks: entries.clone(),
            descendant_leaders: SpoolMask::from_spool(malicious_spool as u8),
            finalized: false,
        };
        TapeBlockStore::new(verifier.store.as_ref())
            .put_block(fixture.epoch, fixture.group, b1_id, &b1_record)
            .expect("put b1");

        // Tick 1: M withholds -> B1 is Pending and NOT in V's valid tips.
        mgr.tick().await.expect("tick 1");
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &b1_id),
            Some(BlockVerdict::Pending)
        );

        // Honest H1 (which verified B1) serves B1's bundle and posts B2 -> [B1],
        // updating B1.descendant_leaders to include `endorser_spool`.
        endorser_bundles.lock().unwrap().insert(b1_id, b1_bundle);
        let mut updated_b1 = b1_record.clone();
        updated_b1.descendant_leaders.insert(endorser_spool as u8);
        let b2_id = compute_block_id(
            fixture.epoch,
            fixture.group,
            2,
            endorser_spool as u8,
            &endorser_addr,
            &Hash::default(),
            &[b1_id],
            &[],
        );
        let b2_record = BlockRecord {
            parents: vec![b1_id],
            leader_spool: endorser_spool as u8,
            leader_node: endorser_addr,
            turn: 2,
            slot: SlotNumber(8),
            seq: 0,
            receipts_root: Hash::default(),
            tracks: Vec::new(),
            descendant_leaders: SpoolMask::from_spool(endorser_spool as u8),
            finalized: false,
        };
        let mut block_store = TapeBlockStore::new(verifier.store.as_ref());
        block_store
            .put_block(fixture.epoch, fixture.group, b1_id, &updated_b1)
            .expect("update b1 endorsers");
        block_store
            .put_block(fixture.epoch, fixture.group, b2_id, &b2_record)
            .expect("put b2");

        // Tick 2: V sees H1 as a new endorser of Pending B1, pulls B1 from H1, verifies B1,
        // and now treats both B1 and B2 as valid (tip = [B2]).
        mgr.tick().await.expect("tick 2");
        {
            let cache = verifier.blocks.cache().lock().unwrap();
            assert_eq!(
                cache.block_verdict(fixture.epoch, fixture.group, &b1_id),
                Some(BlockVerdict::Valid),
                "B1 must recover to Valid once pulled from honest endorser H1"
            );
            assert_eq!(
                cache.block_verdict(fixture.epoch, fixture.group, &b2_id),
                Some(BlockVerdict::Valid)
            );
            assert!(cache.is_equivocator(fixture.epoch, fixture.group, malicious_spool as u8));
        }

        let tips = unfinalized_tips(
            &TapeBlockStore::new(verifier.store.as_ref()),
            fixture.epoch,
            fixture.group,
            |id, _| {
                verifier
                    .blocks
                    .cache()
                    .lock()
                    .unwrap()
                    .block_verdict(fixture.epoch, fixture.group, id)
                    == Some(BlockVerdict::Valid)
            },
        )
        .expect("unfinalized_tips");
        assert_eq!(tips, vec![b2_id]);
    }

    // Skipped Solana slots freeze `sync_cursor`; `effective_turn_slot` advances
    // with ingest progress (`last_dispatched_slot` / `known_tip`) so leader turns
    // do not stall behind chain tip.
    #[test]
    fn skipped_slot_turn() {
        let bus = crate::core::ingest::IngestBus::new();
        let progress = bus.progress();
        // Before live progress arrives, falls back to sync_cursor.
        assert_eq!(
            effective_turn_slot(SlotNumber(100), &progress),
            SlotNumber(100)
        );
        // Catch-up skipped window advances last_dispatched_slot.
        progress.record_dispatched(125);
        assert_eq!(
            effective_turn_slot(SlotNumber(100), &progress),
            SlotNumber(125)
        );
        // Near-tip skipped slot advances known_tip beyond last_dispatched_slot.
        progress.record_tip(132);
        assert_eq!(
            effective_turn_slot(SlotNumber(100), &progress),
            SlotNumber(132)
        );
        // Never moves backwards below sync_cursor.
        assert_eq!(
            effective_turn_slot(SlotNumber(200), &progress),
            SlotNumber(200)
        );
    }

    #[tokio::test]
    async fn turn_zero_omission() {
        let fixture = GroupFixture::new(EpochNumber(3), GroupIndex(0));
        let verifier = fixture.build_node(18, MemoryApi::noop()).await;
        let mut mgr = new_manager(&verifier);

        let prev_epoch = EpochNumber(2);
        let e_last = Hash::from([0xE2; 32]);
        let prev_rec = BlockRecord {
            parents: Vec::new(),
            leader_spool: 0,
            leader_node: fixture.nodes[0],
            turn: 10,
            slot: SlotNumber(40),
            seq: 0,
            receipts_root: Hash::default(),
            tracks: Vec::new(),
            descendant_leaders: SpoolMask::from_spool(0),
            finalized: true,
        };
        TapeBlockStore::new(verifier.store.as_ref())
            .put_block(prev_epoch, GroupIndex(0), e_last, &prev_rec)
            .expect("put prev finalized block");

        let omitted_id = Hash::from([0x11; 32]);
        assert!(
            !mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                omitted_id,
                1,
                SlotNumber(60),
                &[],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &omitted_id),
            Some(BlockVerdict::Invalid)
        );

        let root_id = Hash::from([0x22; 32]);
        assert!(
            mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                root_id,
                1,
                SlotNumber(60),
                &[e_last],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &root_id),
            Some(BlockVerdict::Valid)
        );

        let root_rec = BlockRecord {
            parents: vec![e_last],
            leader_spool: 0,
            leader_node: fixture.nodes[0],
            turn: 1,
            slot: SlotNumber(60),
            seq: 0,
            receipts_root: Hash::default(),
            tracks: Vec::new(),
            descendant_leaders: SpoolMask::from_spool(0),
            finalized: false,
        };
        TapeBlockStore::new(verifier.store.as_ref())
            .put_block(fixture.epoch, fixture.group, root_id, &root_rec)
            .expect("put root");

        let repeat_id = Hash::from([0x33; 32]);
        assert!(
            !mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                repeat_id,
                2,
                SlotNumber(64),
                &[root_id, e_last],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &repeat_id),
            Some(BlockVerdict::Invalid)
        );

        let bogus_id = Hash::from([0x44; 32]);
        assert!(
            !mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                bogus_id,
                2,
                SlotNumber(64),
                &[Hash::from([0xFF; 32])],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &bogus_id),
            Some(BlockVerdict::Invalid)
        );

        let child_id = Hash::from([0x55; 32]);
        assert!(
            mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                child_id,
                2,
                SlotNumber(64),
                &[root_id],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(fixture.epoch, fixture.group, &child_id),
            Some(BlockVerdict::Valid)
        );
    }

    #[tokio::test]
    async fn start_slot_barrier_verify() {
        let curr_fixture = GroupFixture::new(EpochNumber(5), GroupIndex(0));
        let verifier = curr_fixture.build_node(18, MemoryApi::noop()).await;

        let mut state = (*verifier.state()).clone();
        state.current.epoch.start_slot = SlotNumber(500);
        let mut prev_epoch = state.current.epoch;
        prev_epoch.id = EpochNumber(4);
        prev_epoch.start_slot = SlotNumber(100);
        let mut prev_groups = state.current.groups().to_vec();
        prev_groups[0].epoch = EpochNumber(4);
        state.previous = Some(EpochBundle::new(prev_epoch, prev_groups));
        verifier.set_state(state).expect("set state");

        let e4_last = Hash::from([0xE4; 32]);
        verifier
            .store
            .set_epoch_lineage(
                EpochNumber(4),
                &EpochLineage {
                    group_count: 1,
                    group_tips: vec![vec![e4_last]],
                },
            )
            .expect("seed e4 lineage");

        // Caught up to 499 (before Epoch 5 start_slot 500): Epoch 5 verification stays Pending.
        verifier
            .store
            .set_sync_cursor(SlotNumber(499), None)
            .expect("set sync cursor");

        let mut mgr = new_manager(&verifier);

        let e5_id = Hash::from([0xC5; 32]);
        assert!(
            !mgr.verify_block_receipts(
                EpochNumber(5),
                GroupIndex(0),
                e5_id,
                1,
                SlotNumber(500),
                &[e4_last],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(EpochNumber(5), GroupIndex(0), &e5_id),
            Some(BlockVerdict::Pending)
        );

        // Once caught up to start_slot (500), Epoch 5 root verifies immediately with no grace delay.
        verifier
            .store
            .set_sync_cursor(SlotNumber(500), None)
            .expect("advance sync cursor to start_slot");
        assert!(
            mgr.verify_block_receipts(
                EpochNumber(5),
                GroupIndex(0),
                e5_id,
                1,
                SlotNumber(500),
                &[e4_last],
                Hash::default(),
                &[],
                &[],
                None,
            )
            .await
        );
        assert_eq!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .block_verdict(EpochNumber(5), GroupIndex(0), &e5_id),
            Some(BlockVerdict::Valid)
        );
    }

    #[tokio::test]
    async fn cross_epoch_packability_and_double_cert_guard() {
        let fixture = GroupFixture::new(EpochNumber(5), GroupIndex(0));
        let ctx = fixture.build_node(18, MemoryApi::noop()).await;
        let mgr = new_manager(&ctx);

        // 1. Registered in epoch.prev() (4) and uncertified -> admitted, packable, and valid for epoch 5.
        let (prev_track, prev_vh) = seed_track(&ctx, fixture.group, EpochNumber(4), None, 1);
        assert!(matches!(
            mgr.track_admission(EpochNumber(5), fixture.group, prev_track, prev_vh),
            TrackAdmission::CurrentRegistered
        ));
        assert!(matches!(
            mgr.track_packability(EpochNumber(5), fixture.group, prev_track, prev_vh)
                .expect("packability"),
            TrackPackability::Packable
        ));
        assert!(matches!(
            mgr.track_epoch_status(EpochNumber(5), fixture.group, prev_track),
            TrackEpochStatus::ValidForEpoch
        ));

        // 2. Registered in epoch - 2 (3) and uncertified -> rejected everywhere (outside {4, 5}).
        let (stale_track, stale_vh) = seed_track(&ctx, fixture.group, EpochNumber(3), None, 2);
        assert!(matches!(
            mgr.track_admission(EpochNumber(5), fixture.group, stale_track, stale_vh),
            TrackAdmission::Reject
        ));
        assert!(matches!(
            mgr.track_packability(EpochNumber(5), fixture.group, stale_track, stale_vh)
                .expect("packability"),
            TrackPackability::Obsolete
        ));
        assert!(matches!(
            mgr.track_epoch_status(EpochNumber(5), fixture.group, stale_track),
            TrackEpochStatus::InvalidForEpoch
        ));

        // 3. BFT double-cert guard: certified in prior epoch (4 < 5) MUST be rejected by verifier.
        let (prior_cert, prior_vh) =
            seed_track(&ctx, fixture.group, EpochNumber(4), Some(EpochNumber(4)), 3);
        assert!(matches!(
            mgr.track_packability(EpochNumber(5), fixture.group, prior_cert, prior_vh)
                .expect("packability"),
            TrackPackability::Obsolete
        ));
        assert!(matches!(
            mgr.track_epoch_status(EpochNumber(5), fixture.group, prior_cert),
            TrackEpochStatus::InvalidForEpoch
        ));

        // 4. BFT replay view consistency: registered in 4, already certified in 5 (ce == 5 >= 5)
        //    is no longer packable for new blocks, but MUST stay ValidForEpoch for epoch 5 verification.
        let (same_epoch_cert, same_vh) =
            seed_track(&ctx, fixture.group, EpochNumber(4), Some(EpochNumber(5)), 4);
        assert!(matches!(
            mgr.track_packability(EpochNumber(5), fixture.group, same_epoch_cert, same_vh)
                .expect("packability"),
            TrackPackability::Obsolete
        ));
        assert!(matches!(
            mgr.track_epoch_status(EpochNumber(5), fixture.group, same_epoch_cert),
            TrackEpochStatus::ValidForEpoch
        ));

        // 5. Wrong group check when total_groups > 1.
        let mut two_group_state = (*ctx.state()).clone();
        two_group_state.current.epoch.total_groups = 2;
        ctx.set_state(two_group_state).expect("set 2 groups");
        let (group1_track, group1_vh) = seed_track(&ctx, GroupIndex(1), EpochNumber(4), None, 5);
        assert!(matches!(
            mgr.track_admission(EpochNumber(5), GroupIndex(0), group1_track, group1_vh),
            TrackAdmission::Reject
        ));
        assert!(matches!(
            mgr.track_packability(EpochNumber(5), GroupIndex(0), group1_track, group1_vh)
                .expect("packability"),
            TrackPackability::Obsolete
        ));
        assert!(matches!(
            mgr.track_epoch_status(EpochNumber(5), GroupIndex(0), group1_track),
            TrackEpochStatus::InvalidForEpoch
        ));
    }

    fn make_coded_track(vgroup: VirtualGroup, state: TrackState, n: u64) -> CompressedTrack {
        let mut vh_bytes = [0u8; 32];
        vh_bytes[..8].copy_from_slice(&n.to_le_bytes());
        let value_hash = Hash::from(vh_bytes);
        CompressedTrack {
            tape: Address::new_unique(),
            tape_number: TapeNumber(1),
            key_hash: value_hash,
            track_number: TrackNumber(n),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: state as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: vgroup,
            value_hash,
        }
    }

    #[tokio::test]
    async fn emit_local_receipts_once_for_stored_current_epoch_track() {
        let fixture = GroupFixture::new(EpochNumber(4), GroupIndex(0));
        let my_leaf_pos = 18usize;
        let ctx = fixture.build_node(my_leaf_pos, MemoryApi::noop()).await;

        // Use a folded virtual group (VirtualGroup(5) folds to live GroupIndex(0) when
        // total_groups == 1) to verify slice lookup uses `track.group.spool_at(leaf_pos)`.
        let vgroup = VirtualGroup(5);
        let track = make_coded_track(vgroup, TrackState::Registered, 42);
        let track_addr = track.address();

        seed_live_tape(&ctx, track.tape, TrackNumber(43));
        ctx.store.put_track(track_addr, track).expect("put track");
        ctx.store
            .put_object_info(
                track_addr,
                ObjectInfo::Valid {
                    track_address: track_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(20),
                },
            )
            .expect("put object info");
        ctx.store
            .put_uncertified_track(fixture.epoch, track_addr)
            .expect("put uncertified");
        ctx.store
            .put_slice(vgroup.spool_at(my_leaf_pos), track_addr, vec![0xAB; 64])
            .expect("put local slice");

        // Fresh BlockManager simulates restart with an empty in-memory BlockCertCache.
        let mut mgr = new_manager(&ctx);
        assert_eq!(
            ctx.blocks
                .cache()
                .lock()
                .unwrap()
                .tracked_count(fixture.epoch, fixture.group),
            0
        );

        mgr.tick().await.expect("first tick emits receipts");

        let outbound = {
            let mut cache = ctx.blocks.cache().lock().unwrap();
            assert_eq!(cache.tracked_count(fixture.epoch, fixture.group), 1);
            assert!(cache
                .get_sig(fixture.epoch, fixture.group, &track_addr, my_leaf_pos as u8)
                .is_some());
            cache.drain_outbound()
        };
        assert_eq!(outbound.len(), 1);
        let receipt = &outbound[0];
        assert_eq!(receipt.epoch, fixture.epoch);
        assert_eq!(receipt.group, fixture.group);
        assert_eq!(receipt.spool_index, my_leaf_pos as u8);
        assert_eq!(receipt.track, track_addr);
        assert_eq!(receipt.value_hash, track.value_hash);

        // Verify the emitted signature cryptographically against this node's vote_authority.
        let msg = receipt_message(fixture.epoch, fixture.group, &track_addr);
        receipt
            .signature
            .verify(&ctx.vote_authority(), msg.as_ref())
            .expect("re-seeded receipt signature must verify");

        // Subsequent ticks must not re-scan or re-emit.
        mgr.tick().await.expect("second tick is no-op");
        assert!(ctx.blocks.cache().lock().unwrap().drain_outbound().is_empty());
    }

    #[tokio::test]
    async fn emit_local_receipts_skips_certified_invalidated_deleted_raw_past_and_missing_slice() {
        use tape_store::types::SystemObjectKind;

        let fixture = GroupFixture::new(EpochNumber(5), GroupIndex(0));
        let my_leaf_pos = 18usize;
        let ctx = fixture.build_node(my_leaf_pos, MemoryApi::noop()).await;
        let vgroup = VirtualGroup(0);
        let my_spool = vgroup.spool_at(my_leaf_pos);

        // 1. Valid current-epoch Registered coded track WITH local slice (SHOULD emit).
        let good = make_coded_track(vgroup, TrackState::Registered, 1);
        let good_addr = good.address();
        seed_live_tape(&ctx, good.tape, TrackNumber(2));
        ctx.store.put_track(good_addr, good).expect("put good");
        ctx.store
            .put_object_info(
                good_addr,
                ObjectInfo::Valid {
                    track_address: good_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(10),
                },
            )
            .expect("put good info");
        ctx.store
            .put_uncertified_track(fixture.epoch, good_addr)
            .expect("put good uncertified");
        ctx.store
            .put_slice(my_spool, good_addr, vec![1u8; 32])
            .expect("put good slice");

        // 2. Certified coded track WITH local slice (must NOT emit).
        let mut cert_stored = make_coded_track(vgroup, TrackState::Registered, 2);
        let cert_addr = cert_stored.address();
        cert_stored.state = TrackState::Certified as u8;
        seed_live_tape(&ctx, cert_stored.tape, TrackNumber(3));
        ctx.store
            .put_track(cert_addr, cert_stored)
            .expect("put cert");
        ctx.store
            .put_object_info(
                cert_addr,
                ObjectInfo::Valid {
                    track_address: cert_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: Some(fixture.epoch),
                    slot: SlotNumber(11),
                },
            )
            .expect("put cert info");
        ctx.store
            .put_uncertified_track(fixture.epoch, cert_addr)
            .expect("seed stale uncertified row");
        ctx.store
            .put_slice(my_spool, cert_addr, vec![2u8; 32])
            .expect("put cert slice");

        // 3. Invalidated track WITH local slice (must NOT emit).
        let mut inv_stored = make_coded_track(vgroup, TrackState::Registered, 3);
        let inv_addr = inv_stored.address();
        inv_stored.state = TrackState::Invalidated as u8;
        seed_live_tape(&ctx, inv_stored.tape, TrackNumber(4));
        ctx.store.put_track(inv_addr, inv_stored).expect("put inv");
        ctx.store
            .put_object_info(
                inv_addr,
                ObjectInfo::Invalid {
                    epoch: fixture.epoch,
                    slot: SlotNumber(12),
                    counted: None,
                },
            )
            .expect("put inv info");
        ctx.store
            .put_uncertified_track(fixture.epoch, inv_addr)
            .expect("seed stale uncertified row");
        ctx.store
            .put_slice(my_spool, inv_addr, vec![3u8; 32])
            .expect("put inv slice");

        // 4. Deleted track (absent from TrackCol, ObjectInfo::Deleted) WITH local slice (must NOT emit).
        let del = make_coded_track(vgroup, TrackState::Registered, 4);
        let del_addr = del.address();
        ctx.store
            .put_object_info(
                del_addr,
                ObjectInfo::Deleted {
                    kind: None,
                    track_address: del_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: fixture.epoch,
                    deleted_epoch: fixture.epoch,
                },
            )
            .expect("put del info");
        ctx.store
            .put_uncertified_track(fixture.epoch, del_addr)
            .expect("seed stale uncertified row");
        ctx.store
            .put_slice(my_spool, del_addr, vec![4u8; 32])
            .expect("put del slice");

        // 5. Current-epoch Registered coded track WITHOUT local slice (must NOT emit).
        let no_slice = make_coded_track(vgroup, TrackState::Registered, 5);
        let no_slice_addr = no_slice.address();
        seed_live_tape(&ctx, no_slice.tape, TrackNumber(6));
        ctx.store
            .put_track(no_slice_addr, no_slice)
            .expect("put no_slice");
        ctx.store
            .put_object_info(
                no_slice_addr,
                ObjectInfo::Valid {
                    track_address: no_slice_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(14),
                },
            )
            .expect("put no_slice info");
        ctx.store
            .put_uncertified_track(fixture.epoch, no_slice_addr)
            .expect("put no_slice uncertified");
        ctx.store
            .put_slice(vgroup.spool_at(0), no_slice_addr, vec![5u8; 32])
            .expect("put peer slice only");

        // 6. System track WITH local slice (must NOT emit).
        let sys_track = make_coded_track(vgroup, TrackState::Registered, 6);
        let sys_addr = sys_track.address();
        seed_live_tape(&ctx, sys_track.tape, TrackNumber(7));
        ctx.store
            .put_track(sys_addr, sys_track)
            .expect("put sys");
        ctx.store
            .put_object_info(
                sys_addr,
                ObjectInfo::System {
                    kind: SystemObjectKind::History,
                    track_address: sys_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(15),
                },
            )
            .expect("put sys info");
        ctx.store
            .put_uncertified_track(fixture.epoch, sys_addr)
            .expect("seed stale uncertified row");
        ctx.store
            .put_slice(my_spool, sys_addr, vec![6u8; 32])
            .expect("put sys slice");

        // 7. Inline (raw) track (must NOT emit).
        let mut raw_track = make_coded_track(vgroup, TrackState::Registered, 7);
        raw_track.value_kind = ValueKind::Inline as u8;
        let raw_addr = raw_track.address();
        seed_live_tape(&ctx, raw_track.tape, TrackNumber(8));
        ctx.store.put_track(raw_addr, raw_track).expect("put raw");
        ctx.store
            .put_object_info(
                raw_addr,
                ObjectInfo::Valid {
                    track_address: raw_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(16),
                },
            )
            .expect("put raw info");
        ctx.store
            .put_uncertified_track(fixture.epoch, raw_addr)
            .expect("seed stale uncertified row");
        ctx.store
            .put_slice(my_spool, raw_addr, vec![7u8; 32])
            .expect("put raw slice");

        // 8. Epoch-2 (epoch 3) Registered track WITH local slice (must NOT emit in epoch 5).
        let old = make_coded_track(vgroup, TrackState::Registered, 8);
        let old_addr = old.address();
        seed_live_tape(&ctx, old.tape, TrackNumber(9));
        ctx.store.put_track(old_addr, old).expect("put old");
        ctx.store
            .put_object_info(
                old_addr,
                ObjectInfo::Valid {
                    track_address: old_addr,
                    registered_epoch: EpochNumber(3),
                    certified_epoch: None,
                    slot: SlotNumber(5),
                },
            )
            .expect("put old info");
        ctx.store
            .put_uncertified_track(EpochNumber(3), old_addr)
            .expect("put old uncertified");
        ctx.store
            .put_slice(my_spool, old_addr, vec![8u8; 32])
            .expect("put old slice");

        let mut mgr = new_manager(&ctx);
        mgr.tick().await.expect("tick");

        let outbound = ctx.blocks.cache().lock().unwrap().drain_outbound();
        assert_eq!(outbound.len(), 1, "only the single valid stored track should be re-emitted");
        assert_eq!(outbound[0].track, good_addr);
        assert_eq!(outbound[0].epoch, fixture.epoch);
    }

    #[tokio::test]
    async fn emit_local_receipts_across_advance_epoch() {
        let fixture = GroupFixture::new(EpochNumber(4), GroupIndex(0));
        let my_leaf_pos = 18usize;
        let ctx = fixture.build_node(my_leaf_pos, MemoryApi::noop()).await;

        let vgroup = VirtualGroup(0);
        let track = make_coded_track(vgroup, TrackState::Registered, 99);
        let track_addr = track.address();
        seed_live_tape(&ctx, track.tape, TrackNumber(100));
        ctx.store.put_track(track_addr, track).expect("put track");
        ctx.store
            .put_object_info(
                track_addr,
                ObjectInfo::Valid {
                    track_address: track_addr,
                    registered_epoch: EpochNumber(4),
                    certified_epoch: None,
                    slot: SlotNumber(95),
                },
            )
            .expect("put info");
        ctx.store
            .put_uncertified_track(EpochNumber(4), track_addr)
            .expect("put uncertified");
        ctx.store
            .put_slice(vgroup.spool_at(my_leaf_pos), track_addr, vec![0xCC; 32])
            .expect("put slice");

        let mut mgr = new_manager(&ctx);
        mgr.tick().await.expect("epoch 4 tick");
        let out_e4 = ctx.blocks.cache().lock().unwrap().drain_outbound();
        assert_eq!(out_e4.len(), 1);
        assert_eq!(out_e4[0].epoch, EpochNumber(4));
        assert_eq!(out_e4[0].track, track_addr);

        // AdvanceEpoch(4 -> 5) in Sync phase with start_slot = 500.
        let mut next_state = (*ctx.state()).clone();
        next_state.previous = Some(next_state.current.clone());
        next_state.current.epoch.id = EpochNumber(5);
        next_state.current.epoch.start_slot = SlotNumber(500);
        next_state.current.epoch.state.phase = EpochPhase::Sync as u64;
        let mut groups = next_state.current.groups().to_vec();
        groups[0].epoch = EpochNumber(5);
        next_state.current = EpochBundle::new(next_state.current.epoch, groups);
        ctx.set_state(next_state).expect("advance to epoch 5");

        // Before store reaches start_slot 500, local receipt emission waits for the barrier.
        mgr.tick().await.expect("epoch 5 pre-barrier tick");
        assert!(ctx.blocks.cache().lock().unwrap().drain_outbound().is_empty());

        // Once store reaches start_slot 500 (even during Sync), BlockManager emits
        // an Epoch 5 receipt for the uncertified Epoch 4 track.
        ctx.store
            .set_sync_cursor(SlotNumber(500), None)
            .expect("reach epoch 5 start_slot");
        mgr.tick().await.expect("epoch 5 tick");
        let out_e5 = ctx.blocks.cache().lock().unwrap().drain_outbound();
        assert_eq!(out_e5.len(), 1);
        assert_eq!(out_e5[0].epoch, EpochNumber(5));
        assert_eq!(out_e5[0].track, track_addr);

        // Next tick in Epoch 5 does not re-emit.
        mgr.tick().await.expect("second epoch 5 tick");
        assert!(ctx.blocks.cache().lock().unwrap().drain_outbound().is_empty());

        // AdvanceEpoch(5 -> 6): Epoch 4 track is now epoch - 2 and MUST NOT re-emit in Epoch 6.
        let mut e6_state = (*ctx.state()).clone();
        e6_state.previous = Some(e6_state.current.clone());
        e6_state.current.epoch.id = EpochNumber(6);
        e6_state.current.epoch.start_slot = SlotNumber(900);
        let mut e6_groups = e6_state.current.groups().to_vec();
        e6_groups[0].epoch = EpochNumber(6);
        e6_state.current = EpochBundle::new(e6_state.current.epoch, e6_groups);
        ctx.set_state(e6_state).expect("advance to epoch 6");
        ctx.store
            .set_sync_cursor(SlotNumber(900), None)
            .expect("reach epoch 6 start_slot");
        mgr.tick().await.expect("epoch 6 tick");
        assert!(ctx.blocks.cache().lock().unwrap().drain_outbound().is_empty());
    }

    #[tokio::test]
    async fn emit_local_receipts_respects_outbound_queue_bound_and_resumes() {
        let fixture = GroupFixture::new(EpochNumber(4), GroupIndex(0));
        let my_leaf_pos = 18usize;
        let ctx = fixture.build_node(my_leaf_pos, MemoryApi::noop()).await;
        let vgroup = VirtualGroup(0);
        let my_spool = vgroup.spool_at(my_leaf_pos);

        // Pre-fill outbound queue to leave room for only 1 more receipt.
        {
            let mut cache = ctx.blocks.cache().lock().unwrap();
            for i in 0..(MAX_OUTBOUND_QUEUE - 1) {
                let mut vh = [0u8; 32];
                vh[..8].copy_from_slice(&(i as u64).to_le_bytes());
                cache.queue_outbound(fixture.sign_receipt(0, Address::new_unique(), Hash::from(vh)));
            }
            assert_eq!(cache.outbound_len(), MAX_OUTBOUND_QUEUE - 1);
        }

        // Put an older prev-epoch track and a fresher current-epoch track to verify
        // freshest-epoch prioritization and non-latching resume under the outbound bound.
        let prev_track = make_coded_track(vgroup, TrackState::Registered, 1);
        let prev_addr = prev_track.address();
        seed_live_tape(&ctx, prev_track.tape, TrackNumber(2));
        ctx.store
            .put_track(prev_addr, prev_track)
            .expect("put prev track");
        ctx.store
            .put_object_info(
                prev_addr,
                ObjectInfo::Valid {
                    track_address: prev_addr,
                    registered_epoch: fixture.epoch.prev(),
                    certified_epoch: None,
                    slot: SlotNumber(15),
                },
            )
            .expect("put prev info");
        ctx.store
            .put_uncertified_track(fixture.epoch.prev(), prev_addr)
            .expect("put prev uncertified");
        ctx.store
            .put_slice(my_spool, prev_addr, vec![1u8; 32])
            .expect("put prev slice");

        let curr_track = make_coded_track(vgroup, TrackState::Registered, 2);
        let curr_addr = curr_track.address();
        seed_live_tape(&ctx, curr_track.tape, TrackNumber(3));
        ctx.store
            .put_track(curr_addr, curr_track)
            .expect("put curr track");
        ctx.store
            .put_object_info(
                curr_addr,
                ObjectInfo::Valid {
                    track_address: curr_addr,
                    registered_epoch: fixture.epoch,
                    certified_epoch: None,
                    slot: SlotNumber(22),
                },
            )
            .expect("put curr info");
        ctx.store
            .put_uncertified_track(fixture.epoch, curr_addr)
            .expect("put curr uncertified");
        ctx.store
            .put_slice(my_spool, curr_addr, vec![2u8; 32])
            .expect("put curr slice");

        let mut mgr = new_manager(&ctx);

        // First tick hits the outbound cap after emitting only curr_addr and must not latch.
        mgr.tick().await.expect("first bounded tick");
        assert_eq!(
            mgr.receipts_emitted, None,
            "partial emission must not latch receipts_emitted"
        );

        let outbound = ctx.blocks.cache().lock().unwrap().drain_outbound();
        assert_eq!(outbound.len(), MAX_OUTBOUND_QUEUE);
        assert_eq!(
            outbound.last().expect("last receipt").track,
            curr_addr,
            "current-epoch track must be prioritized ahead of prev-epoch carryover"
        );

        // Once the outbound queue drains, the next tick finishes prev_addr and latches the epoch.
        mgr.tick().await.expect("resumed tick");
        assert_eq!(mgr.receipts_emitted, Some(fixture.epoch));
        let resumed = ctx.blocks.cache().lock().unwrap().drain_outbound();
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0].track, prev_addr);
    }

    #[test]
    fn certifiable_epoch_clamps_floor_at_epoch_one() {
        assert_eq!(min_certifiable_epoch(EpochNumber(0)), EpochNumber(1));
        assert_eq!(min_certifiable_epoch(EpochNumber(1)), EpochNumber(1));
        assert_eq!(min_certifiable_epoch(EpochNumber(2)), EpochNumber(1));
        assert_eq!(min_certifiable_epoch(EpochNumber(5)), EpochNumber(4));

        assert!(!is_certifiable_epoch(EpochNumber(0), EpochNumber(0)));
        assert!(!is_certifiable_epoch(EpochNumber(0), EpochNumber(1)));
        assert!(is_certifiable_epoch(EpochNumber(1), EpochNumber(1)));
        assert!(is_certifiable_epoch(EpochNumber(1), EpochNumber(2)));
        assert!(is_certifiable_epoch(EpochNumber(2), EpochNumber(2)));
        assert!(!is_certifiable_epoch(EpochNumber(3), EpochNumber(5)));
        assert!(is_certifiable_epoch(EpochNumber(4), EpochNumber(5)));
        assert!(is_certifiable_epoch(EpochNumber(5), EpochNumber(5)));
    }

    // Mixed Ed25519 + ML-DSA-44 group: receipts signed by off-curve ML-DSA-44 vote_authority PDAs
    // are accepted alongside Ed25519 receipts, while Ed25519 signatures claiming an ML-DSA-44 PDA
    // are rejected; 0-RPC fast-path block verification and ML-DSA-44 equivocation quarantine work.
    #[tokio::test]
    async fn ml_dsa_44_mixed_group_and_equivocation() {
        let mut fixture = GroupFixture::new(EpochNumber(7), GroupIndex(0));

        // Replace even spools 0, 2, 4, 6, 8, 10, 12 with ML-DSA-44 vote authorities (off-curve PDAs).
        let mut pq_keys: HashMap<usize, SigningKey> = HashMap::new();
        let mut groups = fixture.state.current.groups().to_vec();
        for idx in (0..14).step_by(2) {
            let sk = SigningKey::from_seed(SignatureScheme::MlDsa44, [0xA0 + idx as u8; 32])
                .expect("ml-dsa-44 key");
            assert!(
                Pubkey::try_from(sk.address()).is_err(),
                "ML-DSA-44 vote_authority must be an off-curve PDA"
            );
            groups[0].spools[idx].vote_authority = sk.address();
            pq_keys.insert(idx, sk);
        }
        fixture.state.current = EpochBundle::new(fixture.state.current.epoch, groups);

        let leader_idx = 1usize;
        let verifier_idx = 18usize;
        let leader_addr = fixture.nodes[leader_idx];

        let bundles: Arc<Mutex<HashMap<Hash, Vec<SignedTrackReceipt>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let bundles_reader = Arc::clone(&bundles);
        let api = MemoryApi::new(move |peer, req| match req {
            PeerReq::GetBlock(req) => {
                if peer == leader_addr {
                    if let Some(receipts) = bundles_reader.lock().unwrap().get(&req.block_id) {
                        return PeerRes::GetBlock(Ok(GetBlockRes {
                            block_id: req.block_id,
                            receipts: receipts.clone(),
                        }));
                    }
                }
                PeerRes::GetBlock(Err(ApiError::NotFound))
            }
            _ => PeerRes::GetBlock(Err(ApiError::Other("unexpected".into()))),
        });

        let verifier = fixture.build_node(verifier_idx, api).await;
        let mut mgr = new_manager(&verifier);
        let (track, vh) = seed_track(&verifier, fixture.group, fixture.epoch, None, 1);
        let msg = receipt_message(fixture.epoch, fixture.group, &track);

        // 1. An Ed25519 signature claiming spool 0's off-curve ML-DSA-44 PDA MUST be rejected.
        let forged_ed = fixture.sign_receipt(0, track, vh);
        assert_eq!(
            mgr.ingest_peer_receipts(Some(fixture.nodes[0]), vec![forged_ed])
                .await,
            0,
            "Ed25519 signature claiming an ML-DSA-44 vote_authority PDA must be rejected"
        );

        // 2. Honest mixed quorum (7 ML-DSA-44 deterministic + 7 Ed25519) verifies on the 0-RPC fast path.
        let mut honest_receipts = Vec::with_capacity(14);
        for spool in 0..14 {
            let receipt = if let Some(pq) = pq_keys.get(&spool) {
                SignedTrackReceipt {
                    epoch: fixture.epoch,
                    group: fixture.group,
                    spool_index: spool as u8,
                    track,
                    value_hash: vh,
                    signature: pq.sign_typed_deterministic(msg.as_ref()),
                }
            } else {
                fixture.sign_receipt(spool, track, vh)
            };
            assert_eq!(
                mgr.ingest_peer_receipts(Some(fixture.nodes[spool]), vec![receipt.clone()])
                    .await,
                1
            );
            honest_receipts.push(receipt);
        }

        let mask = SpoolMask::first_n(14);
        let entries = vec![BlockTrackEntry::new(track, mask)];
        let root = compute_receipts_root(&entries, |t, s| {
            honest_receipts
                .iter()
                .find(|r| r.track == *t && r.spool_index == s)
                .map(|r| r.signature.to_bytes())
        })
        .expect("mixed root");

        let block_id = compute_block_id(
            fixture.epoch,
            fixture.group,
            1,
            leader_idx as u8,
            &leader_addr,
            &root,
            &[],
            &entries,
        );
        assert!(
            mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                block_id,
                1,
                SlotNumber(50),
                &[],
                root,
                &entries,
                &[],
                None,
            )
            .await,
            "mixed Ed25519 + ML-DSA-44 block must verify via 0-RPC fast path"
        );

        // 3. ML-DSA-44 equivocation: Byzantine spool 0 sends a deterministic sig to the verifier
        //    and a distinct randomized (hedged) sig to the leader for track2.
        let (track2, vh2) = seed_track(&verifier, fixture.group, fixture.epoch, None, 2);
        let msg2 = receipt_message(fixture.epoch, fixture.group, &track2);
        let pq0 = &pq_keys[&0];
        let det_sig = pq0.sign_typed_deterministic(msg2.as_ref());
        let hedged_sig = pq0.sign_typed(msg2.as_ref()).expect("hedged ml-dsa-44 sign");
        assert_ne!(det_sig, hedged_sig);

        let r0_verifier = SignedTrackReceipt {
            epoch: fixture.epoch,
            group: fixture.group,
            spool_index: 0,
            track: track2,
            value_hash: vh2,
            signature: det_sig,
        };
        let r0_leader = SignedTrackReceipt {
            epoch: fixture.epoch,
            group: fixture.group,
            spool_index: 0,
            track: track2,
            value_hash: vh2,
            signature: hedged_sig,
        };

        let mut leader_bundle = vec![r0_leader];
        assert_eq!(
            mgr.ingest_peer_receipts(Some(fixture.nodes[0]), vec![r0_verifier])
                .await,
            1
        );
        for spool in 1..14 {
            let receipt = if let Some(pq) = pq_keys.get(&spool) {
                SignedTrackReceipt {
                    epoch: fixture.epoch,
                    group: fixture.group,
                    spool_index: spool as u8,
                    track: track2,
                    value_hash: vh2,
                    signature: pq.sign_typed_deterministic(msg2.as_ref()),
                }
            } else {
                fixture.sign_receipt(spool, track2, vh2)
            };
            assert_eq!(
                mgr.ingest_peer_receipts(Some(fixture.nodes[spool]), vec![receipt.clone()])
                    .await,
                1
            );
            leader_bundle.push(receipt);
        }

        let entries2 = vec![BlockTrackEntry::new(track2, mask)];
        let leader_root2 = compute_receipts_root(&entries2, |t, s| {
            leader_bundle
                .iter()
                .find(|r| r.track == *t && r.spool_index == s)
                .map(|r| r.signature.to_bytes())
        })
        .expect("leader root 2");

        let block_id2 = compute_block_id(
            fixture.epoch,
            fixture.group,
            2,
            leader_idx as u8,
            &leader_addr,
            &leader_root2,
            &[],
            &entries2,
        );
        bundles.lock().unwrap().insert(block_id2, leader_bundle);

        assert!(
            mgr.verify_block_receipts(
                fixture.epoch,
                fixture.group,
                block_id2,
                2,
                SlotNumber(54),
                &[],
                leader_root2,
                &entries2,
                &[leader_addr],
                None,
            )
            .await,
            "ML-DSA-44 block must verify via fallback pull despite equivocating spool 0"
        );
        assert!(
            verifier
                .blocks
                .cache()
                .lock()
                .unwrap()
                .is_equivocator(fixture.epoch, fixture.group, 0),
            "ML-DSA-44 equivocating spool 0 must be quarantined"
        );
    }
}
