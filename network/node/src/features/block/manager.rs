//! Block certification manager (`ProposeBlock`).
//!
//! Responsibilities:
//! 1. Flush locally signed slice receipts (signed with `vote_authority`)
//!    in 100ms batches to the 19 group peers.
//! 2. Verify incoming peer receipts directly against on-chain `Spool.vote_authority`.
//! 3. Verify incoming `BlockProposed` `receipts_root` commitments (using local receipts first,
//!    falling back to `GET /v1/blocks/{block_id}` from the proposer).
//! 4. On each scheduled leader turn (`turn = curr_slot / leader_window_slots`):
//!    - Merge up to 8 locally-valid block tips (`unfinalized_tips`).
//!    - Pack up to 36 uncertified ready tracks (`>= certify` valid receipts) in active epochs.
//!    - Emit empty confirmation blocks ONLY when `has_unfinalized_tracks` is true (including
//!      during previous-epoch close-out grace) and emit zero transactions when idle.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use tape_api::errors::TapeError;
use tape_blocks::{has_unfinalized_tracks, tracks_in_ancestors, unfinalized_tips};
use tape_core::block::{
    compute_block_id, receipt_message, scheduled_leader, BlockTrackEntry,
    DEFAULT_LEADER_WINDOW_SLOTS, MAX_TRACKS_PER_BLOCK,
};
use tape_core::spooler::GroupIndex;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::ed25519::{Pubkey, Signature};
use tape_crypto::{Address, Hash};
use tape_protocol::api::{GetBlockReq, SignedTrackReceipt, SubmitBlockReceiptsReq};
use tape_protocol::{Api, EpochBundle};
use tape_replay::ParsedInstruction;
use tape_rpc::Rpc;
use tape_store::ops::{BlockOps, MetaOps, ObjectInfoOps, TapeBlockStore, TrackOps};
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
use crate::features::block::handle::IncomingReceipts;
use crate::features::ingest::ingestor::ParsedBlock;

const BLOCK_MANAGER_TICK: Duration = Duration::from_millis(200);
const OUTBOUND_FLUSH_TICK: Duration = Duration::from_millis(100);

pub struct BlockManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    blocks: broadcast::Receiver<Arc<ParsedBlock>>,
    incoming_rx: Option<mpsc::Receiver<IncomingReceipts>>,
    cancel: CancellationToken,
    submitted_turns: HashSet<(EpochNumber, GroupIndex, u64)>,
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

            let req = Arc::new(SubmitBlockReceiptsReq { receipts });
            for peer in peers {
                let api = Arc::clone(&self.context.api);
                let req = Arc::clone(&req);
                futs.push(async move {
                    if let Err(error) = api.submit_block_receipts(peer, &req).await {
                        debug!(%peer, %error, "block receipt push failed");
                    }
                });
            }
        }

        join_all(futs).await;
    }

    /// Verify and store incoming receipts (from a direct peer push when `expected_sender`
    /// is `Some`, or from a `GET /qc` bundle when `None`). Returns the number newly stored.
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
            let Some(bundle) = bundle_for_epoch(&state, receipt.epoch) else {
                continue;
            };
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

            // If we already know the track locally, enforce its canonical value_hash.
            if let Some(expected_vh) = self.track_value_hash(receipt.track) {
                if receipt.value_hash != expected_vh {
                    continue;
                }
            }

            let Ok(pk) = Pubkey::try_from(spool.vote_authority) else {
                continue;
            };
            let Ok(sig) = Signature::from_bytes(receipt.signature) else {
                continue;
            };
            let msg = receipt_message(receipt.epoch, receipt.group, &receipt.track);
            if pk.verify(msg.as_ref(), &sig).is_err() {
                continue;
            }

            let inserted = {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.insert_receipt(receipt)
            };
            if inserted {
                accepted += 1;
            }
        }

        accepted
    }

    async fn on_parsed_block(&self, block: &ParsedBlock) {
        let state = self.context.state();
        let width = self.context.params().n();
        let me = self.context.node_address();

        for ix in &block.instructions {
            let ParsedInstruction::BlockProposed { event, tracks, .. } = ix else {
                continue;
            };
            let Some(bundle) = bundle_for_epoch(&state, event.epoch) else {
                continue;
            };
            let in_group = bundle
                .groups()
                .iter()
                .find(|g| g.id == event.group)
                .is_some_and(|g| g.spools.iter().take(width).any(|s| s.node == me));
            if !in_group {
                continue;
            }

            let _ = self
                .verify_block_receipts(
                    event.epoch,
                    event.group,
                    event.block_id,
                    event.node,
                    event.receipts_root,
                    tracks,
                )
                .await;
        }
    }

    pub async fn tick(&mut self) -> Result<(), NodeError> {
        if !self.context.is_at_tip() {
            return Ok(());
        }

        let Some(curr_slot) = self
            .context
            .store
            .get_sync_cursor()
            .map_err(|e| NodeError::Store(format!("get_sync_cursor: {e}")))?
        else {
            return Ok(());
        };

        let state = self.context.state();
        let current_epoch = state.current.epoch.id;
        if current_epoch.is_zero() {
            return Ok(());
        }

        let close_grace = state.system.effective_close_grace_slots();
        let min_retained_epoch = state
            .previous
            .as_ref()
            .map(|p| p.epoch.id)
            .unwrap_or(current_epoch);
        self.submitted_turns
            .retain(|&(epoch, _, _)| epoch >= min_retained_epoch);
        {
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.prune_before_epoch(min_retained_epoch);
        }

        // Previous epoch close-out grace: keep packing any remaining ready previous-epoch
        // tracks and confirming unfinalized tips until grace ends.
        if let Some(prev) = state.previous.as_ref() {
            let grace_end = state
                .current
                .epoch
                .start_slot
                .0
                .saturating_add(close_grace);
            if !prev.epoch.id.is_zero() && curr_slot.0 <= grace_end {
                self.process_epoch_turn(current_epoch, prev, curr_slot)
                    .await?;
            }
        }

        // Current epoch: pack ready tracks + merge valid tips (or empty confirms on active tail).
        self.process_epoch_turn(current_epoch, &state.current, curr_slot)
            .await?;

        Ok(())
    }

    async fn process_epoch_turn(
        &mut self,
        current_epoch: EpochNumber,
        bundle: &EpochBundle,
        curr_slot: SlotNumber,
    ) -> Result<(), NodeError> {
        let epoch = bundle.epoch.id;
        let width = self.context.params().n();
        let certify = self.context.params().thresholds.certify as u32;
        let me = self.context.node_address();
        let is_closeout = epoch != current_epoch;

        let leader_window = effective_leader_window(bundle.epoch.preferences.leader_window_slots);
        let turn = curr_slot.0 / leader_window;

        for group in bundle.groups() {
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

            let all_blocks = self
                .context
                .store
                .iter_group_blocks(epoch, group.id)
                .map_err(|e| NodeError::Store(format!("iter_group_blocks: {e}")))?;

            // Verify any unfinalized blocks whose receipt bundle hasn't been checked yet.
            for (block_id, record) in &all_blocks {
                if record.finalized {
                    let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                    cache.set_block_validity(epoch, group.id, *block_id, true);
                    continue;
                }
                let known = {
                    let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                    cache.block_validity(epoch, group.id, block_id)
                };
                if known.is_none() {
                    let _ = self
                        .verify_block_receipts(
                            epoch,
                            group.id,
                            *block_id,
                            record.leader_node,
                            record.receipts_root,
                            &record.tracks,
                        )
                        .await;
                }
            }

            let validity_snapshot: HashMap<Hash, bool> = {
                let cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                all_blocks
                    .iter()
                    .map(|(id, rec)| {
                        let valid = rec.finalized
                            || cache.block_validity(epoch, group.id, id).unwrap_or(false);
                        (*id, valid)
                    })
                    .collect()
            };
            let is_valid = |id: &Hash, _rec: &tape_blocks::BlockRecord| {
                validity_snapshot.get(id).copied().unwrap_or(false)
            };

            let block_store = TapeBlockStore::new(self.context.store.as_ref());
            let parents = unfinalized_tips(&block_store, epoch, group.id, is_valid)
                .map_err(|e| NodeError::Store(format!("unfinalized_tips: {e}")))?;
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
                match self.track_packability(epoch, track, receipt_vh)? {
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
            // calling `GET /v1/blocks/{block_id}/qc` immediately receive 200 OK.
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
                    cache.store_block_receipts(block_id, block_receipts);
                }
                cache.set_block_validity(epoch, group.id, block_id, true);
            }

            let outcome = submit_if_at_tip(
                &self.context.ingest,
                "propose_block",
                submit_propose_block(
                    &self.context,
                    current_epoch,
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
                        closeout = is_closeout,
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

    async fn verify_block_receipts(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        leader_node: Address,
        receipts_root: Hash,
        tracks: &[BlockTrackEntry],
    ) -> bool {
        if tracks.is_empty() {
            let valid = receipts_root == Hash::default();
            let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
            cache.set_block_validity(epoch, group, block_id, valid);
            return valid;
        }

        let certify = self.context.params().thresholds.certify as u32;
        for entry in tracks {
            if u32::from(entry.signer_mask.count()) < certify {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_validity(epoch, group, block_id, false);
                return false;
            }
            if !self.is_valid_track_for_epoch(epoch, entry.track) {
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_validity(epoch, group, block_id, false);
                return false;
            }
        }

        // Fast path: check if we already hold every receipt locally.
        if let Some(valid_receipts) = self.try_local_receipts(epoch, group, block_id, receipts_root, tracks) {
            return valid_receipts;
        }

        // Fallback: fetch missing receipts from the proposing leader over mTLS.
        match self
            .context
            .api
            .get_block(leader_node, &GetBlockReq { block_id })
            .await
        {
            Ok(res) => {
                let _ = self.ingest_peer_receipts(None, res.receipts).await;
                let valid = self
                    .try_local_receipts(epoch, group, block_id, receipts_root, tracks)
                    .unwrap_or(false);
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_validity(epoch, group, block_id, valid);
                valid
            }
            Err(error) => {
                debug!(
                    epoch = epoch.0,
                    group = group.0,
                    %block_id,
                    %leader_node,
                    %error,
                    "block receipts fetch failed; refusing to reference unverified block"
                );
                let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
                cache.set_block_validity(epoch, group, block_id, false);
                false
            }
        }
    }

    fn try_local_receipts(
        &self,
        epoch: EpochNumber,
        group: GroupIndex,
        block_id: Hash,
        receipts_root: Hash,
        tracks: &[BlockTrackEntry],
    ) -> Option<bool> {
        let mut cache = self.context.blocks.cache().lock().expect("block cert cache lock");
        let computed = cache.compute_receipts_root(epoch, group, tracks)?;
        let valid = computed == receipts_root;
        if valid {
            if let Some(recs) = cache.collect_block_receipts(epoch, group, tracks) {
                cache.store_block_receipts(block_id, recs);
            }
        }
        cache.set_block_validity(epoch, group, block_id, valid);
        Some(valid)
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

    fn is_valid_track_for_epoch(&self, epoch: EpochNumber, track: Address) -> bool {
        if let Ok(Some(ObjectInfo::Valid {
            registered_epoch, ..
        })) = self.context.store.get_object_info(track)
        {
            return registered_epoch == epoch;
        }
        // Track might still be in confirmed pending overlay if finalized store lags slightly.
        self.context.pending.apply_to_track(track, None).is_some()
    }

    fn track_packability(
        &self,
        epoch: EpochNumber,
        track: Address,
        receipt_vh: Hash,
    ) -> Result<TrackPackability, NodeError> {
        if let Some(track_info) = self
            .context
            .store
            .get_track(track)
            .map_err(|e| NodeError::Store(format!("get_track: {e}")))?
        {
            if !track_info.is_coded() || !track_info.is_registered() {
                return Ok(TrackPackability::Obsolete);
            }
            if track_info.value_hash != receipt_vh {
                return Ok(TrackPackability::Obsolete);
            }
            let Some(ObjectInfo::Valid {
                registered_epoch,
                certified_epoch: None,
                ..
            }) = self
                .context
                .store
                .get_object_info(track)
                .map_err(|e| NodeError::Store(format!("get_object_info: {e}")))?
            else {
                return Ok(TrackPackability::Obsolete);
            };
            return Ok(if registered_epoch == epoch {
                TrackPackability::Packable
            } else {
                TrackPackability::Obsolete
            });
        }

        // Fallback: track was confirmed on-chain and slices were already uploaded,
        // while finalized store replay hasn't reached its registration slot yet.
        if let Some(pending) = self.context.pending.apply_to_track(track, None) {
            if pending.is_coded() && pending.is_registered() && pending.value_hash == receipt_vh {
                return Ok(TrackPackability::Packable);
            }
            return Ok(TrackPackability::Obsolete);
        }

        Ok(TrackPackability::NotReadyYet)
    }
}

enum TrackPackability {
    Packable,
    NotReadyYet,
    Obsolete,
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

fn effective_leader_window(raw: u64) -> u64 {
    if raw == 0 {
        DEFAULT_LEADER_WINDOW_SLOTS
    } else {
        raw
    }
}
