//! Independent per-spool certification bitmap submission (`ProposeBlock`).
//!
//! Once `curr_slot >= block.freeze_slot`, every storage node inspects its owned
//! `(group, spool_index)` positions for `current_epoch` and (during
//! `close_grace_slots`) `previous_epoch`, builds each bitmap strictly from
//! local `store.has_slice(...)`, and submits one `ProposeBlock` transaction
//! (signed by its `vote_authority`) per non-empty group block.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tape_api::errors::TapeError;
use tape_core::spooler::GroupIndex;
use tape_core::types::{BlockNumber, EpochNumber, SlotNumber};
use tape_crypto::Address;
use tape_protocol::{Api, EpochBundle};
use tape_rpc::Rpc;
use tape_store::ops::{BlockOps, MetaOps, SliceOps, TrackOps};
use tape_store::types::TrackHeightEntry;
use tape_store::TapeStore;
use tape_store_api::Store;
use tokio::sync::broadcast;
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain::submit_propose_block;
use crate::context::NodeContext;
use crate::core::chain_tx::{submit_if_at_tip, TxOutcome, TxRejectionKind};
use crate::core::error::NodeError;
use crate::features::ingest::ingestor::ParsedBlock;

const BLOCK_MANAGER_TICK: Duration = Duration::from_millis(200);

pub struct BlockManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    blocks: broadcast::Receiver<Arc<ParsedBlock>>,
    cancel: CancellationToken,
    submitted: HashSet<(EpochNumber, BlockNumber, GroupIndex, u64)>,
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
        Self {
            context,
            blocks,
            cancel,
            submitted: HashSet::new(),
        }
    }

    pub async fn run(mut self) -> Result<(), NodeError> {
        let mut ticker = interval(BLOCK_MANAGER_TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => return Ok(()),
                received = self.blocks.recv() => {
                    match received {
                        Ok(_) => {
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
        self.submitted
            .retain(|&(epoch, _, _, _)| epoch >= min_retained_epoch);

        // Close out previous epoch blocks while still inside the grace window.
        if let Some(prev) = state.previous.as_ref() {
            let grace_end = state
                .current
                .epoch
                .start_slot
                .0
                .saturating_add(close_grace);
            if !prev.epoch.id.is_zero() && curr_slot.0 <= grace_end {
                self.process_epoch(current_epoch, prev, curr_slot).await?;
            }
        }

        // Submit frozen blocks for the current epoch.
        self.process_epoch(current_epoch, &state.current, curr_slot).await?;

        Ok(())
    }

    async fn process_epoch(
        &mut self,
        current_epoch: EpochNumber,
        bundle: &EpochBundle,
        curr_slot: SlotNumber,
    ) -> Result<(), NodeError> {
        let epoch = bundle.epoch.id;
        let width = self.context.params().n();
        let owned = owned_bundle_group_spools(bundle, self.context.node_address(), width);
        if owned.is_empty() {
            return Ok(());
        }

        let cuts = self
            .context
            .store
            .iter_blocks_for_epoch(epoch)
            .map_err(|e| NodeError::Store(format!("iter_blocks_for_epoch: {e}")))?;

        for (block_number, cut) in cuts {
            if curr_slot < cut.freeze_slot {
                continue;
            }

            let pending: Vec<(GroupIndex, u64)> = owned
                .iter()
                .copied()
                .filter(|&(group, spool_index)| {
                    if self
                        .submitted
                        .contains(&(epoch, block_number, group, spool_index))
                    {
                        return false;
                    }
                    match self.context.store.has_block_bitmap(
                        block_number,
                        group,
                        spool_index as u8,
                    ) {
                        Ok(true) => false,
                        Ok(false) => true,
                        Err(error) => {
                            warn!(
                                %error,
                                block_number = block_number.0,
                                group = group.0,
                                spool_index,
                                "block manager: has_block_bitmap failed"
                            );
                            false
                        }
                    }
                })
                .collect();

            if pending.is_empty() {
                continue;
            }

            let entries = self
                .context
                .store
                .iter_track_heights_in_range(cut.start_height, cut.end_height)
                .map_err(|e| NodeError::Store(format!("iter_track_heights_in_range: {e}")))?;

            for (group, spool_index) in pending {
                let group_entries: Vec<&TrackHeightEntry> = entries
                    .iter()
                    .map(|(_, entry)| entry)
                    .filter(|entry| entry.group == group)
                    .collect();

                if group_entries.is_empty() {
                    continue;
                }

                let (bit_count, bitmap) = build_group_bitmap(
                    self.context.store.as_ref(),
                    &group_entries,
                    spool_index as usize,
                )?;

                let outcome = submit_if_at_tip(
                    &self.context.ingest,
                    "propose_block",
                    submit_propose_block(
                        &self.context,
                        current_epoch,
                        epoch,
                        group,
                        block_number,
                        spool_index,
                        bit_count,
                        &bitmap,
                    ),
                )
                .await;

                match outcome {
                    TxOutcome::Confirmed(txid) => {
                        self.submitted
                            .insert((epoch, block_number, group, spool_index));
                        info!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            bit_count,
                            %txid,
                            "block: proposed certification bitmap"
                        );
                    }
                    TxOutcome::Rejected {
                        kind: TxRejectionKind::KnownContention,
                        err,
                    } => {
                        self.submitted
                            .insert((epoch, block_number, group, spool_index));
                        debug!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            %err,
                            "block: proposal already submitted"
                        );
                    }
                    TxOutcome::Rejected {
                        kind: TxRejectionKind::Program(TapeError::AlreadySigned),
                        ..
                    } => {
                        self.submitted
                            .insert((epoch, block_number, group, spool_index));
                        debug!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            "block: spool already proposed"
                        );
                    }
                    TxOutcome::Rejected {
                        kind: TxRejectionKind::Program(err),
                        ..
                    } => {
                        debug!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            ?err,
                            "block: proposal program error"
                        );
                    }
                    TxOutcome::Rejected {
                        kind:
                            TxRejectionKind::KnownStaleState
                            | TxRejectionKind::UnknownExecution
                            | TxRejectionKind::Transport,
                        err,
                    } => {
                        debug!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            %err,
                            "block: proposal rejected, will retry on next tick"
                        );
                    }
                    TxOutcome::SkippedStale => {
                        debug!(
                            epoch = epoch.0,
                            block_number = block_number.0,
                            group = group.0,
                            spool_index,
                            "block: proposal deferred, ingest stale"
                        );
                    }
                }
            }
        }

        Ok(())
    }
}

/// Live `(group, spool_index)` positions owned by `node` in `bundle`, sorted ascending.
pub(crate) fn owned_bundle_group_spools(
    bundle: &EpochBundle,
    node: Address,
    width: usize,
) -> Vec<(GroupIndex, u64)> {
    let mut positions = Vec::new();
    for group in bundle.groups() {
        for (position, spool) in group.spools.iter().take(width).enumerate() {
            if spool.node == node {
                positions.push((group.id, position as u64));
            }
        }
    }
    positions.sort_by_key(|&(group, pos)| (group.0, pos));
    positions
}

/// Build the LSB-first certification bitmap strictly from local `store.has_slice(...)`.
///
/// Each entry's slice is stored under its track's virtual group (`track.group.spool_at(spool_index)`).
/// A deleted or missing track leaves its bit at `0` while preserving bit positions for all other tracks.
pub(crate) fn build_group_bitmap<Db: Store>(
    store: &TapeStore<Db>,
    group_entries: &[&TrackHeightEntry],
    spool_index: usize,
) -> Result<(u32, Vec<u8>), NodeError> {
    let bit_count = group_entries.len();
    let mut bitmap = vec![0u8; bit_count.div_ceil(8)];

    for (idx, entry) in group_entries.iter().enumerate() {
        let Some(track) = store
            .get_track(entry.track)
            .map_err(|e| NodeError::Store(format!("get_track: {e}")))?
        else {
            continue;
        };
        let stored_spool = track.group.spool_at(spool_index);
        if store
            .has_slice(stored_spool, entry.track)
            .map_err(|e| NodeError::Store(format!("has_slice: {e}")))?
        {
            bitmap[idx / 8] |= 1u8 << (idx % 8);
        }
    }

    Ok((bit_count as u32, bitmap))
}
