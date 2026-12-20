use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::program::tapedrive::snapshot_tape_pda;
use tape_replay::ParsedInstruction;
use tape_core::system::{EpochPhase, VoteKind};
use tape_core::types::{EpochNumber, TrackNumber};
use tape_crypto::Hash;
use tape_protocol::{Api, ProtocolState, ReaderScores};
use tape_store::ops::{EventLogOps, MetaOps, SnapshotOps, TapeOps, TrackDataOps, TrackOps};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::context::NodeContext;
use crate::core::chain_tx::spawn_guarded;
use crate::core::error::NodeError;
use crate::core::ingest::store_caught_up_slot;
use crate::core::types::ChannelName;
use crate::features::ingest::ingestor::ParsedBlock;
use crate::features::bootstrap::fetch::{fetch_and_decode_epoch, persist_snapshot_metadata};
use crate::features::snapshot::build::{
    build_snapshot, persist_snapshot_candidate, SnapshotCandidate,
};
use crate::features::snapshot::submit::{
    submit_ready_snapshot_votes, submit_snapshot_finalization, submit_snapshot_proposal,
};

const SNAPSHOT_HEARTBEAT: Duration = Duration::from_secs(5);

pub struct SnapshotManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    block_rx: mpsc::Receiver<Arc<ParsedBlock>>,
    cancel: CancellationToken,
    vote_round: Option<JoinHandle<()>>,
    finalize: Option<JoinHandle<()>>,
    proposed: Arc<Mutex<HashSet<(EpochNumber, Hash)>>>,
}

impl<Db, Cluster, Blockchain> SnapshotManager<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        block_rx: mpsc::Receiver<Arc<ParsedBlock>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            block_rx,
            cancel,
            vote_round: None,
            finalize: None,
            proposed: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub async fn run(mut self) -> Result<(), NodeError> {
        let mut heartbeat = tokio::time::interval(SNAPSHOT_HEARTBEAT);

        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    if let Some(handle) = self.vote_round.take() {
                        handle.abort();
                    }
                    if let Some(handle) = self.finalize.take() {
                        handle.abort();
                    }
                    return Ok(());
                }
                received = self.block_rx.recv() => {
                    let Some(block) = received else {
                        return if self.cancel.is_cancelled() {
                            Ok(())
                        } else {
                            Err(NodeError::ChannelClosed { channel: ChannelName::SnapshotManager })
                        };
                    };
                    self.on_block(block).await?;
                }
                _ = heartbeat.tick() => {
                    self.try_progress_snapshot().await?;
                }
            }
        }
    }

    async fn on_block(&mut self, block: Arc<ParsedBlock>) -> Result<(), NodeError> {
        for ix in &block.instructions {
            match ix {
                ParsedInstruction::AdvanceEpoch { event } => {
                    self.on_advance_epoch(event.old_epoch, event.new_epoch).await?;
                }

                ParsedInstruction::VoteSnapshot {
                    hash,
                    event,
                    ..
                } => {
                    if event.kind != VoteKind::Snapshot as u64 {
                        continue;
                    }

                    if event.total_groups > 0 && event.signed_groups == event.total_groups {
                        let state = self.context.state();
                        let state = if state.epoch() >= event.voting_epoch {
                            state
                        } else {
                            self.context
                                .state
                                .wait_for_epoch(event.voting_epoch, &self.cancel)
                                .await?
                        };

                        if !validate_block_state(
                            state.as_ref(),
                            event.voting_epoch,
                            event.target_epoch,
                        ) {
                            continue;
                        }

                        self.on_snapshot_canonical(state, event.target_epoch, *hash)
                            .await?;
                    }
                }

                ParsedInstruction::FinalizeSnapshot { event, .. } => {
                    let voting_epoch = event.epoch.next();

                    let state = self.context.state();
                    let state = if state.epoch() >= voting_epoch {
                        state
                    } else {
                        self.context
                            .state
                            .wait_for_epoch(voting_epoch, &self.cancel)
                            .await?
                    };

                    if !validate_block_state(
                        state.as_ref(),
                        voting_epoch,
                        event.epoch
                    ) {
                        continue;
                    }

                    self.on_snapshot_finalized(state, event.epoch, event.hash)
                        .await?;
                }
                // The sync that carries the epoch into the Snapshot phase is the
                // edge that should start the round. Without it nothing starts
                // one until the heartbeat happens to tick, and the phase has no
                // deadline of its own, so the whole epoch waits behind it.
                ParsedInstruction::SyncSpool { event, .. } => {
                    if event.phase == EpochPhase::Snapshot as u64 {
                        self.try_progress_snapshot().await?;
                    }
                }
                ParsedInstruction::FinalizeGroup { .. } => {
                    self.try_progress_snapshot().await?;
                }
                ParsedInstruction::ProposeSnapshot { event, .. } => {
                    if let Ok(mut seen) = self.proposed.lock() {
                        seen.insert((event.voting_epoch, event.hash));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn on_advance_epoch(
        &self,
        old: EpochNumber,
        new: EpochNumber,
    ) -> Result<(), NodeError> {

        self.context
            .store
            .delete_snapshot_epochs_except(old)
            .map_err(|e| NodeError::Store(format!("delete_snapshot_epochs_except: {e}")))?;

        if let Ok(mut seen) = self.proposed.lock() {
            seen.retain(|&(epoch, _)| epoch >= new);
        }

        Ok(())
    }

    async fn on_snapshot_canonical(
        &mut self,
        state: Arc<ProtocolState>,
        epoch: EpochNumber,
        hash: Hash,
    ) -> Result<(), NodeError> {
        let Some(candidate) = self.build_candidate(state, epoch).await? else {
            return Ok(());
        };

        if candidate.snapshot_hash != hash {
            warn!(
                epoch = epoch.0,
                local_hash = %candidate.snapshot_hash,
                canonical_hash = %hash,
                "snapshot: local candidate does not match canonical hash"
            );
            return Ok(());
        }

        // Detach the finalize so its round trips never block the block loop.
        let ctx = self.context.clone();
        let cancel = self.cancel.clone();
        spawn_guarded(&mut self.finalize, async move {
            if let Err(error) = submit_snapshot_finalization(&ctx, &candidate, &cancel).await {
                warn!(%error, epoch = epoch.0, "snapshot: finalization task failed");
            }
        });
        Ok(())
    }

    async fn on_snapshot_finalized(
        &self,
        state: Arc<ProtocolState>,
        epoch: EpochNumber,
        hash: Hash,
    ) -> Result<(), NodeError> {
        let mut materialized = false;

        if let Some(candidate) = self.build_candidate(state, epoch).await? {
            if candidate.snapshot_hash == hash {
                persist_snapshot_candidate(self.context.as_ref(), &candidate)?;
                materialized = true;
            } else {
                warn!(
                    epoch = epoch.0,
                    local_hash = %candidate.snapshot_hash,
                    finalized_hash = %hash,
                    "snapshot: finalized hash does not match local candidate"
                );
            }
        }

        if !materialized {
            if let Err(error) = self.ensure_snapshot_metadata(epoch).await {
                warn!(
                    epoch = epoch.0,
                    %error,
                    "snapshot: finalized metadata materialization failed"
                );
            }
        }

        self.context
            .store
            .delete_epoch_events(epoch)
            .map_err(|e| NodeError::Store(format!("delete_epoch_events: {e}")))?;
        self.context
            .store
            .delete_snapshot_epoch(epoch)
            .map_err(|e| NodeError::Store(format!("delete_snapshot_epoch: {e}")))?;

        debug!(epoch = epoch.0, "snapshot: finalized local cleanup complete");
        Ok(())
    }

    async fn try_progress_snapshot(&mut self) -> Result<(), NodeError> {
        let state = self.context.state();

        if state.epoch().is_zero() {
            return Ok(());
        }

        // A finalized snapshot whose metadata did not load is fetched again
        // until the epoch ends. It can already be closing by the next pass.
        if matches!(state.phase(), EpochPhase::Active | EpochPhase::Closing) {
            if let Some(previous) = state
                .previous
                .as_ref()
                .filter(|previous| previous.epoch.has_snapshot_hash())
            {
                if let Err(error) = self.ensure_snapshot_metadata(previous.epoch.id).await {
                    warn!(
                        epoch = previous.epoch.id.0,
                        %error,
                        "snapshot: finalized metadata repair failed"
                    );
                }
            }
            return Ok(());
        }

        if state.phase() != EpochPhase::Snapshot {
            return Ok(());
        }

        let snapshot_epoch = state.epoch().prev();

        let Some(previous) = state.previous.as_ref() else {
            return Ok(());
        };

        if previous.epoch.id != snapshot_epoch {
            return Ok(());
        }

        // Wait until the store has caught up through the new epoch's start slot
        // before hashing the previous epoch's snapshot.
        let start_slot = state.current.epoch.start_slot;
        let progress = self.context.ingest.progress();
        let Some((_, caught_up_slot)) = store_caught_up_slot(&progress, || {
            self.context
                .store
                .get_sync_cursor()
                .map_err(|e| NodeError::Store(format!("get_sync_cursor: {e}")))
        })?
        else {
            return Ok(());
        };
        if caught_up_slot < start_slot {
            debug!(
                epoch = snapshot_epoch.0,
                caught_up_slot = caught_up_slot.0,
                start_slot = start_slot.0,
                "snapshot: waiting for store catch-up through epoch start slot"
            );
            return Ok(());
        }

        if let Some(hash) = canonical_snapshot_hash(&state, snapshot_epoch) {
            self.on_snapshot_canonical(state, snapshot_epoch, hash).await?;
            return Ok(());
        }

        let build = self.build_candidate(state.clone(), snapshot_epoch).await?;
        let Some(candidate) = build else {
            return Ok(());
        };

        self.spawn_vote_round(state, candidate);
        Ok(())
    }

    // Detach the proposal and vote submits so their round trips never block
    // the block loop. The in-flight guard drops the per-block and per-heartbeat
    // re-fire while a round is still running.
    fn spawn_vote_round(&mut self, state: Arc<ProtocolState>, candidate: SnapshotCandidate) {
        let ctx = self.context.clone();
        let cancel = self.cancel.clone();
        let proposed = self.proposed.clone();
        spawn_guarded(&mut self.vote_round, async move {
            if let Err(error) = run_vote_round(ctx, state, candidate, cancel, proposed).await {
                warn!(%error, "snapshot: vote round task failed");
            }
        });
    }

    async fn build_candidate(
        &self,
        state: Arc<ProtocolState>,
        epoch: EpochNumber,
    ) -> Result<Option<SnapshotCandidate>, NodeError> {
        build_snapshot(&self.context, state, epoch, &self.cancel).await
    }

    async fn ensure_snapshot_metadata(&self, epoch: EpochNumber) -> Result<(), NodeError> {
        if self.snapshot_metadata_complete(epoch)? {
            return Ok(());
        }

        // One missing epoch now and then, so the read starts a table of its own
        let mut scores = ReaderScores::default();
        let decoded =
            fetch_and_decode_epoch(&self.context, epoch, &mut scores, &self.cancel).await?;
        persist_snapshot_metadata(self.context.store.as_ref(), epoch, &decoded)?;
        info!(
            epoch = epoch.0,
            tracks = decoded.tracks.len(),
            "snapshot: finalized metadata materialized"
        );
        Ok(())
    }

    fn snapshot_metadata_complete(&self, epoch: EpochNumber) -> Result<bool, NodeError> {
        let snapshot_tape = snapshot_tape_pda(epoch).0;
        let Some(tape) = self
            .context
            .store
            .get_tape(snapshot_tape)
            .map_err(|error| NodeError::Store(format!("get_tape: {error}")))?
        else {
            return Ok(false);
        };

        if tape.next_track_number.0 == 0 {
            return Ok(false);
        }

        for number in 0..tape.next_track_number.0 {
            let Some(track) = self
                .context
                .store
                .track_address_by_number(snapshot_tape, tape.id, TrackNumber(number))
                .map_err(|error| NodeError::Store(format!("track_address_by_number: {error}")))?
            else {
                return Ok(false);
            };
            if self
                .context
                .store
                .get_track_data(track)
                .map_err(|error| NodeError::Store(format!("get_track_data: {error}")))?
                .is_none()
            {
                return Ok(false);
            }
        }

        Ok(true)
    }

}

// Drive one snapshot vote round to completion: propose the proposal account and
// submit this node's snapshot vote for each owned spool.
async fn run_vote_round<Db, Cluster, Blockchain>(
    ctx: Arc<NodeContext<Db, Cluster, Blockchain>>,
    state: Arc<ProtocolState>,
    candidate: SnapshotCandidate,
    cancel: CancellationToken,
    proposed: Arc<Mutex<HashSet<(EpochNumber, Hash)>>>,
) -> Result<(), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    submit_snapshot_proposal(&ctx, &candidate, &cancel, &proposed).await?;
    submit_ready_snapshot_votes(&ctx, state.as_ref(), &candidate, &cancel).await?;

    Ok(())
}

fn canonical_snapshot_hash(
    state: &ProtocolState,
    snapshot_epoch: EpochNumber,
) -> Option<Hash> {
    let previous = state.previous.as_ref()?;
    if previous.epoch.id != snapshot_epoch || !previous.epoch.has_snapshot_hash() {
        return None;
    }
    Some(previous.epoch.snapshot_hash)
}

fn validate_block_state(
    state: &ProtocolState,
    voting_epoch: EpochNumber,
    target_epoch: EpochNumber,
) -> bool {
    let phase = state.phase();

    if phase != EpochPhase::Snapshot {
        // Allow this node to try and create the snapshot even if the onchain state has already
        // advanced to Active. This reduces the need for repair if we assume our snapshot log
        // produces the same snapshot hash as the canonical one.
        if phase != EpochPhase::Active {
            return false;
        }
    }

    if state.epoch() != voting_epoch {
        return false;
    }

    if target_epoch.next() != voting_epoch {
        return false;
    }

    let Some(previous) = state.previous.as_ref() else {
        return false;
    };

    if previous.epoch.id != target_epoch {
        return false;
    }

    true
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::event::{SpoolSynced, VoteProposed};
    use tape_api::program::tapedrive::snapshot_proposal_pda;
    use tape_core::snapshot::replay::{ReplayRecord, ReplayableEvent};
    use tape_core::types::SlotNumber;
    use tape_crypto::tx::Txid;
    use tape_crypto::Address;

    use super::*;
    use crate::core::ingest::IngestState;
    use crate::harness::NodeHarness;

    const EPOCH: EpochNumber = EpochNumber(4);

    // a proposal for a hash no node holds, landing with the sync that opens the
    // snapshot round, leaves a node free to propose its own
    #[tokio::test]
    async fn junk_proposal_at_round_start() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Snapshot)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let target = EPOCH.prev();
        let cancel = CancellationToken::new();

        let record = ReplayRecord {
            tx_id: Txid::default(),
            actor: None,
            event: ReplayableEvent::BlockProposed {
                block_id: Hash::from([0x11; 32]),
                epoch: target,
                group: tape_core::spooler::GroupIndex(0),
                turn: 1,
                leader_spool: 0,
                node: Address::from([3u8; 32]),
                receipts_root: Hash::default(),
                parents: vec![],
                tracks: vec![],
            },
        };
        ctx.store
            .journal_slot(SlotNumber(9), None, &[(target, &record)])
            .expect("journal slot");
        let start_slot = ctx.state().current.epoch.start_slot;
        ctx.store
            .set_sync_cursor(start_slot, None)
            .expect("advance sync cursor to epoch start slot");
        harness
            .rpc()
            .warp_to_slot(start_slot.0)
            .expect("warp litesvm to epoch start slot");

        let candidate = build_snapshot(&ctx, ctx.state(), target, &cancel)
            .await
            .expect("build")
            .expect("a candidate");

        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = SnapshotManager::new(ctx.clone(), block_rx, cancel);

        let junk = Hash::new_unique();
        let block = ParsedBlock {
            slot: start_slot,
            blockhash: Hash::default(),
            previous_blockhash: Hash::default(),
            block_time: None,
            instructions: vec![
                ParsedInstruction::SyncSpool {
                    node: Address::new_unique(),
                    spool: 0,
                    event: SpoolSynced {
                        epoch: EPOCH,
                        phase: EpochPhase::Snapshot as u64,
                        ..Zeroable::zeroed()
                    },
                },
                ParsedInstruction::ProposeSnapshot {
                    hash: junk,
                    proposer: Address::new_unique(),
                    event: VoteProposed {
                        kind: VoteKind::Snapshot as u64,
                        voting_epoch: EPOCH,
                        target_epoch: target,
                        hash: junk,
                        ..Zeroable::zeroed()
                    },
                },
            ],
            instruction_tx_ids: Vec::new(),
        };

        manager.on_block(Arc::new(block)).await.expect("block handled");
        let round = manager.vote_round.take().expect("a vote round started");
        round.await.expect("vote round joins");

        let (vote, _) = snapshot_proposal_pda(EPOCH, target, candidate.snapshot_hash);
        assert!(
            ctx.rpc.rpc().get_account(&vote).await.is_ok(),
            "the node's own hash has no vote account"
        );
    }

    // SnapshotManager waits while caught_up_slot < start_slot, and becomes eligible
    // immediately once caught_up_slot == start_slot.
    #[tokio::test]
    async fn snapshot_eligible_at_start_slot_blocked_before() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Snapshot)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(0);
        ctx.ingest.publish(IngestState::AtTip);
        let target = EPOCH.prev();
        let cancel = CancellationToken::new();

        let record = ReplayRecord {
            tx_id: Txid::default(),
            actor: None,
            event: ReplayableEvent::BlockProposed {
                block_id: Hash::from([0x22; 32]),
                epoch: target,
                group: tape_core::spooler::GroupIndex(0),
                turn: 1,
                leader_spool: 0,
                node: Address::from([3u8; 32]),
                receipts_root: Hash::default(),
                parents: vec![],
                tracks: vec![],
            },
        };
        ctx.store
            .journal_slot(SlotNumber(9), None, &[(target, &record)])
            .expect("journal slot");

        let mut state = (*ctx.state()).clone();
        state.current.epoch.start_slot = SlotNumber(500);
        ctx.set_state(state).expect("set start_slot");
        harness
            .rpc()
            .warp_to_slot(500)
            .expect("warp litesvm to start_slot");

        let (_block_tx, block_rx) = mpsc::channel(1);
        let mut manager = SnapshotManager::new(ctx.clone(), block_rx, cancel);

        // Before start_slot (499 < 500): try_progress_snapshot must wait and NOT spawn a vote round.
        ctx.store
            .set_sync_cursor(SlotNumber(499), None)
            .expect("set cursor before start_slot");
        manager
            .try_progress_snapshot()
            .await
            .expect("pre-barrier check");
        assert!(
            manager.vote_round.is_none(),
            "snapshot must wait until caught_up_slot >= start_slot"
        );

        // At start_slot (500 == 500): eligible immediately with zero grace delay.
        ctx.store
            .set_sync_cursor(SlotNumber(500), None)
            .expect("set cursor to start_slot");
        manager
            .try_progress_snapshot()
            .await
            .expect("at-barrier check");
        let round = manager
            .vote_round
            .take()
            .expect("snapshot must start immediately at start_slot");
        round.await.expect("vote round joins");
    }
}
