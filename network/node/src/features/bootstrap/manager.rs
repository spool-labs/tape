//! Bootstrap catch-up runs before supervisor startup. It may fetch current
//! protocol state for peer discovery and planning, but historical blocks are
//! applied only through the replay/store path. The blocks after the slot the
//! state was read at also go through the state handlers, so the state reaches
//! the block live ingest starts after. The HTTP status listener is
//! already serving while this runs; other live services start after the
//! store has caught up to the checkpoint boundary. Progress is published to
//! `context.bootstrap` for the health/stats handlers.

use std::sync::Arc;
use std::time::Instant;

use futures::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use tape_rpc::{CommitmentLevel, Rpc};
use tape_store_api::Store;
use tape_core::system::EpochPhase;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_crypto::Hash;
use tape_protocol::fetch::{fetch_state_scoped, FetchScope};
use tape_protocol::{Api, ProtocolState, ReaderScores};
use tape_retry::{retry_if, RetryConfig};
use tape_store::ops::{EventLogOps, MetaOps};

use crate::config::node::NodeConfig;
use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::ingest::fetch::fetch_blocks_ordered;
use crate::features::bootstrap::{block, discovery, fetch, validate};
use crate::features::replay::engine::{ReplayEngine, ReplayPersistFn};
use crate::features::state::handlers::ProtocolStateHandlers;
use crate::features::store::apply::ApplyParams;
use crate::features::store::manager::persist_batch;

const BOOTSTRAP_EPOCH: EpochNumber = EpochNumber(0);
const FIRST_LIVE_EPOCH: EpochNumber = EpochNumber(1);

/// Where live ingest picks up: the first slot to fetch and the block it chains from
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LiveStart {
    pub slot: SlotNumber,
    pub parent: Option<Hash>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapReplayPhase {
    BlockReplay {
        start_slot: SlotNumber,
        end_slot: SlotNumber,
        start_epoch: EpochNumber,
    },
    SnapshotReplay {
        epoch: EpochNumber,
    },
    LiveReplay {
        start_slot: SlotNumber,
    },
}

/// A state read at Finalized between two readings of the finalized slot: it
/// is no older than `floor`, and `slot` is no older than it
#[derive(Debug, Clone)]
struct ProtocolCheckpoint {
    state: ProtocolState,
    floor: SlotNumber,
    slot: SlotNumber,
}

/// Run the bootstrap phase and return the slot the live ingestor should
/// start from.
///
/// The returned slot is always the first slot that live services should see.
/// Historical catch-up blocks are replayed directly into the store before the
/// supervisor starts.
pub async fn run<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: &NodeConfig,
    cancel: &CancellationToken,
) -> Result<LiveStart, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    run_with_persist(context, config, cancel, persist_batch::<Db>).await
}

pub async fn run_with_persist<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: &NodeConfig,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<LiveStart, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let began = Instant::now();
    let checkpoint = fetch_protocol_checkpoint(context, cancel).await?;
    run_from_checkpoint(context, config, &checkpoint, began, cancel, persist).await
}

/// Bring the store and the published state to the slot live ingest starts after
async fn run_from_checkpoint<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: &NodeConfig,
    checkpoint: &ProtocolCheckpoint,
    began: Instant,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<LiveStart, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    publish_protocol_checkpoint(context, checkpoint).await?;
    seed_epoch_group_counts(context.store.as_ref(), &checkpoint.state)?;
    let checkpoint_ms = began.elapsed().as_millis();
    debug!(node_id = context.node_id().0, checkpoint_ms, "bootstrap: checkpoint fetched");

    let replay_began = Instant::now();
    let start = run_replay_phases(context, config, checkpoint, cancel, persist).await?;
    let replay_ms = replay_began.elapsed().as_millis();
    debug!(node_id = context.node_id().0, replay_ms, "bootstrap: replay done");

    // The checkpoint state was fetched with no joins. The replay left every
    // join and eviction of the epoch in the store's log, and live ingest
    // starts on the block after it, so the two cover the epoch between them.
    //
    // A state read as Closing was read after the commit, and the store's log
    // runs past the slot it was read at, so the log holds every join the
    // commit closed.
    let mut state = (*context.state()).clone();
    let entries = context
        .store
        .get_epoch_events(state.epoch())
        .map_err(|error| NodeError::Store(format!("get_epoch_events: {error}")))?;
    state.replay_events(&entries);
    state.has_closed_joins = state.phase() == EpochPhase::Closing;
    context.set_state(state)?;

    // The store has every block before the start slot, and the state manager
    // is handed only the blocks from it on. The state handlers take the
    // blocks in between here, so the store has reached the epoch they leave
    // the state in. A start slot set by hand skips the replay, and the
    // store's epoch stays unknown until it applies an advance.
    if config.solana.start_slot.is_none() {
        replay_state_blocks(context, checkpoint.floor, start.slot, cancel).await?;
        context.store_epoch.reach(context.state().epoch());
    }

    seed_epoch_group_counts(context.store.as_ref(), &context.state())?;

    // Replay populated `registered_nodes` in the store (including gateways and
    // standby peers not present in the current/previous Group accounts).
    // Hydrate their live Node accounts via getMultipleAccounts before live
    // services begin serving requests.
    if let Err(error) = context.refresh_peers().await {
        warn!(error = %error, "post-replay peer refresh failed during bootstrap");
    }

    let validate_began = Instant::now();
    validate::validate_bootstrap_store(context.store.as_ref())?;
    let validate_ms = validate_began.elapsed().as_millis();
    context.bootstrap.mark_ready();

    info!(
        node_id = context.node_id().0,
        checkpoint_slot = checkpoint.slot.0,
        start_slot = start.slot.0,
        checkpoint_ms,
        replay_ms,
        validate_ms,
        total_ms = began.elapsed().as_millis(),
        "bootstrap: complete, handing start slot to ingestor"
    );

    Ok(start)
}

async fn run_replay_phases<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    config: &NodeConfig,
    checkpoint: &ProtocolCheckpoint,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<LiveStart, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    if let Some(start_slot) = config.solana.start_slot {
        return Ok(LiveStart { slot: start_slot, parent: None });
    }

    let cursor = context
        .store
        .get_sync_cursor()
        .map_err(|error| NodeError::Store(format!("get_sync_cursor: {error}")))?;

    let mut replay = ReplayEngine::new(
        context.store.as_ref(),
        BOOTSTRAP_EPOCH,
        ApplyParams::from_network(context.params()),
    );

    if let Some(cursor) = cursor {
        let parent = context
            .store
            .get_sync_parent()
            .map_err(|error| NodeError::Store(format!("get_sync_parent: {error}")))?;
        let snapshot_epoch = context
            .store
            .get_bootstrap_target_epoch()
            .map_err(|error| NodeError::Store(format!("get_bootstrap_target_epoch: {error}")))?;

        let resumable = get_resumable_snapshot(cursor, parent, snapshot_epoch, checkpoint.slot);
        if let Some(applied) = resumable {
            return resume_snapshot_replay(
                context,
                &mut replay,
                checkpoint,
                applied,
                cursor,
                cancel,
                persist,
            )
            .await;
        }

        let start = if cursor < checkpoint.slot {
            let start_slot = cursor.next();
            let start_epoch = epoch_for_slot(context, checkpoint.state.epoch(), start_slot).await?;

            // A cursor left by a snapshot stops one slot short of the
            // snapshot's last block, which this replay then reads again.
            replay.set_snapshot_epoch(snapshot_epoch);

            let parent = execute_block_phase(
                context,
                &mut replay,
                BootstrapReplayPhase::BlockReplay {
                    start_slot,
                    end_slot: checkpoint.slot,
                    start_epoch,
                },
                parent,
                cancel,
                persist,
            )
            .await?;

            LiveStart { slot: checkpoint.slot.next(), parent }
        } else {
            LiveStart { slot: cursor.next(), parent }
        };

        return Ok(start);
    }

    let current_epoch = checkpoint.state.epoch();
    if current_epoch <= FIRST_LIVE_EPOCH {
        let parent = replay_base_epochs_to_checkpoint(
            context, 
            &mut replay, 
            current_epoch, 
            checkpoint.slot, 
            cancel,
            persist,
        ).await?;

        return Ok(LiveStart { slot: checkpoint.slot.next(), parent });
    }

    let snapshot_epochs =
        discovery::discover_missing_epochs(context.as_ref(), current_epoch).await?;

    let replay_epoch_zero_from_snapshot =
        snapshot_epochs.first().copied() == Some(BOOTSTRAP_EPOCH);

    let base = if replay_epoch_zero_from_snapshot {
        debug!("bootstrap: epoch-zero snapshot available; skipping base block replay");
        None
    } else {
        replay_epoch_zero_base(context, &mut replay, cancel, persist).await?
    };

    let mut last_snapshot: Option<(EpochNumber, SlotNumber)> = None;
    let mut scores = ReaderScores::default();
    for epoch in snapshot_epochs {
        last_snapshot = Some(execute_snapshot_phase(
            context,
            &mut replay,
            BootstrapReplayPhase::SnapshotReplay { epoch },
            current_epoch,
            &mut scores,
            cancel,
        )
        .await?);
    }

    let parent = match last_snapshot {
        // Close-out blocks for `epoch` can land after `AdvanceEpoch(epoch -> epoch+1)`,
        // pushing `end_slot` past `Epoch(epoch+1).start_slot`. Start block replay at
        // `handoff_slot = min(end_slot, Epoch(epoch+1).start_slot)` so `AdvanceEpoch`
        // and early `epoch+1` events are never skipped; `replay.snapshot_epoch` leaves
        // out events `<= epoch` already applied from the snapshot.
        Some((epoch, handoff_slot)) => {
            execute_block_phase(
                context,
                &mut replay,
                BootstrapReplayPhase::BlockReplay {
                    start_slot: handoff_slot,
                    end_slot: checkpoint.slot,
                    start_epoch: epoch,
                },
                None,
                cancel,
                persist,
            )
            .await?
        }
        None => {
            let epoch = context
                .rpc
                .get_epoch_with_commitment(FIRST_LIVE_EPOCH, CommitmentLevel::Finalized, None)
                .await?;

            execute_block_phase(
                context,
                &mut replay,
                BootstrapReplayPhase::BlockReplay {
                    start_slot: epoch.start_slot,
                    end_slot: checkpoint.slot,
                    start_epoch: FIRST_LIVE_EPOCH,
                },
                base,
                cancel,
                persist,
            ).await?
        }
    };

    Ok(LiveStart { slot: checkpoint.slot.next(), parent })
}

/// The last snapshot epoch applied, when a restart cut a snapshot replay short
///
/// A snapshot writes the cursor with no parent block, and every block replay
/// and live batch writes one. So a cursor with no parent and a snapshot epoch
/// on record still sits where the last snapshot left it.
fn get_resumable_snapshot(
    cursor: SlotNumber,
    parent: Option<Hash>,
    snapshot_epoch: Option<EpochNumber>,
    checkpoint_slot: SlotNumber,
) -> Option<EpochNumber> {
    if parent.is_some() || cursor >= checkpoint_slot {
        return None;
    }
    snapshot_epoch
}

/// Pick up a snapshot replay a restart cut short: replay the snapshot epochs
/// after the last one applied, then the blocks from the last snapshot's end to
/// the checkpoint. The cursor sits one slot short of that end.
async fn resume_snapshot_replay<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    replay: &mut ReplayEngine<'_, Db>,
    checkpoint: &ProtocolCheckpoint,
    applied: EpochNumber,
    cursor: SlotNumber,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<LiveStart, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    info!(applied = applied.0, cursor = cursor.0, "bootstrap: resuming snapshot replay");
    replay.set_snapshot_epoch(Some(applied));

    let current_epoch = checkpoint.state.epoch();
    let snapshot_epochs =
        discovery::discover_missing_epochs(context.as_ref(), current_epoch).await?;
    let mut last_snapshot = (
        applied,
        post_snapshot_start_slot(context.as_ref(), applied, current_epoch, cursor.next()).await?,
    );
    let mut scores = ReaderScores::default();
    for epoch in snapshot_epochs {
        last_snapshot = execute_snapshot_phase(
            context,
            replay,
            BootstrapReplayPhase::SnapshotReplay { epoch },
            current_epoch,
            &mut scores,
            cancel,
        )
        .await?;
    }

    let (epoch, handoff_slot) = last_snapshot;
    let parent = execute_block_phase(
        context,
        replay,
        BootstrapReplayPhase::BlockReplay {
            start_slot: handoff_slot,
            end_slot: checkpoint.slot,
            start_epoch: epoch,
        },
        None,
        cancel,
        persist,
    )
    .await?;

    Ok(LiveStart { slot: checkpoint.slot.next(), parent })
}

/// Replays epochs zero and one up to the checkpoint, returning the last block applied
async fn replay_base_epochs_to_checkpoint<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    replay: &mut ReplayEngine<'_, Db>,
    current_epoch: EpochNumber,
    checkpoint_slot: SlotNumber,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<Option<Hash>, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    if current_epoch.is_zero() {
        let epoch = context
            .rpc
            .get_epoch_with_commitment(BOOTSTRAP_EPOCH, CommitmentLevel::Finalized, None)
            .await?;

        return execute_block_phase(
            context,
            replay,
            BootstrapReplayPhase::BlockReplay {
                start_slot: epoch.start_slot,
                end_slot: checkpoint_slot,
                start_epoch: BOOTSTRAP_EPOCH,
            },
            None,
            cancel,
            persist,
        ).await;
    }

    let base = replay_epoch_zero_base(context, replay, cancel, persist).await?;

    let epoch = context
        .rpc
        .get_epoch_with_commitment(FIRST_LIVE_EPOCH, CommitmentLevel::Finalized, None)
        .await?;

    execute_block_phase(
        context,
        replay,
        BootstrapReplayPhase::BlockReplay {
            start_slot: epoch.start_slot,
            end_slot: checkpoint_slot,
            start_epoch: FIRST_LIVE_EPOCH,
        },
        base,
        cancel,
        persist,
    )
    .await
}

/// Replays epoch zero up to the first live epoch, returning the last block applied
async fn replay_epoch_zero_base<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    replay: &mut ReplayEngine<'_, Db>,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<Option<Hash>, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let epoch0 = context
        .rpc
        .get_epoch_with_commitment(BOOTSTRAP_EPOCH, CommitmentLevel::Finalized, None)
        .await?;

    let epoch1 = context
        .rpc
        .get_epoch_with_commitment(FIRST_LIVE_EPOCH, CommitmentLevel::Finalized, None)
        .await?;

    let Some(end_slot) = epoch1.start_slot.checked_prev() else {
        return Ok(None);
    };

    execute_block_phase(
        context,
        replay,
        BootstrapReplayPhase::BlockReplay {
            start_slot: epoch0.start_slot,
            end_slot,
            start_epoch: BOOTSTRAP_EPOCH,
        },
        None,
        cancel,
        persist,
    )
    .await
}

/// Replays one block phase from `parent`, returning the last block applied or `parent` itself
async fn execute_block_phase<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    replay: &mut ReplayEngine<'_, Db>,
    phase: BootstrapReplayPhase,
    parent: Option<Hash>,
    cancel: &CancellationToken,
    persist: ReplayPersistFn<Db>,
) -> Result<Option<Hash>, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let BootstrapReplayPhase::BlockReplay {
        start_slot,
        end_slot,
        start_epoch,
    } = phase else {
        return Ok(parent);
    };

    if start_slot > end_slot {
        return Ok(parent);
    }

    context.bootstrap.begin_block_replay(start_slot.0, end_slot.0);
    replay.set_current_epoch(start_epoch);
    let (events, last) = block::replay_finalized_range_with_persist(
        context,
        replay,
        start_slot,
        end_slot,
        parent,
        cancel,
        persist,
    )
    .await?;

    info!(
        start_slot = start_slot.0,
        end_slot = end_slot.0,
        start_epoch = start_epoch.0,
        events,
        "bootstrap: base block replayed"
    );

    Ok(last)
}

async fn execute_snapshot_phase<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    replay: &mut ReplayEngine<'_, Db>,
    phase: BootstrapReplayPhase,
    current_epoch: EpochNumber,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
) -> Result<(EpochNumber, SlotNumber), NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let BootstrapReplayPhase::SnapshotReplay { epoch } = phase else {
        return Err(NodeError::Store("bootstrap: expected snapshot phase".into()));
    };

    if cancel.is_cancelled() {
        return Err(NodeError::Store("bootstrap: cancelled".into()));
    }

    context.bootstrap.begin_snapshot_replay(epoch.0);
    let decoded = fetch::fetch_and_decode_epoch(context, epoch, scores, cancel).await?;
    replay.apply_snapshot_log(&decoded.log)?;
    fetch::persist_snapshot_metadata(context.store.as_ref(), epoch, &decoded)?;
    let handoff_slot =
        post_snapshot_start_slot(context.as_ref(), epoch, current_epoch, decoded.log.end_slot)
            .await?;
    advance_cursors(context, epoch, handoff_slot)?;

    info!(
        epoch = epoch.0,
        entries = decoded.log.entries.len(),
        end_slot = decoded.log.end_slot.0,
        handoff_slot = handoff_slot.0,
        tracks = decoded.tracks.len(),
        "bootstrap: snapshot replayed"
    );

    Ok((epoch, handoff_slot))
}

/// First slot to replay after applying `snapshot_epoch`'s snapshot.
///
/// Close-out `BlockProposed` events for `snapshot_epoch` can land after
/// `AdvanceEpoch(snapshot_epoch -> next_epoch)`, pushing `snapshot_end_slot`
/// past `Epoch(next_epoch).start_slot`. Rewinding the tail start to
/// `min(snapshot_end_slot, Epoch(next_epoch).start_slot)` ensures `AdvanceEpoch`
/// and early `next_epoch` events are never skipped, while `snapshot_epoch`
/// filtering in `capture_block` skips events `<= snapshot_epoch` already applied.
async fn post_snapshot_start_slot<Db, Cluster, Blockchain>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    snapshot_epoch: EpochNumber,
    current_epoch: EpochNumber,
    snapshot_end_slot: SlotNumber,
) -> Result<SlotNumber, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let next_epoch = snapshot_epoch.next();
    if next_epoch > current_epoch {
        return Ok(snapshot_end_slot);
    }
    let next = context
        .rpc
        .get_epoch_with_commitment(next_epoch, CommitmentLevel::Finalized, None)
        .await?;
    Ok(snapshot_end_slot.min(next.start_slot))
}

async fn fetch_protocol_checkpoint<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    cancel: &CancellationToken,
) -> Result<ProtocolCheckpoint, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    // Every block after the floor goes through the state handlers before
    // live ingest starts, so the state must have seen the floor's block.
    let floor = SlotNumber(context.rpc.get_finalized_slot().await?);
    let state = retry_if(
        RetryConfig::infinite(),
        Some(cancel),
        || fetch_state_scoped(&context.rpc, CommitmentLevel::Finalized, Some(floor), FetchScope::Full),
        |error| error.is_retriable() && !error.is_skipped_slot(),
    )
    .await
    .map_err(NodeError::from)?;

    let slot = SlotNumber(context.rpc.get_finalized_slot().await?);
    Ok(ProtocolCheckpoint { state, floor, slot })
}

/// Hand the state handlers every block after `floor` and before `start`
///
/// The published state is no older than `floor`, and the state manager is
/// handed only the blocks from `start` on. A block in between is in the
/// store, from this replay or from before a restart, and reaches no live
/// consumer, so an advance or a commit in it would never reach the state. A
/// block the state already reflects changes nothing.
async fn replay_state_blocks<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    floor: SlotNumber,
    start: SlotNumber,
    cancel: &CancellationToken,
) -> Result<(), NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let handlers = ProtocolStateHandlers::new(Arc::clone(context), cancel.clone());
    let slots = floor.next().0..start.0;
    let mut blocks = fetch_blocks_ordered(Arc::clone(context), cancel.clone(), slots);

    while let Some((_, fetched)) = blocks.next().await {
        if cancel.is_cancelled() {
            return Err(NodeError::Store("bootstrap state replay: cancelled".into()));
        }

        if let Some(block) = fetched? {
            handlers.handle_block(&block).await?;
        }
    }

    Ok(())
}

fn seed_epoch_group_counts<Db: Store>(
    store: &tape_store::TapeStore<Db>,
    state: &ProtocolState,
) -> Result<(), NodeError> {
    let epochs = [
        state.previous.as_ref().map(|b| &b.epoch),
        Some(&state.current.epoch),
        state.next_epoch.as_ref(),
    ];
    for epoch in epochs.into_iter().flatten() {
        if !epoch.id.is_zero() && epoch.total_groups > 0 {
            let prev = store
                .get_epoch_group_count(epoch.id)
                .map_err(|error| NodeError::Store(format!("get_epoch_group_count: {error}")))?
                .unwrap_or(0);
            if epoch.total_groups > prev {
                store
                    .set_epoch_group_count(epoch.id, epoch.total_groups)
                    .map_err(|error| NodeError::Store(format!("set_epoch_group_count: {error}")))?;
            }
        }
    }
    Ok(())
}

async fn publish_protocol_checkpoint<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    checkpoint: &ProtocolCheckpoint,
) -> Result<(), NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    context.set_state(checkpoint.state.clone())?;
    if let Err(error) = context.refresh_peers().await {
        warn!(error = %error, "peer resolution failed during bootstrap");
    }

    debug!(
        epoch = checkpoint.state.epoch().0,
        slot = checkpoint.slot.0,
        phase = ?checkpoint.state.phase(),
        "bootstrap: published protocol checkpoint"
    );

    Ok(())
}

async fn epoch_for_slot<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    current_epoch: EpochNumber,
    slot: SlotNumber,
) -> Result<EpochNumber, NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    let mut selected = BOOTSTRAP_EPOCH;
    for raw in 0..=current_epoch.0 {
        let epoch_number = EpochNumber(raw);
        let epoch = context
            .rpc
            .get_epoch_with_commitment(epoch_number, CommitmentLevel::Finalized, None)
            .await?;
        // The block at an epoch's start slot opens in the epoch before it,
        // since the advance sits inside that block.
        if epoch.start_slot < slot {
            selected = epoch_number;
        } else {
            break;
        }
    }

    Ok(selected)
}

fn advance_cursors<Db, Cluster, Blockchain>(
    context: &NodeContext<Db, Cluster, Blockchain>,
    epoch: EpochNumber,
    end_slot: SlotNumber,
) -> Result<(), NodeError>
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{

    // The block at `end_slot` is replayed after the snapshot, so the cursor
    // stops one slot short of it. The cursor goes first: a restart between
    // the two writes then resumes at the newest block the chain still serves.
    if let Some(applied) = end_slot.checked_prev() {
        context
            .store
            .set_sync_cursor(applied, None)
            .map_err(|error| NodeError::Store(format!("set_sync_cursor: {error}")))?;
    }

    context
        .store
        .set_bootstrap_target_epoch(epoch)
        .map_err(|error| NodeError::Store(format!("set_bootstrap_target_epoch: {error}")))

}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use tape_core::system::EpochPhase;
    use tape_core::types::{EpochNumber, SlotNumber};
    use tape_protocol::fetch::fetch_state;
    use tape_store::ops::MetaOps;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use crate::config::node::NodeConfig;
    use crate::harness::{NodeHarness, TestContext};

    use super::{
        advance_cursors, get_resumable_snapshot, run, run_from_checkpoint, FIRST_LIVE_EPOCH,
        LiveStart, ProtocolCheckpoint,
    };
    use crate::chain::{submit_advance_epoch, submit_join_committee, submit_set_network_tls};
    use crate::core::error::NodeError;
    use crate::features::ingest::fetch::fetch_and_parse_block;
    use crate::features::replay::engine::ReplayEngine;
    use crate::features::store::apply::ApplyParams;
    use crate::features::store::manager::persist_batch;
    use tape_crypto::Hash;

    /// A node outside the seeded committees
    const LATE_NODE: usize = 24;

    const EPOCH: EpochNumber = EpochNumber(3);

    async fn test_context_at(epoch: EpochNumber) -> TestContext {
        NodeHarness::builder()
            .nodes(25)
            .epoch(epoch)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness")
            .ctx_for(0)
    }

    async fn test_context() -> TestContext {
        test_context_at(EpochNumber(5)).await
    }

    // Start-slot override takes precedence when nothing needs replay.
    #[tokio::test]
    async fn override_without_replay() {
        let context = test_context().await;
        let mut config = NodeConfig::default();
        config.solana.start_slot = Some(SlotNumber(42));
        let cancel = CancellationToken::new();

        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        assert_eq!(start, LiveStart { slot: SlotNumber(42), parent: None });
        // Nothing was replayed, so the store's epoch stays unknown.
        assert_eq!(context.store_epoch.current(), None);
    }

    // Falls back to the stored sync cursor when there is no override or replay.
    #[tokio::test]
    async fn cursor_without_replay() {
        let context = test_context().await;
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();

        // A cursor is a slot the node ingested, so the chain has reached it.
        context.rpc.rpc().warp_to_slot(999).expect("move the chain on");
        context.store.set_sync_cursor(SlotNumber(999), None).unwrap();

        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        assert_eq!(start, LiveStart { slot: SlotNumber(1000), parent: None });
    }

    // First live epoch replays up to the checkpoint slot.
    #[tokio::test]
    async fn first_epoch_checkpoint() {
        let context = test_context_at(FIRST_LIVE_EPOCH).await;
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();
        let checkpoint = SlotNumber(context.rpc.get_finalized_slot().await.expect("finalized"));

        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        assert_eq!(start.slot, checkpoint.next());
        assert_eq!(context.store.get_sync_cursor().unwrap(), Some(checkpoint));
        // Live ingest chains from whatever the replay applied last, if anything.
        assert_eq!(start.parent, context.store.get_sync_parent().unwrap());
        // The replayed store has reached the epoch the state was read in.
        assert_eq!(context.store_epoch.current(), Some(FIRST_LIVE_EPOCH));
    }

    // a fresh boot that replayed a block hands live ingest that block to chain from
    #[tokio::test]
    async fn fresh_boot_anchors() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(FIRST_LIVE_EPOCH)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let context = harness.ctx_for(0);
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();

        // A recorded block inside the replay range, so the fresh path has one to end on
        let tip = context.rpc.get_slot().await.expect("tip");
        let _ = submit_set_network_tls(
            &context.rpc,
            context.signer(),
            context.node_address(),
            context.tls_pubkey(),
        )
        .await;
        harness.rpc().warp_to_slot(tip + 1).expect("close the block");
        let produced = harness.produced_slot(&[tip, tip + 1]).await.expect("a block");
        harness.rpc().set_finalized_tip(produced.0).expect("finalize");

        assert!(context.store.get_sync_cursor().unwrap().is_none(), "a fresh store");

        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        assert_eq!(start.slot, produced.next());
        assert_eq!(start.parent, Some(harness.block_hash(produced).await));
        assert_eq!(start.parent, context.store.get_sync_parent().unwrap());
    }

    // a node that comes up fetches a state with no joins, and gets the next
    // epoch's joined set back from the joins its replay left in the store
    #[tokio::test]
    async fn replayed_joins() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(FIRST_LIVE_EPOCH)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let context = harness.ctx_for(LATE_NODE);
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();

        let tip = context.rpc.get_slot().await.expect("tip");
        submit_join_committee(&context).await.expect("join");
        harness.rpc().warp_to_slot(tip + 1).expect("close the block");
        let produced = harness.produced_slot(&[tip, tip + 1]).await.expect("a block");
        harness.rpc().set_finalized_tip(produced.0).expect("finalize");
        assert!(context.state().next_joined.is_empty(), "no join handled live");

        timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        let state = context.state();
        assert_eq!(state.next_joined.len(), 1);
        assert!(state.next_joined.get(context.node_address()).is_some());
    }

    // a node that restarts with its cursor past the finalized checkpoint,
    // across an advance it had ingested, comes up in the new epoch with the
    // joins for the one after
    #[tokio::test]
    async fn cursor_past_advance() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Closing)
            .next_committee_size(20)
            .advance_ready()
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let context = harness.ctx_for(LATE_NODE);
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();
        let entered = EPOCH.next();

        // The finalized state is read before the advance.
        let finalized = context.rpc.get_slot().await.expect("tip");
        harness.rpc().set_finalized_tip(finalized).expect("finalize");
        let checkpoint = ProtocolCheckpoint {
            state: fetch_state(&context.rpc).await.expect("fetch state"),
            floor: SlotNumber(finalized),
            slot: SlotNumber(finalized),
        };
        assert_eq!(checkpoint.state.epoch(), EPOCH);

        submit_advance_epoch(&context).await.expect("advance");
        harness.rpc().warp_to_slot(finalized + 1).expect("close the advance block");
        let advanced = SlotNumber(context.rpc.get_slot().await.expect("tip"));
        // The node joined from the new epoch, which its join is built on.
        let live = fetch_state(&context.rpc).await.expect("fetch state");
        context.set_state(live).expect("publish the new epoch");
        submit_join_committee(&context).await.expect("join");
        harness.rpc().warp_to_slot(advanced.0 + 1).expect("close the join block");
        let joined = SlotNumber(context.rpc.get_slot().await.expect("tip"));

        // Before the restart the node ingested both blocks.
        let mut replay = ReplayEngine::new(
            context.store.as_ref(),
            EPOCH,
            ApplyParams::from_network(context.params()),
        );
        let mut parent = None;
        for slot in [advanced, joined] {
            let block = fetch_and_parse_block(context.clone(), cancel.clone(), slot)
                .await
                .expect("fetch block")
                .expect("a block");
            replay.apply_block(&block).expect("apply block");
            parent = Some(block.blockhash);
        }
        assert_eq!(replay.current_epoch(), entered);
        context.store.set_sync_cursor(joined, parent).unwrap();

        let boot = run_from_checkpoint(
            &context,
            &config,
            &checkpoint,
            Instant::now(),
            &cancel,
            persist_batch,
        );
        let start = timeout(Duration::from_secs(1), boot)
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        let state = context.state();
        assert_eq!(start, LiveStart { slot: joined.next(), parent });
        assert_eq!(state.epoch(), entered);
        assert_eq!(state.next_joined.len(), 1);
        assert!(state.next_joined.get(context.node_address()).is_some());
        assert!(!state.has_closed_joins);
        assert_eq!(context.store_epoch.current(), Some(entered));
    }

    // a node that comes up in Closing has every join the commit closed, and
    // one that comes up before the commit leaves the joins open
    #[tokio::test]
    async fn closed_joins_at_boot() {
        for (phase, has_closed_joins) in [(EpochPhase::Closing, true), (EpochPhase::Active, false)] {
            let context = NodeHarness::builder()
                .nodes(25)
                .epoch(EPOCH)
                .phase(phase)
                .no_prev_snapshot_tape()
                .build()
                .await
                .expect("build harness")
                .ctx_for(0);
            let mut config = NodeConfig::default();
            config.solana.start_slot = Some(SlotNumber(1));

            run(&context, &config, &CancellationToken::new()).await.expect("bootstrap");

            assert_eq!(context.state().has_closed_joins, has_closed_joins, "{phase:?}");
        }
    }

    // a cursor whose parent is not the chain's block refuses to boot
    #[tokio::test]
    async fn diverged_boot() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(FIRST_LIVE_EPOCH)
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let context = harness.ctx_for(0);
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();

        // Two recorded blocks in a row; the instruction may fail, a block is recorded either way
        let tip = context.rpc.get_slot().await.expect("tip");
        let _ = submit_set_network_tls(
            &context.rpc,
            context.signer(),
            context.node_address(),
            context.tls_pubkey(),
        )
        .await;
        harness.rpc().warp_to_slot(tip + 1).expect("close the first block");
        let first = harness.produced_slot(&[tip, tip + 1]).await.expect("first block");
        let _ = submit_set_network_tls(
            &context.rpc,
            context.signer(),
            context.node_address(),
            context.tls_pubkey(),
        )
        .await;
        harness.rpc().warp_to_slot(first.0 + 2).expect("close the second block");
        let second = harness
            .produced_slot(&[first.0 + 1, first.0 + 2])
            .await
            .expect("second block");
        harness.rpc().set_finalized_tip(second.0).expect("finalize");

        // The cursor's parent is a block the chain never had
        context.store.set_sync_cursor(first, Some(Hash::new_unique())).unwrap();
        let refused = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time");
        assert!(matches!(refused, Err(NodeError::ChainDiverged { .. })), "{refused:?}");

        context.store.set_sync_cursor(first, Some(harness.block_hash(first).await)).unwrap();
        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("the chain's own head is accepted");
        assert_eq!(start.slot, second.next());
        assert_eq!(start.parent, Some(harness.block_hash(second).await));
    }


    // No-op bootstrap leaves the stored sync cursor untouched.
    #[tokio::test]
    async fn noop_keeps_cursor() {
        let context = test_context().await;
        let mut config = NodeConfig::default();
        // Avoid the chain fetch by forcing the override path.
        config.solana.start_slot = Some(SlotNumber(1));
        let cancel = CancellationToken::new();

        let before = context.store.get_bootstrap_target_epoch().unwrap();
        run(&context, &config, &cancel).await.unwrap();
        let after = context.store.get_bootstrap_target_epoch().unwrap();

        assert_eq!(before, after);
        assert!(after.is_none());
    }

    // only a cursor a snapshot left, behind the checkpoint, resumes snapshots
    #[test]
    fn resumable_snapshot() {
        let (cursor, checkpoint) = (SlotNumber(100), SlotNumber(200));
        let applied = Some(EpochNumber(7));
        let block = Some(Hash::new_unique());

        let resumed = get_resumable_snapshot(cursor, None, applied, checkpoint);
        let after_blocks = get_resumable_snapshot(cursor, block, applied, checkpoint);
        let never_snapshot = get_resumable_snapshot(cursor, None, None, checkpoint);
        let caught_up = get_resumable_snapshot(checkpoint, None, applied, checkpoint);

        assert_eq!(resumed, applied);
        assert_eq!(after_blocks, None);
        assert_eq!(never_snapshot, None);
        assert_eq!(caught_up, None);
    }

    // a restart cut short after a snapshot picks up from the snapshot's end
    // and replays the blocks to the checkpoint
    #[tokio::test]
    async fn resumes_after_snapshot() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EpochNumber(5))
            .no_prev_snapshot_tape()
            .build()
            .await
            .expect("build harness");
        let context = harness.ctx_for(0);
        let config = NodeConfig::default();
        let cancel = CancellationToken::new();

        // The snapshot's last block is the checkpoint, so the cursor sits one
        // slot short of it
        let tip = context.rpc.get_slot().await.expect("tip");
        harness.rpc().warp_to_slot(tip + 4).expect("move the chain on");
        harness.rpc().set_finalized_tip(tip + 4).expect("finalize");
        let checkpoint = SlotNumber(tip + 4);
        let applied = EpochNumber(3);
        advance_cursors(&context, applied, checkpoint).unwrap();

        let start = timeout(Duration::from_secs(1), run(&context, &config, &cancel))
            .await
            .expect("bootstrap completed in time")
            .expect("bootstrap returned ok");

        assert_eq!(start.slot, checkpoint.next());
        assert_eq!(context.store.get_sync_cursor().unwrap(), Some(checkpoint));
        let target = context.store.get_bootstrap_target_epoch().unwrap();
        assert_eq!(target, Some(applied));
    }

    // Advancing cursors records both bootstrap epoch and sync slot.
    #[tokio::test]
    async fn advance_cursors_recorded() {
        let context = test_context().await;
        let epoch = EpochNumber(5);
        let end_slot = SlotNumber(1234);

        advance_cursors(&context, epoch, end_slot).unwrap();

        assert_eq!(
            context.store.get_bootstrap_target_epoch().unwrap(),
            Some(epoch)
        );
        // the snapshot's last block is still to be replayed
        assert_eq!(context.store.get_sync_cursor().unwrap(), end_slot.checked_prev());
    }

    // When a snapshot's end_slot extends past Epoch(E+1).start_slot due to
    // close-out blocks, post_snapshot_start_slot rewinds to Epoch(E+1).start_slot
    // so AdvanceEpoch and early E+1 events are never skipped.
    #[tokio::test]
    async fn closeout_handoff_slot() {
        let context = test_context().await; // seeded at Epoch 5
        let epoch4 = context
            .rpc
            .get_epoch_with_commitment(EpochNumber(4), super::CommitmentLevel::Finalized, None)
            .await
            .expect("epoch 4");

        // Snapshot for epoch 3 had a close-out block 25 slots after epoch 4 started.
        let closeout_end = SlotNumber(epoch4.start_slot.0 + 25);
        let handoff = super::post_snapshot_start_slot(
            context.as_ref(),
            EpochNumber(3),
            EpochNumber(5),
            closeout_end,
        )
        .await
        .expect("handoff slot");
        assert_eq!(handoff, epoch4.start_slot);

        // When no close-out block crossed into epoch 4, end_slot is preserved as-is.
        if let Some(before_epoch4) = epoch4.start_slot.checked_prev() {
            let unchanged = super::post_snapshot_start_slot(
                context.as_ref(),
                EpochNumber(3),
                EpochNumber(5),
                before_epoch4,
            )
            .await
            .expect("handoff slot");
            assert_eq!(unchanged, before_epoch4);
        }
    }
}
