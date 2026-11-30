use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::system::EpochPhase;
use tape_core::types::EpochNumber;
use tape_protocol::Api;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain::submit_create_epoch;
use crate::context::NodeContext;
use crate::core::chain_tx::{submit_if_at_tip, wait_for_state_change, TxOutcome, TxRejectionKind};
use crate::features::lifecycle::types::{Action, TaskDone};

// Purpose: while Epoch(N) is closing, ensure the Epoch(N+2) account exists
// before AdvanceEpoch enters Epoch(N+1).

pub async fn run<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    cancel: CancellationToken,
) -> TaskDone {
    let candidate_epoch = epoch.saturating_add(EpochNumber(2));
    let mut state_rx = ctx.subscribe_state();

    loop {
        let state = ctx.state();
        if state.epoch() != epoch {
            info!(
                epoch = epoch.0,
                local_epoch = state.epoch().0,
                "prepare_next_epoch: wrong epoch"
            );
            return TaskDone::Rejected(Action::PrepareNextEpoch, epoch);
        }

        match state.phase() {
            EpochPhase::Closing => {}
            EpochPhase::Completed => {
                info!(
                    epoch = epoch.0,
                    phase = ?state.phase(),
                    "prepare_next_epoch: setup window has passed"
                );
                return TaskDone::Done(Action::PrepareNextEpoch, epoch);
            }
            phase => {
                info!(epoch = epoch.0, ?phase, "prepare_next_epoch: outside closing phase");
                return TaskDone::Rejected(Action::PrepareNextEpoch, epoch);
            }
        }

        let has_candidate_epoch = state
            .candidate_epoch
            .as_ref()
            .is_some_and(|epoch| epoch.id == candidate_epoch);
        drop(state);

        if has_candidate_epoch {
            info!(
                epoch = epoch.0,
                candidate_epoch = candidate_epoch.0,
                "prepare_next_epoch: setup complete"
            );
            return TaskDone::Done(Action::PrepareNextEpoch, epoch);
        }

        // Every member submits this at once. The submit simulates first, so a
        // member that another one beat to it drops the send instead of paying
        // for a rejected transaction.
        if submit_create_epoch_step(&ctx, epoch, candidate_epoch).await {
            return TaskDone::Rejected(Action::PrepareNextEpoch, epoch);
        }

        // The account only shows up when a new block lands, so wait for a
        // state change.
        if wait_for_state_change(&mut state_rx, &cancel).await {
            break;
        }
    }

    TaskDone::Cancelled(Action::PrepareNextEpoch, epoch)
}

async fn submit_create_epoch_step<Db, Cluster, Blockchain>(
    ctx: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    candidate_epoch: EpochNumber,
) -> bool
where
    Db: Store,
    Cluster: Api,
    Blockchain: Rpc,
{
    info!(
        epoch = epoch.0,
        candidate_epoch = candidate_epoch.0,
        "prepare_next_epoch: creating epoch account"
    );
    let outcome = submit_if_at_tip(
        &ctx.ingest,
        "create_epoch",
        submit_create_epoch(ctx, candidate_epoch),
    )
    .await;
    log_setup_outcome("create_epoch", epoch, candidate_epoch, outcome)
}

fn log_setup_outcome(
    action: &'static str,
    epoch: EpochNumber,
    candidate_epoch: EpochNumber,
    outcome: TxOutcome,
) -> bool {
    match outcome {
        TxOutcome::Confirmed(txid) => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, %txid, "prepare_next_epoch: confirmed");
            false
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::Program(err),
            ..
        } => {
            warn!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, ?err, "prepare_next_epoch: program error");
            false
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::KnownContention,
            err,
        } => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, %err, "prepare_next_epoch: setup already applied, waiting for state update");
            false
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::KnownStaleState,
            err,
        } => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, %err, "prepare_next_epoch: stale submission ignored");
            false
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::UnknownExecution,
            err,
        } => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, %err, "prepare_next_epoch: transaction rejected");
            false
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::Transport,
            err,
        } => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, %err, "prepare_next_epoch: transport error");
            false
        }
        TxOutcome::SkippedStale => {
            debug!(action, epoch = epoch.0, candidate_epoch = candidate_epoch.0, "prepare_next_epoch: ingest stale, deferring");
            true
        }
    }
}
