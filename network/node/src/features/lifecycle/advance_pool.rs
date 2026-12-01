use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::errors::TapeError;
use tape_core::types::EpochNumber;
use tape_protocol::Api;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain::submit_advance_pool;
use crate::core::chain_tx::{submit_if_at_tip, TxOutcome, TxRejectionKind};
use crate::context::NodeContext;
use crate::features::lifecycle::types::{Action, PoolFailure, TaskDone};

// Purpose: Submit an AdvancePool transaction to settle rewards for this
//          node's staking pool. This is required for any node that was
//          in the current or previous committee.
//
//          The task makes one attempt and returns. The pool advance runs
//          ahead of the spool sync, so a send that keeps failing must hand
//          the manager's one task slot back. The manager remembers the
//          failure, and the planner sends the next attempt behind the node's
//          other work.

pub async fn run<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    _cancel: CancellationToken,
) -> TaskDone {

    if ctx.state().epoch() != epoch {
        info!(epoch = epoch.0, "advance_pool: wrong epoch");
        return TaskDone::Rejected(Action::AdvancePool, epoch);
    }

    info!(epoch = epoch.0, "advance_pool: submitting");
    let outcome = submit_if_at_tip(&ctx.ingest, "advance_pool", submit_advance_pool(&ctx)).await;

    match outcome {
        TxOutcome::Confirmed(sig) => {
            info!(epoch = epoch.0, %sig, "advance_pool: confirmed");
            TaskDone::Done(Action::AdvancePool, epoch)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::Program(TapeError::AlreadyAdvanced),
            ..
        } => {
            info!(epoch = epoch.0, "advance_pool: already advanced");
            TaskDone::Done(Action::AdvancePool, epoch)
        }
        TxOutcome::Rejected {
            kind:
                TxRejectionKind::Program(
                    err @ (TapeError::RewardsOverflow | TapeError::PoolAccountingFailed),
                ),
            ..
        } => {
            warn!(epoch = epoch.0, ?err, "advance_pool: terminal program error");
            TaskDone::PoolFailed(epoch, PoolFailure::Terminal)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::Program(err),
            ..
        } => {
            warn!(epoch = epoch.0, ?err, "advance_pool: program error");
            TaskDone::PoolFailed(epoch, PoolFailure::NotLanded)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::KnownStaleState,
            err,
        } => {
            debug!(epoch = epoch.0, %err, "advance_pool: stale submission ignored");
            TaskDone::PoolFailed(epoch, PoolFailure::NotLanded)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::KnownContention,
            err,
        } => {
            debug!(epoch = epoch.0, %err, "advance_pool: concurrent submission already applied");
            TaskDone::PoolFailed(epoch, PoolFailure::NotLanded)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::UnknownExecution,
            err,
        } => {
            debug!(epoch = epoch.0, %err, "advance_pool: transaction rejected");
            TaskDone::PoolFailed(epoch, PoolFailure::NotLanded)
        }
        TxOutcome::Rejected {
            kind: TxRejectionKind::Transport,
            err,
        } => {
            debug!(epoch = epoch.0, %err, "advance_pool: transport error");
            TaskDone::PoolFailed(epoch, PoolFailure::NotLanded)
        }
        TxOutcome::SkippedStale => {
            debug!(epoch = epoch.0, "advance_pool: ingest stale, deferring");
            TaskDone::Rejected(Action::AdvancePool, epoch)
        }
    }
}

#[cfg(test)]
mod tests {
    use tape_api::state::AccountType;
    use tape_api::program::tapedrive;
    use tape_core::system::EpochPhase;
    use tape_core::types::EpochNumber;
    use tape_crypto::address::Address;
    use tokio_util::sync::CancellationToken;

    use super::run;
    use crate::core::ingest::IngestState;
    use crate::features::lifecycle::types::{Action, PoolFailure, TaskDone};
    use crate::harness::NodeHarness;

    const EPOCH: EpochNumber = EpochNumber(3);
    const NODE: usize = 7;

    // a pool advance in Sync lands and returns Done
    #[tokio::test]
    async fn advances_in_sync() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Sync)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        ctx.ingest.publish(IngestState::AtTip);

        let done = run(ctx, EPOCH, CancellationToken::new()).await;

        assert_eq!(done, TaskDone::Done(Action::AdvancePool, EPOCH));
    }

    // a pool advance whose send fails returns to the planner after the one
    // attempt, and holds the task slot no longer
    #[tokio::test]
    async fn failed_send_returns() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Sync)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(NODE);
        ctx.ingest.publish(IngestState::AtTip);

        // A history tape the program cannot read fails every send.
        let node: Address = harness.node(NODE).node_address.into();
        let (history, _) = tapedrive::history_pda(node);
        harness
            .rpc()
            .set_account_data(history, tapedrive::ID, &[AccountType::Node as u8])
            .expect("break the history tape");

        let done = run(ctx, EPOCH, CancellationToken::new()).await;

        assert_eq!(done, TaskDone::PoolFailed(EPOCH, PoolFailure::NotLanded));
    }
}
