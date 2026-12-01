use std::sync::Arc;

use tape_rpc::{NUM_CONSECUTIVE_LEADER_SLOTS, Rpc};
use tape_store_api::Store;
use tape_api::errors::TapeError;
use tape_core::system::EpochPhase;
use tape_core::types::{EpochNumber, SlotNumber};
use tape_protocol::Api;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain::submit_join_committee;
use crate::core::chain_tx::{submit_if_at_tip, TxOutcome, TxRejectionKind};
use crate::context::NodeContext;
use crate::features::lifecycle::types::{Action, JoinFailure, TaskDone};

/// Ingest has read the block that holds a join once it is this many slots
/// past the tip known when the send returned
const JOIN_VISIBLE_SLOTS: u64 = NUM_CONSECUTIVE_LEADER_SLOTS.get() as u64;

// Purpose: Submit a JoinCommittee transaction to join the next epoch. The
//          join writes this node's seat and carries its vote on the
//          settings. Whether the node is in the active set is worked out
//          from every join once the commit closes them.
//
//          The task makes one send and returns. The join runs ahead of the
//          spool sync, so a send that keeps failing must hand the manager's
//          one task slot back. The manager remembers the failure, and the
//          planner sends the next attempt behind the node's other work.
//
//          A seat the RPC reports can sit in a block the chain drops, after
//          a confirmed send or a send refused as already joined. The task
//          waits for its own join event until ingest has read past that
//          block, and with no event by then the attempt did not land.

pub async fn run<Db: Store, Cluster: Api, Blockchain: Rpc>(
    ctx: Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    cancel: CancellationToken,
) -> TaskDone {

    let mut state_rx = ctx.subscribe_state();
    let mut ingest_rx = ctx.subscribe_ingest();
    let mut landed_by: Option<SlotNumber> = None;

    loop {
        let has_joined = ctx.state().next_joined.get(ctx.node_address()).is_some();

        if ctx.state().epoch() != epoch {
            info!(epoch = epoch.0, "join_committee: wrong epoch");
            return TaskDone::Rejected(Action::JoinCommittee, epoch);
        }

        // The program refuses a second join, so a node that has joined sends
        // nothing more.
        if has_joined {
            info!(epoch = epoch.0, "join_committee: already joined the next epoch");
            return TaskDone::Done(Action::JoinCommittee, epoch);
        }

        // The program takes a join from Sync until the commit. Once the epoch
        // closes it refuses the join as BadEpochState, so the task stops.
        let phase = ctx.phase();
        let is_join_open = matches!(
            phase,
            EpochPhase::Sync | EpochPhase::Snapshot | EpochPhase::Active
        );
        if !is_join_open {
            info!(epoch = epoch.0, ?phase, "join_committee: window closed");
            return TaskDone::Rejected(Action::JoinCommittee, epoch);
        }

        // Hold Done until this node's own join event is ingested. The planner
        // replans the moment a task returns, and until the join is observed
        // it still reads this node as absent and plans the join again.
        if let Some(slot) = landed_by {
            if ctx.ingest.progress().last_dispatched_slot() <= slot.0 {
                // Ingest moves with no state change when the join's block was
                // dropped, so the wait wakes on both.
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    changed = state_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    changed = ingest_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
                continue;
            }

            info!(
                epoch = epoch.0,
                landed_by = slot.0,
                "join_committee: ingest passed the join with no event"
            );
            return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
        }

        info!(epoch = epoch.0, "join_committee: submitting");

        let outcome =
            submit_if_at_tip(&ctx.ingest, "join_committee", submit_join_committee(&ctx)).await;

        let progress = ctx.ingest.progress();
        let tip = progress
            .known_tip()
            .unwrap_or(0)
            .max(progress.last_dispatched_slot());
        let visible_by = SlotNumber(tip.saturating_add(JOIN_VISIBLE_SLOTS));

        match outcome {
            TxOutcome::Confirmed(sig) => {
                info!(
                    epoch = epoch.0,
                    %sig,
                    landed_by = visible_by.0,
                    "join_committee: confirmed"
                );
                landed_by = Some(visible_by);
                continue;
            }
            // A seat is on chain as far as the RPC sees. Its event gets the
            // same slots to reach ingest as a confirmed join's.
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::AlreadyJoined),
                ..
            } => {
                info!(
                    epoch = epoch.0,
                    landed_by = visible_by.0,
                    "join_committee: already joined on chain, waiting for the join event"
                );
                landed_by = Some(visible_by);
                continue;
            }
            // The program refused the join for this node's own standing. The
            // manager remembers the refusal and logs it, and the planner
            // sends the next attempt behind the node's other work.
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::NodeSuspended),
                ..
            } => {
                debug!(epoch = epoch.0, ?phase, "join_committee: refused, node is suspended");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::Suspended);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::NotStaked),
                ..
            } => {
                debug!(epoch = epoch.0, ?phase, "join_committee: refused, node has no stake");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotStaked);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(TapeError::NodeStale),
                ..
            } => {
                debug!(epoch = epoch.0, ?phase, "join_committee: refused, pool is stale");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::StalePool);
            }
            // Every other send that did not land goes back to the planner the
            // same way, so no failing send holds the task slot.
            TxOutcome::Rejected {
                kind: TxRejectionKind::Program(err),
                ..
            } => {
                warn!(epoch = epoch.0, ?err, "join_committee: program error");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::KnownStaleState,
                err,
            } => {
                debug!(epoch = epoch.0, %err, "join_committee: stale submission ignored");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::KnownContention,
                err,
            } => {
                debug!(epoch = epoch.0, %err, "join_committee: concurrent submission already applied");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::UnknownExecution,
                err,
            } => {
                debug!(epoch = epoch.0, %err, "join_committee: transaction rejected");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
            }
            TxOutcome::Rejected {
                kind: TxRejectionKind::Transport,
                err,
            } => {
                debug!(epoch = epoch.0, %err, "join_committee: transport error");
                return TaskDone::JoinFailed(epoch, phase, JoinFailure::NotLanded);
            }
            TxOutcome::SkippedStale => {
                debug!(epoch = epoch.0, "join_committee: ingest stale, deferring");
                return TaskDone::Rejected(Action::JoinCommittee, epoch);
            }
        }
    }

    TaskDone::Cancelled(Action::JoinCommittee, epoch)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytemuck::Zeroable;
    use tape_api::event::NodeJoinedCommittee;
    use tape_api::program::tapedrive;
    use tape_api::state::AccountType;
    use tape_core::system::EpochPhase;
    use tape_core::types::coin::TAPE;
    use tape_core::types::EpochNumber;
    use tape_crypto::address::Address;
    use tape_rpc::Rpc;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use super::{run, JOIN_VISIBLE_SLOTS};
    use crate::chain::submit_join_committee;
    use crate::core::ingest::IngestState;
    use crate::features::lifecycle::types::{Action, JoinFailure, TaskDone};
    use crate::features::state::handlers::ProtocolStateHandlers;
    use crate::harness::{NodeHarness, TestContext};

    const EPOCH: EpochNumber = EpochNumber(3);
    const JOINED: usize = 20;
    const LATE: usize = 24;
    const EARLY: usize = 7;

    // a next epoch the first nodes joined, with one node's ingest at the tip
    // so its join submits
    async fn active_epoch(node: usize) -> (NodeHarness, TestContext) {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Active)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(node);
        ctx.ingest.publish(IngestState::AtTip);
        (harness, ctx)
    }

    async fn fee_payer_balance(ctx: &TestContext) -> u64 {
        let payer: Address = ctx.pubkey().into();
        ctx.rpc
            .rpc()
            .get_account(&payer)
            .await
            .expect("fetch fee payer")
            .lamports
    }

    async fn has_seat(ctx: &TestContext) -> bool {
        let authority = ctx.pubkey().address();
        let node = ctx.rpc.get_node(&authority).await.expect("fetch node");
        node.get_seat(EPOCH.next()).is_some()
    }

    // take the node's seat off the chain, as a dropped block does
    async fn drop_join(harness: &NodeHarness, ctx: &TestContext) {
        let authority = ctx.pubkey().address();
        let mut node = ctx.rpc.get_node(&authority).await.expect("fetch node");
        node.clear_seat(EPOCH.next()).expect("seat");
        harness
            .rpc()
            .set_account_data(ctx.node_address(), tapedrive::ID, &node.pack())
            .expect("write node account");
    }

    // ingest reads past the slot the last confirmed join was due in
    fn pass_join(ctx: &TestContext) {
        let progress = ctx.ingest.progress();
        progress.record_dispatched(progress.last_dispatched_slot() + JOIN_VISIBLE_SLOTS + 1);
    }

    async fn handle_own_join(ctx: &TestContext) {
        let handlers = ProtocolStateHandlers::new(ctx.clone(), CancellationToken::new());
        handlers
            .handle_join_committee(NodeJoinedCommittee {
                node: ctx.node_address(),
                stake: TAPE(1),
                activation_epoch: EPOCH.next(),
                ..Zeroable::zeroed()
            })
            .await
            .expect("handle join");
    }

    // the task sends its join and returns once its own join event is handled
    #[tokio::test]
    async fn waits_for_event() {
        let (_harness, ctx) = active_epoch(LATE).await;
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));

        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(has_seat(&ctx).await, "the join landed");

        handle_own_join(&ctx).await;

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
    }

    // a node with a join on record sends no second one
    #[tokio::test]
    async fn existing_join() {
        let (_harness, ctx) = active_epoch(EARLY).await;
        let before = fee_payer_balance(&ctx).await;

        let done = run(ctx.clone(), EPOCH, CancellationToken::new()).await;

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
        assert_eq!(before, fee_payer_balance(&ctx).await, "a join was sent");
    }

    // the commit closes the joins with this node's event still unseen, and the
    // task stops waiting
    #[tokio::test]
    async fn window_closed() {
        let (_harness, ctx) = active_epoch(LATE).await;
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");

        ctx.update_phase(EpochPhase::Closing).expect("phase set");

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Rejected(Action::JoinCommittee, EPOCH)), "{done:?}");
    }

    // a confirmed join the chain dropped is sent again once ingest has read
    // past its block, and no sooner: the attempt returns as not landed, and
    // the next attempt sends
    #[tokio::test]
    async fn resends_dropped_join() {
        let (harness, ctx) = active_epoch(LATE).await;
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(has_seat(&ctx).await, "the join landed");

        drop_join(&harness, &ctx).await;
        ctx.ingest.publish(IngestState::AtTip);
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(!has_seat(&ctx).await, "sent again with ingest short of the block");

        pass_join(&ctx);
        ctx.ingest.publish(IngestState::AtTip);
        let failed = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");
        assert_eq!(failed, TaskDone::JoinFailed(EPOCH, EpochPhase::Active, JoinFailure::NotLanded));
        assert!(!has_seat(&ctx).await, "the attempt sent a second join");

        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(has_seat(&ctx).await, "the join was sent again");

        handle_own_join(&ctx).await;

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
    }

    // a join whose event arrives is sent once, with ingest past its block
    #[tokio::test]
    async fn seen_join_sent_once() {
        let (harness, ctx) = active_epoch(LATE).await;
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");

        // with the seat gone a second send would land and write it again
        drop_join(&harness, &ctx).await;
        pass_join(&ctx);
        handle_own_join(&ctx).await;

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
        assert!(!has_seat(&ctx).await, "a second join was sent");
    }

    // a node sends its join in Sync and in Snapshot, ahead of the Active phase
    #[tokio::test]
    async fn joins_before_active() {
        for phase in [EpochPhase::Sync, EpochPhase::Snapshot] {
            let harness = NodeHarness::builder()
                .nodes(25)
                .epoch(EPOCH)
                .phase(phase)
                .next_committee_size(JOINED)
                .build()
                .await
                .expect("build harness");
            let ctx = harness.ctx_for(LATE);
            ctx.ingest.publish(IngestState::AtTip);
            let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));

            let waiting = timeout(Duration::from_secs(2), &mut task).await;
            assert!(waiting.is_err(), "{phase:?}: waiting on the event");
            assert!(has_seat(&ctx).await, "{phase:?}: the join landed");

            handle_own_join(&ctx).await;

            let done = timeout(Duration::from_secs(10), task)
                .await
                .expect("the task returned")
                .expect("join task");

            assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{phase:?}: {done:?}");
        }
    }

    // a join the program refuses for want of stake returns the refusal with
    // the phase it happened in
    #[tokio::test]
    async fn refused_unstaked() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Sync)
            .next_committee_size(JOINED)
            .node(LATE, |node| node.stake = TAPE(0))
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(LATE);
        ctx.ingest.publish(IngestState::AtTip);

        let done = timeout(Duration::from_secs(10), run(ctx.clone(), EPOCH, CancellationToken::new()))
            .await
            .expect("the task returned");

        let refused = TaskDone::JoinFailed(EPOCH, EpochPhase::Sync, JoinFailure::NotStaked);
        assert_eq!(done, refused);
        assert!(!has_seat(&ctx).await, "a refused join left a seat");
    }

    // a join whose send fails returns to the planner after the one attempt,
    // and holds the task slot no longer
    #[tokio::test]
    async fn failed_send_returns() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .epoch(EPOCH)
            .phase(EpochPhase::Sync)
            .next_committee_size(JOINED)
            .build()
            .await
            .expect("build harness");
        let ctx = harness.ctx_for(LATE);
        ctx.ingest.publish(IngestState::AtTip);

        // A next epoch account the program cannot read fails every send.
        let (next_epoch, _) = tapedrive::epoch_pda(EPOCH.next());
        harness
            .rpc()
            .set_account_data(next_epoch, tapedrive::ID, &[AccountType::Node as u8])
            .expect("break the next epoch account");

        let done = timeout(Duration::from_secs(10), run(ctx.clone(), EPOCH, CancellationToken::new()))
            .await
            .expect("the task returned");

        let failed = TaskDone::JoinFailed(EPOCH, EpochPhase::Sync, JoinFailure::NotLanded);
        assert_eq!(done, failed);
        assert!(!has_seat(&ctx).await, "a failed join left a seat");
    }

    // a seat on chain with no join event in the node's state does not hold
    // the task slot: each attempt is refused as already joined, waits for
    // ingest to read past its block, and returns
    #[tokio::test]
    async fn joined_without_event_returns() {
        let (_harness, ctx) = active_epoch(LATE).await;
        submit_join_committee(&ctx).await.expect("join ahead of the task");

        for _ in 0..2 {
            let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
            let waiting = timeout(Duration::from_secs(2), &mut task).await;
            assert!(waiting.is_err(), "waiting on the event");

            pass_join(&ctx);
            ctx.ingest.publish(IngestState::AtTip);
            let failed = timeout(Duration::from_secs(10), task)
                .await
                .expect("the task returned")
                .expect("join task");

            assert_eq!(failed, TaskDone::JoinFailed(EPOCH, EpochPhase::Active, JoinFailure::NotLanded));
        }
    }

    // once the commit closes the joins a dropped join is sent no more
    #[tokio::test]
    async fn closed_no_resend() {
        let (harness, ctx) = active_epoch(LATE).await;
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");

        drop_join(&harness, &ctx).await;
        pass_join(&ctx);
        ctx.update_phase(EpochPhase::Closing).expect("phase set");

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Rejected(Action::JoinCommittee, EPOCH)), "{done:?}");
        assert!(!has_seat(&ctx).await, "a join was sent after the close");
    }

    // a send the program refuses as already joined waits like a confirmed
    // one, and the join is sent again once ingest has read past its block
    #[tokio::test]
    async fn refused_resend() {
        let (harness, ctx) = active_epoch(LATE).await;
        submit_join_committee(&ctx).await.expect("join ahead of the task");
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");

        // the refused send saw a seat the chain then dropped
        drop_join(&harness, &ctx).await;
        ctx.ingest.publish(IngestState::AtTip);
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(!has_seat(&ctx).await, "sent again with ingest short of the block");

        pass_join(&ctx);
        ctx.ingest.publish(IngestState::AtTip);
        let failed = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");
        assert_eq!(failed, TaskDone::JoinFailed(EPOCH, EpochPhase::Active, JoinFailure::NotLanded));

        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");
        assert!(has_seat(&ctx).await, "the join was sent again");

        handle_own_join(&ctx).await;

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
    }

    // a send refused as already joined waits for the join event, and the task
    // returns on it with no other send
    #[tokio::test]
    async fn joined_on_chain() {
        let (harness, ctx) = active_epoch(LATE).await;
        submit_join_committee(&ctx).await.expect("join ahead of the task");
        let mut task = tokio::spawn(run(ctx.clone(), EPOCH, CancellationToken::new()));
        assert!(timeout(Duration::from_secs(2), &mut task).await.is_err(), "waiting on the event");

        // with the seat gone a second send would land and write it again
        drop_join(&harness, &ctx).await;
        pass_join(&ctx);
        handle_own_join(&ctx).await;

        let done = timeout(Duration::from_secs(10), task)
            .await
            .expect("the task returned")
            .expect("join task");

        assert!(matches!(done, TaskDone::Done(Action::JoinCommittee, EPOCH)), "{done:?}");
        assert!(!has_seat(&ctx).await, "a second join was sent");
    }
}
