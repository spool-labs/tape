// Epoch Lifecycle
//
// Pure decision function that determines which epoch action to run next.
// Not a traditional FSM, it's a single sequential progression through
// epoch phases, gated by both the on-chain phase and local completion state.
//
// The lifecycle manager (spawned alongside the StateManager) calls
// next_action() on every state change and task completion to decide
// what to do. At most one action runs at a time.
//
// ── Decision table ──────────────────────────────────────────────────
//
//   Phase     | Condition                                   | Action
//   ----------|---------------------------------------------|----------------
//   Sync      | pool not done                                | AdvancePool
//   Sync      | no join for the next epoch                   | JoinCommittee
//   Sync      | in committee, spools not ready               | WaitSpoolReady
//   Sync      | in committee, spools ready, sync not done    | SyncSpools
//   Sync      | SyncSpools done or not in committee          | None (wait)
//   Snapshot  | pool not done                                | AdvancePool
//   Snapshot  | no join for the next epoch                   | JoinCommittee
//   Snapshot  | joined                                       | None (snapshot manager)
//   Active    | pool not done                                | AdvancePool
//   Active    | no join for the next epoch                   | JoinCommittee
//   Active    | next epoch account missing                   | None (wait)
//   Active    | joined, duration elapsed, n nodes joined     | CommitEpoch
//   Active    | all done                                     | None (wait)
//   Closing   | epoch after next has no account              | PrepareNextEpoch
//   Closing   | assignment incomplete                        | None (assignment manager)
//   Closing   | assignment complete, advance not done        | AdvanceEpoch
//   Closing   | advance done                                 | None (wait)
//
// ── Phase skipping ──────────────────────────────────────────────────
//
//   If the node comes online mid-epoch:
//     - SyncSpools is skipped. The phase moved on; the on-chain program
//       would reject a late sync anyway.
//
//   If the phase jumps ahead while a task is running:
//     - The running task is responsible for deciding whether the new phase is
//       still acceptable. If it completes or rejects, the manager replans.
//
// ── Epoch reset ─────────────────────────────────────────────────────
//
//   When epoch advances, the done set is cleared and the lifecycle
//   restarts from Sync.
//
// ── Spool readiness (WaitSpoolReady) ─────────────────────────────────
//
//   Before submitting SyncSpool, the node must be ready to attest every
//   spool it owns: filling is done and no handover entry is left. This is
//   a separate lifecycle action (WaitSpoolReady) that polls the store.
//   Once done, the lifecycle advances to SyncSpools. Readiness is read
//   from the spool rows and the missing_list, with no cross-feature channel.
//
// ── No permanent failure ────────────────────────────────────────────
//
//   The lifecycle manager never gives up. If a task returns Rejected
//   or any error, the manager keeps the action eligible and will retry
//   it on the next heartbeat or state change. Successful completions
//   still replan immediately so the happy path stays fast.
//
//   This deliberately avoids a tight respawn loop when a task can
//   reject quickly against unchanged local or on-chain state. The system
//   remains resilient to outages and resumes on its own, but retries
//   are paced by the existing lifecycle interval instead of a raw
//   completion-driven spin loop.
//
// ── Failed joins and pool advances ──────────────────────────────────
//
//   The join and the pool advance go out ahead of the spool sync, so
//   neither may hold the one task slot while it fails. Each task makes
//   one attempt and returns. The manager remembers the last attempt that
//   did not land, with its epoch and its reason, and the epoch advance
//   clears it. The planner orders the work from those facts:
//
//     1. AdvancePool, first attempt, or the rerun a stale join asks for
//     2. JoinCommittee, first attempt
//     3. WaitSpoolReady, SyncSpools
//     4. a join that failed and can pass now, with AdvancePool ahead of
//        it when the join was refused as stale
//     5. CommitEpoch and the Closing work
//     6. an AdvancePool that failed, when no join waits on it
//
//   So a holder syncs its spools whatever happens to its join, and a
//   node never sends the commit that would close the joins on its own
//   pending join. A node that sat out one epoch would move its spools
//   away and back, so a failed join is sent again on the heartbeat or a
//   state change until it lands or the commit closes the joins.
//     - Stale pool: AdvancePool runs again ahead of each attempt. When
//       the pool advance ended on a terminal error nothing clears the
//       refusal, and no join goes out for the rest of the epoch.
//     - No stake: the attempt waits until the peer directory shows stake
//       for this node, which its own PoolAdvanced event brings.
//     - Suspended: no attempt this epoch, since nothing lifts it before
//       the advance.
//     - Any other send that did not land: sent again.
//
// ── Manager architecture ────────────────────────────────────────────
//
//   The lifecycle manager is a long-lived task that:
//     1. Subscribes to state_rx (epoch/phase changes from StateManager).
//     2. Maintains at most ONE active task in a JoinSet.
//     3. Selects on: state_rx.changed(), join_set.join_next(), cancel.
//     4. On state change or heartbeat: re-evaluate next_action().
//        - If current action is still correct: no-op (task continues).
//        - If action changed: cancel current task, spawn new one.
//        - If no action needed: ensure no task is running.
//     5. On task completion:
//        - Done → re-evaluate immediately so the next lifecycle step
//          can start without waiting for the heartbeat.
//        - Rejected / panic → wait for heartbeat or state change before
//          retrying, which prevents a hot loop on unchanged state.
//        - Cancelled → rely on the state-change path that caused the
//          cancellation.
//
//   Individual tasks loop internally with retry and backoff, and only
//   return on: success, cancel, or permanent rejection. The join and
//   the pool advance are the exception: one attempt each, then back to
//   the planner.
//
// ── Relationship to StateManager ────────────────────────────────────
//
//   StateManager is the reactive side (processes blocks, updates state).
//   Lifecycle manager is the proactive side (submits transactions).
//   They share the same state_rx but are independent services.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::encoding::ErasureCode;
use tape_core::system::EpochPhase;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::EpochNumber;
use tape_crypto::Address;
use tape_protocol::{Api, ProtocolState};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn, Instrument};

use crate::context::NodeContext;
use crate::core::error::NodeError;
use crate::features::lifecycle::types::{
    Action, FailedJoin, FailedPool, Failures, JoinFailure, PoolFailure, TaskDone,
};
use crate::features::lifecycle::{
    advance_epoch, advance_pool, commit_epoch, join_committee, prepare_next_epoch, sync_spools,
    wait_spool_ready,
};

const LIFECYCLE_HEARTBEAT: Duration = Duration::from_secs(1);

pub struct LifecycleManager<Db: Store, Cluster: Api, Blockchain: Rpc> {
    context: Arc<NodeContext<Db, Cluster, Blockchain>>,
    cancel: CancellationToken,
}

impl<Db: Store + 'static, Cluster: Api + 'static, Blockchain: Rpc + 'static>
    LifecycleManager<Db, Cluster, Blockchain>
{
    pub fn new(
        context: Arc<NodeContext<Db, Cluster, Blockchain>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            context,
            cancel,
        }
    }

    pub async fn run(self) -> Result<(), NodeError> {
        let mut state_rx = self.context.subscribe_state();
        let mut observed_epoch = state_rx.borrow().epoch();
        let mut done: HashSet<Action> = HashSet::new();
        let mut tasks: JoinSet<TaskDone> = JoinSet::new();

        let mut running: Option<Action> = None;
        let mut failures = Failures::default();

        loop {
            tokio::select! {
                // Shutdown signal
                _ = self.cancel.cancelled() => {
                    info!("lifecycle: shutting down, aborting tasks");

                    tasks.abort_all();
                    return Ok(());
                }

                // Task completed
                Some(completion) = tasks.join_next() => {
                    let replan_immediately = match completion {
                        Ok(result) => {
                            self.handle_task_completion(result, &mut done, &mut running, &mut failures)
                        }
                        Err(e) => {
                            if e.is_cancelled() {
                                // Abort was intentional (epoch change). The state-change path
                                // already cleared or replaced `running`, so we intentionally
                                // defer replanning to that path to avoid duplicating work.
                                debug!("lifecycle: task was aborted");
                            } else {
                                // A panic can otherwise cause an immediate respawn on unchanged
                                // state and devolve into a tight loop, so wait for the
                                // heartbeat or a fresh state update before trying again.
                                warn!(?e, "lifecycle: task panicked");
                                running = None;
                            }
                            false
                        }
                    };

                    if replan_immediately {
                        self.try_spawn_next(&mut tasks, &mut running, &mut done, failures, observed_epoch);
                    }
                }

                // State changed ("replan" signal)
                changed = state_rx.changed() => {
                    if changed.is_err() {
                        warn!("lifecycle: state channel closed");

                        tasks.abort_all();
                        return Ok(());
                    }

                    let state = state_rx.borrow().clone();

                    if state.epoch() != observed_epoch {
                        info!(
                            old_epoch = observed_epoch.0,
                            new_epoch = state.epoch().0,
                            "lifecycle: epoch advanced, resetting"
                        );

                        done.clear();
                        tasks.abort_all();
                        running = None;
                        failures = Failures::default();

                        observed_epoch = state.epoch();
                    }

                    self.try_spawn_next(&mut tasks, &mut running, &mut done, failures, observed_epoch);
                }

                // Periodic heartbeat
                _ = tokio::time::sleep(LIFECYCLE_HEARTBEAT) => {
                    self.try_spawn_next(&mut tasks, &mut running, &mut done, failures, observed_epoch);
                }
            }
        }
    }

    /// Try to spawn the next pending action, but only if nothing is currently running.
    fn try_spawn_next(
        &self,
        tasks: &mut JoinSet<TaskDone>,
        running: &mut Option<Action>,
        done: &mut HashSet<Action>,
        failures: Failures,
        epoch: EpochNumber,
    ) {

        // If something is already running -> skip
        if running.is_some() {
            return;
        }

        // Block ingestor must be caught up to the finalized dispatch edge
        // before we plan any protocol-changing transaction.
        if !self.context.is_at_tip() {
            debug!(epoch = epoch.0, "lifecycle: skipping spawn (ingest not at tip)");
            return;
        }

        let state = self.context.state();
        let node = self.context.node_address();
        let now = self.context.chain_now();
        let profile = self.context.params().profile;
        let stake = self.context.peer_manager.get(node).map(|peer| peer.stake);

        let Some(action) = next_action(&state, node, done, failures, stake, now, profile) else {
            return;
        };

        info!(?action, epoch = epoch.0, "lifecycle: spawning task");

        let ctx = self.context.clone();
        let token = self.cancel.child_token();

        tasks.spawn(
            async move {
                match action {
                    Action::WaitSpoolReady => wait_spool_ready::run(ctx, epoch, token).await,
                    Action::SyncSpools => sync_spools::run(ctx, epoch, token).await,
                    Action::AdvancePool => advance_pool::run(ctx, epoch, token).await,
                    Action::PrepareNextEpoch => prepare_next_epoch::run(ctx, epoch, token).await,
                    Action::JoinCommittee => join_committee::run(ctx, epoch, token).await,
                    Action::CommitEpoch => commit_epoch::run(ctx, epoch, token).await,
                    Action::AdvanceEpoch => advance_epoch::run(ctx, epoch, token).await,
                }
            }
            .in_current_span(),
        );

        *running = Some(action);
    }

    fn handle_task_completion(
        &self,
        result: TaskDone,
        done: &mut HashSet<Action>,
        running: &mut Option<Action>,
        failures: &mut Failures,
    ) -> bool {
        let replan_immediately = matches!(result, TaskDone::Done(..));
        let action = result.action();

        // Clear running only if it matches the completed action (defensive)
        if running.as_ref() == Some(&action) {
            *running = None;
        }

        match result {
            TaskDone::Done(action, epoch) => {
                info!(?action, epoch = epoch.0, "lifecycle: task completed");

                done.insert(action);

                // A pool advance that landed leaves no failure behind it.
                if action == Action::AdvancePool {
                    failures.pool = None;
                }
            }
            TaskDone::Rejected(action, epoch) => {
                debug!(?action, epoch = epoch.0, "lifecycle: task rejected");

                // Keep the action eligible, but let the heartbeat/state-change path pace retries.
                // This avoids immediately respawning a task that just rejected against unchanged
                // prerequisites.
            }
            TaskDone::Cancelled(action, epoch) => {
                debug!(?action, epoch = epoch.0, "lifecycle: task cancelled");
            }
            TaskDone::JoinFailed(epoch, phase, reason) => {
                // Only the pool advance clears a stale refusal, so it runs
                // again ahead of the next attempt. A pool advance that ended
                // on a terminal error stays done, since no rerun changes it.
                let is_pool_stuck = match failures.pool {
                    Some(failed) => failed.epoch == epoch && failed.reason == PoolFailure::Terminal,
                    None => false,
                };
                if reason == JoinFailure::StalePool && !is_pool_stuck {
                    done.remove(&Action::AdvancePool);
                }

                // The next attempt waits for the heartbeat or a state change,
                // as a rejected task's does, and is logged when it differs.
                let latest = FailedJoin { epoch, phase, reason };
                if failures.join == Some(latest) {
                    debug!(epoch = epoch.0, ?phase, ?reason, "lifecycle: join failed again");
                } else {
                    warn!(epoch = epoch.0, ?phase, ?reason, "lifecycle: join failed");
                }
                failures.join = Some(latest);
            }
            TaskDone::PoolFailed(epoch, reason) => {
                // A terminal error leaves nothing to send again this epoch,
                // so the pool advance counts as done.
                if reason == PoolFailure::Terminal {
                    done.insert(Action::AdvancePool);
                }

                let latest = FailedPool { epoch, reason };
                if failures.pool == Some(latest) {
                    debug!(epoch = epoch.0, ?reason, "lifecycle: pool advance failed again");
                } else {
                    warn!(epoch = epoch.0, ?reason, "lifecycle: pool advance failed");
                }
                failures.pool = Some(latest);
            }
        }

        replan_immediately
    }
}

/// Determine the next epoch action based on current state.
///
/// The now argument is chain unix seconds, used to gate CommitEpoch on the
/// elapsed epoch duration. `failures` holds the last join and the last pool
/// advance that did not land, and `stake` is the node's own stake as the peer
/// directory has it. Returns None if no action is needed (waiting for a phase
/// change, the commit window, or the next epoch).
pub fn next_action(
    state: &ProtocolState,
    node: Address,
    done: &HashSet<Action>,
    failures: Failures,
    stake: Option<Coin<TAPE>>,
    now: i64,
    profile: ErasureCode,
) -> Option<Action> {

    let in_current = state.find_holder(node).is_some();
    let in_next = state.next_joined.get(node).is_some();

    let phase = state.phase();

    // A failure from another epoch says nothing about this one.
    let failed_join = match failures.join {
        Some(failed) if failed.epoch == state.epoch() => Some(failed),
        Some(_) | None => None,
    };
    let failed_pool = match failures.pool {
        Some(failed) if failed.epoch == state.epoch() => Some(failed),
        Some(_) | None => None,
    };

    // AdvancePool goes first: the program wants it from a node seated in
    // the current epoch before that node joins. That holds for its first
    // attempt and for the rerun a stale join asks for. An attempt that
    // failed goes behind the other work, further down.
    let is_pool_due = !done.contains(&Action::AdvancePool)
        && phase_allows_advance_pool(phase);
    if is_pool_due && failed_pool.is_none() {
        return Some(Action::AdvancePool);
    }

    // JoinCommittee: a join is the node's seat for the next epoch and its
    // vote on the settings. The program takes a join from Sync until the
    // commit, and the commit can land in the first Active block, so the join
    // goes out as early as the phase allows. It follows AdvancePool, which
    // the program wants from a node seated in the current epoch, and comes
    // ahead of the wait for spools, which can last all of Sync. The program
    // refuses a second join, so a node with a join on record sends no other.
    let is_join_open = matches!(
        phase,
        EpochPhase::Sync | EpochPhase::Snapshot | EpochPhase::Active
    );
    let is_join_due = is_join_open
        && next_epoch_setup_ready(state)
        && !in_next
        && !done.contains(&Action::JoinCommittee);

    if is_join_due && failed_join.is_none() {
        return Some(Action::JoinCommittee);
    }

    // The spool sync is this epoch's own work, and nothing that failed once
    // goes ahead of it.
    let due = next_phase_action(state, in_current, done, now, profile);
    if phase == EpochPhase::Sync && due.is_some() {
        return due;
    }

    // A join that failed is sent again for as long as the program takes
    // joins, since a node that sits one epoch out moves its spools away and
    // back again. It goes ahead of the commit: a node that sent the commit
    // first would close the joins on its own join.
    let retry = match failed_join {
        Some(failed) if is_join_due => retry_join(failed.reason, stake, is_pool_due, failed_pool),
        Some(_) | None => None,
    };
    if retry.is_some() {
        return retry;
    }

    if due.is_some() {
        return due;
    }

    // A pool advance that failed, with no join waiting on it, is sent again
    // when nothing else is due.
    if is_pool_due {
        return Some(Action::AdvancePool);
    }

    None
}

/// Pick the work the current phase has due, apart from the pool advance and the join
fn next_phase_action(
    state: &ProtocolState,
    in_current: bool,
    done: &HashSet<Action>,
    now: i64,
    profile: ErasureCode,
) -> Option<Action> {

    // Global phase, not just our local state. The gates progress via 2/3 majority. We may still
    // want to run some of these actions even if the phase has advanced.
    match state.phase() {

        // We only need to attest SyncSpool during Sync. Once we move past Sync, it's too
        // late to sync and the program would reject it anyway, so we skip it.
        EpochPhase::Sync => {

            // Wait for our spools to be ready before attesting SyncSpool.
            if in_current && !done.contains(&Action::WaitSpoolReady) {
                return Some(Action::WaitSpoolReady);
            }

            // Once spools are ready, submit SyncSpool for each assigned spool.
            if in_current && !done.contains(&Action::SyncSpools) {
                return Some(Action::SyncSpools);
            }

            None
        }

        EpochPhase::Snapshot => {
            // SnapshotManager owns proposal, voting, and finalization.
            None
        }

        EpochPhase::Active => {
            if !next_epoch_setup_ready(state) {
                return None;
            }

            // CommitEpoch: captures the next-epoch nonce and enters Closing.
            // Sent as soon as the program accepts it: the epoch's duration has
            // elapsed and n nodes joined the next epoch. Until both hold every
            // submit is refused, so no task is spawned; the 1s heartbeat
            // re-evaluates cheaply. The commit closes the joins, and a node
            // that has yet to join holds no spools in the next epoch.
            if !done.contains(&Action::CommitEpoch)
                && commit_window_open(state, now)
                && state.next_joined.len() >= usize::from(profile.n())
            {
                return Some(Action::CommitEpoch);
            }

            None
        }

        EpochPhase::Unknown
        | EpochPhase::Completed => None,

        EpochPhase::Closing => {
            if !done.contains(&Action::PrepareNextEpoch) {
                return Some(Action::PrepareNextEpoch);
            }

            if assignment_ready(state) && !done.contains(&Action::AdvanceEpoch) {
                return Some(Action::AdvanceEpoch);
            }

            None
        }
    }
}

/// Chain instant (unix seconds) at which the active epoch's CommitEpoch is
/// accepted on chain; before it the program rejects the tx as too soon. Reads
/// the per-epoch stamped duration, so it is recomputed per epoch, never cached.
pub fn commit_at(state: &ProtocolState) -> i64 {
    let epoch = &state.current.epoch;
    epoch
        .start_time
        .saturating_add(epoch.preferences.epoch_duration.0 as i64)
}

/// Pick the action that moves a failed join forward, or nothing when no
/// attempt can pass now
///
/// `stake` is the node's own stake as the peer directory has it, and
/// `is_pool_due` says the pool advance has yet to land this epoch.
fn retry_join(
    reason: JoinFailure,
    stake: Option<Coin<TAPE>>,
    is_pool_due: bool,
    failed_pool: Option<FailedPool>,
) -> Option<Action> {
    match reason {
        // A suspended node is barred through the next epoch, and nothing
        // lifts that before the advance. Every other failure can clear
        // while the join window is open.
        JoinFailure::Suspended => None,

        // A pool's stake changes only when the pool advances, and the node's
        // own PoolAdvanced event updates its entry in the directory. While
        // the directory shows no stake, another join would be refused too.
        // With no entry the stake is unknown, and the join is sent.
        JoinFailure::NotStaked if stake == Some(TAPE(0)) => None,
        JoinFailure::NotStaked => Some(Action::JoinCommittee),

        // Only the pool advance clears a stale refusal. One that ended on a
        // terminal error cannot land this epoch, so no later join can pass
        // and none is sent. Otherwise the pool advance goes first.
        JoinFailure::StalePool => {
            let is_pool_stuck = match failed_pool {
                Some(failed) => failed.reason == PoolFailure::Terminal,
                None => false,
            };
            if is_pool_stuck {
                return None;
            }
            if is_pool_due {
                return Some(Action::AdvancePool);
            }
            Some(Action::JoinCommittee)
        }

        JoinFailure::NotLanded => Some(Action::JoinCommittee),
    }
}

/// True once the active epoch's committed duration has elapsed against `now`.
fn commit_window_open(state: &ProtocolState, now: i64) -> bool {
    now >= commit_at(state)
}

fn assignment_ready(state: &ProtocolState) -> bool {
    let Some(next_epoch) = state.next_epoch.as_ref() else {
        return false;
    };

    next_epoch.has_assignment_hash() && next_epoch.total_groups == state.system.target_group_count
}

fn next_epoch_setup_ready(state: &ProtocolState) -> bool {
    let next = state.epoch().next();
    state
        .next_epoch
        .as_ref()
        .is_some_and(|epoch| epoch.id == next)
}

// The pool advance reads the previous epoch's seat and the rewards pool,
// both final once the epoch has advanced, so it runs from Sync on.
fn phase_allows_advance_pool(phase: EpochPhase) -> bool {
    match phase {
        EpochPhase::Sync => true,
        EpochPhase::Snapshot => true,
        EpochPhase::Active => true,
        _ => false,
    }
}


#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group, System};
    use tape_core::encoding::{ErasureCode, RSParams};
    use tape_core::spooler::GroupIndex;
    use tape_core::system::{EpochPhase, NodePreferences};
    use tape_core::types::coin::{Coin, TAPE};
    use tape_core::types::{EpochDuration, EpochNumber};
    use tape_crypto::{Address, Hash};
    use tape_protocol::{EpochBundle, Joined, ProtocolState};

    use tokio_util::sync::CancellationToken;

    use super::{commit_at, next_action, LifecycleManager};
    use crate::features::lifecycle::types::{
        Action, FailedJoin, FailedPool, Failures, JoinFailure, PoolFailure, TaskDone,
    };
    use crate::harness::NodeHarness;

    // A wall-clock instant well past any zeroed epoch's commit window.
    const NOW: i64 = 1_000_000_000;

    // A 3 of 4 network, where four joins open the commit.
    const PROFILE: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
    const GROUP_SIZE: usize = 4;

    fn join(state: &ProtocolState, node: Address) {
        let joined = Joined {
            node,
            stake: TAPE(100),
            preferences: NodePreferences::zeroed(),
        };
        state.apply_join(state.epoch().next(), joined);
    }

    fn join_others(state: &ProtocolState, count: usize) {
        for _ in 0..count {
            join(state, Address::new_unique());
        }
    }

    fn state_with_phase(phase: EpochPhase) -> ProtocolState {
        let mut state = ProtocolState::default();
        state.current.epoch.state.phase = phase as u64;
        state
    }

    fn state_with_previous_spool(node: Address, phase: EpochPhase) -> ProtocolState {
        let mut state = state_with_phase(phase);
        let prev = EpochNumber(1);
        let curr = EpochNumber(2);
        let group_id = GroupIndex(0);
        let mut group = Group {
            id: group_id,
            epoch: prev,
            ..Group::zeroed()
        };
        group.spools[0].node = node;

        state.current.epoch.id = curr;
        state.previous = Some(EpochBundle::new(
            Epoch {
                id: prev,
                ..Epoch::zeroed()
            },
            vec![group],
        ));
        state
    }

    fn state_with_next_assignment(
        phase: EpochPhase,
        assignment_hash: Hash,
        total_groups: u64,
        target_group_count: u64,
    ) -> ProtocolState {
        let mut state = state_with_phase(phase);
        state.system.target_group_count = target_group_count;
        state.next_epoch = Some(Epoch {
            id: EpochNumber(2),
            assignment_hash,
            total_groups,
            ..Epoch::zeroed()
        });
        state
    }

    #[test]
    fn snapshot_advances_pool() {
        let node = Address::new_unique();
        let state = state_with_previous_spool(node, EpochPhase::Snapshot);
        let done = HashSet::new();

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, Some(Action::AdvancePool));
    }

    #[test]
    fn snapshot_waits_after_pool_done() {
        let node = Address::new_unique();
        let state = state_with_previous_spool(node, EpochPhase::Snapshot);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, None);
    }

    // Active phase waits when next-epoch setup is missing.
    #[test]
    fn active_waits_for_setup() {
        let node = Address::new_unique();
        let state = state_with_phase(EpochPhase::Active);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, None);
    }

    // a node with a join on record plans no second join
    #[test]
    fn joined_skips_join() {
        let node = Address::new_unique();
        let mut state = state_with_phase(EpochPhase::Active);
        state.next_epoch = Some(Epoch {
            id: state.epoch().next(),
            ..Epoch::zeroed()
        });
        join(&state, node);
        join_others(&state, GROUP_SIZE - 1);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, Some(Action::CommitEpoch));
    }

    // Closing phase waits when the assignment hash is missing.
    #[test]
    fn closing_waits_for_hash() {
        let node = Address::new_unique();
        let state = state_with_next_assignment(EpochPhase::Closing, Hash::zeroed(), 8, 8);
        let mut done = HashSet::new();
        done.insert(Action::PrepareNextEpoch);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, None);
    }

    // Closing phase waits while assignment groups are incomplete.
    #[test]
    fn closing_waits_for_groups() {
        let node = Address::new_unique();
        let state = state_with_next_assignment(EpochPhase::Closing, Hash::from([7; 32]), 7, 8);
        let mut done = HashSet::new();
        done.insert(Action::PrepareNextEpoch);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, None);
    }

    // Closing phase advances once the assignment is complete.
    #[test]
    fn closing_advances_complete() {
        let node = Address::new_unique();
        let state = state_with_next_assignment(EpochPhase::Closing, Hash::from([7; 32]), 8, 8);
        let mut done = HashSet::new();
        done.insert(Action::PrepareNextEpoch);

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, Some(Action::AdvanceEpoch));
    }

    // Closing phase prepares the next epoch before advancing.
    #[test]
    fn closing_prepares_next_epoch() {
        let node = Address::new_unique();
        let state = state_with_next_assignment(EpochPhase::Closing, Hash::from([7; 32]), 8, 8);
        let done = HashSet::new();

        let action = next_action(&state, node, &done, NONE, None, NOW, PROFILE);

        assert_eq!(action, Some(Action::PrepareNextEpoch));
    }

    // An Active-phase state with the next epoch's account in place, a cap of
    // 20 on its active set, and `others` nodes joined to it.
    fn active_state(start_time: i64, duration: u64, others: usize) -> ProtocolState {
        let system = System { committee_size: 20, ..System::zeroed() };
        let mut state = ProtocolState::new(system, EpochBundle::default());
        state.current.epoch.state.phase = EpochPhase::Active as u64;
        state.current.epoch.start_time = start_time;
        state.current.epoch.preferences.epoch_duration = EpochDuration(duration);
        state.next_epoch = Some(Epoch {
            id: state.epoch().next(),
            ..Epoch::zeroed()
        });
        join_others(&state, others);
        state
    }

    // An active state where the local node and enough others have joined, so
    // the only remaining action is CommitEpoch.
    fn commit_ready_state(node: Address, start_time: i64, duration: u64) -> ProtocolState {
        let state = active_state(start_time, duration, GROUP_SIZE - 1);
        join(&state, node);
        state
    }

    // CommitEpoch is withheld until the stamped epoch duration has elapsed.
    #[test]
    fn commit_gated_before_window() {
        let node = Address::new_unique();
        let state = commit_ready_state(node, 500, 100);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        assert_eq!(commit_at(&state), 600);
        assert_eq!(next_action(&state, node, &done, NONE, None, 599, PROFILE), None);
    }

    // CommitEpoch is planned the moment the window opens with n joins on
    // record, with room left under the cap for nodes that have yet to join.
    #[test]
    fn commit_no_hold() {
        let node = Address::new_unique();
        let state = commit_ready_state(node, 500, 100);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        assert!((state.next_joined.len() as u64) < state.next_joined.cap());
        assert_eq!(
            next_action(&state, node, &done, NONE, None, 600, PROFILE),
            Some(Action::CommitEpoch)
        );
    }

    // Under n joins the program refuses the commit, so it waits for the n-th
    // join, and no stretch of time stands in for that join.
    #[test]
    fn commit_waits_for_joins() {
        let node = Address::new_unique();
        let state = active_state(500, 100, GROUP_SIZE - 2);
        join(&state, node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        assert_eq!(next_action(&state, node, &done, NONE, None, 600, PROFILE), None);
        assert_eq!(next_action(&state, node, &done, NONE, None, NOW, PROFILE), None);

        join_others(&state, 1);
        assert_eq!(
            next_action(&state, node, &done, NONE, None, 600, PROFILE),
            Some(Action::CommitEpoch)
        );
    }

    // JoinCommittee is planned as soon as the next epoch is set up, in every
    // phase before the commit and at any point in the epoch, for a node the
    // others joined ahead of.
    #[test]
    fn join_planned_once_setup_ready() {
        let node = Address::new_unique();
        let mut state = active_state(500, 100, GROUP_SIZE);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            state.current.epoch.state.phase = phase as u64;
            for now in [500, 540, 580, 599, 600] {
                assert_eq!(
                    next_action(&state, node, &done, NONE, None, now, PROFILE),
                    Some(Action::JoinCommittee),
                    "{phase:?}, epoch start 500, now {now}"
                );
            }
        }

        state.current.epoch.state.phase = EpochPhase::Closing as u64;
        done.insert(Action::PrepareNextEpoch);
        assert_eq!(next_action(&state, node, &done, NONE, None, 600, PROFILE), None);
    }

    // A Sync-phase state where `node` holds a spool and the next epoch's
    // account is in place.
    fn sync_state(node: Address) -> ProtocolState {
        let epoch = EpochNumber(2);
        let mut group = Group {
            id: GroupIndex(0),
            epoch,
            ..Group::zeroed()
        };
        group.spools[0].node = node;
        let current = Epoch {
            id: epoch,
            total_groups: 1,
            ..Epoch::zeroed()
        };
        let system = System { committee_size: 20, ..System::zeroed() };
        let mut state = ProtocolState::new(system, EpochBundle::new(current, vec![group]));
        state.current.epoch.state.phase = EpochPhase::Sync as u64;
        state.next_epoch = Some(Epoch {
            id: epoch.next(),
            ..Epoch::zeroed()
        });
        state
    }

    // a holder in Sync with its pool advanced joins ahead of the wait for its
    // spools, and goes on to the wait once its join is on record
    #[test]
    fn sync_joins_before_spools() {
        let node = Address::new_unique();
        let state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);

        assert_eq!(
            next_action(&state, node, &done, NONE, None, NOW, PROFILE),
            Some(Action::JoinCommittee)
        );

        join(&state, node);
        assert_eq!(
            next_action(&state, node, &done, NONE, None, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
    }

    // a node in Sync whose pool is still to advance advances it ahead of its
    // join, since the program refuses a join from a stale node
    #[test]
    fn sync_advances_pool_first() {
        let node = Address::new_unique();
        let state = sync_state(node);
        let mut done = HashSet::new();

        assert_eq!(
            next_action(&state, node, &done, NONE, None, NOW, PROFILE),
            Some(Action::AdvancePool)
        );

        done.insert(Action::AdvancePool);
        assert_eq!(
            next_action(&state, node, &done, NONE, None, NOW, PROFILE),
            Some(Action::JoinCommittee)
        );
    }

    const STAKED: Option<Coin<TAPE>> = Some(TAPE(100));
    const UNSTAKED: Option<Coin<TAPE>> = Some(TAPE(0));

    const NONE: Failures = Failures { join: None, pool: None };

    /// A join that failed for `reason` in the state's epoch and phase
    fn failed_join(state: &ProtocolState, reason: JoinFailure) -> Failures {
        let join = FailedJoin {
            epoch: state.epoch(),
            phase: state.phase(),
            reason,
        };
        Failures { join: Some(join), pool: None }
    }

    /// A pool advance that failed for `reason` in the state's epoch
    fn failed_pool(state: &ProtocolState, reason: PoolFailure) -> Option<FailedPool> {
        Some(FailedPool { epoch: state.epoch(), reason })
    }

    // a node refused for want of stake in Sync syncs its spools first and
    // sends no join while the directory shows no stake. Once it shows stake
    // the join goes out in the same phase, and in Snapshot and Active alike
    #[test]
    fn unstaked_join_retries() {
        let node = Address::new_unique();
        let mut state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let refused = failed_join(&state, JoinFailure::NotStaked);

        for stake in [UNSTAKED, STAKED] {
            assert_eq!(
                next_action(&state, node, &done, refused, stake, NOW, PROFILE),
                Some(Action::WaitSpoolReady)
            );
        }
        done.insert(Action::WaitSpoolReady);
        for stake in [UNSTAKED, STAKED] {
            assert_eq!(
                next_action(&state, node, &done, refused, stake, NOW, PROFILE),
                Some(Action::SyncSpools)
            );
        }
        done.insert(Action::SyncSpools);

        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            state.current.epoch.state.phase = phase as u64;
            assert_eq!(
                next_action(&state, node, &done, refused, UNSTAKED, NOW, PROFILE),
                None,
                "{phase:?}"
            );
            assert_eq!(
                next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
                Some(Action::JoinCommittee),
                "{phase:?}"
            );
            // With no entry in the directory the stake is unknown.
            assert_eq!(
                next_action(&state, node, &done, refused, None, NOW, PROFILE),
                Some(Action::JoinCommittee),
                "{phase:?}"
            );
        }
    }

    // a suspended node syncs its spools and sends no other join this epoch
    #[test]
    fn suspended_join_waits_for_epoch() {
        let node = Address::new_unique();
        let mut state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let refused = failed_join(&state, JoinFailure::Suspended);

        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
        done.insert(Action::WaitSpoolReady);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::SyncSpools)
        );
        done.insert(Action::SyncSpools);

        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            state.current.epoch.state.phase = phase as u64;
            assert_eq!(
                next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
                None,
                "{phase:?}"
            );
        }
    }

    // a node refused as stale whose pool advance has landed sends its join
    // ahead of the commit in Active, so its own commit never closes the joins
    // on it
    #[test]
    fn stale_join_before_commit() {
        let node = Address::new_unique();
        let state = active_state(500, 100, GROUP_SIZE);
        let mut done = HashSet::new();
        let refused = failed_join(&state, JoinFailure::StalePool);

        // The commit is due, and the pool advance the join waits on goes first.
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, 600, PROFILE),
            Some(Action::AdvancePool)
        );
        done.insert(Action::AdvancePool);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, 600, PROFILE),
            Some(Action::JoinCommittee)
        );

        join(&state, node);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, 600, PROFILE),
            Some(Action::CommitEpoch)
        );
    }

    // a node with no join pending sends the commit when it is due: one that
    // never failed, one that is suspended, and one the directory shows as
    // unstaked
    #[test]
    fn commit_with_nothing_pending() {
        let node = Address::new_unique();
        let state = active_state(500, 100, GROUP_SIZE);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let suspended = failed_join(&state, JoinFailure::Suspended);
        let unstaked = failed_join(&state, JoinFailure::NotStaked);

        assert_eq!(
            next_action(&state, node, &done, suspended, STAKED, 600, PROFILE),
            Some(Action::CommitEpoch)
        );
        assert_eq!(
            next_action(&state, node, &done, unstaked, UNSTAKED, 600, PROFILE),
            Some(Action::CommitEpoch)
        );

        join(&state, node);
        assert_eq!(
            next_action(&state, node, &done, NONE, STAKED, 600, PROFILE),
            Some(Action::CommitEpoch)
        );
    }

    // a join whose send did not land goes behind the spool sync and is sent
    // again once the sync is done, in Sync and in the later phases
    #[test]
    fn failed_join_behind_sync() {
        let node = Address::new_unique();
        let mut state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let failed = failed_join(&state, JoinFailure::NotLanded);

        assert_eq!(
            next_action(&state, node, &done, failed, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
        done.insert(Action::WaitSpoolReady);
        assert_eq!(
            next_action(&state, node, &done, failed, STAKED, NOW, PROFILE),
            Some(Action::SyncSpools)
        );
        done.insert(Action::SyncSpools);

        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            state.current.epoch.state.phase = phase as u64;
            assert_eq!(
                next_action(&state, node, &done, failed, STAKED, NOW, PROFILE),
                Some(Action::JoinCommittee),
                "{phase:?}"
            );
        }
    }

    // a pool advance whose send did not land goes behind the first join and
    // the spool sync, and is sent again when nothing else is due
    #[test]
    fn failed_pool_behind_sync() {
        let node = Address::new_unique();
        let state = sync_state(node);
        let mut done = HashSet::new();
        let mut failures = NONE;
        failures.pool = failed_pool(&state, PoolFailure::NotLanded);

        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::JoinCommittee)
        );
        join(&state, node);
        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
        done.insert(Action::WaitSpoolReady);
        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::SyncSpools)
        );
        done.insert(Action::SyncSpools);
        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::AdvancePool)
        );
    }

    // a stale refusal after a pool advance that ended on a terminal error
    // sends no further join this epoch, and the node still syncs and commits
    #[test]
    fn terminal_pool_ends_join() {
        let node = Address::new_unique();
        let mut state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let mut failures = failed_join(&state, JoinFailure::StalePool);
        failures.pool = failed_pool(&state, PoolFailure::Terminal);

        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
        done.insert(Action::WaitSpoolReady);
        done.insert(Action::SyncSpools);

        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            state.current.epoch.state.phase = phase as u64;
            assert_eq!(
                next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
                None,
                "{phase:?}"
            );
        }

        join_others(&state, GROUP_SIZE);
        assert_eq!(
            next_action(&state, node, &done, failures, STAKED, NOW, PROFILE),
            Some(Action::CommitEpoch)
        );
    }

    // a join refused as stale follows the pool advance in the same phase,
    // behind the spools, with no wait for a phase change
    #[test]
    fn stale_join_follows_advance() {
        let node = Address::new_unique();
        let state = sync_state(node);
        let mut done = HashSet::new();
        let refused = failed_join(&state, JoinFailure::StalePool);

        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::AdvancePool)
        );
        done.insert(Action::AdvancePool);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );
        done.insert(Action::WaitSpoolReady);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::SyncSpools)
        );
        done.insert(Action::SyncSpools);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::JoinCommittee)
        );
    }

    // a refusal stays with its epoch: in the next epoch the join goes out
    // ahead of the spools again
    #[test]
    fn refusal_ends_with_epoch() {
        let node = Address::new_unique();
        let mut state = sync_state(node);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let refused = failed_join(&state, JoinFailure::Suspended);
        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::WaitSpoolReady)
        );

        let entered = state.epoch().next();
        state.current.epoch.id = entered;
        state.next_epoch = Some(Epoch {
            id: entered.next(),
            ..Epoch::zeroed()
        });

        assert_eq!(
            next_action(&state, node, &done, refused, STAKED, NOW, PROFILE),
            Some(Action::JoinCommittee)
        );
    }

    // the manager remembers a failed join and a failed pool advance, and
    // leaves the next attempt of each to the heartbeat. A stale join sends
    // the pool advance round again, unless it ended on a terminal error
    #[tokio::test]
    async fn remembers_failures() {
        let harness = NodeHarness::builder()
            .nodes(25)
            .build()
            .await
            .expect("build harness");
        let manager = LifecycleManager::new(harness.ctx_for(0), CancellationToken::new());
        let epoch = EpochNumber(2);
        let mut done = HashSet::new();
        done.insert(Action::AdvancePool);
        let mut running = Some(Action::JoinCommittee);
        let mut failures = NONE;

        let suspended = TaskDone::JoinFailed(epoch, EpochPhase::Sync, JoinFailure::Suspended);
        let replan = manager.handle_task_completion(suspended, &mut done, &mut running, &mut failures);
        let remembered = failures.join.expect("a remembered join");
        assert!(!replan);
        assert_eq!(running, None);
        assert_eq!(remembered.epoch, epoch);
        assert_eq!(remembered.phase, EpochPhase::Sync);
        assert_eq!(remembered.reason, JoinFailure::Suspended);
        assert!(done.contains(&Action::AdvancePool));

        let stale = TaskDone::JoinFailed(epoch, EpochPhase::Snapshot, JoinFailure::StalePool);
        for _ in 0..2 {
            manager.handle_task_completion(stale, &mut done, &mut running, &mut failures);
            let remembered = failures.join.expect("a remembered join");
            assert_eq!(remembered.phase, EpochPhase::Snapshot);
            assert_eq!(remembered.reason, JoinFailure::StalePool);
            assert!(!done.contains(&Action::AdvancePool));
            done.insert(Action::AdvancePool);
        }

        // A pool advance that did not land stays due.
        done.remove(&Action::AdvancePool);
        let unlanded = TaskDone::PoolFailed(epoch, PoolFailure::NotLanded);
        let replan = manager.handle_task_completion(unlanded, &mut done, &mut running, &mut failures);
        assert!(!replan);
        assert_eq!(failures.pool, Some(FailedPool { epoch, reason: PoolFailure::NotLanded }));
        assert!(!done.contains(&Action::AdvancePool));

        // One that landed leaves no failure behind.
        let landed = TaskDone::Done(Action::AdvancePool, epoch);
        manager.handle_task_completion(landed, &mut done, &mut running, &mut failures);
        assert_eq!(failures.pool, None);
        assert!(done.contains(&Action::AdvancePool));

        // One that ended on a terminal error counts as done, and a stale
        // join after it sends no rerun.
        done.remove(&Action::AdvancePool);
        let terminal = TaskDone::PoolFailed(epoch, PoolFailure::Terminal);
        manager.handle_task_completion(terminal, &mut done, &mut running, &mut failures);
        assert_eq!(failures.pool, Some(FailedPool { epoch, reason: PoolFailure::Terminal }));
        assert!(done.contains(&Action::AdvancePool));
        manager.handle_task_completion(stale, &mut done, &mut running, &mut failures);
        assert!(done.contains(&Action::AdvancePool));
    }
}
