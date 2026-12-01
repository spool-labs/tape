use tape_core::system::EpochPhase;
use tape_core::types::EpochNumber;

/// Actions the lifecycle manager can run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Action {
    WaitSpoolReady,
    SyncSpools,
    AdvancePool,
    PrepareNextEpoch,
    JoinCommittee,
    CommitEpoch,
    AdvanceEpoch,
}

/// Why a join attempt did not land
///
/// The first three are the program refusing the join for the node's own
/// standing. `NotLanded` is every other send that left no join behind: a
/// transport or execution error, or a seat the RPC reported whose join event
/// never reached ingest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinFailure {
    Suspended,
    NotStaked,
    StalePool,
    NotLanded,
}

/// Why a pool advance attempt did not land
///
/// `Terminal` is a program error no later attempt this epoch can clear.
/// `NotLanded` is every other send that did not advance the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolFailure {
    Terminal,
    NotLanded,
}

/// The last join attempt that did not land: the epoch and phase it happened
/// in, and why
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailedJoin {
    pub epoch: EpochNumber,
    pub phase: EpochPhase,
    pub reason: JoinFailure,
}

/// The last pool advance attempt that did not land: its epoch, and why
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailedPool {
    pub epoch: EpochNumber,
    pub reason: PoolFailure,
}

/// How the last attempt of the join and of the pool advance ended, for each
/// one that did not land
///
/// The manager records these as tasks return, and the planner decides from
/// them when each is tried again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Failures {
    pub join: Option<FailedJoin>,
    pub pool: Option<FailedPool>,
}

/// Outcome of a lifecycle task completing.
///
/// A task returns when:
///   - The tx landed successfully (Done)
///   - The cancel token fired (Cancelled)
///   - The task had nothing it could send: wrong epoch, a closed window, or
///     ingest behind the tip (Rejected)
///   - A join or a pool advance went out and did not land (JoinFailed,
///     PoolFailed). Each makes one attempt and returns, so neither holds the
///     manager's one task slot while it keeps failing
///
/// The other tasks loop internally with retry.
///
/// Rejected does NOT mean the manager gives up, the manager re-evaluates
/// and may respawn the same or a different task depending on current state.
/// A failed join or pool advance is remembered, and the planner sends the
/// next attempt behind the node's other work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskDone {
    Done(Action, EpochNumber),
    Cancelled(Action, EpochNumber),
    Rejected(Action, EpochNumber),
    JoinFailed(EpochNumber, EpochPhase, JoinFailure),
    PoolFailed(EpochNumber, PoolFailure),
}

impl TaskDone {
    pub fn action(&self) -> Action {
        match self {
            TaskDone::Done(a, _) => *a,
            TaskDone::Cancelled(a, _) => *a,
            TaskDone::Rejected(a, _) => *a,
            TaskDone::JoinFailed(..) => Action::JoinCommittee,
            TaskDone::PoolFailed(..) => Action::AdvancePool,
        }
    }

    pub fn epoch(&self) -> EpochNumber {
        match self {
            TaskDone::Done(_, e) => *e,
            TaskDone::Cancelled(_, e) => *e,
            TaskDone::Rejected(_, e) => *e,
            TaskDone::JoinFailed(e, _, _) => *e,
            TaskDone::PoolFailed(e, _) => *e,
        }
    }
}
