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

/// Why the program refused a join
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinRefusal {
    Suspended,
    NotStaked,
    StalePool,
}

/// The last join attempt the program refused: the epoch and phase it
/// happened in, and why
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedJoin {
    pub epoch: EpochNumber,
    pub phase: EpochPhase,
    pub reason: JoinRefusal,
}

/// Outcome of a lifecycle task completing.
///
/// Tasks loop internally with retry. They only return when:
///   - The tx landed successfully (Done)
///   - The cancel token fired (Cancelled)
///   - The tx was rejected for a reason the task cannot recover from (Rejected)
///   - The program refused the join for the node's own standing (JoinRefused)
///
/// Rejected does NOT mean the manager gives up, the manager re-evaluates
/// and may respawn the same or a different task depending on current state.
/// A refused join is remembered, and the planner sends the next attempt
/// behind the node's other work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskDone {
    Done(Action, EpochNumber),
    Cancelled(Action, EpochNumber),
    Rejected(Action, EpochNumber),
    JoinRefused(EpochNumber, EpochPhase, JoinRefusal),
}

impl TaskDone {
    pub fn action(&self) -> Action {
        match self {
            TaskDone::Done(a, _) => *a,
            TaskDone::Cancelled(a, _) => *a,
            TaskDone::Rejected(a, _) => *a,
            TaskDone::JoinRefused(..) => Action::JoinCommittee,
        }
    }

    pub fn epoch(&self) -> EpochNumber {
        match self {
            TaskDone::Done(_, e) => *e,
            TaskDone::Cancelled(_, e) => *e,
            TaskDone::Rejected(_, e) => *e,
            TaskDone::JoinRefused(e, _, _) => *e,
        }
    }
}
