//! Where one forwarded request stands as it moves down the list of upstreams

use std::time::{Duration, Instant};

use tracing::warn;

use crate::upstream::member::Member;
use crate::upstream::pool::{RpcEnvelope, UpstreamError, Wait};
use crate::upstream::route::Route;

/// What the list offers a request next
pub enum Pick {
    /// The upstream at this index
    Member(usize),
    /// Every upstream left this round cools off longer than the request waits
    CoolingOff,
    /// Every enabled upstream failed this round
    RoundOver,
}

/// One request's time, tries and failures so far
pub struct Progress {
    /// The route the request takes
    pub route: Route,
    /// How long it may wait in all
    pub wait: Wait,
    /// When it started
    pub started: Instant,

    /// Rounds that ended with every upstream failing
    pub rounds: u32,
    /// Upstreams that failed this round
    pub tried: Vec<usize>,
    /// Each upstream's latest failure, as `name: cause`
    pub failures: Vec<(usize, String)>,
    /// An answer from an upstream in trouble, served when no other does better
    pub fallback_answer: Option<RpcEnvelope>,
    /// Time spent sitting out cool-offs and the cap
    pub cooled_for: Duration,
}

impl Progress {
    /// A request on `route` that has tried nothing yet
    pub fn new(route: Route, wait: Wait) -> Self {
        Self {
            route,
            wait,
            started: Instant::now(),
            rounds: 0,
            tried: Vec::new(),
            failures: Vec::new(),
            fallback_answer: None,
            cooled_for: Duration::ZERO,
        }
    }

    /// Give the time left before a bounded request stops; nothing for a background one
    pub fn remaining(&self) -> Option<Duration> {
        match self.wait {
            Wait::Unbounded => None,
            Wait::Bounded { total, .. } => Some(total.saturating_sub(self.started.elapsed())),
        }
    }

    /// Whether a bounded request has used up its time
    pub fn is_out_of_time(&self) -> bool {
        self.remaining().is_some_and(|remaining| remaining.is_zero())
    }

    /// Whether the request can sit out `wait` on an upstream and still have a full attempt after it
    ///
    /// A background request sits out any wait. One someone waits on moves to
    /// the next upstream when the wait passes what it sits out in all, or
    /// would leave less than `route_deadline` for the attempt.
    pub fn can_sit_out(&self, wait: Duration, route_deadline: Duration) -> bool {
        if wait.is_zero() {
            return true;
        }
        match self.wait {
            Wait::Unbounded => true,
            Wait::Bounded { cool_off: limit, total } => {
                let remaining = total.saturating_sub(self.started.elapsed());
                self.cooled_for + wait <= limit && wait + route_deadline <= remaining
            }
        }
    }

    /// Give one attempt's deadline: the route's, or less when the request has less time left
    pub fn deadline(&self, route_deadline: Duration) -> Duration {
        match self.remaining() {
            None => route_deadline,
            Some(remaining) => route_deadline.min(remaining),
        }
    }

    /// Note that the upstream at `index` failed this request this round
    pub fn fail(&mut self, index: usize, member: &Member, cause: String) {
        warn!(upstream = %member.name, route = self.route.name(), %cause, "upstream attempt failed");
        self.tried.push(index);
        self.failures.retain(|(failed, _)| *failed != index);
        self.failures.push((index, format!("{}: {cause}", member.name)));
    }

    /// Stop: serve an answer from an upstream in trouble if one came, else say why every upstream failed
    pub fn give_up(&mut self) -> Result<RpcEnvelope, UpstreamError> {
        if let Some(envelope) = self.fallback_answer.take() {
            return Ok(envelope);
        }
        if self.failures.is_empty() {
            return Err(UpstreamError::RateLimited { waited: self.cooled_for });
        }
        let failures = self
            .failures
            .drain(..)
            .map(|(_, failure)| failure)
            .collect();
        Err(UpstreamError::AllFailed { failures })
    }

    /// Stop because every upstream left cools off longer than the request waits
    ///
    /// The caller hears it was rate limited, so it can wait and come back,
    /// even when other upstreams failed before.
    pub fn give_up_cooling(&mut self) -> Result<RpcEnvelope, UpstreamError> {
        match self.fallback_answer.take() {
            Some(envelope) => Ok(envelope),
            None => Err(UpstreamError::RateLimited { waited: self.cooled_for }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEADLINE: Duration = Duration::from_millis(200);

    fn bounded(cool_off: Duration, total: Duration) -> Progress {
        Progress::new(Route::Reads, Wait::Bounded { cool_off, total })
    }

    // a wait is sat out only when the attempt after it still gets a full deadline
    #[test]
    fn sit_out() {
        let progress = bounded(Duration::from_secs(1), Duration::from_millis(500));
        let background = Progress::new(Route::Reads, Wait::Unbounded);

        assert!(progress.can_sit_out(Duration::ZERO, DEADLINE));
        assert!(progress.can_sit_out(Duration::from_millis(100), DEADLINE));
        assert!(!progress.can_sit_out(Duration::from_millis(400), DEADLINE));
        assert!(background.can_sit_out(Duration::from_secs(60), DEADLINE));
    }

    // a request cooled out after failures hears it was rate limited
    #[test]
    fn cooling_stop() {
        let mut progress = bounded(Duration::from_secs(1), Duration::from_secs(1));
        progress.failures.push((0, "m0: status 503".to_string()));

        let cooling = progress.give_up_cooling();
        let failed = progress.give_up();

        assert!(matches!(cooling, Err(UpstreamError::RateLimited { .. })));
        assert!(matches!(failed, Err(UpstreamError::AllFailed { .. })));
    }
}
