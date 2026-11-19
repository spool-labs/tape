//! Whether one upstream is fit to serve one route
//!
//! A pure state machine over the outcomes it is told and the instants it is
//! given, so its tests need no sockets and no clock.
//!
//! A closed route serves. Bad outcomes in a row, or a bad share of the
//! recent ones, open it for a dwell that doubles with each trip. When the
//! dwell ends it is half-open: it serves nothing while shadows and probes
//! test it, until enough good outcomes in a row close it, or one bad outcome
//! opens it again for longer.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::FailoverConfig;

/// The most a dwell doubles, which keeps the arithmetic in range
const MAX_DOUBLINGS: u32 = 16;
/// The share of latencies below the median
const MEDIAN: f64 = 0.5;
/// The share of latencies below the 95th percentile
const P95: f64 = 0.95;

/// Where a route stands
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    /// Serving
    Closed,
    /// Serving nothing, and untested, until this instant
    Open { until: Instant },
    /// Serving nothing while shadows and probes test it
    HalfOpen,
}

impl State {
    /// Name in logs and stats
    pub fn name(self) -> &'static str {
        match self {
            State::Closed => "closed",
            State::Open { .. } => "open",
            State::HalfOpen => "half_open",
        }
    }
}

/// What one outcome said about the upstream
#[derive(Clone, Debug)]
pub enum Verdict {
    /// It answered inside the deadline, taking `latency`
    Good { latency: Duration },
    /// It failed after `latency`, for `cause`
    Bad { latency: Duration, cause: String },
}

/// A change of state, for the log
#[derive(Debug)]
pub struct Transition {
    /// The state the route moved to
    pub to: State,
    /// Why, with the numbers behind it
    pub reason: String,
}

/// One route's numbers as `/v1/stats` shows them
#[derive(Debug, Serialize)]
pub struct RouteSnapshot {
    /// `closed`, `open` or `half_open`
    pub state: &'static str,
    /// Requests on this route waiting on the upstream now
    pub in_flight: usize,
    /// Attempts since start, judged or not
    pub requests: u64,
    /// Good outcomes since start
    pub good: u64,
    /// Bad outcomes since start
    pub bad: u64,
    /// Median latency over the window
    pub p50_ms: Option<u64>,
    /// 95th percentile latency over the window
    pub p95_ms: Option<u64>,
    /// Why the latest bad outcome was bad
    pub last_bad: Option<String>,
    /// How long ago the route last opened, while it hasn't closed since
    pub opened_ms_ago: Option<u64>,
}

/// One judged outcome
struct Sample {
    at: Instant,
    is_good: bool,
    latency: Duration,
}

/// The health of one upstream on one route
pub struct RouteHealth {
    state: State,

    /// Outcomes within the window, oldest first
    samples: VecDeque<Sample>,
    /// How many of the samples are bad
    bad_samples: usize,
    bad_in_a_row: u32,
    /// When the current run of bad outcomes began
    bad_run_started: Option<Instant>,
    good_in_a_row: u32,

    /// Trips since the last stretch of `trips_reset` without one
    trips: u32,
    last_trip: Option<Instant>,
    opened_at: Option<Instant>,
    last_bad: Option<String>,

    requests: u64,
    good: u64,
    bad: u64,
}

impl RouteHealth {
    /// A closed route with no history
    pub fn new() -> Self {
        Self {
            state: State::Closed,
            samples: VecDeque::new(),
            bad_samples: 0,
            bad_in_a_row: 0,
            bad_run_started: None,
            good_in_a_row: 0,
            trips: 0,
            last_trip: None,
            opened_at: None,
            last_bad: None,
            requests: 0,
            good: 0,
            bad: 0,
        }
    }

    /// Give the state as of the last refresh
    pub fn state(&self) -> State {
        self.state
    }

    /// Turn an open route half-open once its dwell has passed
    pub fn refresh(&mut self, now: Instant) -> Option<Transition> {
        let State::Open { until } = self.state else {
            return None;
        };
        if now < until {
            return None;
        }
        self.state = State::HalfOpen;
        self.good_in_a_row = 0;
        let reason = "dwell over; testing with shadows and probes".to_string();
        Some(Transition { to: self.state, reason })
    }

    /// Count one attempt, judged or not
    pub fn count(&mut self) {
        self.requests += 1;
    }

    /// Take one judged outcome into account
    pub fn record(&mut self, now: Instant, verdict: Verdict, limits: &FailoverConfig) -> Option<Transition> {
        self.prune(now, limits.window);
        let is_good = matches!(verdict, Verdict::Good { .. });
        match verdict {
            Verdict::Good { latency } => {
                self.good += 1;
                self.bad_in_a_row = 0;
                self.bad_run_started = None;
                self.good_in_a_row += 1;
                self.samples.push_back(Sample { at: now, is_good, latency });
            }
            Verdict::Bad { latency, cause } => {
                self.bad += 1;
                self.bad_in_a_row += 1;
                self.bad_run_started.get_or_insert(now);
                self.good_in_a_row = 0;
                self.last_bad = Some(cause);
                self.bad_samples += 1;
                self.samples.push_back(Sample { at: now, is_good, latency });
            }
        }

        match self.state {
            State::Closed => {
                let reason = self.trip_reason(now, limits)?;
                Some(self.open(now, reason, limits))
            }
            State::HalfOpen if !is_good => {
                let cause = self.last_bad.clone().unwrap_or_default();
                Some(self.open(now, format!("failed while half-open: {cause}"), limits))
            }
            State::HalfOpen if self.good_in_a_row >= limits.good_to_close => Some(self.close()),
            State::HalfOpen | State::Open { .. } => None,
        }
    }

    /// Open the route whatever its outcomes say, unless it is open already
    pub fn trip(&mut self, now: Instant, cause: String, limits: &FailoverConfig) -> Option<Transition> {
        if matches!(self.state, State::Open { .. }) {
            return None;
        }
        self.last_bad = Some(cause.clone());
        Some(self.open(now, cause, limits))
    }

    /// Gather the numbers for `/v1/stats`, leaving `in_flight` for the caller to fill
    pub fn snapshot(&self, now: Instant, window: Duration) -> RouteSnapshot {
        let (p50_ms, p95_ms) = self.percentiles(now, window);
        RouteSnapshot {
            state: self.state.name(),
            in_flight: 0,
            requests: self.requests,
            good: self.good,
            bad: self.bad,
            p50_ms,
            p95_ms,
            last_bad: self.last_bad.clone(),
            opened_ms_ago: self
                .opened_at
                .map(|opened| now.saturating_duration_since(opened).as_millis() as u64),
        }
    }

    /// Explain why the outcomes so far open a closed route, if they do
    fn trip_reason(&self, now: Instant, limits: &FailoverConfig) -> Option<String> {
        let cause = self.last_bad.as_deref().unwrap_or("");
        let run_span = self
            .bad_run_started
            .map_or(Duration::ZERO, |started| now.saturating_duration_since(started));
        if self.bad_in_a_row >= limits.bad_in_a_row && run_span >= limits.bad_run_span {
            return Some(format!("{} bad in a row, last: {cause}", self.bad_in_a_row));
        }

        let (total, bad) = (self.samples.len(), self.bad_samples);
        let is_bad_share = bad as f64 >= limits.bad_share * total as f64;
        if total < limits.min_samples || !is_bad_share {
            return None;
        }
        let window = humantime::format_duration(limits.window);
        Some(format!("{bad}/{total} bad in {window}, last: {cause}"))
    }

    fn open(&mut self, now: Instant, reason: String, limits: &FailoverConfig) -> Transition {
        let is_reset = self
            .last_trip
            .is_some_and(|last| now.saturating_duration_since(last) >= limits.trips_reset);
        if is_reset {
            self.trips = 0;
        }
        let dwell = dwell_for(self.trips, limits);
        self.trips += 1;
        self.last_trip = Some(now);
        self.opened_at = Some(now);
        self.good_in_a_row = 0;
        self.state = State::Open { until: now + dwell };

        let p95 = match self.percentiles(now, limits.window).1 {
            Some(p95) => format!(", p95 {p95} ms"),
            None => String::new(),
        };
        let dwell = humantime::format_duration(dwell);
        Transition { to: self.state, reason: format!("{reason}{p95}; open for {dwell}") }
    }

    fn close(&mut self) -> Transition {
        let reason = format!("{} good in a row", self.good_in_a_row);
        self.state = State::Closed;
        self.samples.clear();
        self.bad_samples = 0;
        self.bad_in_a_row = 0;
        self.bad_run_started = None;
        self.good_in_a_row = 0;
        self.opened_at = None;
        Transition { to: self.state, reason }
    }

    /// Drop the samples older than the window
    fn prune(&mut self, now: Instant, window: Duration) {
        while let Some(oldest) = self.samples.front() {
            if now.saturating_duration_since(oldest.at) <= window {
                break;
            }
            if !oldest.is_good {
                self.bad_samples -= 1;
            }
            self.samples.pop_front();
        }
    }

    /// Compute the median and 95th percentile latency in the window, in ms
    fn percentiles(&self, now: Instant, window: Duration) -> (Option<u64>, Option<u64>) {
        let mut latencies = Vec::with_capacity(self.samples.len());
        for sample in &self.samples {
            if now.saturating_duration_since(sample.at) <= window {
                latencies.push(sample.latency.as_millis() as u64);
            }
        }
        if latencies.is_empty() {
            return (None, None);
        }
        latencies.sort_unstable();
        let at = |share: f64| latencies[((latencies.len() - 1) as f64 * share).round() as usize];
        (Some(at(MEDIAN)), Some(at(P95)))
    }
}

impl Default for RouteHealth {
    fn default() -> Self {
        Self::new()
    }
}

/// Work out how long the next trip keeps a route open
fn dwell_for(trips: u32, limits: &FailoverConfig) -> Duration {
    let doubling = 1u32 << trips.min(MAX_DOUBLINGS);
    limits.dwell.saturating_mul(doubling).min(limits.max_dwell)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LATENCY: Duration = Duration::from_millis(40);

    fn limits() -> FailoverConfig {
        FailoverConfig {
            dwell: Duration::from_secs(10),
            max_dwell: Duration::from_secs(35),
            trips_reset: Duration::from_secs(100),
            good_to_close: 3,
            ..FailoverConfig::default()
        }
    }

    fn good() -> Verdict {
        Verdict::Good { latency: LATENCY }
    }

    fn bad() -> Verdict {
        Verdict::Bad { latency: LATENCY, cause: "no answer within 4000 ms".to_string() }
    }

    fn after(start: Instant, seconds: u64) -> Instant {
        start + Duration::from_secs(seconds)
    }

    /// The instant an open route's dwell ends
    fn open_until(health: &RouteHealth) -> Option<Instant> {
        match health.state() {
            State::Open { until } => Some(until),
            State::Closed | State::HalfOpen => None,
        }
    }

    /// Open a route with bad outcomes a second apart from `now`; returns when it opened and when its dwell ends
    fn open_at(health: &mut RouteHealth, now: Instant, limits: &FailoverConfig) -> (Instant, Instant) {
        let mut at = now;
        loop {
            health.record(at, bad(), limits);
            if let Some(until) = open_until(health) {
                return (at, until);
            }
            at += Duration::from_secs(1);
        }
    }

    // three bad outcomes in a row open the route, and a good one between resets the run
    #[test]
    fn bad_run() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        health.record(after(start, 0), bad(), &limits);
        health.record(after(start, 1), bad(), &limits);
        health.record(after(start, 2), good(), &limits);
        health.record(after(start, 3), bad(), &limits);
        health.record(after(start, 4), bad(), &limits);
        assert_eq!(health.state(), State::Closed);
        let opened = health.record(after(start, 5), bad(), &limits);

        assert!(opened.is_some_and(|transition| transition.reason.starts_with("3 bad in a row")));
        assert!(matches!(health.state(), State::Open { .. }));
    }

    // a stall that fails every request in flight at once opens nothing until a later outcome is bad too
    #[test]
    fn burst() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        for _ in 0..limits.min_samples - 1 {
            health.record(start, bad(), &limits);
        }
        assert_eq!(health.state(), State::Closed);
        let opened = health.record(after(start, 1), bad(), &limits);

        assert!(opened.is_some());
    }

    // half the outcomes in the window going bad opens the route without a run
    #[test]
    fn bad_share() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        let mut opened = None;
        for index in 0..10u64 {
            let verdict = if index % 2 == 0 { good() } else { bad() };
            opened = health.record(after(start, index), verdict, &limits);
        }

        assert!(opened.is_some_and(|transition| transition.reason.starts_with("5/10 bad")));
    }

    // outcomes older than the window no longer count toward the share
    #[test]
    fn old_samples() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        for index in 0..8u64 {
            let verdict = if index % 2 == 0 { good() } else { bad() };
            health.record(after(start, index), verdict, &limits);
        }
        let later = after(start, 60);
        health.record(later, good(), &limits);
        health.record(later, bad(), &limits);

        assert_eq!(health.state(), State::Closed);
    }

    // an open route turns half-open when its dwell ends, and a bad outcome there doubles the next dwell
    #[test]
    fn dwell_doubles() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        let (first_trip, first_end) = open_at(&mut health, start, &limits);
        assert!(health.refresh(first_end - Duration::from_millis(1)).is_none());
        assert!(health.refresh(first_end).is_some());
        assert_eq!(health.state(), State::HalfOpen);
        health.record(first_end, bad(), &limits);
        let second_end = open_until(&health).expect("a bad outcome while half-open reopens the route");
        health.refresh(second_end);
        let (third_trip, third_end) = open_at(&mut health, second_end, &limits);

        assert_eq!(first_end - first_trip, Duration::from_secs(10));
        assert_eq!(second_end - first_end, Duration::from_secs(20));
        assert_eq!(third_end - third_trip, Duration::from_secs(35));
    }

    // a trip after a quiet stretch dwells as long as the first one did
    #[test]
    fn trips_reset() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        let (_, first_end) = open_at(&mut health, start, &limits);
        health.refresh(first_end);
        for _ in 0..limits.good_to_close {
            health.record(first_end, good(), &limits);
        }
        let quiet = after(start, 200);
        let (second_trip, second_end) = open_at(&mut health, quiet, &limits);

        assert_eq!(second_end - second_trip, Duration::from_secs(10));
    }

    // enough good outcomes in a row close a half-open route
    #[test]
    fn closing() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        let (_, end) = open_at(&mut health, start, &limits);
        health.refresh(end);
        health.record(end, good(), &limits);
        health.record(end, good(), &limits);
        assert_eq!(health.state(), State::HalfOpen);
        let closed = health.record(end, good(), &limits);

        assert!(closed.is_some_and(|transition| transition.to == State::Closed));
        assert_eq!(health.state(), State::Closed);
    }

    // a forced trip opens a closed route once, and leaves an open one alone
    #[test]
    fn forced_trip() {
        let limits = limits();
        let start = Instant::now();
        let mut health = RouteHealth::new();

        let first = health.trip(start, "no genesis hash at startup".to_string(), &limits);
        let second = health.trip(start, "again".to_string(), &limits);

        assert!(first.is_some());
        assert!(second.is_none());
        assert_eq!(health.snapshot(start, limits.window).last_bad.as_deref(), Some("no genesis hash at startup"));
    }
}
