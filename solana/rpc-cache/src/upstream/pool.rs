//! The ordered list of upstreams a request may go to
//!
//! A request goes to the first upstream whose route serves and that it can
//! wait for. A missed deadline, a failed connection, an endpoint-level
//! status or a server-fault answer moves it on to the next upstream, and
//! enough of them stop the route serving there for a while (see
//! [`crate::upstream::health`]). A 429 cools off only the upstream that sent
//! it, and background fills wait that out on the same upstream, so rate
//! limiting alone never sends them to a fallback. When no route serves, the
//! request still goes somewhere: an unchecked upstream first, then one being
//! tested, then one that failed.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::config::{Config, FailoverConfig, RouteDeadlines, UpstreamConfig};
use crate::upstream::checks::{check, genesis_hash, probe_body, read_tip};
use crate::upstream::member::{Member, MemberStats, Outcome};
use crate::upstream::progress::{Pick, Progress};
use crate::upstream::route::Route;
use crate::upstream::tip::{OTHER_TIPS_EVERY, REFERENCE_EVERY, TipReading, best_tip};

/// Rounds through the list a request may retry after every upstream failed
///
/// Caps the backoff loop so a misbehaving upstream doesn't hold requests
/// forever. Rate limiting is separate and not counted here.
const MAX_TRANSIENT_RETRIES: u32 = 5;
const BASE_DELAY_MS: u64 = 500;
const MAX_DELAY_S: u64 = 5;

/// The reference's name in logs and stats
const REFERENCE_NAME: &str = "reference";

/// How long a request a node is waiting on may spend upstream
///
/// Under the node's and the CLI's 30 s request timeout, so they hear back and
/// move on themselves. It fits a full attempt on two upstreams, since no
/// route's deadline passes `MAX_ROUTE_DEADLINE`.
pub const CALLER_WAIT: Wait = Wait::Bounded {
    cool_off: Duration::from_secs(10),
    total: Duration::from_secs(20),
};

/// How long a request may wait on upstream
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wait {
    /// Background fills, which sit out every cool-off on the upstream that asked for it
    Unbounded,
    /// A request someone is waiting on
    Bounded {
        /// The most it sits out 429 cool-offs and the cap, in total
        cool_off: Duration,
        /// The most it spends upstream, in total
        total: Duration,
    },
}

impl Wait {
    /// Shrink this wait by `spent`; nothing once a bounded wait has run out
    pub fn after(self, spent: Duration) -> Option<Wait> {
        match self {
            Wait::Unbounded => Some(Wait::Unbounded),
            Wait::Bounded { cool_off, total } => {
                let left = total.checked_sub(spent).filter(|left| !left.is_zero())?;
                Some(Wait::Bounded { cool_off: cool_off.min(left), total: left })
            }
        }
    }
}

/// Why a forwarded request got no answer worth serving
#[derive(Debug, Error)]
pub enum UpstreamError {
    /// The upstream refused the request itself, with this status and body
    #[error("upstream returned non-success status {status}: {body}")]
    Status { status: u16, body: String },

    /// The upstream answered JSON that isn't a JSON-RPC envelope
    #[error("malformed upstream response: {0}")]
    BadResponse(String),

    /// Every upstream left was cooling off longer than the request waits
    #[error("rate limited by upstream (429) after waiting {waited:?}")]
    RateLimited { waited: Duration },

    /// Every upstream failed, each for the reason given
    #[error("every upstream failed: {}", .failures.join("; "))]
    AllFailed { failures: Vec<String> },

    /// The permits were closed, which happens only at shutdown
    #[error("upstream client is closed")]
    Closed,
}

/// Canonical JSON-RPC response envelope as returned by Solana RPC.
#[derive(Debug, Serialize, Deserialize)]
pub struct RpcEnvelope {
    /// Always "2.0"
    pub jsonrpc: String,
    /// The request's id, echoed
    #[serde(default)]
    pub id: Value,
    /// The answer, when the call succeeded
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// The JSON-RPC error, when it didn't
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

/// How fit an upstream is to take a route's next request, best first
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Rank {
    /// On the agreed chain, with the route closed
    Serving,
    /// Route closed, but it hasn't given its genesis hash yet
    Unchecked,
    /// Route being tested
    Testing,
    /// Route open
    Failing,
}

/// What the background checks do on one tick
enum Checks {
    /// Probe every half-open route, and check upstreams that haven't given their genesis hash
    Probes,
    /// Check every upstream that serves no route
    Standby,
}

/// The configured upstreams, in preference order
pub struct UpstreamPool {
    members: Vec<Arc<Member>>,
    /// Read only for its tip, never for data
    reference: Option<Arc<Member>>,
    deadlines: RouteDeadlines,
    failover: FailoverConfig,
    /// The genesis hash every upstream must answer with
    agreed: Mutex<Option<String>>,
    /// The latest single request on each route, which probes of blocks and scans copy
    templates: [Mutex<Option<Value>>; Route::COUNT],
    /// Shadow copies in flight; dropping the pool stops them
    shadows: Mutex<JoinSet<Option<bool>>>,
}

impl UpstreamPool {
    /// A pool of the configured upstreams
    pub fn try_new(config: &Config) -> Result<Self> {
        let mut members = Vec::with_capacity(config.upstreams.len());
        for upstream in &config.upstreams {
            let member = Member::try_new(upstream, &config.max_in_flight, config.min_429_delay)?;
            members.push(Arc::new(member));
        }
        let mut reference = None;
        if let Some(url) = &config.reference {
            let upstream = UpstreamConfig {
                name: REFERENCE_NAME.to_string(),
                url: url.clone(),
                headers: HashMap::new(),
                query: HashMap::new(),
                max_per_second: None,
            };
            let member = Member::try_new(&upstream, &config.max_in_flight, config.min_429_delay)?;
            reference = Some(Arc::new(member));
        }
        Ok(Self {
            members,
            reference,
            deadlines: config.deadlines.clone(),
            failover: config.failover,
            agreed: Mutex::new(None),
            templates: Route::ALL.map(|_| Mutex::new(None)),
            shadows: Mutex::new(JoinSet::new()),
        })
    }

    /// Forward a JSON-RPC request body verbatim, returning the parsed envelope
    ///
    /// Moves down the list as upstreams fail it, and starts over from the top
    /// after a backoff when every one has.
    pub async fn forward(&self, body: &Value, wait: Wait) -> Result<RpcEnvelope, UpstreamError> {
        let mut progress = Progress::new(Route::of(body), wait);
        self.remember(progress.route, body);
        loop {
            let index = match self.pick(&progress) {
                Pick::Member(index) => index,
                Pick::CoolingOff => return progress.give_up_cooling(),
                Pick::RoundOver => match self.end_round(&mut progress).await {
                    Some(answer) => return answer,
                    None => continue,
                },
            };
            if let Some(answer) = self.try_member(index, body, &mut progress).await {
                return answer;
            }
            if progress.is_out_of_time() {
                return progress.give_up();
            }
        }
    }

    /// Pick the upstream for this request's next attempt: the best ranked whose wait it can sit out, first in list order among equals
    fn pick(&self, progress: &Progress) -> Pick {
        let route_deadline = self.deadlines.of(progress.route);
        let mut best: Option<(Rank, usize)> = None;
        let mut is_any_left = false;
        for (index, member) in self.members.iter().enumerate() {
            if !member.is_enabled() || progress.tried.contains(&index) {
                continue;
            }
            is_any_left = true;
            if !progress.can_sit_out(member.wait_before_next(), route_deadline) {
                continue;
            }
            let rank = rank(member, progress.route);
            if rank == Rank::Serving {
                return Pick::Member(index);
            }
            if best.is_none_or(|(best_rank, _)| rank < best_rank) {
                best = Some((rank, index));
            }
        }
        match best {
            Some((_, index)) => Pick::Member(index),
            None if is_any_left => Pick::CoolingOff,
            None => Pick::RoundOver,
        }
    }

    /// Start the next round after a backoff, or stop when rounds or time run out
    async fn end_round(&self, progress: &mut Progress) -> Option<Result<RpcEnvelope, UpstreamError>> {
        let delay = backoff_delay(progress.rounds);
        let is_out_of_time = progress.remaining().is_some_and(|remaining| remaining <= delay);
        let is_done = progress.fallback_answer.is_some() || progress.rounds >= MAX_TRANSIENT_RETRIES;
        if is_done || is_out_of_time {
            return Some(progress.give_up());
        }

        sleep(delay).await;
        progress.rounds += 1;
        progress.tried.clear();
        None
    }

    /// Try the upstream at `index` once; an answer ends the request
    async fn try_member(
        &self,
        index: usize,
        body: &Value,
        progress: &mut Progress,
    ) -> Option<Result<RpcEnvelope, UpstreamError>> {
        let member = &self.members[index];
        let route = progress.route;
        let route_deadline = self.deadlines.of(route);
        let cool_off = member.cool_off_remaining();
        if !cool_off.is_zero() {
            sit_out(cool_off, route_deadline, progress).await;
            return None;
        }

        let permit = match member.acquire(route, progress.remaining()).await {
            Ok(Some(permit)) => permit,
            Ok(None) => {
                progress.fail(index, member, format!("no free {} permit in time", route.name()));
                return None;
            }
            Err(error) => return Some(Err(error)),
        };
        // A 429 may have landed while this request queued for a permit.
        if !member.cool_off_remaining().is_zero() {
            return None;
        }
        // The slot comes after the permit, so requests that queued don't all send at once.
        if let Err(slot_wait) = member.take_slot() {
            drop(permit);
            sit_out(slot_wait, route_deadline, progress).await;
            return None;
        }

        let deadline = progress.deadline(route_deadline);
        let started = Instant::now();
        let outcome = member.attempt(body, deadline).await;
        drop(permit);
        member.note(route, &outcome, started.elapsed(), deadline < route_deadline, &self.failover);

        match outcome {
            Outcome::Answered(envelope) => {
                self.shadow(index, route, body);
                return Some(Ok(envelope));
            }
            Outcome::Refused(error) => return Some(Err(error)),
            Outcome::RateLimited(delay) => member.cool_off_for(delay),
            Outcome::Unhealthy { envelope, cause } => {
                progress.fail(index, member, cause);
                progress.fallback_answer = Some(envelope);
            }
            Outcome::Failed(cause) => progress.fail(index, member, cause),
        }
        None
    }

    /// Copy a request one upstream answered to each earlier upstream testing that route
    fn shadow(&self, served: usize, route: Route, body: &Value) {
        let mut shadows = self.shadows.lock().unwrap_or_else(PoisonError::into_inner);
        while shadows.try_join_next().is_some() {}
        for member in &self.members[..served] {
            let is_due = member.is_enabled()
                && member.is_half_open(route)
                && member.is_shadow_due(route, self.failover.shadow_every);
            if !is_due {
                continue;
            }
            let member = Arc::clone(member);
            let body = body.clone();
            let deadline = self.deadlines.of(route);
            let limits = self.failover;
            shadows.spawn(async move { check(&member, route, &body, deadline, &limits).await });
        }
    }

    /// Keep a blocks or scans request as the template that route's probes copy
    fn remember(&self, route: Route, body: &Value) {
        if matches!(route, Route::Blocks | Route::Scans) && body.is_object() {
            let mut template = self.templates[route.index()]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *template = Some(body.clone());
        }
    }

    fn template(&self, route: Route) -> Option<Value> {
        self.templates[route.index()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Probe half-open routes, check unchecked upstreams, and check standby upstreams until shutdown
    pub async fn run_checks(&self, cancel: CancellationToken) {
        let mut probes = interval(self.failover.probe_every);
        let mut standby = interval(self.failover.standby_every);
        probes.set_missed_tick_behavior(MissedTickBehavior::Delay);
        standby.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let checks = tokio::select! {
                // Safe: neither future holds partial state
                _ = cancel.cancelled() => return,
                _ = probes.tick() => Checks::Probes,
                _ = standby.tick() => Checks::Standby,
            };
            let run = async {
                match checks {
                    Checks::Probes => {
                        self.probe_half_open().await;
                        self.check_unchecked(false).await;
                    }
                    Checks::Standby => {
                        self.check_unchecked(true).await;
                        self.check_standby().await;
                    }
                }
            };
            tokio::select! {
                // Safe: a check dropped mid-flight records nothing
                _ = cancel.cancelled() => return,
                _ = run => {}
            }
        }
    }

    /// Probe every half-open route on every upstream at once
    async fn probe_half_open(&self) {
        let mut probes = JoinSet::new();
        for member in &self.members {
            for route in Route::ALL {
                if !member.is_enabled() || !member.is_half_open(route) {
                    continue;
                }
                let body = probe_body(route, self.template(route));
                let member = Arc::clone(member);
                let deadline = self.deadlines.of(route);
                let limits = self.failover;
                probes.spawn(async move { check(&member, route, &body, deadline, &limits).await });
            }
        }
        while probes.join_next().await.is_some() {}
    }

    /// Ask the upstreams, and the reference, that haven't given the agreed genesis hash yet
    ///
    /// An upstream listed ahead of every checked one is asked each time,
    /// since the request it should take is going to a fallback meanwhile.
    /// One listed after a checked upstream costs a call each time and serves
    /// nothing yet, so it is asked only when `is_everyone` is set. The
    /// reference costs nothing and is asked each time.
    async fn check_unchecked(&self, is_everyone: bool) {
        let mut is_past_checked = false;
        let mut due = Vec::new();
        for member in &self.members {
            let is_due = is_everyone || !is_past_checked;
            is_past_checked |= member.is_enabled() && member.is_verified();
            if is_due {
                due.push(member);
            }
        }
        due.extend(&self.reference);
        for member in due {
            if !member.is_enabled() || member.is_verified() {
                continue;
            }
            if let Some(hash) = genesis_hash(member, self.deadlines.reads).await {
                self.settle(member, hash);
            }
        }
    }

    /// Check each upstream that serves no route, so a dead fallback shows before it is needed
    async fn check_standby(&self) {
        let serving = self.serving();
        let route = match self.template(Route::Blocks) {
            Some(_) => Route::Blocks,
            None => Route::Reads,
        };
        let body = probe_body(route, self.template(route));
        for (member, is_serving) in self.members.iter().zip(serving) {
            if is_serving || !member.is_enabled() {
                continue;
            }
            let checked = check(member, route, &body, self.deadlines.of(route), &self.failover).await;
            let Some(is_passed) = checked else {
                continue;
            };
            member.record_standby(is_passed);
            if is_passed {
                info!(upstream = %member.name, route = route.name(), "standby check passed");
            } else {
                warn!(upstream = %member.name, route = route.name(), "standby check failed");
            }
        }
    }

    /// Mark the upstreams that serve some route: for each route, the one its next request would go to
    fn serving(&self) -> Vec<bool> {
        let mut serving = vec![false; self.members.len()];
        for route in Route::ALL {
            if let Some(index) = self.serving_index(route) {
                serving[index] = true;
            }
        }
        serving
    }

    /// Find the upstream that takes this route's next request, waits aside
    fn serving_index(&self, route: Route) -> Option<usize> {
        let mut best: Option<(Rank, usize)> = None;
        for (index, member) in self.members.iter().enumerate() {
            if !member.is_enabled() {
                continue;
            }
            let rank = rank(member, route);
            if best.is_none_or(|(best_rank, _)| rank < best_rank) {
                best = Some((rank, index));
            }
        }
        best.map(|(_, index)| index)
    }

    /// Read the tips due this round, judge each upstream read against the other sources, and return the chain tip
    ///
    /// The upstream serving tip, and any upstream with a route under test,
    /// are read every round; the others every [`OTHER_TIPS_EVERY`] rounds
    /// and the reference every [`REFERENCE_EVERY`]. Only upstreams on the
    /// agreed chain are read. Nothing when no reading is fresh.
    pub async fn poll_tip(&self, round: u64) -> Option<u64> {
        let serving = self.serving_index(Route::Tip);
        let mut reads = JoinSet::new();
        for (index, member) in self.members.iter().enumerate() {
            let is_testing = Route::ALL.iter().any(|route| member.is_half_open(*route));
            let is_due = Some(index) == serving || is_testing || round.is_multiple_of(OTHER_TIPS_EVERY);
            if member.is_enabled() && member.is_verified() && is_due {
                reads.spawn(self.read_tip_task(Some(index), member));
            }
        }
        if let Some(reference) = &self.reference {
            let is_usable = reference.is_enabled() && reference.is_verified();
            if is_usable && round.is_multiple_of(REFERENCE_EVERY) {
                reads.spawn(self.read_tip_task(None, reference));
            }
        }

        let mut answered = Vec::new();
        while let Some(joined) = reads.join_next().await {
            if let Ok((Some(index), Some(latency))) = joined {
                answered.push((index, latency));
            }
        }
        let now = Instant::now();
        for (index, latency) in answered {
            let member = &self.members[index];
            let others = best_tip(&self.tip_readings(Some(index)), now);
            let lag = match (member.tip(), others) {
                (Some(reading), Some(best)) => Some(best.saturating_sub(reading.slot)),
                (Some(_), None) | (None, Some(_)) | (None, None) => None,
            };
            member.judge_tip(lag, latency, &self.failover);
        }
        best_tip(&self.tip_readings(None), now)
    }

    /// Build one tip read for `poll_tip`, tagged with the member's index, or nothing for the reference
    fn read_tip_task(
        &self,
        index: Option<usize>,
        member: &Arc<Member>,
    ) -> impl Future<Output = (Option<usize>, Option<Duration>)> + Send + 'static {
        let member = Arc::clone(member);
        let deadline = self.deadlines.tip;
        let limits = self.failover;
        async move { (index, read_tip(&member, deadline, &limits).await) }
    }

    /// Collect the tip readings of every upstream on the agreed chain and the reference, leaving out the upstream at `except`
    fn tip_readings(&self, except: Option<usize>) -> Vec<TipReading> {
        let mut readings = Vec::with_capacity(self.members.len() + 1);
        let members = self
            .members
            .iter()
            .enumerate()
            .map(|(index, member)| (Some(index), member));
        let reference = self.reference.iter().map(|reference| (None, reference));
        for (index, member) in members.chain(reference) {
            let is_left_out = index.is_some() && index == except;
            if is_left_out || !member.is_enabled() || !member.is_verified() {
                continue;
            }
            if let Some(reading) = member.tip() {
                readings.push(reading);
            }
        }
        readings
    }

    /// Open this route on the upstream serving it, when something other than its outcomes shows it isn't delivering
    pub fn trip_serving(&self, route: Route, cause: &str) {
        if let Some(index) = self.serving_index(route) {
            self.members[index].trip(route, cause, &self.failover);
        }
    }

    /// Whether the upstream serving this route answered 429 at or after `since`
    pub fn was_rate_limited_since(&self, route: Route, since: Instant) -> bool {
        self.serving_index(route)
            .is_some_and(|index| self.members[index].was_rate_limited_since(since))
    }

    /// Gather each upstream's numbers for `/v1/stats`; `is_detailed` adds hosts and failure causes
    pub fn stats(&self, is_detailed: bool) -> Vec<MemberStats> {
        let mut stats = Vec::with_capacity(self.members.len());
        for member in &self.members {
            stats.push(member.stats(self.failover.window, is_detailed));
        }
        stats
    }

    /// Gather the reference's numbers for `/v1/stats`, when there is one
    pub fn reference_stats(&self, is_detailed: bool) -> Option<MemberStats> {
        self.reference
            .as_ref()
            .map(|reference| reference.stats(self.failover.window, is_detailed))
    }

    /// Find the shortest wait until an upstream able to take this route takes requests again
    ///
    /// Upstreams whose route serves count first; when none does, every
    /// enabled one counts, since a request then goes to any of them.
    pub fn cool_off_remaining(&self, route: Route) -> Duration {
        let mut serving: Option<Duration> = None;
        let mut any: Option<Duration> = None;
        for member in &self.members {
            if !member.is_enabled() {
                continue;
            }
            let cool_off = member.cool_off_remaining();
            any = Some(any.map_or(cool_off, |shortest| shortest.min(cool_off)));
            if rank(member, route) == Rank::Serving {
                serving = Some(serving.map_or(cool_off, |shortest| shortest.min(cool_off)));
            }
        }
        serving.or(any).unwrap_or(Duration::ZERO)
    }

    /// Ask every upstream and the reference for its genesis hash at startup, and return the agreed one
    ///
    /// The first upstream to answer sets the chain, and one on another chain
    /// is disabled. One that doesn't answer stays unchecked: it takes a
    /// request only when no checked upstream can, and the probe loop asks it
    /// again every `probe_every`. Nothing when no upstream answers.
    pub async fn check_genesis(&self) -> Option<String> {
        for member in self.members.iter().chain(&self.reference) {
            match genesis_hash(member, self.deadlines.reads).await {
                Some(hash) => self.settle(member, hash),
                None => warn!(upstream = %member.name, "no genesis hash at startup; unchecked until it gives one"),
            }
        }
        self.agreed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Take a genesis hash found some other way as the agreed one, when no upstream gave one at startup
    pub fn agree(&self, hash: String) {
        let mut agreed = self.agreed.lock().unwrap_or_else(PoisonError::into_inner);
        agreed.get_or_insert(hash);
    }

    /// Check an upstream's genesis hash against the agreed one: mark it checked, or disable it
    ///
    /// The first hash any upstream gives becomes the agreed one. The
    /// reference never sets it, since its tip only matters next to the
    /// upstreams' own chain.
    fn settle(&self, member: &Member, hash: String) {
        let is_reference = self
            .reference
            .as_ref()
            .is_some_and(|reference| std::ptr::eq(reference.as_ref(), member));
        let mut agreed = self.agreed.lock().unwrap_or_else(PoisonError::into_inner);
        let expected = match agreed.as_ref() {
            Some(expected) => expected.clone(),
            None if is_reference => return,
            None => {
                *agreed = Some(hash.clone());
                hash.clone()
            }
        };
        drop(agreed);

        if hash == expected {
            member.verify();
            info!(upstream = %member.name, "upstream serves the agreed chain");
        } else {
            error!(upstream = %member.name, %hash, %expected, "upstream serves another chain; disabled");
            member.disable();
        }
    }
}

/// Lists each upstream's name and host, never its key
impl fmt::Display for UpstreamPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (position, member) in self.members.iter().enumerate() {
            if position > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{} ({})", member.name, member.host)?;
            if !member.is_enabled() {
                f.write_str(" disabled")?;
            }
        }
        Ok(())
    }
}

/// Rank how fit `member` is to take this route's next request
fn rank(member: &Member, route: Route) -> Rank {
    match (member.is_serving(route), member.is_half_open(route)) {
        (true, _) if member.is_verified() => Rank::Serving,
        (true, _) => Rank::Unchecked,
        (false, true) => Rank::Testing,
        (false, false) => Rank::Failing,
    }
}

/// Sleep out a wait the request can afford; either way the next pick looks again
async fn sit_out(wait: Duration, route_deadline: Duration, progress: &mut Progress) {
    if progress.can_sit_out(wait, route_deadline) {
        sleep(wait).await;
        progress.cooled_for += wait;
    }
}

fn backoff_delay(attempt: u32) -> Duration {
    let base = BASE_DELAY_MS.saturating_mul(1u64 << attempt.min(6));
    let capped = base.min(MAX_DELAY_S * 1000);
    Duration::from_millis(capped)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use serde_json::json;
    use tokio::task::JoinHandle;

    use crate::mock_upstream::{MockUpstream, Reply};

    use super::*;

    /// Every route's deadline in the test pools
    const DEADLINE: Duration = Duration::from_millis(200);
    /// The test pools' cool-off after a 429 without `Retry-After`
    const COOL_OFF: Duration = Duration::from_millis(200);
    /// Long past any deadline
    const HANG: Duration = Duration::from_secs(2);
    /// Slack for scheduling on a busy machine
    const MARGIN: Duration = Duration::from_millis(300);
    const POLL: Duration = Duration::from_millis(5);
    /// A slot for tip readings
    const SLOT: u64 = 1_000;
    /// The test chain's genesis hash
    const GENESIS: &str = "devnet";

    /// A pool of these upstreams, named m0, m1, … in order, with `extra` config lines
    fn pool_with(urls: &[&str], extra: &str) -> UpstreamPool {
        let mut yaml = format!(
            "listen: \"127.0.0.1:0\"\napi_key: \"key\"\nmin_429_delay: \"200ms\"\n\
             deadlines: {{tip: 200ms, blocks: 200ms, scans: 200ms, sends: 200ms, reads: 200ms}}\n\
             {extra}upstreams:\n"
        );
        for (index, url) in urls.iter().enumerate() {
            yaml.push_str(&format!("  - {{name: \"m{index}\", url: \"{url}\"}}\n"));
        }
        let config: Config = serde_yaml::from_str(&yaml).expect("test config");
        UpstreamPool::try_new(&config).expect("pool")
    }

    fn pool(urls: &[&str]) -> UpstreamPool {
        pool_with(urls, "")
    }

    fn call(method: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": []})
    }

    fn hung() -> Reply {
        Reply { delay: HANG, ..Reply::result(json!(0)) }
    }

    /// The test chain's genesis hash for `getGenesisHash`, and `result` for anything else
    fn on_chain(body: &Value, result: Value) -> Reply {
        if body["method"] == "getGenesisHash" {
            return Reply::result(json!(GENESIS));
        }
        Reply::result(result)
    }

    fn bounded(cool_off: Duration, total: Duration) -> Wait {
        Wait::Bounded { cool_off, total }
    }

    fn result(answer: Result<RpcEnvelope, UpstreamError>) -> Option<Value> {
        answer.ok().and_then(|envelope| envelope.result)
    }

    /// The state of a route on the upstream at `index`
    fn route_state(pool: &UpstreamPool, index: usize, route: Route) -> &'static str {
        pool.stats(true)[index].routes[route.name()].state
    }

    /// Run the pool's background checks until the returned token is cancelled
    fn spawn_checks(pool: &Arc<UpstreamPool>) -> (CancellationToken, JoinHandle<()>) {
        let cancel = CancellationToken::new();
        let (pool, token) = (pool.clone(), cancel.clone());
        let checks = tokio::spawn(async move { pool.run_checks(token).await });
        (cancel, checks)
    }

    /// Wait until `done` holds, for at most a few seconds
    async fn eventually(done: impl Fn() -> bool) -> bool {
        let started = Instant::now();
        while !done() && started.elapsed() < Duration::from_secs(5) {
            sleep(POLL).await;
        }
        done()
    }

    // backoff grows, then caps
    #[test]
    fn backoff_growth() {
        let d0 = backoff_delay(0);
        let d1 = backoff_delay(1);
        let d10 = backoff_delay(10);
        assert!(d1 > d0);
        assert!(d10 <= Duration::from_secs(MAX_DELAY_S));
    }

    // a bounded wait shrinks as time is spent, and runs out
    #[test]
    fn wait_after() {
        let wait = bounded(Duration::from_secs(10), Duration::from_secs(20));

        assert_eq!(wait.after(Duration::from_secs(15)), Some(bounded(Duration::from_secs(5), Duration::from_secs(5))));
        assert_eq!(wait.after(Duration::from_secs(20)), None);
        assert_eq!(Wait::Unbounded.after(Duration::from_secs(99)), Some(Wait::Unbounded));
    }

    // a getBlock that hangs on the first upstream is answered by the second within one deadline
    #[tokio::test]
    async fn hung_block() {
        let first = MockUpstream::start(|_, _| hung()).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!({"blockhash": "b"}))).await;
        let pool = pool(&[&first.url, &second.url]);

        let started = Instant::now();
        let answer = pool.forward(&call("getBlock"), Wait::Unbounded).await;

        assert_eq!(result(answer), Some(json!({"blockhash": "b"})));
        assert!(started.elapsed() < DEADLINE + MARGIN);
        assert_eq!(first.count("getBlock"), 1);
        assert_eq!(second.count("getBlock"), 1);
    }

    // a send that hangs on the first upstream reaches each upstream once
    #[tokio::test]
    async fn hung_send() {
        let first = MockUpstream::start(|_, _| hung()).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!("signature"))).await;
        let pool = pool(&[&first.url, &second.url]);

        let answer = pool.forward(&call("sendTransaction"), CALLER_WAIT).await;

        assert_eq!(result(answer), Some(json!("signature")));
        assert_eq!(first.count("sendTransaction"), 1);
        assert_eq!(second.count("sendTransaction"), 1);
    }

    // a background request sits out the first upstream's cool-off there
    #[tokio::test]
    async fn background_wait() {
        let first = MockUpstream::start(|index, _| {
            if index == 0 {
                Reply::status("429 Too Many Requests")
            } else {
                Reply::result(json!(1))
            }
        })
        .await;
        let second = MockUpstream::start(|_, _| Reply::result(json!(2))).await;
        let pool = pool(&[&first.url, &second.url]);

        let answer = pool.forward(&call("getAccountInfo"), Wait::Unbounded).await;

        let arrivals = first.arrivals();
        assert_eq!(result(answer), Some(json!(1)));
        assert_eq!(arrivals.len(), 2);
        assert!(arrivals[1] >= arrivals[0] + COOL_OFF);
        assert!(second.arrivals().is_empty());
    }

    // a request that sits out less than the cool-off moves on to the second upstream
    #[tokio::test]
    async fn caller_moves() {
        let first = MockUpstream::start(|_, _| Reply::status("429 Too Many Requests")).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!(2))).await;
        let pool = pool(&[&first.url, &second.url]);

        let wait = bounded(Duration::from_millis(50), Duration::from_secs(2));
        let answer = pool.forward(&call("getAccountInfo"), wait).await;

        assert_eq!(result(answer), Some(json!(2)));
        assert_eq!(first.arrivals().len(), 1);
        assert_eq!(second.arrivals().len(), 1);
    }

    // a cool-off that would leave less than a full deadline moves the request on, however much it may sit out
    #[tokio::test]
    async fn tight_budget() {
        let first = MockUpstream::start(|_, _| Reply::status("429 Too Many Requests")).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!(2))).await;
        let pool = pool(&[&first.url, &second.url]);

        let wait = bounded(Duration::from_secs(5), COOL_OFF + DEADLINE / 2);
        let answer = pool.forward(&call("getAccountInfo"), wait).await;

        assert_eq!(result(answer), Some(json!(2)));
        assert_eq!(first.arrivals().len(), 1);
    }

    // a request whose last upstream cools off after the others failed hears it was rate limited
    #[tokio::test]
    async fn cooling_last() {
        let first = MockUpstream::start(|_, _| Reply::status("503 Service Unavailable")).await;
        let second = MockUpstream::start(|_, _| Reply::status("429 Too Many Requests")).await;
        let pool = pool(&[&first.url, &second.url]);

        let wait = bounded(Duration::from_millis(50), Duration::from_secs(2));
        let answer = pool.forward(&call("getAccountInfo"), wait).await;

        assert!(matches!(answer, Err(UpstreamError::RateLimited { .. })));
    }

    // a 429 holds back every request to that upstream until its cool-off lapses
    #[tokio::test]
    async fn shared_cool_off() {
        let mock = MockUpstream::start(|index, _| {
            if index == 0 {
                Reply::status("429 Too Many Requests")
            } else {
                Reply::result(json!(1))
            }
        })
        .await;
        let pool = pool(&[&mock.url]);
        let request = call("getAccountInfo");

        let (first, second) = tokio::join!(pool.forward(&request, Wait::Unbounded), async {
            while pool.cool_off_remaining(Route::Reads).is_zero() {
                sleep(POLL).await;
            }
            pool.forward(&request, Wait::Unbounded).await
        });

        let arrivals = mock.arrivals();
        assert!(first.is_ok());
        assert!(second.is_ok());
        assert_eq!(arrivals.len(), 3);
        assert!(arrivals[1] >= arrivals[0] + COOL_OFF);
        assert!(arrivals[2] >= arrivals[0] + COOL_OFF);
    }

    // a request someone waits on gives up once the cool-offs pass what it sits out
    #[tokio::test]
    async fn bounded_wait() {
        let mock = MockUpstream::start(|_, _| Reply::status("429 Too Many Requests")).await;
        let pool = pool(&[&mock.url]);

        let wait = bounded(Duration::from_millis(500), Duration::from_secs(2));
        let answer = pool.forward(&call("getAccountInfo"), wait).await;

        assert!(matches!(answer, Err(UpstreamError::RateLimited { .. })));
        assert_eq!(mock.arrivals().len(), 3);
    }

    // concurrent requests never exceed the route's in-flight cap
    #[tokio::test]
    async fn in_flight_cap() {
        let mock = MockUpstream::start(|_, _| Reply {
            delay: Duration::from_millis(50),
            ..Reply::result(json!(1))
        })
        .await;
        let pool = Arc::new(pool_with(&[&mock.url], "max_in_flight: {reads: 2}\n"));

        let mut requests = JoinSet::new();
        for _ in 0..6 {
            let pool = pool.clone();
            requests.spawn(async move { pool.forward(&call("getAccountInfo"), Wait::Unbounded).await.is_ok() });
        }
        let mut succeeded = 0;
        while let Some(joined) = requests.join_next().await {
            if joined.expect("request task") {
                succeeded += 1;
            }
        }

        assert_eq!(succeeded, 6);
        assert_eq!(mock.max_in_flight(), 2);
    }

    // a block fetch holding every block permit leaves the same upstream's reads free
    #[tokio::test]
    async fn route_permits() {
        let mock = MockUpstream::start(|_, body| match body["method"].as_str() {
            Some("getBlock") => hung(),
            Some(_) | None => Reply::result(json!(1)),
        })
        .await;
        let pool = Arc::new(pool_with(&[&mock.url], "max_in_flight: {blocks: 1, reads: 1}\n"));
        let blocks = pool.clone();
        let block = tokio::spawn(async move { blocks.forward(&call("getBlock"), Wait::Unbounded).await });
        while mock.count("getBlock") == 0 {
            sleep(POLL).await;
        }

        let started = Instant::now();
        let read = pool.forward(&call("getAccountInfo"), Wait::Unbounded).await;

        assert_eq!(result(read), Some(json!(1)));
        assert!(started.elapsed() < DEADLINE / 2);
        block.abort();
    }

    // a server-fault answer moves on, and comes back when no upstream does better
    #[tokio::test]
    async fn unhealthy() {
        let lagging = MockUpstream::start(|_, _| Reply::error(-32005, "Node is behind by 120 slots")).await;
        let broken = MockUpstream::start(|_, _| Reply::error(-32603, "Internal error")).await;
        let healthy = MockUpstream::start(|_, _| Reply::result(json!(7))).await;

        let moved = pool(&[&lagging.url, &broken.url, &healthy.url])
            .forward(&call("getAccountInfo"), Wait::Unbounded)
            .await;
        let alone = pool(&[&broken.url]).forward(&call("getAccountInfo"), Wait::Unbounded).await;

        assert_eq!(result(moved), Some(json!(7)));
        assert!(alone.is_ok_and(|envelope| envelope.error.is_some()));
        assert_eq!(broken.count("getAccountInfo"), 2);
    }

    // an upstream on another chain is disabled and gets nothing more
    #[tokio::test]
    async fn other_chain() {
        let first = MockUpstream::start(|_, body| match body["method"].as_str() {
            Some("getGenesisHash") => Reply::result(json!(GENESIS)),
            Some(_) | None => Reply::status("503 Service Unavailable"),
        })
        .await;
        let second = MockUpstream::start(|_, body| match body["method"].as_str() {
            Some("getGenesisHash") => Reply::result(json!("mainnet")),
            Some(_) | None => Reply::result(json!(1)),
        })
        .await;
        let pool = pool(&[&first.url, &second.url]);

        let agreed = pool.check_genesis().await;
        let wait = bounded(Duration::ZERO, Duration::from_millis(400));
        let answer = pool.forward(&call("getAccountInfo"), wait).await;

        assert_eq!(agreed.as_deref(), Some(GENESIS));
        assert!(matches!(answer, Err(UpstreamError::AllFailed { .. })));
        assert_eq!(second.count("getAccountInfo"), 0);
        assert!(pool.to_string().ends_with("disabled"));
    }

    // an upstream silent at startup takes nothing while a checked one can, and serves again once it answers
    #[tokio::test]
    async fn late_genesis() {
        let awake = Arc::new(AtomicBool::new(false));
        let is_awake = awake.clone();
        let first = MockUpstream::start(move |_, body| {
            if !is_awake.load(Ordering::SeqCst) {
                return hung();
            }
            on_chain(body, json!("first"))
        })
        .await;
        let second = MockUpstream::start(|_, body| on_chain(body, json!("second"))).await;
        let pool = pool(&[&first.url, &second.url]);

        let agreed = pool.check_genesis().await;
        let early = pool.forward(&call("getAccountInfo"), Wait::Unbounded).await;
        awake.store(true, Ordering::SeqCst);
        pool.check_unchecked(false).await;
        let late = pool.forward(&call("getAccountInfo"), Wait::Unbounded).await;

        assert_eq!(agreed.as_deref(), Some(GENESIS));
        assert_eq!(result(early), Some(json!("second")));
        assert_eq!(result(late), Some(json!("first")));
        assert!(!pool.to_string().contains("disabled"));
    }

    /// An upstream on the test chain whose getBlock hangs until `healthy` is set, and that answers "first"
    async fn recovering(healthy: Arc<AtomicBool>) -> MockUpstream {
        MockUpstream::start(move |_, body| {
            if body["method"] == "getBlock" && !healthy.load(Ordering::SeqCst) {
                return hung();
            }
            on_chain(body, json!("first"))
        })
        .await
    }

    /// Open the first upstream's blocks route with getBlocks that hang there, a deadline apart
    async fn trip_blocks(pool: &UpstreamPool) {
        for _ in 0..FailoverConfig::default().bad_in_a_row {
            pool.forward(&call("getBlock"), Wait::Unbounded).await.expect("the second upstream answers");
        }
    }

    /// Failover numbers that trip on bad outcomes a deadline apart
    const QUICK_RUN: &str = "bad_run_span: 100ms";

    // once a slow route opens, its requests skip that upstream while its other routes keep serving
    #[tokio::test]
    async fn slow_route() {
        let first = recovering(Arc::new(AtomicBool::new(false))).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!("second"))).await;
        let pool = pool_with(&[&first.url, &second.url], &format!("failover: {{dwell: 30s, {QUICK_RUN}}}\n"));

        trip_blocks(&pool).await;
        let started = Instant::now();
        let block = pool.forward(&call("getBlock"), Wait::Unbounded).await;
        let elapsed = started.elapsed();
        let tip = pool.forward(&call("getSlot"), Wait::Unbounded).await;

        assert_eq!(result(block), Some(json!("second")));
        assert!(elapsed < DEADLINE / 2);
        assert_eq!(first.count("getBlock"), 3);
        assert_eq!(result(tip), Some(json!("first")));
        assert_eq!(route_state(&pool, 0, Route::Blocks), "open");
        assert_eq!(route_state(&pool, 0, Route::Tip), "closed");
    }

    // copies of requests the second upstream answered close the first's route once it recovers
    #[tokio::test]
    async fn shadow_recovery() {
        let healthy = Arc::new(AtomicBool::new(false));
        let first = recovering(healthy.clone()).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!("second"))).await;
        let failover = format!("failover: {{dwell: 100ms, good_to_close: 3, shadow_every: 1, {QUICK_RUN}}}\n");
        let pool = pool_with(&[&first.url, &second.url], &failover);
        trip_blocks(&pool).await;
        healthy.store(true, Ordering::SeqCst);

        let started = Instant::now();
        let mut answered = None;
        while answered != Some(json!("first")) && started.elapsed() < Duration::from_secs(5) {
            answered = result(pool.forward(&call("getBlock"), Wait::Unbounded).await);
            sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(answered, Some(json!("first")));
        assert_eq!(route_state(&pool, 0, Route::Blocks), "closed");
    }

    // probes close the first upstream's route once it recovers, with no traffic to copy
    #[tokio::test]
    async fn probe_recovery() {
        let healthy = Arc::new(AtomicBool::new(false));
        let first = recovering(healthy.clone()).await;
        let second = MockUpstream::start(|_, body| on_chain(body, json!("second"))).await;
        let failover = format!("failover: {{dwell: 100ms, good_to_close: 3, probe_every: 20ms, {QUICK_RUN}}}\n");
        let pool = Arc::new(pool_with(&[&first.url, &second.url], &failover));
        trip_blocks(&pool).await;
        healthy.store(true, Ordering::SeqCst);

        let (cancel, checks) = spawn_checks(&pool);
        let is_closed = eventually(|| route_state(&pool, 0, Route::Blocks) == "closed").await;
        cancel.cancel();
        checks.await.expect("checks task");
        let block = pool.forward(&call("getBlock"), Wait::Unbounded).await;

        assert!(is_closed);
        assert_eq!(result(block), Some(json!("first")));
        assert_eq!(second.count("getBlock"), FailoverConfig::default().bad_in_a_row as usize);
    }

    // a stall that fails every request in flight at once doesn't open the route
    #[tokio::test]
    async fn one_stall() {
        let first = recovering(Arc::new(AtomicBool::new(false))).await;
        let second = MockUpstream::start(|_, _| Reply::result(json!("second"))).await;
        let pool = Arc::new(pool(&[&first.url, &second.url]));

        let mut requests = JoinSet::new();
        for _ in 0..8 {
            let pool = pool.clone();
            requests.spawn(async move { pool.forward(&call("getBlock"), Wait::Unbounded).await.is_ok() });
        }
        while let Some(joined) = requests.join_next().await {
            assert!(joined.expect("request task"));
        }

        assert_eq!(route_state(&pool, 0, Route::Blocks), "closed");
    }

    // an upstream that serves no route gets one standby check, and its stats show it passed
    #[tokio::test]
    async fn standby_check() {
        let first = MockUpstream::start(|_, body| on_chain(body, json!("first"))).await;
        let second = MockUpstream::start(|_, body| on_chain(body, json!("second"))).await;
        let pool = Arc::new(pool(&[&first.url, &second.url]));

        let (cancel, checks) = spawn_checks(&pool);
        let is_checked = eventually(|| pool.stats(true)[1].standby.is_some()).await;
        cancel.cancel();
        checks.await.expect("checks task");

        let stats = pool.stats(true);
        assert!(is_checked);
        assert!(stats[1].standby.as_ref().is_some_and(|standby| standby.is_passed));
        assert!(stats[0].standby.is_none());
        assert_eq!(second.count("getLatestBlockhash"), 1);
        assert_eq!(first.count("getLatestBlockhash"), 0);
    }

    // an upstream whose tip trails the other sources opens every route, and reads go to the next one
    #[tokio::test]
    async fn lagging_tip() {
        let lagging = MockUpstream::start(|_, body| on_chain(body, json!(SLOT))).await;
        let current = MockUpstream::start(|_, body| on_chain(body, json!(SLOT + 100))).await;
        let reference = MockUpstream::start(|_, body| on_chain(body, json!(SLOT + 100))).await;
        let extra = format!("reference: \"{}\"\nfailover: {{dwell: 30s}}\n", reference.url);
        let pool = pool_with(&[&lagging.url, &current.url], &extra);
        pool.check_genesis().await;

        let mut tips = Vec::new();
        for round in 0..3 {
            tips.push(pool.poll_tip(round).await);
        }
        let read = pool.forward(&call("getAccountInfo"), Wait::Unbounded).await;

        assert_eq!(tips, [Some(SLOT + 100); 3]);
        for route in Route::ALL {
            assert_eq!(route_state(&pool, 0, route), "open", "{}", route.name());
        }
        assert_eq!(route_state(&pool, 1, Route::Reads), "closed");
        assert_eq!(result(read), Some(json!(SLOT + 100)));
        assert_eq!(reference.count("getSlot"), 1);
        assert_eq!(current.count("getSlot"), 1);
    }

    // a lone tip reading is never compared with itself
    #[tokio::test]
    async fn lone_tip() {
        let only = MockUpstream::start(|_, body| on_chain(body, json!(SLOT))).await;
        let pool = pool(&[&only.url]);
        pool.check_genesis().await;

        let mut tips = Vec::new();
        for round in 0..5 {
            tips.push(pool.poll_tip(round).await);
        }

        assert_eq!(tips, [Some(SLOT); 5]);
        assert_eq!(route_state(&pool, 0, Route::Reads), "closed");
    }

    // a reference on another chain is ignored, so its tip never becomes the chain's
    #[tokio::test]
    async fn reference_chain() {
        let first = MockUpstream::start(|_, body| on_chain(body, json!(SLOT))).await;
        let reference = MockUpstream::start(|_, body| match body["method"].as_str() {
            Some("getGenesisHash") => Reply::result(json!("mainnet")),
            Some(_) | None => Reply::result(json!(SLOT * 1_000)),
        })
        .await;
        let pool = pool_with(&[&first.url], &format!("reference: \"{}\"\n", reference.url));

        let agreed = pool.check_genesis().await;
        let tip = pool.poll_tip(0).await;

        assert_eq!(agreed.as_deref(), Some(GENESIS));
        assert_eq!(tip, Some(SLOT));
        assert!(pool.reference_stats(true).is_some_and(|stats| !stats.is_enabled));
        assert_eq!(reference.count("getSlot"), 0);
    }

    // a capped upstream takes its burst at once and the rest at its rate
    #[tokio::test]
    async fn request_cap() {
        let mock = MockUpstream::start(|_, _| Reply::result(json!(1))).await;
        let yaml = format!(
            "listen: \"127.0.0.1:0\"\napi_key: \"key\"\nupstreams:\n  - {{name: m0, url: \"{}\", max_per_second: 20}}\n",
            mock.url,
        );
        let config: Config = serde_yaml::from_str(&yaml).expect("config");
        let pool = Arc::new(UpstreamPool::try_new(&config).expect("pool"));

        let mut requests = JoinSet::new();
        for _ in 0..40 {
            let pool = pool.clone();
            requests.spawn(async move { pool.forward(&call("getAccountInfo"), Wait::Unbounded).await.is_ok() });
        }
        let mut succeeded = 0;
        while let Some(joined) = requests.join_next().await {
            succeeded += usize::from(joined.expect("request task"));
        }

        let mut arrivals = mock.arrivals();
        arrivals.sort_unstable();
        assert_eq!(succeeded, 40);
        assert!(arrivals[39] - arrivals[0] >= Duration::from_millis(900));
    }

    // keys reach the upstream but never the config dump, the pool's names, an error, or public stats
    #[tokio::test]
    async fn key_hidden() {
        let mock = MockUpstream::start(|_, _| Reply::status("503 Service Unavailable")).await;
        let yaml = format!(
            "listen: \"127.0.0.1:0\"\napi_key: \"key\"\nupstreams:\n  - name: \"m0\"\n    url: \"{}\"\n    \
             headers: {{x-token: \"header-secret\"}}\n    query: {{api-key: \"query-secret\"}}\n",
            mock.url,
        );
        let config: Config = serde_yaml::from_str(&yaml).expect("config");
        let pool = UpstreamPool::try_new(&config).expect("pool");

        let wait = bounded(Duration::ZERO, Duration::from_millis(400));
        let error = pool.forward(&call("getSlot"), wait).await.expect_err("503");

        let head = mock.heads().first().cloned().unwrap_or_default().to_lowercase();
        assert!(head.contains("x-token: header-secret"), "{head}");
        assert!(head.contains("api-key=query-secret"), "{head}");
        let public_stats = serde_json::to_string(&pool.stats(false)).expect("stats");
        let shown = [format!("{config:?}"), pool.to_string(), format!("{:?}", pool.members), error.to_string()];
        for text in shown {
            assert!(!text.contains("secret"), "{text}");
        }
        assert!(!public_stats.contains("127.0.0.1"), "{public_stats}");
        assert!(!public_stats.contains("503"), "{public_stats}");
    }
}
