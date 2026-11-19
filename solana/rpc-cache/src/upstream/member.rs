//! One upstream provider: its client and key, its 429 cool-off, its request
//! cap, and its permits and health for each route
//!
//! The key stays inside this file. A request carries it in a header or in
//! the query, and logs, stats and errors name the upstream by name and host.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::redirect::Policy;
use reqwest::{Client, Error as HttpError, Response, StatusCode, Url};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::config::{FailoverConfig, RouteLimits, UpstreamConfig};
use crate::meter::{Bucket, Decision, REQUEST_COST, Rate};
use crate::upstream::health::{RouteHealth, RouteSnapshot, State, Transition, Verdict};
use crate::upstream::pool::{RpcEnvelope, UpstreamError};
use crate::upstream::route::Route;
use crate::upstream::tip::{LAG_RUN_TO_TRIP, MAX_TIP_LAG_SLOTS, TipReading};

/// The JSON-RPC error a node sends while it is behind the cluster
const NODE_BEHIND_CODE: i64 = -32005;
/// The JSON-RPC error for a fault inside the server
const INTERNAL_ERROR_CODE: i64 = -32603;
/// The JSON-RPC error a node sends when its long-term storage is out of reach
const LONG_TERM_STORAGE_UNREACHABLE_CODE: i64 = -32019;

/// JSON-RPC errors that say the server is in trouble, with the cause logged for each
const SERVER_FAULTS: [(i64, &str); 3] = [
    (NODE_BEHIND_CODE, "node is behind"),
    (INTERNAL_ERROR_CODE, "internal error"),
    (LONG_TERM_STORAGE_UNREACHABLE_CODE, "long-term storage unreachable"),
];

/// HTTP statuses that say the request itself is wrong, not the upstream
const REQUEST_FAULT_STATUSES: [StatusCode; 3] = [
    StatusCode::BAD_REQUEST,
    StatusCode::PAYLOAD_TOO_LARGE,
    StatusCode::UNPROCESSABLE_ENTITY,
];

/// Bytes of an upstream's error body kept in a failure's cause
const BODY_EXCERPT_BYTES: usize = 256;

/// The longest cool-off a 429 can ask for
///
/// A provider asking for hours would freeze every background fill that
/// long; past this the fill asks again, and the progress check takes over.
const MAX_COOL_OFF: Duration = Duration::from_secs(300);

/// The result of one attempt
pub enum Outcome {
    /// A JSON-RPC answer inside the deadline, result or error
    Answered(RpcEnvelope),
    /// A JSON-RPC answer that says the server itself is in trouble, which another may not be
    Unhealthy { envelope: RpcEnvelope, cause: String },
    /// A 429, with how long the upstream wants left alone
    RateLimited(Duration),
    /// No answer in time, a failed connection, an endpoint-level status, or a body that isn't JSON
    Failed(String),
    /// A status or a JSON body that says the request itself is wrong
    Refused(UpstreamError),
}

/// One upstream provider
pub struct Member {
    /// The configured name, such as `triton`
    pub name: String,
    /// Host and port, the only part of the url that is logged
    pub host: String,

    client: Client,
    /// The endpoint with its query key, if it takes one
    url: Url,
    min_429_delay: Duration,

    /// Earliest instant a request may go to this upstream; each 429 pushes it later
    resume_at: Mutex<Instant>,
    /// When this upstream last answered 429
    last_rate_limited: Mutex<Option<Instant>>,
    /// The request cap, for a provider that bills per request
    throttle: Option<Throttle>,
    /// Requests allowed in flight at once, for each route
    limits: [usize; Route::COUNT],
    permits: [Semaphore; Route::COUNT],
    /// Whether each route serves, judged from its outcomes
    health: [Mutex<RouteHealth>; Route::COUNT],
    /// Requests another upstream answered while a route here was half-open
    shadow_ticks: [AtomicU64; Route::COUNT],

    /// Cleared when the upstream serves another chain
    is_enabled: AtomicBool,
    /// Set once the upstream has answered with the agreed genesis hash
    is_verified: AtomicBool,
    /// Set while its latest comparable tip trailed the chain tip
    is_lagging: AtomicBool,
    /// Comparable tip readings in a row that trailed the chain tip
    lag_run: AtomicU32,
    /// The latest tip this upstream answered
    tip: Mutex<Option<TipReading>>,

    /// Attempts sent here since start, probes and shadows included
    calls: AtomicU64,
    /// The latest check made while this upstream served no route
    standby: Mutex<Option<StandbyCheck>>,
}

/// A cap on requests per second
struct Throttle {
    rate: Rate,
    bucket: Mutex<Bucket>,
}

/// One check of an upstream that served no route
#[derive(Clone, Copy)]
struct StandbyCheck {
    at: Instant,
    is_passed: bool,
}

/// One upstream's numbers as `/v1/stats` shows them
#[derive(Debug, Serialize)]
pub struct MemberStats {
    /// The configured name
    pub name: String,
    /// Host and port; left out on a public instance
    pub host: Option<String>,
    /// False once it answered for another chain
    pub is_enabled: bool,
    /// True once it answered with the agreed genesis hash
    pub is_verified: bool,
    /// Time left in its 429 cool-off
    pub cool_off_ms: u64,
    /// Attempts sent to it since start
    pub calls: u64,
    /// Its request cap, if it has one
    pub max_per_second: Option<f64>,
    /// The latest check made while it served no route
    pub standby: Option<StandbyStats>,
    /// The latest tip it answered
    pub tip_slot: Option<u64>,
    /// How long ago it answered that tip
    pub tip_ms_ago: Option<u64>,
    /// Each route's numbers
    pub routes: BTreeMap<&'static str, RouteSnapshot>,
}

/// The latest standby check as `/v1/stats` shows it
#[derive(Debug, Serialize)]
pub struct StandbyStats {
    /// How long ago it ran
    pub checked_ms_ago: u64,
    /// Whether the upstream answered
    pub is_passed: bool,
}

impl Member {
    /// A member for one configured upstream
    pub fn try_new(config: &UpstreamConfig, limits: &RouteLimits, min_429_delay: Duration) -> Result<Self> {
        let name = &config.name;
        let mut url = Url::parse(&config.url).map_err(|error| anyhow!("upstream {name}: invalid url: {error}"))?;
        let host = match (url.host_str(), url.port()) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            (Some(host), None) => host.to_string(),
            (None, _) => bail!("upstream {name}: url has no host"),
        };
        if !config.query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in &config.query {
                pairs.append_pair(key, value.expose());
            }
        }

        let client = Client::builder()
            // Force IPv4 outbound. Helius / Triton / etc DNS returns both
            // IPv4 and IPv6 (Cloudflare). reqwest's hyper-util connector
            // tries IPv6 first; on hosts without a global IPv6 route — like
            // a default DigitalOcean droplet — that IPv6 connect blocks the
            // full timeout window before falling back to IPv4, manifesting
            // as every other request appearing to hang. Binding the local
            // socket to 0.0.0.0 constrains the address family to IPv4 and
            // skips that detour.
            .local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
            // A redirect would carry the key header to another host.
            .redirect(Policy::none())
            .default_headers(auth_headers(config)?)
            .build()
            .with_context(|| format!("upstream {name}: building the http client"))?;

        let throttle = config.max_per_second.map(|per_second| {
            // A burst under one request's cost would never hold a whole token.
            let rate = Rate { per_second, burst: per_second.max(REQUEST_COST) };
            Throttle { rate, bucket: Mutex::new(Bucket::full(rate, Instant::now())) }
        });
        // No permits would stall every request forever.
        let limits = Route::ALL.map(|route| limits.of(route).max(1));

        Ok(Self {
            name: name.clone(),
            host,
            client,
            url,
            min_429_delay,
            resume_at: Mutex::new(Instant::now()),
            last_rate_limited: Mutex::new(None),
            throttle,
            limits,
            permits: limits.map(Semaphore::new),
            health: Route::ALL.map(|_| Mutex::new(RouteHealth::new())),
            shadow_ticks: Route::ALL.map(|_| AtomicU64::new(0)),
            is_enabled: AtomicBool::new(true),
            is_verified: AtomicBool::new(false),
            is_lagging: AtomicBool::new(false),
            lag_run: AtomicU32::new(0),
            tip: Mutex::new(None),
            calls: AtomicU64::new(0),
            standby: Mutex::new(None),
        })
    }

    /// Send the request once, giving up at `deadline`
    pub async fn attempt(&self, body: &Value, deadline: Duration) -> Outcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let request = self
            .client
            .post(self.url.clone())
            .timeout(deadline)
            .json(body);
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => return Outcome::Failed(transport_cause(error, deadline)),
        };

        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let delay = parse_retry_after(&response).unwrap_or(self.min_429_delay);
            return Outcome::RateLimited(delay.min(MAX_COOL_OFF));
        }
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => return Outcome::Failed(transport_cause(error, deadline)),
        };
        if !status.is_success() {
            return status_outcome(status, &body);
        }

        let outcome = read_envelope(&body);
        if let Outcome::Answered(envelope) = &outcome {
            debug!(
                upstream = %self.name,
                has_result = envelope.result.is_some(),
                has_error = envelope.error.is_some(),
                "upstream ok"
            );
        }
        outcome
    }

    /// Wait for one of this route's permits, giving up when `limit` passes first
    pub async fn acquire(
        &self,
        route: Route,
        limit: Option<Duration>,
    ) -> Result<Option<SemaphorePermit<'_>>, UpstreamError> {
        let permits = &self.permits[route.index()];
        let acquired = match limit {
            None => permits.acquire().await,
            Some(limit) => match timeout(limit, permits.acquire()).await {
                Ok(acquired) => acquired,
                Err(_elapsed) => return Ok(None),
            },
        };
        acquired
            .map(Some)
            .map_err(|_closed| UpstreamError::Closed)
    }

    /// Take one of this route's permits if one is free now, for checks that never queue
    pub fn try_permit(&self, route: Route) -> Option<SemaphorePermit<'_>> {
        self.permits[route.index()].try_acquire().ok()
    }

    /// Time before a request may go here: the 429 cool-off, or the wait for the cap's next slot
    pub fn wait_before_next(&self) -> Duration {
        let token_wait = match &self.throttle {
            None => Duration::ZERO,
            Some(throttle) => {
                let bucket = throttle.bucket.lock().unwrap_or_else(PoisonError::into_inner);
                bucket.until_token(throttle.rate, Instant::now())
            }
        };
        self.cool_off_remaining().max(token_wait)
    }

    /// Take one slot under the cap, or say how long until one is free
    pub fn take_slot(&self) -> Result<(), Duration> {
        let Some(throttle) = &self.throttle else {
            return Ok(());
        };
        let mut bucket = throttle.bucket.lock().unwrap_or_else(PoisonError::into_inner);
        match bucket.take(throttle.rate, Instant::now()) {
            Decision::Allowed => Ok(()),
            Decision::Limited { retry_after } => Err(retry_after),
        }
    }

    /// Whether this route takes requests here
    pub fn is_serving(&self, route: Route) -> bool {
        self.state(route) == State::Closed
    }

    /// Whether this route is being tested here
    pub fn is_half_open(&self, route: Route) -> bool {
        self.state(route) == State::HalfOpen
    }

    /// Whether a request another upstream answered on a half-open route should be copied here
    pub fn is_shadow_due(&self, route: Route, every: u64) -> bool {
        let tick = self.shadow_ticks[route.index()].fetch_add(1, Ordering::Relaxed);
        tick.is_multiple_of(every)
    }

    /// Judge one attempt's outcome on this route
    ///
    /// An attempt cut short by its request's own time budget says nothing
    /// about the upstream when it fails, so it isn't judged.
    pub fn note(&self, route: Route, outcome: &Outcome, latency: Duration, is_cut_short: bool, limits: &FailoverConfig) {
        if let Some(verdict) = verdict(outcome, latency, is_cut_short) {
            self.judge(route, verdict, limits);
        } else {
            self.health(route).count();
        }
    }

    /// Judge a failure the caller found itself, such as a tip answer with no slot in it
    pub fn note_bad(&self, route: Route, cause: &str, latency: Duration, limits: &FailoverConfig) {
        let verdict = Verdict::Bad { latency, cause: cause.to_string() };
        self.judge(route, verdict, limits);
    }

    /// Open this route whatever its outcomes say
    pub fn trip(&self, route: Route, cause: &str, limits: &FailoverConfig) {
        let transition = self.health(route).trip(Instant::now(), cause.to_string(), limits);
        if let Some(transition) = transition {
            self.log(route, &transition);
        }
    }

    /// Give the latest tip this upstream answered
    pub fn tip(&self) -> Option<TipReading> {
        *self.tip.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep a tip this upstream just answered
    pub fn record_tip(&self, slot: u64) {
        let reading = TipReading { slot, at: Instant::now() };
        *self.tip.lock().unwrap_or_else(PoisonError::into_inner) = Some(reading);
    }

    /// Judge a tip answer, `lag` slots behind the other sources' chain tip, or nothing when no other source was fresh
    ///
    /// The answer itself is a good tip outcome. Readings that trail the
    /// chain tip, `LAG_RUN_TO_TRIP` of them in a row, open every route, since
    /// an upstream behind the cluster serves stale answers that look healthy.
    /// A reading with nothing to compare against leaves the run as it was.
    pub fn judge_tip(&self, lag: Option<u64>, latency: Duration, limits: &FailoverConfig) {
        if let Some(lag) = lag {
            let is_lagging = lag > MAX_TIP_LAG_SLOTS;
            self.is_lagging.store(is_lagging, Ordering::Relaxed);
            if !is_lagging {
                self.lag_run.store(0, Ordering::Relaxed);
            } else if self.lag_run.fetch_add(1, Ordering::Relaxed) + 1 >= LAG_RUN_TO_TRIP {
                let cause = format!("{lag} slots behind the chain tip");
                for route in Route::ALL {
                    self.trip(route, &cause, limits);
                }
            }
        }
        self.judge(Route::Tip, Verdict::Good { latency }, limits);
    }

    /// Note how a check made while this upstream served no route went
    pub fn record_standby(&self, is_passed: bool) {
        let check = StandbyCheck { at: Instant::now(), is_passed };
        *self.standby.lock().unwrap_or_else(PoisonError::into_inner) = Some(check);
    }

    /// Gather this upstream's numbers for `/v1/stats`; `is_detailed` adds its host and failure causes
    pub fn stats(&self, window: Duration, is_detailed: bool) -> MemberStats {
        let now = Instant::now();
        let mut routes = BTreeMap::new();
        for route in Route::ALL {
            let mut snapshot = self.health(route).snapshot(now, window);
            let free = self.permits[route.index()].available_permits();
            snapshot.in_flight = self.limits[route.index()].saturating_sub(free);
            if !is_detailed {
                snapshot.last_bad = None;
            }
            routes.insert(route.name(), snapshot);
        }
        let standby = *self.standby.lock().unwrap_or_else(PoisonError::into_inner);
        let tip = self.tip();

        MemberStats {
            name: self.name.clone(),
            host: is_detailed.then(|| self.host.clone()),
            is_enabled: self.is_enabled(),
            is_verified: self.is_verified(),
            cool_off_ms: self.cool_off_remaining().as_millis() as u64,
            calls: self.calls.load(Ordering::Relaxed),
            max_per_second: self.throttle.as_ref().map(|throttle| throttle.rate.per_second),
            standby: standby.map(|check| StandbyStats {
                checked_ms_ago: now.saturating_duration_since(check.at).as_millis() as u64,
                is_passed: check.is_passed,
            }),
            tip_slot: tip.map(|reading| reading.slot),
            tip_ms_ago: tip.map(|reading| now.saturating_duration_since(reading.at).as_millis() as u64),
            routes,
        }
    }

    /// Time left before a request may go to this upstream again
    pub fn cool_off_remaining(&self) -> Duration {
        let resume_at = *self.resume_at.lock().unwrap_or_else(PoisonError::into_inner);
        resume_at.saturating_duration_since(Instant::now())
    }

    /// Hold requests to this upstream back for `delay`, unless an earlier 429 already holds them longer
    pub fn cool_off_for(&self, delay: Duration) {
        let delay = delay.min(MAX_COOL_OFF);
        warn!(upstream = %self.name, wait_ms = delay.as_millis() as u64, "upstream 429; cooling off");
        let now = Instant::now();
        *self.last_rate_limited.lock().unwrap_or_else(PoisonError::into_inner) = Some(now);
        let mut resume_at = self.resume_at.lock().unwrap_or_else(PoisonError::into_inner);
        *resume_at = (*resume_at).max(now + delay);
    }

    /// Whether this upstream answered 429 at or after `since`
    pub fn was_rate_limited_since(&self, since: Instant) -> bool {
        let last = *self.last_rate_limited.lock().unwrap_or_else(PoisonError::into_inner);
        last.is_some_and(|at| at >= since)
    }

    /// Whether requests may go to this upstream at all
    pub fn is_enabled(&self) -> bool {
        self.is_enabled.load(Ordering::Relaxed)
    }

    /// Send nothing more to this upstream
    pub fn disable(&self) {
        self.is_enabled.store(false, Ordering::Relaxed);
    }

    /// Whether this upstream has answered with the agreed genesis hash
    pub fn is_verified(&self) -> bool {
        self.is_verified.load(Ordering::Relaxed)
    }

    /// Mark this upstream as on the agreed chain
    pub fn verify(&self) {
        self.is_verified.store(true, Ordering::Relaxed);
    }

    /// Record a verdict on this route and log any change of state
    ///
    /// A lagging upstream's good outcomes don't count toward closing a
    /// half-open route, since probes answer quickly whatever slot they read.
    fn judge(&self, route: Route, verdict: Verdict, limits: &FailoverConfig) {
        let mut health = self.health(route);
        health.count();
        let is_good = matches!(verdict, Verdict::Good { .. });
        let is_held_open = is_good && health.state() == State::HalfOpen && self.is_lagging.load(Ordering::Relaxed);
        if is_held_open {
            return;
        }
        if let Some(transition) = health.record(Instant::now(), verdict, limits) {
            self.log(route, &transition);
        }
    }

    /// Read the route's state, turning it half-open first if its dwell is over
    fn state(&self, route: Route) -> State {
        self.health(route).state()
    }

    /// Lock the route's health, refreshed against the clock
    fn health(&self, route: Route) -> MutexGuard<'_, RouteHealth> {
        let mut health = self.health[route.index()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(transition) = health.refresh(Instant::now()) {
            self.log(route, &transition);
        }
        health
    }

    fn log(&self, route: Route, transition: &Transition) {
        let (name, route, reason) = (&self.name, route.name(), &transition.reason);
        match transition.to {
            State::Open { .. } => warn!("upstream {name} {route} opened: {reason}"),
            State::HalfOpen => info!("upstream {name} {route} half-open: {reason}"),
            State::Closed => info!("upstream {name} {route} closed: {reason}"),
        }
    }
}

impl fmt::Debug for Member {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Member")
            .field("name", &self.name)
            .field("host", &self.host)
            .finish_non_exhaustive()
    }
}

/// Build the configured headers, marked sensitive so nothing renders their values
fn auth_headers(config: &UpstreamConfig) -> Result<HeaderMap> {
    let name = &config.name;
    let mut headers = HeaderMap::new();
    for (key, value) in &config.headers {
        let header_name = HeaderName::from_bytes(key.as_bytes())
            .map_err(|error| anyhow!("upstream {name}: invalid header name {key:?}: {error}"))?;
        let mut header_value = HeaderValue::from_str(value.expose())
            .map_err(|error| anyhow!("upstream {name}: invalid value for header {key:?}: {error}"))?;
        header_value.set_sensitive(true);
        headers.insert(header_name, header_value);
    }
    Ok(headers)
}

/// Sort a non-success status: the request's fault goes back to the caller, anything else is the endpoint's
///
/// A redirect, a 401 or 403, a 402 for spent credits, a 404 for a moved
/// endpoint and every 5xx say the endpoint can't serve, so another should.
fn status_outcome(status: StatusCode, body: &Bytes) -> Outcome {
    let text = String::from_utf8_lossy(body);
    if REQUEST_FAULT_STATUSES.contains(&status) {
        let body = text.into_owned();
        return Outcome::Refused(UpstreamError::Status { status: status.as_u16(), body });
    }
    Outcome::Failed(format!("status {}: {}", status.as_u16(), excerpt(&text)))
}

/// Sort a 200's body: an envelope, an envelope reporting a server fault, other JSON, or not JSON at all
///
/// Other JSON, such as a batch's array, goes back to the caller as it did
/// before; a page that isn't JSON says the endpoint is broken.
fn read_envelope(body: &Bytes) -> Outcome {
    let envelope = match serde_json::from_slice::<RpcEnvelope>(body) {
        Ok(envelope) => envelope,
        Err(error) if serde_json::from_slice::<Value>(body).is_ok() => {
            return Outcome::Refused(UpstreamError::BadResponse(error.to_string()));
        }
        Err(_) => {
            let text = String::from_utf8_lossy(body);
            return Outcome::Failed(format!("body isn't JSON: {}", excerpt(&text)));
        }
    };
    let code = envelope
        .error
        .as_ref()
        .and_then(|error| error.get("code"))
        .and_then(Value::as_i64);
    match code.and_then(server_fault) {
        Some(cause) => Outcome::Unhealthy { envelope, cause: cause.to_string() },
        None => Outcome::Answered(envelope),
    }
}

/// Name the trouble a JSON-RPC error code reports, when it reports one
fn server_fault(code: i64) -> Option<&'static str> {
    let fault = SERVER_FAULTS.iter().find(|(fault_code, _)| *fault_code == code)?;
    Some(fault.1)
}

/// Judge what an outcome says about the upstream, if anything
///
/// A 429 is the upstream asking for less, and a refused request is the
/// request's own fault, so neither is judged.
fn verdict(outcome: &Outcome, latency: Duration, is_cut_short: bool) -> Option<Verdict> {
    match outcome {
        Outcome::Answered(_) => Some(Verdict::Good { latency }),
        Outcome::Unhealthy { cause, .. } => Some(Verdict::Bad { latency, cause: cause.clone() }),
        Outcome::Failed(_) if is_cut_short => None,
        Outcome::Failed(cause) => Some(Verdict::Bad { latency, cause: cause.clone() }),
        Outcome::RateLimited(_) | Outcome::Refused(_) => None,
    }
}

/// Why a request got no response, logged with its cause
fn transport_cause(error: HttpError, deadline: Duration) -> String {
    if error.is_timeout() {
        return format!("no answer within {} ms", deadline.as_millis());
    }
    describe(error)
}

/// Describe the error and each source beneath it, leaving out the url, whose query can carry an api key
pub fn describe(error: HttpError) -> String {
    let error = error.without_url();
    let mut description = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(inner) = source {
        let text = inner.to_string();
        // hyper renders some sources inside their parent's text as well.
        if !description.contains(text.as_str()) {
            description.push_str(": ");
            description.push_str(&text);
        }
        source = inner.source();
    }
    description
}

/// Cut an error body down to its start, on a character boundary
fn excerpt(text: &str) -> &str {
    let mut end = text.len().min(BODY_EXCERPT_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Read the wait a 429's `Retry-After` asks for, in seconds; nothing for zero, which would retry at once
fn parse_retry_after(resp: &Response) -> Option<Duration> {
    let val = resp.headers().get(RETRY_AFTER)?.to_str().ok()?;
    // Per RFC 7231 this is either seconds or an HTTP-date; we only
    // support the seconds form here (providers that ship dates are rare).
    let secs: u64 = val.trim().parse().ok()?;
    (secs > 0).then(|| Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::net::TcpListener;

    use super::*;

    /// A request-level error: no block at this commitment yet
    const BLOCK_NOT_AVAILABLE_CODE: i64 = -32004;

    fn body(value: &Value) -> Bytes {
        Bytes::from(value.to_string())
    }

    fn error_body(code: i64) -> Bytes {
        body(&json!({"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": "m"}}))
    }

    // a transport error keeps the cause beneath it and leaves out the url
    #[tokio::test]
    async fn error_cause() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        drop(listener);

        let error = Client::new()
            .post(format!("http://{address}/?api-key=secret"))
            .send()
            .await
            .expect_err("nothing listens on a closed port");
        let description = describe(error);

        assert!(description.contains(": "));
        assert!(!description.contains("secret"));
    }

    // an excerpt never splits a character
    #[test]
    fn excerpt_boundary() {
        let text = "é".repeat(BODY_EXCERPT_BYTES);

        let cut = excerpt(&text);

        assert!(cut.len() <= BODY_EXCERPT_BYTES);
        assert!(cut.chars().all(|character| character == 'é'));
    }

    // the request's own faults go back to the caller, and every other status moves on
    #[test]
    fn statuses() {
        let empty = Bytes::new();

        assert!(matches!(status_outcome(StatusCode::BAD_REQUEST, &empty), Outcome::Refused(_)));
        assert!(matches!(status_outcome(StatusCode::PAYMENT_REQUIRED, &empty), Outcome::Failed(_)));
        assert!(matches!(status_outcome(StatusCode::NOT_FOUND, &empty), Outcome::Failed(_)));
        assert!(matches!(status_outcome(StatusCode::TEMPORARY_REDIRECT, &empty), Outcome::Failed(_)));
        assert!(matches!(status_outcome(StatusCode::BAD_GATEWAY, &empty), Outcome::Failed(_)));
    }

    // server faults move on, request errors are answers, other JSON is refused, and a page that isn't JSON fails
    #[test]
    fn bodies() {
        let batch = body(&json!([{"jsonrpc": "2.0", "id": 1, "result": 5}]));

        assert!(matches!(read_envelope(&error_body(INTERNAL_ERROR_CODE)), Outcome::Unhealthy { .. }));
        assert!(matches!(read_envelope(&error_body(NODE_BEHIND_CODE)), Outcome::Unhealthy { .. }));
        assert!(matches!(read_envelope(&error_body(BLOCK_NOT_AVAILABLE_CODE)), Outcome::Answered(_)));
        assert!(matches!(read_envelope(&batch), Outcome::Refused(_)));
        assert!(matches!(read_envelope(&Bytes::from_static(b"<html>down</html>")), Outcome::Failed(_)));
    }
}
