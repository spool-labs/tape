//! Tests of an upstream outside any caller's request: shadows, probes,
//! standby checks, tip reads and genesis checks
//!
//! Each sends one request and judges its outcome on the route it tests; the
//! answer itself is dropped. A check never queues. It is skipped while the
//! upstream cools off, when the route has no free permit, or when the cap has
//! no free slot.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::config::FailoverConfig;
use crate::upstream::member::{Member, Outcome};
use crate::upstream::route::Route;

/// Send one check to `member` on `route` and judge it: whether it answered, or nothing when skipped
pub async fn check(
    member: &Member,
    route: Route,
    body: &Value,
    deadline: Duration,
    limits: &FailoverConfig,
) -> Option<bool> {
    if !member.cool_off_remaining().is_zero() {
        return None;
    }
    let permit = member.try_permit(route)?;
    member.take_slot().ok()?;

    let started = Instant::now();
    let outcome = member.attempt(body, deadline).await;
    drop(permit);
    if let Outcome::RateLimited(delay) = &outcome {
        member.cool_off_for(*delay);
    }
    member.note(route, &outcome, started.elapsed(), false, limits);
    Some(matches!(outcome, Outcome::Answered(_)))
}

/// Read `member`'s tip and keep it, returning how long the answer took; nothing when there's no tip to judge
///
/// A failed read, or an answer without a slot in it, is judged on the tip
/// route at once. A good answer is judged by the caller, which knows how far
/// behind the other sources it is.
pub async fn read_tip(member: &Member, deadline: Duration, limits: &FailoverConfig) -> Option<Duration> {
    if !member.cool_off_remaining().is_zero() {
        return None;
    }
    let permit = member.try_permit(Route::Tip)?;
    member.take_slot().ok()?;

    let body = probe_body(Route::Tip, None);
    let started = Instant::now();
    let outcome = member.attempt(&body, deadline).await;
    drop(permit);
    let latency = started.elapsed();

    let envelope = match outcome {
        Outcome::Answered(envelope) => envelope,
        Outcome::RateLimited(delay) => {
            member.cool_off_for(delay);
            return None;
        }
        Outcome::Unhealthy { .. } | Outcome::Failed(_) | Outcome::Refused(_) => {
            member.note(Route::Tip, &outcome, latency, false, limits);
            return None;
        }
    };
    let slot = envelope
        .result
        .as_ref()
        .and_then(Value::as_u64);
    let Some(slot) = slot else {
        member.note_bad(Route::Tip, "getSlot answered without a slot", latency, limits);
        return None;
    };
    member.record_tip(slot);
    Some(latency)
}

/// Ask `member` for its genesis hash; nothing when it doesn't give one
pub async fn genesis_hash(member: &Member, deadline: Duration) -> Option<String> {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "getGenesisHash", "params": []});
    match member.attempt(&body, deadline).await {
        Outcome::Answered(envelope) => envelope.result?.as_str().map(str::to_string),
        Outcome::RateLimited(delay) => {
            member.cool_off_for(delay);
            None
        }
        Outcome::Unhealthy { .. } | Outcome::Failed(_) | Outcome::Refused(_) => None,
    }
}

/// Build the request that probes `route`
///
/// Blocks and scans copy the latest real request on their route, since a
/// fixed `getBlock` slot ages out of the upstream and a fixed scan says
/// little about the ones callers run. Sends, and blocks or scans before any
/// request came, ask `getHealth`, which a node answers with an error while
/// it is behind.
pub fn probe_body(route: Route, template: Option<Value>) -> Value {
    let (method, params) = match route {
        Route::Tip => ("getSlot", json!([{"commitment": "confirmed"}])),
        Route::Reads => ("getLatestBlockhash", json!([{"commitment": "confirmed"}])),
        Route::Blocks | Route::Scans => match template {
            Some(template) => return template,
            None => ("getHealth", json!([])),
        },
        Route::Sends => ("getHealth", json!([])),
    };
    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
}

#[cfg(test)]
mod tests {
    use super::*;

    // tip and reads have fixed probes, blocks and scans copy a template, and the rest ask for health
    #[test]
    fn probe_bodies() {
        let template = json!({"method": "getBlock", "params": [9]});

        assert_eq!(Route::of(&probe_body(Route::Tip, None)), Route::Tip);
        assert_eq!(Route::of(&probe_body(Route::Reads, None)), Route::Reads);
        assert_eq!(probe_body(Route::Blocks, Some(template.clone())), template);
        assert_eq!(probe_body(Route::Scans, None)["method"], "getHealth");
        assert_eq!(probe_body(Route::Sends, None)["method"], "getHealth");
    }
}
