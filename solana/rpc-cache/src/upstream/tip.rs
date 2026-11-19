//! Readings of the chain tip, and what they say about an upstream and the tail
//!
//! The pool reads `getSlot` from the upstream serving tip every round, and
//! from the other upstreams and the reference less often. The highest fresh
//! reading is the chain tip. An upstream whose own reading trails it by more
//! than [`MAX_TIP_LAG_SLOTS`] is behind the cluster, however healthy its
//! answers look. A tail that is far behind the tip and losing ground means
//! the upstream serving blocks isn't delivering them, whatever its outcomes say.

use std::time::{Duration, Instant};

/// Rounds between readings of the upstreams that don't serve tip
///
/// Ten minutes at one round a second. A fallback bills per request, and
/// once it serves tip it is read every round anyway.
pub const OTHER_TIPS_EVERY: u64 = 600;

/// Rounds between readings of the reference
pub const REFERENCE_EVERY: u64 = 5;

/// A reading this old no longer counts toward the chain tip
pub const TIP_FRESH_FOR: Duration = Duration::from_secs(3);

/// An upstream this far behind the chain tip is behind the cluster
///
/// About 20 s of slots. Readings of different upstreams taken a moment
/// apart differ by a few slots, well under it.
pub const MAX_TIP_LAG_SLOTS: u64 = 50;

/// Comparable tip readings in a row that trail the chain tip before every route opens
pub const LAG_RUN_TO_TRIP: u32 = 3;

/// A tail this far behind the chain tip, and losing ground, is stalled
///
/// About a minute of slots, so a short hiccup that the tail makes up again
/// doesn't count.
pub const MAX_TAIL_LAG_SLOTS: u64 = 150;

/// Stalled windows in a row, each with a 429 from the upstream serving
/// blocks, before the progress check opens blocks anyway
///
/// A burst of 429s is waited out, but a provider that keeps refusing for
/// this many windows is as good as down.
pub const MAX_RATE_LIMITED_STALLS: u32 = 5;

/// One `getSlot` answer
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TipReading {
    /// The slot it answered
    pub slot: u64,
    /// When it answered
    pub at: Instant,
}

/// Where the cache and the chain tip stood at one moment
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TailSample {
    /// The newest slot the cache holds
    pub tail: u64,
    /// The chain tip
    pub chain: u64,
}

/// A window in which the cache fell further behind
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stall {
    /// Slots between the cache and the chain tip at the window's end
    pub lag: u64,
    /// Slots the cache gained over the window
    pub gained: u64,
}

/// The progress check's state from one window to the next
#[derive(Debug, Default)]
pub struct ProgressCheck {
    window: Option<Window>,
    rate_limited_stalls: u32,
}

/// The window being watched
#[derive(Clone, Copy, Debug)]
struct Window {
    started: Instant,
    sample: TailSample,
    /// False once the chain tip went stale during the window
    is_tip_steady: bool,
}

impl ProgressCheck {
    /// A check with no window yet
    pub fn new() -> Self {
        Self::default()
    }

    /// Note that the chain tip went stale, which leaves this window unjudged
    pub fn tip_went_stale(&mut self) {
        if let Some(window) = &mut self.window {
            window.is_tip_steady = false;
        }
    }

    /// Take a sample, and at the end of each `period` say whether the cache stalled
    ///
    /// `was_rate_limited` says whether the upstream serving blocks answered
    /// 429 since an instant. A window with a stale chain tip isn't judged,
    /// and a stall with a 429 in it counts only after
    /// [`MAX_RATE_LIMITED_STALLS`] in a row.
    pub fn observe(
        &mut self,
        now: Instant,
        sample: TailSample,
        period: Duration,
        was_rate_limited: impl FnOnce(Instant) -> bool,
    ) -> Option<Stall> {
        let next = Window { started: now, sample, is_tip_steady: true };
        let Some(window) = self.window else {
            self.window = Some(next);
            return None;
        };
        if now.saturating_duration_since(window.started) < period {
            return None;
        }
        self.window = Some(next);

        if !window.is_tip_steady {
            return None;
        }
        if !is_stalled(window.sample, sample) {
            self.rate_limited_stalls = 0;
            return None;
        }
        if was_rate_limited(window.started) {
            self.rate_limited_stalls += 1;
            if self.rate_limited_stalls < MAX_RATE_LIMITED_STALLS {
                return None;
            }
        }
        self.rate_limited_stalls = 0;
        Some(Stall {
            lag: sample.chain.saturating_sub(sample.tail),
            gained: sample.tail.saturating_sub(window.sample.tail),
        })
    }
}

/// Find the highest of these readings still fresh at `now`
pub fn best_tip(readings: &[TipReading], now: Instant) -> Option<u64> {
    let mut best = None;
    for reading in readings {
        if now.saturating_duration_since(reading.at) < TIP_FRESH_FOR {
            best = best.max(Some(reading.slot));
        }
    }
    best
}

/// Whether the tail is far behind the chain tip now and gained less than the chain since `before`
pub fn is_stalled(before: TailSample, now: TailSample) -> bool {
    let lag = now.chain.saturating_sub(now.tail);
    let tail_gain = now.tail.saturating_sub(before.tail);
    let chain_gain = now.chain.saturating_sub(before.chain);
    lag > MAX_TAIL_LAG_SLOTS && tail_gain < chain_gain
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(tail: u64, chain: u64) -> TailSample {
        TailSample { tail, chain }
    }

    // the highest fresh reading wins, and a stale one doesn't count however high
    #[test]
    fn best_fresh() {
        let now = Instant::now();
        let readings = [
            TipReading { slot: 900, at: now - TIP_FRESH_FOR },
            TipReading { slot: 500, at: now },
            TipReading { slot: 520, at: now - Duration::from_secs(1) },
        ];

        assert_eq!(best_tip(&readings, now), Some(520));
        assert_eq!(best_tip(&readings[..1], now), None);
    }

    // a stall counts at the window's end, waits out 429s for a while, and a stale tip leaves the window unjudged
    #[test]
    fn windows() {
        let period = Duration::from_secs(60);
        let start = Instant::now();
        let at = |windows: u32| start + period * windows;
        let mut check = ProgressCheck::new();

        assert_eq!(check.observe(at(0), sample(1_000, 1_200), period, |_| false), None);
        assert_eq!(check.observe(at(0) + period / 2, sample(1_000, 1_300), period, |_| false), None);
        let stall = check.observe(at(1), sample(1_010, 1_350), period, |_| false);
        check.tip_went_stale();
        let unsteady = check.observe(at(2), sample(1_020, 1_500), period, |_| false);
        let mut limited = Vec::new();
        for window in 3..3 + MAX_RATE_LIMITED_STALLS {
            let chain = 1_500 + 150 * u64::from(window);
            limited.push(check.observe(at(window), sample(1_020, chain), period, |_| true).is_some());
        }

        assert_eq!(stall, Some(Stall { lag: 340, gained: 10 }));
        assert_eq!(unsteady, None);
        let mut expected = vec![false; MAX_RATE_LIMITED_STALLS as usize - 1];
        expected.push(true);
        assert_eq!(limited, expected);
    }

    // only a tail far behind and losing ground is stalled
    #[test]
    fn stalled() {
        assert!(is_stalled(sample(1_000, 1_200), sample(1_010, 1_350)));
        assert!(!is_stalled(sample(1_000, 1_200), sample(1_300, 1_350)));
        assert!(!is_stalled(sample(1_000, 1_100), sample(1_100, 1_240)));
        assert!(!is_stalled(sample(1_000, 1_400), sample(1_000, 1_400)));
    }
}
