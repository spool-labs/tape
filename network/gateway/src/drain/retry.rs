//! Decides when a failed entry is tried again: the backoff curve, the busy hold, parking, one state per queued entry.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tape_crypto::address::Address;

use super::failure::Failure;

/// First retry delay after a failed chain write.
pub const RETRY_MIN: Duration = Duration::from_secs(1);
/// Consecutive permanent failures before an entry is parked.
pub const MAX_ATTEMPTS: u32 = 3;

/// Ceiling on the exponential retry delay.
const RETRY_MAX: Duration = Duration::from_secs(60);
/// Retry interval once an entry has been marked failed.
const FAILED_RETRY: Duration = Duration::from_secs(300);
/// Retry delay while the chain is between writers
const CHAIN_BUSY_RETRY: Duration = Duration::from_millis(500);
/// An entry waits out this many busy refusals at the floor before it joins the transient curve
const MAX_BUSY_HOLDS: u32 = 20;

/// One retry state per queued entry, keyed by bucket and key
#[derive(Default)]
pub struct RetryTable {
    entries: Mutex<HashMap<(Address, Vec<u8>), Retry>>,
}

impl RetryTable {
    /// Push the next attempt out, returning the consecutive permanent-failure count
    pub fn back_off(&self, tape: Address, key: &[u8], failure: Failure) -> u32 {
        let Ok(mut entries) = self.entries.lock() else {
            return 0;
        };
        entries
            .entry((tape, key.to_vec()))
            .or_insert_with(Retry::new)
            .back_off(failure)
    }

    /// Forget an entry's retry state once it stops needing one
    pub fn clear(&self, tape: Address, key: &[u8]) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.remove(&(tape, key.to_vec()));
        }
    }

    /// Whether an entry's backoff has elapsed
    pub fn is_due(&self, tape: Address, key: &[u8]) -> bool {
        let Ok(entries) = self.entries.lock() else {
            return false;
        };
        match entries.get(&(tape, key.to_vec())) {
            Some(retry) => Instant::now() >= retry.next_attempt,
            None => true,
        }
    }
}

/// Retry state for one entry.
struct Retry {
    /// Failures of any kind, for the backoff curve.
    steps: u32,
    /// Permanent failures only; a transient one never parks the entry.
    attempts: u32,
    /// Busy refusals in a row, so a chain with no writer stops getting 2 Hz retries.
    busy_holds: u32,
    next_attempt: Instant,
}

impl Retry {
    /// Fresh state for an entry with nothing held against it.
    fn new() -> Self {
        Self {
            steps: 0,
            attempts: 0,
            busy_holds: 0,
            next_attempt: Instant::now(),
        }
    }

    /// Push the next attempt out for one failure, returning the permanent-failure count.
    fn back_off(&mut self, failure: Failure) -> u32 {
        match failure {
            Failure::Busy => {
                self.busy_holds = self.busy_holds.saturating_add(1);
                if self.busy_holds <= MAX_BUSY_HOLDS {
                    self.next_attempt = Instant::now() + CHAIN_BUSY_RETRY;
                    return self.attempts;
                }
                self.steps = self.steps.saturating_add(1);
            }
            Failure::Transient => {
                self.busy_holds = 0;
                self.steps = self.steps.saturating_add(1);
            }
            Failure::Permanent => {
                self.busy_holds = 0;
                self.steps = self.steps.saturating_add(1);
                self.attempts = self.attempts.saturating_add(1);
            }
        }
        let is_parked = matches!(failure, Failure::Permanent) && self.attempts >= MAX_ATTEMPTS;
        self.next_attempt = Instant::now() + retry_delay(self.steps, is_parked);
        self.attempts
    }
}

/// The wait before the next attempt: exponential to a minute, or the slow beat once parked.
fn retry_delay(steps: u32, is_parked: bool) -> Duration {
    if is_parked {
        return FAILED_RETRY;
    }
    let doubled = RETRY_MIN.saturating_mul(1u32 << steps.saturating_sub(1).min(6));
    doubled.min(RETRY_MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    // backoff doubles from a second to a minute, and a parked entry gets the slow beat
    #[test]
    fn backoff_curve() {
        assert_eq!(retry_delay(1, false), Duration::from_secs(1));
        assert_eq!(retry_delay(2, false), Duration::from_secs(2));
        assert_eq!(retry_delay(5, false), Duration::from_secs(16));
        assert_eq!(retry_delay(7, false), Duration::from_secs(60));
        assert_eq!(retry_delay(99, false), RETRY_MAX, "an outage never exceeds the ceiling");
        assert_eq!(retry_delay(4, true), FAILED_RETRY);
    }

    // a busy chain holds an entry at the floor, and the next transient failure starts the curve
    #[test]
    fn busy_holds_the_curve() {
        let mut retry = Retry::new();
        for _ in 0..3 {
            assert_eq!(retry.back_off(Failure::Busy), 0);
        }
        assert_eq!(retry.steps, 0, "a busy chain leaves the curve alone");
        assert_eq!(retry.attempts, 0, "a busy chain never parks an entry");
        let busy_wait = retry.next_attempt.saturating_duration_since(Instant::now());
        assert!(busy_wait <= CHAIN_BUSY_RETRY);

        retry.back_off(Failure::Transient);
        assert_eq!(retry.steps, 1);
        assert_eq!(retry.attempts, 0);
        let transient_wait = retry.next_attempt.saturating_duration_since(Instant::now());
        assert!(transient_wait > CHAIN_BUSY_RETRY && transient_wait <= RETRY_MIN);
    }

    // a chain with no writer stops holding an entry at the floor, and a landed write starts it over
    #[test]
    fn busy_escalates() {
        let table = RetryTable::default();
        let tape = Address::new_unique();
        let key = b"objects/a.txt".as_slice();

        for _ in 0..MAX_BUSY_HOLDS {
            assert_eq!(table.back_off(tape, key, Failure::Busy), 0);
        }
        assert_eq!(steps(&table, tape, key), 0, "the last hold stays at the floor");
        assert!(wait(&table, tape, key) <= CHAIN_BUSY_RETRY);
        assert!(!table.is_due(tape, key), "a held entry waits out the floor");

        table.back_off(tape, key, Failure::Busy);
        assert_eq!(steps(&table, tape, key), 1, "one past the ceiling joins the curve");
        assert_eq!(attempts(&table, tape, key), 0, "a busy chain never parks an entry");
        let escalated = wait(&table, tape, key);
        assert!(escalated > CHAIN_BUSY_RETRY && escalated <= RETRY_MIN);

        // A landed write drops the entry's retry state, so the next refusal is
        // held at the floor again.
        table.clear(tape, key);
        assert!(table.is_due(tape, key), "a cleared entry is due at once");

        assert_eq!(table.back_off(tape, key, Failure::Busy), 0);
        assert_eq!(steps(&table, tape, key), 0);
        assert!(wait(&table, tape, key) <= CHAIN_BUSY_RETRY);
    }

    /// The backoff curve position the table holds for one entry
    fn steps(table: &RetryTable, tape: Address, key: &[u8]) -> u32 {
        with_entry(table, tape, key, |retry| retry.steps)
    }

    /// The parking count the table holds for one entry
    fn attempts(table: &RetryTable, tape: Address, key: &[u8]) -> u32 {
        with_entry(table, tape, key, |retry| retry.attempts)
    }

    /// How long the table still holds one entry back
    fn wait(table: &RetryTable, tape: Address, key: &[u8]) -> Duration {
        with_entry(table, tape, key, |retry| {
            retry.next_attempt.saturating_duration_since(Instant::now())
        })
    }

    fn with_entry<Value>(
        table: &RetryTable,
        tape: Address,
        key: &[u8],
        read: impl FnOnce(&Retry) -> Value,
    ) -> Value {
        let entries = table.entries.lock().expect("retry table");
        let retry = entries.get(&(tape, key.to_vec())).expect("entry held");
        read(retry)
    }
}
