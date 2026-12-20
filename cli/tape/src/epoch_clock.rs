//! Wall-clock estimates for epoch boundaries, assuming every epoch lasts the
//! current epoch's configured duration.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tape_rpc::Rpc;
use tape_rpc_client::RpcClient;
use serde::Serialize;
use tape_core::types::{EpochDuration, EpochNumber};

use crate::error::{Error, Result};
use crate::span::format_span;

const EXPIRY_TIME_FORMAT: &str = "%Y-%m-%d %H:%M UTC";

/// The current epoch and the schedule later epochs are projected from.
pub struct EpochClock {
    pub current: EpochNumber,
    pub started_at: DateTime<Utc>,
    pub duration: EpochDuration,
}

/// Estimated end of a reservation, shared by the commands that report one.
#[derive(Serialize)]
pub struct Expiry {
    pub current_epoch: u64,
    pub epoch_duration_secs: u64,
    pub expires_at: DateTime<Utc>,
    #[serde(skip_serializing)]
    pub is_expired: bool,
}

impl EpochClock {
    /// Read the current epoch's number, start time, and duration from chain.
    pub async fn load<Blockchain: Rpc>(rpc: &RpcClient<Blockchain>) -> Result<Self> {
        let system = rpc.get_system().await?;
        let epoch = rpc.get_epoch(system.current_epoch).await?;
        let started_at = DateTime::from_timestamp(epoch.start_time, 0).ok_or_else(|| {
            Error::Other(format!("epoch start time out of range: {}", epoch.start_time))
        })?;
        Ok(Self {
            current: system.current_epoch,
            started_at,
            duration: epoch.preferences.epoch_duration,
        })
    }

    /// Estimated time `epoch` begins, which is when a tape expiring at
    /// `epoch` stops being stored.
    pub fn start_of(&self, epoch: EpochNumber) -> DateTime<Utc> {
        let epochs_ahead = epoch.as_u64() as i64 - self.current.as_u64() as i64;
        let offset = epochs_ahead.saturating_mul(self.duration.as_u64() as i64);
        let offset = TimeDelta::try_seconds(offset).unwrap_or(TimeDelta::MAX);
        self.started_at
            .checked_add_signed(offset)
            .unwrap_or(DateTime::<Utc>::MAX_UTC)
    }

    /// Epochs to reserve, counting the current one, so a new tape lasts at
    /// least `span` past `now`.
    pub fn epochs_covering(&self, span: Duration, now: DateTime<Utc>) -> u64 {
        let elapsed = (now - self.started_at).num_seconds().max(0) as u64;
        self.epochs_in(elapsed.saturating_add(span.as_secs())).max(1)
    }

    /// Whole epochs needed to add at least `span` to an existing expiry.
    pub fn epochs_extending(&self, span: Duration) -> u64 {
        self.epochs_in(span.as_secs()).max(1)
    }

    /// Estimated end of a reservation that expires at `expiry_epoch`.
    pub fn expiry(&self, expiry_epoch: EpochNumber) -> Expiry {
        Expiry {
            current_epoch: self.current.as_u64(),
            epoch_duration_secs: self.duration.as_u64(),
            expires_at: self.start_of(expiry_epoch),
            is_expired: self.current >= expiry_epoch,
        }
    }

    fn epochs_in(&self, seconds: u64) -> u64 {
        seconds.div_ceil(self.duration.as_u64().max(1))
    }
}

impl Expiry {
    /// `~2026-09-17 01:17 UTC (in 3h 36min)`, or `expired`.
    pub fn describe(&self, now: DateTime<Utc>) -> String {
        if self.is_expired {
            return "expired".to_string();
        }
        let remaining = (self.expires_at - now).num_seconds();
        let when = self.expires_at.format(EXPIRY_TIME_FORMAT);
        if remaining <= 0 {
            return format!("~{when} (due now)");
        }
        format!("~{when} (in {})", format_span(Duration::from_secs(remaining as u64)))
    }

    /// The configured length of one epoch, e.g. `1h`.
    pub fn epoch_length(&self) -> String {
        format_span(Duration::from_secs(self.epoch_duration_secs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock() -> EpochClock {
        EpochClock {
            current: EpochNumber(533),
            started_at: DateTime::from_timestamp(1_000_000, 0).expect("timestamp"),
            duration: EpochDuration(3_600),
        }
    }

    // future and past epochs are spaced by the configured duration
    #[test]
    fn boundaries() {
        let clock = clock();

        let later = clock.start_of(EpochNumber(537));
        let earlier = clock.start_of(EpochNumber(532));

        assert_eq!(later.timestamp(), 1_000_000 + 4 * 3_600);
        assert_eq!(earlier.timestamp(), 1_000_000 - 3_600);
    }

    // a new tape covers the part of the current epoch already spent
    #[test]
    fn covering() {
        let clock = clock();
        let week = Duration::from_secs(604_800);

        let at_start = clock.epochs_covering(week, clock.started_at);
        let midway = clock.epochs_covering(week, clock.started_at + TimeDelta::minutes(30));

        assert_eq!(at_start, 168);
        assert_eq!(midway, 169);
    }

    // extending rounds a span up to whole epochs
    #[test]
    fn extending() {
        let clock = clock();

        assert_eq!(clock.epochs_extending(Duration::from_secs(5_400)), 2);
        assert_eq!(clock.epochs_extending(Duration::from_secs(1)), 1);
    }

    // a live reservation reports time left, an expired one does not
    #[test]
    fn description() {
        let clock = clock();
        let now = clock.started_at + TimeDelta::minutes(24);

        let live = clock.expiry(EpochNumber(537)).describe(now);
        let expired = clock.expiry(EpochNumber(533)).describe(now);

        assert_eq!(live, "~1970-01-12 17:46 UTC (in 3h 36min)");
        assert_eq!(expired, "expired");
    }
}
