//! Human time spans: parse `7d` / `1y` flags and print `3h 36min` estimates.

use std::time::Duration;

use crate::error::{Error, Result};
pub use crate::ui::format::format_span;

const SECONDS_PER_MINUTE: u64 = 60;
const SECONDS_PER_HOUR: u64 = 60 * SECONDS_PER_MINUTE;
const SECONDS_PER_DAY: u64 = 24 * SECONDS_PER_HOUR;
const SECONDS_PER_WEEK: u64 = 7 * SECONDS_PER_DAY;
const SECONDS_PER_YEAR: u64 = 365 * SECONDS_PER_DAY;

/// A month is a twelfth of a year, so `12m` and `1y` are the same span
const SECONDS_PER_MONTH: u64 = SECONDS_PER_YEAR / 12;

/// Default reservation length when neither `--duration` nor `--epochs` is set.
pub const DEFAULT_RESERVATION: Duration = Duration::from_secs(30 * SECONDS_PER_DAY);

#[cfg(test)]
const YEAR: Duration = Duration::from_secs(SECONDS_PER_YEAR);

/// Parse a span such as `12h`, `7d`, `4w`, `6m` or `1y`, where `m` is
/// months. A unit is required, so a bare number is never mistaken for a
/// count of epochs.
pub fn parse_span(spec: &str) -> Result<Duration> {
    let spec = spec.trim();
    let Some(unit) = spec.chars().last().filter(char::is_ascii_alphabetic) else {
        return Err(Error::Invalid(format!(
            "duration `{spec}` needs a unit: h, d, w, m, or y"
        )));
    };

    let seconds_per_unit = match unit.to_ascii_lowercase() {
        'h' => SECONDS_PER_HOUR,
        'd' => SECONDS_PER_DAY,
        'w' => SECONDS_PER_WEEK,
        'm' => SECONDS_PER_MONTH,
        'y' => SECONDS_PER_YEAR,
        other => {
            return Err(Error::Invalid(format!(
                "unknown duration unit `{other}`; use h, d, w, m for months, or y"
            )));
        }
    };

    let count: u64 = spec[..spec.len() - 1]
        .parse()
        .map_err(|error| Error::Invalid(format!("invalid duration `{spec}`: {error}")))?;
    let seconds = count
        .checked_mul(seconds_per_unit)
        .ok_or_else(|| Error::Invalid(format!("duration overflow: {spec}")))?;
    if seconds == 0 {
        return Err(Error::Invalid("duration must be > 0".into()));
    }
    Ok(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    // every supported unit scales to seconds
    #[test]
    fn units() {
        assert_eq!(parse_span("12H").expect("hours"), Duration::from_secs(43_200));
        assert_eq!(parse_span("7d").expect("days"), Duration::from_secs(604_800));
        assert_eq!(parse_span("2w").expect("weeks"), Duration::from_secs(1_209_600));
        assert_eq!(parse_span("1m").expect("months"), Duration::from_secs(2_628_000));
        assert_eq!(parse_span("1y").expect("years"), YEAR);
    }

    // twelve months are one year
    #[test]
    fn year_of_months() {
        assert_eq!(parse_span("12m").expect("months"), parse_span("1y").expect("year"));
    }

    // bare numbers, zero, and unknown units are rejected, seconds among them
    #[test]
    fn invalid_spans() {
        assert!(parse_span("168").is_err());
        assert!(parse_span("0d").is_err());
        assert!(parse_span("45s").is_err());
        assert!(parse_span("d").is_err());
    }

    // output keeps the two largest nonzero units
    #[test]
    fn formatting() {
        assert_eq!(format_span(Duration::from_secs(3_600)), "1h");
        assert_eq!(format_span(Duration::from_secs(12_960)), "3h 36min");
        assert_eq!(format_span(Duration::from_secs(604_800)), "7d");
        assert_eq!(format_span(Duration::from_secs(100)), "1min 40s");
        assert_eq!(format_span(Duration::from_secs(20)), "20s");
        assert_eq!(format_span(Duration::ZERO), "0s");
    }
}
