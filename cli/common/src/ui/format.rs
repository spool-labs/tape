//! Sizes, rates and time spans as the live views print them

use std::time::Duration;

use chrono::DateTime;

use tape_core::types::StorageUnits;

const SECONDS_PER_MINUTE: u64 = 60;
const SECONDS_PER_HOUR: u64 = 60 * SECONDS_PER_MINUTE;
const SECONDS_PER_DAY: u64 = 24 * SECONDS_PER_HOUR;

const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

const UNIT_STEP: f64 = 1024.0;

/// A value under this rounds to less than 10, so it prints two decimals
const TWO_DECIMALS_UNDER: f64 = 9.995;

/// A value under this rounds to less than 100, so it prints one decimal
const ONE_DECIMAL_UNDER: f64 = 99.95;

/// A span under this prints as seconds with tenths
const TENTHS_UNDER: Duration = Duration::from_secs(60);

const ELLIPSIS: char = '…';

/// Digits of a count between two marks
const GROUP_DIGITS: usize = 3;

const GROUP_MARK: char = ',';

const DECIMAL_MARK: char = '.';

const TIME_FORMAT: &str = "%Y-%m-%d %H:%M UTC";

/// Format a size in binary units with three significant digits, e.g. `3.20 MiB`, `412 MiB`, `374 B`
pub fn format_size(size: StorageUnits) -> String {
    let mut value = size.to_bytes() as f64;
    let mut unit = 0;
    while value >= UNIT_STEP && unit + 1 < UNITS.len() {
        value /= UNIT_STEP;
        unit += 1;
    }

    if unit == 0 {
        return format!("{} {}", size.to_bytes(), UNITS[unit]);
    }
    if value < TWO_DECIMALS_UNDER {
        return format!("{value:.2} {}", UNITS[unit]);
    }
    if value < ONE_DECIMAL_UNDER {
        return format!("{value:.1} {}", UNITS[unit]);
    }
    format!("{value:.0} {}", UNITS[unit])
}

/// Format a count with a comma between its thousands, e.g. `16,384`
pub fn format_count(count: usize) -> String {
    let digits = count.to_string();
    let mut text = String::new();
    for (position, digit) in digits.chars().enumerate() {
        if position > 0 && (digits.len() - position).is_multiple_of(GROUP_DIGITS) {
            text.push(GROUP_MARK);
        }
        text.push(digit);
    }
    text
}

/// Put a comma between the thousands of an amount's whole part, e.g. `6,933,429.1453114`
pub fn group_amount(amount: &str) -> String {
    let (whole, fraction) = match amount.split_once(DECIMAL_MARK) {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (amount, None),
    };
    let grouped = match whole.parse::<usize>() {
        Ok(count) => format_count(count),
        Err(_) => whole.to_string(),
    };
    match fraction {
        Some(fraction) => format!("{grouped}{DECIMAL_MARK}{fraction}"),
        None => grouped,
    }
}

/// Format the bytes a link moves in a second, e.g. `11.8 MiB/s`
pub fn format_rate(rate: StorageUnits) -> String {
    format!("{}/s", format_size(rate))
}

/// Format a moment given in seconds since 1970, e.g. `2026-10-12 22:46 UTC`
pub fn format_time(seconds: i64) -> String {
    match DateTime::from_timestamp(seconds, 0) {
        Some(moment) => moment.format(TIME_FORMAT).to_string(),
        None => seconds.to_string(),
    }
}

/// Format a span with its two largest units, e.g. `7d`, `3h 36min`, `1min 40s`.
/// Minutes print as `min`, since a duration flag's `m` is months.
pub fn format_span(span: Duration) -> String {
    let seconds = span.as_secs();
    let units = [
        (SECONDS_PER_DAY, "d"),
        (SECONDS_PER_HOUR, "h"),
        (SECONDS_PER_MINUTE, "min"),
        (1, "s"),
    ];

    for (position, (size, label)) in units.iter().enumerate() {
        if seconds < *size {
            continue;
        }
        let whole = seconds / size;
        let rest = seconds % size;
        let Some((next_size, next_label)) = units.get(position + 1) else {
            return format!("{whole}{label}");
        };
        let next = rest / next_size;
        if next == 0 {
            return format!("{whole}{label}");
        }
        return format!("{whole}{label} {next}{next_label}");
    }
    "0s".to_string()
}

/// Format a time span, e.g. `2.1s` under a minute and `1min 31s` past it
pub fn format_elapsed(span: Duration) -> String {
    if span < TENTHS_UNDER {
        return format!("{:.1}s", span.as_secs_f64());
    }
    format_span(span)
}

/// Shorten text to `width` characters by cutting out its middle
pub fn shorten(text: &str, width: usize) -> String {
    let count = text.chars().count();
    if count <= width {
        return text.to_string();
    }
    if width == 0 {
        return String::new();
    }

    let kept = width - 1;
    let head = kept.div_ceil(2);
    let tail = kept - head;
    let mut short: String = text.chars().take(head).collect();
    short.push(ELLIPSIS);
    short.extend(text.chars().skip(count - tail));
    short
}

#[cfg(test)]
mod tests {
    use super::*;

    // sizes print three significant digits, and bytes print whole
    #[test]
    fn sizes() {
        assert_eq!(format_size(StorageUnits::from_bytes(0)), "0 B");
        assert_eq!(format_size(StorageUnits::from_bytes(374)), "374 B");
        assert_eq!(format_size(StorageUnits::from_bytes(3_355_443)), "3.20 MiB");
        assert_eq!(format_size(StorageUnits::mb(412)), "412 MiB");
        assert_eq!(format_size(StorageUnits::gb(1)), "1.00 GiB");
        assert_eq!(format_size(StorageUnits::gb(10)), "10.0 GiB");
    }

    // a value that rounds up to the next width drops a decimal
    #[test]
    fn rounding_edge() {
        let size = StorageUnits::from_bytes(StorageUnits::MB * 9_999 / 1_000);

        assert_eq!(format_size(size), "10.0 MiB");
    }

    // a count takes a comma before each group of three digits
    #[test]
    fn counts() {
        assert_eq!(format_count(0), "0");
        assert_eq!(format_count(999), "999");
        assert_eq!(format_count(5_472), "5,472");
        assert_eq!(format_count(1_048_576), "1,048,576");
    }

    // an amount keeps its decimals and groups the digits before them
    #[test]
    fn amounts() {
        assert_eq!(group_amount("6933429.1453114"), "6,933,429.1453114");
        assert_eq!(group_amount("276.11586846"), "276.11586846");
        assert_eq!(group_amount("1200"), "1,200");
    }

    // a rate is a size per second
    #[test]
    fn rates() {
        let rate = StorageUnits::from_bytes(StorageUnits::MB * 118 / 10);

        assert_eq!(format_rate(rate), "11.8 MiB/s");
    }

    // a moment prints to the minute, in UTC
    #[test]
    fn times() {
        assert_eq!(format_time(1_791_845_160), "2026-10-12 22:46 UTC");
    }

    // output keeps the two largest nonzero units
    #[test]
    fn span_formatting() {
        assert_eq!(format_span(Duration::from_secs(3_600)), "1h");
        assert_eq!(format_span(Duration::from_secs(12_960)), "3h 36min");
        assert_eq!(format_span(Duration::from_secs(604_800)), "7d");
        assert_eq!(format_span(Duration::from_secs(100)), "1min 40s");
        assert_eq!(format_span(Duration::from_secs(20)), "20s");
        assert_eq!(format_span(Duration::ZERO), "0s");
    }

    // tenths under a minute, two units past it
    #[test]
    fn spans() {
        assert_eq!(format_elapsed(Duration::from_millis(2_140)), "2.1s");
        assert_eq!(format_elapsed(Duration::from_secs(91)), "1min 31s");
    }

    // long text keeps its head and its tail
    #[test]
    fn shortening() {
        assert_eq!(shorten("archive.tar", 20), "archive.tar");
        assert_eq!(shorten("a-very-long-archive-name.tar", 12), "a-very…e.tar");
        assert_eq!(shorten("archive.tar", 0), "");
    }
}
