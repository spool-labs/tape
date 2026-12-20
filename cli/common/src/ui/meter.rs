//! How full a tape is, drawn as a strip of tape

use ratatui::text::Span;

use tape_core::types::StorageUnits;

use crate::ui::format::format_size;
use crate::ui::theme::{Theme, TAPE_FREE, TAPE_USED};

/// Columns of the strip in a receipt
pub const RECEIPT_STRIP: usize = 24;

/// Columns of the strip in a table, where a row has less room
pub const TABLE_STRIP: usize = 12;

/// Draw the used and free parts of a tape as a strip `columns` wide, then both sizes
pub fn tape_meter(
    used: StorageUnits,
    capacity: StorageUnits,
    columns: usize,
    theme: &Theme,
) -> Vec<Span<'static>> {
    let mut share = 0.0;
    if capacity.to_bytes() > 0 {
        share = used.to_bytes() as f64 / capacity.to_bytes() as f64;
    }
    // rounds down, so the strip never shows more than the tape holds
    let filled = (share.clamp(0.0, 1.0) * columns as f64).floor() as usize;

    vec![
        Span::styled(TAPE_USED.to_string().repeat(filled), theme.done),
        Span::styled(TAPE_FREE.to_string().repeat(columns - filled), theme.dim),
        Span::raw(format!("  {} of {}", format_size(used), format_size(capacity))),
    ]
}

#[cfg(test)]
mod tests {
    use ratatui::text::Line;

    use super::*;

    fn drawn(used: StorageUnits, capacity: StorageUnits, columns: usize) -> String {
        Line::from(tape_meter(used, capacity, columns, &Theme::bare())).to_string()
    }

    // an empty tape is all free strip
    #[test]
    fn empty_tape() {
        let text = drawn(StorageUnits::from_bytes(0), StorageUnits::gb(1), RECEIPT_STRIP);

        assert_eq!(text, "╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌  0 B of 1.00 GiB");
    }

    // the used strip covers the used share, rounded down
    #[test]
    fn part_full() {
        let text = drawn(StorageUnits::mb(412), StorageUnits::gb(1), RECEIPT_STRIP);

        assert_eq!(text, "━━━━━━━━━╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌  412 MiB of 1.00 GiB");
    }

    // a tape over its capacity still draws one strip
    #[test]
    fn over_full() {
        let text = drawn(StorageUnits::gb(2), StorageUnits::gb(1), RECEIPT_STRIP);

        assert_eq!(text, "━━━━━━━━━━━━━━━━━━━━━━━━  2.00 GiB of 1.00 GiB");
    }

    // a table's strip is the same tape in fewer columns
    #[test]
    fn short_strip() {
        let text = drawn(StorageUnits::mb(512), StorageUnits::gb(1), TABLE_STRIP);

        assert_eq!(text, "━━━━━━╌╌╌╌╌╌  512 MiB of 1.00 GiB");
    }
}
