//! What a finished command leaves behind: a headline and its fields

use std::time::Duration;

use ratatui::text::{Line, Span, Text};

use tape_core::types::StorageUnits;

use crate::ui::format::{format_rate, format_size};
use crate::ui::meter::{tape_meter, RECEIPT_STRIP};
use crate::ui::theme::{Theme, BODY_INDENT, DONE, FACT_GAP, LEAD_INDENT};

/// Blanks between a label and its value
const LABEL_GAP: usize = 2;

/// A transfer under this size spends its time on round trips, so its receipt shows no rate
const SMALLEST_RATED: StorageUnits = StorageUnits(8 * StorageUnits::MB);

/// What a row shows beside its label
pub enum Value {
    /// Text, printed in full
    Text(String),
    /// How full a tape is
    Tape { used: StorageUnits, capacity: StorageUnits },
}

/// One labelled field of a receipt
pub struct Row {
    pub label: String,
    pub value: Value,
}

impl Row {
    /// A row of text
    pub fn text(label: &str, text: &str) -> Self {
        Self { label: label.to_string(), value: Value::Text(text.to_string()) }
    }

    /// A row that draws how full a tape is
    pub fn tape(label: &str, used: StorageUnits, capacity: StorageUnits) -> Self {
        Self { label: label.to_string(), value: Value::Tape { used, capacity } }
    }
}

/// The result of a command
pub struct Receipt {
    /// What the command acted on
    pub headline: String,
    /// Short facts beside the headline, such as a size and a rate
    pub facts: Vec<String>,
    pub rows: Vec<Row>,
}

impl Receipt {
    /// Lay the receipt out as styled lines with a leading `✓`
    pub fn to_text(&self, theme: &Theme) -> Text<'static> {
        self.render(self.headline_line(theme, true), theme)
    }

    /// Lay the receipt out as a read-only or preview view without a `✓` prefix
    pub fn to_view(&self, theme: &Theme) -> Text<'static> {
        self.render(self.headline_line(theme, false), theme)
    }

    fn render(&self, headline: Line<'static>, theme: &Theme) -> Text<'static> {
        let mut label_width = 0;
        for row in &self.rows {
            label_width = label_width.max(row.label.chars().count());
        }

        let mut lines = vec![headline];
        for row in &self.rows {
            lines.push(row_line(row, label_width, theme));
        }
        Text::from(lines)
    }

    fn headline_line(&self, theme: &Theme, show_done: bool) -> Line<'static> {
        let mut spans = vec![Span::raw(" ".repeat(usize::from(LEAD_INDENT)))];
        if show_done {
            spans.push(Span::styled(DONE.to_string(), theme.done));
            spans.push(Span::styled(format!(" {}", self.headline), theme.strong));
        } else {
            spans.push(Span::styled(self.headline.clone(), theme.strong));
        }
        for fact in &self.facts {
            spans.push(Span::raw(format!("{FACT_GAP}{fact}")));
        }
        Line::from(spans)
    }
}

/// The facts beside a finished transfer's name: how much moved, and how fast
/// when it was big enough for a rate to mean something
pub fn transfer_facts(size: StorageUnits, elapsed: Duration) -> Vec<String> {
    let mut facts = vec![format_size(size)];
    if size < SMALLEST_RATED {
        return facts;
    }

    let seconds = elapsed.as_secs_f64().max(f64::EPSILON);
    let rate = StorageUnits::from_bytes((size.to_bytes() as f64 / seconds) as u64);
    facts.push(format_rate(rate));
    facts
}

fn row_line(row: &Row, label_width: usize, theme: &Theme) -> Line<'static> {
    let indent = " ".repeat(usize::from(BODY_INDENT));
    let width = label_width + LABEL_GAP;
    let mut spans = vec![Span::styled(format!("{indent}{:<width$}", row.label), theme.dim)];

    match &row.value {
        Value::Text(text) => spans.push(Span::styled(text.to_string(), theme.done)),
        Value::Tape { used, capacity } => {
            spans.extend(tape_meter(*used, *capacity, RECEIPT_STRIP, theme));
        }
    }
    Line::from(spans)
}

#[cfg(test)]
mod tests {
    use ratatui::style::{Modifier, Style};

    use crate::ui::theme::Depth;

    use super::*;

    fn written() -> Receipt {
        Receipt {
            headline: "archive.tar".to_string(),
            facts: vec!["1.00 GiB".to_string(), "11.2 MiB/s".to_string()],
            rows: vec![Row {
                label: "address".to_string(),
                value: Value::Text("9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin".to_string()),
            }],
        }
    }

    // a headline, then one indented line per row
    #[test]
    fn layout() {
        let text = written().to_text(&Theme::bare());

        let lines: Vec<String> = text.lines.iter().map(Line::to_string).collect();
        assert_eq!(
            lines,
            [
                "  ✓ archive.tar   1.00 GiB   11.2 MiB/s",
                "    address  9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
            ]
        );
    }

    // labels pad to the widest one, so the values line up
    #[test]
    fn aligned_labels() {
        let receipt = Receipt {
            headline: "tape reserved".to_string(),
            facts: Vec::new(),
            rows: vec![
                Row { label: "address".to_string(), value: Value::Text("7Hq".to_string()) },
                Row {
                    label: "tape".to_string(),
                    value: Value::Tape {
                        used: StorageUnits::from_bytes(0),
                        capacity: StorageUnits::gb(1),
                    },
                },
            ],
        };

        let text = receipt.to_text(&Theme::bare());

        assert_eq!(text.lines[1].to_string(), "    address  7Hq");
        assert_eq!(text.lines[2].to_string(), "    tape     ╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌  0 B of 1.00 GiB");
    }

    // a small transfer says how much moved, with no rate
    #[test]
    fn small_transfer() {
        let facts = transfer_facts(StorageUnits::from_bytes(2), Duration::from_millis(1_300));

        assert_eq!(facts, ["2 B"]);
    }

    // a transfer of the smallest rated size also says how fast it went
    #[test]
    fn rated_transfer() {
        let facts = transfer_facts(SMALLEST_RATED, Duration::from_secs(4));

        assert_eq!(facts, ["8.00 MiB", "2.00 MiB/s"]);
    }

    // a receipt carries no accent: gray labels, and values in the terminal's ink
    #[test]
    fn no_accent() {
        let text = written().to_text(&Theme::new(Depth::Indexed));

        let label = text.lines[1].spans.first().expect("the label span");
        let value = text.lines[1].spans.last().expect("the value span");
        assert_eq!(label.style, Style::new().add_modifier(Modifier::DIM));
        assert_eq!(value.style, Style::new());
    }

    // a view omits the leading checkmark while keeping indentation and bold headline styling
    #[test]
    fn view_layout_and_styling() {
        let text = written().to_view(&Theme::bare());
        let lines: Vec<String> = text.lines.iter().map(Line::to_string).collect();
        assert_eq!(
            lines,
            [
                "  archive.tar   1.00 GiB   11.2 MiB/s",
                "    address  9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin",
            ]
        );
        assert!(!lines[0].contains(DONE));

        let styled = written().to_view(&Theme::new(Depth::Indexed));
        let headline_spans = &styled.lines[0].spans;
        assert_eq!(headline_spans[0].content, " ".repeat(usize::from(LEAD_INDENT)));
        assert_eq!(headline_spans[1].content, "archive.tar");
        assert_eq!(headline_spans[1].style, Style::new().add_modifier(Modifier::BOLD));

        let label = styled.lines[1].spans.first().expect("the label span");
        assert!(label.content.starts_with(&" ".repeat(usize::from(BODY_INDENT))));
        assert_eq!(label.style, Style::new().add_modifier(Modifier::DIM));
    }
}
