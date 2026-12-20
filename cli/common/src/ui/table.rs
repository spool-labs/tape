//! Rows under gray headings, each column as wide as its widest cell

use ratatui::text::{Line, Span, Text};

use crate::ui::theme::{Theme, LEAD_INDENT};

/// Blanks between two columns
const COLUMN_GAP: usize = 2;

/// The styled text of one cell
pub type Cell = Vec<Span<'static>>;

/// Which edge of its column a cell sits against
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Align {
    Left,
    Right,
}

/// One column's heading and where its cells sit
pub struct Column {
    pub heading: String,
    pub align: Align,
}

/// A list of like things, one per row
pub struct Table {
    pub columns: Vec<Column>,
    /// A cell for each column, in every row
    pub rows: Vec<Vec<Cell>>,
}

impl Table {
    /// Lay the table out as styled lines: the headings, then the rows
    pub fn to_text(&self, theme: &Theme) -> Text<'static> {
        let widths = self.widths();
        let mut headings = Vec::new();
        for column in &self.columns {
            headings.push(vec![Span::styled(column.heading.to_string(), theme.dim)]);
        }

        let mut lines = vec![self.line(&headings, &widths)];
        for row in &self.rows {
            lines.push(self.line(row, &widths));
        }
        Text::from(lines)
    }

    fn widths(&self) -> Vec<usize> {
        let mut widths = Vec::new();
        for (position, column) in self.columns.iter().enumerate() {
            let mut width = column.heading.chars().count();
            for row in &self.rows {
                if let Some(cell) = row.get(position) {
                    width = width.max(cell_width(cell));
                }
            }
            widths.push(width);
        }
        widths
    }

    fn line(&self, cells: &[Cell], widths: &[usize]) -> Line<'static> {
        let mut spans = vec![Span::raw(" ".repeat(usize::from(LEAD_INDENT)))];
        for (position, column) in self.columns.iter().enumerate() {
            let cell = cells.get(position).map(Vec::as_slice).unwrap_or_default();
            let width = widths.get(position).copied().unwrap_or_default();
            let pad = " ".repeat(width.saturating_sub(cell_width(cell)));
            if position > 0 {
                spans.push(Span::raw(" ".repeat(COLUMN_GAP)));
            }
            match column.align {
                Align::Left => {
                    spans.extend(cell.iter().cloned());
                    spans.push(Span::raw(pad));
                }
                Align::Right => {
                    spans.push(Span::raw(pad));
                    spans.extend(cell.iter().cloned());
                }
            }
        }
        Line::from(spans)
    }
}

fn cell_width(cell: &[Span<'static>]) -> usize {
    let mut width = 0;
    for span in cell {
        width += span.width();
    }
    width
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(text: &str) -> Cell {
        vec![Span::raw(text.to_string())]
    }

    fn sizes() -> Table {
        Table {
            columns: vec![
                Column { heading: "SIZE".to_string(), align: Align::Right },
                Column { heading: "NAME".to_string(), align: Align::Left },
            ],
            rows: vec![
                vec![text("10.0 KiB"), text("notes.txt")],
                vec![text("3 B"), text("a")],
            ],
        }
    }

    fn drawn(table: &Table) -> Vec<String> {
        let lines = table.to_text(&Theme::bare()).lines;
        let mut drawn = Vec::new();
        for line in lines {
            drawn.push(line.to_string().trim_end().to_string());
        }
        drawn
    }

    // every column is as wide as its widest cell, and a right column lines its cells up on the right
    #[test]
    fn layout() {
        assert_eq!(drawn(&sizes()), ["      SIZE  NAME", "  10.0 KiB  notes.txt", "       3 B  a"]);
    }

    // a heading wider than its cells sets the column's width
    #[test]
    fn wide_heading() {
        let table = Table {
            columns: vec![
                Column { heading: "TRACKS".to_string(), align: Align::Right },
                Column { heading: "NAME".to_string(), align: Align::Left },
            ],
            rows: vec![vec![text("36"), text("a")]],
        };

        assert_eq!(drawn(&table), ["  TRACKS  NAME", "      36  a"]);
    }

    // a table with no rows is its headings alone
    #[test]
    fn no_rows() {
        let table = Table { columns: sizes().columns, rows: Vec::new() };

        assert_eq!(drawn(&table), ["  SIZE  NAME"]);
    }
}
