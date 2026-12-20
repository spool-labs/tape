//! Styled rows written out as terminal text

use std::io::{self, Write};

use crossterm::queue;
use crossterm::style::{Attribute, Color as TerminalColor, Print, SetAttribute, SetForegroundColor};
use ratatui::buffer::{Buffer, Cell};
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier};
use ratatui::text::{Span, Text};
use ratatui::widgets::Widget;

const BLANK: &str = " ";

/// The color and weight text is being written in
#[derive(Clone, Copy, Eq, PartialEq)]
struct Ink {
    color: Color,
    modifier: Modifier,
}

impl Ink {
    const PLAIN: Self = Self { color: Color::Reset, modifier: Modifier::empty() };

    fn of(cell: &Cell) -> Self {
        Self { color: cell.fg, modifier: cell.modifier }
    }

    fn write(&self, out: &mut Vec<u8>) -> io::Result<()> {
        queue!(out, SetAttribute(Attribute::Reset))?;
        if self.color != Color::Reset {
            queue!(out, SetForegroundColor(TerminalColor::from(self.color)))?;
        }
        if self.modifier.contains(Modifier::BOLD) {
            queue!(out, SetAttribute(Attribute::Bold))?;
        }
        if self.modifier.contains(Modifier::DIM) {
            queue!(out, SetAttribute(Attribute::Dim))?;
        }
        Ok(())
    }
}

/// Write one row of `buffer` as styled text, without its trailing blanks
pub fn paint_row(buffer: &Buffer, row: u16, out: &mut Vec<u8>) -> io::Result<()> {
    let mut ink = Ink::PLAIN;
    // a wide symbol fills the cells after it, which hold nothing of their own
    let mut covered = 0;

    for column in buffer.area.left()..inked_end(buffer, row) {
        let Some(cell) = buffer.cell((column, row)) else {
            continue;
        };
        if covered > 0 {
            covered -= 1;
            continue;
        }
        if Ink::of(cell) != ink {
            ink = Ink::of(cell);
            ink.write(out)?;
        }
        queue!(out, Print(cell.symbol()))?;
        covered = Span::raw(cell.symbol()).width().saturating_sub(1);
    }

    if ink != Ink::PLAIN {
        queue!(out, SetAttribute(Attribute::Reset))?;
    }
    Ok(())
}

/// Print every row of `buffer` on its own line
pub fn print_buffer<Output: Write>(output: &mut Output, buffer: &Buffer) -> io::Result<()> {
    let mut out = Vec::new();
    for row in buffer.area.top()..buffer.area.bottom() {
        paint_row(buffer, row, &mut out)?;
        out.push(b'\n');
    }
    output.write_all(&out)?;
    output.flush()
}

/// Print styled lines, each as wide as its own text
pub fn print_text<Output: Write>(output: &mut Output, text: &Text<'static>) -> io::Result<()> {
    let width = u16::try_from(text.width()).unwrap_or(u16::MAX);
    let height = u16::try_from(text.height()).unwrap_or(u16::MAX);
    let area = Rect::new(0, 0, width, height);
    let mut buffer = Buffer::empty(area);
    text.render(area, &mut buffer);
    print_buffer(output, &buffer)
}

/// The column after the last one of a row that holds a symbol
fn inked_end(buffer: &Buffer, row: u16) -> u16 {
    let mut end = buffer.area.left();
    for column in buffer.area.left()..buffer.area.right() {
        let is_inked = buffer.cell((column, row)).is_some_and(|cell| cell.symbol() != BLANK);
        if is_inked {
            end = column + 1;
        }
    }
    end
}

#[cfg(test)]
mod tests {
    use ratatui::style::Style;
    use ratatui::text::Line;

    use super::*;

    fn painted(line: Line<'static>, width: u16) -> String {
        let area = Rect::new(0, 0, width, 1);
        let mut buffer = Buffer::empty(area);
        line.render(area, &mut buffer);
        let mut out = Vec::new();
        paint_row(&buffer, 0, &mut out).expect("paint into memory");
        String::from_utf8(out).expect("utf8")
    }

    // unstyled text comes out as itself, with the blanks after it dropped
    #[test]
    fn plain_row() {
        let text = painted(Line::raw("  done"), 20);

        assert_eq!(text, "  done");
    }

    // a styled run opens with its color and the row ends reset
    #[test]
    fn styled_row() {
        let line = Line::from(vec![
            Span::raw("ok "),
            Span::styled("9xQe", Style::new().fg(Color::Indexed(39))),
        ]);

        let text = painted(line, 20);

        assert_eq!(text, "ok \x1b[0m\x1b[38;5;39m9xQe\x1b[0m");
    }

    // a wide symbol is written once and the cell it covers is skipped
    #[test]
    fn wide_symbol() {
        let text = painted(Line::raw("磁带 ok"), 20);

        assert_eq!(text, "磁带 ok");
    }

    // text prints one line per row, as wide as its longest line
    #[test]
    fn text_lines() {
        let text = Text::from(vec![Line::raw("first"), Line::raw("  second")]);
        let mut out = Vec::new();

        print_text(&mut out, &text).expect("print into memory");

        assert_eq!(String::from_utf8(out).expect("utf8"), "first\n  second\n");
    }
}
