//! A few lines drawn in place under the prompt
//!
//! Every move is relative to where the last frame ended, so the surface never
//! asks the terminal where the cursor is. That query goes out on stdout, which
//! may be a pipe carrying a read's payload.

use std::io::{self, Write};

use crossterm::cursor::{Hide, MoveToColumn, MoveUp, Show};
use crossterm::queue;
use crossterm::terminal::{self, BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate};
use ratatui::buffer::Buffer;

use crate::ui::paint::paint_row;

const NEW_LINE: &[u8] = b"\r\n";

/// Columns a view gets when the terminal's width can't be read
const FALLBACK_COLUMNS: u16 = 80;

/// Columns a live view can draw in: the terminal's, short of its last
pub fn live_columns() -> u16 {
    let columns = terminal::size().map(|(columns, _)| columns).unwrap_or(FALLBACK_COLUMNS);
    columns.saturating_sub(1)
}

/// The live region of one command, on the stream it draws to
pub struct Surface<Output: Write> {
    output: Output,
    /// Rows the last frame left on screen
    height: u16,
    is_cursor_hidden: bool,
}

impl<Output: Write> Surface<Output> {
    /// A surface with nothing drawn yet
    pub fn new(output: Output) -> Self {
        Self { output, height: 0, is_cursor_hidden: false }
    }

    /// Draw `buffer` over the last frame
    pub fn draw(&mut self, buffer: &Buffer) -> io::Result<()> {
        let mut out = Vec::new();
        queue!(out, BeginSynchronizedUpdate)?;
        if !self.is_cursor_hidden {
            queue!(out, Hide)?;
            self.is_cursor_hidden = true;
        }
        self.rewind(&mut out)?;

        for row in buffer.area.top()..buffer.area.bottom() {
            if row > buffer.area.top() {
                out.extend_from_slice(NEW_LINE);
            }
            paint_row(buffer, row, &mut out)?;
            queue!(out, Clear(ClearType::UntilNewLine))?;
        }
        if buffer.area.height < self.height {
            queue!(out, Clear(ClearType::FromCursorDown))?;
        }
        queue!(out, EndSynchronizedUpdate)?;

        self.height = buffer.area.height;
        self.flush(&out)
    }

    /// Print whole lines above the region, which the next frame draws under them
    pub fn print_above(&mut self, lines: &[u8]) -> io::Result<()> {
        let mut out = Vec::new();
        self.erase(&mut out)?;
        out.extend_from_slice(lines);

        self.height = 0;
        self.flush(&out)
    }

    /// Erase the region and leave the cursor where the region began
    pub fn clear(&mut self) -> io::Result<()> {
        let mut out = Vec::new();
        self.erase(&mut out)?;
        self.show(&mut out)?;

        self.height = 0;
        self.flush(&out)
    }

    /// Leave the last frame in the scrollback and put the cursor under it
    pub fn freeze(&mut self) -> io::Result<()> {
        let mut out = Vec::new();
        if self.height > 0 {
            out.extend_from_slice(NEW_LINE);
        }
        self.show(&mut out)?;

        self.height = 0;
        self.flush(&out)
    }

    /// Move to the first column of the region's first row
    fn rewind(&self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.height == 0 {
            return Ok(());
        }
        queue!(out, MoveToColumn(0))?;
        // a move of zero rows still moves one on some terminals
        if self.height > 1 {
            queue!(out, MoveUp(self.height - 1))?;
        }
        Ok(())
    }

    fn erase(&self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.height == 0 {
            return Ok(());
        }
        self.rewind(out)?;
        queue!(out, Clear(ClearType::FromCursorDown))
    }

    fn show(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.is_cursor_hidden {
            queue!(out, Show)?;
            self.is_cursor_hidden = false;
        }
        Ok(())
    }

    fn flush(&mut self, out: &[u8]) -> io::Result<()> {
        if out.is_empty() {
            return Ok(());
        }
        self.output.write_all(out)?;
        self.output.flush()
    }
}

// A command that ends early, by an error, Ctrl-C or a panic, still hands the cursor back.
impl<Output: Write> Drop for Surface<Output> {
    fn drop(&mut self) {
        let _ = self.freeze();
    }
}

#[cfg(test)]
mod tests {
    use ratatui::layout::Rect;
    use ratatui::text::Line;
    use ratatui::widgets::Widget;

    use super::*;

    const HIDE: &str = "\x1b[?25l";
    const SHOW: &str = "\x1b[?25h";
    const UP_TWO: &str = "\x1b[2A";
    const CLEAR_DOWN: &str = "\x1b[J";

    fn frame(lines: &[&str]) -> Buffer {
        let area = Rect::new(0, 0, 20, lines.len() as u16);
        let mut buffer = Buffer::empty(area);
        for (row, line) in lines.iter().enumerate() {
            Line::raw(*line).render(Rect::new(0, row as u16, 20, 1), &mut buffer);
        }
        buffer
    }

    fn written(surface: &mut Surface<Vec<u8>>) -> String {
        let text = String::from_utf8(surface.output.clone()).expect("utf8");
        surface.output.clear();
        text
    }

    // the first frame hides the cursor and moves nowhere
    #[test]
    fn first_frame() {
        let mut surface = Surface::new(Vec::new());

        surface.draw(&frame(&["one", "two", "three"])).expect("draw");

        let text = written(&mut surface);
        assert!(text.contains(HIDE));
        assert!(!text.contains(UP_TWO));
        assert!(text.contains("one\x1b[K\r\ntwo\x1b[K\r\nthree\x1b[K"));
    }

    // a later frame climbs back to the region's first row
    #[test]
    fn next_frame() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one", "two", "three"])).expect("draw");
        written(&mut surface);

        surface.draw(&frame(&["uno", "dos", "tres"])).expect("draw");

        let text = written(&mut surface);
        assert!(text.contains(UP_TWO));
        assert!(!text.contains(HIDE));
    }

    // a shorter frame erases the rows the taller one left
    #[test]
    fn shorter_frame() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one", "two", "three"])).expect("draw");
        written(&mut surface);

        surface.draw(&frame(&["only"])).expect("draw");

        assert!(written(&mut surface).contains(CLEAR_DOWN));
    }

    // lines printed above replace the region, and the next frame starts under them
    #[test]
    fn lines_above() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one", "two", "three"])).expect("draw");
        written(&mut surface);

        surface.print_above(b"warn: slow owner\n").expect("print");
        let printed = written(&mut surface);
        surface.draw(&frame(&["one", "two", "three"])).expect("draw");

        assert!(printed.ends_with(&format!("{UP_TWO}{CLEAR_DOWN}warn: slow owner\n")));
        assert!(!written(&mut surface).contains(UP_TWO));
    }

    // clearing erases the region and shows the cursor
    #[test]
    fn clearing() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one", "two", "three"])).expect("draw");
        written(&mut surface);

        surface.clear().expect("clear");

        let text = written(&mut surface);
        assert!(text.contains(UP_TWO));
        assert!(text.contains(CLEAR_DOWN));
        assert!(text.ends_with(SHOW));
    }

    // freezing keeps the frame and moves under it
    #[test]
    fn freezing() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one", "two"])).expect("draw");
        written(&mut surface);

        surface.freeze().expect("freeze");

        assert_eq!(written(&mut surface), format!("\r\n{SHOW}"));
    }

    // the cursor comes back even when lines above were the last thing drawn
    #[test]
    fn cursor_returns() {
        let mut surface = Surface::new(Vec::new());
        surface.draw(&frame(&["one"])).expect("draw");
        surface.print_above(b"warn: slow owner\n").expect("print");
        written(&mut surface);

        surface.freeze().expect("freeze");

        assert_eq!(written(&mut surface), SHOW);
    }

    // a surface that drew nothing writes nothing when it closes
    #[test]
    fn untouched() {
        let mut surface = Surface::new(Vec::new());

        surface.clear().expect("clear");
        surface.freeze().expect("freeze");

        assert!(written(&mut surface).is_empty());
    }
}
