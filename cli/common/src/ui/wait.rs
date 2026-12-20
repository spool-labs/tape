//! One line for a call with nothing to count: a reel and what is happening

use std::time::Duration;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::Widget;

use crate::ui::theme::{reel, Theme, FACT_GAP, LEAD_INDENT};

/// A call in flight, and the line that draws it
pub struct Wait {
    /// What the wait is about, drawn as a headline's subject
    subject: Option<String>,
    text: String,
    theme: Theme,
    now: Duration,
}

impl Wait {
    /// Rows a wait takes
    pub const HEIGHT: u16 = 1;

    /// A wait that has just begun
    pub fn new(text: String, theme: Theme) -> Self {
        Self { subject: None, text, theme, now: Duration::ZERO }
    }

    /// A wait on a named thing, laid out as the headline its result will have
    pub fn titled(subject: String, text: String, theme: Theme) -> Self {
        Self { subject: Some(subject), text, theme, now: Duration::ZERO }
    }

    /// Move the wait's clock to `now`, measured from its start
    pub fn tick(&mut self, now: Duration) {
        self.now = now;
    }

    fn line(&self) -> Line<'static> {
        let mut spans = vec![
            Span::raw(" ".repeat(usize::from(LEAD_INDENT))),
            Span::styled(reel(self.now).to_string(), self.theme.moving),
        ];
        match &self.subject {
            Some(subject) => spans.push(Span::styled(format!(" {subject}"), self.theme.strong)),
            None => spans.push(Span::raw(format!(" {}", self.text))),
        }
        // a subject may have nothing to say beside it yet, such as a read's size
        if self.subject.is_some() && !self.text.is_empty() {
            spans.push(Span::raw(format!("{FACT_GAP}{}", self.text)));
        }
        Line::from(spans)
    }
}

impl Widget for &Wait {
    fn render(self, area: Rect, buffer: &mut Buffer) {
        self.line().render(area, buffer);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // the line carries the reel and the text
    #[test]
    fn line() {
        let mut wait = Wait::new("reserving 1.00 GiB for 1y".to_string(), Theme::bare());

        wait.tick(Duration::from_millis(2_100));

        assert_eq!(wait.line().to_string(), "  ◓ reserving 1.00 GiB for 1y");
    }

    // a titled wait reads as the headline of the result to come
    #[test]
    fn titled() {
        let mut wait = Wait::titled("photo.jpg".to_string(), "3.20 MiB".to_string(), Theme::bare());

        wait.tick(Duration::from_millis(800));

        assert_eq!(wait.line().to_string(), "  ◑ photo.jpg   3.20 MiB");
    }

    // a titled wait with nothing beside its subject is the subject alone
    #[test]
    fn bare_title() {
        let mut wait = Wait::titled("back.bin".to_string(), String::new(), Theme::bare());

        wait.tick(Duration::from_millis(800));

        assert_eq!(wait.line().to_string(), "  ◑ back.bin");
    }
}
