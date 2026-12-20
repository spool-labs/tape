//! What a failed command leaves behind: what failed, why, and what to try

use ratatui::text::{Line, Span, Text};

use crate::ui::theme::{Theme, BODY_INDENT, FAILED, LEAD_INDENT};

const HINT_LABEL: &str = "hint  ";

/// A command that did not finish
pub struct Failure {
    /// What failed, such as `write failed after 14.2s`
    pub headline: String,
    /// The error as the command reported it
    pub cause: String,
    /// What the user can do about it
    pub hint: Option<String>,
}

impl Failure {
    /// Lay the failure out as styled lines
    pub fn to_text(&self, theme: &Theme) -> Text<'static> {
        let lead = " ".repeat(usize::from(LEAD_INDENT));
        let body = " ".repeat(usize::from(BODY_INDENT));

        let mut lines = vec![
            Line::from(Span::styled(format!("{lead}{FAILED} {}", self.headline), theme.trouble)),
            Line::from(Span::raw(format!("{body}{}", self.cause))),
        ];
        if let Some(hint) = &self.hint {
            lines.push(hint_line(hint, theme));
        }
        Text::from(lines)
    }
}

/// A hint on a line of its own, as it reads under a failure
pub fn hint_line(hint: &str, theme: &Theme) -> Line<'static> {
    let body = " ".repeat(usize::from(BODY_INDENT));
    Line::from(vec![
        Span::styled(format!("{body}{HINT_LABEL}"), theme.dim),
        Span::raw(hint.to_string()),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    // a headline, the cause, then the hint when there is one
    #[test]
    fn layout() {
        let failure = Failure {
            headline: "write failed after 14.2s".to_string(),
            cause: "rpc: 429 Too Many Requests".to_string(),
            hint: Some("pass --url to use your own RPC".to_string()),
        };

        let text = failure.to_text(&Theme::bare());

        let lines: Vec<String> = text.lines.iter().map(Line::to_string).collect();
        assert_eq!(
            lines,
            [
                "  ✗ write failed after 14.2s",
                "    rpc: 429 Too Many Requests",
                "    hint  pass --url to use your own RPC",
            ]
        );
    }

    // no hint, no third line
    #[test]
    fn no_hint() {
        let failure = Failure {
            headline: "read failed after 2.0s".to_string(),
            cause: "sdk: read track: not found".to_string(),
            hint: None,
        };

        assert_eq!(failure.to_text(&Theme::bare()).lines.len(), 2);
    }
}
