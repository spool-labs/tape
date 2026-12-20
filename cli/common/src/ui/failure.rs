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

        let mut lines = vec![Line::from(Span::styled(
            format!("{lead}{FAILED} {}", self.headline),
            theme.trouble,
        ))];
        for cause_line in self.cause.split('\n') {
            let cause_line = cause_line.trim_end_matches('\r');
            lines.push(Line::from(Span::raw(format!("{body}{cause_line}"))));
        }
        if let Some(hint) = &self.hint {
            lines.extend(hint_lines(hint, theme));
        }
        Text::from(lines)
    }
}

/// A single-line hint, as it reads under a failure.
///
/// For multi-line hints, prefer [`hint_lines`].
pub fn hint_line(hint: &str, theme: &Theme) -> Line<'static> {
    let body = " ".repeat(usize::from(BODY_INDENT));
    let first = hint.split('\n').next().unwrap_or_default().trim_end_matches('\r');
    Line::from(vec![
        Span::styled(format!("{body}{HINT_LABEL}"), theme.dim),
        Span::raw(first.to_string()),
    ])
}

/// A hint split across lines, with continuation lines aligned under the hint text.
pub fn hint_lines(hint: &str, theme: &Theme) -> Vec<Line<'static>> {
    let body = " ".repeat(usize::from(BODY_INDENT));
    let continuation = " ".repeat(usize::from(BODY_INDENT) + HINT_LABEL.len());
    let mut parts = hint.split('\n');
    let first = parts.next().unwrap_or_default().trim_end_matches('\r');

    let mut lines = vec![Line::from(vec![
        Span::styled(format!("{body}{HINT_LABEL}"), theme.dim),
        Span::raw(first.to_string()),
    ])];
    for rest in parts {
        let rest = rest.trim_end_matches('\r');
        lines.push(Line::from(Span::raw(format!("{continuation}{rest}"))));
    }
    lines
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
            cause: "not found".to_string(),
            hint: None,
        };

        assert_eq!(failure.to_text(&Theme::bare()).lines.len(), 2);
    }

    // multi-line causes and hints each become their own indented ratatui Line
    #[test]
    fn multiline_cause_and_hint() {
        let failure = Failure {
            headline: "write failed after 3.1s".to_string(),
            cause: "first cause line\nsecond cause line".to_string(),
            hint: Some("first hint line\nsecond hint line".to_string()),
        };

        let text = failure.to_text(&Theme::bare());
        let lines: Vec<String> = text.lines.iter().map(Line::to_string).collect();
        assert_eq!(
            lines,
            [
                "  ✗ write failed after 3.1s",
                "    first cause line",
                "    second cause line",
                "    hint  first hint line",
                "          second hint line",
            ]
        );
        assert!(lines.iter().all(|l| !l.contains('\n')));
    }
}
