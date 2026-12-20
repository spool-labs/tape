//! Output format abstraction. Every command returns a value implementing
//! [`CliOutput`]; [`emit`] prints it either as human-readable text or as
//! pretty JSON depending on `--output`.

use clap::ValueEnum;
use ratatui::text::Text;
use serde::Serialize;

use crate::ui::receipt::Receipt;
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Default)]
#[clap(rename_all = "lowercase")]
pub enum OutputFormat {
    #[default]
    Text,
    Json,
}

/// A command's result. Must be `Serialize` so JSON mode works, and must
/// provide a human-readable rendering so text mode works.
pub trait CliOutput: Serialize {
    /// Write the human-readable form to stdout. Only called when the user
    /// asked for `--output text` (the default).
    fn print_text(&self);
}

pub fn emit<T: CliOutput>(value: &T, format: OutputFormat) -> anyhow::Result<()> {
    match format {
        OutputFormat::Json => {
            let s = serde_json::to_string_pretty(value)?;
            println!("{s}");
        }
        OutputFormat::Text => {
            value.print_text();
        }
    }
    Ok(())
}

/// Convenience: a command that just succeeded with a user-facing message.
/// JSON mode emits `{"ok": true, "message": "..."}` so scripts can parse.
#[derive(Serialize)]
pub struct OkMessage {
    pub ok: bool,
    pub message: String,
}

impl OkMessage {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
        }
    }
}

impl CliOutput for OkMessage {
    fn print_text(&self) {
        println!("{}", self.message);
    }
}

impl Styled for OkMessage {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        Receipt {
            headline: self.message.clone(),
            facts: Vec::new(),
            rows: Vec::new(),
        }
        .to_text(theme)
    }
}

#[cfg(test)]
mod tests {
    use ratatui::text::Line;

    use super::*;

    #[test]
    fn ok_message_styled_receipt() {
        let msg = OkMessage::new("node registered");
        let text = msg.styled(&Theme::bare());
        let lines: Vec<String> = text.lines.iter().map(Line::to_string).collect();
        assert_eq!(lines, ["  ✓ node registered"]);
    }
}
