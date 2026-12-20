//! Results a live terminal prints as styled lines

use ratatui::text::Text;

use crate::ui::theme::Theme;

/// A command's result as a live terminal prints it
///
/// The plain form stays `CliOutput::print_text`. A result with nothing to add
/// to what its command already printed, such as a read to stdout, gives no lines.
pub trait Styled {
    fn styled(&self, theme: &Theme) -> Text<'static>;
}
