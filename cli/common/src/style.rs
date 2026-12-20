//! Brand-colored output accents, applied sparingly: addresses/IDs in Signal
//! blue, errors in Pulse magenta. Color is emitted only when the target stream
//! is a terminal and `NO_COLOR` is unset, so piped output stays plain.

use std::io::IsTerminal;

const SIGNAL: &str = "\x1b[38;2;1;162;242m"; // #01A2F2
const PULSE: &str = "\x1b[38;2;244;0;153m"; // #F40099
const OXIDE: &str = "\x1b[38;2;254;125;40m"; // #FE7D28
const RESET: &str = "\x1b[0m";

fn paint(text: &str, code: &str, tty: bool) -> String {
    if tty && std::env::var_os("NO_COLOR").is_none() {
        format!("{code}{text}{RESET}")
    } else {
        text.to_string()
    }
}

/// An address or content ID — the value a user copies. Signal blue on a tty.
pub fn id(text: impl AsRef<str>) -> String {
    paint(text.as_ref(), SIGNAL, std::io::stdout().is_terminal())
}

/// An error message. Pulse magenta on a tty (gated on stderr).
pub fn error(text: impl AsRef<str>) -> String {
    paint(text.as_ref(), PULSE, std::io::stderr().is_terminal())
}

fn stdout_color() -> bool {
    std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none()
}

/// Brand-orange wrappers around read-back payload shown to a terminal. Both
/// return "" when stdout is piped/redirected, so the bytes stay exact.
pub fn data_open() -> &'static str {
    if stdout_color() { OXIDE } else { "" }
}

pub fn data_close() -> &'static str {
    if stdout_color() { RESET } else { "" }
}
