//! The palette and glyphs every live view shares
//!
//! One accent, Oxide, marks what is moving or wrong. What has settled is drawn
//! in the terminal's own ink, and gray carries the rest, as on the dashboard.

use std::env;
use std::time::Duration;

use ratatui::style::{Color, Modifier, Style};

/// Level cells from the floor to full, an eighth of a row apart
pub const LEVELS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

/// A cell whose push failed or has just started over
pub const TROUBLE: char = '▒';

/// A reel, a quarter turn per frame
pub const REEL: [char; 4] = ['◐', '◓', '◑', '◒'];

/// The used part of a tape
pub const TAPE_USED: char = '━';

/// The free part of a tape
pub const TAPE_FREE: char = '╌';

/// The mark of a finished command
pub const DONE: char = '✓';

/// The mark of a failed command
pub const FAILED: char = '✗';

/// The mark of the tape in use
pub const ACTIVE: char = '●';

/// Columns before a view's first line
pub const LEAD_INDENT: u16 = 2;

/// Columns before every line under the first
pub const BODY_INDENT: u16 = 4;

/// Blanks between the parts of a headline
pub const FACT_GAP: &str = "   ";

/// Time between two frames of a live view, about twelve a second
pub const FRAME: Duration = Duration::from_millis(80);

/// How long the reel shows one frame
const REEL_FRAME: Duration = Duration::from_millis(120);

const OXIDE: Tint = Tint { red: 0xFE, green: 0x7D, blue: 0x28 };

/// Channel values of the 256-color cube, lowest first
const CUBE_LEVELS: [u8; 6] = [0, 95, 135, 175, 215, 255];

/// The cube's first index in the 256-color table
const CUBE_START: u8 = 16;

/// How many colors the terminal draws
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Depth {
    /// No color: `NO_COLOR` is set
    Mono,
    /// The 256-color table
    Indexed,
    /// 24-bit color
    Full,
}

impl Depth {
    /// Read the depth the environment asks for
    pub fn detect() -> Self {
        if env::var_os("NO_COLOR").is_some() {
            return Self::Mono;
        }
        let is_full = matches!(env::var("COLORTERM").as_deref(), Ok("truecolor" | "24bit"));
        if is_full { Self::Full } else { Self::Indexed }
    }
}

struct Tint {
    red: u8,
    green: u8,
    blue: u8,
}

impl Tint {
    fn style(&self, depth: Depth) -> Style {
        match depth {
            Depth::Mono => Style::new(),
            Depth::Indexed => Style::new().fg(Color::Indexed(self.cube_index())),
            Depth::Full => Style::new().fg(Color::Rgb(self.red, self.green, self.blue)),
        }
    }

    fn cube_index(&self) -> u8 {
        let side = CUBE_LEVELS.len() as u8;
        let red = cube_step(self.red);
        let green = cube_step(self.green);
        let blue = cube_step(self.blue);
        CUBE_START + side * side * red + side * green + blue
    }
}

/// The styles of the things a view can say
#[derive(Clone, Copy, Debug)]
pub struct Theme {
    /// Done: the terminal's own ink
    pub done: Style,
    /// Moving: the accent
    pub moving: Style,
    /// Trouble: the accent again, told apart by its glyph
    pub trouble: Style,
    /// Labels, and what is left: gray
    pub dim: Style,
    /// The subject of a headline
    pub strong: Style,
}

impl Theme {
    /// The palette at a color depth
    pub fn new(depth: Depth) -> Self {
        Self {
            done: Style::new(),
            moving: OXIDE.style(depth),
            trouble: OXIDE.style(depth),
            dim: Style::new().add_modifier(Modifier::DIM),
            strong: Style::new().add_modifier(Modifier::BOLD),
        }
    }

    /// No styling at all, for output that is no terminal
    pub fn bare() -> Self {
        Self {
            done: Style::new(),
            moving: Style::new(),
            trouble: Style::new(),
            dim: Style::new(),
            strong: Style::new(),
        }
    }
}

/// The reel's frame at `now`
pub fn reel(now: Duration) -> char {
    let frame = now.as_millis() / REEL_FRAME.as_millis();
    REEL[(frame % REEL.len() as u128) as usize]
}

fn cube_step(channel: u8) -> u8 {
    let mut nearest = 0;
    for (step, level) in CUBE_LEVELS.iter().enumerate() {
        if level.abs_diff(channel) < CUBE_LEVELS[nearest].abs_diff(channel) {
            nearest = step;
        }
    }
    nearest as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    // a channel lands on the nearest level of the 256-color cube
    #[test]
    fn cube_steps() {
        assert_eq!(cube_step(0x00), 0);
        assert_eq!(cube_step(0x7D), 2);
        assert_eq!(cube_step(0xFE), 5);
    }

    // the accent lands on its nearest entry of the cube
    #[test]
    fn cube_index() {
        assert_eq!(OXIDE.cube_index(), 208);
    }

    // done is the terminal's own ink, and moving and trouble share the accent
    #[test]
    fn one_accent() {
        let theme = Theme::new(Depth::Indexed);

        assert_eq!(theme.done, Style::new());
        assert_eq!(theme.moving, Style::new().fg(Color::Indexed(208)));
        assert_eq!(theme.trouble, theme.moving);
    }

    // the reel turns one frame at a time and comes back around
    #[test]
    fn reel_turns() {
        assert_eq!(reel(Duration::ZERO), '◐');
        assert_eq!(reel(REEL_FRAME), '◓');
        assert_eq!(reel(REEL_FRAME * 4), '◐');
    }

    // a bare theme carries no color and no modifier
    #[test]
    fn bare_theme() {
        let theme = Theme::bare();

        assert_eq!(theme.done, Style::new());
        assert_eq!(theme.dim, Style::new());
    }
}
