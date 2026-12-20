//! How one run of a CLI talks to its terminal: live or plain

use std::env;
use std::future::Future;
use std::io::{self, stderr, stdout, IsTerminal, Stderr};
use std::time::Duration;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::Text;
use ratatui::widgets::Widget;
use tokio::time::{interval_at, Instant, MissedTickBehavior};

use crate::output::{emit, CliOutput, OutputFormat};
use crate::ui::failure::{hint_lines, Failure};
use crate::ui::logs::Logs;
use crate::ui::paint::print_text;
use crate::ui::styled::Styled;
use crate::ui::surface::{live_columns, Surface};
use crate::ui::theme::{Depth, Theme, FRAME};
use crate::ui::wait::Wait;

/// Set to anything, this turns the live views off
const PLAIN_VARIABLE: &str = "TAPE_PLAIN";

/// Build systems set this, and none of them is a person watching a terminal
const BUILD_VARIABLE: &str = "CI";

const TERMINAL_VARIABLE: &str = "TERM";

/// A terminal that takes text and nothing else
const DUMB_TERMINAL: &str = "dumb";

/// A call that answers within this draws no wait line
const WAIT_DELAY: Duration = Duration::from_millis(150);

/// The CLI's terminal for one run
#[derive(Clone)]
pub struct Console {
    is_live: bool,
    is_styled: bool,
    depth: Depth,
    logs: Logs,
}

impl Console {
    /// Read how this run should talk to its terminal
    ///
    /// `is_plain` is the command line asking for plain output. The
    /// environment can ask too, and a stream that is no terminal is always plain.
    pub fn detect(is_plain: bool) -> Self {
        let is_dumb = env::var(TERMINAL_VARIABLE).is_ok_and(|terminal| terminal == DUMB_TERMINAL);
        let is_plain = is_plain
            || is_dumb
            || env::var_os(PLAIN_VARIABLE).is_some()
            || env::var_os(BUILD_VARIABLE).is_some();

        Self {
            is_live: !is_plain && stderr().is_terminal(),
            is_styled: !is_plain && stdout().is_terminal(),
            depth: Depth::detect(),
            logs: Logs::default(),
        }
    }

    /// This console with its live views off, for a config file that asks for plain output
    pub fn plain(mut self) -> Self {
        self.is_live = false;
        self.is_styled = false;
        self
    }

    /// Where log lines go, which keeps them out of a live region
    pub fn logs(&self) -> Logs {
        self.logs.clone()
    }

    /// Whether waits and live regions draw on stderr
    pub fn is_live(&self) -> bool {
        self.is_live
    }

    /// Whether results print styled, in place of plain text
    pub fn is_styled(&self) -> bool {
        self.is_styled
    }

    /// The detected terminal color depth
    pub fn depth(&self) -> Depth {
        self.depth
    }

    /// The styles of what prints on stdout
    pub fn print_theme(&self) -> Theme {
        match self.is_styled {
            true => Theme::new(self.depth),
            false => Theme::bare(),
        }
    }

    /// Print a result: styled on a live terminal, as its plain text or JSON anywhere else
    pub fn show<Output>(&self, output: &Output, format: OutputFormat) -> anyhow::Result<()>
    where
        Output: CliOutput + Styled,
    {
        if !self.is_styled || format == OutputFormat::Json {
            return emit(output, format);
        }
        print_text(&mut stdout(), &output.styled(&self.print_theme()))?;
        Ok(())
    }

    /// Print why a command failed, under whatever its live region left
    pub fn report(&self, failure: &Failure) -> io::Result<()> {
        print_text(&mut stderr(), &failure.to_text(&Theme::new(self.depth)))
    }

    /// Print a hint under whatever a stopped command left, where a person is watching
    pub fn hint(&self, hint: &str) -> io::Result<()> {
        if !self.is_live {
            return Ok(());
        }
        let lines = hint_lines(hint, &Theme::new(self.depth));
        print_text(&mut stderr(), &Text::from(lines))
    }

    /// Run `work` with a wait line beside it, where there is a terminal to draw on
    pub async fn waiting<Work: Future>(&self, text: &str, work: Work) -> Work::Output {
        if !self.is_live {
            return work.await;
        }
        let mut surface = Surface::new(stderr());
        let mut wait = Wait::new(text.to_string(), Theme::new(self.depth));
        let started = Instant::now();
        let mut frames = interval_at(started + WAIT_DELAY, FRAME);
        frames.set_missed_tick_behavior(MissedTickBehavior::Skip);
        self.logs.hold();
        tokio::pin!(work);

        let output = loop {
            tokio::select! {
                // Safe: the work is pinned outside the loop, so a tick that wins leaves it where it was
                output = &mut work => break output,
                // Safe: a tick holds nothing, and a missed one only delays a frame
                _ = frames.tick() => self.draw_wait(&mut surface, &mut wait, started.elapsed()),
            }
        };
        // the result prints next, whatever became of the wait line
        let _ = surface.clear();
        let _ = self.logs.release();
        output
    }

    // a wait line that can't be drawn costs the call nothing, so its errors stop here
    fn draw_wait(&self, surface: &mut Surface<Stderr>, wait: &mut Wait, elapsed: Duration) {
        let kept = self.logs.take();
        if !kept.is_empty() {
            let _ = surface.print_above(&kept);
        }
        wait.tick(elapsed);
        let area = Rect::new(0, 0, live_columns(), Wait::HEIGHT);
        let mut buffer = Buffer::empty(area);
        (&*wait).render(area, &mut buffer);
        let _ = surface.draw(&buffer);
    }
}
