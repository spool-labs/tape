//! The drawing half of a transfer's view
//!
//! A screen follows what its feed sends. On a terminal it draws a wait until
//! the transfer is planned and a deck from then on. With a trace file set it
//! also writes every step there, drawn or not.

use std::fs::File;
use std::future::Future;
use std::io::{self, BufWriter, Stderr, Write};

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::widgets::Widget;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{interval, Instant, MissedTickBehavior};
use tracing::warn;

use tape_core::thresholds::NetworkParams;
use tape_core::types::StorageUnits;
use tape_sdk::progress::Step;

use crate::ui::cue::Cue;
use crate::ui::deck::Deck;
use crate::ui::feed::{Feed, Signal};
use crate::ui::format::format_size;
use crate::ui::logs::Logs;
use crate::ui::surface::{live_columns, Surface};
use crate::ui::theme::{Theme, FRAME};
use crate::ui::wait::Wait;

enum View {
    Wait(Wait),
    Deck(Box<Deck>),
}

/// What a screen needs beyond its feed
pub struct ScreenParts {
    pub title: String,
    /// The transfer's size, where it is known before the transfer starts
    pub size: Option<StorageUnits>,
    pub theme: Theme,
    /// The live region, when stderr is a terminal
    pub surface: Option<Surface<Stderr>>,
    pub logs: Logs,
    /// Every step is written here, when the run asked for a trace
    pub trace: Option<BufWriter<File>>,
}

/// A transfer as its command's terminal sees it
pub struct Screen {
    receiver: UnboundedReceiver<Signal>,
    started: Instant,
    parts: ScreenParts,

    params: Option<NetworkParams>,
    view: View,
    /// Whether the transfer succeeded, once it is over
    ending: Option<bool>,
}

impl Screen {
    /// A screen that follows `receiver`, its clock starting at `started`
    pub fn new(receiver: UnboundedReceiver<Signal>, started: Instant, parts: ScreenParts) -> Self {
        let size = parts.size.map(format_size).unwrap_or_default();
        let wait = Wait::titled(parts.title.to_string(), size, parts.theme);
        Self {
            receiver,
            started,
            parts,
            params: None,
            view: View::Wait(wait),
            ending: None,
        }
    }

    /// Run a transfer's `work` with this screen beside it, and tell the screen how the work ended
    ///
    /// The work's own result stands whatever became of the terminal.
    pub async fn follow<Work, Output, Failure>(self, feed: &Feed, work: Work) -> Result<Output, Failure>
    where
        Work: Future<Output = Result<Output, Failure>>,
    {
        let work = async {
            let result = work.await;
            feed.end(result.is_ok());
            result
        };
        let (result, drawn) = tokio::join!(work, self.run());
        if let Err(error) = drawn {
            warn!(%error, "could not draw the transfer");
        }
        result
    }

    /// Follow the transfer until it ends, drawing it where there is a terminal
    pub async fn run(mut self) -> io::Result<()> {
        let is_drawn = self.parts.surface.is_some();
        if is_drawn {
            self.parts.logs.hold();
        }
        let mut frames = interval(FRAME);
        frames.set_missed_tick_behavior(MissedTickBehavior::Skip);

        while !self.is_over() {
            tokio::select! {
                // Safe: recv is cancellation-safe, and a signal leaves the channel only when this branch runs
                signal = self.receiver.recv() => self.take(signal)?,
                // Safe: a tick holds nothing, and a missed one only delays a frame
                _ = frames.tick(), if is_drawn => self.frame()?,
            }
        }
        self.close()
    }

    fn is_over(&self) -> bool {
        if self.ending.is_none() {
            return false;
        }
        match &self.view {
            View::Wait(_) => true,
            View::Deck(deck) => self.parts.surface.is_none() || deck.is_settled(),
        }
    }

    fn take(&mut self, signal: Option<Signal>) -> io::Result<()> {
        match signal {
            Some(Signal::Begin(params)) => self.params = Some(params),
            Some(Signal::Step(cue)) => self.step(&cue)?,
            Some(Signal::End { is_ok }) => self.end(is_ok),
            // every feed is gone with no word of how the transfer ended
            None => self.end(false),
        }
        Ok(())
    }

    fn step(&mut self, cue: &Cue) -> io::Result<()> {
        if let Some(trace) = &mut self.parts.trace {
            serde_json::to_writer(&mut *trace, cue)?;
            trace.write_all(b"\n")?;
        }
        if matches!(cue.step, Step::Planned { .. }) {
            self.open_deck();
        }
        if let View::Deck(deck) = &mut self.view {
            deck.apply(&cue.step);
        }
        Ok(())
    }

    /// Swap the wait for a deck, once the transfer is planned on a network whose settings are known
    fn open_deck(&mut self) {
        let Some(params) = self.params else {
            return;
        };
        if self.parts.surface.is_some() && matches!(self.view, View::Wait(_)) {
            let deck = Deck::new(self.parts.title.to_string(), params, self.parts.theme);
            self.view = View::Deck(Box::new(deck));
        }
    }

    fn end(&mut self, is_ok: bool) {
        self.ending = Some(is_ok);
        if let View::Deck(deck) = &mut self.view {
            match is_ok {
                true => deck.finish(),
                false => deck.fail(),
            }
        }
    }

    fn frame(&mut self) -> io::Result<()> {
        let Some(surface) = &mut self.parts.surface else {
            return Ok(());
        };
        let kept = self.parts.logs.take();
        if !kept.is_empty() {
            surface.print_above(&kept)?;
        }

        let now = self.started.elapsed();
        let width = live_columns().min(Deck::WIDTH);
        let buffer = match &mut self.view {
            View::Wait(wait) => {
                wait.tick(now);
                render(&*wait, width, Wait::HEIGHT)
            }
            View::Deck(deck) => {
                deck.tick(now);
                render(&**deck, width, Deck::height(width))
            }
        };
        surface.draw(&buffer)
    }

    /// Leave a failed deck in the scrollback, and clear anything else for the result to take its place
    fn close(mut self) -> io::Result<()> {
        if let Some(trace) = &mut self.parts.trace {
            trace.flush()?;
        }
        self.frame()?;

        let is_failed_deck = matches!(self.view, View::Deck(_)) && self.ending == Some(false);
        if let Some(surface) = &mut self.parts.surface {
            match is_failed_deck {
                true => surface.freeze()?,
                false => surface.clear()?,
            }
            self.parts.logs.release()?;
        }
        Ok(())
    }
}

fn render<Drawn: Widget>(view: Drawn, width: u16, height: u16) -> Buffer {
    let area = Rect::new(0, 0, width, height);
    let mut buffer = Buffer::empty(area);
    view.render(area, &mut buffer);
    buffer
}
