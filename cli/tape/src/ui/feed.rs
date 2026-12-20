//! What a running transfer tells its screen

use std::time::Instant;

use tokio::sync::mpsc::UnboundedSender;

use tape_core::thresholds::NetworkParams;
use tape_sdk::progress::{Progress, Step};

use crate::ui::cue::Cue;

/// One thing a transfer tells its screen
pub enum Signal {
    /// The network's settings are known, so a deck can be drawn
    Begin(NetworkParams),
    /// The SDK reported a step
    Step(Cue),
    /// The transfer is over
    End { is_ok: bool },
}

/// The sending half of a transfer's view, which the command and the SDK hold
pub struct Feed {
    sender: UnboundedSender<Signal>,
    started: Instant,
}

impl Feed {
    /// A feed whose steps are timed from `started`
    pub fn new(sender: UnboundedSender<Signal>, started: Instant) -> Self {
        Self { sender, started }
    }

    /// Tell the screen the network's settings
    pub fn begin(&self, params: NetworkParams) {
        self.send(Signal::Begin(params));
    }

    /// Tell the screen the transfer is over
    pub fn end(&self, is_ok: bool) {
        self.send(Signal::End { is_ok });
    }

    // a screen that has already closed has nothing left to draw, so its feed goes quiet
    fn send(&self, signal: Signal) {
        let _ = self.sender.send(signal);
    }
}

impl Progress for Feed {
    fn report(&self, step: Step) {
        self.send(Signal::Step(Cue { at: self.started.elapsed(), step }));
    }
}
