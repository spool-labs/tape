//! A step of a transfer with the time it happened, as a trace file holds it

use std::time::Duration;

use serde::{Deserialize, Serialize};

use tape_sdk::progress::Step;

/// One step, and how long into the transfer it happened
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Cue {
    pub at: Duration,
    pub step: Step,
}
