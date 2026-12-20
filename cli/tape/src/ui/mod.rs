//! Live terminal views: the deck, the wait, the receipt and what they share

pub mod console;
pub mod cue;
pub mod deck;
pub mod feed;
pub mod placement;
pub mod screen;

pub use tape_cli_common::ui::{
    failure, format, logs, meter, paint, receipt, styled, surface, table, theme, wait,
};
