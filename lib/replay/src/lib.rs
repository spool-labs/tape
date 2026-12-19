//! Block parsing library for Tapedrive.
//!
//! This crate provides shared block parsing functionality for extracting
//! Tapedrive instructions and events from Solana blocks.
//!
//! The program emits an event by calling its own `Event` instruction, so an
//! event is an inner instruction directly under the instruction that emitted
//! it. Nothing here reads a transaction's log.
//!
//! # Usage
//!
//! ## Event-only parsing (for UI/monitoring)
//! ```ignore
//! let parsed = tape_replay::parse(&block, profile)?;
//! for event in parsed.events {
//!     // Process events directly
//! }
//! ```
//!
//! ## Instruction parsing with event merging (for node operation)
//! ```ignore
//! let merged = tape_replay::parse_and_merge(&block, profile)?;
//! for instruction in merged {
//!     // Process instructions with embedded events
//! }
//! ```
//!
//! ## The events of one transaction (for a client reading its own)
//! ```ignore
//! let events = tape_replay::parse_events(&transaction)?;
//! ```
//!
//! `profile` is the network's erasure code, read from the `System` account.

mod block;
mod capture;
mod error;
mod event;
mod instruction;
mod merge;
pub mod wire;

// Re-export main types and functions
pub use block::{
    pair_events, parse, parse_and_merge, parse_and_merge_with_sources, parse_events,
    PairedInstruction, ParsedBlock, ParsedInstructionWithSource, ParsedTransaction,
};
pub use capture::{capture_block, capture_sourced, CaptureOutput, CapturedEvent, RawTrack};
pub use error::ParseError;
pub use event::{parse_event_data, TapedriveEvent};
pub use instruction::{EmittedInstruction, ParsedInstruction, RawInstruction};
pub use merge::merge;
