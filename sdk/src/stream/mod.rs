//! Stream-level API for multi-track storage.
//!
//! Large byte streams are split into chunk tracks, each stored separately on a
//! single tape. A manifest track is written last to record chunk layout for
//! reassembly during reads.

pub(crate) mod encrypting_reader;
pub mod error;
pub mod manifest;
mod pace;
pub mod read;
pub mod receipt;
pub mod write;
