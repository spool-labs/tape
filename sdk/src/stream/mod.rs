//! Stream-level API for multi-track storage.
//!
//! Large byte streams are split into chunk tracks, each stored separately on a
//! single tape. A manifest track is written last to record chunk layout for
//! reassembly during reads.

pub(crate) mod certify;
pub mod error;
pub(crate) mod layout;
pub mod manifest;
pub(crate) mod mirror;
mod pace;
mod pipeline;
pub(crate) mod privacy;
pub mod read;
pub mod receipt;
pub mod write;
