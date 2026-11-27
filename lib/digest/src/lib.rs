//! The hash pass over a payload: its SHA-256 and a short check for each block

#![deny(unsafe_code)]

pub mod content_digest;
pub mod errors;
pub mod types;
