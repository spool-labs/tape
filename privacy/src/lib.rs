//! Client-side encryption for private tracks
//!
//! The crate holds the encrypted file format, the keys that come from one
//! encryption key, the encryption of names, and the share file. It does no
//! file, thread, clock or network work, so the code stays fit for a browser.

#![deny(unsafe_code)]

pub mod file;
pub mod keys;
pub mod names;
pub mod segment;
pub mod share;
#[cfg(test)]
pub mod vectors;
