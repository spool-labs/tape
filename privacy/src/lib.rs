//! Client-side encryption for private tracks
//!
//! The crate holds the encrypted object format, the keys that come from one
//! encryption key, the read key of a tape or shared scope, the encryption of
//! names, and signed encrypted keyrings. `encrypt` and `decrypt` hold the two
//! directions, and `object` and `segment` hold what both share. It does no
//! file, thread, clock or network work, so the code stays fit for a browser.

#![deny(unsafe_code)]

pub mod decrypt;
pub mod encrypt;
pub mod errors;
pub mod keys;
pub mod names;
pub mod object;
pub mod segment;
pub mod share;
#[cfg(test)]
pub mod vectors;

pub use crate::share::{
    reader_mlkem_encapsulation_key, validate_mlkem_encapsulation_key, ReaderEncryptionKey,
    KEY_ALG_MLKEM768_X25519_AES256GCM, LOCK_BYTES, MLKEM768_CT_BYTES, MLKEM768_EK_BYTES,
};
