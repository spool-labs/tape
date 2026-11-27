//! The encryption key. Every other key on a tape comes from it

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use tape_crypto::address::Address;
use tape_crypto::ed25519::SecretKey;

use crate::keys::derive::derive_key;
use crate::keys::errors::KeyError;
use crate::keys::path_key::PathKey;

/// An encryption key is this many bytes
pub const ENCRYPTION_KEY_BYTES: usize = 32;

/// HKDF info for the encryption key of a cassette
pub const ENCRYPTION_KEY_LABEL: &[u8] = b"tapedrive/privacy/v1/privacy-key";

/// HKDF info for the top path key, ahead of the tape address
pub const TOP_LABEL: &[u8] = b"tapedrive/privacy/v1/top";

/// Every other key on a tape comes from this secret
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct EncryptionKey([u8; ENCRYPTION_KEY_BYTES]);

impl EncryptionKey {
    /// Wrap a user-supplied key, which must be uniformly random
    pub fn new(bytes: [u8; ENCRYPTION_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// Derive the encryption key of a cassette from its Ed25519 secret seed
    pub fn from_cassette(seed: &SecretKey) -> Result<Self, KeyError> {
        let derived = derive_key(seed.as_bytes(), ENCRYPTION_KEY_LABEL, &[])?;

        Ok(Self(*derived))
    }

    /// The raw key bytes, for a key file handed to a delegate or a gateway
    pub fn as_bytes(&self) -> &[u8; ENCRYPTION_KEY_BYTES] {
        &self.0
    }

    /// Derive the top path key of one tape
    pub fn top_key(&self, tape: &Address) -> Result<PathKey, KeyError> {
        let derived = derive_key(&self.0, TOP_LABEL, tape.as_bytes())?;

        Ok(PathKey::new(*derived))
    }
}

impl fmt::Debug for EncryptionKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EncryptionKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cassette(byte: u8) -> SecretKey {
        SecretKey::from_bytes([byte; 32])
    }

    // one cassette always gives the same encryption key
    #[test]
    fn stable() {
        let first = EncryptionKey::from_cassette(&cassette(1)).expect("key");
        let second = EncryptionKey::from_cassette(&cassette(1)).expect("key");

        assert_eq!(first.as_bytes(), second.as_bytes());
    }

    // two cassettes give two encryption keys, and a key differs from its seed
    #[test]
    fn per_cassette() {
        let first = EncryptionKey::from_cassette(&cassette(1)).expect("key");
        let second = EncryptionKey::from_cassette(&cassette(2)).expect("key");

        assert_ne!(first.as_bytes(), second.as_bytes());
        assert_ne!(first.as_bytes(), cassette(1).as_bytes());
    }

    // a supplied key is used as it is
    #[test]
    fn supplied() {
        let key = EncryptionKey::new([7u8; ENCRYPTION_KEY_BYTES]);

        assert_eq!(key.as_bytes(), &[7u8; ENCRYPTION_KEY_BYTES]);
    }

    // one encryption key gives each tape its own top key
    #[test]
    fn per_tape() {
        let key = EncryptionKey::new([7u8; ENCRYPTION_KEY_BYTES]);
        let tape = Address::new([1u8; 32]);
        let other = Address::new([2u8; 32]);

        let first = key.top_key(&tape).expect("top");
        let again = key.top_key(&tape).expect("top");
        let second = key.top_key(&other).expect("top");

        assert_eq!(first.as_bytes(), again.as_bytes());
        assert_ne!(first.as_bytes(), second.as_bytes());
        assert_ne!(first.as_bytes(), key.as_bytes());
    }

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        let key = EncryptionKey::new([0xAB; ENCRYPTION_KEY_BYTES]);

        assert_eq!(format!("{key:?}"), "EncryptionKey(redacted)");
    }
}
