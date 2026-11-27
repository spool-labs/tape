//! The key that encrypts the names directly inside one folder

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

/// A names key is this many bytes, the key size of AES-256-SIV
pub const NAMES_KEY_BYTES: usize = 64;

/// The AES-256-SIV key for the names directly inside one folder
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct NamesKey([u8; NAMES_KEY_BYTES]);

impl NamesKey {
    /// Wrap the bytes of a names key
    pub fn new(bytes: [u8; NAMES_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; NAMES_KEY_BYTES] {
        &self.0
    }
}

impl fmt::Debug for NamesKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NamesKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        let key = NamesKey::new([0xAB; NAMES_KEY_BYTES]);

        assert_eq!(format!("{key:?}"), "NamesKey(redacted)");
    }
}
