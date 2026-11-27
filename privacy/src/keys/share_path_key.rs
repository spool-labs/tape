//! The key that encrypts a path's plain name inside a share file

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

/// A share-path key is this many bytes, the key size of AES-256-SIV
pub const SHARE_PATH_KEY_BYTES: usize = 64;

/// The AES-256-SIV key for the plain path inside a share file
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct SharePathKey([u8; SHARE_PATH_KEY_BYTES]);

impl SharePathKey {
    /// Wrap the bytes of a share-path key
    pub fn new(bytes: [u8; SHARE_PATH_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; SHARE_PATH_KEY_BYTES] {
        &self.0
    }
}

impl fmt::Debug for SharePathKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SharePathKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        let key = SharePathKey::new([0xAB; SHARE_PATH_KEY_BYTES]);

        assert_eq!(format!("{key:?}"), "SharePathKey(redacted)");
    }
}
