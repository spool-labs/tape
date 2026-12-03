//! The content key, which encrypts the object at one path

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use tape_crypto::hash::{hash, Hash};

/// A content key is this many bytes
pub const CONTENT_KEY_BYTES: usize = 32;

/// The key of the object at one path. Every encryption salts it into fresh keys
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct ContentKey([u8; CONTENT_KEY_BYTES]);

impl ContentKey {
    /// Wrap key bytes
    ///
    /// Every header shows the hash of these bytes, so they must be uniformly
    /// random.
    pub fn new(bytes: [u8; CONTENT_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; CONTENT_KEY_BYTES] {
        &self.0
    }

    /// SHA-256 of the key. A header carries it, and decryption with another
    /// key fails on it.
    pub fn get_hash(&self) -> Hash {
        hash(&self.0)
    }
}

impl fmt::Debug for ContentKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ContentKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY_BYTE: u8 = 0x11;

    // SHA-256 of 32 bytes of 0x11, from a separate SHA-256 tool
    const CONTENT_KEY_HASH: &str =
        "02d449a31fbb267c8f352e9968a79e3e5fc95c1bbeaa502fd6454ebde5a4bedc";

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        let key = ContentKey::new([0xAB; CONTENT_KEY_BYTES]);

        assert_eq!(format!("{key:?}"), "ContentKey(redacted)");
    }

    // the content key hash is the plain SHA-256 of the key bytes
    #[test]
    fn hash_of_key() {
        let key = ContentKey::new([KEY_BYTE; CONTENT_KEY_BYTES]);

        assert_eq!(hex::encode(key.get_hash().0), CONTENT_KEY_HASH);
    }
}
