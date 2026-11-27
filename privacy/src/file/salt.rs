//! The salt of one seal, drawn at random or derived from the content

use rand::rngs::OsRng;
use rand::RngCore;

use crate::file::errors::FileError;

/// A salt is this many bytes
pub const SALT_BYTES: usize = 32;

/// HKDF info for a salt derived from the content, ahead of the seal's inputs
pub const SALT_LABEL: &[u8] = b"tapedrive/privacy/v1/salt";

/// The salt of one seal, stored in the header and mixed into the file's keys
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Salt(pub [u8; SALT_BYTES]);

impl Salt {
    /// Draw a fresh salt from the operating system
    pub fn try_new() -> Result<Self, FileError> {
        let mut salt = Salt([0u8; SALT_BYTES]);
        OsRng
            .try_fill_bytes(&mut salt.0)
            .or(Err(FileError::Random))?;

        Ok(salt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // two draws give two salts
    #[test]
    fn fresh() {
        let first = Salt::try_new().expect("salt");
        let second = Salt::try_new().expect("salt");

        assert_ne!(first, second);
    }
}
