//! Tape key type for controlling tape ownership.

use std::fs::OpenOptions;
#[cfg(unix)]
use std::fs::Permissions;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use tape_api::program::tapedrive::tape_pda;
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair, Pubkey};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;

use crate::keys::helpers::{load_ed25519_keypair, load_ed25519_keypair_bytes, HelperError};

#[cfg(unix)]
const CASSETTE_FILE_MODE: u32 = 0o600;

/// A key that controls a tape on the Tapedrive network.
///
/// Each tape has exactly one key, and each key controls exactly one tape.
/// The tape's on-chain address is derived from this key, you don't need
/// to store the address separately.
///
/// **Keep this key safe.** Anyone with it can write to or delete from the
/// tape. You can share the *address* freely for reads.
///
/// # Example
/// ```rust,ignore
/// // Create and save a new tape key
/// let key = TapeKey::generate();
/// key.save("my-tape.json")?;
///
/// // Later, load it back
/// let key = TapeKey::load("my-tape.json")?;
/// println!("tape address: {}", key.address());
/// ```
pub struct TapeKey {
    signing_key: Keypair,
    encryption_key: Option<EncryptionKey>,
}

impl TapeKey {
    /// Generate a new random tape key.
    pub fn generate() -> Self {
        let mut rng = rand::thread_rng();
        Self {
            signing_key: Keypair::new(&mut rng),
            encryption_key: None,
        }
    }

    /// Load from a Solana-compatible JSON keypair file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, HelperError> {
        let signing_key = load_ed25519_keypair(path.as_ref())?;
        Ok(Self { signing_key, encryption_key: None })
    }

    /// Load from Solana-compatible JSON keypair bytes without filesystem IO.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, HelperError> {
        let signing_key = load_ed25519_keypair_bytes(bytes)?;
        Ok(Self { signing_key, encryption_key: None })
    }

    /// Use a supplied encryption key in place of the one made from this cassette
    pub fn set_encryption_key(&mut self, key: EncryptionKey) {
        self.encryption_key = Some(key);
    }

    /// The tape's encryption key is the supplied one, else the one made from the signing key
    pub fn get_encryption_key(&self) -> Result<EncryptionKey, PrivacyError> {
        if let Some(supplied) = &self.encryption_key {
            return Ok(EncryptionKey::new(*supplied.as_bytes()));
        }

        Ok(EncryptionKey::from_cassette(self.signing_key.secret_key())?)
    }

    /// Save to a JSON keypair file with mode 0600 on Unix. Creates parent directories if needed.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), std::io::Error> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let json = serde_json::to_vec(&self.signing_key.to_keypair_bytes().to_vec())
            .map_err(std::io::Error::other)?;
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        options.mode(CASSETTE_FILE_MODE);
        let mut file = options.open(path)?;
        #[cfg(unix)]
        file.set_permissions(Permissions::from_mode(CASSETTE_FILE_MODE))?;
        file.write_all(&json)
    }

    /// The on-chain address of the tape this key controls.
    /// This is a PDA derived from the key, safe to share publicly.
    pub fn address(&self) -> Address {
        tape_pda(self.signing_key.address()).0
    }

    /// The underlying public key (the authority). Rarely needed directly.
    pub fn pubkey(&self) -> Pubkey {
        self.signing_key.pubkey()
    }

    /// Access the underlying Tapedrive keypair.
    pub fn keypair(&self) -> &Keypair {
        &self.signing_key
    }
}

#[cfg(test)]
mod tests {
    use tape_privacy::keys::encryption_key::ENCRYPTION_KEY_BYTES;

    use super::*;

    #[test]
    fn generate() {
        let key = TapeKey::generate();
        // address should be deterministically derived from the key
        assert_eq!(key.address(), tape_pda(key.pubkey().into()).0);
    }

    #[test]
    fn save_and_load() {
        let dir = std::env::temp_dir().join("tape_key_test");
        let path = dir.join("test.json");

        let original = TapeKey::generate();
        original.save(&path).unwrap();

        let loaded = TapeKey::load(&path).unwrap();
        assert_eq!(original.pubkey(), loaded.pubkey());
        assert_eq!(original.address(), loaded.address());
        #[cfg(unix)]
        {
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, CASSETTE_FILE_MODE);
        }

        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn loads_from_json_bytes() {
        let original = TapeKey::generate();
        let json = serde_json::to_vec(&original.signing_key.to_keypair_bytes().to_vec()).unwrap();
        let loaded = TapeKey::from_json_bytes(&json).unwrap();
        assert_eq!(original.pubkey(), loaded.pubkey());
        assert_eq!(original.address(), loaded.address());
    }

    // with no supplied key, the encryption key comes from the signing key
    #[test]
    fn derived_key() {
        let key = TapeKey::generate();
        let derived = EncryptionKey::from_cassette(key.signing_key.secret_key()).unwrap();

        let found = key.get_encryption_key().unwrap();

        assert_eq!(found.as_bytes(), derived.as_bytes());
    }

    // a supplied key takes the place of the derived one
    #[test]
    fn supplied_key() {
        let supplied = [0x42; ENCRYPTION_KEY_BYTES];
        let mut key = TapeKey::generate();
        key.set_encryption_key(EncryptionKey::new(supplied));

        let found = key.get_encryption_key().unwrap();

        assert_eq!(found.as_bytes(), &supplied);
    }
}
