//! Tape key type for controlling tape ownership.

use std::path::Path;

use tape_api::program::tapedrive::tape_pda;
use tape_crypto::address::Address;
use tape_crypto::{SignatureScheme, SigningError, SigningKey};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;

use crate::keys::helpers::{load_signing_key, load_signing_key_bytes, HelperError};

/// A key that controls a tape on the Tapedrive network.
///
/// Each tape has one authority signing key (Ed25519 or ML-DSA-44), and the
/// tape's on-chain address is derived from it.
pub struct TapeKey {
    signing_key: SigningKey,
    encryption_key: Option<EncryptionKey>,
}

impl TapeKey {
    /// Generate a new random tape key for `scheme`.
    pub fn generate(scheme: SignatureScheme) -> Result<Self, SigningError> {
        Ok(Self::from_signing_key(SigningKey::generate(scheme)?))
    }

    /// Generate a new random Ed25519 tape key.
    pub fn generate_ed25519() -> Result<Self, SigningError> {
        Self::generate(SignatureScheme::Ed25519)
    }

    /// Generate a new random ML-DSA-44 tape key.
    pub fn generate_ml_dsa_44() -> Result<Self, SigningError> {
        Self::generate(SignatureScheme::MlDsa44)
    }

    /// Construct a tape key from an existing signing key.
    pub fn from_signing_key(signing_key: SigningKey) -> Self {
        Self {
            signing_key,
            encryption_key: None,
        }
    }

    /// Load an Ed25519 or ML-DSA-44 tape key from a JSON keypair file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, HelperError> {
        let signing_key = load_signing_key(path.as_ref())?;
        Ok(Self::from_signing_key(signing_key))
    }

    /// Load an Ed25519 or ML-DSA-44 tape key from JSON keypair bytes.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, HelperError> {
        let signing_key = load_signing_key_bytes(bytes)?;
        Ok(Self::from_signing_key(signing_key))
    }

    /// Use a supplied encryption key in place of the one derived from this tape key.
    pub fn set_encryption_key(&mut self, key: EncryptionKey) {
        self.encryption_key = Some(key);
    }

    /// Return the supplied encryption key, or derive one from the signing key seed.
    pub fn get_encryption_key(&self) -> Result<EncryptionKey, PrivacyError> {
        if let Some(supplied) = &self.encryption_key {
            return Ok(EncryptionKey::new(*supplied.as_bytes()));
        }

        Ok(EncryptionKey::from_signing_key(&self.signing_key)?)
    }

    /// Save to a JSON keypair file with owner-only permissions on Unix.
    /// Creates parent directories if needed.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), std::io::Error> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        self.signing_key
            .write_keypair_file(path)
            .map_err(std::io::Error::other)
    }

    /// The on-chain PDA address of the tape this key controls.
    pub fn address(&self) -> Address {
        tape_pda(self.signing_key.address()).0
    }

    /// The authority address that signs instructions for this tape.
    pub fn authority(&self) -> Address {
        self.signing_key.address()
    }

    /// Access the underlying signing key.
    pub fn signing_key(&self) -> &SigningKey {
        &self.signing_key
    }

    /// Return the signature scheme of this tape key.
    pub fn scheme(&self) -> SignatureScheme {
        self.signing_key.scheme()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use tape_privacy::keys::encryption_key::ENCRYPTION_KEY_BYTES;

    use super::*;

    #[test]
    fn generate_and_roundtrip_both_schemes() {
        let dir = tempfile::tempdir().expect("temp dir");

        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let key = TapeKey::generate(scheme).expect("generate tape key");
            assert_eq!(key.scheme(), scheme);
            assert_eq!(key.address(), tape_pda(key.authority()).0);

            let path = dir.path().join(scheme.as_str()).join("tape.json");
            key.save(&path).expect("save tape key");

            let loaded = TapeKey::load(&path).expect("load tape key");
            assert_eq!(loaded.scheme(), scheme);
            assert_eq!(loaded.authority(), key.authority());
            assert_eq!(loaded.address(), key.address());

            #[cfg(unix)]
            {
                let mode = std::fs::metadata(&path)
                    .expect("metadata")
                    .permissions()
                    .mode();
                assert_eq!(mode & 0o777, 0o600);
            }

            let json = std::fs::read(&path).expect("read json");
            let from_bytes = TapeKey::from_json_bytes(&json).expect("from_json_bytes");
            assert_eq!(from_bytes.scheme(), scheme);
            assert_eq!(from_bytes.authority(), key.authority());
            assert_eq!(from_bytes.address(), key.address());
        }
    }

    #[test]
    fn scheme_specific_constructors() {
        let ed = TapeKey::generate_ed25519().expect("ed25519");
        assert_eq!(ed.scheme(), SignatureScheme::Ed25519);

        let pq = TapeKey::generate_ml_dsa_44().expect("ml-dsa-44");
        assert_eq!(pq.scheme(), SignatureScheme::MlDsa44);
    }

    #[test]
    fn derived_and_supplied_encryption_keys() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let mut key = TapeKey::generate(scheme).expect("generate");
            let derived = EncryptionKey::from_signing_key(key.signing_key()).expect("derive");

            let found = key.get_encryption_key().expect("get derived");
            assert_eq!(found.as_bytes(), derived.as_bytes());

            let supplied = [0x42; ENCRYPTION_KEY_BYTES];
            key.set_encryption_key(EncryptionKey::new(supplied));
            let replaced = key.get_encryption_key().expect("get supplied");
            assert_eq!(replaced.as_bytes(), &supplied);
        }
    }
}
