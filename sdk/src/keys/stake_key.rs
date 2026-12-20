//! Stake key type for controlling delegated stake accounts.

use std::path::Path;

use tape_api::program::tapedrive::stake_pda;
use tape_crypto::address::Address;
use tape_crypto::{SignatureScheme, SigningError, SigningKey};

use crate::keys::helpers::{load_signing_key, load_signing_key_bytes, HelperError};

/// A key that controls a delegated stake account on the Tapedrive network.
///
/// Each stake key maps to one on-chain stake account PDA. The key's holder can
/// delegate, request unlock, and unstake from pools.
pub struct StakeKey {
    signing_key: SigningKey,
}

impl StakeKey {
    /// Generate a new random stake key for `scheme`.
    pub fn generate(scheme: SignatureScheme) -> Result<Self, SigningError> {
        Ok(Self::from_signing_key(SigningKey::generate(scheme)?))
    }

    /// Generate a new random Ed25519 stake key.
    pub fn generate_ed25519() -> Result<Self, SigningError> {
        Self::generate(SignatureScheme::Ed25519)
    }

    /// Generate a new random ML-DSA-44 stake key.
    pub fn generate_ml_dsa_44() -> Result<Self, SigningError> {
        Self::generate(SignatureScheme::MlDsa44)
    }

    /// Construct a stake key from an existing signing key.
    pub fn from_signing_key(signing_key: SigningKey) -> Self {
        Self { signing_key }
    }

    /// Load an Ed25519 or ML-DSA-44 stake key from a JSON keypair file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, HelperError> {
        let signing_key = load_signing_key(path.as_ref())?;
        Ok(Self::from_signing_key(signing_key))
    }

    /// Load an Ed25519 or ML-DSA-44 stake key from JSON keypair bytes.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, HelperError> {
        let signing_key = load_signing_key_bytes(bytes)?;
        Ok(Self::from_signing_key(signing_key))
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

    /// The on-chain PDA address of the stake account this key controls.
    pub fn address(&self) -> Address {
        stake_pda(self.signing_key.address()).0
    }

    /// The authority address that signs stake instructions.
    pub fn authority(&self) -> Address {
        self.signing_key.address()
    }

    /// Access the underlying signing key.
    pub fn signing_key(&self) -> &SigningKey {
        &self.signing_key
    }

    /// Return the signature scheme of this stake key.
    pub fn scheme(&self) -> SignatureScheme {
        self.signing_key.scheme()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn generate_and_roundtrip_both_schemes() {
        let dir = tempfile::tempdir().expect("temp dir");

        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let key = StakeKey::generate(scheme).expect("generate stake key");
            assert_eq!(key.scheme(), scheme);
            assert_eq!(key.address(), stake_pda(key.authority()).0);

            let path = dir.path().join(scheme.as_str()).join("stake.json");
            key.save(&path).expect("save stake key");

            let loaded = StakeKey::load(&path).expect("load stake key");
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
            let from_bytes = StakeKey::from_json_bytes(&json).expect("from_json_bytes");
            assert_eq!(from_bytes.scheme(), scheme);
            assert_eq!(from_bytes.authority(), key.authority());
            assert_eq!(from_bytes.address(), key.address());
        }
    }

    #[test]
    fn scheme_specific_constructors() {
        let ed = StakeKey::generate_ed25519().expect("ed25519");
        assert_eq!(ed.scheme(), SignatureScheme::Ed25519);

        let pq = StakeKey::generate_ml_dsa_44().expect("ml-dsa-44");
        assert_eq!(pq.scheme(), SignatureScheme::MlDsa44);
    }
}
