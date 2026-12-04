//! The random values behind one hybrid ML-KEM-768 + X25519 lock

use rand::rngs::OsRng;
use rand::RngCore;
use x25519_dalek::StaticSecret;
use zeroize::Zeroizing;

use crate::share::errors::ShareError;
use crate::share::lock::{LOCK_NONCE_BYTES, MLKEM768_SEED_BYTES, X25519_KEY_BYTES};

/// One lock uses up this ephemeral X25519 secret, ML-KEM-768 encapsulation seed,
/// and AES-GCM nonce.
///
/// `encrypt_key` takes it by value, so one draw encrypts one lock.
pub struct LockSecret {
    ephemeral: StaticSecret,
    mlkem_seed: Zeroizing<[u8; MLKEM768_SEED_BYTES]>,
    nonce: [u8; LOCK_NONCE_BYTES],
}

impl LockSecret {
    /// Draw fresh randomness for one hybrid lock from the operating system
    pub fn try_new() -> Result<Self, ShareError> {
        let mut ephemeral = Zeroizing::new([0u8; X25519_KEY_BYTES]);
        OsRng
            .try_fill_bytes(ephemeral.as_mut())
            .or(Err(ShareError::Random))?;

        let mut mlkem_seed = Zeroizing::new([0u8; MLKEM768_SEED_BYTES]);
        OsRng
            .try_fill_bytes(mlkem_seed.as_mut())
            .or(Err(ShareError::Random))?;

        let mut nonce = [0u8; LOCK_NONCE_BYTES];
        OsRng
            .try_fill_bytes(&mut nonce)
            .or(Err(ShareError::Random))?;

        Ok(Self {
            ephemeral: StaticSecret::from(*ephemeral),
            mlkem_seed,
            nonce,
        })
    }

    /// Build a secret from fixed bytes, for this crate's tests
    ///
    /// A secret used twice gives two locks under one key.
    #[cfg(test)]
    pub fn from_fixed(
        ephemeral: [u8; X25519_KEY_BYTES],
        mlkem_seed: [u8; MLKEM768_SEED_BYTES],
        nonce: [u8; LOCK_NONCE_BYTES],
    ) -> Self {
        Self {
            ephemeral: StaticSecret::from(ephemeral),
            mlkem_seed: Zeroizing::new(mlkem_seed),
            nonce,
        }
    }

    /// The ephemeral X25519 secret
    pub fn ephemeral(&self) -> &StaticSecret {
        &self.ephemeral
    }

    /// The 32-byte ML-KEM-768 encapsulation seed
    pub fn mlkem_seed(&self) -> &[u8; MLKEM768_SEED_BYTES] {
        &self.mlkem_seed
    }

    /// The AES-GCM nonce
    pub fn nonce(&self) -> &[u8; LOCK_NONCE_BYTES] {
        &self.nonce
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // two draws give distinct ephemeral keys, ML-KEM seeds, and nonces
    #[test]
    fn fresh() {
        let first = LockSecret::try_new().expect("secret");
        let second = LockSecret::try_new().expect("secret");

        assert_ne!(first.ephemeral().as_bytes(), second.ephemeral().as_bytes());
        assert_ne!(first.mlkem_seed(), second.mlkem_seed());
        assert_ne!(first.nonce(), second.nonce());
    }

    // fixed bytes come back as they went in
    #[test]
    fn fixed() {
        let ephemeral = [0x55; X25519_KEY_BYTES];
        let mlkem_seed = [0x77; MLKEM768_SEED_BYTES];
        let nonce = [0x66; LOCK_NONCE_BYTES];

        let secret = LockSecret::from_fixed(ephemeral, mlkem_seed, nonce);

        assert_eq!(secret.ephemeral().as_bytes(), &ephemeral);
        assert_eq!(secret.mlkem_seed(), &mlkem_seed);
        assert_eq!(secret.nonce(), &nonce);
    }
}
