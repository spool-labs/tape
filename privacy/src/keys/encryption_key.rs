//! The encryption key. Every other key on a tape comes from it

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use tape_crypto::address::Address;
use tape_crypto::ed25519::SecretKey;
use tape_crypto::SigningKey;

use crate::keys::derive::derive_key;
use crate::keys::errors::KeyError;
use crate::keys::path_key::{ContentPathKey, NamesPathKey};

/// An encryption key is this many bytes
pub const ENCRYPTION_KEY_BYTES: usize = 32;

/// A keyring owner key is this many bytes
pub const KEYRING_OWNER_KEY_BYTES: usize = 32;

/// HKDF info for the encryption key of a cassette
pub const ENCRYPTION_KEY_LABEL: &[u8] = b"tapedrive/privacy/v1/privacy-key";

/// HKDF info for the static top names path key, ahead of the tape address
pub const NAMES_TOP_LABEL: &[u8] = b"tapedrive/privacy/v1/names-top";

/// HKDF info for the versioned top content path key, ahead of
/// `tape || tape_number_le64 || tape_rewind_count_le64 || encryption_index_le16`
pub const CONTENT_TOP_LABEL: &[u8] = b"tapedrive/privacy/v1/content-top";

/// HKDF info for the owner keyring encryption key, ahead of the tape address
pub const KEYRING_OWNER_LABEL: &[u8] = b"tapedrive/privacy/v1/keyring-owner";

const CONTENT_TOP_CONTEXT_BYTES: usize = 32 + 8 + 8 + 2;

/// Path-independent AES-256-GCM key used by the tape owner to encrypt and
/// decrypt the owner-encrypted keyring key in keyring tracks on one tape.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct KeyringOwnerKey([u8; KEYRING_OWNER_KEY_BYTES]);

impl KeyringOwnerKey {
    /// Wrap the bytes of a keyring owner key
    pub fn new(bytes: [u8; KEYRING_OWNER_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; KEYRING_OWNER_KEY_BYTES] {
        &self.0
    }
}

impl fmt::Debug for KeyringOwnerKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("KeyringOwnerKey(redacted)")
    }
}

/// Every other key on a tape comes from this secret
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct EncryptionKey([u8; ENCRYPTION_KEY_BYTES]);

impl EncryptionKey {
    /// Wrap a user-supplied key, which must be uniformly random
    pub fn new(bytes: [u8; ENCRYPTION_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// Derive the encryption key from a raw seed
    pub fn from_seed(seed: &[u8; 32]) -> Result<Self, KeyError> {
        let derived = derive_key(seed, ENCRYPTION_KEY_LABEL, &[])?;

        Ok(Self(*derived))
    }

    /// Derive the encryption key from a signing key
    pub fn from_signing_key(key: &SigningKey) -> Result<Self, KeyError> {
        Self::from_seed(key.seed_bytes())
    }

    /// Derive the encryption key of a cassette from its Ed25519 secret seed
    pub fn from_cassette(seed: &SecretKey) -> Result<Self, KeyError> {
        Self::from_seed(seed.as_bytes())
    }

    /// The raw key bytes, for a key file handed to a delegate or a gateway
    pub fn as_bytes(&self) -> &[u8; ENCRYPTION_KEY_BYTES] {
        &self.0
    }

    /// Derive the static top names path key of one tape
    pub fn names_top_key(&self, tape: &Address) -> Result<NamesPathKey, KeyError> {
        let derived = derive_key(&self.0, NAMES_TOP_LABEL, tape.as_bytes())?;

        Ok(NamesPathKey::new(*derived))
    }

    /// Derive the top content path key for one `(tape, tape_number,
    /// tape_rewind_count, encryption_index)` tuple.
    pub fn content_top_key(
        &self,
        tape: &Address,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
    ) -> Result<ContentPathKey, KeyError> {
        let mut context = [0u8; CONTENT_TOP_CONTEXT_BYTES];
        context[..32].copy_from_slice(tape.as_bytes());
        context[32..40].copy_from_slice(&tape_number.to_le_bytes());
        context[40..48].copy_from_slice(&tape_rewind_count.to_le_bytes());
        context[48..50].copy_from_slice(&encryption_index.to_le_bytes());

        let derived = derive_key(&self.0, CONTENT_TOP_LABEL, &context)?;

        Ok(ContentPathKey::new(*derived))
    }

    /// Derive the path-independent keyring owner key of one tape
    pub fn keyring_owner_key(
        &self,
        tape: &Address,
    ) -> Result<KeyringOwnerKey, KeyError> {
        let derived = derive_key(&self.0, KEYRING_OWNER_LABEL, tape.as_bytes())?;

        Ok(KeyringOwnerKey::new(*derived))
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

    // names_top_key and keyring_owner_key are per-tape and mutually distinct
    #[test]
    fn per_tape_static_keys() {
        let key = EncryptionKey::new([7u8; ENCRYPTION_KEY_BYTES]);
        let tape = Address::new([1u8; 32]);
        let other = Address::new([2u8; 32]);

        let names_a = key.names_top_key(&tape).expect("names");
        let names_a2 = key.names_top_key(&tape).expect("names");
        let names_b = key.names_top_key(&other).expect("names");
        let owner_a = key.keyring_owner_key(&tape).expect("owner");
        let owner_b = key.keyring_owner_key(&other).expect("owner");
        let content_a = key.content_top_key(&tape, 0, 0, 0).expect("content");

        assert_eq!(names_a.as_bytes(), names_a2.as_bytes());
        assert_ne!(names_a.as_bytes(), names_b.as_bytes());
        assert_ne!(owner_a.as_bytes(), owner_b.as_bytes());
        assert_ne!(names_a.as_bytes(), owner_a.as_bytes());
        assert_ne!(names_a.as_bytes(), content_a.as_bytes());
        assert_ne!(owner_a.as_bytes(), content_a.as_bytes());
        assert_ne!(names_a.as_bytes(), key.as_bytes());
    }

    // content_top_key rotates independently on tape, tape_number, rewind_count,
    // and encryption_index
    #[test]
    fn content_top_rotation() {
        let key = EncryptionKey::new([7u8; ENCRYPTION_KEY_BYTES]);
        let tape = Address::new([1u8; 32]);
        let other_tape = Address::new([2u8; 32]);

        let base = key.content_top_key(&tape, 42, 0, 0).expect("base");
        let diff_tape = key.content_top_key(&other_tape, 42, 0, 0).expect("tape");
        let diff_num = key.content_top_key(&tape, 43, 0, 0).expect("num");
        let diff_rewind = key.content_top_key(&tape, 42, 1, 0).expect("rewind");
        let diff_index = key.content_top_key(&tape, 42, 0, 1).expect("index");

        assert_ne!(base.as_bytes(), diff_tape.as_bytes());
        assert_ne!(base.as_bytes(), diff_num.as_bytes());
        assert_ne!(base.as_bytes(), diff_rewind.as_bytes());
        assert_ne!(base.as_bytes(), diff_index.as_bytes());
        assert_ne!(diff_num.as_bytes(), diff_rewind.as_bytes());
        assert_ne!(diff_rewind.as_bytes(), diff_index.as_bytes());
    }

    // from_seed, from_signing_key, and from_cassette agree for identical seeds
    #[test]
    fn from_seed_and_signing_key() {
        use tape_crypto::SignatureScheme;

        let seed = [0x33u8; 32];
        let from_seed = EncryptionKey::from_seed(&seed).expect("seed");
        let from_cassette =
            EncryptionKey::from_cassette(&SecretKey::from_bytes(seed)).expect("cassette");
        let ed = SigningKey::from_seed(SignatureScheme::Ed25519, seed).expect("ed");
        let pq = SigningKey::from_seed(SignatureScheme::MlDsa44, seed).expect("pq");

        let from_ed = EncryptionKey::from_signing_key(&ed).expect("ed key");
        let from_pq = EncryptionKey::from_signing_key(&pq).expect("pq key");

        assert_eq!(from_seed.as_bytes(), from_cassette.as_bytes());
        assert_eq!(from_seed.as_bytes(), from_ed.as_bytes());
        assert_eq!(from_seed.as_bytes(), from_pq.as_bytes());

        let other_pq =
            SigningKey::from_seed(SignatureScheme::MlDsa44, [0x44u8; 32]).expect("other pq");
        assert_ne!(
            from_pq.as_bytes(),
            EncryptionKey::from_signing_key(&other_pq)
                .expect("other pq key")
                .as_bytes()
        );
    }

    // the debug forms show no key byte
    #[test]
    fn redacted_debug() {
        let key = EncryptionKey::new([0xAB; ENCRYPTION_KEY_BYTES]);
        let owner = KeyringOwnerKey::new([0xCD; KEYRING_OWNER_KEY_BYTES]);

        assert_eq!(format!("{key:?}"), "EncryptionKey(redacted)");
        assert_eq!(format!("{owner:?}"), "KeyringOwnerKey(redacted)");
    }
}
