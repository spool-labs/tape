//! The salt of one encryption, drawn at random or derived from the content

use hkdf::Hkdf;
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::Sha256;

use tape_digest::content_digest::ContentDigest;

use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::header::{CIPHER_AES_256_GCM_SIV, VERSION};
use crate::object::metadata::Metadata;

/// A salt is this many bytes
pub const SALT_BYTES: usize = 32;

/// HKDF info for a salt derived from the content, ahead of the salt's inputs
pub const SALT_LABEL: &[u8] = b"tapedrive/privacy/v1/salt";

/// The salt of one encryption, stored in the header and mixed into its keys
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Salt(pub [u8; SALT_BYTES]);

impl Salt {
    /// Draw a fresh salt from the operating system
    pub fn try_new() -> Result<Self, ObjectError> {
        let mut salt = Salt([0u8; SALT_BYTES]);
        OsRng
            .try_fill_bytes(&mut salt.0)
            .or(Err(ObjectError::Random))?;

        Ok(salt)
    }
}

/// Derive the salt for encrypting a hashed payload under a key and metadata
///
/// The info is the salt label, the segment size, the length, the metadata,
/// the content hash, the format version and the cipher id. So equal inputs
/// give an equal salt, and a later format or cipher never runs on the same
/// key bytes. Only the encryptor calls this.
pub(crate) fn derive_salt(
    digest: &ContentDigest,
    key: &ContentKey,
    metadata: &Metadata,
) -> Result<Salt, ObjectError> {
    let segment_bytes = digest.block_bytes().0.to_le_bytes();
    let plaintext_length = digest.payload_length().0.to_le_bytes();
    let content_hash = digest.content_hash();
    let hkdf = Hkdf::<Sha256>::new(None, key.as_bytes());
    let mut salt = Salt([0u8; SALT_BYTES]);
    hkdf.expand_multi_info(
        &[
            SALT_LABEL,
            &segment_bytes,
            &plaintext_length,
            &metadata.0,
            &content_hash.0,
            &[VERSION, CIPHER_AES_256_GCM_SIV],
        ],
        &mut salt.0,
    )
    .or(Err(ObjectError::KeyDerivation))?;

    Ok(salt)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::hash::hash;
    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{BlockSize, PayloadLength};

    use crate::object::content_key::CONTENT_KEY_BYTES;

    const SEGMENT_BYTES: BlockSize = BlockSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const TAIL: usize = 22;
    const PLAINTEXT_BYTES: usize = 2 * SEGMENT + TAIL;
    const METADATA: Metadata = Metadata(*b"metadata");

    fn test_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn payload() -> Vec<u8> {
        let mut out = Vec::with_capacity(PLAINTEXT_BYTES);
        for at in 0..PLAINTEXT_BYTES {
            out.push((at * 31 % 251) as u8);
        }

        out
    }

    fn digest_of(plaintext: &[u8]) -> ContentDigest {
        let payload_length = PayloadLength(plaintext.len() as u64);

        hash_content(plaintext, SEGMENT_BYTES, payload_length).expect("digest")
    }

    fn salt_of(plaintext: &[u8]) -> Salt {
        derive_salt(&digest_of(plaintext), &test_key(), &METADATA)
            .expect("salt")
    }

    // run HKDF by hand over the given info pieces, with no salt
    fn derive_by_hand(info: &[&[u8]]) -> Salt {
        let key = test_key();
        let hkdf = Hkdf::<Sha256>::new(None, key.as_bytes());
        let mut salt = Salt([0u8; SALT_BYTES]);
        hkdf.expand_multi_info(info, &mut salt.0).expect("salt");

        salt
    }

    // two draws give two salts
    #[test]
    fn fresh() {
        let first = Salt::try_new().expect("salt");
        let second = Salt::try_new().expect("salt");

        assert_ne!(first, second);
    }

    // the salt is HKDF over the label, size, length, metadata, hash and format
    #[test]
    fn salt_info() {
        let plaintext = payload();
        let segment_bytes = SEGMENT_BYTES.0.to_le_bytes();
        let plaintext_length = (PLAINTEXT_BYTES as u64).to_le_bytes();
        let content_hash = hash(&plaintext);
        let unbound: [&[u8]; 5] = [
            b"tapedrive/privacy/v1/salt",
            &segment_bytes,
            &plaintext_length,
            &METADATA.0,
            &content_hash.0,
        ];
        let mut bound = unbound.to_vec();
        bound.push(&[VERSION, CIPHER_AES_256_GCM_SIV]);

        let salt = salt_of(&plaintext);

        assert_eq!(salt, derive_by_hand(&bound));
        assert_ne!(salt, derive_by_hand(&unbound));
    }

    // the same inputs always give the same salt
    #[test]
    fn repeatable_salt() {
        let plaintext = payload();

        assert_eq!(salt_of(&plaintext), salt_of(&plaintext));
    }

    // other content of the same length gives another salt
    #[test]
    fn content_salt() {
        let plaintext = payload();
        let mut changed = plaintext.clone();
        changed[PLAINTEXT_BYTES - 1] ^= 0x01;

        assert_ne!(salt_of(&changed), salt_of(&plaintext));
    }

    // other metadata gives another salt
    #[test]
    fn metadata_salt() {
        let plaintext = payload();
        let metadata = Metadata(*b"METADATA");

        let salt = derive_salt(&digest_of(&plaintext), &test_key(), &metadata);

        assert_ne!(salt, Ok(salt_of(&plaintext)));
        assert!(salt.is_ok());
    }

    // another segment size over the same bytes gives another salt
    #[test]
    fn segment_size_salt() {
        let plaintext = payload();
        let payload_length = PayloadLength(PLAINTEXT_BYTES as u64);
        let other_size = BlockSize(SEGMENT_BYTES.0 + 1);
        let digest = hash_content(&plaintext[..], other_size, payload_length)
            .expect("digest");

        let salt = derive_salt(&digest, &test_key(), &METADATA);

        assert_ne!(salt, Ok(salt_of(&plaintext)));
        assert!(salt.is_ok());
    }

    // another length gives another salt
    #[test]
    fn length_salt() {
        let plaintext = payload();

        let salt = salt_of(&plaintext[..PLAINTEXT_BYTES - 1]);

        assert_ne!(salt, salt_of(&plaintext));
    }

    // another content key gives another salt
    #[test]
    fn key_salt() {
        let plaintext = payload();
        let key = ContentKey::new([0x12; CONTENT_KEY_BYTES]);

        let salt = derive_salt(&digest_of(&plaintext), &key, &METADATA);

        assert_ne!(salt, Ok(salt_of(&plaintext)));
        assert!(salt.is_ok());
    }
}
