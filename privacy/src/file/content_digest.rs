//! The digest of a payload, which a repeatable seal checks every segment
//! against

use core::fmt;
use std::io::Read;

use hkdf::Hkdf;
use sha2::{Digest, Sha256};

use tape_crypto::hash::Hash;

use crate::file::content_key::ContentKey;
use crate::file::errors::FileError;
use crate::file::header::{count_segments, CIPHER_AES_256_GCM_SIV, VERSION};
use crate::file::metadata::Metadata;
use crate::file::reader::is_at_end;
use crate::file::salt::{Salt, SALT_BYTES, SALT_LABEL};
use crate::file::types::PlaintextLength;
use crate::segment::types::{SegmentIndex, SegmentSize};

/// A digest keeps this many bytes of each segment's SHA-256
pub const SEGMENT_CHECK_BYTES: usize = 16;

/// The SHA-256 of a whole payload, with a short check value for each segment
///
/// Only `hash_content` builds one, so the segment size and the length inside
/// always belong to the payload that was hashed. It takes 16 bytes of memory
/// per segment. The content hash never leaves the crate, since the plain
/// SHA-256 of a private file lets anyone confirm a guess at its content.
#[derive(Clone, Eq, PartialEq)]
pub struct ContentDigest {
    segment_bytes: SegmentSize,
    plaintext_length: PlaintextLength,
    content_hash: Hash,
    segment_checks: Vec<[u8; SEGMENT_CHECK_BYTES]>,
}

impl ContentDigest {
    /// The segment size the payload was cut at
    pub fn segment_bytes(&self) -> SegmentSize {
        self.segment_bytes
    }

    /// The length of the payload
    pub fn plaintext_length(&self) -> PlaintextLength {
        self.plaintext_length
    }

    /// Derive the salt of a seal of this payload under a key and metadata
    ///
    /// The info is the salt label, the segment size, the length, the
    /// metadata, the content hash, the format version and the cipher id. So
    /// equal inputs give an equal salt, and a later format or cipher never
    /// runs on the same key bytes. Only the sealer calls this.
    pub(crate) fn derive_salt(
        &self,
        key: &ContentKey,
        metadata: &Metadata,
    ) -> Result<Salt, FileError> {
        let segment_bytes = self.segment_bytes.0.to_le_bytes();
        let plaintext_length = self.plaintext_length.0.to_le_bytes();
        let hkdf = Hkdf::<Sha256>::new(None, key.as_bytes());
        let mut salt = Salt([0u8; SALT_BYTES]);
        hkdf.expand_multi_info(
            &[
                SALT_LABEL,
                &segment_bytes,
                &plaintext_length,
                &metadata.0,
                &self.content_hash.0,
                &[VERSION, CIPHER_AES_256_GCM_SIV],
            ],
            &mut salt.0,
        )
        .or(Err(FileError::KeyDerivation))?;

        Ok(salt)
    }

    /// Report whether these bytes are the segment the hash pass saw there
    pub(crate) fn is_segment_unchanged(
        &self,
        index: SegmentIndex,
        segment: &[u8],
    ) -> bool {
        let Ok(position) = usize::try_from(index.0) else {
            return false;
        };
        let Some(expected) = self.segment_checks.get(position) else {
            return false;
        };

        *expected == get_segment_check(segment)
    }

    /// Report whether a hash is the SHA-256 of the whole payload
    pub(crate) fn is_content_hash(&self, content_hash: &Hash) -> bool {
        self.content_hash == *content_hash
    }

    /// Swap in another content hash, for this crate's tests
    #[cfg(test)]
    pub fn set_content_hash(&mut self, content_hash: Hash) {
        self.content_hash = content_hash;
    }
}

impl fmt::Debug for ContentDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ContentDigest(redacted)")
    }
}

/// Hash a payload of `plaintext_length` bytes, cut into segments
///
/// This is the hash pass ahead of `seal_with_content_digest`. `segment_bytes`
/// is the segment size the seal will use. A reader with more or fewer bytes
/// than the stated length is refused with `PayloadLength`.
pub fn hash_content(
    mut reader: impl Read,
    segment_bytes: SegmentSize,
    plaintext_length: PlaintextLength,
) -> Result<ContentDigest, FileError> {
    if !segment_bytes.is_usable() {
        return Err(FileError::BadSegmentSize { segment_bytes });
    }

    let mut hasher = Sha256::new();
    let mut segment_checks = Vec::new();
    let mut segment = Vec::new();
    let mut remaining = plaintext_length.0;
    for _ in 0..count_segments(plaintext_length, segment_bytes).0 {
        let wanted = remaining.min(u64::from(segment_bytes.0));
        segment.clear();
        reader
            .by_ref()
            .take(wanted)
            .read_to_end(&mut segment)
            .map_err(FileError::from_io)?;
        if segment.len() as u64 != wanted {
            return Err(FileError::PayloadLength);
        }

        hasher.update(&segment);
        segment_checks.push(get_segment_check(&segment));
        remaining -= wanted;
    }
    if !is_at_end(&mut reader)? {
        return Err(FileError::PayloadLength);
    }

    Ok(ContentDigest {
        segment_bytes,
        plaintext_length,
        content_hash: Hash(hasher.finalize().into()),
        segment_checks,
    })
}

/// Take the first bytes of a segment's SHA-256 as its check value
fn get_segment_check(segment: &[u8]) -> [u8; SEGMENT_CHECK_BYTES] {
    let digest = Sha256::digest(segment);
    let mut check = [0u8; SEGMENT_CHECK_BYTES];
    check.copy_from_slice(&digest[..SEGMENT_CHECK_BYTES]);

    check
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::hash::hash;

    use crate::file::content_key::CONTENT_KEY_BYTES;
    use crate::segment::types::MAX_SEGMENT_BYTES;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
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
        let plaintext_length = PlaintextLength(plaintext.len() as u64);

        hash_content(plaintext, SEGMENT_BYTES, plaintext_length)
            .expect("digest")
    }

    fn salt_of(plaintext: &[u8]) -> Salt {
        digest_of(plaintext)
            .derive_salt(&test_key(), &METADATA)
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

    // a digest holds the plain SHA-256 of the payload and what it was cut by
    #[test]
    fn whole_hash() {
        let plaintext = payload();

        let digest = digest_of(&plaintext);

        assert!(digest.is_content_hash(&hash(&plaintext)));
        assert!(!digest.is_content_hash(&hash(&plaintext[1..])));
        assert_eq!(digest.segment_bytes(), SEGMENT_BYTES);
        assert_eq!(digest.plaintext_length().0, PLAINTEXT_BYTES as u64);
    }

    // a digest holds one 16-byte check value per segment, the last included
    #[test]
    fn segment_checks() {
        let plaintext = payload();
        let first = hash(&plaintext[..SEGMENT]);
        let tail = hash(&plaintext[2 * SEGMENT..]);

        let digest = digest_of(&plaintext);

        assert_eq!(SEGMENT_CHECK_BYTES, 16);
        assert_eq!(digest.segment_checks.len(), 3);
        assert_eq!(digest.segment_checks[0], first.0[..SEGMENT_CHECK_BYTES]);
        assert_eq!(digest.segment_checks[2], tail.0[..SEGMENT_CHECK_BYTES]);
    }

    // each segment matches at its own index and nowhere else
    #[test]
    fn unchanged_segments() {
        let plaintext = payload();
        let digest = digest_of(&plaintext);
        let first = &plaintext[..SEGMENT];
        let second = &plaintext[SEGMENT..2 * SEGMENT];
        let tail = &plaintext[2 * SEGMENT..];

        assert!(digest.is_segment_unchanged(SegmentIndex(0), first));
        assert!(digest.is_segment_unchanged(SegmentIndex(1), second));
        assert!(digest.is_segment_unchanged(SegmentIndex(2), tail));
        assert!(!digest.is_segment_unchanged(SegmentIndex(1), first));
        assert!(!digest.is_segment_unchanged(SegmentIndex(3), tail));
        assert!(!digest.is_segment_unchanged(SegmentIndex(u64::MAX), tail));
    }

    // one changed bit, a cut byte or an added byte fails a segment's check
    #[test]
    fn changed_segment() {
        let plaintext = payload();
        let digest = digest_of(&plaintext);
        let index = SegmentIndex(0);
        let mut flipped = plaintext[..SEGMENT].to_vec();
        flipped[SEGMENT - 1] ^= 0x01;

        assert!(!digest.is_segment_unchanged(index, &flipped));
        assert!(!digest.is_segment_unchanged(index, &plaintext[..SEGMENT - 1]));
        assert!(!digest.is_segment_unchanged(index, &plaintext[..SEGMENT + 1]));
    }

    // an empty payload has one empty segment and the hash of no bytes
    #[test]
    fn empty_payload() {
        let digest = digest_of(b"");

        assert!(digest.is_content_hash(&hash(b"")));
        assert_eq!(digest.segment_checks.len(), 1);
        assert!(digest.is_segment_unchanged(SegmentIndex(0), b""));
    }

    // the same payload gives the same digest, and another cut gives another
    #[test]
    fn repeatable() {
        let plaintext = payload();
        let plaintext_length = PlaintextLength(PLAINTEXT_BYTES as u64);
        let other_size = SegmentSize(SEGMENT_BYTES.0 + 1);

        let recut = hash_content(&plaintext[..], other_size, plaintext_length);

        assert_eq!(digest_of(&plaintext), digest_of(&plaintext));
        assert_ne!(recut, Ok(digest_of(&plaintext)));
        assert!(recut.is_ok());
    }

    // a reader with more or fewer bytes than the stated length is refused
    #[test]
    fn reader_length() {
        let plaintext = payload();
        let shorter = PlaintextLength(PLAINTEXT_BYTES as u64 - 1);
        let longer = PlaintextLength(PLAINTEXT_BYTES as u64 + 1);

        let extra = hash_content(&plaintext[..], SEGMENT_BYTES, shorter);
        let missing = hash_content(&plaintext[..], SEGMENT_BYTES, longer);

        assert_eq!(extra, Err(FileError::PayloadLength));
        assert_eq!(missing, Err(FileError::PayloadLength));
    }

    // a zero or oversized segment size is refused before any byte is read
    #[test]
    fn bad_segment_size() {
        let plaintext = payload();
        let plaintext_length = PlaintextLength(PLAINTEXT_BYTES as u64);
        let zero = SegmentSize(0);
        let large = SegmentSize(MAX_SEGMENT_BYTES.0 + 1);

        let zero_size = hash_content(&plaintext[..], zero, plaintext_length);
        let large_size = hash_content(&plaintext[..], large, plaintext_length);

        let bad_zero = FileError::BadSegmentSize {
            segment_bytes: zero,
        };
        let bad_large = FileError::BadSegmentSize {
            segment_bytes: large,
        };
        assert_eq!(zero_size, Err(bad_zero));
        assert_eq!(large_size, Err(bad_large));
    }

    // the debug form shows no hash or check byte
    #[test]
    fn redacted_debug() {
        let digest = digest_of(&payload());

        assert_eq!(format!("{digest:?}"), "ContentDigest(redacted)");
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

        let salt = digest_of(&plaintext).derive_salt(&test_key(), &metadata);

        assert_ne!(salt, Ok(salt_of(&plaintext)));
        assert!(salt.is_ok());
    }

    // another segment size over the same bytes gives another salt
    #[test]
    fn segment_size_salt() {
        let plaintext = payload();
        let plaintext_length = PlaintextLength(PLAINTEXT_BYTES as u64);
        let other_size = SegmentSize(SEGMENT_BYTES.0 + 1);
        let digest = hash_content(&plaintext[..], other_size, plaintext_length)
            .expect("digest");

        let salt = digest.derive_salt(&test_key(), &METADATA);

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

        let salt = digest_of(&plaintext).derive_salt(&key, &METADATA);

        assert_ne!(salt, Ok(salt_of(&plaintext)));
        assert!(salt.is_ok());
    }
}
