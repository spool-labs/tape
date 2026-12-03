//! Encrypts the segments of one object, each once and in order

use core::mem::take;

use tape_crypto::hash::{Hash, Sha256};
use tape_digest::content_digest::ContentDigest;
use tape_digest::types::BlockIndex;

use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::header::{ObjectHeader, FIXED_HEADER_BYTES, HEADER_BYTES};
use crate::object::metadata::Metadata;
use crate::object::salt::{derive_salt, Salt};
use crate::object::types::{EncryptedLength, PlaintextLength};
use crate::object::TAG_BYTES;
use crate::segment::cipher::SegmentCipher;
use crate::segment::types::{SegmentIndex, SegmentSize};

/// Encrypts a payload of known length, each segment once and in order
pub struct SegmentEncryptor {
    cipher: SegmentCipher,
    header: ObjectHeader,
    header_bytes: [u8; HEADER_BYTES],
    encrypted_length: EncryptedLength,
    next: u64,
    digest: Option<ContentDigest>,
    hasher: Sha256,
}

impl SegmentEncryptor {
    /// Start an encryption under a fresh random salt
    ///
    /// Two encryptions of the same payload give two different objects. This
    /// is the call for input that can't be read twice.
    pub fn try_new(
        key: &ContentKey,
        encryption_index: u16,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
    ) -> Result<Self, ObjectError> {
        let salt = Salt::try_new()?;

        Self::build(
            key,
            encryption_index,
            metadata,
            segment_bytes,
            plaintext_length,
            salt,
            None,
        )
    }

    /// Start an encryption under a salt derived from the content
    ///
    /// The same payload under the same key and metadata always encrypts to
    /// the same bytes. `digest` is what `hash_content` gave for the payload,
    /// and it sets the segment size and the length. A segment whose bytes
    /// differ from what the hash pass saw is refused with `ContentChanged`
    /// and stays plain, so every segment this encryptor gives out belongs to
    /// the payload that was hashed.
    pub fn try_with_content_digest(
        key: &ContentKey,
        encryption_index: u16,
        metadata: &Metadata,
        digest: ContentDigest,
    ) -> Result<Self, ObjectError> {
        let segment_bytes = SegmentSize(digest.block_bytes().0);
        let plaintext_length = PlaintextLength(digest.payload_length().0);
        let salt = derive_salt(&digest, key, metadata)?;

        Self::build(
            key,
            encryption_index,
            metadata,
            segment_bytes,
            plaintext_length,
            salt,
            Some(digest),
        )
    }

    /// Start an encryption under a fixed salt, for this crate's tests
    #[cfg(test)]
    pub fn try_with_salt(
        key: &ContentKey,
        encryption_index: u16,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        salt: Salt,
    ) -> Result<Self, ObjectError> {
        Self::build(
            key,
            encryption_index,
            metadata,
            segment_bytes,
            plaintext_length,
            salt,
            None,
        )
    }

    /// The fixed header of the object being encrypted
    pub fn header(&self) -> &ObjectHeader {
        &self.header
    }

    /// The object's first bytes: the fixed header, then the encrypted metadata
    pub fn header_bytes(&self) -> [u8; HEADER_BYTES] {
        self.header_bytes
    }

    /// The encrypted length of the whole object
    pub fn encrypted_length(&self) -> EncryptedLength {
        self.encrypted_length
    }

    /// The plaintext length of the next segment, or zero after the last one
    pub fn next_plaintext_length(&self) -> PlaintextLength {
        if self.is_finished() {
            return PlaintextLength(0);
        }

        self.header.plaintext_length_at(SegmentIndex(self.next))
    }

    /// Report whether every segment is encrypted
    pub fn is_finished(&self) -> bool {
        self.next == self.header.segment_count().0
    }

    /// Report whether the next segment is the last one
    pub fn is_next_last(&self) -> bool {
        self.next + 1 == self.header.segment_count().0
    }

    /// Encrypt the next segment in place and append its tag
    pub fn encrypt_next(
        &mut self,
        segment: &mut Vec<u8>,
    ) -> Result<(), ObjectError> {
        let tag = self.encrypt_in_place(segment)?;
        segment.extend_from_slice(&tag);

        Ok(())
    }

    /// Encrypt the next segment in place and return the tag that follows it
    ///
    /// Under a content digest, a segment that differs from what the hash
    /// pass saw fails with `ContentChanged` and is left as it was.
    pub fn encrypt_in_place(
        &mut self,
        segment: &mut [u8],
    ) -> Result<[u8; TAG_BYTES], ObjectError> {
        let index = SegmentIndex(self.next);
        if self.is_finished() {
            return Err(ObjectError::SegmentOutOfBounds { index });
        }

        let expected = self.header.plaintext_length_at(index);
        if segment.len() as u64 != expected.0 {
            return Err(ObjectError::SegmentLength { index });
        }

        self.check_segment(index, segment)?;
        let tag = self.cipher.encrypt_segment(index, segment)?;
        self.next += 1;

        Ok(tag)
    }

    fn build(
        key: &ContentKey,
        encryption_index: u16,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        salt: Salt,
        digest: Option<ContentDigest>,
    ) -> Result<Self, ObjectError> {
        let header = ObjectHeader::new(
            encryption_index,
            segment_bytes,
            plaintext_length,
            key.get_hash(),
            salt,
        );
        let encrypted_length = header.encrypted_length()?;
        let cipher = SegmentCipher::try_new(key, &header)?;
        let encrypted_metadata = cipher.encrypt_metadata(metadata)?;

        let mut header_bytes = [0u8; HEADER_BYTES];
        header_bytes[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
        header_bytes[FIXED_HEADER_BYTES..].copy_from_slice(&encrypted_metadata);

        Ok(Self {
            cipher,
            header,
            header_bytes,
            encrypted_length,
            next: 0,
            digest,
            hasher: Sha256::new(),
        })
    }

    /// Check a segment against the content digest before it is encrypted
    ///
    /// An encryption under a random salt has no digest and skips this.
    fn check_segment(
        &mut self,
        index: SegmentIndex,
        segment: &[u8],
    ) -> Result<(), ObjectError> {
        let Some(digest) = &self.digest else {
            return Ok(());
        };

        // a segment that changed since the hash pass is never encrypted, so
        // no two different segments exist under one content salt and index
        if !digest.is_block_unchanged(BlockIndex(index.0), segment) {
            return Err(ObjectError::ContentChanged);
        }

        self.hasher.update(segment);
        if index.0 + 1 < self.header.segment_count().0 {
            return Ok(());
        }

        let actual = Hash(take(&mut self.hasher).finish());
        if !digest.is_content_hash(&actual) {
            return Err(ObjectError::ContentChanged);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{BlockSize, PayloadLength};

    use crate::object::content_key::CONTENT_KEY_BYTES;
    use crate::object::header::get_encrypted_length;
    use crate::object::salt::SALT_BYTES;
    use crate::segment::types::MAX_SEGMENT_BYTES;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const TAIL_BYTES: usize = 6;
    const PLAINTEXT_BYTES: usize = SEGMENT_BYTES.0 as usize + TAIL_BYTES;
    const METADATA: Metadata = Metadata(*b"metadata");
    const SALT: Salt = Salt([0x44; SALT_BYTES]);

    fn test_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn plaintext_length() -> PlaintextLength {
        PlaintextLength(PLAINTEXT_BYTES as u64)
    }

    fn encryptor() -> SegmentEncryptor {
        let key = test_key();
        let plaintext_length = plaintext_length();

        SegmentEncryptor::try_new(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
        )
        .expect("encryptor")
    }

    fn encrypt_salted(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let mut encryptor = SegmentEncryptor::try_with_salt(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
            SALT,
        )
        .expect("encryptor");

        let mut object = encryptor.header_bytes().to_vec();
        for plain in plaintext.chunks(SEGMENT_BYTES.0 as usize) {
            let mut segment = plain.to_vec();
            encryptor.encrypt_next(&mut segment).expect("encrypt");
            object.extend_from_slice(&segment);
        }

        object
    }

    fn digest_of(hashed: &[u8]) -> ContentDigest {
        let block_bytes = BlockSize(SEGMENT_BYTES.0);
        let payload_length = PayloadLength(hashed.len() as u64);

        hash_content(hashed, block_bytes, payload_length).expect("digest")
    }

    fn content_encryptor(hashed: &[u8]) -> SegmentEncryptor {
        let key = test_key();
        let digest = digest_of(hashed);

        SegmentEncryptor::try_with_content_digest(&key, 0, &METADATA, digest)
            .expect("encryptor")
    }

    // encrypt whole segments from `plaintext` until one is refused
    fn encrypt_content(
        encryptor: &mut SegmentEncryptor,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, ObjectError> {
        let mut object = encryptor.header_bytes().to_vec();
        for plain in plaintext.chunks(SEGMENT_BYTES.0 as usize) {
            let mut segment = plain.to_vec();
            encryptor.encrypt_next(&mut segment)?;
            object.extend_from_slice(&segment);
        }

        Ok(object)
    }

    // a content encryptor takes its salt and its lengths from the digest
    #[test]
    fn content_salt() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];
        let key = test_key();
        let expected = derive_salt(&digest_of(&plaintext), &key, &METADATA);

        let encryptor = content_encryptor(&plaintext);

        assert_eq!(Ok(encryptor.header().salt), expected);
        assert_eq!(encryptor.header().segment_bytes, SEGMENT_BYTES);
        assert_eq!(encryptor.header().plaintext_length, plaintext_length());
    }

    // only the segment before the end counts as the last one
    #[test]
    fn next_last() {
        let mut encryptor = encryptor();
        let before = encryptor.is_next_last();
        encryptor
            .encrypt_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        let at_last = encryptor.is_next_last();
        encryptor.encrypt_next(&mut vec![0u8; TAIL_BYTES]).expect("second");

        assert!(!before);
        assert!(at_last);
        assert!(!encryptor.is_next_last());
    }

    // the same content encrypts to the same object, header and segments alike
    #[test]
    fn repeatable() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];

        let first =
            encrypt_content(&mut content_encryptor(&plaintext), &plaintext);
        let second =
            encrypt_content(&mut content_encryptor(&plaintext), &plaintext);

        assert_eq!(first, second);
        assert!(first.is_ok());
    }

    // a changed first segment is refused before anything is encrypted
    #[test]
    fn content_changed() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut changed = hashed;
        changed[0] ^= 0x01;
        let mut encryptor = content_encryptor(&hashed);
        let full = u64::from(SEGMENT_BYTES.0);

        let encrypted = encrypt_content(&mut encryptor, &changed);

        assert_eq!(encrypted, Err(ObjectError::ContentChanged));
        assert_eq!(encryptor.next_plaintext_length().0, full);
    }

    // a refused segment is left as it was, and the hashed bytes still encrypt
    #[test]
    fn refused_segment() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut changed = vec![0x71u8; TAIL_BYTES];
        let mut tail = hashed[..TAIL_BYTES].to_vec();
        let mut encryptor = content_encryptor(&hashed);
        encryptor
            .encrypt_next(&mut hashed[..SEGMENT_BYTES.0 as usize].to_vec())
            .expect("first");

        let refused = encryptor.encrypt_next(&mut changed);
        let encrypted = encryptor.encrypt_next(&mut tail);

        assert_eq!(refused, Err(ObjectError::ContentChanged));
        assert_eq!(changed, [0x71u8; TAIL_BYTES]);
        assert_eq!(encrypted, Ok(()));
        assert!(encryptor.is_finished());
    }

    // segments that pass their checks still fail a wrong whole-content hash
    #[test]
    fn whole_hash() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut encryptor = content_encryptor(&hashed);
        // the running hash takes bytes the hash pass never saw
        encryptor.hasher.update(b"other content");

        let encrypted = encrypt_content(&mut encryptor, &hashed);
        let retried =
            encryptor.encrypt_next(&mut hashed[..TAIL_BYTES].to_vec());

        assert_eq!(encrypted, Err(ObjectError::ContentChanged));
        assert_eq!(retried, Err(ObjectError::ContentChanged));
        assert_eq!(encryptor.next_plaintext_length().0, TAIL_BYTES as u64);
    }

    // an empty payload encrypts under the hash of no bytes
    #[test]
    fn empty_content() {
        let mut encryptor = content_encryptor(b"");
        let mut segment = Vec::new();

        let encrypted = encryptor.encrypt_next(&mut segment);

        assert_eq!(encrypted, Ok(()));
        assert!(encryptor.is_finished());
        assert_eq!(segment.len(), TAG_BYTES);
    }

    // an encryptor reports its header, its lengths and when it is done
    #[test]
    fn state() {
        let mut encryptor = encryptor();
        let encrypted_length =
            get_encrypted_length(plaintext_length(), SEGMENT_BYTES);
        let full = PlaintextLength(u64::from(SEGMENT_BYTES.0));
        let tail = PlaintextLength(TAIL_BYTES as u64);

        assert_eq!(encryptor.header().plaintext_length, plaintext_length());
        assert_eq!(encryptor.header().segment_bytes, SEGMENT_BYTES);
        assert_eq!(
            encryptor.header().content_key_hash,
            test_key().get_hash()
        );
        assert_eq!(Ok(encryptor.encrypted_length()), encrypted_length);
        assert_eq!(encryptor.next_plaintext_length(), full);

        encryptor
            .encrypt_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        assert_eq!(encryptor.next_plaintext_length(), tail);
        assert!(!encryptor.is_finished());

        encryptor.encrypt_next(&mut vec![0u8; TAIL_BYTES]).expect("second");
        assert_eq!(encryptor.next_plaintext_length(), PlaintextLength(0));
        assert!(encryptor.is_finished());
    }

    // an encrypted segment grows by its tag and no longer holds its plaintext
    #[test]
    fn encrypted_segment() {
        let mut encryptor = encryptor();
        let plaintext = vec![0x70u8; SEGMENT_BYTES.0 as usize];
        let mut segment = plaintext.clone();

        encryptor.encrypt_next(&mut segment).expect("encrypt");

        assert_eq!(segment.len(), plaintext.len() + TAG_BYTES);
        assert_ne!(segment[..plaintext.len()], plaintext[..]);
    }

    // an encryptor refuses a segment of the wrong length and one past the end
    #[test]
    fn bounds() {
        let mut encryptor = encryptor();

        let short = encryptor.encrypt_next(&mut vec![0u8; TAIL_BYTES]);
        encryptor
            .encrypt_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        encryptor.encrypt_next(&mut vec![0u8; TAIL_BYTES]).expect("second");
        let extra = encryptor.encrypt_next(&mut Vec::new());

        let wrong_length = ObjectError::SegmentLength {
            index: SegmentIndex(0),
        };
        let past_end = ObjectError::SegmentOutOfBounds {
            index: SegmentIndex(2),
        };
        assert_eq!(short, Err(wrong_length));
        assert_eq!(extra, Err(past_end));
    }

    // a zero or oversized segment size and an oversized payload are refused
    #[test]
    fn refusals() {
        let key = test_key();
        let zero = SegmentSize(0);
        let large = SegmentSize(MAX_SEGMENT_BYTES.0 + 1);
        let small = PlaintextLength(10);
        let huge = PlaintextLength(u64::MAX);

        let zero_size =
            SegmentEncryptor::try_new(&key, 0, &METADATA, zero, small);
        let large_size =
            SegmentEncryptor::try_new(&key, 0, &METADATA, large, small);
        let huge_payload =
            SegmentEncryptor::try_new(&key, 0, &METADATA, SEGMENT_BYTES, huge);

        let bad_zero = ObjectError::BadSegmentSize {
            segment_bytes: zero,
        };
        let bad_large = ObjectError::BadSegmentSize {
            segment_bytes: large,
        };
        assert_eq!(zero_size.err(), Some(bad_zero));
        assert_eq!(large_size.err(), Some(bad_large));
        assert_eq!(huge_payload.err(), Some(ObjectError::PayloadTooLarge));
    }

    // two encryptors under one key draw two salts
    #[test]
    fn fresh_salt() {
        let first = encryptor();
        let second = encryptor();

        assert_ne!(first.header().salt, second.header().salt);
        assert_ne!(first.header_bytes(), second.header_bytes());
    }

    // one salt, key and payload always encrypt to the same object
    #[test]
    fn fixed_salt() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];

        let first = encrypt_salted(&plaintext);
        let second = encrypt_salted(&plaintext);

        let header = ObjectHeader::unpack(&first).expect("header");
        assert_eq!(first, second);
        assert_eq!(header.salt, SALT);
        assert_eq!(first.len(), HEADER_BYTES + PLAINTEXT_BYTES + 2 * TAG_BYTES);
    }
}
