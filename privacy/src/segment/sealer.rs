//! Seals the segments of one file, each once and in order

use sha2::{Digest, Sha256};

use tape_crypto::hash::Hash;

use crate::file::content_digest::ContentDigest;
use crate::file::content_key::ContentKey;
use crate::file::errors::FileError;
use crate::file::header::{FileHeader, FIXED_HEADER_BYTES, HEADER_BYTES};
use crate::file::metadata::Metadata;
use crate::file::salt::Salt;
use crate::file::types::{PlaintextLength, StoredLength};
use crate::file::TAG_BYTES;
use crate::segment::cipher::SegmentCipher;
use crate::segment::types::{SegmentIndex, SegmentSize};

/// Seals a payload of known length, each segment once and in order
pub struct SegmentSealer {
    cipher: SegmentCipher,
    header: FileHeader,
    header_bytes: [u8; HEADER_BYTES],
    stored_length: StoredLength,
    next: u64,
    digest: Option<ContentDigest>,
    hasher: Sha256,
}

impl SegmentSealer {
    /// Start a seal under a fresh random salt
    ///
    /// Two seals of the same payload give two different files. This is the
    /// seal for input that can't be read twice.
    pub fn try_new(
        key: &ContentKey,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
    ) -> Result<Self, FileError> {
        let salt = Salt::try_new()?;

        Self::build(key, metadata, segment_bytes, plaintext_length, salt, None)
    }

    /// Start a seal under a salt derived from the content
    ///
    /// The same payload under the same key and metadata always seals to the
    /// same bytes. `digest` is what `hash_content` gave for the payload, and
    /// it sets the segment size and the length. A segment whose bytes differ
    /// from what the hash pass saw is refused with `ContentChanged` and
    /// stays unsealed, so every segment this sealer gives out belongs to the
    /// payload that was hashed.
    pub fn try_with_content_digest(
        key: &ContentKey,
        metadata: &Metadata,
        digest: ContentDigest,
    ) -> Result<Self, FileError> {
        let segment_bytes = digest.segment_bytes();
        let plaintext_length = digest.plaintext_length();
        let salt = digest.derive_salt(key, metadata)?;

        Self::build(
            key,
            metadata,
            segment_bytes,
            plaintext_length,
            salt,
            Some(digest),
        )
    }

    /// Start a seal under a fixed salt, for this crate's tests
    #[cfg(test)]
    pub fn try_with_salt(
        key: &ContentKey,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        salt: Salt,
    ) -> Result<Self, FileError> {
        Self::build(key, metadata, segment_bytes, plaintext_length, salt, None)
    }

    /// The fixed header of the file being sealed
    pub fn header(&self) -> &FileHeader {
        &self.header
    }

    /// The first bytes of the file: the fixed header, then the sealed metadata
    pub fn header_bytes(&self) -> [u8; HEADER_BYTES] {
        self.header_bytes
    }

    /// The stored length of the whole file
    pub fn stored_length(&self) -> StoredLength {
        self.stored_length
    }

    /// The plaintext length of the next segment, or zero after the last one
    pub fn next_plaintext_length(&self) -> PlaintextLength {
        if self.is_finished() {
            return PlaintextLength(0);
        }

        self.header.plaintext_length_at(SegmentIndex(self.next))
    }

    /// Report whether every segment is sealed
    pub fn is_finished(&self) -> bool {
        self.next == self.header.segment_count().0
    }

    /// Report whether the next segment is the last one
    pub fn is_next_last(&self) -> bool {
        self.next + 1 == self.header.segment_count().0
    }

    /// Seal the next segment in place and append its tag
    pub fn seal_next(
        &mut self,
        segment: &mut Vec<u8>,
    ) -> Result<(), FileError> {
        let tag = self.seal_in_place(segment)?;
        segment.extend_from_slice(&tag);

        Ok(())
    }

    /// Seal the next segment in place and return the tag that follows it
    ///
    /// Under a content digest, a segment that differs from what the hash
    /// pass saw fails with `ContentChanged` and is left as it was.
    pub fn seal_in_place(
        &mut self,
        segment: &mut [u8],
    ) -> Result<[u8; TAG_BYTES], FileError> {
        let index = SegmentIndex(self.next);
        if self.is_finished() {
            return Err(FileError::SegmentOutOfBounds { index });
        }

        let expected = self.header.plaintext_length_at(index);
        if segment.len() as u64 != expected.0 {
            return Err(FileError::SegmentLength { index });
        }

        self.check_segment(index, segment)?;
        let tag = self.cipher.seal_segment(index, segment)?;
        self.next += 1;

        Ok(tag)
    }

    fn build(
        key: &ContentKey,
        metadata: &Metadata,
        segment_bytes: SegmentSize,
        plaintext_length: PlaintextLength,
        salt: Salt,
        digest: Option<ContentDigest>,
    ) -> Result<Self, FileError> {
        let header = FileHeader::new(
            segment_bytes,
            plaintext_length,
            key.key_hash(),
            salt,
        );
        let stored_length = header.stored_length()?;
        let cipher = SegmentCipher::try_new(key, &header)?;
        let sealed_metadata = cipher.seal_metadata(metadata)?;

        let mut header_bytes = [0u8; HEADER_BYTES];
        header_bytes[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
        header_bytes[FIXED_HEADER_BYTES..].copy_from_slice(&sealed_metadata);

        Ok(Self {
            cipher,
            header,
            header_bytes,
            stored_length,
            next: 0,
            digest,
            hasher: Sha256::new(),
        })
    }

    /// Check a segment against the content digest before it is sealed
    ///
    /// A seal under a random salt has no digest and skips this.
    fn check_segment(
        &mut self,
        index: SegmentIndex,
        segment: &[u8],
    ) -> Result<(), FileError> {
        let Some(digest) = &self.digest else {
            return Ok(());
        };

        // a segment that changed since the hash pass is never sealed, so no
        // two different segments exist under one content salt and index
        if !digest.is_segment_unchanged(index, segment) {
            return Err(FileError::ContentChanged);
        }

        self.hasher.update(segment);
        if index.0 + 1 < self.header.segment_count().0 {
            return Ok(());
        }

        let actual = Hash(self.hasher.finalize_reset().into());
        if !digest.is_content_hash(&actual) {
            return Err(FileError::ContentChanged);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::hash::hash;

    use crate::file::content_digest::hash_content;
    use crate::file::content_key::CONTENT_KEY_BYTES;
    use crate::file::header::get_stored_length;
    use crate::file::salt::SALT_BYTES;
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

    fn sealer() -> SegmentSealer {
        let key = test_key();
        let plaintext_length = plaintext_length();

        SegmentSealer::try_new(&key, &METADATA, SEGMENT_BYTES, plaintext_length)
            .expect("sealer")
    }

    fn seal_salted(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let mut sealer = SegmentSealer::try_with_salt(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
            SALT,
        )
        .expect("sealer");

        let mut file = sealer.header_bytes().to_vec();
        for plain in plaintext.chunks(SEGMENT_BYTES.0 as usize) {
            let mut segment = plain.to_vec();
            sealer.seal_next(&mut segment).expect("seal");
            file.extend_from_slice(&segment);
        }

        file
    }

    fn digest_of(hashed: &[u8]) -> ContentDigest {
        let plaintext_length = PlaintextLength(hashed.len() as u64);

        hash_content(hashed, SEGMENT_BYTES, plaintext_length).expect("digest")
    }

    fn content_sealer(hashed: &[u8]) -> SegmentSealer {
        let key = test_key();
        let digest = digest_of(hashed);

        SegmentSealer::try_with_content_digest(&key, &METADATA, digest)
            .expect("sealer")
    }

    // seal whole segments from `plaintext` until one is refused
    fn seal_content(
        sealer: &mut SegmentSealer,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, FileError> {
        let mut file = sealer.header_bytes().to_vec();
        for plain in plaintext.chunks(SEGMENT_BYTES.0 as usize) {
            let mut segment = plain.to_vec();
            sealer.seal_next(&mut segment)?;
            file.extend_from_slice(&segment);
        }

        Ok(file)
    }

    // a content sealer takes its salt and its lengths from the digest
    #[test]
    fn content_salt() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];
        let key = test_key();
        let expected = digest_of(&plaintext).derive_salt(&key, &METADATA);

        let sealer = content_sealer(&plaintext);

        assert_eq!(Ok(sealer.header().salt), expected);
        assert_eq!(sealer.header().segment_bytes, SEGMENT_BYTES);
        assert_eq!(sealer.header().plaintext_length, plaintext_length());
    }

    // only the segment before the end counts as the last one
    #[test]
    fn next_last() {
        let mut sealer = sealer();
        let before = sealer.is_next_last();
        sealer
            .seal_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        let at_last = sealer.is_next_last();
        sealer.seal_next(&mut vec![0u8; TAIL_BYTES]).expect("second");

        assert!(!before);
        assert!(at_last);
        assert!(!sealer.is_next_last());
    }

    // the same content seals to the same file, header and segments alike
    #[test]
    fn repeatable() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];

        let first = seal_content(&mut content_sealer(&plaintext), &plaintext);
        let second = seal_content(&mut content_sealer(&plaintext), &plaintext);

        assert_eq!(first, second);
        assert!(first.is_ok());
    }

    // a changed first segment is refused before anything is sealed
    #[test]
    fn content_changed() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut changed = hashed;
        changed[0] ^= 0x01;
        let mut sealer = content_sealer(&hashed);
        let full = u64::from(SEGMENT_BYTES.0);

        let sealed = seal_content(&mut sealer, &changed);

        assert_eq!(sealed, Err(FileError::ContentChanged));
        assert_eq!(sealer.next_plaintext_length().0, full);
    }

    // a refused segment is left as it was, and the hashed bytes still seal
    #[test]
    fn refused_segment() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut changed = vec![0x71u8; TAIL_BYTES];
        let mut tail = hashed[..TAIL_BYTES].to_vec();
        let mut sealer = content_sealer(&hashed);
        sealer
            .seal_next(&mut hashed[..SEGMENT_BYTES.0 as usize].to_vec())
            .expect("first");

        let refused = sealer.seal_next(&mut changed);
        let sealed = sealer.seal_next(&mut tail);

        assert_eq!(refused, Err(FileError::ContentChanged));
        assert_eq!(changed, [0x71u8; TAIL_BYTES]);
        assert_eq!(sealed, Ok(()));
        assert!(sealer.is_finished());
    }

    // segments that pass their checks still fail a wrong whole-content hash
    #[test]
    fn whole_hash() {
        let hashed = [0x70u8; PLAINTEXT_BYTES];
        let mut digest = digest_of(&hashed);
        digest.set_content_hash(hash(b"other content"));
        let key = test_key();
        let mut sealer =
            SegmentSealer::try_with_content_digest(&key, &METADATA, digest)
                .expect("sealer");

        let sealed = seal_content(&mut sealer, &hashed);
        let retried = sealer.seal_next(&mut hashed[..TAIL_BYTES].to_vec());

        assert_eq!(sealed, Err(FileError::ContentChanged));
        assert_eq!(retried, Err(FileError::ContentChanged));
        assert_eq!(sealer.next_plaintext_length().0, TAIL_BYTES as u64);
    }

    // an empty payload seals under the hash of no bytes
    #[test]
    fn empty_content() {
        let mut sealer = content_sealer(b"");
        let mut segment = Vec::new();

        let sealed = sealer.seal_next(&mut segment);

        assert_eq!(sealed, Ok(()));
        assert!(sealer.is_finished());
        assert_eq!(segment.len(), TAG_BYTES);
    }

    // a sealer reports its header, its lengths and when it is done
    #[test]
    fn state() {
        let mut sealer = sealer();
        let stored_length =
            get_stored_length(plaintext_length(), SEGMENT_BYTES);
        let full = PlaintextLength(u64::from(SEGMENT_BYTES.0));
        let tail = PlaintextLength(TAIL_BYTES as u64);

        assert_eq!(sealer.header().plaintext_length, plaintext_length());
        assert_eq!(sealer.header().segment_bytes, SEGMENT_BYTES);
        assert_eq!(sealer.header().key_hash, test_key().key_hash());
        assert_eq!(Ok(sealer.stored_length()), stored_length);
        assert_eq!(sealer.next_plaintext_length(), full);

        sealer
            .seal_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        assert_eq!(sealer.next_plaintext_length(), tail);
        assert!(!sealer.is_finished());

        sealer.seal_next(&mut vec![0u8; TAIL_BYTES]).expect("second");
        assert_eq!(sealer.next_plaintext_length(), PlaintextLength(0));
        assert!(sealer.is_finished());
    }

    // a sealed segment grows by its tag and no longer holds its plaintext
    #[test]
    fn sealed_segment() {
        let mut sealer = sealer();
        let plaintext = vec![0x70u8; SEGMENT_BYTES.0 as usize];
        let mut segment = plaintext.clone();

        sealer.seal_next(&mut segment).expect("seal");

        assert_eq!(segment.len(), plaintext.len() + TAG_BYTES);
        assert_ne!(segment[..plaintext.len()], plaintext[..]);
    }

    // a sealer refuses a segment of the wrong length and one past the end
    #[test]
    fn bounds() {
        let mut sealer = sealer();

        let short = sealer.seal_next(&mut vec![0u8; TAIL_BYTES]);
        sealer
            .seal_next(&mut vec![0u8; SEGMENT_BYTES.0 as usize])
            .expect("first");
        sealer.seal_next(&mut vec![0u8; TAIL_BYTES]).expect("second");
        let extra = sealer.seal_next(&mut Vec::new());

        let wrong_length = FileError::SegmentLength {
            index: SegmentIndex(0),
        };
        let past_end = FileError::SegmentOutOfBounds {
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

        let zero_size = SegmentSealer::try_new(&key, &METADATA, zero, small);
        let large_size = SegmentSealer::try_new(&key, &METADATA, large, small);
        let huge_payload =
            SegmentSealer::try_new(&key, &METADATA, SEGMENT_BYTES, huge);

        let bad_zero = FileError::BadSegmentSize {
            segment_bytes: zero,
        };
        let bad_large = FileError::BadSegmentSize {
            segment_bytes: large,
        };
        assert_eq!(zero_size.err(), Some(bad_zero));
        assert_eq!(large_size.err(), Some(bad_large));
        assert_eq!(huge_payload.err(), Some(FileError::PayloadTooLarge));
    }

    // two sealers under one key draw two salts
    #[test]
    fn fresh_salt() {
        let first = sealer();
        let second = sealer();

        assert_ne!(first.header().salt, second.header().salt);
        assert_ne!(first.header_bytes(), second.header_bytes());
    }

    // one salt, key and payload always seal to the same file
    #[test]
    fn fixed_salt() {
        let plaintext = [0x70u8; PLAINTEXT_BYTES];

        let first = seal_salted(&plaintext);
        let second = seal_salted(&plaintext);

        let header = FileHeader::unpack(&first).expect("header");
        assert_eq!(first, second);
        assert_eq!(header.salt, SALT);
        assert_eq!(first.len(), HEADER_BYTES + PLAINTEXT_BYTES + 2 * TAG_BYTES);
    }
}
