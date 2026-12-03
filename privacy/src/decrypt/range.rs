//! Decrypts one plaintext range of an object, one verified segment at a time

use core::ops::Range;

use crate::decrypt::payload::find_segments;
use crate::decrypt::segments::SegmentDecryptor;
use crate::errors::PrivacyError;
use crate::object::errors::ObjectError;
use crate::object::types::{EncryptedOffset, PlaintextOffset};
use crate::segment::types::SegmentIndex;

/// One plaintext range of a private object, decrypted as bytes are fed in
///
/// The caller fetches `byte_range` and feeds its bytes in order. A segment
/// gives its plaintext only after its tag verifies, so no unchecked
/// plaintext leaves this range.
pub struct EncryptedRange {
    decryptor: SegmentDecryptor,
    wanted: Range<PlaintextOffset>,
    stored: Range<EncryptedOffset>,

    next: SegmentIndex,
    end: SegmentIndex,
    segment: Vec<u8>,
    failure: Option<ObjectError>,
}

impl EncryptedRange {
    /// Start a plaintext range of an object whose head passed its checks
    ///
    /// A range that runs past the plaintext, or whose ends are swapped,
    /// fails with `ObjectError::RangeOutOfBounds`.
    pub fn try_new(
        decryptor: SegmentDecryptor,
        range: Range<PlaintextOffset>,
    ) -> Result<Self, PrivacyError> {
        let segments = find_segments(decryptor.header(), &range)?;
        let last = SegmentIndex(segments.end.0 - 1);
        let stored_start = decryptor.encrypted_range(segments.start)?.start;
        let stored_end = decryptor.encrypted_range(last)?.end;

        Ok(Self {
            decryptor,
            wanted: range,
            stored: stored_start..stored_end,
            next: segments.start,
            end: segments.end,
            segment: Vec::new(),
            failure: None,
        })
    }

    /// The caller fetches this stored byte range and feeds it to `decrypt_next`
    ///
    /// The range covers the whole segments that hold the plaintext range,
    /// tags included. The head sits ahead of the first segment and is left
    /// out, also for a range that covers the whole object. An empty range
    /// still covers the segment it points into, so every read checks a tag.
    pub fn byte_range(&self) -> Range<EncryptedOffset> {
        self.stored.start..self.stored.end
    }

    /// Take the next stored bytes and return the plaintext they complete
    ///
    /// The bytes come in order, in pieces of any size, and the plaintext is
    /// trimmed to the range. A segment that fails its check gives an error
    /// and none of its bytes, and so do bytes past the end of the range.
    /// Every call after a failure fails the same way.
    pub fn decrypt_next(
        &mut self,
        stored: &[u8],
    ) -> Result<Vec<u8>, PrivacyError> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone().into());
        }

        match self.take_stored(stored) {
            Ok(plain) => Ok(plain),
            Err(failure) => {
                self.failure = Some(failure.clone());
                Err(failure.into())
            }
        }
    }

    /// End the range once every stored byte of it is fed in
    ///
    /// A feed that stopped before the end of the range fails with
    /// `ObjectError::SegmentLength`, and one that failed earlier fails with
    /// its first error again.
    pub fn finish(self) -> Result<(), PrivacyError> {
        if let Some(failure) = self.failure {
            return Err(failure.into());
        }
        if self.next != self.end {
            let index = self.next;
            return Err(ObjectError::SegmentLength { index }.into());
        }

        Ok(())
    }

    /// Fill segments from stored bytes and collect the plaintext in range
    fn take_stored(
        &mut self,
        mut stored: &[u8],
    ) -> Result<Vec<u8>, ObjectError> {
        let mut plain = Vec::new();
        while !stored.is_empty() {
            if self.next == self.end {
                return Err(ObjectError::TrailingBytes);
            }

            let needed = self.count_stored_bytes()?;
            let take = stored.len().min(needed - self.segment.len());
            let (piece, rest) = stored.split_at(take);
            self.segment.extend_from_slice(piece);
            stored = rest;
            if self.segment.len() == needed {
                self.decrypt_segment(&mut plain)?;
            }
        }

        Ok(plain)
    }

    /// Count the stored bytes of the segment being filled, tag included
    fn count_stored_bytes(&self) -> Result<usize, ObjectError> {
        let range = self.decryptor.encrypted_range(self.next)?;

        Ok((range.end.0 - range.start.0) as usize)
    }

    /// Decrypt the buffered segment and keep the part inside the range
    fn decrypt_segment(
        &mut self,
        plain: &mut Vec<u8>,
    ) -> Result<(), ObjectError> {
        let index = self.next;
        self.decryptor.decrypt_segment(index, &mut self.segment)?;

        let segment_size = u64::from(self.decryptor.header().segment_bytes.0);
        let segment_start = self.next.0 * segment_size;
        let length = self.segment.len() as u64;
        let from = self.wanted.start.0.saturating_sub(segment_start);
        let from = from.min(length) as usize;
        let to = self.wanted.end.0.saturating_sub(segment_start);
        let to = to.min(length) as usize;
        plain.extend_from_slice(&self.segment[from..to]);

        self.segment.clear();
        self.next = SegmentIndex(self.next.0 + 1);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_core::types::{ContentType, StorageUnits};
    use tape_crypto::address::Address;

    use crate::decrypt::header::EncryptedHeader;
    use crate::encrypt::payload::encrypt_payload_with_segment_bytes;
    use crate::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use crate::keys::read_key::ReadKey;
    use crate::object::header::HEADER_BYTES;
    use crate::object::metadata::to_metadata;
    use crate::object::types::PlaintextLength;
    use crate::object::TAG_BYTES;
    use crate::segment::types::SegmentSize;

    const NAME: &[u8] = b"notes/a.bin";
    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;

    // the tests encrypt this many bytes: three full segments and a short one
    const PLAIN_BYTES: usize = 3 * SEGMENT + 22;

    // a feed in pieces of this size splits inside every tag
    const SPLIT_TAG: usize = STORED_SEGMENT - TAG_BYTES / 2;

    fn read_key() -> ReadKey {
        let key = EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES]);

        ReadKey::from_encryption_key(&key, Address::new_unique(), 1, 0, 0)
            .expect("tape read key")
    }

    fn payload(length: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(length);
        for at in 0..length {
            bytes.push((at * 31 % 251) as u8);
        }

        bytes
    }

    // encrypt a payload under the object encryption key of `NAME`, in small segments
    fn encrypt(key: &ReadKey, payload: &[u8]) -> Vec<u8> {
        let (content_key, encryption_index) =
            key.write_content_key(NAME).expect("object encryption key");
        let mut encrypted = Vec::new();
        encrypt_payload_with_segment_bytes(
            &content_key,
            encryption_index,
            &to_metadata(ContentType::TextPlain),
            SEGMENT_BYTES,
            payload,
            PlaintextLength(payload.len() as u64),
            &mut encrypted,
        )
        .expect("encrypt");

        encrypted
    }

    fn offsets(wanted: Range<usize>) -> Range<PlaintextOffset> {
        let start = PlaintextOffset(wanted.start as u64);

        start..PlaintextOffset(wanted.end as u64)
    }

    // check the head of an encrypted object and start a plaintext range of it
    fn try_begin(
        key: &ReadKey,
        encrypted: &[u8],
        wanted: Range<usize>,
    ) -> Result<EncryptedRange, PrivacyError> {
        let stored_size = StorageUnits::from_bytes(encrypted.len() as u64);
        let head = &encrypted[..HEADER_BYTES];
        let header = EncryptedHeader::try_new(key, NAME, head, stored_size)?;

        header.into_range(offsets(wanted))
    }

    fn begin(
        key: &ReadKey,
        encrypted: &[u8],
        wanted: Range<usize>,
    ) -> EncryptedRange {
        try_begin(key, encrypted, wanted).expect("start the range")
    }

    // fetch the stored bytes of a range from an encrypted object
    fn fetch(range: &EncryptedRange, encrypted: &[u8]) -> Vec<u8> {
        let stored = range.byte_range();

        encrypted[stored.start.0 as usize..stored.end.0 as usize].to_vec()
    }

    // feed stored bytes in pieces of one size, and end the range
    fn feed(
        mut range: EncryptedRange,
        stored: &[u8],
        piece_bytes: usize,
    ) -> Result<Vec<u8>, PrivacyError> {
        let mut plain = Vec::new();
        for piece in stored.chunks(piece_bytes) {
            plain.extend(range.decrypt_next(piece)?);
        }
        range.finish()?;

        Ok(plain)
    }

    // decrypt a plaintext range of an encrypted object, fed in pieces of one
    // size
    fn read(
        key: &ReadKey,
        encrypted: &[u8],
        wanted: Range<usize>,
        piece_bytes: usize,
    ) -> Result<Vec<u8>, PrivacyError> {
        let range = begin(key, encrypted, wanted);
        let stored = fetch(&range, encrypted);

        feed(range, &stored, piece_bytes)
    }

    // decrypt a plaintext range of an encrypted object, fed in one piece
    fn read_whole(
        key: &ReadKey,
        encrypted: &[u8],
        wanted: Range<usize>,
    ) -> Result<Vec<u8>, PrivacyError> {
        read(key, encrypted, wanted, encrypted.len())
    }

    fn encrypted_offsets(stored: Range<usize>) -> Range<EncryptedOffset> {
        let start = EncryptedOffset(stored.start as u64);

        start..EncryptedOffset(stored.end as u64)
    }

    fn is_failed_segment(
        result: &Result<Vec<u8>, PrivacyError>,
        index: u64,
    ) -> bool {
        let refused = ObjectError::SegmentAuthentication {
            index: SegmentIndex(index),
        };

        matches!(result, Err(PrivacyError::Object(error)) if *error == refused)
    }

    fn assert_send<Value: Send>() {}

    // the header and the range move between threads, so a server task can
    // hold one across its fetches
    #[test]
    fn sendable() {
        assert_send::<EncryptedHeader>();
        assert_send::<EncryptedRange>();
    }

    // a range over the whole object takes every stored byte after the head
    // and gives the payload
    #[test]
    fn whole_object() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);

        let range = begin(&key, &encrypted, 0..PLAIN_BYTES);
        let stored = range.byte_range();
        let decrypted = read_whole(&key, &encrypted, 0..PLAIN_BYTES);

        assert_eq!(stored, encrypted_offsets(HEADER_BYTES..encrypted.len()));
        assert_eq!(decrypted.expect("decrypt"), plain);
    }

    // a range inside one segment takes that one stored segment and gives the
    // range alone
    #[test]
    fn one_segment() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let wanted = SEGMENT + 6..SEGMENT + 36;
        let segment_start = HEADER_BYTES + STORED_SEGMENT;
        let segment_end = segment_start + STORED_SEGMENT;

        let range = begin(&key, &encrypted, wanted.clone());
        let stored = range.byte_range();
        let decrypted = read_whole(&key, &encrypted, wanted.clone());

        assert_eq!(stored, encrypted_offsets(segment_start..segment_end));
        assert_eq!(decrypted.expect("decrypt"), plain[wanted]);
    }

    // a range across segments takes each stored segment it touches, whole
    #[test]
    fn across_segments() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let wanted = SEGMENT - 14..2 * SEGMENT + 22;
        let three_segments = HEADER_BYTES + 3 * STORED_SEGMENT;

        let range = begin(&key, &encrypted, wanted.clone());
        let stored = range.byte_range();
        let decrypted = read_whole(&key, &encrypted, wanted.clone());

        assert_eq!(stored, encrypted_offsets(HEADER_BYTES..three_segments));
        assert_eq!(decrypted.expect("decrypt"), plain[wanted]);
    }

    // a range that ends at the last byte takes the short last segment to the
    // end of the object
    #[test]
    fn last_byte() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let tail_start = HEADER_BYTES + 3 * STORED_SEGMENT;
        let last_byte = PLAIN_BYTES - 1..PLAIN_BYTES;
        let tail_bytes = 2 * SEGMENT + 9..PLAIN_BYTES;

        let range = begin(&key, &encrypted, last_byte.clone());
        let stored = range.byte_range();
        let last = read_whole(&key, &encrypted, last_byte);
        let tail = read_whole(&key, &encrypted, tail_bytes);

        assert_eq!(stored, encrypted_offsets(tail_start..encrypted.len()));
        assert_eq!(last.expect("decrypt"), plain[PLAIN_BYTES - 1..]);
        assert_eq!(tail.expect("decrypt"), plain[2 * SEGMENT + 9..]);
    }

    // an object that ends on a segment edge decrypts to its last byte
    #[test]
    fn segment_edge() {
        let key = read_key();
        let plain = payload(2 * SEGMENT);
        let encrypted = encrypt(&key, &plain);

        let whole = read_whole(&key, &encrypted, 0..2 * SEGMENT);
        let last = read(&key, &encrypted, 2 * SEGMENT - 1..2 * SEGMENT, 1);
        let end = read_whole(&key, &encrypted, 2 * SEGMENT..2 * SEGMENT);

        assert_eq!(whole.expect("decrypt"), plain);
        assert_eq!(last.expect("decrypt"), plain[2 * SEGMENT - 1..]);
        assert!(end.expect("decrypt").is_empty());
    }

    // an empty object takes the one tag after its head and decrypts to
    // nothing
    #[test]
    fn empty_object() {
        let key = read_key();
        let encrypted = encrypt(&key, &[]);

        let range = begin(&key, &encrypted, 0..0);
        let stored = range.byte_range();
        let decrypted = read(&key, &encrypted, 0..0, 1);

        assert_eq!(encrypted.len(), HEADER_BYTES + TAG_BYTES);
        assert_eq!(stored, encrypted_offsets(HEADER_BYTES..encrypted.len()));
        assert!(decrypted.expect("decrypt").is_empty());
    }

    // an empty range takes the segment it points into, checks it and gives
    // nothing
    #[test]
    fn empty_range() {
        let key = read_key();
        let mut encrypted = encrypt(&key, &payload(PLAIN_BYTES));
        let segment_start = HEADER_BYTES + STORED_SEGMENT;
        let segment_end = segment_start + STORED_SEGMENT;
        let wanted = SEGMENT + 3..SEGMENT + 3;

        let range = begin(&key, &encrypted, wanted.clone());
        let stored = range.byte_range();
        let decrypted = read_whole(&key, &encrypted, wanted.clone());
        encrypted[segment_start] ^= 0x01;
        let changed = read_whole(&key, &encrypted, wanted);

        assert_eq!(stored, encrypted_offsets(segment_start..segment_end));
        assert!(decrypted.expect("decrypt").is_empty());
        assert!(is_failed_segment(&changed, 1));
    }

    // pieces of any size give the same bytes: one byte at a time, split
    // inside every tag, and whole
    #[test]
    fn awkward_pieces() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let wanted = SEGMENT - 14..PLAIN_BYTES - 5;
        let sizes =
            [1, 7, TAG_BYTES, SPLIT_TAG, STORED_SEGMENT, STORED_SEGMENT + 1];

        for piece_bytes in sizes {
            let whole = read(&key, &encrypted, 0..PLAIN_BYTES, piece_bytes);
            let part = read(&key, &encrypted, wanted.clone(), piece_bytes);

            let whole = whole.expect("decrypt");
            let part = part.expect("decrypt");
            assert_eq!(whole, plain, "pieces of {piece_bytes}");
            assert_eq!(part, plain[wanted.clone()], "pieces of {piece_bytes}");
        }
    }

    // every range of a small object decrypts to the same bytes as a slice of
    // the payload
    #[test]
    fn every_range() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);

        for start in 0..=PLAIN_BYTES {
            for wanted in [0, 1, SEGMENT, PLAIN_BYTES - start] {
                let end = (start + wanted).min(PLAIN_BYTES);

                let decrypted = read(&key, &encrypted, start..end, SPLIT_TAG);

                let decrypted = decrypted.expect("decrypt");
                assert_eq!(decrypted, plain[start..end], "{start}..{end}");
            }
        }
    }

    // a piece gives the plaintext of the segments it completes, and nothing
    // while a segment is short
    #[test]
    fn partial_pieces() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let mut range = begin(&key, &encrypted, 10..PLAIN_BYTES);
        let stored = fetch(&range, &encrypted);
        let (first, rest) = stored.split_at(STORED_SEGMENT - 1);
        let (edge, rest) = rest.split_at(1 + STORED_SEGMENT);

        let short = range.decrypt_next(first).expect("a short segment");
        let two = range.decrypt_next(edge).expect("two segments");
        let nothing = range.decrypt_next(&[]).expect("no bytes");
        let tail = range.decrypt_next(rest).expect("the tail");
        range.finish().expect("finish");

        assert!(short.is_empty());
        assert_eq!(two, plain[10..2 * SEGMENT]);
        assert!(nothing.is_empty());
        assert_eq!(tail, plain[2 * SEGMENT..]);
    }

    // a flipped bit fails its own segment, whose bytes never come out, and
    // the range stays failed
    #[test]
    fn flipped_bit() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let mut encrypted = encrypt(&key, &plain);
        encrypted[HEADER_BYTES + STORED_SEGMENT + 5] ^= 0x01;
        let mut range = begin(&key, &encrypted, 0..PLAIN_BYTES);
        let stored = fetch(&range, &encrypted);
        let (first, rest) = stored.split_at(STORED_SEGMENT);

        let before = range.decrypt_next(first).expect("the segment ahead");
        let failed = range.decrypt_next(rest);
        let again = range.decrypt_next(&rest[STORED_SEGMENT..]);
        let finished = range.finish();
        let at_once = read_whole(&key, &encrypted, 0..PLAIN_BYTES);

        assert_eq!(before, plain[..SEGMENT]);
        for refused in [failed, again, at_once] {
            assert!(is_failed_segment(&refused, 1));
        }
        assert!(matches!(
            finished,
            Err(PrivacyError::Object(
                ObjectError::SegmentAuthentication { .. }
            ))
        ));
    }

    // a flipped bit anywhere in the stored range fails the read
    #[test]
    fn every_flip() {
        let key = read_key();
        let encrypted = encrypt(&key, &payload(SEGMENT + 9));

        for at in HEADER_BYTES..encrypted.len() {
            let mut changed = encrypted.clone();
            changed[at] ^= 0x01;

            let decrypted = read(&key, &changed, 0..SEGMENT + 9, SPLIT_TAG);

            assert!(decrypted.is_err(), "byte {at}");
        }
    }

    // a range reads only its own segments, so a change outside them goes
    // unseen
    #[test]
    fn untouched_tail() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let mut encrypted = encrypt(&key, &plain);
        let last = encrypted.len() - 1;
        encrypted[last] ^= 0x01;

        let head = read_whole(&key, &encrypted, 0..SEGMENT + 1);
        let tail = read_whole(&key, &encrypted, PLAIN_BYTES - 1..PLAIN_BYTES);

        assert_eq!(head.expect("decrypt"), plain[..SEGMENT + 1]);
        assert!(is_failed_segment(&tail, 3));
    }

    // a feed cut short gives what it completed and fails at the end, inside
    // a segment or between two
    #[test]
    fn truncated_feed() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let encrypted = encrypt(&key, &plain);
        let mut inside = begin(&key, &encrypted, 0..PLAIN_BYTES);
        let mut between = begin(&key, &encrypted, 0..PLAIN_BYTES);
        let unfed = begin(&key, &encrypted, 0..PLAIN_BYTES);
        let stored = fetch(&inside, &encrypted);
        let cut_feed = &stored[..stored.len() - 10];
        let two_segments = &stored[..2 * STORED_SEGMENT];

        let cut = inside.decrypt_next(cut_feed).expect("cut feed");
        let whole = between.decrypt_next(two_segments).expect("two segments");

        assert_eq!(cut, plain[..3 * SEGMENT]);
        assert_eq!(whole, plain[..2 * SEGMENT]);
        for (range, index) in [(inside, 3), (between, 2), (unfed, 0)] {
            let index = SegmentIndex(index);
            assert!(matches!(
                range.finish(),
                Err(PrivacyError::Object(ObjectError::SegmentLength {
                    index: short
                })) if short == index
            ));
        }
    }

    // bytes past the end of the stored range are refused, and the range
    // stays failed
    #[test]
    fn leftover_bytes() {
        let key = read_key();
        let encrypted = encrypt(&key, &payload(PLAIN_BYTES));
        let mut range = begin(&key, &encrypted, 0..SEGMENT);
        let mut longer = fetch(&range, &encrypted);
        longer.push(0);

        let refused = range.decrypt_next(&longer);
        let finished = range.finish();

        assert!(matches!(
            refused,
            Err(PrivacyError::Object(ObjectError::TrailingBytes))
        ));
        assert!(matches!(
            finished,
            Err(PrivacyError::Object(ObjectError::TrailingBytes))
        ));
    }

    // a range past the plaintext, or with its ends swapped, is refused
    #[test]
    fn bad_range() {
        let key = read_key();
        let encrypted = encrypt(&key, &payload(PLAIN_BYTES));
        let (start, end) = (8, 5);
        let past_end = PLAIN_BYTES + 1;

        let past = try_begin(&key, &encrypted, 5..past_end);
        let beyond = try_begin(&key, &encrypted, past_end..past_end);
        let swapped = try_begin(&key, &encrypted, start..end);

        for refused in [past, beyond, swapped] {
            assert!(matches!(
                refused,
                Err(PrivacyError::Object(ObjectError::RangeOutOfBounds))
            ));
        }
    }
}
