//! Opens one plaintext range of a private object from stored bytes, one verified segment at a time

use core::ops::Range;

use tape_privacy::file::errors::FileError;
use tape_privacy::file::open::find_segments;
use tape_privacy::file::types::{PlaintextOffset, StoredOffset};
use tape_privacy::segment::opener::SegmentOpener;
use tape_privacy::segment::types::SegmentIndex;

use crate::privacy::errors::PrivacyError;

/// Opens one plaintext range of a private object as its stored bytes are fed in
///
/// The caller fetches `stored_range` and feeds its bytes in order. A segment
/// gives its plaintext only after its tag verifies, so no unchecked
/// plaintext leaves this opener.
pub struct RangeOpener {
    opener: SegmentOpener,
    wanted: Range<PlaintextOffset>,
    stored: Range<StoredOffset>,

    next: SegmentIndex,
    end: SegmentIndex,
    segment: Vec<u8>,
    failure: Option<FileError>,
}

impl RangeOpener {
    /// Start opening a plaintext range of a file whose head passed its checks
    ///
    /// A range that runs past the plaintext, or whose ends are swapped,
    /// fails with `FileError::RangeOutOfBounds`.
    pub(crate) fn try_new(
        opener: SegmentOpener,
        range: Range<PlaintextOffset>,
    ) -> Result<Self, PrivacyError> {
        let segments = find_segments(opener.header(), &range)?;
        let last = SegmentIndex(segments.end.0 - 1);
        let stored_start = opener.stored_range(segments.start)?.start;
        let stored_end = opener.stored_range(last)?.end;

        Ok(Self {
            opener,
            wanted: range,
            stored: stored_start..stored_end,
            next: segments.start,
            end: segments.end,
            segment: Vec::new(),
            failure: None,
        })
    }

    /// The caller fetches this stored byte range and feeds it to `open_next`
    ///
    /// The range covers the whole segments that hold the plaintext range,
    /// tags included. The head sits ahead of the first segment and is left
    /// out, also for a range that covers the whole file. An empty range
    /// still covers the segment it points into, so every open checks a tag.
    pub fn stored_range(&self) -> Range<StoredOffset> {
        self.stored.start..self.stored.end
    }

    /// Take the next stored bytes of the range and return the plaintext they complete
    ///
    /// The bytes come in order, in pieces of any size, and the plaintext is
    /// trimmed to the range. A segment that fails its check gives an error
    /// and none of its bytes, and so do bytes past the end of the range.
    /// Every call after a failure fails the same way.
    pub fn open_next(&mut self, stored: &[u8]) -> Result<Vec<u8>, PrivacyError> {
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

    /// End the open once every stored byte of the range is fed in
    ///
    /// A feed that stopped before the end of the range fails with
    /// `FileError::SegmentLength`, and one that failed earlier fails with
    /// its first error again.
    pub fn finish(self) -> Result<(), PrivacyError> {
        if let Some(failure) = self.failure {
            return Err(failure.into());
        }
        if self.next != self.end {
            return Err(FileError::SegmentLength { index: self.next }.into());
        }

        Ok(())
    }

    /// Fill and open segments from stored bytes, and collect the plaintext inside the range
    fn take_stored(&mut self, mut stored: &[u8]) -> Result<Vec<u8>, FileError> {
        let mut plain = Vec::new();
        while !stored.is_empty() {
            if self.next == self.end {
                return Err(FileError::TrailingBytes);
            }

            let needed = self.count_stored_bytes()?;
            let take = stored.len().min(needed - self.segment.len());
            let (piece, rest) = stored.split_at(take);
            self.segment.extend_from_slice(piece);
            stored = rest;
            if self.segment.len() == needed {
                self.open_segment(&mut plain)?;
            }
        }

        Ok(plain)
    }

    /// Count the stored bytes of the segment being filled, tag included
    fn count_stored_bytes(&self) -> Result<usize, FileError> {
        let range = self.opener.stored_range(self.next)?;

        Ok((range.end.0 - range.start.0) as usize)
    }

    /// Open the segment the buffer holds whole, and keep the part of it inside the range
    fn open_segment(&mut self, plain: &mut Vec<u8>) -> Result<(), FileError> {
        self.opener.open_segment(self.next, &mut self.segment)?;

        let segment_size = u64::from(self.opener.header().segment_bytes.0);
        let segment_start = self.next.0 * segment_size;
        let length = self.segment.len() as u64;
        let from = self.wanted.start.0.saturating_sub(segment_start).min(length);
        let to = self.wanted.end.0.saturating_sub(segment_start).min(length);
        plain.extend_from_slice(&self.segment[from as usize..to as usize]);

        self.segment.clear();
        self.next = SegmentIndex(self.next.0 + 1);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tape_core::types::{ContentType, StorageUnits};
    use tape_privacy::file::header::HEADER_BYTES;
    use tape_privacy::file::seal::seal_with_segment_bytes;
    use tape_privacy::file::types::PlaintextLength;
    use tape_privacy::file::TAG_BYTES;
    use tape_privacy::segment::types::SegmentSize;

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::privacy::object_opener::ObjectOpener;
    use crate::privacy::read_key::ReadKey;
    use crate::privacy::seal::to_metadata;

    use super::*;

    const NAME: &[u8] = b"notes/a.bin";
    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;

    /// The tests seal this many bytes: three full segments and a short one
    const PLAIN_BYTES: usize = 3 * SEGMENT + 22;

    /// A feed in pieces of this size splits inside every tag
    const SPLIT_TAG: usize = STORED_SEGMENT - TAG_BYTES / 2;

    fn read_key() -> ReadKey {
        TapeKey::generate()
            .derive_read_key()
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    fn payload(length: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(length);
        for at in 0..length {
            bytes.push((at * 31 % 251) as u8);
        }

        bytes
    }

    /// Seal a payload under the content key of `NAME`, in small segments
    fn seal(key: &ReadKey, payload: &[u8]) -> Vec<u8> {
        let content_key = key.content_key(NAME).expect("content key");
        let mut sealed = Vec::new();
        seal_with_segment_bytes(
            &content_key,
            &to_metadata(ContentType::TextPlain),
            SEGMENT_BYTES,
            payload,
            PlaintextLength(payload.len() as u64),
            &mut sealed,
        )
        .expect("seal");

        sealed
    }

    fn offsets(range: Range<usize>) -> Range<PlaintextOffset> {
        PlaintextOffset(range.start as u64)..PlaintextOffset(range.end as u64)
    }

    /// Check the head of a sealed file and start opening a plaintext range of it
    fn try_open(
        key: &ReadKey,
        sealed: &[u8],
        range: Range<usize>,
    ) -> Result<RangeOpener, PrivacyError> {
        let stored_size = StorageUnits::from_bytes(sealed.len() as u64);
        let head = &sealed[..HEADER_BYTES];
        let opener = ObjectOpener::try_new(key, NAME, head, stored_size)?;

        opener.into_range(offsets(range))
    }

    fn open(key: &ReadKey, sealed: &[u8], range: Range<usize>) -> RangeOpener {
        try_open(key, sealed, range).expect("start the range")
    }

    /// Fetch the stored range of an opener from a sealed file
    fn fetch(opener: &RangeOpener, sealed: &[u8]) -> Vec<u8> {
        let stored = opener.stored_range();

        sealed[stored.start.0 as usize..stored.end.0 as usize].to_vec()
    }

    /// Feed stored bytes in pieces of one size, and end the open
    fn feed(
        mut opener: RangeOpener,
        stored: &[u8],
        piece_bytes: usize,
    ) -> Result<Vec<u8>, PrivacyError> {
        let mut plain = Vec::new();
        for piece in stored.chunks(piece_bytes) {
            plain.extend(opener.open_next(piece)?);
        }
        opener.finish()?;

        Ok(plain)
    }

    /// Open a plaintext range of a sealed file, fed in pieces of one size
    fn read(
        key: &ReadKey,
        sealed: &[u8],
        range: Range<usize>,
        piece_bytes: usize,
    ) -> Result<Vec<u8>, PrivacyError> {
        let opener = open(key, sealed, range);
        let stored = fetch(&opener, sealed);

        feed(opener, &stored, piece_bytes)
    }

    fn stored_offsets(range: Range<usize>) -> Range<StoredOffset> {
        StoredOffset(range.start as u64)..StoredOffset(range.end as u64)
    }

    fn assert_send<Value: Send>() {}

    // both openers move between threads, so a server task can hold one across its fetches
    #[test]
    fn sendable() {
        assert_send::<ObjectOpener>();
        assert_send::<RangeOpener>();
    }

    // a range over the whole file takes every stored byte after the head and gives the payload
    #[test]
    fn whole_file() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);

        let opener = open(&key, &sealed, 0..PLAIN_BYTES);
        let stored = opener.stored_range();
        let opened = read(&key, &sealed, 0..PLAIN_BYTES, sealed.len());

        assert_eq!(stored, stored_offsets(HEADER_BYTES..sealed.len()));
        assert_eq!(opened.expect("open"), plain);
    }

    // a range inside one segment takes that one stored segment and gives the range alone
    #[test]
    fn one_segment() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let range = SEGMENT + 6..SEGMENT + 36;
        let segment_start = HEADER_BYTES + STORED_SEGMENT;

        let opener = open(&key, &sealed, range.clone());
        let stored = opener.stored_range();
        let opened = read(&key, &sealed, range.clone(), sealed.len());

        assert_eq!(stored, stored_offsets(segment_start..segment_start + STORED_SEGMENT));
        assert_eq!(opened.expect("open"), plain[range]);
    }

    // a range across segments takes each stored segment it touches, whole
    #[test]
    fn across_segments() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let range = SEGMENT - 14..2 * SEGMENT + 22;

        let opener = open(&key, &sealed, range.clone());
        let stored = opener.stored_range();
        let opened = read(&key, &sealed, range.clone(), sealed.len());

        assert_eq!(stored, stored_offsets(HEADER_BYTES..HEADER_BYTES + 3 * STORED_SEGMENT));
        assert_eq!(opened.expect("open"), plain[range]);
    }

    // a range that ends at the last byte takes the short last segment to the end of the file
    #[test]
    fn last_byte() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let tail_start = HEADER_BYTES + 3 * STORED_SEGMENT;

        let opener = open(&key, &sealed, PLAIN_BYTES - 1..PLAIN_BYTES);
        let stored = opener.stored_range();
        let last = read(&key, &sealed, PLAIN_BYTES - 1..PLAIN_BYTES, sealed.len());
        let tail = read(&key, &sealed, 2 * SEGMENT + 9..PLAIN_BYTES, sealed.len());

        assert_eq!(stored, stored_offsets(tail_start..sealed.len()));
        assert_eq!(last.expect("open"), plain[PLAIN_BYTES - 1..]);
        assert_eq!(tail.expect("open"), plain[2 * SEGMENT + 9..]);
    }

    // a file that ends on a segment edge opens to its last byte
    #[test]
    fn segment_edge() {
        let key = read_key();
        let plain = payload(2 * SEGMENT);
        let sealed = seal(&key, &plain);

        let whole = read(&key, &sealed, 0..2 * SEGMENT, sealed.len());
        let last = read(&key, &sealed, 2 * SEGMENT - 1..2 * SEGMENT, 1);
        let end = read(&key, &sealed, 2 * SEGMENT..2 * SEGMENT, sealed.len());

        assert_eq!(whole.expect("open"), plain);
        assert_eq!(last.expect("open"), plain[2 * SEGMENT - 1..]);
        assert!(end.expect("open").is_empty());
    }

    // an empty file takes the one tag after its head and opens to nothing
    #[test]
    fn empty_file() {
        let key = read_key();
        let sealed = seal(&key, &[]);

        let opener = open(&key, &sealed, 0..0);
        let stored = opener.stored_range();
        let opened = read(&key, &sealed, 0..0, 1);

        assert_eq!(sealed.len(), HEADER_BYTES + TAG_BYTES);
        assert_eq!(stored, stored_offsets(HEADER_BYTES..sealed.len()));
        assert!(opened.expect("open").is_empty());
    }

    // an empty range takes the segment it points into, checks it and gives nothing
    #[test]
    fn empty_range() {
        let key = read_key();
        let mut sealed = seal(&key, &payload(PLAIN_BYTES));
        let segment_start = HEADER_BYTES + STORED_SEGMENT;

        let opener = open(&key, &sealed, SEGMENT + 3..SEGMENT + 3);
        let stored = opener.stored_range();
        let opened = read(&key, &sealed, SEGMENT + 3..SEGMENT + 3, sealed.len());
        sealed[segment_start] ^= 0x01;
        let changed = read(&key, &sealed, SEGMENT + 3..SEGMENT + 3, sealed.len());

        let index = SegmentIndex(1);
        assert_eq!(stored, stored_offsets(segment_start..segment_start + STORED_SEGMENT));
        assert!(opened.expect("open").is_empty());
        assert!(matches!(
            changed,
            Err(PrivacyError::File(FileError::SegmentAuthentication { index: at }))
                if at == index
        ));
    }

    // pieces of any size give the same bytes: one byte at a time, split inside every tag, and whole
    #[test]
    fn awkward_pieces() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let range = SEGMENT - 14..PLAIN_BYTES - 5;

        for piece_bytes in [1, 7, TAG_BYTES, SPLIT_TAG, STORED_SEGMENT, STORED_SEGMENT + 1] {
            let whole = read(&key, &sealed, 0..PLAIN_BYTES, piece_bytes);
            let part = read(&key, &sealed, range.clone(), piece_bytes);

            assert_eq!(whole.expect("open"), plain, "pieces of {piece_bytes}");
            assert_eq!(part.expect("open"), plain[range.clone()], "pieces of {piece_bytes}");
        }
    }

    // every range of a small file opens to the same bytes as a slice of the payload
    #[test]
    fn every_range() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);

        for start in 0..=PLAIN_BYTES {
            for wanted in [0, 1, SEGMENT, PLAIN_BYTES - start] {
                let end = (start + wanted).min(PLAIN_BYTES);

                let opened = read(&key, &sealed, start..end, SPLIT_TAG);

                assert_eq!(opened.expect("open"), plain[start..end], "range {start}..{end}");
            }
        }
    }

    // a piece gives the plaintext of the segments it completes, and nothing while a segment is short
    #[test]
    fn partial_pieces() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let mut opener = open(&key, &sealed, 10..PLAIN_BYTES);
        let stored = fetch(&opener, &sealed);
        let (first, rest) = stored.split_at(STORED_SEGMENT - 1);
        let (edge, rest) = rest.split_at(1 + STORED_SEGMENT);

        let short = opener.open_next(first).expect("a short segment");
        let two = opener.open_next(edge).expect("two segments");
        let nothing = opener.open_next(&[]).expect("no bytes");
        let tail = opener.open_next(rest).expect("the tail");
        opener.finish().expect("finish");

        assert!(short.is_empty());
        assert_eq!(two, plain[10..2 * SEGMENT]);
        assert!(nothing.is_empty());
        assert_eq!(tail, plain[2 * SEGMENT..]);
    }

    // a flipped bit fails its own segment, whose bytes never come out, and the opener stays failed
    #[test]
    fn flipped_bit() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let mut sealed = seal(&key, &plain);
        sealed[HEADER_BYTES + STORED_SEGMENT + 5] ^= 0x01;
        let mut opener = open(&key, &sealed, 0..PLAIN_BYTES);
        let stored = fetch(&opener, &sealed);
        let (first, rest) = stored.split_at(STORED_SEGMENT);

        let before = opener.open_next(first).expect("the segment ahead");
        let failed = opener.open_next(rest);
        let again = opener.open_next(&rest[STORED_SEGMENT..]);
        let finished = opener.finish();
        let at_once = read(&key, &sealed, 0..PLAIN_BYTES, sealed.len());

        let index = SegmentIndex(1);
        assert_eq!(before, plain[..SEGMENT]);
        for refused in [failed, again, at_once] {
            assert!(matches!(
                refused,
                Err(PrivacyError::File(FileError::SegmentAuthentication { index: at }))
                    if at == index
            ));
        }
        assert!(matches!(
            finished,
            Err(PrivacyError::File(FileError::SegmentAuthentication { .. }))
        ));
    }

    // a flipped bit anywhere in the stored range fails the open
    #[test]
    fn every_flip() {
        let key = read_key();
        let sealed = seal(&key, &payload(SEGMENT + 9));

        for at in HEADER_BYTES..sealed.len() {
            let mut changed = sealed.clone();
            changed[at] ^= 0x01;

            let opened = read(&key, &changed, 0..SEGMENT + 9, SPLIT_TAG);

            assert!(opened.is_err(), "byte {at}");
        }
    }

    // a range reads only its own segments, so a change outside them goes unseen
    #[test]
    fn untouched_tail() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let mut sealed = seal(&key, &plain);
        let last = sealed.len() - 1;
        sealed[last] ^= 0x01;

        let head = read(&key, &sealed, 0..SEGMENT + 1, sealed.len());
        let tail = read(&key, &sealed, PLAIN_BYTES - 1..PLAIN_BYTES, sealed.len());

        assert_eq!(head.expect("open"), plain[..SEGMENT + 1]);
        assert!(matches!(
            tail,
            Err(PrivacyError::File(FileError::SegmentAuthentication { .. }))
        ));
    }

    // a feed cut short gives what it completed and fails at the end, inside a segment or between two
    #[test]
    fn truncated_feed() {
        let key = read_key();
        let plain = payload(PLAIN_BYTES);
        let sealed = seal(&key, &plain);
        let mut inside = open(&key, &sealed, 0..PLAIN_BYTES);
        let mut between = open(&key, &sealed, 0..PLAIN_BYTES);
        let unfed = open(&key, &sealed, 0..PLAIN_BYTES);
        let stored = fetch(&inside, &sealed);

        let cut = inside.open_next(&stored[..stored.len() - 10]).expect("cut feed");
        let whole = between.open_next(&stored[..2 * STORED_SEGMENT]).expect("two segments");

        assert_eq!(cut, plain[..3 * SEGMENT]);
        assert_eq!(whole, plain[..2 * SEGMENT]);
        for (opener, index) in [(inside, 3), (between, 2), (unfed, 0)] {
            let index = SegmentIndex(index);
            assert!(matches!(
                opener.finish(),
                Err(PrivacyError::File(FileError::SegmentLength { index: short }))
                    if short == index
            ));
        }
    }

    // bytes past the end of the stored range are refused, and the open stays failed
    #[test]
    fn leftover_bytes() {
        let key = read_key();
        let sealed = seal(&key, &payload(PLAIN_BYTES));
        let mut opener = open(&key, &sealed, 0..SEGMENT);
        let mut longer = fetch(&opener, &sealed);
        longer.push(0);

        let refused = opener.open_next(&longer);
        let finished = opener.finish();

        assert!(matches!(
            refused,
            Err(PrivacyError::File(FileError::TrailingBytes))
        ));
        assert!(matches!(
            finished,
            Err(PrivacyError::File(FileError::TrailingBytes))
        ));
    }

    // a range past the plaintext, or with its ends swapped, is refused
    #[test]
    fn bad_range() {
        let key = read_key();
        let sealed = seal(&key, &payload(PLAIN_BYTES));
        let (start, end) = (8, 5);

        let past = try_open(&key, &sealed, 5..PLAIN_BYTES + 1);
        let beyond = try_open(&key, &sealed, PLAIN_BYTES + 1..PLAIN_BYTES + 1);
        let swapped = try_open(&key, &sealed, start..end);

        for refused in [past, beyond, swapped] {
            assert!(matches!(
                refused,
                Err(PrivacyError::File(FileError::RangeOutOfBounds))
            ));
        }
    }
}
