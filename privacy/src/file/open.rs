//! Opens a file from a reader into a writer, one segment in memory

use core::ops::Range;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};

use crate::file::content_key::ContentKey;
use crate::file::errors::FileError;
use crate::file::header::{FileHeader, HEADER_BYTES};
use crate::file::metadata::Metadata;
use crate::file::reader::is_at_end;
use crate::file::types::{PlaintextOffset, StoredLength};
use crate::segment::opener::SegmentOpener;
use crate::segment::types::SegmentIndex;

/// Open a file of `stored_length` bytes from `reader` into `writer`
///
/// Returns the metadata. `stored_length` must be the length the storage
/// layer holds for the file. A length taken from the header proves nothing,
/// since the header of a cut or padded file still agrees with itself.
///
/// Each segment reaches the writer as it opens, so a caller drops what it
/// wrote when this fails. A reader that holds bytes past the last segment
/// fails the open.
pub fn open(
    key: &ContentKey,
    mut reader: impl Read,
    stored_length: StoredLength,
    mut writer: impl Write,
) -> Result<Metadata, FileError> {
    let header = read_header(&mut reader)?;
    let opener = SegmentOpener::try_new(key, &header, stored_length)?;

    let mut segment = Vec::new();
    for index in 0..opener.header().segment_count().0 {
        let index = SegmentIndex(index);
        read_segment(&opener, index, &mut reader, &mut segment)?;
        writer.write_all(&segment).map_err(FileError::from_io)?;
    }

    if !is_at_end(&mut reader)? {
        return Err(FileError::TrailingBytes);
    }
    writer.flush().map_err(FileError::from_io)?;

    Ok(opener.metadata())
}

/// Open the plaintext bytes in `range` from `reader` into `writer`
///
/// Returns the metadata. `stored_length` must be the length the storage
/// layer holds for the file, as for `open`. Only the header and the segments
/// that hold the range are read, so bytes outside them go unchecked.
pub fn open_range(
    key: &ContentKey,
    mut reader: impl Read + Seek,
    stored_length: StoredLength,
    range: Range<PlaintextOffset>,
    mut writer: impl Write,
) -> Result<Metadata, FileError> {
    reader
        .seek(SeekFrom::Start(0))
        .map_err(FileError::from_io)?;
    let header = read_header(&mut reader)?;
    let opener = SegmentOpener::try_new(key, &header, stored_length)?;

    let wanted = range.start.0..range.end.0;
    let segments = find_segments(opener.header(), &range)?;
    let start = opener.stored_range(segments.start)?.start;
    reader
        .seek(SeekFrom::Start(start.0))
        .map_err(FileError::from_io)?;

    let segment_size = u64::from(opener.header().segment_bytes.0);
    let mut segment = Vec::new();
    for index in segments.start.0..segments.end.0 {
        let segment_start = index * segment_size;
        let index = SegmentIndex(index);
        read_segment(&opener, index, &mut reader, &mut segment)?;

        let plaintext_bytes = segment.len() as u64;
        let from = wanted.start.saturating_sub(segment_start);
        let from = from.min(plaintext_bytes) as usize;
        let to = (wanted.end - segment_start).min(plaintext_bytes) as usize;
        writer
            .write_all(&segment[from..to])
            .map_err(FileError::from_io)?;
    }
    writer.flush().map_err(FileError::from_io)?;

    Ok(opener.metadata())
}

/// Read the fixed header and the sealed metadata off the front of a file
pub fn read_header(
    mut reader: impl Read,
) -> Result<[u8; HEADER_BYTES], FileError> {
    let mut header = [0u8; HEADER_BYTES];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
            return Err(FileError::ShortHeader);
        }
        Err(error) => return Err(FileError::from_io(error)),
    }
    FileHeader::unpack(&header)?;

    Ok(header)
}

/// Find the segments that hold a plaintext range
pub fn find_segments(
    header: &FileHeader,
    range: &Range<PlaintextOffset>,
) -> Result<Range<SegmentIndex>, FileError> {
    let segment_bytes = header.segment_bytes;
    if !segment_bytes.is_usable() {
        return Err(FileError::BadSegmentSize { segment_bytes });
    }
    let start = range.start.0;
    let end = range.end.0;
    if start > end || end > header.plaintext_length.0 {
        return Err(FileError::RangeOutOfBounds);
    }

    // an empty range still opens the segment it points into, so every
    // ranged open checks a tag
    let segment_size = u64::from(segment_bytes.0);
    let last_segment = header.segment_count().0 - 1;
    let first = (start / segment_size).min(last_segment);
    let mut last = first;
    if end > start {
        last = (end - 1) / segment_size;
    }

    Ok(SegmentIndex(first)..SegmentIndex(last + 1))
}

/// Read one stored segment and open it in place
fn read_segment(
    opener: &SegmentOpener,
    index: SegmentIndex,
    reader: &mut impl Read,
    segment: &mut Vec<u8>,
) -> Result<(), FileError> {
    let stored = opener.stored_range(index)?;
    segment.clear();
    reader
        .take(stored.end.0 - stored.start.0)
        .read_to_end(segment)
        .map_err(FileError::from_io)?;

    opener.open_segment(index, segment)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Cursor;

    use tape_crypto::hash::{Hash, HASH_BYTES};

    use crate::file::content_key::CONTENT_KEY_BYTES;
    use crate::file::header::FIXED_HEADER_BYTES;
    use crate::file::salt::{Salt, SALT_BYTES};
    use crate::file::seal::seal_with_segment_bytes;
    use crate::file::types::PlaintextLength;
    use crate::file::TAG_BYTES;
    use crate::segment::types::SegmentSize;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;
    const METADATA: Metadata = Metadata(*b"metadata");

    fn test_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn payload(bytes: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(bytes);
        for at in 0..bytes {
            out.push((at * 31 % 251) as u8);
        }

        out
    }

    fn seal_bytes(plaintext: &[u8]) -> Vec<u8> {
        let mut file = Vec::new();
        let key = test_key();
        seal_with_segment_bytes(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            plaintext,
            PlaintextLength(plaintext.len() as u64),
            &mut file,
        )
        .expect("seal");

        file
    }

    fn stored_length(file: &[u8]) -> StoredLength {
        StoredLength(file.len() as u64)
    }

    fn open_bytes(key: &ContentKey, file: &[u8]) -> Result<Vec<u8>, FileError> {
        let mut plaintext = Vec::new();
        open(key, file, stored_length(file), &mut plaintext)?;

        Ok(plaintext)
    }

    fn offsets(range: Range<u64>) -> Range<PlaintextOffset> {
        PlaintextOffset(range.start)..PlaintextOffset(range.end)
    }

    fn open_slice(
        file: &[u8],
        range: Range<u64>,
    ) -> Result<Vec<u8>, FileError> {
        let mut plaintext = Vec::new();
        let key = test_key();
        let reader = Cursor::new(file);
        let range = offsets(range);
        open_range(&key, reader, stored_length(file), range, &mut plaintext)?;

        Ok(plaintext)
    }

    fn rewrite_header(file: &mut [u8], header: &FileHeader) {
        file[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
    }

    // payloads of every shape come back, empty and segment-aligned included
    #[test]
    fn round_trip() {
        let sizes =
            [0, 1, SEGMENT - 1, SEGMENT, SEGMENT + 1, 2 * SEGMENT, 4096];
        for bytes in sizes {
            let plaintext = payload(bytes);
            let file = seal_bytes(&plaintext);

            assert_eq!(open_bytes(&test_key(), &file), Ok(plaintext));
        }
    }

    // an open gives back the metadata the file was sealed with
    #[test]
    fn metadata_back() {
        let key = test_key();
        let file = seal_bytes(&payload(100));
        let stored_length = stored_length(&file);
        let reader = Cursor::new(&file);
        let range = offsets(10..30);
        let mut plaintext = Vec::new();

        let whole = open(&key, &file[..], stored_length, &mut plaintext);
        let ranged =
            open_range(&key, reader, stored_length, range, &mut plaintext);

        assert_eq!(whole, Ok(METADATA));
        assert_eq!(ranged, Ok(METADATA));
    }

    // another key gives the wrong-key error before any segment is read
    #[test]
    fn wrong_key() {
        let file = seal_bytes(&payload(100));
        let other = ContentKey::new([0x99; CONTENT_KEY_BYTES]);
        let stored_length = stored_length(&file);
        let reader = Cursor::new(&file);
        let range = offsets(0..10);
        let mut plaintext = Vec::new();

        let whole = open_bytes(&other, &file);
        let ranged =
            open_range(&other, reader, stored_length, range, &mut plaintext);

        assert_eq!(whole, Err(FileError::WrongKey));
        assert_eq!(ranged, Err(FileError::WrongKey));
        assert!(plaintext.is_empty());
    }

    // one flipped byte anywhere in the file fails the open
    #[test]
    fn flipped_byte() {
        let file = seal_bytes(&payload(2 * SEGMENT + 22));

        for at in 0..file.len() {
            let mut altered = file.clone();
            altered[at] ^= 0x01;

            assert!(open_bytes(&test_key(), &altered).is_err(), "byte {at}");
        }
    }

    // a flipped byte fails its own segment, and only earlier segments get out
    #[test]
    fn flipped_segment() {
        let plaintext = payload(2 * SEGMENT);
        let mut file = seal_bytes(&plaintext);
        file[HEADER_BYTES + STORED_SEGMENT] ^= 0x01;
        let mut written = Vec::new();

        let opened =
            open(&test_key(), &file[..], stored_length(&file), &mut written);

        let index = SegmentIndex(1);
        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
        assert_eq!(written, plaintext[..SEGMENT]);
    }

    // two segments that trade places fail authentication
    #[test]
    fn swapped_segments() {
        let mut file = seal_bytes(&payload(2 * SEGMENT));
        let (first, second) = file[HEADER_BYTES..].split_at_mut(STORED_SEGMENT);
        first.swap_with_slice(second);

        let opened = open_bytes(&test_key(), &file);

        let index = SegmentIndex(0);
        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
    }

    // a file with its last segment dropped is refused by its length
    #[test]
    fn dropped_tail() {
        let mut file = seal_bytes(&payload(2 * SEGMENT));
        let expected = stored_length(&file);
        file.truncate(file.len() - STORED_SEGMENT);

        let opened = open_bytes(&test_key(), &file);

        let refused = FileError::LengthMismatch {
            expected,
            actual: stored_length(&file),
        };
        assert_eq!(opened, Err(refused));
    }

    // a file with a middle segment dropped is refused by its length
    #[test]
    fn dropped_middle() {
        let mut file = seal_bytes(&payload(3 * SEGMENT));
        let expected = stored_length(&file);
        let cut = HEADER_BYTES + STORED_SEGMENT;
        file.drain(cut..cut + STORED_SEGMENT);

        let opened = open_bytes(&test_key(), &file);

        let refused = FileError::LengthMismatch {
            expected,
            actual: stored_length(&file),
        };
        assert_eq!(opened, Err(refused));
    }

    // a file one byte longer or shorter than its header implies is refused
    #[test]
    fn exact_length() {
        let file = seal_bytes(&payload(200));
        let expected = stored_length(&file);
        let mut longer = file.clone();
        longer.push(0);
        let shorter = &file[..file.len() - 1];

        let long = FileError::LengthMismatch {
            expected,
            actual: StoredLength(expected.0 + 1),
        };
        let short = FileError::LengthMismatch {
            expected,
            actual: StoredLength(expected.0 - 1),
        };
        assert_eq!(open_bytes(&test_key(), &longer), Err(long));
        assert_eq!(open_bytes(&test_key(), shorter), Err(short));
    }

    // a reader with bytes past the last segment fails the open
    #[test]
    fn trailing_bytes() {
        let file = seal_bytes(&payload(200));
        let stored_length = stored_length(&file);
        let mut longer = file.clone();
        longer.push(0);
        let mut plaintext = Vec::new();

        let opened =
            open(&test_key(), &longer[..], stored_length, &mut plaintext);

        assert_eq!(opened, Err(FileError::TrailingBytes));
        assert_eq!(plaintext, payload(200));
    }

    // a reader that runs dry before the stated length fails the open
    #[test]
    fn short_reader() {
        let file = seal_bytes(&payload(3 * SEGMENT + 8));
        let stored_length = stored_length(&file);
        let cut = &file[..file.len() - 10];
        let mut plaintext = Vec::new();

        let opened = open(&test_key(), cut, stored_length, &mut plaintext);

        let index = SegmentIndex(3);
        assert_eq!(opened, Err(FileError::SegmentLength { index }));
    }

    // a file cut inside its header is refused as short
    #[test]
    fn short_header() {
        let file = seal_bytes(b"x");

        let opened = open_bytes(&test_key(), &file[..HEADER_BYTES - 1]);

        assert_eq!(opened, Err(FileError::ShortHeader));
    }

    // a header that claims gigabytes over a small file is refused unread
    #[test]
    fn oversized_claim() {
        let mut file = seal_bytes(&payload(100));
        let mut header = FileHeader::unpack(&file).expect("header");
        header.plaintext_length = PlaintextLength(8 << 30);
        rewrite_header(&mut file, &header);

        let opened = open_bytes(&test_key(), &file);

        let refused = FileError::LengthMismatch {
            expected: header.stored_length().expect("stored length"),
            actual: stored_length(&file),
        };
        assert_eq!(opened, Err(refused));
    }

    // bytes in another format are refused by the marker
    #[test]
    fn foreign_bytes() {
        let bytes = vec![0x42u8; 300];

        let opened = open_bytes(&test_key(), &bytes);

        assert_eq!(opened, Err(FileError::BadMarker));
    }

    // a ranged open gives the same bytes as a slice of a whole open
    #[test]
    fn range_read() {
        let file = seal_bytes(&payload(500));
        let whole = open_bytes(&test_key(), &file).expect("whole");

        let ranges = [
            0..10,
            70..170,
            499..500,
            0..500,
            64..64,
            0..128,
            63..65,
            500..500,
        ];
        for range in ranges {
            let slice = &whole[range.start as usize..range.end as usize];

            assert_eq!(open_slice(&file, range).as_deref(), Ok(slice));
        }
    }

    // every ranged open of a small file matches the whole open
    #[test]
    fn all_ranges() {
        let bytes = 2 * SEGMENT + 22;
        let file = seal_bytes(&payload(bytes));
        let whole = open_bytes(&test_key(), &file).expect("whole");

        for start in 0..=bytes {
            for wanted in [0, 1, SEGMENT, bytes - start] {
                let end = (start + wanted).min(bytes);
                let range = start as u64..end as u64;

                let slice = open_slice(&file, range);

                assert_eq!(slice.as_deref(), Ok(&whole[start..end]));
            }
        }
    }

    // a ranged open reads only the segments that hold the range
    #[test]
    fn untouched_tail() {
        let plaintext = payload(500);
        let mut file = seal_bytes(&plaintext);
        let last = file.len() - 1;
        file[last] ^= 0x01;

        let head = open_slice(&file, 0..100);
        let tail = open_slice(&file, 450..500);

        let index = SegmentIndex(7);
        assert_eq!(head, Ok(plaintext[..100].to_vec()));
        assert_eq!(tail, Err(FileError::SegmentAuthentication { index }));
    }

    // an empty range still fails on a file whose pointed-at segment changed
    #[test]
    fn empty_range() {
        let mut file = seal_bytes(&payload(100));
        file[HEADER_BYTES] ^= 0x01;

        let opened = open_slice(&file, 10..10);

        let index = SegmentIndex(0);
        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
    }

    // a range past the payload or with its ends swapped is refused
    #[test]
    fn bad_range() {
        let file = seal_bytes(&payload(10));
        let (start, end) = (8, 5);

        let past = open_slice(&file, 5..15);
        let beyond = open_slice(&file, 11..11);
        let swapped = open_slice(&file, start..end);

        assert_eq!(past, Err(FileError::RangeOutOfBounds));
        assert_eq!(beyond, Err(FileError::RangeOutOfBounds));
        assert_eq!(swapped, Err(FileError::RangeOutOfBounds));
    }

    // a hand-built header with a zero segment size is refused by the range math
    #[test]
    fn zero_segment() {
        let header = FileHeader::new(
            SegmentSize(0),
            PlaintextLength(10),
            Hash([0; HASH_BYTES]),
            Salt([0; SALT_BYTES]),
        );

        let segments = find_segments(&header, &offsets(0..5));

        let refused = FileError::BadSegmentSize {
            segment_bytes: SegmentSize(0),
        };
        assert_eq!(segments, Err(refused));
    }
}
