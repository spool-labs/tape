//! Opens the segments of one file, in any order

use core::ops::Range;

use crate::file::content_key::ContentKey;
use crate::file::errors::FileError;
use crate::file::header::{FileHeader, FIXED_HEADER_BYTES};
use crate::file::metadata::{Metadata, SEALED_METADATA_BYTES};
use crate::file::types::{StoredLength, StoredOffset};
use crate::file::TAG_BYTES;
use crate::segment::cipher::SegmentCipher;
use crate::segment::types::SegmentIndex;

/// Opens any segment of one file, for whole reads and ranged reads
pub struct SegmentOpener {
    cipher: SegmentCipher,
    header: FileHeader,
    metadata: Metadata,
}

impl SegmentOpener {
    /// Start opening a file from its first bytes and its stored length
    ///
    /// `header` holds at least the first `HEADER_BYTES` of the file.
    /// `stored_length` is the length the storage layer holds for the file. A
    /// caller must never take it from the header, since the header of a cut
    /// or padded file still agrees with itself. A key whose hash differs from
    /// the header's gives `WrongKey`.
    pub fn try_new(
        key: &ContentKey,
        header: &[u8],
        stored_length: StoredLength,
    ) -> Result<Self, FileError> {
        let fixed = FileHeader::unpack(header)?;
        if fixed.key_hash != key.key_hash() {
            return Err(FileError::WrongKey);
        }

        let expected = fixed.stored_length()?;
        if stored_length != expected {
            return Err(FileError::LengthMismatch {
                expected,
                actual: stored_length,
            });
        }

        let cipher = SegmentCipher::try_new(key, &fixed)?;
        let sealed = split_sealed_metadata(header)?;
        let metadata = cipher.open_metadata(sealed)?;

        Ok(Self {
            cipher,
            header: fixed,
            metadata,
        })
    }

    /// The fixed header of the file being opened
    pub fn header(&self) -> &FileHeader {
        &self.header
    }

    /// The caller's bytes from the file's sealed metadata
    pub fn metadata(&self) -> Metadata {
        self.metadata
    }

    /// The byte range of one stored segment in the file, tag included
    pub fn stored_range(
        &self,
        index: SegmentIndex,
    ) -> Result<Range<StoredOffset>, FileError> {
        self.header.stored_range(index)
    }

    /// Open one stored segment in place and drop its tag
    ///
    /// A failed open leaves the stored bytes in `segment` untouched.
    pub fn open_segment(
        &self,
        index: SegmentIndex,
        segment: &mut Vec<u8>,
    ) -> Result<(), FileError> {
        let (body, tag) = segment
            .split_last_chunk_mut::<TAG_BYTES>()
            .ok_or(FileError::SegmentLength { index })?;
        let tag = *tag;
        let plaintext_bytes = body.len();
        self.open_in_place(index, body, &tag)?;
        segment.truncate(plaintext_bytes);

        Ok(())
    }

    /// Open one segment's ciphertext in place against its tag
    ///
    /// A failed open leaves the ciphertext in `body` untouched.
    pub fn open_in_place(
        &self,
        index: SegmentIndex,
        body: &mut [u8],
        tag: &[u8; TAG_BYTES],
    ) -> Result<(), FileError> {
        let stored = self.header.stored_range(index)?;
        let actual = (body.len() + TAG_BYTES) as u64;
        if actual != stored.end.0 - stored.start.0 {
            return Err(FileError::SegmentLength { index });
        }

        self.cipher.open_segment(index, body, tag)
    }
}

/// Open the metadata from the first `HEADER_BYTES` of a file
///
/// This needs no payload byte. A key whose hash differs from the header's
/// gives `WrongKey`.
pub fn open_metadata(
    key: &ContentKey,
    header: &[u8],
) -> Result<Metadata, FileError> {
    let fixed = FileHeader::unpack(header)?;
    if fixed.key_hash != key.key_hash() {
        return Err(FileError::WrongKey);
    }

    let cipher = SegmentCipher::try_new(key, &fixed)?;
    let sealed = split_sealed_metadata(header)?;

    cipher.open_metadata(sealed)
}

/// Take the sealed metadata from the bytes that follow the fixed header
fn split_sealed_metadata(
    header: &[u8],
) -> Result<&[u8; SEALED_METADATA_BYTES], FileError> {
    let rest = header
        .get(FIXED_HEADER_BYTES..)
        .ok_or(FileError::ShortHeader)?;

    rest.first_chunk::<SEALED_METADATA_BYTES>()
        .ok_or(FileError::ShortHeader)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::file::content_key::CONTENT_KEY_BYTES;
    use crate::file::header::HEADER_BYTES;
    use crate::file::salt::{Salt, SALT_BYTES};
    use crate::file::types::PlaintextLength;
    use crate::segment::sealer::SegmentSealer;
    use crate::segment::types::SegmentSize;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;
    const METADATA: Metadata = Metadata(*b"metadata");
    const SALT: Salt = Salt([0x44; SALT_BYTES]);

    fn test_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

    fn other_key() -> ContentKey {
        ContentKey::new([0x99; CONTENT_KEY_BYTES])
    }

    fn payload(bytes: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(bytes);
        for at in 0..bytes {
            out.push((at * 31 % 251) as u8);
        }

        out
    }

    fn seal_all(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let sealer = SegmentSealer::try_new(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
        )
        .expect("sealer");

        run_sealer(sealer, plaintext)
    }

    fn seal_salted(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let sealer = SegmentSealer::try_with_salt(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
            SALT,
        )
        .expect("sealer");

        run_sealer(sealer, plaintext)
    }

    fn run_sealer(mut sealer: SegmentSealer, plaintext: &[u8]) -> Vec<u8> {
        let mut file = sealer.header_bytes().to_vec();
        let mut rest = plaintext;
        while !sealer.is_finished() {
            let next = sealer.next_plaintext_length().0 as usize;
            let (plain, tail) = rest.split_at(next);
            rest = tail;
            let mut segment = plain.to_vec();
            sealer.seal_next(&mut segment).expect("seal");
            file.extend_from_slice(&segment);
        }

        file
    }

    fn open_all(file: &[u8]) -> Vec<u8> {
        let opener = opener(file);
        let mut opened = Vec::new();
        for index in 0..opener.header().segment_count().0 {
            let mut segment = stored_segment(&opener, file, index);
            opener
                .open_segment(SegmentIndex(index), &mut segment)
                .expect("open");
            opened.extend_from_slice(&segment);
        }

        opened
    }

    fn stored_length(file: &[u8]) -> StoredLength {
        StoredLength(file.len() as u64)
    }

    fn try_open(key: &ContentKey, file: &[u8]) -> Option<FileError> {
        SegmentOpener::try_new(key, file, stored_length(file)).err()
    }

    fn opener(file: &[u8]) -> SegmentOpener {
        let key = test_key();

        SegmentOpener::try_new(&key, file, stored_length(file)).expect("opener")
    }

    fn stored_segment(
        opener: &SegmentOpener,
        file: &[u8],
        index: u64,
    ) -> Vec<u8> {
        let range = opener.stored_range(SegmentIndex(index)).expect("range");

        file[range.start.0 as usize..range.end.0 as usize].to_vec()
    }

    fn rewrite_header(file: &mut [u8], header: &FileHeader) {
        file[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
    }

    // segments sealed one at a time open one at a time to the same bytes
    #[test]
    fn round_trip() {
        let plaintext = payload(3 * SEGMENT + 8);
        let file = seal_all(&plaintext);
        let opener = opener(&file);

        let opened = open_all(&file);

        assert_eq!(opened, plaintext);
        assert_eq!(opener.metadata(), METADATA);
        assert_eq!(opener.header().stored_length(), Ok(stored_length(&file)));
    }

    // two files under one salt that differ in one segment both still open
    #[test]
    fn shared_salt() {
        let first_plain = payload(3 * SEGMENT);
        let mut second_plain = first_plain.clone();
        second_plain[SEGMENT] ^= 0x01;
        let changed_start = HEADER_BYTES + STORED_SEGMENT;
        let changed_end = changed_start + STORED_SEGMENT;

        let first = seal_salted(&first_plain);
        let second = seal_salted(&second_plain);

        assert_eq!(open_all(&first), first_plain);
        assert_eq!(open_all(&second), second_plain);
        assert_eq!(first[..changed_start], second[..changed_start]);
        assert_eq!(first[changed_end..], second[changed_end..]);
        assert_ne!(
            first[changed_start..changed_end],
            second[changed_start..changed_end]
        );
    }

    // segments open in any order
    #[test]
    fn any_order() {
        let plaintext = payload(3 * SEGMENT);
        let file = seal_all(&plaintext);
        let opener = opener(&file);

        let mut last = stored_segment(&opener, &file, 2);
        let mut first = stored_segment(&opener, &file, 0);
        opener.open_segment(SegmentIndex(2), &mut last).expect("open");
        opener.open_segment(SegmentIndex(0), &mut first).expect("open");

        assert_eq!(last, plaintext[2 * SEGMENT..]);
        assert_eq!(first, plaintext[..SEGMENT]);
    }

    // the metadata opens from the header alone, with no payload byte
    #[test]
    fn metadata_alone() {
        let file = seal_all(&payload(300));

        let metadata = open_metadata(&test_key(), &file[..HEADER_BYTES]);

        assert_eq!(metadata, Ok(METADATA));
    }

    // any changed metadata byte or tag byte fails authentication
    #[test]
    fn altered_metadata() {
        let file = seal_all(&payload(10));

        for at in FIXED_HEADER_BYTES..HEADER_BYTES {
            let mut altered = file.clone();
            altered[at] ^= 0x01;

            let metadata = open_metadata(&test_key(), &altered);
            let opened = try_open(&test_key(), &altered);

            let refused = FileError::MetadataAuthentication;
            assert_eq!(metadata, Err(refused.clone()), "byte {at}");
            assert_eq!(opened, Some(refused), "byte {at}");
        }
    }

    // a changed salt byte fails the open at the metadata tag
    #[test]
    fn altered_salt() {
        let file = seal_all(&payload(SEGMENT));
        let mut altered = file.clone();
        altered[FIXED_HEADER_BYTES - 1] ^= 0x01;

        let opened = try_open(&test_key(), &altered);

        assert_eq!(opened, Some(FileError::MetadataAuthentication));
    }

    // a lowered plaintext length with the tail cut off fails the metadata tag
    #[test]
    fn shortened_payload() {
        let mut file = seal_all(&payload(2 * SEGMENT));
        let mut header = *opener(&file).header();
        header.plaintext_length = PlaintextLength(SEGMENT as u64);
        rewrite_header(&mut file, &header);
        file.truncate(file.len() - STORED_SEGMENT);

        let opened = try_open(&test_key(), &file);

        assert_eq!(header.stored_length(), Ok(stored_length(&file)));
        assert_eq!(opened, Some(FileError::MetadataAuthentication));
    }

    // a changed segment size at the same stored length fails the metadata tag
    #[test]
    fn resized_segments() {
        let mut file = seal_all(&payload(2 * SEGMENT + 22));
        let mut header = *opener(&file).header();
        header.segment_bytes = SegmentSize(SEGMENT_BYTES.0 + 1);
        rewrite_header(&mut file, &header);

        let opened = try_open(&test_key(), &file);

        assert_eq!(header.stored_length(), Ok(stored_length(&file)));
        assert_eq!(opened, Some(FileError::MetadataAuthentication));
    }

    // metadata moved in from another seal under the same key is refused
    #[test]
    fn swapped_metadata() {
        let first = seal_all(&payload(10));
        let second = seal_all(&payload(10));
        let mut swapped = first.clone();
        swapped[FIXED_HEADER_BYTES..HEADER_BYTES]
            .copy_from_slice(&second[FIXED_HEADER_BYTES..HEADER_BYTES]);

        let metadata = open_metadata(&test_key(), &swapped);

        assert_eq!(metadata, Err(FileError::MetadataAuthentication));
    }

    // another key gives the wrong-key error from every way in
    #[test]
    fn wrong_key() {
        let file = seal_all(&payload(100));

        let opened = try_open(&other_key(), &file);
        let metadata = open_metadata(&other_key(), &file);

        assert_eq!(opened, Some(FileError::WrongKey));
        assert_eq!(metadata, Err(FileError::WrongKey));
    }

    // a stored length the header disagrees with is refused
    #[test]
    fn wrong_length() {
        let file = seal_all(&payload(100));
        let expected = stored_length(&file);
        let actual = StoredLength(expected.0 - 1);

        let opened = SegmentOpener::try_new(&test_key(), &file, actual);

        let refused = FileError::LengthMismatch { expected, actual };
        assert_eq!(opened.err(), Some(refused));
    }

    // a header cut inside the sealed metadata is refused as short
    #[test]
    fn short_header() {
        let file = seal_all(&payload(10));
        let cut = &file[..HEADER_BYTES - 1];
        let stored_length = stored_length(&file);

        let opened = SegmentOpener::try_new(&test_key(), cut, stored_length);
        let metadata = open_metadata(&test_key(), cut);

        assert_eq!(opened.err(), Some(FileError::ShortHeader));
        assert_eq!(metadata, Err(FileError::ShortHeader));
    }

    // a segment opened under another index fails authentication
    #[test]
    fn moved_segment() {
        let file = seal_all(&payload(2 * SEGMENT));
        let opener = opener(&file);
        let index = SegmentIndex(1);
        let mut first = stored_segment(&opener, &file, 0);

        let opened = opener.open_segment(index, &mut first);

        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
    }

    // a segment from another seal of the same bytes fails authentication
    #[test]
    fn foreign_segment() {
        let first = seal_all(&payload(2 * SEGMENT));
        let second = seal_all(&payload(2 * SEGMENT));
        let opener = opener(&first);
        let index = SegmentIndex(0);
        let mut foreign = stored_segment(&opener, &second, 0);

        let opened = opener.open_segment(index, &mut foreign);

        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
    }

    // an opener refuses a cut segment and an index past the end
    #[test]
    fn bounds() {
        let file = seal_all(&payload(2 * SEGMENT));
        let opener = opener(&file);
        let index = SegmentIndex(0);
        let past = SegmentIndex(2);
        let first = stored_segment(&opener, &file, 0);

        let cut = opener.open_segment(index, &mut first[..20].to_vec());
        let stub = opener.open_segment(index, &mut first[..5].to_vec());
        let past_range = opener.stored_range(past);
        let past_open = opener.open_segment(past, &mut first.clone());

        let out_of_bounds = FileError::SegmentOutOfBounds { index: past };
        assert_eq!(cut, Err(FileError::SegmentLength { index }));
        assert_eq!(stub, Err(FileError::SegmentLength { index }));
        assert_eq!(past_range, Err(out_of_bounds.clone()));
        assert_eq!(past_open, Err(out_of_bounds));
    }

    // a failed open leaves the stored bytes in the buffer and no plaintext
    #[test]
    fn failed_open() {
        let plaintext = payload(SEGMENT);
        let file = seal_all(&plaintext);
        let opener = opener(&file);
        let index = SegmentIndex(0);
        let mut segment = stored_segment(&opener, &file, 0);
        segment[0] ^= 0x01;
        let stored = segment.clone();

        let opened = opener.open_segment(index, &mut segment);

        assert_eq!(opened, Err(FileError::SegmentAuthentication { index }));
        assert_eq!(segment, stored);
        assert_ne!(segment[1..SEGMENT], plaintext[1..]);
    }

    // an empty payload seals one segment that holds only its tag
    #[test]
    fn empty_payload() {
        let file = seal_all(b"");
        let opener = opener(&file);
        let mut segment = stored_segment(&opener, &file, 0);

        opener
            .open_segment(SegmentIndex(0), &mut segment)
            .expect("open");

        assert_eq!(file.len(), HEADER_BYTES + TAG_BYTES);
        assert!(segment.is_empty());
    }
}
