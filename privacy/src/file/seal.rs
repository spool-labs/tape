//! Seals a payload from a reader into a writer, one segment in memory

use std::io::{Read, Write};

use crate::file::content_digest::ContentDigest;
use crate::file::content_key::ContentKey;
use crate::file::errors::FileError;
use crate::file::metadata::Metadata;
use crate::file::reader::is_at_end;
use crate::file::types::{PlaintextLength, StoredLength};
use crate::segment::sealer::SegmentSealer;
use crate::segment::types::{SegmentSize, DEFAULT_SEGMENT_BYTES};

/// Seal a payload of `plaintext_length` bytes under a fresh random salt
///
/// Returns the stored length. Two seals of the same payload give two
/// different files, so this is the seal for input that can't be read twice.
/// Bytes reach the writer as each segment is sealed, so a caller drops what
/// it wrote when this fails. A reader with more or fewer bytes than the
/// stated length fails with `PayloadLength` before the last segment is
/// written.
pub fn seal(
    key: &ContentKey,
    metadata: &Metadata,
    reader: impl Read,
    plaintext_length: PlaintextLength,
    writer: impl Write,
) -> Result<StoredLength, FileError> {
    seal_with_segment_bytes(
        key,
        metadata,
        DEFAULT_SEGMENT_BYTES,
        reader,
        plaintext_length,
        writer,
    )
}

/// Seal under a fresh random salt with a caller-chosen segment size
pub fn seal_with_segment_bytes(
    key: &ContentKey,
    metadata: &Metadata,
    segment_bytes: SegmentSize,
    reader: impl Read,
    plaintext_length: PlaintextLength,
    writer: impl Write,
) -> Result<StoredLength, FileError> {
    let sealer =
        SegmentSealer::try_new(key, metadata, segment_bytes, plaintext_length)?;

    seal_segments(sealer, reader, writer)
}

/// Seal a payload so that the same input always gives the same bytes
///
/// `digest` is what `hash_content` gave for the payload. It sets the segment
/// size and the length, and the salt comes from it, the content key and the
/// metadata. An unchanged file under an unchanged name then seals to the
/// same stored bytes every time.
///
/// Each segment is checked against the digest before it is sealed. A payload
/// whose bytes changed since the hash pass fails with `ContentChanged`, and
/// one that grew or shrank fails with `PayloadLength`. Either way nothing is
/// written for the segment where the change shows or after it, so no whole
/// file reaches the writer. The bytes written before it are the start of the
/// file the hashed payload seals to.
pub fn seal_with_content_digest(
    key: &ContentKey,
    metadata: &Metadata,
    reader: impl Read,
    digest: ContentDigest,
    writer: impl Write,
) -> Result<StoredLength, FileError> {
    let sealer = SegmentSealer::try_with_content_digest(key, metadata, digest)?;

    seal_segments(sealer, reader, writer)
}

/// Run a sealer from `reader` into `writer`
pub fn seal_segments(
    mut sealer: SegmentSealer,
    mut reader: impl Read,
    mut writer: impl Write,
) -> Result<StoredLength, FileError> {
    // the header waits for the first sealed segment, so a seal that fails
    // on its first segment writes nothing
    let header = sealer.header_bytes();
    let mut ahead: &[u8] = &header;
    let mut segment = Vec::new();
    while !sealer.is_finished() {
        let wanted = sealer.next_plaintext_length().0;
        segment.clear();
        reader
            .by_ref()
            .take(wanted)
            .read_to_end(&mut segment)
            .map_err(FileError::from_io)?;
        if segment.len() as u64 != wanted {
            return Err(FileError::PayloadLength);
        }

        // the reader has to end with the last segment, so a payload that
        // grew fails before a whole file reaches the writer
        if sealer.is_next_last() && !is_at_end(&mut reader)? {
            return Err(FileError::PayloadLength);
        }

        sealer.seal_next(&mut segment)?;
        writer.write_all(ahead).map_err(FileError::from_io)?;
        writer.write_all(&segment).map_err(FileError::from_io)?;
        ahead = &[];
    }
    writer.flush().map_err(FileError::from_io)?;

    Ok(sealer.stored_length())
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::file::content_digest::hash_content;
    use crate::file::content_key::CONTENT_KEY_BYTES;
    use crate::file::header::{FileHeader, FIXED_HEADER_BYTES, HEADER_BYTES};
    use crate::file::salt::SALT_BYTES;
    use crate::file::TAG_BYTES;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const STORED_SEGMENT: usize = SEGMENT + TAG_BYTES;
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

    fn plaintext_length() -> PlaintextLength {
        PlaintextLength(PLAINTEXT_BYTES as u64)
    }

    fn seal_bytes(claimed: usize) -> Result<Vec<u8>, FileError> {
        let mut file = Vec::new();
        let key = test_key();
        seal_with_segment_bytes(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            payload().as_slice(),
            PlaintextLength(claimed as u64),
            &mut file,
        )?;

        Ok(file)
    }

    fn digest_of(hashed: &[u8]) -> ContentDigest {
        let plaintext_length = PlaintextLength(hashed.len() as u64);

        hash_content(hashed, SEGMENT_BYTES, plaintext_length).expect("digest")
    }

    // seal `plaintext` under the digest of `hashed`
    fn seal_content(
        plaintext: &[u8],
        hashed: &[u8],
        file: &mut Vec<u8>,
    ) -> Result<StoredLength, FileError> {
        let key = test_key();

        seal_with_content_digest(
            &key,
            &METADATA,
            plaintext,
            digest_of(hashed),
            file,
        )
    }

    fn true_file() -> Vec<u8> {
        let mut file = Vec::new();
        seal_content(&payload(), &payload(), &mut file).expect("seal");

        file
    }

    // seal the payload with one byte changed in a segment, under the digest
    // of the unchanged payload, and give back what reached the writer
    fn seal_changed(segment: usize) -> Vec<u8> {
        let mut changed = payload();
        changed[segment * SEGMENT] ^= 0x01;
        let mut written = Vec::new();

        let sealed = seal_content(&changed, &payload(), &mut written);

        assert_eq!(sealed, Err(FileError::ContentChanged));
        written
    }

    // a seal returns the stored length and writes exactly that many bytes
    #[test]
    fn stored_length() {
        let key = test_key();
        let plaintext = payload();
        let mut file = Vec::new();

        let stored = seal(
            &key,
            &METADATA,
            plaintext.as_slice(),
            plaintext_length(),
            &mut file,
        );

        assert_eq!(stored, Ok(StoredLength(file.len() as u64)));
        assert_eq!(file.len(), HEADER_BYTES + PLAINTEXT_BYTES + TAG_BYTES);
    }

    // the default seal uses 256 KiB segments and a small one uses its own
    #[test]
    fn segment_sizes() {
        let key = test_key();
        let plaintext = payload();
        let mut large = Vec::new();
        seal(
            &key,
            &METADATA,
            plaintext.as_slice(),
            plaintext_length(),
            &mut large,
        )
        .expect("seal");
        let small = seal_bytes(PLAINTEXT_BYTES).expect("seal");

        let large = FileHeader::unpack(&large).expect("header");
        let small = FileHeader::unpack(&small).expect("header");

        assert_eq!(large.segment_bytes, DEFAULT_SEGMENT_BYTES);
        assert_eq!(small.segment_bytes, SEGMENT_BYTES);
        assert_eq!(small.plaintext_length, plaintext_length());
        assert_eq!(small.key_hash, key.key_hash());
    }

    // a reader with more or fewer bytes than the given length is refused
    #[test]
    fn reader_length() {
        let longer = seal_bytes(PLAINTEXT_BYTES - 1);
        let shorter = seal_bytes(PLAINTEXT_BYTES + 1);
        let exact = seal_bytes(PLAINTEXT_BYTES);

        assert_eq!(longer, Err(FileError::PayloadLength));
        assert_eq!(shorter, Err(FileError::PayloadLength));
        assert!(exact.is_ok());
    }

    // a seal that fails on its first segment writes no byte, header included
    #[test]
    fn nothing_written() {
        let key = test_key();
        let plaintext = [3u8; 10];
        let mut file = Vec::new();

        let sealed = seal_with_segment_bytes(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            &plaintext[..],
            PlaintextLength(plaintext.len() as u64 + 1),
            &mut file,
        );

        assert_eq!(sealed, Err(FileError::PayloadLength));
        assert!(file.is_empty());
    }

    // two random seals of the same bytes differ in the header and each segment
    #[test]
    fn fresh_seals() {
        let first = seal_bytes(PLAINTEXT_BYTES).expect("seal");
        let second = seal_bytes(PLAINTEXT_BYTES).expect("seal");
        let second_segment = HEADER_BYTES + STORED_SEGMENT;
        let first_range = HEADER_BYTES..second_segment;

        assert_ne!(first[..HEADER_BYTES], second[..HEADER_BYTES]);
        assert_ne!(first[first_range.clone()], second[first_range]);
        assert_ne!(first[second_segment..], second[second_segment..]);
    }

    // a sealer handed over runs to the same stored length it reports
    #[test]
    fn handed_sealer() {
        let key = test_key();
        let sealer = SegmentSealer::try_new(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length(),
        )
        .expect("sealer");
        let expected = sealer.stored_length();
        let mut file = Vec::new();

        let stored = seal_segments(sealer, payload().as_slice(), &mut file);

        assert_eq!(stored, Ok(expected));
        assert_eq!(StoredLength(file.len() as u64), expected);
    }

    // the same input under its digest seals to identical bytes
    #[test]
    fn repeatable() {
        let mut first = Vec::new();

        let stored = seal_content(&payload(), &payload(), &mut first);

        assert_eq!(first, true_file());
        assert_eq!(stored, Ok(StoredLength(first.len() as u64)));
        assert_eq!(first.len(), HEADER_BYTES + PLAINTEXT_BYTES + 3 * TAG_BYTES);
    }

    // one changed byte, hashed and sealed again, gives an unrelated file
    #[test]
    fn changed_content() {
        let mut changed = payload();
        changed[PLAINTEXT_BYTES - 1] ^= 0x01;
        let first = true_file();
        let mut second = Vec::new();
        let salt_at = FIXED_HEADER_BYTES - SALT_BYTES;
        let first_segment = HEADER_BYTES..HEADER_BYTES + STORED_SEGMENT;

        seal_content(&changed, &changed, &mut second).expect("seal");

        assert_eq!(first[..salt_at], second[..salt_at]);
        assert_ne!(first[salt_at..HEADER_BYTES], second[salt_at..HEADER_BYTES]);
        assert_ne!(first[first_segment.clone()], second[first_segment]);
    }

    // a payload changed in its first segment writes nothing
    #[test]
    fn changed_first() {
        let written = seal_changed(0);

        assert!(written.is_empty());
    }

    // a payload changed in a middle segment writes the true file up to it
    #[test]
    fn changed_middle() {
        let written = seal_changed(1);

        assert_eq!(written.len(), HEADER_BYTES + STORED_SEGMENT);
        assert_eq!(written, true_file()[..written.len()]);
    }

    // a payload changed in its last segment writes all but that segment
    #[test]
    fn changed_last() {
        let written = seal_changed(2);

        assert_eq!(written.len(), HEADER_BYTES + 2 * STORED_SEGMENT);
        assert_eq!(written, true_file()[..written.len()]);
    }

    // no changed payload gets a segment sealed that the true file lacks
    #[test]
    fn nothing_to_swap() {
        let file = true_file();

        for at in 0..PLAINTEXT_BYTES {
            let mut changed = payload();
            changed[at] ^= 0x80;
            let mut written = Vec::new();

            let sealed = seal_content(&changed, &payload(), &mut written);

            assert_eq!(sealed, Err(FileError::ContentChanged), "byte {at}");
            assert!(file.starts_with(&written), "byte {at}");
            assert!(written.len() < file.len(), "byte {at}");
        }
    }

    // a payload that grew since the hash pass stops before its last segment
    #[test]
    fn grown_payload() {
        let plaintext = payload();
        let mut longer = plaintext.clone();
        longer.push(0);
        let mut written = Vec::new();

        let sealed = seal_content(&longer, &plaintext, &mut written);

        assert_eq!(sealed, Err(FileError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + 2 * STORED_SEGMENT);
        assert_eq!(written, true_file()[..written.len()]);
    }

    // a payload that shrank since the hash pass stops where it runs dry
    #[test]
    fn shrunk_payload() {
        let plaintext = payload();
        let mut written = Vec::new();

        let sealed =
            seal_content(&plaintext[..SEGMENT + 1], &plaintext, &mut written);

        assert_eq!(sealed, Err(FileError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + STORED_SEGMENT);
        assert_eq!(written, true_file()[..written.len()]);
    }

    // a random seal of a longer reader also stops before its last segment
    #[test]
    fn grown_reader() {
        let key = test_key();
        let mut longer = payload();
        longer.push(0);
        let mut written = Vec::new();

        let sealed = seal_with_segment_bytes(
            &key,
            &METADATA,
            SEGMENT_BYTES,
            longer.as_slice(),
            plaintext_length(),
            &mut written,
        );

        assert_eq!(sealed, Err(FileError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + 2 * STORED_SEGMENT);
    }
}
