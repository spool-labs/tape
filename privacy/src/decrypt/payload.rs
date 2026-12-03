//! Decrypts an object from a reader into a writer, one segment in memory

use core::ops::Range;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};

use crate::decrypt::segments::SegmentDecryptor;
use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::header::{ObjectHeader, HEADER_BYTES};
use crate::object::metadata::Metadata;
use crate::object::reader::is_at_end;
use crate::object::types::{EncryptedLength, PlaintextOffset};
use crate::segment::types::SegmentIndex;

/// Decrypt an object of `encrypted_length` bytes from `reader` into `writer`
///
/// Returns the metadata. `encrypted_length` must be the length the storage
/// layer holds for the object. A length taken from the header proves
/// nothing, since the header of a cut or padded object still agrees with
/// itself.
///
/// Each segment reaches the writer as it decrypts, so a caller drops what it
/// wrote when this fails. A reader that holds bytes past the last segment
/// fails the decryption.
pub fn decrypt_payload(
    key: &ContentKey,
    mut reader: impl Read,
    encrypted_length: EncryptedLength,
    writer: impl Write,
) -> Result<Metadata, ObjectError> {
    let header = read_header(&mut reader)?;
    let decryptor = SegmentDecryptor::try_new(key, &header, encrypted_length)?;

    decrypt_payload_with_decryptor(&decryptor, reader, writer)
}

/// Decrypt an object of `encrypted_length` bytes by reading its header first
/// and resolving the object encryption key (`ContentKey`) for
/// `header.encryption_index`.
pub fn decrypt_payload_with_resolver<F, E>(
    resolve_key: F,
    mut reader: impl Read,
    encrypted_length: EncryptedLength,
    writer: impl Write,
) -> Result<Metadata, E>
where
    F: FnOnce(u16) -> Result<ContentKey, E>,
    E: From<ObjectError>,
{
    let header = read_header(&mut reader)?;
    let decryptor = SegmentDecryptor::try_new_with_resolver(
        resolve_key,
        &header,
        encrypted_length,
    )?;

    decrypt_payload_with_decryptor(&decryptor, reader, writer).map_err(E::from)
}

fn decrypt_payload_with_decryptor(
    decryptor: &SegmentDecryptor,
    mut reader: impl Read,
    mut writer: impl Write,
) -> Result<Metadata, ObjectError> {
    let mut segment = Vec::new();
    for index in 0..decryptor.header().segment_count().0 {
        let index = SegmentIndex(index);
        read_segment(decryptor, index, &mut reader, &mut segment)?;
        writer.write_all(&segment).map_err(ObjectError::from_io)?;
    }

    if !is_at_end(&mut reader)? {
        return Err(ObjectError::TrailingBytes);
    }
    writer.flush().map_err(ObjectError::from_io)?;

    Ok(decryptor.metadata())
}

/// Decrypt the plaintext bytes in `range` from `reader` into `writer`
///
/// Returns the metadata. `encrypted_length` must be the length the storage
/// layer holds for the object, as for `decrypt_payload`. Only the header and
/// the segments that hold the range are read, so bytes outside them go
/// unchecked.
pub fn decrypt_range(
    key: &ContentKey,
    mut reader: impl Read + Seek,
    encrypted_length: EncryptedLength,
    range: Range<PlaintextOffset>,
    writer: impl Write,
) -> Result<Metadata, ObjectError> {
    reader
        .seek(SeekFrom::Start(0))
        .map_err(ObjectError::from_io)?;
    let header = read_header(&mut reader)?;
    let decryptor = SegmentDecryptor::try_new(key, &header, encrypted_length)?;

    decrypt_range_with_decryptor(&decryptor, reader, range, writer)
}

/// Decrypt a plaintext byte range by reading the header first and resolving
/// the object encryption key (`ContentKey`) for `header.encryption_index`.
pub fn decrypt_range_with_resolver<F, E>(
    resolve_key: F,
    mut reader: impl Read + Seek,
    encrypted_length: EncryptedLength,
    range: Range<PlaintextOffset>,
    writer: impl Write,
) -> Result<Metadata, E>
where
    F: FnOnce(u16) -> Result<ContentKey, E>,
    E: From<ObjectError>,
{
    reader
        .seek(SeekFrom::Start(0))
        .map_err(ObjectError::from_io)?;
    let header = read_header(&mut reader)?;
    let decryptor = SegmentDecryptor::try_new_with_resolver(
        resolve_key,
        &header,
        encrypted_length,
    )?;

    decrypt_range_with_decryptor(&decryptor, reader, range, writer)
        .map_err(E::from)
}

fn decrypt_range_with_decryptor(
    decryptor: &SegmentDecryptor,
    mut reader: impl Read + Seek,
    range: Range<PlaintextOffset>,
    mut writer: impl Write,
) -> Result<Metadata, ObjectError> {
    let wanted = range.start.0..range.end.0;
    let segments = find_segments(decryptor.header(), &range)?;
    let start = decryptor.encrypted_range(segments.start)?.start;
    reader
        .seek(SeekFrom::Start(start.0))
        .map_err(ObjectError::from_io)?;

    let segment_size = u64::from(decryptor.header().segment_bytes.0);
    let mut segment = Vec::new();
    for index in segments.start.0..segments.end.0 {
        let segment_start = index * segment_size;
        let index = SegmentIndex(index);
        read_segment(decryptor, index, &mut reader, &mut segment)?;

        let plaintext_bytes = segment.len() as u64;
        let from = wanted.start.saturating_sub(segment_start);
        let from = from.min(plaintext_bytes) as usize;
        let to = (wanted.end - segment_start).min(plaintext_bytes) as usize;
        writer
            .write_all(&segment[from..to])
            .map_err(ObjectError::from_io)?;
    }
    writer.flush().map_err(ObjectError::from_io)?;

    Ok(decryptor.metadata())
}

/// Read the fixed header and the encrypted metadata off the front of an object
pub fn read_header(
    mut reader: impl Read,
) -> Result<[u8; HEADER_BYTES], ObjectError> {
    let mut header = [0u8; HEADER_BYTES];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
            return Err(ObjectError::ShortHeader);
        }
        Err(error) => return Err(ObjectError::from_io(error)),
    }
    ObjectHeader::unpack(&header)?;

    Ok(header)
}

/// Find the segments that hold a plaintext range
pub fn find_segments(
    header: &ObjectHeader,
    range: &Range<PlaintextOffset>,
) -> Result<Range<SegmentIndex>, ObjectError> {
    let segment_bytes = header.segment_bytes;
    if !segment_bytes.is_usable() {
        return Err(ObjectError::BadSegmentSize { segment_bytes });
    }
    let start = range.start.0;
    let end = range.end.0;
    if start > end || end > header.plaintext_length.0 {
        return Err(ObjectError::RangeOutOfBounds);
    }

    // an empty range still decrypts the segment it points into, so every
    // ranged decryption checks a tag
    let segment_size = u64::from(segment_bytes.0);
    let last_segment = header.segment_count().0 - 1;
    let first = (start / segment_size).min(last_segment);
    let mut last = first;
    if end > start {
        last = (end - 1) / segment_size;
    }

    Ok(SegmentIndex(first)..SegmentIndex(last + 1))
}

/// Read one encrypted segment and decrypt it in place
fn read_segment(
    decryptor: &SegmentDecryptor,
    index: SegmentIndex,
    reader: &mut impl Read,
    segment: &mut Vec<u8>,
) -> Result<(), ObjectError> {
    let encrypted = decryptor.encrypted_range(index)?;
    segment.clear();
    reader
        .take(encrypted.end.0 - encrypted.start.0)
        .read_to_end(segment)
        .map_err(ObjectError::from_io)?;

    decryptor.decrypt_segment(index, segment)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Cursor;

    use tape_crypto::hash::{Hash, HASH_BYTES};

    use crate::encrypt::payload::encrypt_payload_with_segment_bytes;
    use crate::object::content_key::CONTENT_KEY_BYTES;
    use crate::object::header::FIXED_HEADER_BYTES;
    use crate::object::salt::{Salt, SALT_BYTES};
    use crate::object::types::PlaintextLength;
    use crate::object::TAG_BYTES;
    use crate::segment::types::SegmentSize;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const ENCRYPTED_SEGMENT: usize = SEGMENT + TAG_BYTES;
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

    fn encrypt_bytes(plaintext: &[u8]) -> Vec<u8> {
        let mut object = Vec::new();
        let key = test_key();
        encrypt_payload_with_segment_bytes(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext,
            PlaintextLength(plaintext.len() as u64),
            &mut object,
        )
        .expect("encrypt");

        object
    }

    fn encrypted_length(object: &[u8]) -> EncryptedLength {
        EncryptedLength(object.len() as u64)
    }

    fn decrypt_bytes(
        key: &ContentKey,
        object: &[u8],
    ) -> Result<Vec<u8>, ObjectError> {
        let mut plaintext = Vec::new();
        decrypt_payload(key, object, encrypted_length(object), &mut plaintext)?;

        Ok(plaintext)
    }

    fn offsets(range: Range<u64>) -> Range<PlaintextOffset> {
        PlaintextOffset(range.start)..PlaintextOffset(range.end)
    }

    fn decrypt_slice(
        object: &[u8],
        range: Range<u64>,
    ) -> Result<Vec<u8>, ObjectError> {
        let mut plaintext = Vec::new();
        let key = test_key();
        let reader = Cursor::new(object);
        let range = offsets(range);
        let encrypted_length = encrypted_length(object);
        decrypt_range(&key, reader, encrypted_length, range, &mut plaintext)?;

        Ok(plaintext)
    }

    fn rewrite_header(object: &mut [u8], header: &ObjectHeader) {
        object[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
    }

    // payloads of every shape come back, empty and segment-aligned included
    #[test]
    fn round_trip() {
        let sizes =
            [0, 1, SEGMENT - 1, SEGMENT, SEGMENT + 1, 2 * SEGMENT, 4096];
        for bytes in sizes {
            let plaintext = payload(bytes);
            let object = encrypt_bytes(&plaintext);

            assert_eq!(decrypt_bytes(&test_key(), &object), Ok(plaintext));
        }
    }

    // a decryption gives back the metadata the object was encrypted with
    #[test]
    fn metadata_back() {
        let key = test_key();
        let object = encrypt_bytes(&payload(100));
        let encrypted_length = encrypted_length(&object);
        let reader = Cursor::new(&object);
        let range = offsets(10..30);
        let mut plaintext = Vec::new();

        let whole = decrypt_payload(
            &key,
            &object[..],
            encrypted_length,
            &mut plaintext,
        );
        let ranged = decrypt_range(
            &key,
            reader,
            encrypted_length,
            range,
            &mut plaintext,
        );

        assert_eq!(whole, Ok(METADATA));
        assert_eq!(ranged, Ok(METADATA));
    }

    // another key gives the wrong-key error before any segment is read
    #[test]
    fn wrong_key() {
        let object = encrypt_bytes(&payload(100));
        let other = ContentKey::new([0x99; CONTENT_KEY_BYTES]);
        let encrypted_length = encrypted_length(&object);
        let reader = Cursor::new(&object);
        let range = offsets(0..10);
        let mut plaintext = Vec::new();

        let whole = decrypt_bytes(&other, &object);
        let ranged = decrypt_range(
            &other,
            reader,
            encrypted_length,
            range,
            &mut plaintext,
        );

        assert_eq!(whole, Err(ObjectError::WrongKey));
        assert_eq!(ranged, Err(ObjectError::WrongKey));
        assert!(plaintext.is_empty());
    }

    // one flipped byte anywhere in the object fails the decryption
    #[test]
    fn flipped_byte() {
        let object = encrypt_bytes(&payload(2 * SEGMENT + 22));

        for at in 0..object.len() {
            let mut altered = object.clone();
            altered[at] ^= 0x01;

            assert!(decrypt_bytes(&test_key(), &altered).is_err(), "byte {at}");
        }
    }

    // a flipped byte fails its own segment, and only earlier segments get out
    #[test]
    fn flipped_segment() {
        let plaintext = payload(2 * SEGMENT);
        let mut object = encrypt_bytes(&plaintext);
        object[HEADER_BYTES + ENCRYPTED_SEGMENT] ^= 0x01;
        let mut written = Vec::new();

        let decrypted = decrypt_payload(
            &test_key(),
            &object[..],
            encrypted_length(&object),
            &mut written,
        );

        let index = SegmentIndex(1);
        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
        assert_eq!(written, plaintext[..SEGMENT]);
    }

    // two segments that trade places fail authentication
    #[test]
    fn swapped_segments() {
        let mut object = encrypt_bytes(&payload(2 * SEGMENT));
        let (first, second) =
            object[HEADER_BYTES..].split_at_mut(ENCRYPTED_SEGMENT);
        first.swap_with_slice(second);

        let decrypted = decrypt_bytes(&test_key(), &object);

        let index = SegmentIndex(0);
        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
    }

    // an object with its last segment dropped is refused by its length
    #[test]
    fn dropped_tail() {
        let mut object = encrypt_bytes(&payload(2 * SEGMENT));
        let expected = encrypted_length(&object);
        object.truncate(object.len() - ENCRYPTED_SEGMENT);

        let decrypted = decrypt_bytes(&test_key(), &object);

        let refused = ObjectError::LengthMismatch {
            expected,
            actual: encrypted_length(&object),
        };
        assert_eq!(decrypted, Err(refused));
    }

    // an object with a middle segment dropped is refused by its length
    #[test]
    fn dropped_middle() {
        let mut object = encrypt_bytes(&payload(3 * SEGMENT));
        let expected = encrypted_length(&object);
        let cut = HEADER_BYTES + ENCRYPTED_SEGMENT;
        object.drain(cut..cut + ENCRYPTED_SEGMENT);

        let decrypted = decrypt_bytes(&test_key(), &object);

        let refused = ObjectError::LengthMismatch {
            expected,
            actual: encrypted_length(&object),
        };
        assert_eq!(decrypted, Err(refused));
    }

    // an object one byte longer or shorter than its header implies is refused
    #[test]
    fn exact_length() {
        let object = encrypt_bytes(&payload(200));
        let expected = encrypted_length(&object);
        let mut longer = object.clone();
        longer.push(0);
        let shorter = &object[..object.len() - 1];

        let long = ObjectError::LengthMismatch {
            expected,
            actual: EncryptedLength(expected.0 + 1),
        };
        let short = ObjectError::LengthMismatch {
            expected,
            actual: EncryptedLength(expected.0 - 1),
        };
        assert_eq!(decrypt_bytes(&test_key(), &longer), Err(long));
        assert_eq!(decrypt_bytes(&test_key(), shorter), Err(short));
    }

    // a reader with bytes past the last segment fails the decryption
    #[test]
    fn trailing_bytes() {
        let object = encrypt_bytes(&payload(200));
        let encrypted_length = encrypted_length(&object);
        let mut longer = object.clone();
        longer.push(0);
        let mut plaintext = Vec::new();

        let decrypted = decrypt_payload(
            &test_key(),
            &longer[..],
            encrypted_length,
            &mut plaintext,
        );

        assert_eq!(decrypted, Err(ObjectError::TrailingBytes));
        assert_eq!(plaintext, payload(200));
    }

    // a reader that runs dry before the stated length fails the decryption
    #[test]
    fn short_reader() {
        let object = encrypt_bytes(&payload(3 * SEGMENT + 8));
        let encrypted_length = encrypted_length(&object);
        let cut = &object[..object.len() - 10];
        let mut plaintext = Vec::new();

        let decrypted =
            decrypt_payload(&test_key(), cut, encrypted_length, &mut plaintext);

        let index = SegmentIndex(3);
        assert_eq!(decrypted, Err(ObjectError::SegmentLength { index }));
    }

    // an object cut inside its header is refused as short
    #[test]
    fn short_header() {
        let object = encrypt_bytes(b"x");

        let decrypted = decrypt_bytes(&test_key(), &object[..HEADER_BYTES - 1]);

        assert_eq!(decrypted, Err(ObjectError::ShortHeader));
    }

    // a header that claims gigabytes over a small object is refused unread
    #[test]
    fn oversized_claim() {
        let mut object = encrypt_bytes(&payload(100));
        let mut header = ObjectHeader::unpack(&object).expect("header");
        header.plaintext_length = PlaintextLength(8 << 30);
        rewrite_header(&mut object, &header);

        let decrypted = decrypt_bytes(&test_key(), &object);

        let refused = ObjectError::LengthMismatch {
            expected: header.encrypted_length().expect("encrypted length"),
            actual: encrypted_length(&object),
        };
        assert_eq!(decrypted, Err(refused));
    }

    // bytes in another format are refused by the marker
    #[test]
    fn foreign_bytes() {
        let bytes = vec![0x42u8; 300];

        let decrypted = decrypt_bytes(&test_key(), &bytes);

        assert_eq!(decrypted, Err(ObjectError::BadMarker));
    }

    // a ranged decryption gives the same bytes as a slice of a whole one
    #[test]
    fn range_read() {
        let object = encrypt_bytes(&payload(500));
        let whole = decrypt_bytes(&test_key(), &object).expect("whole");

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

            assert_eq!(decrypt_slice(&object, range).as_deref(), Ok(slice));
        }
    }

    // every ranged decryption of a small object matches the whole one
    #[test]
    fn all_ranges() {
        let bytes = 2 * SEGMENT + 22;
        let object = encrypt_bytes(&payload(bytes));
        let whole = decrypt_bytes(&test_key(), &object).expect("whole");

        for start in 0..=bytes {
            for wanted in [0, 1, SEGMENT, bytes - start] {
                let end = (start + wanted).min(bytes);
                let range = start as u64..end as u64;

                let slice = decrypt_slice(&object, range);

                assert_eq!(slice.as_deref(), Ok(&whole[start..end]));
            }
        }
    }

    // a ranged decryption reads only the segments that hold the range
    #[test]
    fn untouched_tail() {
        let plaintext = payload(500);
        let mut object = encrypt_bytes(&plaintext);
        let last = object.len() - 1;
        object[last] ^= 0x01;

        let head = decrypt_slice(&object, 0..100);
        let tail = decrypt_slice(&object, 450..500);

        let index = SegmentIndex(7);
        assert_eq!(head, Ok(plaintext[..100].to_vec()));
        assert_eq!(tail, Err(ObjectError::SegmentAuthentication { index }));
    }

    // an empty range still fails on an object whose pointed-at segment changed
    #[test]
    fn empty_range() {
        let mut object = encrypt_bytes(&payload(100));
        object[HEADER_BYTES] ^= 0x01;

        let decrypted = decrypt_slice(&object, 10..10);

        let index = SegmentIndex(0);
        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
    }

    // a range past the payload or with its ends swapped is refused
    #[test]
    fn bad_range() {
        let object = encrypt_bytes(&payload(10));
        let (start, end) = (8, 5);

        let past = decrypt_slice(&object, 5..15);
        let beyond = decrypt_slice(&object, 11..11);
        let swapped = decrypt_slice(&object, start..end);

        assert_eq!(past, Err(ObjectError::RangeOutOfBounds));
        assert_eq!(beyond, Err(ObjectError::RangeOutOfBounds));
        assert_eq!(swapped, Err(ObjectError::RangeOutOfBounds));
    }

    // a hand-built header with a zero segment size is refused by the range math
    #[test]
    fn zero_segment() {
        let header = ObjectHeader::new(
            0,
            SegmentSize(0),
            PlaintextLength(10),
            Hash([0; HASH_BYTES]),
            Salt([0; SALT_BYTES]),
        );

        let segments = find_segments(&header, &offsets(0..5));

        let refused = ObjectError::BadSegmentSize {
            segment_bytes: SegmentSize(0),
        };
        assert_eq!(segments, Err(refused));
    }

    // resolver helpers inspect header.encryption_index before decrypting
    #[test]
    fn resolver_decrypt_payload_and_range() {
        let key_v0 = ContentKey::new([0x11; CONTENT_KEY_BYTES]);
        let key_v2 = ContentKey::new([0x22; CONTENT_KEY_BYTES]);
        let plain = payload(2 * SEGMENT + 15);
        let mut obj = Vec::new();
        encrypt_payload_with_segment_bytes(
            &key_v2,
            2,
            &METADATA,
            SEGMENT_BYTES,
            plain.as_slice(),
            PlaintextLength(plain.len() as u64),
            &mut obj,
        )
        .expect("encrypt v2");

        let resolve = |v: u16| -> Result<ContentKey, ObjectError> {
            match v {
                0 => Ok(key_v0.clone()),
                2 => Ok(key_v2.clone()),
                _ => Err(ObjectError::WrongKey),
            }
        };

        let mut out = Vec::new();
        let meta = decrypt_payload_with_resolver(
            resolve,
            obj.as_slice(),
            encrypted_length(&obj),
            &mut out,
        )
        .expect("decrypt payload");
        assert_eq!(meta, METADATA);
        assert_eq!(out, plain);

        let mut ranged = Vec::new();
        let meta = decrypt_range_with_resolver(
            resolve,
            Cursor::new(&obj),
            encrypted_length(&obj),
            offsets(20..90),
            &mut ranged,
        )
        .expect("decrypt range");
        assert_eq!(meta, METADATA);
        assert_eq!(ranged, plain[20..90]);
    }
}
