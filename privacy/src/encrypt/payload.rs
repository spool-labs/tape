//! Encrypts a payload from a reader into a writer, one segment in memory

use std::io::{Read, Write};

use tape_digest::content_digest::ContentDigest;

use crate::encrypt::segments::SegmentEncryptor;
use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::metadata::Metadata;
use crate::object::reader::is_at_end;
use crate::object::types::{EncryptedLength, PlaintextLength};
use crate::segment::types::{SegmentSize, DEFAULT_SEGMENT_BYTES};

/// Encrypt a payload of `plaintext_length` bytes under a fresh random salt
///
/// Returns the encrypted length. Two encryptions of the same payload give
/// two different objects, so this is the call for input that can't be read
/// twice. Bytes reach the writer as each segment is encrypted, so a caller
/// drops what it wrote when this fails. A reader with more or fewer bytes
/// than the stated length fails with `PayloadLength` before the last segment
/// is written.
pub fn encrypt_payload(
    key: &ContentKey,
    encryption_index: u16,
    metadata: &Metadata,
    reader: impl Read,
    plaintext_length: PlaintextLength,
    writer: impl Write,
) -> Result<EncryptedLength, ObjectError> {
    encrypt_payload_with_segment_bytes(
        key,
        encryption_index,
        metadata,
        DEFAULT_SEGMENT_BYTES,
        reader,
        plaintext_length,
        writer,
    )
}

/// Encrypt under a fresh random salt with a caller-chosen segment size
pub fn encrypt_payload_with_segment_bytes(
    key: &ContentKey,
    encryption_index: u16,
    metadata: &Metadata,
    segment_bytes: SegmentSize,
    reader: impl Read,
    plaintext_length: PlaintextLength,
    writer: impl Write,
) -> Result<EncryptedLength, ObjectError> {
    let encryptor = SegmentEncryptor::try_new(
        key,
        encryption_index,
        metadata,
        segment_bytes,
        plaintext_length,
    )?;

    encrypt_segments(encryptor, reader, writer)
}

/// Encrypt a payload so that the same input always gives the same bytes
///
/// `digest` is what `hash_content` gave for the payload. It sets the segment
/// size and the length, and the salt comes from it, the content key and the
/// metadata. An unchanged payload under an unchanged name then encrypts to
/// the same bytes every time.
///
/// Each segment is checked against the digest before it is encrypted. A
/// payload whose bytes changed since the hash pass fails with
/// `ContentChanged`, and one that grew or shrank fails with `PayloadLength`.
/// Either way nothing is written for the segment where the change shows or
/// after it, so no whole object reaches the writer. The bytes written before
/// it are the start of the object the hashed payload encrypts to.
pub fn encrypt_payload_with_digest(
    key: &ContentKey,
    encryption_index: u16,
    metadata: &Metadata,
    reader: impl Read,
    digest: ContentDigest,
    writer: impl Write,
) -> Result<EncryptedLength, ObjectError> {
    let encryptor = SegmentEncryptor::try_with_content_digest(
        key,
        encryption_index,
        metadata,
        digest,
    )?;

    encrypt_segments(encryptor, reader, writer)
}

/// Run an encryptor from `reader` into `writer`
pub fn encrypt_segments(
    mut encryptor: SegmentEncryptor,
    mut reader: impl Read,
    mut writer: impl Write,
) -> Result<EncryptedLength, ObjectError> {
    // the header waits for the first encrypted segment, so an encryption
    // that fails on its first segment writes nothing
    let header = encryptor.header_bytes();
    let mut ahead: &[u8] = &header;
    let mut segment = Vec::new();
    while !encryptor.is_finished() {
        let wanted = encryptor.next_plaintext_length().0;
        segment.clear();
        reader
            .by_ref()
            .take(wanted)
            .read_to_end(&mut segment)
            .map_err(ObjectError::from_io)?;
        if segment.len() as u64 != wanted {
            return Err(ObjectError::PayloadLength);
        }

        // the reader has to end with the last segment, so a payload that
        // grew fails before a whole object reaches the writer
        if encryptor.is_next_last() && !is_at_end(&mut reader)? {
            return Err(ObjectError::PayloadLength);
        }

        encryptor.encrypt_next(&mut segment)?;
        writer.write_all(ahead).map_err(ObjectError::from_io)?;
        writer.write_all(&segment).map_err(ObjectError::from_io)?;
        ahead = &[];
    }
    writer.flush().map_err(ObjectError::from_io)?;

    Ok(encryptor.encrypted_length())
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_digest::content_digest::hash_content;
    use tape_digest::types::{BlockSize, PayloadLength};

    use crate::object::content_key::CONTENT_KEY_BYTES;
    use crate::object::header::{ObjectHeader, FIXED_HEADER_BYTES, HEADER_BYTES};
    use crate::object::salt::SALT_BYTES;
    use crate::object::TAG_BYTES;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const ENCRYPTED_SEGMENT: usize = SEGMENT + TAG_BYTES;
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

    fn encrypt_bytes(claimed: usize) -> Result<Vec<u8>, ObjectError> {
        let mut object = Vec::new();
        let key = test_key();
        encrypt_payload_with_segment_bytes(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            payload().as_slice(),
            PlaintextLength(claimed as u64),
            &mut object,
        )?;

        Ok(object)
    }

    fn digest_of(hashed: &[u8]) -> ContentDigest {
        let block_bytes = BlockSize(SEGMENT_BYTES.0);
        let payload_length = PayloadLength(hashed.len() as u64);

        hash_content(hashed, block_bytes, payload_length).expect("digest")
    }

    // encrypt `plaintext` under the digest of `hashed`
    fn encrypt_content(
        plaintext: &[u8],
        hashed: &[u8],
        object: &mut Vec<u8>,
    ) -> Result<EncryptedLength, ObjectError> {
        let key = test_key();

        encrypt_payload_with_digest(
            &key,
            0,
            &METADATA,
            plaintext,
            digest_of(hashed),
            object,
        )
    }

    fn true_object() -> Vec<u8> {
        let mut object = Vec::new();
        encrypt_content(&payload(), &payload(), &mut object).expect("encrypt");

        object
    }

    // encrypt the payload with one byte changed in a segment, under the
    // digest of the unchanged payload, and give back what reached the writer
    fn encrypt_changed(segment: usize) -> Vec<u8> {
        let mut changed = payload();
        changed[segment * SEGMENT] ^= 0x01;
        let mut written = Vec::new();

        let encrypted = encrypt_content(&changed, &payload(), &mut written);

        assert_eq!(encrypted, Err(ObjectError::ContentChanged));
        written
    }

    // an encryption returns the encrypted length and writes that many bytes
    #[test]
    fn encrypted_length() {
        let key = test_key();
        let plaintext = payload();
        let mut object = Vec::new();

        let encrypted = encrypt_payload(
            &key,
            0,
            &METADATA,
            plaintext.as_slice(),
            plaintext_length(),
            &mut object,
        );

        assert_eq!(encrypted, Ok(EncryptedLength(object.len() as u64)));
        assert_eq!(object.len(), HEADER_BYTES + PLAINTEXT_BYTES + TAG_BYTES);
    }

    // the default call uses 256 KiB segments and a small one uses its own
    #[test]
    fn segment_sizes() {
        let key = test_key();
        let plaintext = payload();
        let mut large = Vec::new();
        encrypt_payload(
            &key,
            0,
            &METADATA,
            plaintext.as_slice(),
            plaintext_length(),
            &mut large,
        )
        .expect("encrypt");
        let small = encrypt_bytes(PLAINTEXT_BYTES).expect("encrypt");

        let large = ObjectHeader::unpack(&large).expect("header");
        let small = ObjectHeader::unpack(&small).expect("header");

        assert_eq!(large.segment_bytes, DEFAULT_SEGMENT_BYTES);
        assert_eq!(small.segment_bytes, SEGMENT_BYTES);
        assert_eq!(small.plaintext_length, plaintext_length());
        assert_eq!(small.content_key_hash, key.get_hash());
    }

    // a reader with more or fewer bytes than the given length is refused
    #[test]
    fn reader_length() {
        let longer = encrypt_bytes(PLAINTEXT_BYTES - 1);
        let shorter = encrypt_bytes(PLAINTEXT_BYTES + 1);
        let exact = encrypt_bytes(PLAINTEXT_BYTES);

        assert_eq!(longer, Err(ObjectError::PayloadLength));
        assert_eq!(shorter, Err(ObjectError::PayloadLength));
        assert!(exact.is_ok());
    }

    // a failure on the first segment writes no byte, header included
    #[test]
    fn nothing_written() {
        let key = test_key();
        let plaintext = [3u8; 10];
        let mut object = Vec::new();

        let encrypted = encrypt_payload_with_segment_bytes(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            &plaintext[..],
            PlaintextLength(plaintext.len() as u64 + 1),
            &mut object,
        );

        assert_eq!(encrypted, Err(ObjectError::PayloadLength));
        assert!(object.is_empty());
    }

    // two random encryptions of the same bytes differ in header and segments
    #[test]
    fn fresh_encryptions() {
        let first = encrypt_bytes(PLAINTEXT_BYTES).expect("encrypt");
        let second = encrypt_bytes(PLAINTEXT_BYTES).expect("encrypt");
        let second_segment = HEADER_BYTES + ENCRYPTED_SEGMENT;
        let first_range = HEADER_BYTES..second_segment;

        assert_ne!(first[..HEADER_BYTES], second[..HEADER_BYTES]);
        assert_ne!(first[first_range.clone()], second[first_range]);
        assert_ne!(first[second_segment..], second[second_segment..]);
    }

    // an encryptor handed over runs to the same encrypted length it reports
    #[test]
    fn handed_encryptor() {
        let key = test_key();
        let encryptor = SegmentEncryptor::try_new(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length(),
        )
        .expect("encryptor");
        let expected = encryptor.encrypted_length();
        let mut object = Vec::new();

        let encrypted =
            encrypt_segments(encryptor, payload().as_slice(), &mut object);

        assert_eq!(encrypted, Ok(expected));
        assert_eq!(EncryptedLength(object.len() as u64), expected);
    }

    // the same input under its digest encrypts to identical bytes
    #[test]
    fn repeatable() {
        let mut first = Vec::new();

        let encrypted = encrypt_content(&payload(), &payload(), &mut first);

        assert_eq!(first, true_object());
        assert_eq!(encrypted, Ok(EncryptedLength(first.len() as u64)));
        assert_eq!(first.len(), HEADER_BYTES + PLAINTEXT_BYTES + 3 * TAG_BYTES);
    }

    // one changed byte, hashed and encrypted again, gives an unrelated object
    #[test]
    fn changed_content() {
        let mut changed = payload();
        changed[PLAINTEXT_BYTES - 1] ^= 0x01;
        let first = true_object();
        let mut second = Vec::new();
        let salt_at = FIXED_HEADER_BYTES - SALT_BYTES;
        let first_segment = HEADER_BYTES..HEADER_BYTES + ENCRYPTED_SEGMENT;

        encrypt_content(&changed, &changed, &mut second).expect("encrypt");

        assert_eq!(first[..salt_at], second[..salt_at]);
        assert_ne!(first[salt_at..HEADER_BYTES], second[salt_at..HEADER_BYTES]);
        assert_ne!(first[first_segment.clone()], second[first_segment]);
    }

    // a payload changed in its first segment writes nothing
    #[test]
    fn changed_first() {
        let written = encrypt_changed(0);

        assert!(written.is_empty());
    }

    // a payload changed in a middle segment writes the true object up to it
    #[test]
    fn changed_middle() {
        let written = encrypt_changed(1);

        assert_eq!(written.len(), HEADER_BYTES + ENCRYPTED_SEGMENT);
        assert_eq!(written, true_object()[..written.len()]);
    }

    // a payload changed in its last segment writes all but that segment
    #[test]
    fn changed_last() {
        let written = encrypt_changed(2);

        assert_eq!(written.len(), HEADER_BYTES + 2 * ENCRYPTED_SEGMENT);
        assert_eq!(written, true_object()[..written.len()]);
    }

    // no changed payload gets a segment encrypted that the true object lacks
    #[test]
    fn nothing_to_swap() {
        let object = true_object();

        for at in 0..PLAINTEXT_BYTES {
            let mut changed = payload();
            changed[at] ^= 0x80;
            let mut written = Vec::new();

            let encrypted = encrypt_content(&changed, &payload(), &mut written);

            assert_eq!(
                encrypted,
                Err(ObjectError::ContentChanged),
                "byte {at}"
            );
            assert!(object.starts_with(&written), "byte {at}");
            assert!(written.len() < object.len(), "byte {at}");
        }
    }

    // a payload that grew since the hash pass stops before its last segment
    #[test]
    fn grown_payload() {
        let plaintext = payload();
        let mut longer = plaintext.clone();
        longer.push(0);
        let mut written = Vec::new();

        let encrypted = encrypt_content(&longer, &plaintext, &mut written);

        assert_eq!(encrypted, Err(ObjectError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + 2 * ENCRYPTED_SEGMENT);
        assert_eq!(written, true_object()[..written.len()]);
    }

    // a payload that shrank since the hash pass stops where it runs dry
    #[test]
    fn shrunk_payload() {
        let plaintext = payload();
        let shorter = &plaintext[..SEGMENT + 1];
        let mut written = Vec::new();

        let encrypted = encrypt_content(shorter, &plaintext, &mut written);

        assert_eq!(encrypted, Err(ObjectError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + ENCRYPTED_SEGMENT);
        assert_eq!(written, true_object()[..written.len()]);
    }

    // a random salt over a longer reader also stops before its last segment
    #[test]
    fn grown_reader() {
        let key = test_key();
        let mut longer = payload();
        longer.push(0);
        let mut written = Vec::new();

        let encrypted = encrypt_payload_with_segment_bytes(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            longer.as_slice(),
            plaintext_length(),
            &mut written,
        );

        assert_eq!(encrypted, Err(ObjectError::PayloadLength));
        assert_eq!(written.len(), HEADER_BYTES + 2 * ENCRYPTED_SEGMENT);
    }
}
