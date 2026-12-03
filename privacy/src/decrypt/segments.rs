//! Decrypts the segments of one object, in any order

use core::ops::Range;

use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::header::{ObjectHeader, FIXED_HEADER_BYTES};
use crate::object::metadata::{Metadata, ENCRYPTED_METADATA_BYTES};
use crate::object::types::{EncryptedLength, EncryptedOffset};
use crate::object::TAG_BYTES;
use crate::segment::cipher::SegmentCipher;
use crate::segment::types::SegmentIndex;

/// Decrypts any segment of one object, for whole reads and ranged reads
pub struct SegmentDecryptor {
    cipher: SegmentCipher,
    header: ObjectHeader,
    metadata: Metadata,
}

impl SegmentDecryptor {
    /// Start decrypting an object from its first bytes and its encrypted length
    ///
    /// `header` holds at least the first `HEADER_BYTES` of the object.
    /// `encrypted_length` is the length the storage layer holds for the
    /// object. A caller must never take it from the header, since the header
    /// of a cut or padded object still agrees with itself. A key whose hash
    /// differs from the header's gives `WrongKey`.
    pub fn try_new(
        key: &ContentKey,
        header: &[u8],
        encrypted_length: EncryptedLength,
    ) -> Result<Self, ObjectError> {
        let fixed = ObjectHeader::unpack(header)?;
        Self::from_fixed(key, fixed, header, encrypted_length)
    }

    /// Parse the 88-byte fixed header first, resolve the object encryption key
    /// (`ContentKey`) for `header.encryption_index`, and verify the key hash,
    /// length, and metadata.
    pub fn try_new_with_resolver<F, E>(
        resolve_key: F,
        header: &[u8],
        encrypted_length: EncryptedLength,
    ) -> Result<Self, E>
    where
        F: FnOnce(u16) -> Result<ContentKey, E>,
        E: From<ObjectError>,
    {
        let fixed = ObjectHeader::unpack(header)?;
        let key = resolve_key(fixed.encryption_index)?;

        Self::from_fixed(&key, fixed, header, encrypted_length).map_err(E::from)
    }

    fn from_fixed(
        key: &ContentKey,
        fixed: ObjectHeader,
        header: &[u8],
        encrypted_length: EncryptedLength,
    ) -> Result<Self, ObjectError> {
        if fixed.content_key_hash != key.get_hash() {
            return Err(ObjectError::WrongKey);
        }

        let expected = fixed.encrypted_length()?;
        if encrypted_length != expected {
            return Err(ObjectError::LengthMismatch {
                expected,
                actual: encrypted_length,
            });
        }

        let cipher = SegmentCipher::try_new(key, &fixed)?;
        let encrypted = split_encrypted_metadata(header)?;
        let metadata = cipher.decrypt_metadata(encrypted)?;

        Ok(Self {
            cipher,
            header: fixed,
            metadata,
        })
    }

    /// The fixed header of the object being decrypted
    pub fn header(&self) -> &ObjectHeader {
        &self.header
    }

    /// The caller's bytes from the object's encrypted metadata
    pub fn metadata(&self) -> Metadata {
        self.metadata
    }

    /// The byte range of one encrypted segment in the object, tag included
    pub fn encrypted_range(
        &self,
        index: SegmentIndex,
    ) -> Result<Range<EncryptedOffset>, ObjectError> {
        self.header.encrypted_range(index)
    }

    /// Decrypt one encrypted segment in place and drop its tag
    ///
    /// A failed decryption leaves the encrypted bytes in `segment` untouched.
    pub fn decrypt_segment(
        &self,
        index: SegmentIndex,
        segment: &mut Vec<u8>,
    ) -> Result<(), ObjectError> {
        let (body, tag) = segment
            .split_last_chunk_mut::<TAG_BYTES>()
            .ok_or(ObjectError::SegmentLength { index })?;
        let tag = *tag;
        let plaintext_bytes = body.len();
        self.decrypt_in_place(index, body, &tag)?;
        segment.truncate(plaintext_bytes);

        Ok(())
    }

    /// Decrypt one segment's ciphertext in place against its tag
    ///
    /// A failed decryption leaves the ciphertext in `body` untouched.
    pub fn decrypt_in_place(
        &self,
        index: SegmentIndex,
        body: &mut [u8],
        tag: &[u8; TAG_BYTES],
    ) -> Result<(), ObjectError> {
        let encrypted = self.header.encrypted_range(index)?;
        let actual = (body.len() + TAG_BYTES) as u64;
        if actual != encrypted.end.0 - encrypted.start.0 {
            return Err(ObjectError::SegmentLength { index });
        }

        self.cipher.decrypt_segment(index, body, tag)
    }
}

/// Decrypt the metadata from the first `HEADER_BYTES` of an object
///
/// This needs no payload byte. A key whose hash differs from the header's
/// gives `WrongKey`.
pub fn decrypt_metadata(
    key: &ContentKey,
    header: &[u8],
) -> Result<Metadata, ObjectError> {
    let fixed = ObjectHeader::unpack(header)?;
    decrypt_metadata_from_fixed(key, fixed, header)
}

/// Parse the 88-byte fixed header first, resolve the object encryption key
/// (`ContentKey`) for `header.encryption_index`, and decrypt the metadata.
pub fn decrypt_metadata_with_resolver<F, E>(
    resolve_key: F,
    header: &[u8],
) -> Result<Metadata, E>
where
    F: FnOnce(u16) -> Result<ContentKey, E>,
    E: From<ObjectError>,
{
    let fixed = ObjectHeader::unpack(header)?;
    let key = resolve_key(fixed.encryption_index)?;

    decrypt_metadata_from_fixed(&key, fixed, header).map_err(E::from)
}

fn decrypt_metadata_from_fixed(
    key: &ContentKey,
    fixed: ObjectHeader,
    header: &[u8],
) -> Result<Metadata, ObjectError> {
    if fixed.content_key_hash != key.get_hash() {
        return Err(ObjectError::WrongKey);
    }

    let cipher = SegmentCipher::try_new(key, &fixed)?;
    let encrypted = split_encrypted_metadata(header)?;

    cipher.decrypt_metadata(encrypted)
}

/// Take the encrypted metadata from the bytes that follow the fixed header
fn split_encrypted_metadata(
    header: &[u8],
) -> Result<&[u8; ENCRYPTED_METADATA_BYTES], ObjectError> {
    let rest = header
        .get(FIXED_HEADER_BYTES..)
        .ok_or(ObjectError::ShortHeader)?;

    rest.first_chunk::<ENCRYPTED_METADATA_BYTES>()
        .ok_or(ObjectError::ShortHeader)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::encrypt::segments::SegmentEncryptor;
    use crate::object::content_key::CONTENT_KEY_BYTES;
    use crate::object::header::HEADER_BYTES;
    use crate::object::salt::{Salt, SALT_BYTES};
    use crate::object::types::PlaintextLength;
    use crate::segment::types::SegmentSize;

    const SEGMENT_BYTES: SegmentSize = SegmentSize(64);
    const SEGMENT: usize = SEGMENT_BYTES.0 as usize;
    const ENCRYPTED_SEGMENT: usize = SEGMENT + TAG_BYTES;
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

    fn encrypt_all(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let encryptor = SegmentEncryptor::try_new(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
        )
        .expect("encryptor");

        run_encryptor(encryptor, plaintext)
    }

    fn encrypt_salted(plaintext: &[u8]) -> Vec<u8> {
        let key = test_key();
        let plaintext_length = PlaintextLength(plaintext.len() as u64);
        let encryptor = SegmentEncryptor::try_with_salt(
            &key,
            0,
            &METADATA,
            SEGMENT_BYTES,
            plaintext_length,
            SALT,
        )
        .expect("encryptor");

        run_encryptor(encryptor, plaintext)
    }

    fn run_encryptor(
        mut encryptor: SegmentEncryptor,
        plaintext: &[u8],
    ) -> Vec<u8> {
        let mut object = encryptor.header_bytes().to_vec();
        let mut rest = plaintext;
        while !encryptor.is_finished() {
            let next = encryptor.next_plaintext_length().0 as usize;
            let (plain, tail) = rest.split_at(next);
            rest = tail;
            let mut segment = plain.to_vec();
            encryptor.encrypt_next(&mut segment).expect("encrypt");
            object.extend_from_slice(&segment);
        }

        object
    }

    fn decrypt_all(object: &[u8]) -> Vec<u8> {
        let decryptor = decryptor(object);
        let mut decrypted = Vec::new();
        for index in 0..decryptor.header().segment_count().0 {
            let mut segment = encrypted_segment(&decryptor, object, index);
            decryptor
                .decrypt_segment(SegmentIndex(index), &mut segment)
                .expect("decrypt");
            decrypted.extend_from_slice(&segment);
        }

        decrypted
    }

    fn encrypted_length(object: &[u8]) -> EncryptedLength {
        EncryptedLength(object.len() as u64)
    }

    fn try_decrypt(key: &ContentKey, object: &[u8]) -> Option<ObjectError> {
        SegmentDecryptor::try_new(key, object, encrypted_length(object)).err()
    }

    fn decryptor(object: &[u8]) -> SegmentDecryptor {
        let key = test_key();

        SegmentDecryptor::try_new(&key, object, encrypted_length(object))
            .expect("decryptor")
    }

    fn encrypted_segment(
        decryptor: &SegmentDecryptor,
        object: &[u8],
        index: u64,
    ) -> Vec<u8> {
        let range = decryptor
            .encrypted_range(SegmentIndex(index))
            .expect("range");

        object[range.start.0 as usize..range.end.0 as usize].to_vec()
    }

    fn rewrite_header(object: &mut [u8], header: &ObjectHeader) {
        object[..FIXED_HEADER_BYTES].copy_from_slice(&header.pack());
    }

    // segments encrypted one at a time decrypt one at a time to the same bytes
    #[test]
    fn round_trip() {
        let plaintext = payload(3 * SEGMENT + 8);
        let object = encrypt_all(&plaintext);
        let decryptor = decryptor(&object);

        let decrypted = decrypt_all(&object);

        assert_eq!(decrypted, plaintext);
        assert_eq!(decryptor.metadata(), METADATA);
        assert_eq!(
            decryptor.header().encrypted_length(),
            Ok(encrypted_length(&object))
        );
    }

    // two objects under one salt that differ in one segment both still decrypt
    #[test]
    fn shared_salt() {
        let first_plain = payload(3 * SEGMENT);
        let mut second_plain = first_plain.clone();
        second_plain[SEGMENT] ^= 0x01;
        let changed_start = HEADER_BYTES + ENCRYPTED_SEGMENT;
        let changed_end = changed_start + ENCRYPTED_SEGMENT;

        let first = encrypt_salted(&first_plain);
        let second = encrypt_salted(&second_plain);

        assert_eq!(decrypt_all(&first), first_plain);
        assert_eq!(decrypt_all(&second), second_plain);
        assert_eq!(first[..changed_start], second[..changed_start]);
        assert_eq!(first[changed_end..], second[changed_end..]);
        assert_ne!(
            first[changed_start..changed_end],
            second[changed_start..changed_end]
        );
    }

    // segments decrypt in any order
    #[test]
    fn any_order() {
        let plaintext = payload(3 * SEGMENT);
        let object = encrypt_all(&plaintext);
        let decryptor = decryptor(&object);

        let mut last = encrypted_segment(&decryptor, &object, 2);
        let mut first = encrypted_segment(&decryptor, &object, 0);
        decryptor
            .decrypt_segment(SegmentIndex(2), &mut last)
            .expect("decrypt");
        decryptor
            .decrypt_segment(SegmentIndex(0), &mut first)
            .expect("decrypt");

        assert_eq!(last, plaintext[2 * SEGMENT..]);
        assert_eq!(first, plaintext[..SEGMENT]);
    }

    // the metadata decrypts from the header alone, with no payload byte
    #[test]
    fn metadata_alone() {
        let object = encrypt_all(&payload(300));

        let metadata = decrypt_metadata(&test_key(), &object[..HEADER_BYTES]);

        assert_eq!(metadata, Ok(METADATA));
    }

    // any changed metadata byte or tag byte fails authentication
    #[test]
    fn altered_metadata() {
        let object = encrypt_all(&payload(10));

        for at in FIXED_HEADER_BYTES..HEADER_BYTES {
            let mut altered = object.clone();
            altered[at] ^= 0x01;

            let metadata = decrypt_metadata(&test_key(), &altered);
            let decrypted = try_decrypt(&test_key(), &altered);

            let refused = ObjectError::MetadataAuthentication;
            assert_eq!(metadata, Err(refused.clone()), "byte {at}");
            assert_eq!(decrypted, Some(refused), "byte {at}");
        }
    }

    // a changed salt byte fails the decryption at the metadata tag
    #[test]
    fn altered_salt() {
        let object = encrypt_all(&payload(SEGMENT));
        let mut altered = object.clone();
        altered[FIXED_HEADER_BYTES - 1] ^= 0x01;

        let decrypted = try_decrypt(&test_key(), &altered);

        assert_eq!(decrypted, Some(ObjectError::MetadataAuthentication));
    }

    // a lowered plaintext length with the tail cut off fails the metadata tag
    #[test]
    fn shortened_payload() {
        let mut object = encrypt_all(&payload(2 * SEGMENT));
        let mut header = *decryptor(&object).header();
        header.plaintext_length = PlaintextLength(SEGMENT as u64);
        rewrite_header(&mut object, &header);
        object.truncate(object.len() - ENCRYPTED_SEGMENT);

        let decrypted = try_decrypt(&test_key(), &object);

        assert_eq!(header.encrypted_length(), Ok(encrypted_length(&object)));
        assert_eq!(decrypted, Some(ObjectError::MetadataAuthentication));
    }

    // another segment size at the same encrypted length fails the metadata tag
    #[test]
    fn resized_segments() {
        let mut object = encrypt_all(&payload(2 * SEGMENT + 22));
        let mut header = *decryptor(&object).header();
        header.segment_bytes = SegmentSize(SEGMENT_BYTES.0 + 1);
        rewrite_header(&mut object, &header);

        let decrypted = try_decrypt(&test_key(), &object);

        assert_eq!(header.encrypted_length(), Ok(encrypted_length(&object)));
        assert_eq!(decrypted, Some(ObjectError::MetadataAuthentication));
    }

    // metadata moved in from another encryption under the same key is refused
    #[test]
    fn swapped_metadata() {
        let first = encrypt_all(&payload(10));
        let second = encrypt_all(&payload(10));
        let mut swapped = first.clone();
        swapped[FIXED_HEADER_BYTES..HEADER_BYTES]
            .copy_from_slice(&second[FIXED_HEADER_BYTES..HEADER_BYTES]);

        let metadata = decrypt_metadata(&test_key(), &swapped);

        assert_eq!(metadata, Err(ObjectError::MetadataAuthentication));
    }

    // another key gives the wrong-key error from every way in
    #[test]
    fn wrong_key() {
        let object = encrypt_all(&payload(100));

        let decrypted = try_decrypt(&other_key(), &object);
        let metadata = decrypt_metadata(&other_key(), &object);

        assert_eq!(decrypted, Some(ObjectError::WrongKey));
        assert_eq!(metadata, Err(ObjectError::WrongKey));
    }

    // an encrypted length the header disagrees with is refused
    #[test]
    fn wrong_length() {
        let object = encrypt_all(&payload(100));
        let expected = encrypted_length(&object);
        let actual = EncryptedLength(expected.0 - 1);

        let decryptor = SegmentDecryptor::try_new(&test_key(), &object, actual);

        let refused = ObjectError::LengthMismatch { expected, actual };
        assert_eq!(decryptor.err(), Some(refused));
    }

    // a header cut inside the encrypted metadata is refused as short
    #[test]
    fn short_header() {
        let object = encrypt_all(&payload(10));
        let cut = &object[..HEADER_BYTES - 1];
        let encrypted_length = encrypted_length(&object);

        let decryptor =
            SegmentDecryptor::try_new(&test_key(), cut, encrypted_length);
        let metadata = decrypt_metadata(&test_key(), cut);

        assert_eq!(decryptor.err(), Some(ObjectError::ShortHeader));
        assert_eq!(metadata, Err(ObjectError::ShortHeader));
    }

    // a segment decrypted under another index fails authentication
    #[test]
    fn moved_segment() {
        let object = encrypt_all(&payload(2 * SEGMENT));
        let decryptor = decryptor(&object);
        let index = SegmentIndex(1);
        let mut first = encrypted_segment(&decryptor, &object, 0);

        let decrypted = decryptor.decrypt_segment(index, &mut first);

        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
    }

    // a segment from another encryption of the same bytes fails authentication
    #[test]
    fn foreign_segment() {
        let first = encrypt_all(&payload(2 * SEGMENT));
        let second = encrypt_all(&payload(2 * SEGMENT));
        let decryptor = decryptor(&first);
        let index = SegmentIndex(0);
        let mut foreign = encrypted_segment(&decryptor, &second, 0);

        let decrypted = decryptor.decrypt_segment(index, &mut foreign);

        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
    }

    // a decryptor refuses a cut segment and an index past the end
    #[test]
    fn bounds() {
        let object = encrypt_all(&payload(2 * SEGMENT));
        let decryptor = decryptor(&object);
        let index = SegmentIndex(0);
        let past = SegmentIndex(2);
        let first = encrypted_segment(&decryptor, &object, 0);

        let cut = decryptor.decrypt_segment(index, &mut first[..20].to_vec());
        let stub = decryptor.decrypt_segment(index, &mut first[..5].to_vec());
        let past_range = decryptor.encrypted_range(past);
        let past_decrypt = decryptor.decrypt_segment(past, &mut first.clone());

        let out_of_bounds = ObjectError::SegmentOutOfBounds { index: past };
        assert_eq!(cut, Err(ObjectError::SegmentLength { index }));
        assert_eq!(stub, Err(ObjectError::SegmentLength { index }));
        assert_eq!(past_range, Err(out_of_bounds.clone()));
        assert_eq!(past_decrypt, Err(out_of_bounds));
    }

    // a failed decryption keeps the encrypted bytes and writes no plaintext
    #[test]
    fn failed_decryption() {
        let plaintext = payload(SEGMENT);
        let object = encrypt_all(&plaintext);
        let decryptor = decryptor(&object);
        let index = SegmentIndex(0);
        let mut segment = encrypted_segment(&decryptor, &object, 0);
        segment[0] ^= 0x01;
        let encrypted = segment.clone();

        let decrypted = decryptor.decrypt_segment(index, &mut segment);

        let refused = ObjectError::SegmentAuthentication { index };
        assert_eq!(decrypted, Err(refused));
        assert_eq!(segment, encrypted);
        assert_ne!(segment[1..SEGMENT], plaintext[1..]);
    }

    // an empty payload encrypts one segment that holds only its tag
    #[test]
    fn empty_payload() {
        let object = encrypt_all(b"");
        let decryptor = decryptor(&object);
        let mut segment = encrypted_segment(&decryptor, &object, 0);

        decryptor
            .decrypt_segment(SegmentIndex(0), &mut segment)
            .expect("decrypt");

        assert_eq!(object.len(), HEADER_BYTES + TAG_BYTES);
        assert!(segment.is_empty());
    }
}
