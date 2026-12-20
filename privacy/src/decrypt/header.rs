//! Checks the head of a private object and gives its plain size and type

use core::ops::Range;

use tape_core::types::StorageUnits;

use crate::decrypt::range::EncryptedRange;
use crate::decrypt::segments::SegmentDecryptor;
use crate::errors::PrivacyError;
use crate::keys::read_key::ReadKey;
use crate::object::metadata::to_content_type;
use crate::object::types::{EncryptedLength, PlainObjectMeta, PlaintextOffset};

/// The checked head of a private object
///
/// It serves a caller that fetches the stored bytes itself. The head is
/// checked once, when the header is made. A caller that wants plaintext
/// turns the header into an `EncryptedRange`.
pub struct EncryptedHeader(SegmentDecryptor);

impl EncryptedHeader {
    /// Check the head of the private object stored under a plain name
    ///
    /// `head` holds at least the first `HEADER_BYTES` bytes of the stored
    /// object, and `stored_size` is the size the tape holds for it. The
    /// head must carry the marker and the version of an encrypted object,
    /// the hash of the content key of `name`, and a length that gives
    /// `stored_size`. Any other head fails with the `ObjectError` of its
    /// first failed check: `ShortHeader`, `BadMarker`, `BadVersion`,
    /// `WrongKey` for another key or another name, `LengthMismatch`, or
    /// `MetadataAuthentication` for a head changed since it was encrypted.
    ///
    /// A name outside the key's path fails with `PrivacyError::OutsidePath`.
    pub fn try_new(
        key: &ReadKey,
        name: &[u8],
        head: &[u8],
        stored_size: StorageUnits,
    ) -> Result<Self, PrivacyError> {
        let encrypted_length = EncryptedLength(stored_size.to_bytes());
        let decryptor = SegmentDecryptor::try_new_with_resolver(
            |index| key.content_key_for(name, index),
            head,
            encrypted_length,
        )?;

        Ok(Self(decryptor))
    }

    /// The encryption index recorded in the object's fixed header
    pub fn encryption_index(&self) -> u16 {
        self.0.header().encryption_index
    }

    /// The plain size of the object and the content type in its head
    pub fn meta(&self) -> PlainObjectMeta {
        let length = self.0.header().plaintext_length;

        PlainObjectMeta {
            size: StorageUnits::from_bytes(length.0),
            content_type: to_content_type(self.0.metadata()),
        }
    }

    /// Start decrypting a plaintext byte range of the object
    ///
    /// A range that runs past the plain size, or whose ends are swapped,
    /// fails with `ObjectError::RangeOutOfBounds`.
    pub fn into_range(
        self,
        range: Range<PlaintextOffset>,
    ) -> Result<EncryptedRange, PrivacyError> {
        EncryptedRange::try_new(self.0, range)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_core::types::ContentType;
    use tape_crypto::address::Address;
    use tape_crypto::{SignatureScheme, SigningKey};

    use crate::encrypt::object::encrypt_object;
    use crate::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use crate::object::errors::ObjectError;
    use crate::object::header::{
        get_encrypted_size, FIXED_HEADER_BYTES, HEADER_BYTES, MARKER,
    };
    use crate::segment::types::DEFAULT_SEGMENT_BYTES;
    use crate::share::keyring::{
        build_keyring, decrypt_keyring_as_reader, KeyringHeader,
    };

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const OTHER_NAME: &[u8] = b"notes/b.txt";
    const OUTSIDE: &[u8] = b"photos/a.jpg";
    const NOTE: &[u8] = b"a short note";
    const TAPE_NUMBER: u64 = 7;
    const TAPE_REWIND_COUNT: u64 = 0;

    // the version byte follows the marker
    const VERSION_AT: usize = MARKER.len();

    fn encryption_key() -> EncryptionKey {
        EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES])
    }

    // the read key of a tape of its own, so two calls give unrelated keys
    fn read_key() -> ReadKey {
        ReadKey::from_encryption_key(
            &encryption_key(),
            Address::new_unique(),
            TAPE_NUMBER,
            TAPE_REWIND_COUNT,
            0,
        )
        .expect("tape read key")
    }

    // the read key a share of a folder gives its reader
    fn share_folder(owner: &ReadKey, folder: &[u8]) -> ReadKey {
        let operator = SigningKey::from_seed(SignatureScheme::Ed25519, [9; 32]).expect("operator");
        let reader = SigningKey::from_seed(SignatureScheme::Ed25519, [7; 32]).expect("reader");
        let keyring = build_keyring(
            &operator,
            &encryption_key(),
            owner.tape(),
            owner.tape_number(),
            owner.tape_rewind_count(),
            owner.encryption_index(),
            folder,
            true,
            &[crate::share::keyring::ReaderEncryptionKey::from_signing_key(&reader)],
        )
        .expect("build keyring");
        let header = KeyringHeader::unpack(&keyring).expect("header");

        decrypt_keyring_as_reader(
            &keyring,
            &reader,
            owner.tape(),
            owner.tape_number(),
            owner.tape_rewind_count(),
            owner.encryption_index(),
            header.scope_hash,
            operator.address(),
            Address::default(),
        )
        .expect("decrypt keyring")
    }

    // encrypt a payload as markdown under `NAME`, as a private write of it
    // does
    fn encrypt(key: &ReadKey, payload: &[u8]) -> Vec<u8> {
        encrypt_object(key, NAME, ContentType::TextMarkdown, payload)
            .expect("encrypt the object")
            .data
    }

    fn stored_size(encrypted: &[u8]) -> StorageUnits {
        StorageUnits::from_bytes(encrypted.len() as u64)
    }

    // check the head of an encrypted object as the object stored under a name
    fn get_header(
        key: &ReadKey,
        name: &[u8],
        encrypted: &[u8],
    ) -> Result<EncryptedHeader, PrivacyError> {
        let head = &encrypted[..HEADER_BYTES];

        EncryptedHeader::try_new(key, name, head, stored_size(encrypted))
    }

    fn whole(size: StorageUnits) -> Range<PlaintextOffset> {
        PlaintextOffset(0)..PlaintextOffset(size.to_bytes())
    }

    // decrypt a whole encrypted object from its head and the stored bytes
    // after it
    fn decrypt_whole(key: &ReadKey, encrypted: &[u8]) -> Vec<u8> {
        let header = get_header(key, NAME, encrypted).expect("check the head");
        let size = header.meta().size;
        let mut range = header.into_range(whole(size)).expect("start range");
        let stored = range.byte_range();
        let (start, end) = (stored.start.0 as usize, stored.end.0 as usize);
        let fetched = &encrypted[start..end];

        let plain = range.decrypt_next(fetched).expect("decrypt stored bytes");
        range.finish().expect("finish");

        plain
    }

    // the head gives the plain size and the encrypted content type, with no
    // payload byte
    #[test]
    fn head_alone() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);
        let plain_size = StorageUnits::from_bytes(NOTE.len() as u64);
        let encrypted_size =
            get_encrypted_size(plain_size).expect("encrypted size");

        let header = get_header(&key, NAME, &encrypted).expect("check head");

        assert_eq!(header.meta().size, plain_size);
        assert_eq!(header.meta().content_type, ContentType::TextMarkdown);
        assert_eq!(encrypted_size, stored_size(&encrypted));
    }

    // an encrypted object decrypts to its bytes: small, across segments and
    // empty
    #[test]
    fn decrypts_object() {
        let key = read_key();
        let long = vec![0x5Au8; 2 * DEFAULT_SEGMENT_BYTES.0 as usize + 9];

        for payload in [NOTE, long.as_slice(), b"".as_slice()] {
            let encrypted = encrypt(&key, payload);

            assert_eq!(decrypt_whole(&key, &encrypted), payload);
        }
    }

    // a head longer than the header is taken by its first bytes
    #[test]
    fn long_head() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);
        let size = stored_size(&encrypted);

        let header = EncryptedHeader::try_new(&key, NAME, &encrypted, size);

        assert!(header.is_ok());
    }

    // the key of another tape is refused as the wrong key
    #[test]
    fn wrong_key() {
        let encrypted = encrypt(&read_key(), NOTE);

        let refused = get_header(&read_key(), NAME, &encrypted);

        assert!(matches!(
            refused,
            Err(PrivacyError::Object(ObjectError::WrongKey))
        ));
    }

    // another name gives another content key, so its head is refused as the
    // wrong key
    #[test]
    fn wrong_name() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);

        let refused = get_header(&key, OTHER_NAME, &encrypted);

        assert!(matches!(
            refused,
            Err(PrivacyError::Object(ObjectError::WrongKey))
        ));
    }

    // the key of a folder decrypts an object under it and refuses a name
    // outside it
    #[test]
    fn folder_key() {
        let owner = read_key();
        let folder = share_folder(&owner, FOLDER);
        let encrypted = encrypt(&owner, NOTE);

        let inside = get_header(&folder, NAME, &encrypted);
        let outside = get_header(&folder, OUTSIDE, &encrypted);

        assert!(inside.is_ok());
        assert!(matches!(outside, Err(PrivacyError::OutsidePath)));
    }

    // plain bytes are refused by the marker, and another version by its
    // number
    #[test]
    fn foreign_head() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);
        let plain = vec![0x42u8; encrypted.len()];
        let mut newer = encrypted.clone();
        newer[VERSION_AT] += 1;

        let unmarked = get_header(&key, NAME, &plain);
        let unversioned = get_header(&key, NAME, &newer);

        assert!(matches!(
            unmarked,
            Err(PrivacyError::Object(ObjectError::BadMarker))
        ));
        assert!(matches!(
            unversioned,
            Err(PrivacyError::Object(ObjectError::BadVersion { .. }))
        ));
    }

    // a stored size the head disagrees with is refused, one byte over and
    // one byte under
    #[test]
    fn wrong_size() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);
        let head = &encrypted[..HEADER_BYTES];
        let size = encrypted.len() as u64;

        for stored in [size - 1, size + 1] {
            let stored = StorageUnits::from_bytes(stored);

            let refused = EncryptedHeader::try_new(&key, NAME, head, stored);

            assert!(matches!(
                refused,
                Err(PrivacyError::Object(ObjectError::LengthMismatch { .. }))
            ));
        }
    }

    // a head cut short is refused
    #[test]
    fn short_head() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);
        let cut = &encrypted[..HEADER_BYTES - 1];
        let size = stored_size(&encrypted);

        let refused = EncryptedHeader::try_new(&key, NAME, cut, size);

        assert!(matches!(
            refused,
            Err(PrivacyError::Object(ObjectError::ShortHeader))
        ));
    }

    // a changed byte of the salt or of the encrypted content type fails the
    // head's own check
    #[test]
    fn changed_head() {
        let key = read_key();
        let encrypted = encrypt(&key, NOTE);

        for at in [FIXED_HEADER_BYTES - 1, FIXED_HEADER_BYTES] {
            let mut changed = encrypted.clone();
            changed[at] ^= 0x01;

            let refused = get_header(&key, NAME, &changed);

            assert!(matches!(
                refused,
                Err(PrivacyError::Object(ObjectError::MetadataAuthentication))
            ));
        }
    }
}
