//! Encrypts an object held in memory as a one-track private write stores it

use tape_core::types::ContentType;
use tape_digest::content_digest::hash_content;
use tape_digest::types::{PayloadLength, DEFAULT_BLOCK_BYTES};

use crate::encrypt::payload::encrypt_payload_with_digest;
use crate::errors::PrivacyError;
use crate::keys::read_key::ReadKey;
use crate::object::content_key::ContentKey;
use crate::object::errors::ObjectError;
use crate::object::header::get_encrypted_length;
use crate::object::metadata::to_metadata;
use crate::object::types::PlaintextLength;
use crate::segment::types::DEFAULT_SEGMENT_BYTES;

/// The encrypted name and the encrypted bytes of one object
pub struct EncryptedObject {
    /// A tape stores the object under this encrypted name
    pub name: String,
    /// A tape stores these encrypted bytes for the object
    pub data: Vec<u8>,
}

/// Encrypt an object held in memory under its plain name
///
/// The name is encrypted and the bytes are encrypted under the content key
/// of the name, as a one-track private write encrypts them. The salt comes
/// from the content, so the same bytes under the same name and content type
/// give the same stored name and the same stored bytes every time.
///
/// A name outside the key's path fails with `PrivacyError::OutsidePath`. The
/// whole payload is hashed and encrypted on the calling thread.
pub fn encrypt_object<Data>(
    key: &ReadKey,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<EncryptedObject, PrivacyError>
where
    Data: AsRef<[u8]>,
{
    let (content_key, encryption_index) = key.write_content_key(name)?;
    let name = key.encrypt_name(name)?;
    let data = encrypt_whole(
        &content_key,
        encryption_index,
        content_type,
        data.as_ref(),
    )?;

    Ok(EncryptedObject { name, data })
}

/// Encrypt a whole payload under a salt made from its content
///
/// The same bytes under the same key, encryption index, and content type
/// encrypt to the same bytes every time.
pub fn encrypt_whole(
    key: &ContentKey,
    encryption_index: u16,
    content_type: ContentType,
    data: &[u8],
) -> Result<Vec<u8>, PrivacyError> {
    let length = PlaintextLength(data.len() as u64);
    let encrypted_length = get_encrypted_length(length, DEFAULT_SEGMENT_BYTES)?;
    let payload_length = PayloadLength(length.0);
    let digest = hash_content(data, DEFAULT_BLOCK_BYTES, payload_length)
        .map_err(ObjectError::from_digest)?;
    let metadata = to_metadata(content_type);

    let mut encrypted = Vec::with_capacity(encrypted_length.0 as usize);
    encrypt_payload_with_digest(
        key,
        encryption_index,
        &metadata,
        data,
        digest,
        &mut encrypted,
    )?;

    Ok(encrypted)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_crypto::address::Address;
    use tape_crypto::{SignatureScheme, SigningKey};

    use crate::decrypt::payload::decrypt_payload;
    use crate::keys::encryption_key::{EncryptionKey, ENCRYPTION_KEY_BYTES};
    use crate::object::content_key::CONTENT_KEY_BYTES;
    use crate::object::header::{is_encrypted_object, ObjectHeader};
    use crate::object::metadata::to_content_type;
    use crate::object::types::EncryptedLength;
    use crate::share::keyring::{build_keyring, decrypt_keyring_as_reader};

    const FOLDER: &[u8] = b"notes";
    const NAME: &[u8] = b"notes/a.txt";
    const OUTSIDE: &[u8] = b"photos/a.jpg";
    const NOTE: &[u8] = b"a short note";
    const TAPE_NUMBER: u64 = 7;
    const TAPE_REWIND_COUNT: u64 = 0;

    fn content_key() -> ContentKey {
        ContentKey::new([0x11; CONTENT_KEY_BYTES])
    }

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
        let header =
            crate::share::keyring::KeyringHeader::unpack(&keyring).expect("hdr");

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

    // encrypt `NOTE` as text under a plain name
    fn encrypt(key: &ReadKey, name: &[u8]) -> EncryptedObject {
        encrypt_object(key, name, ContentType::TextPlain, NOTE)
            .expect("encrypt the object")
    }

    // the same object encrypts to the same stored name and stored bytes
    // every time
    #[test]
    fn repeatable() {
        let key = read_key();

        let first = encrypt(&key, NAME);
        let second = encrypt(&key, NAME);

        assert_eq!(first.name, second.name);
        assert_eq!(first.data, second.data);
        assert_ne!(first.name.as_bytes(), NAME);
        assert!(is_encrypted_object(&first.data));
    }

    // other bytes, another name or another content type encrypt to other
    // stored bytes
    #[test]
    fn follows_input() {
        let key = read_key();
        let text = ContentType::TextPlain;
        let markdown = ContentType::TextMarkdown;
        let first = encrypt(&key, NAME);

        let renamed = encrypt(&key, b"notes/b.txt");
        let changed = encrypt_object(&key, NAME, text, b"a longer note")
            .expect("encrypt other bytes");
        let retyped = encrypt_object(&key, NAME, markdown, NOTE)
            .expect("encrypt another type");

        assert_ne!(first.name, renamed.name);
        assert_ne!(first.data, renamed.data);
        assert_eq!(first.name, changed.name);
        assert_ne!(first.data, changed.data);
        assert_eq!(first.name, retyped.name);
        assert_ne!(first.data, retyped.data);
    }

    // an object with no name keeps an empty stored name
    #[test]
    fn no_name() {
        let key = read_key();

        let encrypted = encrypt(&key, b"");

        assert!(encrypted.name.is_empty());
        assert!(is_encrypted_object(&encrypted.data));
    }

    // the key of a folder encrypts a name under it as the tape's key does,
    // and refuses one outside it
    #[test]
    fn folder_key() {
        let owner = read_key();
        let folder = share_folder(&owner, FOLDER);
        let expected = encrypt(&owner, NAME);

        let encrypted = encrypt(&folder, NAME);
        let refused =
            encrypt_object(&folder, OUTSIDE, ContentType::TextPlain, NOTE);

        assert_eq!(encrypted.name, expected.name);
        assert_eq!(encrypted.data, expected.data);
        assert!(matches!(refused, Err(PrivacyError::OutsidePath)));
    }

    // the same bytes encrypt to the same object, and the object decrypts to
    // them with their content type
    #[test]
    fn whole_payload() {
        let key = content_key();
        let first = encrypt_whole(&key, 3, ContentType::TextPlain, NOTE)
            .expect("first pass");
        let second = encrypt_whole(&key, 3, ContentType::TextPlain, NOTE)
            .expect("second pass");
        let mut plain = Vec::new();

        let header = ObjectHeader::unpack(&first).expect("header");
        let metadata = decrypt_payload(
            &key,
            first.as_slice(),
            EncryptedLength(first.len() as u64),
            &mut plain,
        )
        .expect("decrypt");

        assert_eq!(header.encryption_index, 3);
        assert_eq!(first, second);
        assert_eq!(plain, NOTE);
        assert_eq!(to_content_type(metadata), ContentType::TextPlain);
        assert!(is_encrypted_object(&first));
    }
}
