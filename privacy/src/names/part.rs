//! The encryption of one name part under its folder's names key

use aes_siv::siv::Aes256Siv;
use aes_siv::KeyInit;
use base64::{decode_config, encode_config, URL_SAFE_NO_PAD};

use crate::keys::names_key::NamesKey;
use crate::keys::path_key::SEPARATOR;
use crate::names::errors::NameError;

// a part is encrypted with no associated data, so the same part in the
// same folder always gives the same output
const NO_ASSOCIATED_DATA: [&[u8]; 0] = [];

/// Encrypt one name part under the names key of the folder that holds it
///
/// An empty part stays empty. Any other part becomes unpadded base64url of
/// its AES-256-SIV output.
pub fn encrypt_part(key: &NamesKey, part: &[u8]) -> Result<String, NameError> {
    if part.is_empty() {
        return Ok(String::new());
    }
    if part.contains(&SEPARATOR) {
        return Err(NameError::Separator);
    }

    let mut cipher = Aes256Siv::new_from_slice(key.as_bytes())
        .or(Err(NameError::Encryption))?;
    let ciphertext = cipher
        .encrypt(NO_ASSOCIATED_DATA, part)
        .or(Err(NameError::Encryption))?;

    Ok(encode_config(ciphertext, URL_SAFE_NO_PAD))
}

/// Decrypt one name part under the names key of the folder that holds it
///
/// Only the exact output of `encrypt_part` decrypts, so one plain part has
/// one encrypted form.
pub fn decrypt_part(
    key: &NamesKey,
    encrypted: &[u8],
) -> Result<Vec<u8>, NameError> {
    if encrypted.is_empty() {
        return Ok(Vec::new());
    }

    let ciphertext = decode_config(encrypted, URL_SAFE_NO_PAD)
        .or(Err(NameError::BadEncoding))?;
    if encode_config(&ciphertext, URL_SAFE_NO_PAD).as_bytes() != encrypted {
        return Err(NameError::BadEncoding);
    }

    let mut cipher = Aes256Siv::new_from_slice(key.as_bytes())
        .or(Err(NameError::DecryptionFailed))?;
    let part = cipher
        .decrypt(NO_ASSOCIATED_DATA, &ciphertext)
        .or(Err(NameError::DecryptionFailed))?;
    if part.is_empty() || part.contains(&SEPARATOR) {
        return Err(NameError::BadPart);
    }

    Ok(part)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::keys::names_key::NAMES_KEY_BYTES;

    const SIV_BYTES: usize = 16;
    const ALPHABET: &str =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    fn key(byte: u8) -> NamesKey {
        NamesKey::new([byte; NAMES_KEY_BYTES])
    }

    fn is_base64url(byte: u8) -> bool {
        ALPHABET.as_bytes().contains(&byte)
    }

    fn encrypt_raw(key: &NamesKey, part: &[u8]) -> String {
        let key = key.as_bytes();
        let mut cipher = Aes256Siv::new_from_slice(key).expect("key");
        let ciphertext = cipher
            .encrypt(NO_ASSOCIATED_DATA, part)
            .expect("encrypt");

        encode_config(ciphertext, URL_SAFE_NO_PAD)
    }

    // a part comes back from its encrypted form
    #[test]
    fn round_trip() {
        for part in [&b"a"[..], b"a.jpg", b"with space", &[0xFF, 0x00, 0x80]] {
            let encrypted = encrypt_part(&key(1), part).expect("encrypt");

            let decrypted = decrypt_part(&key(1), encrypted.as_bytes());

            assert_eq!(decrypted, Ok(part.to_vec()));
        }
    }

    // the same part under the same key always gives the same output
    #[test]
    fn deterministic() {
        let first = encrypt_part(&key(1), b"a.jpg").expect("encrypt");
        let second = encrypt_part(&key(1), b"a.jpg").expect("encrypt");

        assert_eq!(first, second);
    }

    // the same part under two folders' keys gives two outputs
    #[test]
    fn per_folder() {
        let first = encrypt_part(&key(1), b"a.jpg").expect("encrypt");
        let second = encrypt_part(&key(2), b"a.jpg").expect("encrypt");

        assert_ne!(first, second);
    }

    // an empty part stays empty both ways
    #[test]
    fn empty_part() {
        assert_eq!(encrypt_part(&key(1), b""), Ok(String::new()));
        assert_eq!(decrypt_part(&key(1), b""), Ok(Vec::new()));
    }

    // the output is unpadded base64url, 16 bytes longer before encoding
    #[test]
    fn charset() {
        for bytes in 1..=40usize {
            let part = vec![0xE3u8; bytes];
            let characters = ((bytes + SIV_BYTES) * 4).div_ceil(3);

            let encrypted = encrypt_part(&key(1), &part).expect("encrypt");

            assert!(encrypted.bytes().all(is_base64url));
            assert_eq!(encrypted.len(), characters);
        }
    }

    // a part that holds a separator is refused
    #[test]
    fn separator() {
        assert_eq!(encrypt_part(&key(1), b"a/b"), Err(NameError::Separator));
    }

    // another folder's key does not decrypt a part
    #[test]
    fn wrong_key() {
        let encrypted = encrypt_part(&key(1), b"a.jpg").expect("encrypt");

        let decrypted = decrypt_part(&key(2), encrypted.as_bytes());

        assert_eq!(decrypted, Err(NameError::DecryptionFailed));
    }

    // any changed character fails to decrypt
    #[test]
    fn altered() {
        let encrypted = encrypt_part(&key(1), b"a.jpg").expect("encrypt");

        for at in 0..encrypted.len() {
            let mut altered = encrypted.clone().into_bytes();
            altered[at] = if altered[at] == b'A' { b'B' } else { b'A' };

            assert!(decrypt_part(&key(1), &altered).is_err(), "byte {at}");
        }
    }

    // padding, the standard alphabet and stray bytes are refused
    #[test]
    fn bad_encoding() {
        let encrypted = encrypt_part(&key(1), b"ab").expect("encrypt");
        let padded = format!("{encrypted}=");
        let refused = Err(NameError::BadEncoding);

        assert_eq!(decrypt_part(&key(1), padded.as_bytes()), refused);
        assert_eq!(decrypt_part(&key(1), b"ab+/"), refused);
        assert_eq!(decrypt_part(&key(1), b"not base64!"), refused);
        assert_eq!(decrypt_part(&key(1), b"A"), refused);
    }

    // a last character with spare bits set is refused, so one form decrypts
    #[test]
    fn spare_bits() {
        let encrypted = encrypt_part(&key(1), b"abc").expect("encrypt");
        assert_eq!(encrypted.len() % 4, 2);

        let mut accepted = 0;
        for last in ALPHABET.bytes() {
            let mut altered = encrypted.clone().into_bytes();
            altered.pop();
            altered.push(last);
            if decrypt_part(&key(1), &altered).is_ok() {
                accepted += 1;
            }
        }

        assert_eq!(accepted, 1);
    }

    // an output shorter than the SIV is refused
    #[test]
    fn too_short() {
        let short = encode_config([0u8; SIV_BYTES - 1], URL_SAFE_NO_PAD);

        let decrypted = decrypt_part(&key(1), short.as_bytes());

        assert_eq!(decrypted, Err(NameError::DecryptionFailed));
    }

    // an encrypted empty part or separator is refused, so names stay unique
    #[test]
    fn bad_part() {
        let empty = encrypt_raw(&key(1), b"");
        let slash = encrypt_raw(&key(1), b"a/b");

        let refused = Err(NameError::BadPart);
        assert_eq!(decrypt_part(&key(1), empty.as_bytes()), refused);
        assert_eq!(decrypt_part(&key(1), slash.as_bytes()), refused);
    }
}
