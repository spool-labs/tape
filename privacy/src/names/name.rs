//! The encryption of a whole name, one part per folder step

use crate::keys::path_key::{is_separator, NamesPathKey, SEPARATOR};
use crate::names::errors::NameError;
use crate::names::part::{decrypt_part, encrypt_part};

/// Encrypt a name that starts at this names path key's folder
///
/// The top key encrypts a whole name, and a folder key encrypts the rest of
/// a name under that folder. Each part is encrypted under the names key of
/// its parent folder, and the slashes stay.
pub fn encrypt_name(
    key: &NamesPathKey,
    name: &[u8],
) -> Result<String, NameError> {
    let mut encrypted = String::new();
    let mut child: Option<NamesPathKey> = None;
    for (position, part) in name.split(is_separator).enumerate() {
        let folder = child.as_ref().unwrap_or(key);
        let names_key = folder.names_key()?;
        let encrypted_part = encrypt_part(&names_key, part)?;

        if position > 0 {
            encrypted.push(char::from(SEPARATOR));
        }
        encrypted.push_str(&encrypted_part);
        child = Some(folder.child(part)?);
    }

    Ok(encrypted)
}

/// Decrypt an encrypted name that starts at this names path key's folder
///
/// A reader with a folder key passes the encrypted name with the folder's
/// own encrypted path and one slash taken off the front.
pub fn decrypt_name(
    key: &NamesPathKey,
    encrypted: &[u8],
) -> Result<Vec<u8>, NameError> {
    let mut name = Vec::new();
    let mut child: Option<NamesPathKey> = None;
    let encrypted_parts = encrypted.split(is_separator);
    for (position, encrypted_part) in encrypted_parts.enumerate() {
        let folder = child.as_ref().unwrap_or(key);
        let names_key = folder.names_key()?;
        let part = decrypt_part(&names_key, encrypted_part)?;

        if position > 0 {
            name.push(SEPARATOR);
        }
        name.extend_from_slice(&part);
        child = Some(folder.child(&part)?);
    }

    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::keys::path_key::PATH_KEY_BYTES;

    const NAME: &[u8] = b"photos/2024/a.jpg";

    fn top() -> NamesPathKey {
        NamesPathKey::new([0x21; PATH_KEY_BYTES])
    }

    fn encrypt(name: &[u8]) -> String {
        encrypt_name(&top(), name).expect("encrypt")
    }

    fn parts(encrypted: &str) -> Vec<&str> {
        encrypted.split('/').collect()
    }

    fn is_name_byte(byte: u8) -> bool {
        byte.is_ascii_alphanumeric() || b"-_/".contains(&byte)
    }

    // a name comes back from its encrypted form
    #[test]
    fn round_trip() {
        let names = [
            NAME,
            b"a",
            b"a/b",
            b"deep/er/and/deep/er/still.bin",
            b"sp ace/\xFF\x00.raw",
        ];
        for name in names {
            let encrypted = encrypt(name);

            let decrypted = decrypt_name(&top(), encrypted.as_bytes());

            assert_eq!(decrypted, Ok(name.to_vec()));
        }
    }

    // a name with three parts gives three encrypted parts
    #[test]
    fn part_count() {
        let encrypted = encrypt(NAME);

        let parts = parts(&encrypted);

        assert_eq!(parts.len(), 3);
        assert!(!parts.contains(&""));
    }

    // the same name in the same folder always gives the same output
    #[test]
    fn deterministic() {
        assert_eq!(encrypt(NAME), encrypt(NAME));
    }

    // the same part in two folders gives two outputs
    #[test]
    fn per_folder() {
        let first = encrypt(b"a/x.txt");
        let second = encrypt(b"b/x.txt");
        let nested = encrypt(b"x.txt/x.txt");

        assert_ne!(parts(&first)[1], parts(&second)[1]);
        assert_ne!(parts(&nested)[0], parts(&nested)[1]);
    }

    // two names in one folder share the folder's encrypted part
    #[test]
    fn shared_prefix() {
        let first = encrypt(b"photos/a.jpg");
        let second = encrypt(b"photos/b.jpg");

        assert_eq!(parts(&first)[0], parts(&second)[0]);
        assert_ne!(parts(&first)[1], parts(&second)[1]);
    }

    // empty parts stay empty and keep their place
    #[test]
    fn empty_parts() {
        assert_eq!(encrypt(b""), "");
        assert_eq!(encrypt(b"/"), "/");
        assert_eq!(parts(&encrypt(b"a/")).last(), Some(&""));
        assert_eq!(parts(&encrypt(b"/a")).first(), Some(&""));
        assert_eq!(parts(&encrypt(b"a//b"))[1], "");

        for name in [&b""[..], b"/", b"a/", b"/a", b"a//b", b"//"] {
            let encrypted = encrypt(name);

            let decrypted = decrypt_name(&top(), encrypted.as_bytes());

            assert_eq!(decrypted, Ok(name.to_vec()));
        }
    }

    // an empty part still steps the key, so a//b and a/b differ in b
    #[test]
    fn empty_steps() {
        let doubled = encrypt(b"a//b");
        let single = encrypt(b"a/b");

        assert_ne!(parts(&doubled)[2], parts(&single)[1]);
    }

    // the output holds base64url characters and slashes only
    #[test]
    fn charset() {
        let encrypted = encrypt(b"sp ace/\xFF\x00.raw/~!@#$%^&*()+=");

        assert!(encrypted.bytes().all(is_name_byte));
    }

    // a folder key decrypts the rest of a name under its folder
    #[test]
    fn from_folder() {
        let encrypted = encrypt(NAME);
        let folder = top().descend(b"photos").expect("folder");
        let prefix = encrypt(b"photos");
        let rest = &encrypted[prefix.len() + 1..];

        let decrypted = decrypt_name(&folder, rest.as_bytes());
        let relative = encrypt_name(&folder, b"2024/a.jpg");

        assert_eq!(decrypted, Ok(b"2024/a.jpg".to_vec()));
        assert_eq!(relative.as_deref(), Ok(rest));
    }

    // a folder key decrypts no name outside its folder
    #[test]
    fn outside_folder() {
        let folder = top().descend(b"photos").expect("folder");
        let whole = encrypt(NAME);
        let sibling = encrypt(b"docs/a.jpg");
        let sibling_rest = parts(&sibling)[1];

        let above = decrypt_name(&folder, whole.as_bytes());
        let beside = decrypt_name(&folder, sibling_rest.as_bytes());

        assert_eq!(above, Err(NameError::DecryptionFailed));
        assert_eq!(beside, Err(NameError::DecryptionFailed));
    }

    // parts that trade places fail to decrypt
    #[test]
    fn swapped_parts() {
        let encrypted = encrypt(b"a/b");
        let parts = parts(&encrypted);
        let swapped = format!("{}/{}", parts[1], parts[0]);

        let decrypted = decrypt_name(&top(), swapped.as_bytes());

        assert_eq!(decrypted, Err(NameError::DecryptionFailed));
    }

    // an encrypted name that is not base64url is refused
    #[test]
    fn bad_encoding() {
        let decrypted = decrypt_name(&top(), b"plain name.txt");

        assert_eq!(decrypted, Err(NameError::BadEncoding));
    }
}
