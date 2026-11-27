//! The key that opens one path of one tape and everything under it

use core::fmt;

use tape_api::instruction::MAX_NAME_LEN;
use tape_crypto::address::Address;
use tape_crypto::ed25519::Pubkey;
use tape_privacy::file::content_key::ContentKey;
use tape_privacy::keys::path_key::{PathKey, SEPARATOR};
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::names::errors::NameError;
use tape_privacy::names::name::{decrypt_name, encrypt_name};
use tape_privacy::share::share_file::{seal_share, ShareFile};

use crate::privacy::errors::PrivacyError;

/// Opens one path of one tape and everything under it
///
/// An owner gets it from the operator, for the whole tape, and a reader gets
/// it from a share file, for the shared path. The path is empty for a whole
/// tape and never ends with a separator.
pub struct ReadKey {
    tape: Address,
    path: Vec<u8>,
    stored: String,
    key: PathKey,
}

impl ReadKey {
    /// Build the read key of a whole tape from its encryption key
    pub(crate) fn from_encryption_key(
        encryption_key: &EncryptionKey,
        tape: Address,
    ) -> Result<Self, PrivacyError> {
        let key = encryption_key.top_key(&tape)?;

        Ok(Self {
            tape,
            path: Vec::new(),
            stored: String::new(),
            key,
        })
    }

    /// Build the read key of the path a share file hands over, on the tape of its token
    pub(crate) fn from_share(tape: Address, share: ShareFile) -> Result<Self, PrivacyError> {
        let stored = String::from_utf8(share.encrypted_path).or(Err(NameError::BadEncoding))?;

        Ok(Self {
            tape,
            path: share.path,
            stored,
            key: share.key,
        })
    }

    /// Write a share file that hands the key of a path to one reader
    ///
    /// Only the key of a whole tape writes one, since a share file holds its
    /// path from the top of the tape.
    pub(crate) fn seal_share(
        &self,
        token: &[u8],
        path: &[u8],
        reader: &Pubkey,
    ) -> Result<Vec<u8>, PrivacyError> {
        if !self.path.is_empty() {
            return Err(PrivacyError::MissingKey);
        }

        Ok(seal_share(token, &self.key, path, reader)?)
    }

    /// The tape this key reads
    pub fn tape(&self) -> Address {
        self.tape
    }

    /// The plain path this key opens, empty for a whole tape
    pub fn path(&self) -> &[u8] {
        &self.path
    }

    /// Encrypt a plain name at or under this key's path into its stored name
    pub fn encrypt_name(&self, name: &[u8]) -> Result<String, PrivacyError> {
        let stored = match self.find_rest(name)? {
            Some(start) => self.join_stored(&encrypt_name(&self.key, &name[start..])?),
            None => self.stored.clone(),
        };
        if stored.len() > MAX_NAME_LEN {
            return Err(PrivacyError::NameTooLong {
                length: stored.len(),
            });
        }

        Ok(stored)
    }

    /// Decrypt a stored name at or under this key's path into its plain name
    pub fn decrypt_name(&self, stored: &[u8]) -> Result<Vec<u8>, PrivacyError> {
        if self.path.is_empty() {
            return Ok(decrypt_name(&self.key, stored)?);
        }

        let rest = stored
            .strip_prefix(self.stored.as_bytes())
            .ok_or(PrivacyError::OutsidePath)?;
        match rest.split_first() {
            None => Ok(self.path.clone()),
            Some((&SEPARATOR, rest)) => {
                let below = decrypt_name(&self.key, rest)?;
                Ok([self.path.as_slice(), &[SEPARATOR], below.as_slice()].concat())
            }
            Some(_) => Err(PrivacyError::OutsidePath),
        }
    }

    /// Decrypt a listed stored name into its plain name, when this key opens it
    ///
    /// Returns nothing for a name outside this key's path, for one another
    /// key encrypted and for one that was never encrypted.
    pub fn open_listed_name(&self, stored: &[u8]) -> Option<Vec<u8>> {
        let plain = self.decrypt_name(stored).ok()?;

        // a name made of empty parts decrypts to itself and holds nothing encrypted
        match plain == stored {
            true => None,
            false => Some(plain),
        }
    }

    /// Derive the content key of the file with this plain name
    pub(crate) fn content_key(&self, name: &[u8]) -> Result<ContentKey, PrivacyError> {
        let key = match self.find_rest(name)? {
            Some(start) => self.key.descend(&name[start..])?,
            None => self.key.descend(&[])?,
        };

        Ok(key.content_key()?)
    }

    /// Find where the part of a name under the path starts
    ///
    /// Returns nothing for the path itself, and refuses a name outside it.
    fn find_rest(&self, name: &[u8]) -> Result<Option<usize>, PrivacyError> {
        if self.path.is_empty() {
            return Ok(Some(0));
        }

        let rest = name
            .strip_prefix(self.path.as_slice())
            .ok_or(PrivacyError::OutsidePath)?;
        match rest.first() {
            None => Ok(None),
            Some(&SEPARATOR) => Ok(Some(self.path.len() + 1)),
            Some(_) => Err(PrivacyError::OutsidePath),
        }
    }

    /// Put the stored path in front of the encrypted rest of a name
    fn join_stored(&self, rest: &str) -> String {
        if self.path.is_empty() {
            return rest.to_string();
        }

        let mut stored = String::with_capacity(self.stored.len() + 1 + rest.len());
        stored.push_str(&self.stored);
        stored.push(char::from(SEPARATOR));
        stored.push_str(rest);

        stored
    }
}

impl fmt::Debug for ReadKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ReadKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_privacy::keys::encryption_key::ENCRYPTION_KEY_BYTES;

    const FOLDER: &[u8] = b"photos";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const OUTSIDE: &[u8] = b"photosets/a.jpg";

    fn encryption_key() -> EncryptionKey {
        EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES])
    }

    fn tape_key() -> ReadKey {
        ReadKey::from_encryption_key(&encryption_key(), Address::new_unique()).expect("tape read key")
    }

    /// The read key of one folder of a tape, as a share of that folder gives
    fn folder_key(tape: &ReadKey) -> ReadKey {
        ReadKey {
            tape: tape.tape,
            path: FOLDER.to_vec(),
            stored: tape.encrypt_name(FOLDER).expect("encrypt folder"),
            key: tape.key.descend(FOLDER).expect("folder key"),
        }
    }

    // a tape key encrypts a name one part at a time and decrypts it back
    #[test]
    fn name_round_trip() {
        let key = tape_key();

        let stored = key.encrypt_name(FILE).expect("encrypt");

        assert_eq!(stored.split('/').count(), 3);
        assert!(!stored.contains("photos"));
        assert_eq!(key.decrypt_name(stored.as_bytes()).expect("decrypt"), FILE);
    }

    // a write with no name keeps an empty stored name
    #[test]
    fn empty_name() {
        let key = tape_key();

        assert_eq!(key.encrypt_name(b"").expect("encrypt"), "");
        assert_eq!(key.decrypt_name(b"").expect("decrypt"), b"");
    }

    // a folder key gives the same stored names and content keys as the tape key
    #[test]
    fn folder_agrees() {
        let tape = tape_key();
        let folder = folder_key(&tape);

        let stored = folder.encrypt_name(FILE).expect("encrypt under folder");
        let folder_content = folder.content_key(FILE).expect("folder content key");
        let tape_content = tape.content_key(FILE).expect("tape content key");

        assert_eq!(stored, tape.encrypt_name(FILE).expect("encrypt under tape"));
        assert_eq!(folder.decrypt_name(stored.as_bytes()).expect("decrypt"), FILE);
        assert_eq!(folder_content.key_hash(), tape_content.key_hash());
        assert_eq!(folder.encrypt_name(FOLDER).expect("the folder itself"), folder.stored);
    }

    // a name outside the path is refused, also one that only shares its first bytes
    #[test]
    fn outside_path() {
        let tape = tape_key();
        let folder = folder_key(&tape);
        let stored_outside = tape.encrypt_name(OUTSIDE).expect("encrypt outside");

        assert!(matches!(folder.encrypt_name(OUTSIDE), Err(PrivacyError::OutsidePath)));
        assert!(matches!(folder.content_key(OUTSIDE), Err(PrivacyError::OutsidePath)));
        assert!(matches!(folder.encrypt_name(b""), Err(PrivacyError::OutsidePath)));
        assert!(matches!(
            folder.decrypt_name(stored_outside.as_bytes()),
            Err(PrivacyError::OutsidePath)
        ));
    }

    // a tape key gives the plain name of every stored name it encrypted
    #[test]
    fn listed_tape() {
        let key = tape_key();
        let stored = key.encrypt_name(FILE).expect("encrypt");
        let other = key.encrypt_name(OUTSIDE).expect("encrypt another folder");

        assert_eq!(key.open_listed_name(stored.as_bytes()), Some(FILE.to_vec()));
        assert_eq!(key.open_listed_name(other.as_bytes()), Some(OUTSIDE.to_vec()));
    }

    // a folder key gives the plain names at and under its folder, and nothing for a name outside it
    #[test]
    fn listed_folder() {
        let tape = tape_key();
        let folder = folder_key(&tape);
        let stored = tape.encrypt_name(FILE).expect("encrypt");
        let outside = tape.encrypt_name(OUTSIDE).expect("encrypt outside");
        let above = tape.encrypt_name(b"top.txt").expect("encrypt above");

        assert_eq!(folder.open_listed_name(stored.as_bytes()), Some(FILE.to_vec()));
        assert_eq!(folder.open_listed_name(folder.stored.as_bytes()), Some(FOLDER.to_vec()));
        assert_eq!(folder.open_listed_name(outside.as_bytes()), None);
        assert_eq!(folder.open_listed_name(above.as_bytes()), None);
    }

    // a name that was never encrypted, one made of empty parts and one another key encrypted give nothing
    #[test]
    fn listed_plain() {
        let key = tape_key();
        let folder = folder_key(&key);
        let foreign = tape_key().encrypt_name(FILE).expect("encrypt on another tape");

        for stored in [FILE, b"top.txt", b"/", b"", foreign.as_bytes()] {
            assert_eq!(key.open_listed_name(stored), None);
            assert_eq!(folder.open_listed_name(stored), None);
        }
    }

    // an encrypted name past the chain's name limit is refused
    #[test]
    fn name_too_long() {
        let key = tape_key();
        let long = vec![b'a'; MAX_NAME_LEN];

        let refused = key.encrypt_name(&long);

        assert!(matches!(refused, Err(PrivacyError::NameTooLong { length }) if length > MAX_NAME_LEN));
    }

    // two tapes under one encryption key give two stored names
    #[test]
    fn tape_bound() {
        let first = tape_key();
        let second = tape_key();

        assert_ne!(
            first.encrypt_name(FILE).expect("first"),
            second.encrypt_name(FILE).expect("second")
        );
    }

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        assert_eq!(format!("{:?}", tape_key()), "ReadKey(redacted)");
    }
}
