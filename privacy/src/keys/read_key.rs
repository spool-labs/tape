//! The key that reads a tape or a shared file/folder scope on it

use core::fmt;

use tape_crypto::address::Address;

use crate::errors::PrivacyError;
use crate::keys::encryption_key::EncryptionKey;
use crate::keys::path_key::{ContentPathKey, NamesPathKey, SEPARATOR};
use crate::names::name::{decrypt_name, encrypt_name};
use crate::object::content_key::ContentKey;

/// A tape stores a name of at most this many bytes
pub const MAX_NAME_BYTES: usize = 1024;

/// A verified reader scope unpacked from a keyring
#[derive(Clone)]
pub(crate) enum ReaderScope {
    Folder {
        names_key: NamesPathKey,
        content_keys: Vec<ContentPathKey>,
    },
    File {
        content_keys: Vec<ContentKey>,
    },
}

#[derive(Clone)]
enum ReadKeyInner {
    Owner {
        encryption_key: EncryptionKey,
        names_top: NamesPathKey,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
    },
    Reader {
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
        plain_path: Vec<u8>,
        encrypted_scope: String,
        scope: ReaderScope,
    },
}

/// Reads and decrypts names and objects on a tape or within a shared scope
///
/// An owner or delegated gateway builds `ReadKey` from `EncryptionKey` plus
/// live tape context `(tape, tape_number, tape_rewind_count, encryption_index)`.
/// It encrypts names from the static `NamesPathKey`, derives write object
/// encryption keys (`ContentKey`) for the current `encryption_index`, and
/// resolves read object encryption keys dynamically for any
/// `header.encryption_index: u16`.
///
/// A third-party reader obtains `ReadKey` by decrypting a verified keyring
/// track (`decrypt_keyring_as_reader`), holding either a folder scope or a
/// single-file scope and object encryption keys for indices
/// `0..=encryption_index`.
#[derive(Clone)]
pub struct ReadKey {
    tape: Address,
    inner: ReadKeyInner,
}

impl ReadKey {
    /// Build an owner/gateway read key for the whole tape
    pub fn from_encryption_key(
        encryption_key: &EncryptionKey,
        tape: Address,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
    ) -> Result<Self, PrivacyError> {
        let names_top = encryption_key.names_top_key(&tape)?;

        Ok(Self {
            tape,
            inner: ReadKeyInner::Owner {
                encryption_key: encryption_key.clone(),
                names_top,
                tape_number,
                tape_rewind_count,
                encryption_index,
            },
        })
    }

    /// Construct a reader read key from a verified keyring's scope contents
    pub(crate) fn from_reader_scope(
        tape: Address,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
        plain_path: Vec<u8>,
        encrypted_scope: String,
        scope: ReaderScope,
    ) -> Self {
        Self {
            tape,
            inner: ReadKeyInner::Reader {
                tape_number,
                tape_rewind_count,
                encryption_index,
                plain_path,
                encrypted_scope,
                scope,
            },
        }
    }

    /// Return a copy of an owner read key pointing at a different write
    /// `encryption_index`
    pub fn with_encryption_index(
        &self,
        encryption_index: u16,
    ) -> Result<Self, PrivacyError> {
        match &self.inner {
            ReadKeyInner::Owner {
                encryption_key,
                names_top,
                tape_number,
                tape_rewind_count,
                ..
            } => Ok(Self {
                tape: self.tape,
                inner: ReadKeyInner::Owner {
                    encryption_key: encryption_key.clone(),
                    names_top: names_top.clone(),
                    tape_number: *tape_number,
                    tape_rewind_count: *tape_rewind_count,
                    encryption_index,
                },
            }),
            ReadKeyInner::Reader { .. } => Err(PrivacyError::MissingKey),
        }
    }

    /// The tape this key reads
    pub fn tape(&self) -> Address {
        self.tape
    }

    /// The tape's `id` (`tape_number`) bound into object encryption keys
    pub fn tape_number(&self) -> u64 {
        match &self.inner {
            ReadKeyInner::Owner { tape_number, .. }
            | ReadKeyInner::Reader { tape_number, .. } => *tape_number,
        }
    }

    /// The tape's `rewind_count` bound into object encryption keys
    pub fn tape_rewind_count(&self) -> u64 {
        match &self.inner {
            ReadKeyInner::Owner {
                tape_rewind_count, ..
            }
            | ReadKeyInner::Reader {
                tape_rewind_count, ..
            } => *tape_rewind_count,
        }
    }

    /// The current encryption index (write index for owners; highest index held
    /// for readers)
    pub fn encryption_index(&self) -> u16 {
        match &self.inner {
            ReadKeyInner::Owner {
                encryption_index, ..
            }
            | ReadKeyInner::Reader {
                encryption_index, ..
            } => *encryption_index,
        }
    }

    /// The plain scope path this key covers (empty for a whole tape; never
    /// ends with `/`)
    pub fn plain_path(&self) -> &[u8] {
        match &self.inner {
            ReadKeyInner::Owner { .. } => &[],
            ReadKeyInner::Reader { plain_path, .. } => plain_path.as_slice(),
        }
    }

    /// The exact encrypted scope string (empty for a whole tape; trailing `/`
    /// iff a shared folder)
    pub fn encrypted_scope(&self) -> &str {
        match &self.inner {
            ReadKeyInner::Owner { .. } => "",
            ReadKeyInner::Reader { encrypted_scope, .. } => {
                encrypted_scope.as_str()
            }
        }
    }

    /// Whether this read key covers a folder (or whole tape) rather than a
    /// single file
    pub fn is_folder(&self) -> bool {
        match &self.inner {
            ReadKeyInner::Owner { .. } => true,
            ReadKeyInner::Reader { scope, .. } => {
                matches!(scope, ReaderScope::Folder { .. })
            }
        }
    }

    /// Whether this is an owner/gateway read key holding `EncryptionKey`
    pub fn is_owner(&self) -> bool {
        matches!(self.inner, ReadKeyInner::Owner { .. })
    }

    /// Encrypt a plain name within this key's scope into its stored name
    pub fn encrypt_name(&self, name: &[u8]) -> Result<String, PrivacyError> {
        let stored = match &self.inner {
            ReadKeyInner::Owner { names_top, .. } => {
                encrypt_name(names_top, name)?
            }
            ReadKeyInner::Reader {
                plain_path,
                encrypted_scope,
                scope: ReaderScope::Folder { names_key, .. },
                ..
            } => {
                let rest = folder_rest(plain_path, name)?;
                let encrypted_rest = encrypt_name(names_key, rest)?;
                let mut stored = String::with_capacity(
                    encrypted_scope.len() + encrypted_rest.len(),
                );
                stored.push_str(encrypted_scope);
                stored.push_str(&encrypted_rest);
                stored
            }
            ReadKeyInner::Reader {
                plain_path,
                encrypted_scope,
                scope: ReaderScope::File { .. },
                ..
            } => {
                if name != plain_path.as_slice() {
                    return Err(PrivacyError::OutsidePath);
                }
                encrypted_scope.clone()
            }
        };

        if stored.len() > MAX_NAME_BYTES {
            return Err(PrivacyError::NameTooLong {
                length: stored.len(),
            });
        }

        Ok(stored)
    }

    /// Decrypt a stored name within this key's scope into its plain name
    pub fn decrypt_name(&self, stored: &[u8]) -> Result<Vec<u8>, PrivacyError> {
        match &self.inner {
            ReadKeyInner::Owner { names_top, .. } => {
                Ok(decrypt_name(names_top, stored)?)
            }
            ReadKeyInner::Reader {
                plain_path,
                encrypted_scope,
                scope: ReaderScope::Folder { names_key, .. },
                ..
            } => {
                let rest = stored
                    .strip_prefix(encrypted_scope.as_bytes())
                    .ok_or(PrivacyError::OutsidePath)?;
                let below = decrypt_name(names_key, rest)?;
                let mut out =
                    Vec::with_capacity(plain_path.len() + 1 + below.len());
                out.extend_from_slice(plain_path);
                out.push(SEPARATOR);
                out.extend_from_slice(&below);
                Ok(out)
            }
            ReadKeyInner::Reader {
                plain_path,
                encrypted_scope,
                scope: ReaderScope::File { .. },
                ..
            } => {
                if stored != encrypted_scope.as_bytes() {
                    return Err(PrivacyError::OutsidePath);
                }
                Ok(plain_path.clone())
            }
        }
    }

    /// Decrypt a listed stored name, when this key decrypts it
    ///
    /// Returns `None` for a name outside this key's scope, for one another key
    /// encrypted, and for one that was never encrypted.
    pub fn decrypt_listed_name(&self, stored: &[u8]) -> Option<Vec<u8>> {
        let plain = self.decrypt_name(stored).ok()?;

        // a name made of empty parts decrypts to itself and holds nothing
        // encrypted
        match plain == stored {
            true => None,
            false => Some(plain),
        }
    }

    /// Derive the object encryption key of `name` at a specific
    /// `encryption_index`
    ///
    /// Owners derive keys dynamically for any `encryption_index: u16`. Readers
    /// look up `encryption_index` in their keyring's `content_keys` and fail
    /// with `PrivacyError::UnknownEncryptionIndex` if out of range.
    pub fn content_key_for(
        &self,
        name: &[u8],
        encryption_index: u16,
    ) -> Result<ContentKey, PrivacyError> {
        match &self.inner {
            ReadKeyInner::Owner {
                encryption_key,
                tape_number,
                tape_rewind_count,
                ..
            } => {
                let top = encryption_key.content_top_key(
                    &self.tape,
                    *tape_number,
                    *tape_rewind_count,
                    encryption_index,
                )?;
                let key = top.descend(name)?;
                Ok(key.content_key()?)
            }
            ReadKeyInner::Reader {
                plain_path,
                scope: ReaderScope::Folder { content_keys, .. },
                ..
            } => {
                let rest = folder_rest(plain_path, name)?;
                let base = content_keys
                    .get(usize::from(encryption_index))
                    .ok_or(PrivacyError::UnknownEncryptionIndex {
                        index: encryption_index,
                    })?;
                let key = if rest.is_empty() {
                    base.child(b"")?
                } else {
                    base.descend(rest)?
                };
                Ok(key.content_key()?)
            }
            ReadKeyInner::Reader {
                plain_path,
                scope: ReaderScope::File { content_keys },
                ..
            } => {
                if name != plain_path.as_slice() {
                    return Err(PrivacyError::OutsidePath);
                }
                let key = content_keys
                    .get(usize::from(encryption_index))
                    .ok_or(PrivacyError::UnknownEncryptionIndex {
                        index: encryption_index,
                    })?;
                Ok(key.clone())
            }
        }
    }

    /// Derive the object encryption key of `name` at this key's current
    /// `encryption_index`
    pub fn content_key(&self, name: &[u8]) -> Result<ContentKey, PrivacyError> {
        self.content_key_for(name, self.encryption_index())
    }

    /// Derive the `(ContentKey, encryption_index)` pair to use when encrypting
    /// a new write of `name`
    pub fn write_content_key(
        &self,
        name: &[u8],
    ) -> Result<(ContentKey, u16), PrivacyError> {
        let index = self.encryption_index();
        let key = self.content_key_for(name, index)?;

        Ok((key, index))
    }
}

/// Strip `plain_path/` from `name`, returning the remainder under the folder
fn folder_rest<'a>(
    plain_path: &[u8],
    name: &'a [u8],
) -> Result<&'a [u8], PrivacyError> {
    let after = name
        .strip_prefix(plain_path)
        .ok_or(PrivacyError::OutsidePath)?;
    after
        .strip_prefix(&[SEPARATOR])
        .ok_or(PrivacyError::OutsidePath)
}

impl fmt::Debug for ReadKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ReadKey(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::keys::encryption_key::ENCRYPTION_KEY_BYTES;

    const TAPE_NUMBER: u64 = 42;
    const TAPE_REWIND_COUNT: u64 = 0;
    const FOLDER: &[u8] = b"photos";
    const FILE: &[u8] = b"photos/2024/a.jpg";
    const OUTSIDE: &[u8] = b"photosets/a.jpg";

    fn encryption_key() -> EncryptionKey {
        EncryptionKey::new([0x42; ENCRYPTION_KEY_BYTES])
    }

    fn owner_key(encryption_index: u16) -> ReadKey {
        ReadKey::from_encryption_key(
            &encryption_key(),
            Address::new_unique(),
            TAPE_NUMBER,
            TAPE_REWIND_COUNT,
            encryption_index,
        )
        .expect("owner read key")
    }

    fn owner_for(
        tape: Address,
        tape_number: u64,
        tape_rewind_count: u64,
        encryption_index: u16,
    ) -> ReadKey {
        ReadKey::from_encryption_key(
            &encryption_key(),
            tape,
            tape_number,
            tape_rewind_count,
            encryption_index,
        )
        .expect("owner read key")
    }

    fn folder_reader(tape: Address, max_index: u16) -> ReadKey {
        let enc = encryption_key();
        let names_top = enc.names_top_key(&tape).expect("names top");
        let names_key = names_top.descend(FOLDER).expect("folder names");
        let encrypted_scope =
            format!("{}/", encrypt_name(&names_top, FOLDER).expect("enc"));
        let mut content_keys = Vec::with_capacity(usize::from(max_index) + 1);
        for v in 0..=max_index {
            let top = enc
                .content_top_key(&tape, TAPE_NUMBER, TAPE_REWIND_COUNT, v)
                .expect("content top");
            content_keys.push(top.descend(FOLDER).expect("folder content"));
        }

        ReadKey::from_reader_scope(
            tape,
            TAPE_NUMBER,
            TAPE_REWIND_COUNT,
            max_index,
            FOLDER.to_vec(),
            encrypted_scope,
            ReaderScope::Folder {
                names_key,
                content_keys,
            },
        )
    }

    fn file_reader(tape: Address, file: &[u8], max_index: u16) -> ReadKey {
        let enc = encryption_key();
        let names_top = enc.names_top_key(&tape).expect("names top");
        let encrypted_scope = encrypt_name(&names_top, file).expect("enc");
        let mut content_keys = Vec::with_capacity(usize::from(max_index) + 1);
        for v in 0..=max_index {
            let top = enc
                .content_top_key(&tape, TAPE_NUMBER, TAPE_REWIND_COUNT, v)
                .expect("content top");
            content_keys.push(
                top.descend(file)
                    .expect("file content")
                    .content_key()
                    .expect("leaf"),
            );
        }

        ReadKey::from_reader_scope(
            tape,
            TAPE_NUMBER,
            TAPE_REWIND_COUNT,
            max_index,
            file.to_vec(),
            encrypted_scope,
            ReaderScope::File { content_keys },
        )
    }

    // a tape key encrypts a name one part at a time and decrypts it back
    #[test]
    fn name_round_trip() {
        let key = owner_key(0);

        let stored = key.encrypt_name(FILE).expect("encrypt");

        let plain = key.decrypt_name(stored.as_bytes()).expect("decrypt");
        assert_eq!(stored.split('/').count(), 3);
        assert!(!stored.contains("photos"));
        assert_eq!(plain, FILE);
    }

    // names stay identical across encryption_index, tape_number, and rewind_count
    #[test]
    fn names_stay_static_across_rotations() {
        let tape = Address::new_unique();
        let v0 = owner_for(tape, 42, 0, 0);
        let v1 = owner_for(tape, 42, 0, 1);
        let rewind1 = owner_for(tape, 42, 1, 0);
        let id99 = owner_for(tape, 99, 0, 0);

        let stored = v0.encrypt_name(FILE).expect("v0");
        assert_eq!(stored, v1.encrypt_name(FILE).expect("v1"));
        assert_eq!(stored, rewind1.encrypt_name(FILE).expect("rewind1"));
        assert_eq!(stored, id99.encrypt_name(FILE).expect("id99"));

        // object encryption keys rotate on every axis
        let c0 = v0.content_key(FILE).expect("c0");
        let c1 = v1.content_key(FILE).expect("c1");
        let c_rewind = rewind1.content_key(FILE).expect("c_rewind");
        let c_id = id99.content_key(FILE).expect("c_id");
        assert_ne!(c0.as_bytes(), c1.as_bytes());
        assert_ne!(c0.as_bytes(), c_rewind.as_bytes());
        assert_ne!(c0.as_bytes(), c_id.as_bytes());
        // owner resolves arbitrary indices dynamically
        assert_eq!(
            v0.content_key_for(FILE, 1).expect("v0->v1").as_bytes(),
            c1.as_bytes()
        );
        assert_eq!(
            v1.content_key_for(FILE, 0).expect("v1->v0").as_bytes(),
            c0.as_bytes()
        );
    }

    // a write with no name keeps an empty stored name
    #[test]
    fn empty_name() {
        let key = owner_key(0);

        assert_eq!(key.encrypt_name(b"").expect("encrypt"), "");
        assert_eq!(key.decrypt_name(b"").expect("decrypt"), b"");
    }

    // a folder reader agrees with the owner on names and all held encryption indices
    #[test]
    fn folder_reader_agrees() {
        let tape = Address::new_unique();
        let owner = owner_for(tape, TAPE_NUMBER, TAPE_REWIND_COUNT, 2);
        let folder = folder_reader(tape, 1);

        assert!(folder.is_folder());
        assert!(!folder.is_owner());
        assert_eq!(folder.plain_path(), FOLDER);
        assert_eq!(folder.encryption_index(), 1);
        assert!(folder.encrypted_scope().ends_with('/'));

        for path in [FILE, b"photos/".as_slice(), b"photos//x.txt".as_slice()] {
            let stored = folder.encrypt_name(path).expect("encrypt under folder");
            let by_owner = owner.encrypt_name(path).expect("encrypt under owner");
            assert_eq!(stored, by_owner);
            assert_eq!(folder.decrypt_name(stored.as_bytes()).expect("dec"), path);

            for v in 0..=1 {
                assert_eq!(
                    folder.content_key_for(path, v).expect("folder").get_hash(),
                    owner.content_key_for(path, v).expect("owner").get_hash()
                );
            }
            // index 2 is beyond the reader's keyring
            assert!(matches!(
                folder.content_key_for(path, 2),
                Err(PrivacyError::UnknownEncryptionIndex { index: 2 })
            ));
        }

        // a file named literally "photos" is NOT covered by folder share "photos/"
        assert!(matches!(
            folder.encrypt_name(FOLDER),
            Err(PrivacyError::OutsidePath)
        ));
        assert!(matches!(
            folder.content_key_for(FOLDER, 0),
            Err(PrivacyError::OutsidePath)
        ));
        let stored_file_photos = owner.encrypt_name(FOLDER).expect("enc");
        assert!(matches!(
            folder.decrypt_name(stored_file_photos.as_bytes()),
            Err(PrivacyError::OutsidePath)
        ));
    }

    // a file reader covers only that exact file
    #[test]
    fn file_reader_exact_scope() {
        let tape = Address::new_unique();
        let owner = owner_for(tape, TAPE_NUMBER, TAPE_REWIND_COUNT, 2);
        let reader = file_reader(tape, FILE, 1);

        assert!(!reader.is_folder());
        assert!(!reader.is_owner());
        assert_eq!(reader.plain_path(), FILE);
        assert!(!reader.encrypted_scope().ends_with('/'));

        let stored = owner.encrypt_name(FILE).expect("owner enc");
        assert_eq!(reader.encrypt_name(FILE).expect("reader enc"), stored);
        assert_eq!(reader.decrypt_name(stored.as_bytes()).expect("dec"), FILE);
        assert_eq!(
            reader.decrypt_listed_name(stored.as_bytes()),
            Some(FILE.to_vec())
        );

        for v in 0..=1 {
            assert_eq!(
                reader.content_key_for(FILE, v).expect("reader").get_hash(),
                owner.content_key_for(FILE, v).expect("owner").get_hash()
            );
        }
        assert!(matches!(
            reader.content_key_for(FILE, 2),
            Err(PrivacyError::UnknownEncryptionIndex { index: 2 })
        ));

        for other in [
            b"photos/2024/b.jpg".as_slice(),
            b"photos/2024/a.jpg/child",
            FOLDER,
            b"",
        ] {
            assert!(matches!(
                reader.encrypt_name(other),
                Err(PrivacyError::OutsidePath)
            ));
            assert!(matches!(
                reader.content_key_for(other, 0),
                Err(PrivacyError::OutsidePath)
            ));
            let enc_other = owner.encrypt_name(other).expect("enc other");
            assert!(matches!(
                reader.decrypt_name(enc_other.as_bytes()),
                Err(PrivacyError::OutsidePath)
            ));
            assert_eq!(reader.decrypt_listed_name(enc_other.as_bytes()), None);
        }
    }

    // a name outside the folder is refused, also one sharing its prefix bytes
    #[test]
    fn outside_path() {
        let tape = Address::new_unique();
        let owner = owner_for(tape, TAPE_NUMBER, TAPE_REWIND_COUNT, 0);
        let folder = folder_reader(tape, 0);
        let stored_outside = owner.encrypt_name(OUTSIDE).expect("encrypt");

        assert!(matches!(
            folder.encrypt_name(OUTSIDE),
            Err(PrivacyError::OutsidePath)
        ));
        assert!(matches!(
            folder.content_key(OUTSIDE),
            Err(PrivacyError::OutsidePath)
        ));
        assert!(matches!(
            folder.encrypt_name(b""),
            Err(PrivacyError::OutsidePath)
        ));
        assert!(matches!(
            folder.decrypt_name(stored_outside.as_bytes()),
            Err(PrivacyError::OutsidePath)
        ));
    }

    // listed names decrypt only within scope and ignore plain/foreign entries
    #[test]
    fn listed_names() {
        let tape = Address::new_unique();
        let owner = owner_for(tape, TAPE_NUMBER, TAPE_REWIND_COUNT, 0);
        let folder = folder_reader(tape, 0);
        let stored = owner.encrypt_name(FILE).expect("encrypt");
        let outside = owner.encrypt_name(OUTSIDE).expect("encrypt outside");
        let foreign = owner_key(0).encrypt_name(FILE).expect("other tape");

        assert_eq!(
            owner.decrypt_listed_name(stored.as_bytes()),
            Some(FILE.to_vec())
        );
        assert_eq!(
            folder.decrypt_listed_name(stored.as_bytes()),
            Some(FILE.to_vec())
        );
        assert_eq!(folder.decrypt_listed_name(outside.as_bytes()), None);

        for plain in [FILE, b"top.txt", b"/", b"", foreign.as_bytes()] {
            assert_eq!(owner.decrypt_listed_name(plain), None);
            assert_eq!(folder.decrypt_listed_name(plain), None);
        }
    }

    // an encrypted name past the chain's name limit is refused
    #[test]
    fn name_too_long() {
        let key = owner_key(0);
        let long = vec![b'a'; MAX_NAME_BYTES];

        let refused = key.encrypt_name(&long);

        assert!(matches!(
            refused,
            Err(PrivacyError::NameTooLong { length })
                if length > MAX_NAME_BYTES
        ));
    }

    // two tapes under one encryption key give two stored names
    #[test]
    fn tape_bound() {
        let first = owner_key(0);
        let second = owner_key(0);

        assert_ne!(
            first.encrypt_name(FILE).expect("first"),
            second.encrypt_name(FILE).expect("second")
        );
    }

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        assert_eq!(format!("{:?}", owner_key(0)), "ReadKey(redacted)");
    }
}
