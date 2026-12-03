//! The two independent path-key trees of a tape: static names and versioned content
//!
//! `NamesPathKey` derives folder/file name encryption keys and never rotates,
//! keeping directory layout, listings, and overwrites intact across revocations.
//! `ContentPathKey` derives per-object encryption keys and rotates across
//! every `(tape_number, tape_rewind_count, encryption_index)` tuple.

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::keys::derive::derive_key;
use crate::keys::errors::KeyError;
use crate::keys::names_key::NamesKey;
use crate::object::content_key::ContentKey;

/// A path key is this many bytes
pub const PATH_KEY_BYTES: usize = 32;

/// A name splits into parts on this byte
pub const SEPARATOR: u8 = b'/';

/// HKDF info for a child names path key, ahead of the part's plain bytes
pub const NAMES_CHILD_LABEL: &[u8] = b"tapedrive/privacy/v1/names-child";

/// HKDF info for the key that encrypts the names directly inside a folder
pub const NAMES_LABEL: &[u8] = b"tapedrive/privacy/v1/names";

/// HKDF info for a child content path key, ahead of the part's plain bytes
pub const CONTENT_CHILD_LABEL: &[u8] = b"tapedrive/privacy/v1/content-child";

/// HKDF info for the object encryption key of the object at a path
pub const FILE_LABEL: &[u8] = b"tapedrive/privacy/v1/file";

/// Static path key for encrypting and decrypting names under one folder
///
/// Never rotates for a given tape address.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct NamesPathKey([u8; PATH_KEY_BYTES]);

impl NamesPathKey {
    /// Wrap the bytes of a names path key
    pub fn new(bytes: [u8; PATH_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; PATH_KEY_BYTES] {
        &self.0
    }

    /// Derive the names path key one part further down
    ///
    /// A part that holds `/` is refused, since no name reaches such a key.
    pub fn child(&self, part: &[u8]) -> Result<NamesPathKey, KeyError> {
        if part.contains(&SEPARATOR) {
            return Err(KeyError::Separator);
        }

        let derived = derive_key(&self.0, NAMES_CHILD_LABEL, part)?;

        Ok(NamesPathKey(*derived))
    }

    /// Derive the names path key of a name under this path
    ///
    /// The name splits on `/` and every part takes one step, empty parts
    /// included. An empty name gives this key back.
    pub fn descend(&self, name: &[u8]) -> Result<NamesPathKey, KeyError> {
        let mut key = NamesPathKey(self.0);
        if name.is_empty() {
            return Ok(key);
        }

        for part in name.split(is_separator) {
            key = key.child(part)?;
        }

        Ok(key)
    }

    /// Derive the key that encrypts the names directly inside this folder
    pub fn names_key(&self) -> Result<NamesKey, KeyError> {
        let derived = derive_key(&self.0, NAMES_LABEL, &[])?;

        Ok(NamesKey::new(*derived))
    }
}

impl fmt::Debug for NamesPathKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NamesPathKey(redacted)")
    }
}

/// Indexed path key for deriving object encryption keys at or under one path
///
/// Bound to `(tape, tape_number, tape_rewind_count, encryption_index)`.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct ContentPathKey([u8; PATH_KEY_BYTES]);

impl ContentPathKey {
    /// Wrap the bytes of a content path key
    pub fn new(bytes: [u8; PATH_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; PATH_KEY_BYTES] {
        &self.0
    }

    /// Derive the content path key one part further down
    ///
    /// A part that holds `/` is refused, since no name reaches such a key.
    pub fn child(&self, part: &[u8]) -> Result<ContentPathKey, KeyError> {
        if part.contains(&SEPARATOR) {
            return Err(KeyError::Separator);
        }

        let derived = derive_key(&self.0, CONTENT_CHILD_LABEL, part)?;

        Ok(ContentPathKey(*derived))
    }

    /// Derive the content path key of a name under this path
    ///
    /// The name splits on `/` and every part takes one step, empty parts
    /// included. An empty name gives this key back.
    pub fn descend(&self, name: &[u8]) -> Result<ContentPathKey, KeyError> {
        let mut key = ContentPathKey(self.0);
        if name.is_empty() {
            return Ok(key);
        }

        for part in name.split(is_separator) {
            key = key.child(part)?;
        }

        Ok(key)
    }

    /// Derive the object encryption key of the object at this path
    pub fn content_key(&self) -> Result<ContentKey, KeyError> {
        let derived = derive_key(&self.0, FILE_LABEL, &[])?;

        Ok(ContentKey::new(*derived))
    }
}

impl fmt::Debug for ContentPathKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ContentPathKey(redacted)")
    }
}

/// Report whether a byte splits a name into parts
pub fn is_separator(byte: &u8) -> bool {
    *byte == SEPARATOR
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names_top() -> NamesPathKey {
        NamesPathKey::new([0x21; PATH_KEY_BYTES])
    }

    fn content_top() -> ContentPathKey {
        ContentPathKey::new([0x21; PATH_KEY_BYTES])
    }

    // a name's key is one child step per part in both trees
    #[test]
    fn descend_steps() {
        let n_stepped = names_top()
            .child(b"photos")
            .expect("step")
            .child(b"2024")
            .expect("step")
            .child(b"a.jpg")
            .expect("step");
        let n_walked = names_top().descend(b"photos/2024/a.jpg").expect("walk");

        let c_stepped = content_top()
            .child(b"photos")
            .expect("step")
            .child(b"2024")
            .expect("step")
            .child(b"a.jpg")
            .expect("step");
        let c_walked = content_top().descend(b"photos/2024/a.jpg").expect("walk");

        assert_eq!(n_walked.as_bytes(), n_stepped.as_bytes());
        assert_eq!(c_walked.as_bytes(), c_stepped.as_bytes());
        // separate child labels mean identical seeds diverge immediately
        assert_ne!(n_walked.as_bytes(), c_walked.as_bytes());
    }

    // an empty name gives the key itself
    #[test]
    fn empty_name() {
        assert_eq!(
            names_top().descend(b"").expect("walk").as_bytes(),
            names_top().as_bytes()
        );
        assert_eq!(
            content_top().descend(b"").expect("walk").as_bytes(),
            content_top().as_bytes()
        );
    }

    // empty parts take a step each, so slashes change the key
    #[test]
    fn empty_parts() {
        let plain = content_top().descend(b"a").expect("walk");
        let trailing = content_top().descend(b"a/").expect("walk");
        let leading = content_top().descend(b"/a").expect("walk");
        let doubled = content_top().descend(b"a//b").expect("walk");
        let single = content_top().descend(b"a/b").expect("walk");
        let stepped = plain.child(b"").expect("step");

        assert_eq!(trailing.as_bytes(), stepped.as_bytes());
        assert_ne!(trailing.as_bytes(), plain.as_bytes());
        assert_ne!(leading.as_bytes(), plain.as_bytes());
        assert_ne!(doubled.as_bytes(), single.as_bytes());
    }

    // a folder key reaches a name under it the same way the top key does
    #[test]
    fn from_folder() {
        let n_folder = names_top().descend(b"photos/2024").expect("folder");
        assert_eq!(
            n_folder.descend(b"a.jpg").expect("rel").as_bytes(),
            names_top().descend(b"photos/2024/a.jpg").expect("abs").as_bytes()
        );

        let c_folder = content_top().descend(b"photos/2024").expect("folder");
        assert_eq!(
            c_folder.descend(b"a.jpg").expect("rel").as_bytes(),
            content_top().descend(b"photos/2024/a.jpg").expect("abs").as_bytes()
        );
    }

    // the same part under two parents gives two keys
    #[test]
    fn per_parent() {
        let first = content_top().descend(b"a/x").expect("walk");
        let second = content_top().descend(b"b/x").expect("walk");

        assert_ne!(first.as_bytes(), second.as_bytes());
    }

    // derived keys differ from their parent and each other
    #[test]
    fn separated() {
        let n = names_top();
        let names = n.names_key().expect("names");
        let n_child = n.child(b"names").expect("child");
        assert_ne!(n_child.as_bytes(), n.as_bytes());
        assert_ne!(names.as_bytes()[..PATH_KEY_BYTES], n_child.as_bytes()[..]);

        let c = content_top();
        let content = c.content_key().expect("content");
        let c_child = c.child(b"file").expect("child");
        assert_ne!(content.as_bytes(), c.as_bytes());
        assert_ne!(c_child.as_bytes(), c.as_bytes());
        assert_ne!(content.as_bytes(), c_child.as_bytes());
    }

    // a single step refuses a part that holds a separator
    #[test]
    fn separator() {
        assert_eq!(names_top().child(b"a/b").err(), Some(KeyError::Separator));
        assert_eq!(names_top().child(b"/").err(), Some(KeyError::Separator));
        assert_eq!(content_top().child(b"a/b").err(), Some(KeyError::Separator));
        assert_eq!(content_top().child(b"/").err(), Some(KeyError::Separator));
    }

    // an object's encryption key depends on its whole path
    #[test]
    fn content_per_path() {
        let first = content_top()
            .descend(b"a/x")
            .expect("walk")
            .content_key()
            .expect("content");
        let second = content_top()
            .descend(b"b/x")
            .expect("walk")
            .content_key()
            .expect("content");

        assert_ne!(first.as_bytes(), second.as_bytes());
    }

    // the debug forms show no key byte
    #[test]
    fn redacted_debug() {
        assert_eq!(format!("{:?}", names_top()), "NamesPathKey(redacted)");
        assert_eq!(format!("{:?}", content_top()), "ContentPathKey(redacted)");
    }
}
