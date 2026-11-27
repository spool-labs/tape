//! The key of one path, which serves the object there and the folder under it

use core::fmt;

use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::keys::derive::derive_key;
use crate::keys::errors::KeyError;
use crate::keys::names_key::NamesKey;
use crate::keys::share_path_key::SharePathKey;
use crate::object::content_key::ContentKey;

/// A path key is this many bytes
pub const PATH_KEY_BYTES: usize = 32;

/// A name splits into parts on this byte
pub const SEPARATOR: u8 = b'/';

/// HKDF info for a child path key, ahead of the part's plain bytes
pub const CHILD_LABEL: &[u8] = b"tapedrive/privacy/v1/child";

/// HKDF info for the key that encrypts the names inside a folder
pub const NAMES_LABEL: &[u8] = b"tapedrive/privacy/v1/names";

/// HKDF info for the content key of the object at a path
pub const FILE_LABEL: &[u8] = b"tapedrive/privacy/v1/file";

/// HKDF info for the key that encrypts the plain path in a share file
pub const SHARE_PATH_LABEL: &[u8] = b"tapedrive/privacy/v1/share-path";

/// The key of one path: it decrypts the object there and everything under it
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct PathKey([u8; PATH_KEY_BYTES]);

impl PathKey {
    /// Wrap the bytes of a path key, for a reader who got them in a share file
    pub fn new(bytes: [u8; PATH_KEY_BYTES]) -> Self {
        Self(bytes)
    }

    /// The raw key bytes
    pub fn as_bytes(&self) -> &[u8; PATH_KEY_BYTES] {
        &self.0
    }

    /// Derive the path key one part further down
    ///
    /// A part that holds `/` is refused, since no name reaches such a key.
    pub fn child(&self, part: &[u8]) -> Result<PathKey, KeyError> {
        if part.contains(&SEPARATOR) {
            return Err(KeyError::Separator);
        }

        let derived = derive_key(&self.0, CHILD_LABEL, part)?;

        Ok(PathKey(*derived))
    }

    /// Derive the path key of a name under this path
    ///
    /// The name splits on `/` and every part takes one step, empty parts
    /// included. An empty name gives this key back.
    pub fn descend(&self, name: &[u8]) -> Result<PathKey, KeyError> {
        let mut key = PathKey(self.0);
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

    /// Derive the content key of the object at this path
    pub fn content_key(&self) -> Result<ContentKey, KeyError> {
        let derived = derive_key(&self.0, FILE_LABEL, &[])?;

        Ok(ContentKey::new(*derived))
    }

    /// Derive the key that encrypts this path's plain name in a share file
    pub fn share_path_key(&self) -> Result<SharePathKey, KeyError> {
        let derived = derive_key(&self.0, SHARE_PATH_LABEL, &[])?;

        Ok(SharePathKey::new(*derived))
    }
}

impl fmt::Debug for PathKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PathKey(redacted)")
    }
}

/// Report whether a byte splits a name into parts
pub fn is_separator(byte: &u8) -> bool {
    *byte == SEPARATOR
}

#[cfg(test)]
mod tests {
    use super::*;

    fn top() -> PathKey {
        PathKey::new([0x21; PATH_KEY_BYTES])
    }

    // a name's key is one child step per part
    #[test]
    fn descend_steps() {
        let photos = top().child(b"photos").expect("step");
        let year = photos.child(b"2024").expect("step");
        let stepped = year.child(b"a.jpg").expect("step");

        let walked = top().descend(b"photos/2024/a.jpg").expect("walk");

        assert_eq!(walked.as_bytes(), stepped.as_bytes());
    }

    // an empty name gives the key itself, so a write with no name uses it
    #[test]
    fn empty_name() {
        let walked = top().descend(b"").expect("walk");

        assert_eq!(walked.as_bytes(), top().as_bytes());
    }

    // empty parts take a step each, so slashes change the key
    #[test]
    fn empty_parts() {
        let plain = top().descend(b"a").expect("walk");
        let trailing = top().descend(b"a/").expect("walk");
        let leading = top().descend(b"/a").expect("walk");
        let doubled = top().descend(b"a//b").expect("walk");
        let single = top().descend(b"a/b").expect("walk");
        let stepped = plain.child(b"").expect("step");

        assert_eq!(trailing.as_bytes(), stepped.as_bytes());
        assert_ne!(trailing.as_bytes(), plain.as_bytes());
        assert_ne!(leading.as_bytes(), plain.as_bytes());
        assert_ne!(doubled.as_bytes(), single.as_bytes());
    }

    // a folder key reaches a name under it the same way the top key does
    #[test]
    fn from_folder() {
        let folder = top().descend(b"photos/2024").expect("folder");

        let relative = folder.descend(b"a.jpg").expect("relative");
        let absolute = top().descend(b"photos/2024/a.jpg").expect("absolute");

        assert_eq!(relative.as_bytes(), absolute.as_bytes());
    }

    // the same part under two parents gives two keys
    #[test]
    fn per_parent() {
        let first = top().descend(b"a/x").expect("walk");
        let second = top().descend(b"b/x").expect("walk");

        assert_ne!(first.as_bytes(), second.as_bytes());
    }

    // the keys that come from one path key all differ from it and each other
    #[test]
    fn separated() {
        let key = top();
        let names = key.names_key().expect("names");
        let content = key.content_key().expect("content");
        let share = key.share_path_key().expect("share");
        let child = key.child(b"names").expect("child");

        assert_ne!(content.as_bytes(), key.as_bytes());
        assert_ne!(child.as_bytes(), key.as_bytes());
        assert_ne!(content.as_bytes(), child.as_bytes());
        assert_ne!(names.as_bytes()[..PATH_KEY_BYTES], content.as_bytes()[..]);
        assert_ne!(names.as_bytes()[..PATH_KEY_BYTES], child.as_bytes()[..]);
        assert_ne!(names.as_bytes(), share.as_bytes());
    }

    // a single step refuses a part that holds a separator
    #[test]
    fn separator() {
        let stepped = top().child(b"a/b");
        let lone = top().child(b"/");

        assert_eq!(stepped.err(), Some(KeyError::Separator));
        assert_eq!(lone.err(), Some(KeyError::Separator));
    }

    // an object's content key depends on its whole path
    #[test]
    fn content_per_path() {
        let first = top().descend(b"a/x").expect("walk");
        let second = top().descend(b"b/x").expect("walk");

        let first = first.content_key().expect("content");
        let second = second.content_key().expect("content");

        assert_ne!(first.as_bytes(), second.as_bytes());
    }

    // the debug form shows no key byte
    #[test]
    fn redacted_debug() {
        assert_eq!(format!("{:?}", top()), "PathKey(redacted)");
    }
}
