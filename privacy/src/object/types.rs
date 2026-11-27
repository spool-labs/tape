//! The lengths and offsets of an object, and the plain facts in its head

use tape_core::types::{ContentType, StorageUnits};

/// The plaintext bytes in a payload or in one of its segments
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlaintextLength(pub u64);

/// A byte position in a payload, counted from its first plaintext byte
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlaintextOffset(pub u64);

/// A whole encrypted object takes up this many bytes in storage
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncryptedLength(pub u64);

/// A byte position in an encrypted object, counted from its first byte
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncryptedOffset(pub u64);

/// The plain size and the content type of a private object
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlainObjectMeta {
    /// The size of the plaintext
    pub size: StorageUnits,
    /// The content type encrypted inside the object
    pub content_type: ContentType,
}
