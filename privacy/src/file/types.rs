//! The lengths and offsets of a file, in plaintext bytes and in stored bytes

/// The plaintext bytes in a payload or in one of its segments
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlaintextLength(pub u64);

/// A byte position in a payload, counted from its first plaintext byte
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlaintextOffset(pub u64);

/// A whole encrypted file takes up this many bytes in storage
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredLength(pub u64);

/// A byte position in an encrypted file, counted from its first stored byte
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredOffset(pub u64);
