//! The caller's bytes sealed at the front of a file

use crate::file::TAG_BYTES;

/// A caller keeps this many bytes of its own in the sealed metadata
pub const METADATA_BYTES: usize = 8;

/// The sealed metadata follows the fixed header and is this many bytes
pub const SEALED_METADATA_BYTES: usize = METADATA_BYTES + TAG_BYTES;

/// The caller's own bytes, sealed at the front of a file
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Metadata(pub [u8; METADATA_BYTES]);
