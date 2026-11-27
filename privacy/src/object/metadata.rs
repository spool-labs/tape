//! The caller's bytes, encrypted at the front of an object

use core::mem::size_of;

use tape_core::types::ContentType;

use crate::object::TAG_BYTES;

/// A caller keeps this many bytes of its own in the encrypted metadata
pub const METADATA_BYTES: usize = 8;

/// The encrypted metadata follows the fixed header and is this many bytes
pub const ENCRYPTED_METADATA_BYTES: usize = METADATA_BYTES + TAG_BYTES;

/// The metadata starts with the content type, in this many bytes
pub const CONTENT_TYPE_BYTES: usize = size_of::<u16>();

/// The caller's own bytes, encrypted at the front of an object
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Metadata(pub [u8; METADATA_BYTES]);

/// Pack a content type into the metadata an object encrypts at its front
pub fn to_metadata(content_type: ContentType) -> Metadata {
    let packed = u16::from(content_type).to_le_bytes();
    let mut metadata = [0u8; METADATA_BYTES];
    metadata[..CONTENT_TYPE_BYTES].copy_from_slice(&packed);

    Metadata(metadata)
}

/// Read the content type an object encrypted at its front
///
/// A value this build has no type for reads as unknown.
pub fn to_content_type(metadata: Metadata) -> ContentType {
    let mut packed = [0u8; CONTENT_TYPE_BYTES];
    packed.copy_from_slice(&metadata.0[..CONTENT_TYPE_BYTES]);
    let packed = u16::from_le_bytes(packed);

    ContentType::try_from(packed).unwrap_or(ContentType::Unknown)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REST_BYTES: usize = METADATA_BYTES - CONTENT_TYPE_BYTES;

    // the metadata holds the content type as two little-endian bytes, then
    // zeros
    #[test]
    fn layout() {
        let metadata = to_metadata(ContentType::TextPlain);
        let packed = u16::from(ContentType::TextPlain).to_le_bytes();
        let unknown = to_content_type(Metadata([0xFF; METADATA_BYTES]));

        assert_eq!(metadata.0[..CONTENT_TYPE_BYTES], packed);
        assert_eq!(metadata.0[CONTENT_TYPE_BYTES..], [0u8; REST_BYTES]);
        assert_eq!(to_content_type(metadata), ContentType::TextPlain);
        assert_eq!(unknown, ContentType::Unknown);
    }
}
