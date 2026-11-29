//! Object-layer projection rules shared by replay and node indexes.

use crate::track::blob::BlobEncoding;
use crate::track::types::CompressedTrack;
use tape_crypto::Hash;

/// Return the object ETag for a materialized track.
///
/// Coded tracks use the erasure commitment; inline tracks use the value hash
/// authenticated in the compressed track state.
pub fn object_etag(track: &CompressedTrack, blob: Option<&BlobEncoding>) -> Hash {
    blob.map(|blob| blob.commitment)
        .unwrap_or(track.value_hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::MAX_GROUP_SIZE;
    use crate::spooler::VirtualGroup;
    use crate::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use crate::types::{StorageUnits, StripeCount};
    use tape_crypto::address::Address;

    fn track(value_hash: Hash) -> CompressedTrack {
        CompressedTrack {
            tape: Address::from([1u8; 32]),
            tape_number: 1u64.into(),
            track_number: 1u64.into(),
            size: StorageUnits::from_bytes(17),
            group: VirtualGroup::from(0),
            key_hash: Hash::from([2u8; 32]),
            value_hash,
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        }
    }

    #[test]
    fn inline_etag_uses_value_hash() {
        let value_hash = Hash::from([3u8; 32]);
        assert_eq!(object_etag(&track(value_hash), None), value_hash);
    }

    #[test]
    fn coded_etag_uses_blob_commitment() {
        let value_hash = Hash::from([3u8; 32]);
        let commitment = Hash::from([4u8; 32]);
        let blob = BlobEncoding {
            size: StorageUnits::from_bytes(17),
            commitment,
            stripe_size: StorageUnits::from_bytes(8),
            stripe_count: StripeCount(1),
            leaves: [Hash::default(); MAX_GROUP_SIZE],
        };

        assert_eq!(object_etag(&track(value_hash), Some(&blob)), commitment);
    }
}
