//! Cuts a stream into chunk tracks: their count, offsets, sizes, entries and name

use tape_core::prelude::ErasureCode;
use tape_core::share::{to_marker_name, MARKER_NAME_BYTES};
use tape_core::types::{StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::hash::hash;

use crate::error::TapedriveError;

use super::error::StreamError;
use super::manifest::{max_track_size, ChunkEntry};

/// Validate stream-level input before any track writes begin.
pub(crate) fn validate_stream_size(size: StorageUnits) -> Result<(), StreamError> {
    if size.is_zero() {
        return Err(StreamError::InvalidInput(
            "empty streams are not supported".into(),
        ));
    }

    Ok(())
}

/// The name a stream's chunk tracks are written under
///
/// It is the marker name of the stream's file track, whose key is the hash
/// of the stream's name. A stream with no name has no key before its chunks
/// are written, so its caller gives it a hidden name first.
pub(crate) fn to_chunk_name(name: &[u8]) -> Result<[u8; MARKER_NAME_BYTES], TapedriveError> {
    if name.is_empty() {
        return Err(TapedriveError::InvalidArgument(
            "a stream with no name is written from memory or from a file on disk".into(),
        ));
    }

    Ok(to_marker_name(hash(name)))
}

/// Compute the number of chunks required for a stream.
pub(crate) fn chunk_count_for_size(
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<TrackNumber, StreamError> {
    let chunk_count = size.to_bytes().div_ceil(full_chunk_size(profile).to_bytes());
    Ok(TrackNumber(chunk_count))
}

/// The manifest entry for the chunk at `chunk_index`, stored as the given track.
pub(crate) fn chunk_entry(
    chunk_index: usize,
    chunk_count: TrackNumber,
    total_size: StorageUnits,
    profile: ErasureCode,
    track: Address,
) -> Result<ChunkEntry, StreamError> {
    Ok(ChunkEntry {
        track,
        offset: chunk_offset(chunk_index, profile)?,
        size: chunk_size(chunk_index, chunk_count, total_size, profile)?,
    })
}

/// Return the stored byte size for a chunk at the given index.
pub(crate) fn chunk_size(
    chunk_index: usize,
    chunk_count: TrackNumber,
    total_size: StorageUnits,
    profile: ErasureCode,
) -> Result<StorageUnits, StreamError> {
    if chunk_index + 1 == chunk_count.as_usize() {
        let offset = chunk_offset(chunk_index, profile)?;
        total_size
            .checked_sub(offset)
            .ok_or_else(|| StreamError::InvalidInput("stream size underflow".into()))
    } else {
        Ok(full_chunk_size(profile))
    }
}

/// Bytes in every chunk track but the last: the largest track the profile allows.
pub(crate) fn full_chunk_size(profile: ErasureCode) -> StorageUnits {
    StorageUnits::from_bytes(max_track_size(profile) as u64)
}

/// Return the byte offset for a chunk index.
fn chunk_offset(chunk_index: usize, profile: ErasureCode) -> Result<StorageUnits, StreamError> {
    let chunk_index = u64::try_from(chunk_index)
        .map_err(|_| StreamError::InvalidInput("stream has too many chunks".into()))?;
    let offset = chunk_index
        .checked_mul(full_chunk_size(profile).to_bytes())
        .ok_or_else(|| StreamError::InvalidInput("stream size overflow".into()))?;
    Ok(StorageUnits::from_bytes(offset))
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_crypto::Hash;

    use crate::stream::manifest::{build_manifest, ChunkManifest};
    use crate::testing::entries;
    use crate::track::write::UNNAMED_TRACK;

    use super::*;

    // a small profile splits the same stream into more, smaller chunk tracks
    #[test]
    fn small_profile_chunks() {
        let size = StorageUnits::from_bytes(100_000_000);
        let small = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let chunk = full_chunk_size(small);

        let tapenet = chunk_count_for_size(size, TAPENET_PROFILE).expect("tapenet count");
        let count = chunk_count_for_size(size, small).expect("small count");
        let entries = entries(count, size, small);
        let manifest = build_manifest(Hash::default(), size, entries, small).expect("manifest");

        assert_eq!(tapenet, TrackNumber(2));
        assert_eq!(count, TrackNumber(4));
        assert_eq!(manifest.chunk_size, chunk);
        assert_eq!(manifest.chunks[1].offset, chunk);
        assert_eq!(
            manifest.chunks[3].size,
            StorageUnits::from_bytes(100_000_000 - 3 * chunk.to_bytes())
        );

        let bytes = manifest.to_bytes().expect("serialize manifest");
        assert_eq!(ChunkManifest::from_bytes(&bytes, small).expect("valid manifest"), manifest);
    }

    // a private stream's chunks take the marker name of the file, and every other chunk stays unnamed
    #[test]
    fn chunk_names() {
        let name = b"stored/name";

        let chunk = to_chunk_name(name).expect("chunk name");
        let unnamed = to_chunk_name(UNNAMED_TRACK);

        assert_eq!(chunk, to_marker_name(hash(name)));
        assert!(matches!(unnamed, Err(TapedriveError::InvalidArgument(_))));
    }

    // empty streams are rejected before chunk planning.
    #[test]
    fn empty_stream() {
        let error = validate_stream_size(StorageUnits::zero()).expect_err("empty stream should fail");

        match error {
            StreamError::InvalidInput(message) => {
                assert_eq!(message, "empty streams are not supported");
            }
            other => panic!("expected empty stream error, got {other}"),
        }
    }
}
