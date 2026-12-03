//! Chunk manifest for multi-track stream storage.
//!
//! When a byte stream exceeds the single-track size limit, the SDK splits it
//! into chunks stored across multiple tracks. A manifest track is written last
//! so the original stream can be reconstructed during reads.
//!
//! This file holds the manifest's format and the write of the manifest track:
//! it stores the track, new or resumed, and certifies it.

use serde::{Deserialize, Serialize};
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_core::encoding::ErasureCode;
use tape_core::object::object_etag;
use tape_core::prelude::CompressedTrack;
use tape_core::track::data::{KeyInput, KeyInputSlice, TrackObjectInfo};
use tape_core::track::TRACK_TREE_HEIGHT;
use tape_core::types::{ContentType, StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::hash::HASH_BYTES;
use tape_crypto::Hash;
use tape_protocol::Api;
use tape_protocol::api::{CertifyRes, SLICE_BYTES_LIMIT};
use tape_rpc::Rpc;
use tape_slicer::{stripe_chunk_len, SliceMetadata, STRIPE_CAP};

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::tapedrive::Tapedrive;
use crate::track::certify::certify_with_retry;
use crate::track::plan::{encode_blob, plan_blob, UploadPlan};
use crate::track::register::{inline_write_fits, register_coded, register_inline};
use crate::track::resume::TapeContents;
use crate::track::upload::upload_with_retry;

use super::error::{stream_error, StreamError};
use super::layout::full_chunk_size;
use super::receipt::StreamReceipt;

/// Manifest format version.
pub const MANIFEST_VERSION: u8 = 1;

/// Ceiling on a direct coded track / stream chunk track, on every network.
///
/// 2^SUB_TREE_HEIGHT sample leaves of SUB_LEAF_BYTES, which is the largest
/// slice the sub-leaf commitment can cover. Tapenet's profile fits 70 MiB in
/// 10 MiB slices, so tapenet's largest track is this ceiling. A profile
/// with a smaller k gets less: see `max_track_size`.
pub const MAX_TRACK_SIZE: usize = 64 * 1024 * 1024;

/// Maximum track slots in one tape.
pub const MAX_TRACKS_PER_TAPE: u64 = 1_u64 << TRACK_TREE_HEIGHT;

/// Maximum data chunks in a single-tape stream.
///
/// One track is reserved for the manifest.
pub const MAX_SINGLE_TAPE_STREAM_CHUNKS: u64 = MAX_TRACKS_PER_TAPE - 1;

/// A manifest's encoding is this many bytes ahead of its chunk entries: the
/// version, three sizes, the `file_key_hash` and the entry count
const HEAD_BYTES: u64 = (size_of::<u8>() + 4 * size_of::<u64>() + HASH_BYTES) as u64;

/// One chunk entry of a manifest's encoding is this many bytes: the track
/// address, the offset and the size
const ENTRY_BYTES: u64 = (size_of::<Address>() + 2 * size_of::<u64>()) as u64;

/// Describes a byte stream stored across one or more tracks on a tape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub struct ChunkManifest {
    /// Format version for future evolution.
    pub version: u8,
    /// Original stream size in bytes.
    pub total_size: StorageUnits,
    /// Number of chunk tracks.
    pub chunk_count: TrackNumber,
    /// Bytes per chunk (the last chunk may be smaller).
    pub chunk_size: StorageUnits,
    /// The `key_hash` of the stream's file track, which every chunk track carries.
    pub file_key_hash: Hash,
    /// Ordered chunk entries.
    pub chunks: Vec<ChunkEntry>,
}

/// One chunk within a manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, SchemaRead, SchemaWrite)]
pub struct ChunkEntry {
    /// Address of the chunk's track.
    pub track: Address,
    /// Byte offset of this chunk in the original stream.
    pub offset: StorageUnits,
    /// Actual byte count stored in this chunk.
    pub size: StorageUnits,
}

impl ChunkManifest {
    /// Serialize to bytes using wincode.
    pub fn to_bytes(&self) -> Result<Vec<u8>, StreamError> {
        wincode::serialize(self).map_err(|error| StreamError::Manifest(error.to_string()))
    }

    /// Deserialize and validate from bytes using wincode.
    ///
    /// The profile gives the size of a full chunk. Every chunk but the last
    /// is one, so a manifest can't list small tracks. The bytes must end with
    /// the last entry.
    pub fn from_bytes(bytes: &[u8], profile: ErasureCode) -> Result<Self, StreamError> {
        let manifest: Self = wincode::deserialize(bytes)
            .map_err(|error| StreamError::Manifest(error.to_string()))?;
        manifest.validate(profile)?;

        // the decoder stops at the last entry, so bytes past it would pass unseen
        let encoded = HEAD_BYTES + ENTRY_BYTES * manifest.chunks.len() as u64;
        if bytes.len() as u64 != encoded {
            return Err(StreamError::Manifest(format!(
                "length mismatch: {} chunks encode to {encoded} bytes, got {}",
                manifest.chunks.len(),
                bytes.len()
            )));
        }

        Ok(manifest)
    }

    /// Whether a track of this size can be a manifest
    ///
    /// A manifest is its head and then one whole entry per chunk, so a track
    /// of any other size is plain bytes and needs no read to tell.
    pub fn is_size(size: StorageUnits) -> bool {
        let Some(entries) = size.to_bytes().checked_sub(HEAD_BYTES) else {
            return false;
        };
        let chunks = entries / ENTRY_BYTES;

        entries % ENTRY_BYTES == 0 && (1..=MAX_SINGLE_TAPE_STREAM_CHUNKS).contains(&chunks)
    }

    /// Check manifest invariants.
    fn validate(&self, profile: ErasureCode) -> Result<(), StreamError> {
        if self.version != MANIFEST_VERSION {
            return Err(StreamError::Manifest(format!(
                "unsupported manifest version: got {}, expected {MANIFEST_VERSION}",
                self.version
            )));
        }

        if self.chunk_count.as_usize() != self.chunks.len() {
            return Err(StreamError::Manifest(format!(
                "chunk_count mismatch: header says {}, but {} entries present",
                self.chunk_count,
                self.chunks.len()
            )));
        }

        if self.chunks.is_empty() {
            return Err(StreamError::Manifest("manifest has no chunks".into()));
        }

        let full = StorageUnits::from_bytes(max_track_size(profile) as u64);
        if self.chunk_size != full {
            return Err(StreamError::Manifest(format!(
                "chunk_size mismatch: a full chunk is {full}, header says {}",
                self.chunk_size
            )));
        }

        let mut expected_offset = StorageUnits::zero();
        for (chunk_index, entry) in self.chunks.iter().enumerate() {
            let is_short_last = chunk_index + 1 == self.chunks.len() && entry.size < full;
            if entry.size != full && !is_short_last {
                return Err(StreamError::Manifest(format!(
                    "chunk {chunk_index} size mismatch: only the last chunk can be under {full}, got {}",
                    entry.size
                )));
            }

            if entry.offset != expected_offset {
                return Err(StreamError::Manifest(format!(
                    "chunk {chunk_index} offset mismatch: expected {expected_offset}, got {}",
                    entry.offset
                )));
            }

            if entry.size.is_zero() {
                return Err(StreamError::Manifest(format!(
                    "chunk {chunk_index} has zero size",
                )));
            }

            expected_offset = expected_offset
                .checked_add(entry.size)
                .ok_or_else(|| StreamError::Manifest(format!("chunk {chunk_index} offset overflow")))?;
        }

        if expected_offset != self.total_size {
            return Err(StreamError::Manifest(format!(
                "total_size mismatch: chunks sum to {expected_offset}, header says {}",
                self.total_size
            )));
        }

        Ok(())
    }
}

/// A stream's stored manifest track, which may still need its certify
pub(crate) struct StoredManifest {
    pub(crate) written: CompressedTrack,
    pub(crate) receipts: Vec<CertifyRes>,
    etag: Hash,
}

/// Largest direct coded track / stream chunk track a network's profile allows.
///
/// A slice holds one chunk per stripe plus its metadata, and a node accepts
/// at most `SLICE_BYTES_LIMIT` per slice. Counting whole stripes at the
/// stripe cap keeps every smaller track inside that limit too.
pub fn max_track_size(profile: ErasureCode) -> usize {
    let chunk = stripe_chunk_len(profile, STRIPE_CAP, STRIPE_CAP);
    let stripes = (SLICE_BYTES_LIMIT - SliceMetadata::SIZE) / chunk;

    (stripes * STRIPE_CAP).min(MAX_TRACK_SIZE)
}

/// Maximum payload bytes for one stream stored on an otherwise empty tape.
pub fn max_single_tape_stream_size(profile: ErasureCode) -> u64 {
    max_track_size(profile) as u64 * MAX_SINGLE_TAPE_STREAM_CHUNKS
}

/// Write the manifest, or on a resume finish the one the tape already holds
#[allow(clippy::too_many_arguments)]
pub(crate) async fn finish_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    contents: Option<&TapeContents>,
    name: &[u8],
    content_type: ContentType,
    file_key_hash: Hash,
    size: StorageUnits,
    profile: ErasureCode,
    entries: Vec<ChunkEntry>,
) -> Result<StoredManifest, TapedriveError> {
    let key_input = to_file_key_input(name, content_type, size, file_key_hash);
    let manifest = build_manifest(file_key_hash, size, entries, profile).map_err(stream_error)?;
    let manifest_bytes = manifest.to_bytes().map_err(stream_error)?;

    match contents {
        Some(contents) => {
            ensure_stream_manifest(client, tape_key, contents, key_input, &manifest_bytes).await
        }
        None => store_manifest(client, tape_key, key_input, &manifest_bytes, None).await,
    }
}

pub(crate) async fn complete_stream<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    manifest: &StoredManifest,
) -> Result<StreamReceipt, TapedriveError> {
    let track = if manifest.written.is_certified() {
        manifest.written
    } else {
        certify_with_retry(
            client,
            tape_key,
            &manifest.written,
            Operation::WriteStream,
            &manifest.receipts,
        )
        .await?
    };
    Ok(StreamReceipt::from_manifest_track(&track, manifest.etag))
}

/// Build a chunk manifest from ordered entries.
pub(crate) fn build_manifest(
    file_key_hash: Hash,
    total_size: StorageUnits,
    entries: Vec<ChunkEntry>,
    profile: ErasureCode,
) -> Result<ChunkManifest, StreamError> {
    let chunk_count = TrackNumber(
        u64::try_from(entries.len())
            .map_err(|_| StreamError::InvalidInput("stream has too many chunks".into()))?,
    );

    Ok(ChunkManifest {
        version: MANIFEST_VERSION,
        total_size,
        chunk_count,
        chunk_size: full_chunk_size(profile),
        file_key_hash,
        chunks: entries,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ManifestWriteMode {
    Inline,
    Coded,
}

/// Give the key input of a stream's file track: its name, or the `key_hash` its writer gives when it has none
fn to_file_key_input(
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    file_key_hash: Hash,
) -> KeyInput {
    if name.is_empty() {
        return KeyInput::Value(Some(file_key_hash));
    }

    KeyInput::Name(TrackObjectInfo {
        name: name.to_vec(),
        content_type,
        logical_size: size,
    })
}

/// Finish the manifest track when the tape already holds it, else write it.
///
/// The manifest lists each chunk's track, so a stream resumed onto the same
/// chunks gives the same manifest bytes and the same content address.
async fn ensure_stream_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    contents: &TapeContents,
    key_input: KeyInput,
    manifest_bytes: &[u8],
) -> Result<StoredManifest, TapedriveError> {
    let tape = tape_key.address();
    let flags = client.write_options.flags;

    match manifest_write_mode(key_input.as_slice(), manifest_bytes) {
        ManifestWriteMode::Inline => {
            let held = contents.find_inline(tape, key_input.as_slice(), manifest_bytes, flags)?;
            let Some(existing) = held else {
                return store_manifest(client, tape_key, key_input, manifest_bytes, None).await;
            };
            // Inline tracks certify at register, so one found is complete.
            Ok(StoredManifest {
                written: existing,
                receipts: Vec::new(),
                etag: object_etag(&existing, None),
            })
        }
        ManifestWriteMode::Coded => {
            let plan = encode_blob(client, manifest_bytes.to_vec(), Operation::WriteStream).await?;
            let held = contents.find_coded(tape, key_input.as_slice(), &plan, flags)?;
            let Some(existing) = held else {
                return store_manifest(client, tape_key, key_input, manifest_bytes, Some(plan))
                    .await;
            };
            let receipts = if existing.is_certified() {
                Vec::new()
            } else {
                upload_with_retry(client, tape_key, &existing, &plan, Operation::WriteStream)
                    .await?
            };
            Ok(StoredManifest {
                etag: object_etag(&existing, Some(&plan_blob(&plan))),
                written: existing,
                receipts,
            })
        }
    }
}

/// Store the manifest inline when the transaction stays small; otherwise upload it as a blob.
///
/// `plan` is the encode of the manifest bytes, when the caller already ran it.
async fn store_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    key_input: KeyInput,
    manifest_bytes: &[u8],
    plan: Option<UploadPlan>,
) -> Result<StoredManifest, TapedriveError> {
    if manifest_write_mode(key_input.as_slice(), manifest_bytes) == ManifestWriteMode::Inline {
        let written = register_inline(
            client,
            tape_key,
            key_input,
            manifest_bytes,
            Operation::WriteStream,
            client.write_options.flags,
        )
        .await?;
        return Ok(StoredManifest {
            etag: object_etag(&written, None),
            written,
            receipts: Vec::new(),
        });
    }

    let plan = match plan {
        Some(plan) => plan,
        None => encode_blob(client, manifest_bytes.to_vec(), Operation::WriteStream).await?,
    };
    let (written, plan) = register_coded(
        client,
        tape_key,
        key_input,
        plan,
        Operation::WriteStream,
        client.write_options.flags,
    )
    .await?;
    let receipts =
        upload_with_retry(client, tape_key, &written, &plan, Operation::WriteStream).await?;
    Ok(StoredManifest {
        etag: object_etag(&written, Some(&plan_blob(&plan))),
        written,
        receipts,
    })
}

fn manifest_write_mode(key_input: KeyInputSlice<'_>, manifest_bytes: &[u8]) -> ManifestWriteMode {
    if inline_write_fits(key_input, manifest_bytes.len()) {
        ManifestWriteMode::Inline
    } else {
        ManifestWriteMode::Coded
    }
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::prelude::CompressedTrack;
    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::data::{get_key_hash, BlobDataSlice};
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState};
    use tape_core::types::TapeNumber;
    use tape_crypto::hash::hash;

    use crate::keys::tape_key::TapeKey;
    use crate::testing::{entries, manifest_client};
    use crate::track::plan::content_etag_named;
    use crate::track::write::UNNAMED_TRACK;

    use super::*;

    fn sample_manifest(chunk_count: usize) -> ChunkManifest {
        let chunks: Vec<ChunkEntry> = (0..chunk_count)
            .map(|chunk_index| ChunkEntry {
                track: Address::new_unique(),
                offset: StorageUnits::from_bytes(chunk_index as u64 * MAX_TRACK_SIZE as u64),
                size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
            })
            .collect();

        ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: StorageUnits::from_bytes(chunk_count as u64 * MAX_TRACK_SIZE as u64),
            chunk_count: TrackNumber(chunk_count as u64),
            chunk_size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
            file_key_hash: Hash::from([0xAB; 32]),
            chunks,
        }
    }

    // wincode roundtrips a valid manifest.
    #[test]
    fn roundtrip() {
        let manifest = sample_manifest(16);
        let bytes = manifest.to_bytes().expect("serialize manifest");
        let recovered = ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).expect("deserialize manifest");
        assert_eq!(manifest, recovered);
    }

    // single-chunk manifests preserve their single entry.
    #[test]
    fn single() {
        let manifest = sample_manifest(1);
        let bytes = manifest.to_bytes().expect("serialize manifest");
        let recovered = ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).expect("deserialize manifest");
        assert_eq!(recovered.chunk_count, TrackNumber(1));
        assert_eq!(recovered.chunks.len(), 1);
    }

    // large manifests still fit inside one blob track.
    #[test]
    fn max() {
        let manifest = sample_manifest(65_535);
        let bytes = manifest.to_bytes().expect("serialize manifest");
        assert!(bytes.len() < 4 * 1024 * 1024, "manifest should fit in a single blob track");
        let recovered = ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).expect("deserialize manifest");
        assert_eq!(recovered.chunk_count, TrackNumber(65_535));
    }

    // a short final chunk survives manifest validation.
    #[test]
    fn smaller() {
        let total_size = StorageUnits::from_bytes(MAX_TRACK_SIZE as u64 * 3 + 1000);
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size,
            chunk_count: TrackNumber(4),
            chunk_size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
            file_key_hash: Hash::from([0xCD; 32]),
            chunks: vec![
                ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::zero(),
                    size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
                },
                ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
                    size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
                },
                ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::from_bytes(2 * MAX_TRACK_SIZE as u64),
                    size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
                },
                ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::from_bytes(3 * MAX_TRACK_SIZE as u64),
                    size: StorageUnits::from_bytes(1000),
                },
            ],
        };

        let bytes = manifest.to_bytes().expect("serialize manifest");
        let recovered = ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).expect("deserialize manifest");
        assert_eq!(recovered.chunks[3].size, StorageUnits::from_bytes(1000));
    }

    // bytes past the last entry are refused, and so is a manifest cut short
    #[test]
    fn exact_length() {
        let mut bytes = sample_manifest(3).to_bytes().expect("serialize manifest");
        assert!(ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).is_ok());

        bytes.push(0);
        assert!(ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).is_err());

        bytes.truncate(bytes.len() - 2);
        assert!(ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE).is_err());
    }

    // a track is manifest-sized when it holds the head and one to 65,535 whole entries
    #[test]
    fn manifest_sizes() {
        let size_of = |chunks: usize| {
            let bytes = sample_manifest(chunks).to_bytes().expect("serialize manifest");
            StorageUnits::from_bytes(bytes.len() as u64)
        };
        let one = size_of(1);
        let most = size_of(MAX_SINGLE_TAPE_STREAM_CHUNKS as usize);

        assert_eq!(one.to_bytes(), HEAD_BYTES + ENTRY_BYTES);
        assert!(ChunkManifest::is_size(one));
        assert!(ChunkManifest::is_size(size_of(2)));
        assert!(ChunkManifest::is_size(most));

        assert!(!ChunkManifest::is_size(StorageUnits::zero()));
        assert!(!ChunkManifest::is_size(StorageUnits::from_bytes(HEAD_BYTES)));
        assert!(!ChunkManifest::is_size(StorageUnits::from_bytes(one.to_bytes() + 1)));
        assert!(!ChunkManifest::is_size(StorageUnits::from_bytes(most.to_bytes() + ENTRY_BYTES)));
    }

    // a manifest can't list small tracks: every chunk but the last is a full one
    #[test]
    fn small_chunks_refused() {
        let full = MAX_TRACK_SIZE as u64;
        let manifest_of = |chunk_size: u64, sizes: &[u64]| {
            let mut offset = 0;
            let mut chunks = Vec::new();
            for size in sizes {
                chunks.push(ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::from_bytes(offset),
                    size: StorageUnits::from_bytes(*size),
                });
                offset += size;
            }
            let manifest = ChunkManifest {
                version: MANIFEST_VERSION,
                total_size: StorageUnits::from_bytes(offset),
                chunk_count: TrackNumber(sizes.len() as u64),
                chunk_size: StorageUnits::from_bytes(chunk_size),
                file_key_hash: Hash::default(),
                chunks,
            };
            let bytes = manifest.to_bytes().expect("serialize manifest");
            ChunkManifest::from_bytes(&bytes, TAPENET_PROFILE)
        };

        assert!(manifest_of(full, &[full, 1000]).is_ok());
        assert!(manifest_of(full, &[1000, full]).is_err());
        assert!(manifest_of(full, &[full, full + 1]).is_err());
        assert!(manifest_of(10, &[10, 10]).is_err());
    }

    // stripe sizing holds across the whole track range: a full track still
    // splits into stripes at the cap, so peak encode memory does not grow
    // with the track size.
    #[test]
    fn stripe_sizing_holds_at_track_cap() {
        use tape_core::encoding::TAPENET_CLAY;
        use tape_slicer::{derive_stripe_size, num_stripes};

        let align = TAPENET_CLAY.stripe_alignment() as usize;
        let stripe = derive_stripe_size(MAX_TRACK_SIZE, align, STRIPE_CAP);

        assert!(stripe <= STRIPE_CAP.div_ceil(align) * align);
        assert_eq!(num_stripes(MAX_TRACK_SIZE, stripe), 68);
    }

    // tapenet's largest track and largest single-tape stream stay where they were
    #[test]
    fn tapenet_track() {
        use tape_core::encoding::TAPENET_PROFILE;

        assert_eq!(max_track_size(TAPENET_PROFILE), 64 * 1024 * 1024);
        assert_eq!(
            max_single_tape_stream_size(TAPENET_PROFILE),
            64 * 1024 * 1024 * 65_535
        );
    }

    // a smaller k fits fewer bytes per track: about k x 10 MiB up to the ceiling
    #[test]
    fn small_tracks() {
        use tape_core::encoding::{ClayParams, RSParams, RepParams};

        let cases = [
            (ErasureCode::Replication(RepParams::new(2)), 10_000_000),
            (ErasureCode::Clay(ClayParams::new(4, 2, 3)), 20_000_000),
            (ErasureCode::ReedSolomon(RSParams::new(3, 1)), 31_000_000),
            (ErasureCode::ReedSolomon(RSParams::new(4, 2)), 41_000_000),
            (ErasureCode::ReedSolomon(RSParams::new(6, 2)), 62_000_000),
            (ErasureCode::ReedSolomon(RSParams::new(7, 3)), MAX_TRACK_SIZE),
        ];

        for (profile, expected) in cases {
            assert_eq!(max_track_size(profile), expected, "{profile:?}");
        }
    }

    // no track up to a profile's maximum codes to a slice a node would refuse
    #[test]
    fn slices_fit() {
        use tape_core::encoding::{ClayParams, RSParams, RepParams, TAPENET_PROFILE};
        use tape_slicer::{coded_slice_len, derive_stripe_size, num_stripes, Slicer, ErasureCoder};

        let profiles = [
            TAPENET_PROFILE,
            ErasureCode::Clay(ClayParams::new(4, 2, 3)),
            ErasureCode::Clay(ClayParams::new(6, 4, 5)),
            ErasureCode::ReedSolomon(RSParams::new(3, 1)),
            ErasureCode::ReedSolomon(RSParams::new(4, 2)),
            ErasureCode::ReedSolomon(RSParams::new(6, 2)),
            ErasureCode::Replication(RepParams::new(1)),
            ErasureCode::Replication(RepParams::new(2)),
        ];

        for profile in profiles {
            let align = Slicer::try_from_profile(profile).expect("valid profile").stripe_alignment();
            let max = max_track_size(profile);

            // Sizes on both sides of every stripe-count step, where padding peaks.
            let steps = (1..=max / STRIPE_CAP).flat_map(|count| {
                let edge = count * STRIPE_CAP;
                [edge - 1, edge, edge + 1]
            });
            for size in steps.chain([1, max - 1, max]).filter(|size| *size <= max) {
                let stripe = derive_stripe_size(size, align, STRIPE_CAP);
                let slice = coded_slice_len(profile, size, stripe, num_stripes(size, stripe));

                assert!(slice <= SLICE_BYTES_LIMIT, "{profile:?} size {size} slice {slice}");
            }
        }
    }

    /// Bytes in a full chunk track on tapenet.
    fn tapenet_chunk() -> u64 {
        full_chunk_size(TAPENET_PROFILE).to_bytes()
    }

    fn sample_manifest_bytes(chunk_count: u64) -> Vec<u8> {
        let file_key_hash = Hash::from([0x11; 32]);
        let total_size = StorageUnits::from_bytes(tapenet_chunk() * chunk_count);
        let entries = entries(TrackNumber(chunk_count), total_size, TAPENET_PROFILE);
        build_manifest(file_key_hash, total_size, entries, TAPENET_PROFILE)
            .expect("build manifest")
            .to_bytes()
            .expect("serialize manifest")
    }

    /// The key input of the file track of a stream of this many full chunks under a name
    fn named_input(name: &[u8], chunk_count: u64) -> KeyInput {
        let size = StorageUnits::from_bytes(tapenet_chunk() * chunk_count);

        to_file_key_input(name, ContentType::Unknown, size, hash(name))
    }

    #[test]
    fn small_manifest() {
        let manifest_bytes = sample_manifest_bytes(1);
        let key_input = named_input(b"roms/small.bin", 1);

        assert_eq!(
            manifest_write_mode(key_input.as_slice(), &manifest_bytes),
            ManifestWriteMode::Inline
        );
    }

    #[test]
    fn large_manifest() {
        let manifest_bytes = sample_manifest_bytes(256);
        let key_input = named_input(b"roms/large.bin", 256);

        assert_eq!(
            manifest_write_mode(key_input.as_slice(), &manifest_bytes),
            ManifestWriteMode::Coded
        );
    }

    // a stream's file track takes its name as its key input, and with no name the hash its writer gives
    #[test]
    fn file_key_inputs() {
        let name = b"films/a.bin";
        let size = StorageUnits::from_bytes(tapenet_chunk() * 2);
        let given = hash(b"a large file");
        let value_hash = hash(b"manifest bytes");

        let named = to_file_key_input(name, ContentType::VideoMp4, size, hash(name));
        let unnamed = to_file_key_input(UNNAMED_TRACK, ContentType::Unknown, size, given);

        let object = TrackObjectInfo {
            name: name.to_vec(),
            content_type: ContentType::VideoMp4,
            logical_size: size,
        };
        assert_eq!(named, KeyInput::Name(object));
        assert_eq!(unnamed, KeyInput::Value(Some(given)));
        assert_eq!(get_key_hash(named.as_slice(), value_hash), (KeyKind::Name, hash(name)));
        assert_eq!(get_key_hash(unnamed.as_slice(), value_hash), (KeyKind::Value, given));
    }

    // a stream's chunk tracks hold the `key_hash` of its file track, named or with no name
    #[test]
    fn chunk_key_hashes() {
        let name = b"films/a.bin";
        let size = StorageUnits::from_bytes(tapenet_chunk() * 2);
        let given = hash(b"a large file");
        let value_hash = hash(b"chunk encoding");

        for (name, file_key_hash) in [(name.as_slice(), hash(name)), (UNNAMED_TRACK, given)] {
            let file = to_file_key_input(name, ContentType::Unknown, size, file_key_hash);
            let chunk = KeyInputSlice::Chunk(file_key_hash);

            let (file_kind, file_hash) = get_key_hash(file.as_slice(), value_hash);
            let (chunk_kind, chunk_hash) = get_key_hash(chunk, value_hash);

            assert_eq!(chunk_kind, KeyKind::Chunk);
            assert_eq!(chunk_hash, file_hash);
            assert_ne!(chunk_kind, file_kind);
        }
    }

    // Resuming a certified manifest returns the same ETag as the object index for both storage modes.
    #[tokio::test]
    async fn resumed_etags() {
        for chunk_count in [1, 256] {
            resumed_etag(chunk_count, TrackFlags::NONE).await;
        }
    }

    // a tape that adds its own flags to every track still finds the manifest a plain write left
    #[tokio::test]
    async fn resumed_on_flagged_tape() {
        for chunk_count in [1, 256] {
            resumed_etag(chunk_count, TrackFlags::PRIVATE | TrackFlags::IMMUTABLE).await;
        }
    }

    /// Resume a manifest the tape holds with `tape_flags` on its leaf, written by a client that set none
    async fn resumed_etag(chunk_count: u64, tape_flags: u64) {
        let name = b"backup.tar";
        let tape_key = TapeKey::generate();
        let bytes = sample_manifest_bytes(chunk_count);
        let computed = content_etag_named(TAPENET_PROFILE, name, bytes.clone())
            .await
            .expect("encode manifest");
        let blob = computed.plan.as_ref().map(plan_blob);
        let data = match blob {
            Some(blob) => BlobDataSlice::Coded(blob),
            None => BlobDataSlice::Inline(&bytes),
        };
        let metadata = data
            .meta(TAPENET_PROFILE)
            .expect("valid manifest metadata");
        let key_input = named_input(name, chunk_count);
        let (key_kind, key_hash) = get_key_hash(key_input.as_slice(), metadata.value_hash);
        let track = CompressedTrack {
            tape: tape_key.address(),
            tape_number: TapeNumber(1),
            track_number: TrackNumber(chunk_count),
            size: metadata.size,
            group: VirtualGroup(0),
            key_hash,
            value_hash: metadata.value_hash,
            key_kind: key_kind as u8,
            value_kind: metadata.value_kind as u8,
            state: TrackState::Certified as u8,
            flags: tape_flags as u8,
            reserved: [0; 4],
        };
        let client = manifest_client(track);
        let contents = TapeContents::from_tracks(vec![track], tape_flags, track.tape_number);

        let manifest = ensure_stream_manifest(&client, &tape_key, &contents, key_input, &bytes)
            .await
            .expect("resume manifest");
        assert!(manifest.receipts.is_empty());
        let receipt = complete_stream(&client, &tape_key, &manifest)
            .await
            .expect("complete stream");

        assert_eq!(receipt.manifest, track.address());
        assert_eq!(receipt.manifest_track_number, track.track_number);
        assert_eq!(receipt.etag, object_etag(&track, blob.as_ref()));
        assert_eq!(track.is_coded(), chunk_count == 256);
        if track.is_coded() {
            assert_ne!(receipt.etag, track.value_hash);
        } else {
            assert_eq!(receipt.etag, track.value_hash);
        }
    }
}
