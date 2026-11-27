//! Stream write implementation.

use std::collections::VecDeque;
use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{self, FuturesOrdered, Stream, StreamExt, TryStreamExt};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use tokio::time::sleep;
use tracing::{debug, warn};

use tape_rpc::{CommitmentLevel, Rpc, RpcError, SentTransaction};
use tape_rpc_client::{parse_tape_error, sign_transaction};
use solana_hash::Hash as Blockhash;
use solana_instruction::Instruction;
use tape_api::compute::{CERTIFY_TRACK_CU, MAX_COMPUTE_UNIT_LIMIT};
use tape_api::errors::TapeError;
use tape_api::instruction::{build_certify_track_ix, MAX_NAME_LEN};
use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::Tape;
use tape_core::object::object_etag;
use tape_core::prelude::{CompressedTrack, EpochNumber, ErasureCode};
use tape_core::share::to_marker_name;
use tape_core::track::mirror::ArchiveMirror;
use tape_core::track::types::{CompressedTrackProof, TrackFlags};
use tape_core::types::ContentType;
use tape_core::types::{StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::hash::hash;
use tape_crypto::tx::Txid;
use tape_crypto::Hash;
use tape_privacy::file::content_digest::ContentDigest;
use tape_privacy::file::header::{is_well_formed, FIXED_HEADER_BYTES};
use tape_privacy::file::types::{PlaintextLength, StoredLength};
use tape_privacy::segment::sealer::SegmentSealer;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_protocol::Api;
use tape_protocol::api::CertifyRes;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Operation, Outcome, Phase};
use crate::privacy::errors::{restore_file_error, PrivacyError};
use crate::privacy::seal::{
    check_landed, check_landed_as, check_sent, plan_seal, seal_bytes, sent_content_type,
    to_metadata, Sealing,
};
use crate::privacy::sealed_object::SealedObject;
use crate::privacy::sealing_reader::SealingReader;
use crate::progress::{Step, UnitKind};
use crate::tapedrive::Tapedrive;
use crate::track::network_params;
use crate::track::write::{
    certified_track, certify_submit_with_retry, certify_with_retry, coded_content_address,
    collect_certification, confirm_certifies, encode_blob, finish_coded_track,
    inline_content_address, inline_write_fits, TapeContents,
    needs_fresh_signatures, plan_blob, register_blob_processed, resolve_sent_blob,
    should_retry_certification, submit_blob_with_logical_size, submit_certification_with_proof,
    submit_raw_with_logical_size, upload_with_retry, UploadPlan,
    WrittenTrack, UNNAMED_TRACK, UNTYPED_TRACK,
};
use crate::transfer::certify::CollectedSignatures;

use super::error::StreamError;
use super::pace::{Slot, Slots, coded_chunk_bytes, guard_memory, hold_slices, pace};
use super::manifest::{
    max_track_size, ChunkEntry, ChunkManifest, MAX_TRACKS_PER_TAPE, MANIFEST_VERSION,
};
use super::receipt::StreamReceipt;

/// Most certifies one transaction holds, by its compute budget
const MAX_CERTIFIES_PER_TRANSACTION: usize = (MAX_COMPUTE_UNIT_LIMIT / CERTIFY_TRACK_CU) as usize;

/// Maximum track slots in a tape (2^TRACK_TREE_HEIGHT).
const MAX_TRACKS: TrackNumber = TrackNumber(MAX_TRACKS_PER_TAPE);

/// Encoded chunks buffered ahead of the serial register submits, so encoding
/// (seconds of CPU per chunk) overlaps register confirmations.
const ENCODE_AHEAD: usize = 2;

/// Certify attempts that sign again after the chain's epoch turned under a run
const EPOCH_RECOLLECT_ATTEMPTS: usize = 3;

/// Tracks signed again at once when an epoch turn stales a whole run
const RECOLLECT_CONCURRENCY: usize = 2;

/// Concurrent chunk encodes, bounded by available cores
const MAX_ENCODE_WORKERS: usize = 4;

/// Track-written event fetches kept in flight behind the register submits.
/// Events need confirmed level, so this hides that wait while the registers
/// themselves only pay a processed-level wait each.
const RESOLVE_CONCURRENCY: usize = 3;

/// Stored chunks whose signatures are collected ahead of the serial certify
/// submits. Collections hold no slice data, so lookahead is cheap.
const COLLECT_LOOKAHEAD: usize = 2;

/// Stored chunks certified in one run, between two stretches of registers
const CERTIFY_SEGMENT: usize = 8;

/// Attempts to resubmit a conflicted certify against refetched chain state
/// before falling back to the peer-proof path.
const CERTIFY_CONFLICT_ATTEMPTS: usize = 3;

/// Delay before each conflict refetch; the interfering transaction may be
/// processed but not yet confirmed, so an immediate refetch can miss it.
const CERTIFY_CONFLICT_DELAY: Duration = Duration::from_millis(400);

impl<Blockchain: Rpc, Cluster: Api> Tapedrive<Blockchain, Cluster> {
    /// Store a named byte stream and return before final manifest certification.
    ///
    /// The returned manifest and receipts can be passed to
    /// [`Self::certify_with_receipts`]. Data chunks have already been certified;
    /// only the stream's final manifest may remain to certify.
    pub async fn store_named_stream<Reader: AsyncRead + Unpin>(
        &self,
        tape_key: &TapeKey,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
    ) -> Result<(WrittenTrack, Vec<CertifyRes>), TapedriveError> {
        self.store_named_stream_as(tape_key, name, content_type, size, reader)
            .await
    }

    /// Store a named byte stream as its owner or an authorized delegate.
    ///
    /// Data chunks are certified before this returns. The final manifest has
    /// landed on storage peers but may still require certification through
    /// [`Self::certify_with_receipts_as`].
    pub async fn store_named_stream_as<Reader: AsyncRead + Unpin>(
        &self,
        operator: &impl TapeOperator,
        name: impl AsRef<[u8]>,
        content_type: ContentType,
        size: StorageUnits,
        reader: Reader,
    ) -> Result<(WrittenTrack, Vec<CertifyRes>), TapedriveError> {
        let timer = self
            .timer(Operation::WriteStream, Phase::Total)
            .bytes(size.to_bytes());
        let result = store_sealed_or_sent(
            self,
            operator,
            name.as_ref(),
            content_type,
            size,
            reader,
        )
        .await;
        timer.finish_result(&result);
        result.map(|manifest| (manifest.written, manifest.receipts))
    }
}

/// Write in-memory bytes as a multi-track stream.
///
/// A write that carries the private flag is sealed when the operator gives a
/// read key. With no read key its bytes must already be an encrypted file.
pub async fn write_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<StreamReceipt, TapedriveError> {
    let flags = client.write_options.flags;
    let Some(sealed) = seal_bytes(tape_key, flags, name, content_type, data).await? else {
        return write_sent_bytes(client, tape_key, name, content_type, data).await;
    };

    write_sealed_bytes(client, tape_key, &sealed).await
}

/// Write bytes from an async reader as a multi-track stream.
///
/// A write that carries the private flag is sealed under a random salt when
/// the operator gives a read key, since the reader can't be read twice. With
/// no read key its bytes must already be an encrypted file.
pub async fn write_stream<Blockchain: Rpc, Cluster: Api, Reader: AsyncRead + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    reader: Reader,
) -> Result<StreamReceipt, TapedriveError> {
    let manifest =
        store_sealed_or_sent(client, tape_key, name, content_type, size, reader).await?;
    complete_stream(client, tape_key, &manifest).await
}

/// Write in-memory bytes that go out as sent as a multi-track stream
pub(crate) async fn write_sent_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<StreamReceipt, TapedriveError> {
    let flags = client.write_options.flags;
    let content_type = sent_content_type(flags, content_type);
    let manifest = store_bytes(client, tape_key, name, content_type, data).await?;
    check_landed(flags, &manifest.written.track, data)?;
    complete_stream(client, tape_key, &manifest).await
}

/// Write bytes the SDK sealed as a multi-track stream, under their stored name
pub(crate) async fn write_sealed_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    sealed: &SealedObject,
) -> Result<StreamReceipt, TapedriveError> {
    let name = sealed.name.as_bytes();
    let manifest = store_bytes(client, tape_key, name, UNTYPED_TRACK, &sealed.data).await?;
    complete_stream(client, tape_key, &manifest).await
}

/// Write a private stream sealed under its content digest, so the same payload gives the same tracks
pub(crate) async fn write_digest_stream<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    digest: ContentDigest,
    reader: Reader,
) -> Result<StreamReceipt, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let flags = client.write_options.flags;
    if !TrackFlags::is_private(flags) {
        return Err(TapedriveError::InvalidArgument(
            "a content digest seals a private write, and this write carries no private flag".into(),
        ));
    }
    let sealing = plan_seal(tape_key, flags, name)?.ok_or(PrivacyError::MissingKey)?;

    let metadata = to_metadata(content_type);
    let sealer = SegmentSealer::try_with_content_digest(&sealing.key, &metadata, digest)
        .map_err(PrivacyError::File)?;
    let name = sealing.name.as_bytes();
    let manifest = store_sealed_stream(client, tape_key, name, sealer, reader).await?;
    complete_stream(client, tape_key, &manifest).await
}

/// Store a stream from a reader, sealed when its write is private and the operator gives a read key
async fn store_sealed_or_sent<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    reader: Reader,
) -> Result<StoredManifest, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let flags = client.write_options.flags;
    let Some(sealing) = plan_seal(tape_key, flags, name)? else {
        return store_sent_stream(client, tape_key, name, content_type, size, reader).await;
    };

    store_sealed_reader(client, tape_key, &sealing, content_type, size, reader).await
}

/// Store a stream sealed under a random salt, for a reader that can't be read twice
///
/// `size` is the plaintext size, and the stream is stored at its sealed size.
pub(crate) async fn store_sealed_reader<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    sealing: &Sealing,
    content_type: ContentType,
    size: StorageUnits,
    reader: Reader,
) -> Result<StoredManifest, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let length = PlaintextLength(size.to_bytes());
    let metadata = to_metadata(content_type);
    let sealer = SegmentSealer::try_new(&sealing.key, &metadata, DEFAULT_SEGMENT_BYTES, length)
        .map_err(PrivacyError::File)?;

    store_sealed_stream(client, tape_key, sealing.name.as_bytes(), sealer, reader).await
}

/// Store a stream through a sealer, at its sealed size and under its stored name
async fn store_sealed_stream<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    sealer: SegmentSealer,
    reader: Reader,
) -> Result<StoredManifest, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let size = StorageUnits::from_bytes(sealer.stored_length().0);
    let reader = SealingReader::new(reader, sealer);

    store_stream(client, tape_key, name, UNTYPED_TRACK, size, reader)
        .await
        .map_err(restore_file_error)
}

/// Store a stream whose bytes go out as sent
///
/// A private write with no read key is refused before any transaction unless
/// its bytes are already an encrypted file of this size.
pub(crate) async fn store_sent_stream<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    mut reader: Reader,
) -> Result<StoredManifest, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let flags = client.write_options.flags;
    let head = read_head(&mut reader).await?;
    let is_encrypted = is_well_formed(&head, StoredLength(size.to_bytes()));
    check_sent(flags, is_encrypted)?;

    let content_type = sent_content_type(flags, content_type);
    let reader = Cursor::new(head).chain(reader);
    let manifest = store_stream(client, tape_key, name, content_type, size, reader).await?;
    check_landed_as(flags, &manifest.written.track, is_encrypted)?;

    Ok(manifest)
}

/// Read the bytes an encrypted file's fixed header fills off the front of a reader, or fewer when it ends first
async fn read_head<Reader: AsyncRead + Unpin>(
    reader: &mut Reader,
) -> Result<Vec<u8>, TapedriveError> {
    let mut head = Vec::with_capacity(FIXED_HEADER_BYTES);
    reader
        .take(FIXED_HEADER_BYTES as u64)
        .read_to_end(&mut head)
        .await?;

    Ok(head)
}

/// The name a stream's chunk tracks are written under
///
/// A private stream's chunks take the marker name of the file's stored name,
/// so a token for the file's path covers them. The chunks of a public stream
/// and of a stream with no name stay unnamed.
fn to_chunk_name(flags: u64, name: &[u8]) -> Result<Vec<u8>, TapedriveError> {
    if !TrackFlags::is_private(flags) || name.is_empty() {
        return Ok(UNNAMED_TRACK.to_vec());
    }

    let marker = to_marker_name(name);
    if marker.len() > MAX_NAME_LEN {
        return Err(PrivacyError::NameTooLong { length: marker.len() }.into());
    }

    Ok(marker)
}

/// A stream's stored manifest track, which may still need its certify
pub(crate) struct StoredManifest {
    pub(crate) written: WrittenTrack,
    pub(crate) receipts: Vec<CertifyRes>,
    etag: Hash,
}

// Chunks are internal fragments addressed by track number, never by name.
struct PendingChunk {
    pub entry: ChunkEntry,
    pub written: WrittenTrack,
    pub receipts: Vec<CertifyRes>,
}

// A registered chunk whose encoded slices still need to be stored.
struct RegisteredChunk {
    entry: ChunkEntry,
    written: WrittenTrack,
    plan: UploadPlan,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ManifestWriteMode {
    Inline,
    Coded,
}

/// Validate stream-level input before any track writes begin.
fn validate_stream_size(size: StorageUnits) -> Result<(), StreamError> {
    if size.is_zero() {
        return Err(StreamError::InvalidInput(
            "empty streams are not supported".into(),
        ));
    }

    Ok(())
}

/// The network's profile, which sets how big each chunk track is.
async fn stream_profile<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
) -> Result<ErasureCode, TapedriveError> {
    Ok(network_params(client, Some(Operation::WriteStream)).await?.profile)
}

/// Bytes in every chunk track but the last: the largest track the profile allows.
fn full_chunk_size(profile: ErasureCode) -> StorageUnits {
    StorageUnits::from_bytes(max_track_size(profile) as u64)
}

/// Compute the number of chunks required for a stream.
fn chunk_count_for_size(
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<TrackNumber, StreamError> {
    let chunk_count = size.to_bytes().div_ceil(full_chunk_size(profile).to_bytes());
    Ok(TrackNumber(chunk_count))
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

/// Return the stored byte size for a chunk at the given index.
fn chunk_size(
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

/// The payload size of every chunk a stream of `size` is cut into, first to last
pub fn chunk_sizes(
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<Vec<StorageUnits>, StreamError> {
    let chunk_count = chunk_count_for_size(size, profile)?;
    let mut sizes = Vec::with_capacity(chunk_count.as_usize());
    for chunk_index in 0..chunk_count.as_usize() {
        sizes.push(chunk_size(chunk_index, chunk_count, size, profile)?);
    }
    Ok(sizes)
}

/// Tell the client's progress, when it has one, the chunks a stream is about to write
fn report_plan<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<(), TapedriveError> {
    if client.progress.is_none() {
        return Ok(());
    }
    let sizes = chunk_sizes(size, profile).map_err(stream_error)?;
    client.report(Step::Planned { kind: UnitKind::Chunk, sizes });
    Ok(())
}

/// The manifest entry for the chunk at `chunk_index`, stored as the given track.
fn chunk_entry(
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

/// Build a chunk manifest from ordered entries.
fn build_manifest(
    key: Hash,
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
        key,
        chunks: entries,
    })
}

/// Verify the tape has enough capacity and track slots for the stream.
fn preflight(
    tape: &Tape,
    total_required_bytes: StorageUnits,
    tracks_needed: TrackNumber,
) -> Result<(), TapedriveError> {
    let available_capacity = tape.capacity.saturating_sub(tape.used);
    if total_required_bytes > available_capacity {
        return Err(TapedriveError::InsufficientCapacity {
            need: total_required_bytes,
            available: available_capacity,
        });
    }

    // A deleted track keeps its slot, and clearing the tree frees them all.
    let used_tracks = TrackNumber(tape.tracks.tree.next_index);
    let available_tracks = MAX_TRACKS.saturating_sub(used_tracks);

    if tracks_needed > available_tracks {
        let chunk_count = tracks_needed
            .checked_prev()
            .ok_or_else(|| stream_error(StreamError::InvalidInput("stream needs no data tracks".into())))?;

        return Err(stream_error(StreamError::InsufficientTrackSlots {
            available: available_tracks,
            needed: tracks_needed,
            chunks: chunk_count,
        }));
    }

    Ok(())
}

async fn store_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<StoredManifest, TapedriveError> {
    let size = StorageUnits::from_bytes(data.len() as u64);
    validate_stream_size(size).map_err(stream_error)?;
    let chunk_name = to_chunk_name(client.write_options.flags, name)?;
    let profile = stream_profile(client).await?;

    let (tape, chunk_count, contents) = start_write(client, tape_key, name, size, profile).await?;
    let chunk_sources = stream::iter(
        data.chunks(full_chunk_size(profile).as_usize())
            .map(|chunk| Ok::<_, TapedriveError>(chunk.to_vec())),
    );
    let entries = pipeline_chunks(
        client, tape_key, &tape, size, chunk_count, profile, contents.as_ref(), &chunk_name, chunk_sources,
    )
    .await?;

    finish_manifest(client, tape_key, contents.as_ref(), name, content_type, size, profile, entries).await
}

async fn store_stream<Blockchain: Rpc, Cluster: Api, Reader: AsyncRead + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    mut reader: Reader,
) -> Result<StoredManifest, TapedriveError> {
    validate_stream_size(size).map_err(stream_error)?;
    let chunk_name = to_chunk_name(client.write_options.flags, name)?;
    let profile = stream_profile(client).await?;

    let (tape, chunk_count, contents) = start_write(client, tape_key, name, size, profile).await?;
    let chunk_sources =
        stream::unfold((&mut reader, 0usize), move |(reader, chunk_index)| async move {
            if chunk_index >= chunk_count.as_usize() {
                return None;
            }
            let result = read_chunk(reader, chunk_index, chunk_count, size, profile).await;
            Some((result, (reader, chunk_index + 1)))
        });
    let entries = pipeline_chunks(
        client, tape_key, &tape, size, chunk_count, profile, contents.as_ref(), &chunk_name, chunk_sources,
    )
    .await?;

    verify_stream_drained(&mut reader).await?;
    finish_manifest(client, tape_key, contents.as_ref(), name, content_type, size, profile, entries).await
}

/// The tape and segment count for a write, plus one listing of the tape on a resume, which skips the capacity preflight
async fn start_write<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<(Tape, TrackNumber, Option<TapeContents>), TapedriveError> {
    if !client.write_options.resume {
        let (tape, chunk_count) = prepare_write(client, tape_key, name, size, profile).await?;
        return Ok((tape, chunk_count, None));
    }
    let chunk_count = chunk_count_for_size(size, profile).map_err(stream_error)?;
    let contents = TapeContents::load(client, tape_key.address()).await?;
    let tape = client.get_tape(&tape_key.address()).await?;
    Ok((tape, chunk_count, Some(contents)))
}

/// Write the manifest, or on a resume finish the one the tape already holds
#[allow(clippy::too_many_arguments)]
async fn finish_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    contents: Option<&TapeContents>,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    profile: ErasureCode,
    entries: Vec<ChunkEntry>,
) -> Result<StoredManifest, TapedriveError> {
    match contents {
        Some(contents) => {
            store_resumed_manifest(client, tape_key, contents, name, content_type, size, profile, entries).await
        }
        None => store_manifest_for_chunks(client, tape_key, name, content_type, size, profile, entries).await,
    }
}

/// Validate the write upfront, returning the fetched tape and the chunk
/// count. The tape carries the pre-stream track tree the pipeline seeds its
/// mirror from, so the pipeline does not refetch it.
async fn prepare_write<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<(Tape, TrackNumber), TapedriveError> {
    let timer = client
        .timer(Operation::WriteStream, Phase::Preflight)
        .bytes(size.to_bytes());

    let result = async {
        validate_stream_size(size).map_err(stream_error)?;
        let chunk_count = chunk_count_for_size(size, profile).map_err(stream_error)?;
        let tracks_needed = chunk_count.checked_next().ok_or_else(|| {
            stream_error(StreamError::InvalidInput("stream has too many chunks".into()))
        })?;

        // Entries are a fixed size, so empty ones give the manifest's length.
        let entries = vec![ChunkEntry::default(); chunk_count.as_usize()];
        let manifest =
            build_manifest(hash(name), size, entries, profile).map_err(stream_error)?;
        let manifest_bytes = manifest.to_bytes().map_err(stream_error)?;
        let total_size = size
            .checked_add(StorageUnits::from_bytes(manifest_bytes.len() as u64))
            .ok_or_else(|| stream_error(StreamError::InvalidInput("stream size overflow".into())))?;

        let tape = client.get_tape(&tape_key.address()).await?;
        preflight(&tape, total_size, tracks_needed)?;
        Ok((tape, chunk_count))
    }
    .await;
    timer.finish_result(&result);
    result
}

/// Store (or verify) the manifest for a resumed stream.
/// Both resume paths build the same manifest from the chunks they finished.
async fn store_resumed_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    contents: &TapeContents,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    profile: ErasureCode,
    entries: Vec<ChunkEntry>,
) -> Result<StoredManifest, TapedriveError> {
    let manifest = build_manifest(hash(name), size, entries, profile).map_err(stream_error)?;
    let manifest_bytes = manifest.to_bytes().map_err(stream_error)?;
    ensure_stream_manifest(client, operator, contents, name, content_type, size, &manifest_bytes)
        .await
}

/// Finish the manifest track when the tape already holds it, else write it.
///
/// The manifest lists each chunk's track, so a stream resumed onto the same
/// chunks gives the same manifest bytes and the same content address.
async fn ensure_stream_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    contents: &TapeContents,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    manifest_bytes: &[u8],
) -> Result<StoredManifest, TapedriveError> {
    let tape = tape_key.address();
    let flags = contents.track_flags(client.write_options.flags);

    match manifest_write_mode(name, manifest_bytes) {
        ManifestWriteMode::Inline => {
            let content =
                inline_content_address(tape, contents.tape_number(), name, manifest_bytes, flags);
            let Some(existing) = contents.find(&content) else {
                return store_manifest(client, tape_key, name, content_type, size, manifest_bytes).await;
            };
            // Inline tracks certify at register, so one found is complete.
            Ok(StoredManifest {
                written: WrittenTrack {
                    address: existing.address(),
                    track: existing,
                },
                receipts: Vec::new(),
                etag: object_etag(&existing, None),
            })
        }
        ManifestWriteMode::Coded => {
            let plan = encode_blob(client, manifest_bytes.to_vec(), Operation::WriteStream).await?;
            let content =
                coded_content_address(tape, contents.tape_number(), name, &plan, flags)?;
            let Some(existing) = contents.find(&content) else {
                return store_manifest(client, tape_key, name, content_type, size, manifest_bytes).await;
            };
            let written = WrittenTrack {
                address: existing.address(),
                track: existing,
            };
            let receipts = if written.track.is_certified() {
                Vec::new()
            } else {
                upload_with_retry(client, &written, &plan, Operation::WriteStream).await?
            };
            Ok(StoredManifest {
                etag: object_etag(&written.track, Some(&plan_blob(&plan))),
                written,
                receipts,
            })
        }
    }
}

/// Run chunk writes as a pipeline: register chunks one at a time at processed
/// level, resolve their track numbers concurrently in track order, keep up to
/// the configured store depth of slice uploads in flight, and certify stored
/// chunks strictly in track order behind the uploads. A local mirror of the tape's
/// track tree supplies certify proofs without per-chunk refetches. Stage
/// errors cancel the whole pipeline; incomplete tracks are left for the
/// recovery worker. Every chunk track is registered under `chunk_name`.
async fn pipeline_chunks<Blockchain, Cluster, Chunks>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    tape: &Tape,
    size: StorageUnits,
    chunk_count: TrackNumber,
    profile: ErasureCode,
    contents: Option<&TapeContents>,
    chunk_name: &[u8],
    chunk_sources: Chunks,
) -> Result<Vec<ChunkEntry>, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Chunks: Stream<Item = Result<Vec<u8>, TapedriveError>>,
{
    report_plan(client, size, profile)?;

    // The mirror seeds from the pre-stream track tree; the resolve stage
    // appends every registered track and the certify stage proves against
    // and updates the same tree, so both share it behind a mutex.
    let mirror = Mutex::new(ArchiveMirror::new(&tape.tracks));
    let mirror = &mirror;

    let workers = std::thread::available_parallelism()
        .map(|cores| cores.get())
        .unwrap_or(1)
        .min(MAX_ENCODE_WORKERS);
    // The window is the chunks uploading at once. A pinned store depth fixes
    // it; otherwise it starts at one and widens while the link rewards it,
    // up to what free memory allows, read again each tick.
    let pinned = client.write_options.store_depth;
    let (window_sender, window) = watch::channel(pinned.unwrap_or(1).max(1));
    let slots = Slots::new(window.clone(), profile);
    let pace_slots = slots.clone();
    let (stop_pace, pace_stopped) = oneshot::channel::<()>();

    let (encoded_sender, mut encoded_receiver) = mpsc::channel(ENCODE_AHEAD);
    let (sent_sender, mut sent_receiver) = mpsc::channel(1);
    let (registered_sender, mut registered_receiver) = mpsc::channel(1);
    let (stored_sender, mut stored_receiver) = mpsc::channel(chunk_count.as_usize().max(1));

    // Registers and certifies rewrite the same track tree, so a certify
    // proof built while a register is still in flight is guaranteed stale.
    // Each register leases the tree until it is mirrored, and a certify run
    // takes the tree whole: it waits for the leases out and holds new
    // registers back until its run is sent.
    let tree = Arc::new(RwLock::new(()));

    let encode_stage = encode_chunks(
        chunk_sources,
        &slots,
        workers,
        |index, data, slot| {
            client.report(Step::Encoding { unit: index });
            async move {
                encode_blob(client, data, Operation::WriteStream)
                    .await
                    .map(|plan| (index, hold_slices(plan, slot)))
            }
        },
        encoded_sender,
    );

    // Registers wait only for processed, which keeps track numbers in stream order.
    // On a resume, a segment the tape already holds is finished in place.
    let register_tree = tree.clone();
    let register_stage = async move {
        let mut resumed = Vec::new();
        while let Some((chunk_index, plan)) = encoded_receiver.recv().await {
            if let Some(existing) = held_segment(client, tape_key, contents, chunk_name, &plan)? {
                let finished = finish_held_segment(
                    client, tape_key, mirror, &register_tree, existing, &plan, chunk_index,
                )
                .await?;
                let entry = chunk_entry(chunk_index, chunk_count, size, profile, finished.address());
                resumed.push(entry.map_err(stream_error)?);
                continue;
            }

            let lease = register_tree.clone().read_owned().await;
            let logical_size = plan.storage_units;
            client.report(Step::Registering { unit: chunk_index });
            let sent = register_blob_processed(
                client,
                tape_key,
                chunk_name,
                UNTYPED_TRACK,
                logical_size,
                plan,
                Operation::WriteStream,
                client.write_options.flags,
            )
            .await?;
            if sent_sender.send((chunk_index, sent, lease)).await.is_err() {
                return Ok(resumed);
            }
        }
        Ok::<_, TapedriveError>(resumed)
    };

    // Resolving fetches each register's track-written event at confirmed
    // level; FuturesOrdered overlaps those waits but emits chunks in track
    // order, which the mirror appends require.
    let resolve_stage = async move {
        let mut in_flight = FuturesOrdered::new();
        let mut is_registering = true;
        while is_registering || !in_flight.is_empty() {
            tokio::select! {
                // Safe: recv is cancellation-safe and a chunk only leaves the
                // channel when this branch completes.
                sent = sent_receiver.recv(),
                    if is_registering && in_flight.len() < RESOLVE_CONCURRENCY =>
                {
                    match sent {
                        Some((chunk_index, sent, lease)) => in_flight.push_back(async move {
                            resolve_sent_blob(client, sent)
                                .await
                                .map(|resolved| (chunk_index, resolved, lease))
                        }),
                        None => is_registering = false,
                    }
                }
                // Safe: FuturesOrdered::next only removes a future once it
                // completes; a cancelled poll leaves every resolve in place.
                resolved = in_flight.next(), if !in_flight.is_empty() => {
                    let Some(resolved) = resolved else { continue };
                    let (chunk_index, (written, plan), lease) = resolved?;
                    append_to_mirror(client, tape_key, mirror, &written).await?;
                    drop(lease);
                    client.report(Step::Storing { unit: chunk_index, track: written.address });
                    let entry = chunk_entry(
                        chunk_index,
                        chunk_count,
                        size,
                        profile,
                        written.address,
                    );
                    let registered = RegisteredChunk {
                        entry: entry.map_err(stream_error)?,
                        written,
                        plan,
                    };
                    if registered_sender.send(registered).await.is_err() {
                        break;
                    }
                }
            }
        }
        Ok::<_, TapedriveError>(())
    };

    let store_stage = async move {
        let _stop_pace = stop_pace;
        let mut window = window;
        let mut is_pacing = pinned.is_none();
        let mut in_flight = FuturesOrdered::new();
        let mut is_registering = true;
        while is_registering || !in_flight.is_empty() {
            let width = *window.borrow_and_update();
            tokio::select! {
                // Safe: a new window only wakes the loop, which reads it again.
                changed = window.changed(), if is_pacing => is_pacing = changed.is_ok(),
                // Safe: recv is cancellation-safe and a chunk only leaves the
                // channel when this branch completes.
                registered = registered_receiver.recv(),
                    if is_registering && in_flight.len() < width =>
                {
                    match registered {
                        Some(registered) => in_flight.push_back(store_chunk(client, registered)),
                        None => is_registering = false,
                    }
                }
                // Safe: FuturesOrdered::next only removes a future once it
                // completes; a cancelled poll leaves every upload in place.
                stored = in_flight.next(), if !in_flight.is_empty() => {
                    let Some(stored) = stored else { continue };
                    if stored_sender.send(stored?).await.is_err() {
                        break;
                    }
                }
            }
        }
        Ok::<_, TapedriveError>(())
    };

    // Signatures sign the track's leaf hash, so collection for the next chunk
    // can run while the previous chunk's certify transaction confirms.
    let (collected_sender, mut collected_receiver) = mpsc::channel(COLLECT_LOOKAHEAD);
    let collect_stage = async move {
        while let Some(pending) = stored_receiver.recv().await {
            let collected =
                collect_certification(
                    client,
                    &pending.written,
                    Operation::WriteStream,
                    &pending.receipts,
                )
                .await?;
            if collected_sender.send((pending, collected)).await.is_err() {
                break;
            }
        }
        Ok::<_, TapedriveError>(())
    };

    // Each certify mutates the tape's track tree, so a proof is only valid
    // against the root left by the previous certify; proofs come from the
    // shared mirror. Do not parallelize the submits.
    // A long stream certifies as it goes: every segment of stored chunks
    // goes out as one run while registers wait, so no chunk sits uncertified
    // for the whole upload and a broken stream keeps what it certified.
    let certify_stage = async move {
        let mut pending_chunks = Vec::with_capacity(chunk_count.as_usize());
        let mut processed = Vec::new();
        let mut segment = Vec::with_capacity(CERTIFY_SEGMENT);
        let mut is_collecting = true;
        while is_collecting || !segment.is_empty() {
            match collected_receiver.recv().await {
                Some((pending, collected)) => {
                    let pending: PendingChunk = pending;
                    segment.push(ChunkCertification {
                        written: pending.written.clone(),
                        collected,
                        receipts: pending.receipts.clone(),
                    });
                    pending_chunks.push(pending);
                    if segment.len() < CERTIFY_SEGMENT {
                        continue;
                    }
                }
                None => is_collecting = false,
            }
            if segment.is_empty() {
                continue;
            }
            let _whole_tree = tree.write().await;
            let run = std::mem::take(&mut segment);
            let signatures =
                certify_chunk_run(client, tape_key, mirror, run, Operation::WriteStream).await?;
            processed.extend(signatures);
        }

        // Readers poll peers, so the write ends at confirmation without waiting on peer lag.
        confirm_certifies(client, &processed, Operation::WriteStream).await?;
        Ok::<_, TapedriveError>(pending_chunks)
    };

    // The pace reads the link while the store stage runs and stops with it.
    let pace_stage = async move {
        match pinned {
            Some(_) => guard_memory(pace_slots, pace_stopped).await,
            None => {
                let chunk_bytes = coded_chunk_bytes(profile);
                pace(window_sender, pace_slots, chunk_bytes, || client.api.accepted_bytes(), pace_stopped).await;
            }
        }
        Ok::<_, TapedriveError>(())
    };

    let ((), (), resumed, (), (), (), pending_chunks) = tokio::try_join!(
        pace_stage,
        encode_stage,
        register_stage,
        resolve_stage,
        store_stage,
        collect_stage,
        certify_stage
    )?;

    let mut entries: Vec<ChunkEntry> = pending_chunks.into_iter().map(|pending| pending.entry).collect();
    entries.extend(resumed);
    entries.sort_by_key(|entry| entry.offset);
    Ok(entries)
}

/// The track a resumed stream already wrote for this segment, if the tape holds one
fn held_segment<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    contents: Option<&TapeContents>,
    chunk_name: &[u8],
    plan: &UploadPlan,
) -> Result<Option<CompressedTrack>, TapedriveError> {
    let Some(contents) = contents else {
        return Ok(None);
    };
    let flags = contents.track_flags(client.write_options.flags);
    let content = coded_content_address(tape_key.address(), contents.tape_number(), chunk_name, plan, flags)?;
    Ok(contents.find(&content))
}

/// Finish a segment the tape already holds, holding the tree while an uncertified one certifies
async fn finish_held_segment<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    tree: &RwLock<()>,
    existing: CompressedTrack,
    plan: &UploadPlan,
    chunk_index: usize,
) -> Result<CompressedTrack, TapedriveError> {
    if existing.is_certified() {
        return finish_coded_track(client, tape_key, existing, plan, Operation::WriteStream, chunk_index).await;
    }

    // The certify moves the root along a path the mirror never saw, so the mirror starts over from chain.
    let _whole_tree = tree.write().await;
    let finished = finish_coded_track(client, tape_key, existing, plan, Operation::WriteStream, chunk_index).await?;
    *mirror.lock().await = reseed_mirror(client, tape_key).await?;
    Ok(finished)
}

/// Read chunks into slots and keep up to `workers` encodes in flight, so idle
/// cores shorten the encode chain
///
/// Each result goes to `sender` in stream order once it and the ones before it
/// are done. The next read is one of the select's futures, so a coded chunk goes
/// out while a slow source is still filling the chunk after it.
async fn encode_chunks<Chunks, Encode, Encoded, Output>(
    chunk_sources: Chunks,
    slots: &Arc<Slots>,
    workers: usize,
    encode: Encode,
    sender: mpsc::Sender<Output>,
) -> Result<(), TapedriveError>
where
    Chunks: Stream<Item = Result<Vec<u8>, TapedriveError>>,
    Encode: Fn(usize, Vec<u8>, Slot) -> Encoded,
    Encoded: Future<Output = Result<Output, TapedriveError>>,
{
    let mut in_flight = FuturesOrdered::new();
    let mut chunk_sources = std::pin::pin!(chunk_sources);
    let mut chunk_index = 0usize;
    let mut is_reading = true;
    while is_reading || !in_flight.is_empty() {
        tokio::select! {
            biased;
            // Safe: FuturesOrdered::next only removes a future once it
            // completes; a cancelled poll leaves every encode in place.
            encoded = in_flight.next(), if !in_flight.is_empty() => {
                let Some(encoded) = encoded else { continue };
                if sender.send(encoded?).await.is_err() {
                    return Ok(());
                }
            }
            // Safe: a dropped acquire holds no slot, and a dropped next leaves
            // the read in progress inside the stream for the next poll.
            read = async {
                let slot = slots.acquire().await;
                chunk_sources.next().await.map(|chunk| (slot, chunk))
            }, if is_reading && in_flight.len() < workers => {
                let Some((slot, chunk_data)) = read else {
                    is_reading = false;
                    continue;
                };
                in_flight.push_back(encode(chunk_index, chunk_data?, slot));
                chunk_index += 1;
            }
        }
    }
    Ok(())
}

/// Mirror a resolved register, reseeding from chain state when the register sequence moved on
pub(crate) async fn append_to_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    written: &WrittenTrack,
) -> Result<(), TapedriveError> {
    {
        let mut guard = mirror.lock().await;
        if written.track.track_number < guard.next_number() {
            return Ok(());
        }
        if guard.append(&written.track).is_ok() {
            return Ok(());
        }
    }

    let reseeded = reseed_mirror(client, tape_key).await?;
    *mirror.lock().await = reseeded;
    debug!(
        tape = %tape_key.address(),
        track = %written.address,
        "mirror could not follow a foreign register; later proofs come from storage nodes"
    );
    Ok(())
}

/// One stored track ready to certify against the mirror.
pub(crate) struct ChunkCertification {
    pub written: WrittenTrack,
    pub collected: CollectedSignatures,
    pub receipts: Vec<CertifyRes>,
}

/// One certify built against the mirror and sent, kept to replay on the mirror.
struct BuiltCertification {
    proof: CompressedTrackProof,
    certified: CompressedTrack,
}

/// Certify a run of stored chunks against the mirror the caller holds.
///
/// The certifies go out one transaction at a time, as many to a transaction
/// as fit. On tapesvm the whole run goes out in one round trip instead.
///
/// Returns the signatures sent at processed, which the caller waits on. Each
/// track is reported done to the client's progress as its certify lands.
pub(crate) async fn certify_chunk_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    if client.rpc().rpc().is_tapesvm().await {
        return tapesvm_certify_chunk_run(client, tape_key, mirror, pending, operation).await;
    }

    certify_chunks_packed(client, tape_key, mirror, pending, operation).await
}

/// Certify a run on tapesvm in one round trip
///
/// Every proof is built against the mirror in turn, every transaction signs
/// against one blockhash, and tapesvm runs them in the order they were built.
/// An entry the chain refuses drops that track and the ones behind it back
/// onto the one-at-a-time path, which rebuilds them against the mirror as it
/// stands after the last certify that landed.
async fn tapesvm_certify_chunk_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    let mut pending = pending;
    let mut recollects = 0;
    let mut signatures = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let outcome = tapesvm_certify_run_once(client, tape_key, mirror, &pending, operation).await?;
        signatures.extend(outcome.signatures);
        let mut refused = pending.split_off(outcome.landed);
        for landed in &pending {
            client.report(Step::Done { track: landed.written.address });
        }
        let Some(item) = refused.first() else {
            break;
        };

        // The epoch turned under the run. Every entry left signed under the
        // old one and addresses the old group account, so they sign again and
        // go back out against the mirror the run already proved them from.
        if outcome.is_epoch_changed && recollects < EPOCH_RECOLLECT_ATTEMPTS {
            recollects += 1;
            sleep(CERTIFY_CONFLICT_DELAY).await;
            client.state().invalidate();
            debug!(entries = refused.len(), attempt = recollects, "epoch turned under a certify run; signing again");
            pending = recollect_run(client, refused, operation).await?;
            continue;
        }

        // Only the refused track goes the slow way. The ones behind it are
        // still the mirror's to prove, so they go back into a run.
        let track = item.written.track.track_number;
        let item = refused.remove(0);
        let signature = certify_chunk(
            client,
            tape_key,
            mirror,
            &item.written,
            item.collected,
            &item.receipts,
            operation,
        )
        .await?;
        signatures.extend(signature);
        client.report(Step::Done { track: item.written.address });
        debug!(track = track.as_u64(), behind = refused.len(), "refused certify settled on its own");
        pending = refused;
    }

    Ok(signatures)
}

/// How a submit ended, which is refused unless the chain took an entry.
///
/// A post the chain answered and refused every entry of moved nothing, so it
/// counts the same as a post the chain would not take at all.
fn submit_outcome<Failure>(verdicts: &Result<Vec<Result<Txid, RpcError>>, Failure>) -> Outcome {
    match verdicts {
        Ok(entries) => match entries.iter().any(Result::is_ok) {
            true => Outcome::Ok,
            false => Outcome::Error,
        },
        Err(_) => Outcome::Error,
    }
}

/// What one run of the batch did.
struct TapesvmRunOutcome {
    landed: usize,
    is_epoch_changed: bool,
    signatures: Vec<SentTransaction>,
}

/// Sign every entry of a run again under the epoch the chain has now.
///
/// The receipts banked at upload belong to the epoch that turned, so none of
/// them are offered back to the collector.
async fn recollect_run<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<ChunkCertification>, TapedriveError> {
    stream::iter(pending)
        .map(|item| async move {
            let collected = collect_certification(client, &item.written, operation, &[]).await?;
            Ok::<_, TapedriveError>(ChunkCertification { collected, ..item })
        })
        .buffered(RECOLLECT_CONCURRENCY)
        .try_collect()
        .await
}

/// Build and send one run against the mirror, returning how many of its
/// entries the chain took.
///
/// The caller's mirror is advanced over the entries that landed and left
/// alone for the rest, so a refusal leaves it at the last certify the chain
/// actually ran.
async fn tapesvm_certify_run_once<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: &[ChunkCertification],
    operation: Operation,
) -> Result<TapesvmRunOutcome, TapedriveError> {
    // An empty run proves nothing, so it pays for neither the mirror copy nor
    // a blockhash.
    if pending.is_empty() {
        return Ok(TapesvmRunOutcome { landed: 0, is_epoch_changed: false, signatures: Vec::new() });
    }

    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();

    // Built against a copy, so a refused entry leaves the caller's mirror at
    // the last certify the chain actually ran.
    let mut working = mirror.lock().await.clone();
    let mut built = Vec::with_capacity(pending.len());
    let mut instructions = Vec::with_capacity(pending.len());
    for item in pending {
        let certified = certified_track(&item.written.track);
        let Ok(proof) = working.proof_for(certified.track_number) else {
            break;
        };
        if working
            .apply_certified_with_proof(certified.track_number, &certified, &proof)
            .is_err()
        {
            break;
        }

        instructions.push(build_certify_track_ix(
            payer.pubkey().into(),
            tape_key.pubkey().into(),
            proof,
            EpochNumber(item.collected.epoch),
            item.collected.group,
            item.collected.bitmap,
            item.collected.aggregated_signature,
        ));
        built.push(BuiltCertification { proof, certified });
    }

    // The blockhash comes after the proving, so a run the mirror can prove
    // nothing of costs no round trip and signs against a fresher one.
    if instructions.is_empty() {
        return Ok(TapesvmRunOutcome { landed: 0, is_epoch_changed: false, signatures: Vec::new() });
    }

    let blockhash = client.rpc().rpc().get_latest_blockhash().await?;
    let mut transactions = Vec::with_capacity(instructions.len());
    for certify_ix in instructions {
        transactions.push(sign_transaction(
            payer,
            &[tape_signer],
            CERTIFY_TRACK_CU,
            &[certify_ix],
            blockhash.hash,
        )?);
    }

    let submit = client
        .timer(operation, Phase::CertifySubmit)
        .chunks(transactions.len() as u64);
    let verdicts = client.rpc().rpc().send_transactions(&transactions).await;
    submit.finish(submit_outcome(&verdicts));
    let verdicts = verdicts?;

    check_verdict_count(built.len(), verdicts.len())?;

    let mut landed = 0;
    let mut is_epoch_changed = false;
    let mut signatures = Vec::with_capacity(built.len());
    for (index, (verdict, build)) in verdicts.into_iter().zip(&built).enumerate() {
        match verdict {
            Ok(txid) => signatures.push(SentTransaction {
                txid,
                last_valid: blockhash.last_valid,
            }),
            Err(err) => {
                let verdict = parse_tape_error(&err);
                // A track certified before the run reached it leaves the chain
                // holding the leaf the mirror is about to write, so the run goes on.
                if !matches!(verdict, Some(TapeError::AlreadyCertified)) {
                    is_epoch_changed = matches!(verdict, Some(TapeError::EpochChanged));
                    warn!(
                        index,
                        entries = built.len(),
                        track = build.certified.track_number.as_u64(),
                        ?verdict,
                        %err,
                        "certify run refused",
                    );
                    break;
                }
            }
        }

        apply_certified_to_mirror(client, tape_key, mirror, &build.certified, Some(&build.proof))
            .await?;
        landed = index + 1;
    }

    if landed > 0 {
        // The program accepted signatures for the collected epoch, which
        // proves the cached committee is current.
        client.state().touch();
    }

    Ok(TapesvmRunOutcome { landed, is_epoch_changed, signatures })
}

/// Certify segments one transaction at a time, as many to a transaction as fit, on a chain that promises no batch order
async fn certify_chunks_packed<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: Vec<ChunkCertification>,
    operation: Operation,
) -> Result<Vec<SentTransaction>, TapedriveError> {
    let mut signatures = Vec::with_capacity(pending.len());
    let mut pending: VecDeque<ChunkCertification> = pending.into();
    let mut recollects = 0;
    while !pending.is_empty() {
        let (instructions, built) = build_certify_pack(client, tape_key, mirror, &pending).await?;
        if built.len() > 1 {
            let payer = client.payer()?;
            let submit = client
                .timer(operation, Phase::CertifySubmit)
                .chunks(built.len() as u64);
            let sent = client
                .rpc()
                .send_instructions_with_signers_and_compute_unit_limit(
                    payer,
                    certify_units(built.len()),
                    instructions,
                    &[tape_key.keypair()],
                    CommitmentLevel::Processed,
                    true,
                )
                .await;
            submit.finish_result(&sent);
            match sent {
                Ok(signature) => {
                    client.state().touch();
                    signatures.push(signature);
                    for build in &built {
                        apply_certified_to_mirror(client, tape_key, mirror, &build.certified, Some(&build.proof))
                            .await?;
                        if let Some(item) = pending.pop_front() {
                            client.report(Step::Done { track: item.written.address });
                        }
                    }
                    continue;
                }
                Err(error) => {
                    let error = TapedriveError::Rpc(error);
                    // Every entry left signed under an epoch that turned, so all of them sign again.
                    if needs_fresh_signatures(&error) && recollects < EPOCH_RECOLLECT_ATTEMPTS {
                        recollects += 1;
                        sleep(CERTIFY_CONFLICT_DELAY).await;
                        client.state().invalidate();
                        debug!(entries = pending.len(), attempt = recollects, "certify pack signed under a past epoch; signing again");
                        pending = recollect_run(client, pending.into(), operation).await?.into();
                        continue;
                    }
                    debug!(entries = built.len(), %error, "certify pack refused; certifying its entries one at a time");
                }
            }
        }

        // A lone entry, or every entry of a refused pack, goes on its own.
        for _ in 0..built.len().max(1) {
            let Some(item) = pending.pop_front() else {
                break;
            };
            let signature = certify_chunk(
                client,
                tape_key,
                mirror,
                &item.written,
                item.collected,
                &item.receipts,
                operation,
            )
            .await?;
            signatures.extend(signature);
            client.report(Step::Done { track: item.written.address });
        }
    }

    Ok(signatures)
}

/// The compute budget of a transaction that holds `count` certifies
fn certify_units(count: usize) -> u32 {
    CERTIFY_TRACK_CU.saturating_mul(u32::try_from(count).unwrap_or(u32::MAX))
}

/// Build the certifies at the head of the queue that fit one transaction, each proven on a copy of the mirror
async fn build_certify_pack<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    pending: &VecDeque<ChunkCertification>,
) -> Result<(Vec<Instruction>, Vec<BuiltCertification>), TapedriveError> {
    let payer = client.payer()?;
    let tape_signer = tape_key.keypair();
    let mut working = mirror.lock().await.clone();
    let mut instructions = Vec::with_capacity(MAX_CERTIFIES_PER_TRANSACTION);
    let mut built = Vec::with_capacity(MAX_CERTIFIES_PER_TRANSACTION);
    for item in pending.iter().take(MAX_CERTIFIES_PER_TRANSACTION) {
        let certified = certified_track(&item.written.track);
        let Ok(proof) = working.proof_for(certified.track_number) else {
            break;
        };
        if working
            .apply_certified_with_proof(certified.track_number, &certified, &proof)
            .is_err()
        {
            break;
        }
        instructions.push(build_certify_track_ix(
            payer.pubkey().into(),
            tape_key.pubkey().into(),
            proof,
            EpochNumber(item.collected.epoch),
            item.collected.group,
            item.collected.bitmap,
            item.collected.aggregated_signature,
        ));
        // The size check is all a sign needs, so any blockhash measures it.
        let units = certify_units(instructions.len());
        if instructions.len() > 1
            && sign_transaction(payer, &[tape_signer], units, &instructions, Blockhash::default())
                .is_err()
        {
            instructions.pop();
            break;
        }
        built.push(BuiltCertification { proof, certified });
    }
    Ok((instructions, built))
}

/// Certify one stored chunk: mirror proof first, stale proof retried, dead signatures re-collected on the peer path
pub(crate) async fn certify_chunk<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    written: &WrittenTrack,
    collected: CollectedSignatures,
    banked: &[CertifyRes],
    operation: Operation,
) -> Result<Option<SentTransaction>, TapedriveError> {
    let track_number = written.track.track_number;
    let certified = certified_track(&written.track);
    let mut has_valid_signatures = true;

    // Tracks a reseeded mirror can no longer prove go straight to the
    // fallback.
    let proof = mirror.lock().await.proof_for(track_number);
    if let Ok(proof) = proof {
        let submitted = submit_certification_with_proof(
            client,
            tape_key,
            proof,
            &collected,
            CommitmentLevel::Processed,
            operation,
        )
        .await;
        match submitted {
            Ok(signature) => {
                apply_certified_to_mirror(client, tape_key, mirror, &certified, Some(&proof))
                    .await?;
                return Ok(signature);
            }
            // A stale proof is regenerated; rejected signatures sign a past epoch and need collecting again
            Err(err) if should_retry_certification(&err) => {
                if needs_fresh_signatures(&err) {
                    has_valid_signatures = false;
                    client.state().invalidate();
                } else {
                    let retried = recertify_after_conflict(
                        client,
                        tape_key,
                        mirror,
                        &certified,
                        &collected,
                        operation,
                    )
                    .await?;
                    if let ConflictRetry::Certified(signature) = retried {
                        return Ok(signature);
                    }
                }
            }
            Err(err) => return Err(err),
        }
    }

    let signatures = has_valid_signatures.then_some(collected);
    certify_submit_with_retry(client, tape_key, written, operation, signatures, banked).await?;
    apply_certified_to_mirror(client, tape_key, mirror, &certified, None).await?;
    // The peer-proof path waits for the client's commitment itself.
    Ok(None)
}

/// How a conflicted certify ended
enum ConflictRetry {
    /// Landed at processed, with the signature when a transaction was sent
    Certified(Option<SentTransaction>),
    /// The mirror lost step with the chain, so the peer-proof path takes over
    Fallback,
}

/// Retry a conflicted mirror certify against refetched chain state, reusing
/// the already-collected signatures. An interfering writer stales the proof
/// between generation and execution; a mirror still in lockstep with the
/// chain regenerates a valid proof, while any tape-tree mutation the mirror
/// never saw forces a reseed that drops the track out of its provable range.
async fn recertify_after_conflict<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    certified: &CompressedTrack,
    collected: &CollectedSignatures,
    operation: Operation,
) -> Result<ConflictRetry, TapedriveError> {
    for _ in 0..CERTIFY_CONFLICT_ATTEMPTS {
        // The interfering transaction may only be processed, so give the
        // confirmed view time to include it before refetching.
        sleep(CERTIFY_CONFLICT_DELAY).await;

        let reseeded = reseed_mirror(client, tape_key).await?;
        let proof = {
            let mut mirror = mirror.lock().await;
            if reseeded.next_number() != mirror.next_number()
                || reseeded.root() != mirror.root()
            {
                *mirror = reseeded;
                return Ok(ConflictRetry::Fallback);
            }
            mirror.proof_for(certified.track_number)
        };
        let Ok(proof) = proof else {
            return Ok(ConflictRetry::Fallback);
        };

        let submitted = submit_certification_with_proof(
            client,
            tape_key,
            proof,
            collected,
            CommitmentLevel::Processed,
            operation,
        )
        .await;
        match submitted {
            Ok(signature) => {
                apply_certified_to_mirror(client, tape_key, mirror, certified, Some(&proof))
                    .await?;
                return Ok(ConflictRetry::Certified(signature));
            }
            Err(err) if should_retry_certification(&err) => {
                if needs_fresh_signatures(&err) {
                    return Ok(ConflictRetry::Fallback);
                }
            }
            Err(err) => return Err(err),
        }
    }

    Ok(ConflictRetry::Fallback)
}

/// Build a replacement mirror from refetched chain state. The certify stage
/// is the only mirror user once certifies begin (every register is mirrored
/// before the first proof), so the fetch runs before the caller takes the
/// mirror lock and no append can land in between; no lock is held across
/// the network await.
async fn reseed_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
) -> Result<ArchiveMirror, TapedriveError> {
    let tape = client.get_tape(&tape_key.address()).await?;
    Ok(ArchiveMirror::new(&tape.tracks))
}

/// Replay a landed certify on the mirror, reseeding when a covered track fails to apply
async fn apply_certified_to_mirror<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    mirror: &Mutex<ArchiveMirror>,
    certified: &CompressedTrack,
    proof: Option<&CompressedTrackProof>,
) -> Result<(), TapedriveError> {
    let applied = {
        let mut mirror = mirror.lock().await;
        if !mirror.covers(certified.track_number) {
            return Ok(());
        }
        match proof {
            Some(proof) => {
                mirror.apply_certified_with_proof(certified.track_number, certified, proof)
            }
            None => mirror.apply_certified(certified.track_number, certified),
        }
    };
    if applied.is_ok() {
        return Ok(());
    }

    match reseed_mirror(client, tape_key).await {
        Ok(reseeded) => *mirror.lock().await = reseeded,
        Err(err) => warn!(tape = %tape_key.address(), %err, "mirror reseed failed; later proofs fall back"),
    }
    Ok(())
}

/// Read one chunk's bytes from the source reader.
async fn read_chunk<Reader: AsyncRead + Unpin>(
    reader: &mut Reader,
    chunk_index: usize,
    chunk_count: TrackNumber,
    total_size: StorageUnits,
    profile: ErasureCode,
) -> Result<Vec<u8>, TapedriveError> {
    let expected_chunk_size =
        chunk_size(chunk_index, chunk_count, total_size, profile).map_err(stream_error)?;
    let mut chunk_data = vec![0u8; expected_chunk_size.as_usize()];
    read_chunk_exact(reader, &mut chunk_data).await?;
    Ok(chunk_data)
}

/// Read exactly one chunk from the source reader.
async fn read_chunk_exact<Reader: AsyncRead + Unpin>(
    reader: &mut Reader,
    chunk_data: &mut [u8],
) -> Result<(), TapedriveError> {
    match reader.read_exact(chunk_data).await {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Err(stream_error(
            StreamError::InvalidInput("stream ended before declared size".into()),
        )),
        Err(error) => Err(TapedriveError::Io(error)),
    }
}

/// Ensure the source reader does not contain extra bytes beyond the declared size.
async fn verify_stream_drained<Reader: AsyncRead + Unpin>(
    reader: &mut Reader,
) -> Result<(), TapedriveError> {
    let mut extra = [0u8; 1];
    if reader.read(&mut extra).await? != 0 {
        return Err(stream_error(StreamError::InvalidInput(
            "stream exceeded declared size".into(),
        )));
    }

    Ok(())
}

/// Upload a registered chunk's slices, dropping them once stored.
async fn store_chunk<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    registered: RegisteredChunk,
) -> Result<PendingChunk, TapedriveError> {
    let RegisteredChunk { entry, written, plan } = registered;
    let receipts = upload_with_retry(client, &written, &plan, Operation::WriteStream).await?;

    // A straggler push keeps its slice, and the chunk's slot, until it ends
    drop(plan);
    Ok(PendingChunk {
        entry,
        written,
        receipts,
    })
}

fn manifest_write_mode(name: &[u8], manifest_bytes: &[u8]) -> ManifestWriteMode {
    if inline_write_fits(name, manifest_bytes.len()) {
        ManifestWriteMode::Inline
    } else {
        ManifestWriteMode::Coded
    }
}

/// Store the manifest inline when the transaction stays small; otherwise upload it as a blob.
async fn store_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    logical_size: StorageUnits,
    manifest_bytes: &[u8],
) -> Result<StoredManifest, TapedriveError> {
    if manifest_write_mode(name, manifest_bytes) == ManifestWriteMode::Inline {
        let written = submit_raw_with_logical_size(
            client,
            tape_key,
            name,
            content_type,
            logical_size,
            manifest_bytes,
            Operation::WriteStream,
            client.write_options.flags,
        )
        .await?;
        return Ok(StoredManifest {
            etag: object_etag(&written.track, None),
            written,
            receipts: Vec::new(),
        });
    }

    let (written, plan) = submit_blob_with_logical_size(
        client,
        tape_key,
        name,
        content_type,
        logical_size,
        manifest_bytes.to_vec(),
        Operation::WriteStream,
        client.write_options.flags,
    )
    .await?;
    let receipts = upload_with_retry(client, &written, &plan, Operation::WriteStream).await?;
    Ok(StoredManifest {
        etag: object_etag(&written.track, Some(&plan_blob(&plan))),
        written,
        receipts,
    })
}

/// Store the final manifest after every chunk is stored and certified.
async fn store_manifest_for_chunks<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    profile: ErasureCode,
    entries: Vec<ChunkEntry>,
) -> Result<StoredManifest, TapedriveError> {
    let manifest = build_manifest(hash(name), size, entries, profile).map_err(stream_error)?;
    let manifest_bytes = manifest.to_bytes().map_err(stream_error)?;

    store_manifest(client, tape_key, name, content_type, size, &manifest_bytes).await
}

async fn complete_stream<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    manifest: &StoredManifest,
) -> Result<StreamReceipt, TapedriveError> {
    let track = if manifest.written.track.is_certified() {
        manifest.written.track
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

/// Refuse a batch answer that holds a verdict for a transaction the run never sent
///
/// Every verdict is read against the certification it answers, so a count the
/// chain and the run disagree on is unusable.
fn check_verdict_count(sent: usize, answered: usize) -> Result<(), TapedriveError> {
    if sent == answered {
        return Ok(());
    }

    Err(stream_error(StreamError::Integrity(format!(
        "certify run sent {sent} transactions and the chain answered {answered}"
    ))))
}

fn stream_error(error: StreamError) -> TapedriveError {
    TapedriveError::Stream(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arc_swap::ArcSwap;
    use bytemuck::Zeroable;
    use peer_memory::MemoryApi;
    use rpc_litesvm::LiteSvmRpc;
    use tape_api::state::Tape;
    use tape_core::bls::BlsSignature;
    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_core::thresholds::TrustModel;
    use tape_crypto::ed25519::Keypair;
    use tape_core::spooler::{GroupIndex, VirtualGroup};
    use tape_core::types::bitmap::SpoolBitmap;
    use tape_core::track::archive::TrackArchive;
    use tape_core::system::Member;
    use tape_core::track::data::{track_key, BlobDataSlice};
    use tape_core::track::types::{TrackFlags, TrackState};
    use tape_core::types::coin::TAPE;
    use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_peer_manager::PeerManager;
    use tape_protocol::api::{ApiError, GetTrackRes, PeerReq, PeerRes};
    use tape_protocol::ProtocolState;
    use tape_rpc_client::RpcClient;

    use crate::track::write::content_etag_named;

    use super::*;

    /// Bytes in a full chunk track on tapenet.
    fn tapenet_chunk() -> u64 {
        full_chunk_size(TAPENET_PROFILE).to_bytes()
    }

    fn txid(byte: u8) -> Txid {
        Txid::from([byte; 64])
    }

    // a coded chunk goes to the register stage while the source still owes the next one
    #[tokio::test(start_paused = true)]
    async fn encode_overlaps_slow_source() {
        let (_window_sender, window) = watch::channel(1);
        let slots = Slots::new(window, TAPENET_PROFILE);
        let (chunk_sender, chunk_receiver) = mpsc::channel(1);
        let chunks = stream::unfold(chunk_receiver, |mut receiver| async move {
            receiver.recv().await.map(|chunk| (chunk, receiver))
        });
        let (encoded_sender, mut encoded_receiver) = mpsc::channel(ENCODE_AHEAD);
        // A real encode finishes on a blocking thread some polls after it starts.
        let encode = |index: usize, data: Vec<u8>, slot: Slot| async move {
            tokio::task::yield_now().await;
            drop(slot);
            Ok::<_, TapedriveError>((index, data.len()))
        };
        let stage = encode_chunks(chunks, &slots, MAX_ENCODE_WORKERS, encode, encoded_sender);

        let source = async move {
            chunk_sender.send(Ok(vec![1; 3])).await.expect("send chunk 0");
            let first = tokio::time::timeout(Duration::from_secs(60), encoded_receiver.recv()).await;
            assert_eq!(first.expect("chunk 0 goes out before chunk 1 arrives"), Some((0, 3)));
            chunk_sender.send(Ok(vec![2; 5])).await.expect("send chunk 1");
            drop(chunk_sender);
            assert_eq!(encoded_receiver.recv().await, Some((1, 5)));
            assert_eq!(encoded_receiver.recv().await, None);
        };
        let (staged, ()) = tokio::join!(stage, source);
        staged.expect("encode stage");
    }

    // a run the chain took an entry of is a submit that moved something
    #[test]
    fn a_submit_with_a_landed_entry_reads_ok() {
        let verdicts: Result<_, TapedriveError> = Ok(vec![
            Err(RpcError::Request("refused".to_string())),
            Ok(txid(1)),
        ]);

        assert_eq!(submit_outcome(&verdicts), Outcome::Ok);
    }

    // a run the chain refused every entry of moved nothing
    #[test]
    fn a_submit_with_every_entry_refused_reads_refused() {
        let verdicts: Result<Vec<Result<Txid, RpcError>>, TapedriveError> = Ok(vec![
            Err(RpcError::Request("refused".to_string())),
            Err(RpcError::Request("refused".to_string())),
        ]);

        assert_eq!(submit_outcome(&verdicts), Outcome::Error);
    }

    // a run with nothing to prove asks the chain for nothing
    #[tokio::test]
    async fn an_empty_certify_run_asks_the_client_for_nothing() {
        // Every send expires the litesvm blockhash, so the blockhash standing
        // afterwards is what says the run stayed off the chain.
        let client = payer_client();
        let tape_key = TapeKey::generate();
        let mirror = Mutex::new(ArchiveMirror::new(&TrackArchive::zeroed()));
        let before = blockhash(&client).await;

        let empty = tapesvm_certify_run_once(&client, &tape_key, &mirror, &[], Operation::Upload)
            .await
            .expect("an empty run needs no chain");

        assert_eq!(empty.landed, 0);
        assert!(!empty.is_epoch_changed);
        assert_eq!(blockhash(&client).await, before);

        // The mirror holds no leaf for this chunk, so the run proves nothing of
        // it and still asks the chain for nothing.
        let unprovable = vec![chunk_certification(TrackNumber(7))];
        let outcome = tapesvm_certify_run_once(&client, &tape_key, &mirror, &unprovable, Operation::Upload)
            .await
            .expect("an unprovable run needs no chain");

        assert_eq!(outcome.landed, 0);
        assert!(!outcome.is_epoch_changed);
        assert_eq!(blockhash(&client).await, before);
    }

    // a batch answer holding a verdict per sent transaction is read
    #[test]
    fn verdict_count_matches() {
        assert!(check_verdict_count(2, 2).is_ok());
        assert!(check_verdict_count(0, 0).is_ok());
    }

    // a batch answer of another length is refused
    #[test]
    fn verdict_count_mismatch() {
        let short = check_verdict_count(2, 1).expect_err("a short answer is refused");
        let long = check_verdict_count(2, 3).expect_err("a long answer is refused");

        assert!(matches!(short, TapedriveError::Stream(_)), "{short}");
        assert!(matches!(long, TapedriveError::Stream(_)), "{long}");
    }

    // a post the chain would not take at all is refused too
    #[test]
    fn a_refused_post_reads_refused() {
        let verdicts: Result<Vec<Result<Txid, RpcError>>, TapedriveError> =
            Err(TapedriveError::Rpc(RpcError::Request("no".to_string())));

        assert_eq!(submit_outcome(&verdicts), Outcome::Error);
    }

    async fn blockhash(client: &Tapedrive<LiteSvmRpc, MemoryApi>) -> String {
        client
            .rpc()
            .rpc()
            .get_latest_blockhash()
            .await
            .expect("litesvm blockhash")
            .hash
            .to_string()
    }

    /// One stored chunk waiting to certify, at a track number the caller picks
    fn chunk_certification(track_number: TrackNumber) -> ChunkCertification {
        let mut track = CompressedTrack::zeroed();
        track.track_number = track_number;
        ChunkCertification {
            written: WrittenTrack { address: Address::new_unique(), track },
            collected: CollectedSignatures {
                aggregated_signature: BlsSignature::zeroed(),
                bitmap: SpoolBitmap::zeroed(),
                signature_count: 0,
                spool_count: usize::from(TAPENET_PROFILE.n()),
                epoch: 1,
                group: GroupIndex(0),
                responses: Vec::new(),
                failures: Vec::new(),
                early_exit: false,
            },
            receipts: Vec::new(),
        }
    }

    /// A client that can pay, so a run reaches the chain unless it returns first
    fn payer_client() -> Tapedrive<LiteSvmRpc, MemoryApi> {
        let mut client = manifest_client(CompressedTrack::zeroed());
        client.payer = Some(Keypair::new(&mut rand::thread_rng()));
        client
    }

    fn manifest_client(track: CompressedTrack) -> Tapedrive<LiteSvmRpc, MemoryApi> {
        let api = MemoryApi::new(move |_, request| {
            if let PeerReq::GetTrack(request) = request {
                assert_eq!(request.track, track.address());
                return PeerRes::GetTrack(Ok(GetTrackRes { track }));
            }
            PeerRes::GetTrack(Err(ApiError::Other("unexpected request".into())))
        });
        let mut state = ProtocolState::default();
        state.system.profile = TAPENET_PROFILE.into();
        state.system.trust_model = TrustModel::Permissionless.into();
        state.current.committee.push(Member::new(Address::new_unique(), TAPE(1)));
        state.touch();
        Tapedrive::from_parts(
            ArcSwap::from_pointee(state),
            Arc::new(PeerManager::new()),
            Arc::new(api),
            Arc::new(RpcClient::from_rpc(LiteSvmRpc::new())),
            None,
        )
    }

    fn make_tape(capacity_bytes: u64, used_bytes: u64, next_track_number: u64) -> Tape {
        let mut tape = Tape::zeroed();
        tape.id = TapeNumber(1);
        tape.authority = Address::new_unique();
        tape.capacity = StorageUnits::from_bytes(capacity_bytes);
        tape.used = StorageUnits::from_bytes(used_bytes);
        tape.active_epoch = EpochNumber(1);
        tape.expiry_epoch = EpochNumber(2);
        tape.tracks.next_number = TrackNumber(next_track_number);
        tape.tracks.tree.next_index = next_track_number;
        tape
    }

    fn entries(chunk_count: TrackNumber, total_size: StorageUnits, profile: ErasureCode) -> Vec<ChunkEntry> {
        (0..chunk_count.as_usize())
            .map(|index| {
                chunk_entry(index, chunk_count, total_size, profile, Address::new_unique())
                    .expect("chunk entry")
            })
            .collect()
    }

    fn sample_manifest_bytes(chunk_count: u64) -> Vec<u8> {
        let key = Hash::from([0x11; 32]);
        let total_size = StorageUnits::from_bytes(tapenet_chunk() * chunk_count);
        let entries = entries(TrackNumber(chunk_count), total_size, TAPENET_PROFILE);
        build_manifest(key, total_size, entries, TAPENET_PROFILE)
            .expect("build manifest")
            .to_bytes()
            .expect("serialize manifest")
    }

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

    #[test]
    fn small_manifest() {
        let manifest_bytes = sample_manifest_bytes(1);

        assert_eq!(
            manifest_write_mode(b"roms/small.bin", &manifest_bytes),
            ManifestWriteMode::Inline
        );
    }

    #[test]
    fn large_manifest() {
        let manifest_bytes = sample_manifest_bytes(256);

        assert_eq!(
            manifest_write_mode(b"roms/large.bin", &manifest_bytes),
            ManifestWriteMode::Coded
        );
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

    // an immutable object's delete is refused before any of its tracks is asked for
    #[tokio::test]
    async fn immutable_object_delete() {
        let tape_key = TapeKey::generate();
        let track = CompressedTrack {
            tape: tape_key.address(),
            state: TrackState::Certified as u64,
            flags: TrackFlags::IMMUTABLE,
            ..CompressedTrack::zeroed()
        };
        let client = manifest_client(track);

        let deleted = client.delete_object_as(&tape_key, track.address()).await;

        assert!(matches!(deleted, Err(TapedriveError::Immutable)));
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
        let track = CompressedTrack {
            tape: tape_key.address(),
            tape_number: TapeNumber(1),
            track_number: TrackNumber(chunk_count),
            key: track_key(name, &data),
            kind: metadata.kind as u64,
            state: TrackState::Certified as u64,
            flags: tape_flags,
            size: metadata.size,
            group: VirtualGroup(0),
            value_hash: metadata.value_hash,
        };
        let client = manifest_client(track);
        let contents = TapeContents::from_tracks(vec![track], tape_flags, track.tape_number);

        let manifest = ensure_stream_manifest(
            &client,
            &tape_key,
            &contents,
            name,
            ContentType::Unknown,
            StorageUnits::from_bytes(tapenet_chunk() * chunk_count),
            &bytes,
        ).await.expect("resume manifest");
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

    // capacity checks include the serialized manifest bytes.
    #[test]
    fn manifest_size() {
        let key = Hash::from([0x11; 32]);
        let total_size = full_chunk_size(TAPENET_PROFILE);
        let entries = entries(TrackNumber(1), total_size, TAPENET_PROFILE);
        let manifest =
            build_manifest(key, total_size, entries, TAPENET_PROFILE).expect("build manifest");
        let manifest_bytes = manifest.to_bytes().expect("serialize manifest");
        let total_required = total_size + StorageUnits::from_bytes(manifest_bytes.len() as u64);
        let tape = make_tape(total_required.to_bytes() - 1, 0, 0);

        let error = preflight(&tape, total_required, TrackNumber(2)).expect_err("preflight should fail");

        match error {
            TapedriveError::InsufficientCapacity { need, available } => {
                assert_eq!(need, total_required);
                assert_eq!(available.to_bytes(), total_required.to_bytes() - 1);
            }
            other => panic!("expected insufficient capacity, got {other}"),
        }
    }

    // a tape's free track slots come from its tree, so clearing the tree
    // frees them while the track counter keeps counting
    #[test]
    fn track_slots() {
        let size = StorageUnits::from_bytes(1);
        let mut tape = make_tape(size.to_bytes(), 0, MAX_TRACKS_PER_TAPE - 1);

        let error = preflight(&tape, size, TrackNumber(2)).expect_err("one slot is left");
        assert!(matches!(error, TapedriveError::Stream(_)));

        tape.tracks.tree = Zeroable::zeroed();

        preflight(&tape, size, TrackNumber(2)).expect("every slot is free");
    }

    // a private stream's chunks take the marker name of the file, and every other chunk stays unnamed
    #[test]
    fn chunk_names() {
        let name = b"stored/name";

        let private = to_chunk_name(TrackFlags::PRIVATE, name).expect("private chunk name");
        let public = to_chunk_name(TrackFlags::NONE, name).expect("public chunk name");
        let unnamed = to_chunk_name(TrackFlags::PRIVATE, UNNAMED_TRACK).expect("unnamed chunk name");

        assert_eq!(private, to_marker_name(name));
        assert_eq!(public, UNNAMED_TRACK);
        assert_eq!(unnamed, UNNAMED_TRACK);
    }

    // a marker name past the chain's name limit is refused before any write
    #[test]
    fn long_chunk_name() {
        let name = vec![b'a'; MAX_NAME_LEN];

        let refused = to_chunk_name(TrackFlags::PRIVATE, &name);

        assert!(matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::NameTooLong { length })) if length == MAX_NAME_LEN + 1
        ));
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
