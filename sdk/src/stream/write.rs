//! Stream write implementation.

use futures::stream;
use tokio::io::{AsyncRead, AsyncReadExt};

use tape_rpc::Rpc;
use tape_api::state::Tape;
use tape_core::prelude::{CompressedTrack, ErasureCode};
use tape_core::track::types::TrackFlags;
use tape_core::types::ContentType;
use tape_core::types::{StorageUnits, TrackNumber};
use tape_crypto::hash::{hash, Hash};
use tape_digest::content_digest::ContentDigest;
use tape_privacy::errors::PrivacyError;
use tape_protocol::Api;
use tape_protocol::api::CertifyRes;

use crate::error::{restore_object_error, TapedriveError};
use crate::keys::operator::TapeOperator;
use crate::keys::tape_key::TapeKey;
use crate::metrics::{Operation, Phase};
use crate::tapedrive::Tapedrive;
use crate::track::helpers::{encrypt_if_private, encrypt_reader_if_private, is_encrypted_write};
use crate::track::network_params;
use crate::track::resume::TapeContents;

use super::error::{stream_error, StreamError};
use super::layout::{chunk_count_for_size, chunk_size, full_chunk_size, validate_stream_size};
use super::manifest::{
    build_manifest, complete_stream, finish_manifest, ChunkEntry, StoredManifest,
    MAX_TRACKS_PER_TAPE,
};
use super::pipeline::pipeline_chunks;
use super::receipt::StreamReceipt;

/// Maximum track slots in a tape (2^TRACK_TREE_HEIGHT).
const MAX_TRACKS: TrackNumber = TrackNumber(MAX_TRACKS_PER_TAPE);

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
    ) -> Result<(CompressedTrack, Vec<CertifyRes>), TapedriveError> {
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
    ) -> Result<(CompressedTrack, Vec<CertifyRes>), TapedriveError> {
        let timer = self
            .timer(Operation::WriteStream, Phase::Total)
            .bytes(size.to_bytes());
        let result =
            store_reader(self, operator, name.as_ref(), content_type, size, None, reader).await;
        timer.finish_result(&result);
        result.map(|manifest| (manifest.written, manifest.receipts))
    }
}

/// Write in-memory bytes as a multi-track stream.
///
/// A write that carries the private flag is encrypted when the operator gives
/// a read key. With no read key its bytes must already be an encrypted object.
pub async fn write_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    data: &[u8],
) -> Result<StreamReceipt, TapedriveError> {
    let flags = client.write_options.flags;
    let stored = encrypt_if_private(client, tape_key, flags, name, content_type, data).await?;
    let payload = stored.payload.as_slice();
    // bytes with no name that are stored as given are hashed whole: they are public, or ciphertext their caller made
    let file_key_hash = match stored.file_key_hash {
        Some(file_key_hash) => file_key_hash,
        None => hash(payload),
    };
    let manifest = store_bytes(
        client,
        tape_key,
        &stored.name,
        stored.content_type,
        file_key_hash,
        payload,
    )
    .await?;
    stored.encrypted_by.check_landed(&manifest.written)?;

    complete_stream(client, tape_key, &manifest).await
}

/// Write bytes from an async reader as a multi-track stream.
///
/// A write that carries the private flag is encrypted under a random salt
/// when the operator gives a read key, since the reader can't be read twice.
/// With no read key its bytes must already be an encrypted object.
pub async fn write_stream<Blockchain: Rpc, Cluster: Api, Reader: AsyncRead + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    reader: Reader,
) -> Result<StreamReceipt, TapedriveError> {
    write_reader(client, tape_key, name, content_type, size, None, reader).await
}

/// Write a private stream encrypted under its content digest, so the same payload gives the same tracks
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
            "a content digest is only for a private write, and this write carries no private flag".into(),
        ));
    }
    if !is_encrypted_write(tape_key, flags, name)? {
        return Err(PrivacyError::MissingKey.into());
    }

    let size = StorageUnits::from_bytes(digest.payload_length().0);
    write_reader(client, tape_key, name, content_type, size, Some(digest), reader).await
}

/// Write a stream from a reader of `size` plain bytes, with the hash pass over them when the caller ran one
pub(crate) async fn write_reader<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    digest: Option<ContentDigest>,
    reader: Reader,
) -> Result<StreamReceipt, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    let manifest =
        store_reader(client, tape_key, name, content_type, size, digest, reader).await?;
    complete_stream(client, tape_key, &manifest).await
}

/// Store a stream from a reader as it goes on the tape, and check what landed
///
/// A private write with no read key is refused before any transaction unless
/// its bytes are already an encrypted object of this size. A stream with no
/// name is refused too when no hash pass came, public or private.
pub(crate) async fn store_reader<Blockchain, Cluster, Reader>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    size: StorageUnits,
    digest: Option<ContentDigest>,
    reader: Reader,
) -> Result<StoredManifest, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Reader: AsyncRead + Unpin,
{
    // a reader that is read once gives its chunk tracks no `file_key_hash` ahead of its bytes
    if name.is_empty() && digest.is_none() {
        return Err(TapedriveError::InvalidArgument(
            "a stream with no name is written from memory or from a file on disk".into(),
        ));
    }
    let flags = client.write_options.flags;
    let stored = encrypt_reader_if_private(
        client,
        tape_key,
        flags,
        name,
        content_type,
        size,
        digest,
        reader,
    )
    .await?;
    // a reader that is read once gives its chunk tracks no `file_key_hash` ahead of its bytes
    let Some(file_key_hash) = stored.file_key_hash else {
        return Err(TapedriveError::InvalidArgument(
            "a stream with no name is written from memory or from a file on disk".into(),
        ));
    };
    let manifest = store_stream(
        client,
        tape_key,
        &stored.name,
        stored.content_type,
        file_key_hash,
        stored.size,
        stored.payload,
    )
    .await
    .map_err(restore_object_error)?;
    stored.encrypted_by.check_landed(&manifest.written)?;

    Ok(manifest)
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

async fn store_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    file_key_hash: Hash,
    data: &[u8],
) -> Result<StoredManifest, TapedriveError> {
    let size = StorageUnits::from_bytes(data.len() as u64);
    validate_stream_size(size).map_err(stream_error)?;
    let profile = stream_profile(client).await?;

    let (tape, chunk_count, contents) =
        start_write(client, tape_key, file_key_hash, size, profile).await?;
    let chunk_sources = stream::iter(
        data.chunks(full_chunk_size(profile).as_usize())
            .map(|chunk| Ok::<_, TapedriveError>(chunk.to_vec())),
    );
    let entries = pipeline_chunks(
        client, tape_key, &tape, size, chunk_count, profile, contents.as_ref(), file_key_hash, chunk_sources,
    )
    .await?;

    finish_manifest(
        client, tape_key, contents.as_ref(), name, content_type, file_key_hash, size, profile, entries,
    )
    .await
}

async fn store_stream<Blockchain: Rpc, Cluster: Api, Reader: AsyncRead + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    name: &[u8],
    content_type: ContentType,
    file_key_hash: Hash,
    size: StorageUnits,
    mut reader: Reader,
) -> Result<StoredManifest, TapedriveError> {
    validate_stream_size(size).map_err(stream_error)?;
    let profile = stream_profile(client).await?;

    let (tape, chunk_count, contents) =
        start_write(client, tape_key, file_key_hash, size, profile).await?;
    let chunk_sources =
        stream::unfold((&mut reader, 0usize), move |(reader, chunk_index)| async move {
            if chunk_index >= chunk_count.as_usize() {
                return None;
            }
            let result = read_chunk(reader, chunk_index, chunk_count, size, profile).await;
            Some((result, (reader, chunk_index + 1)))
        });
    let entries = pipeline_chunks(
        client, tape_key, &tape, size, chunk_count, profile, contents.as_ref(), file_key_hash, chunk_sources,
    )
    .await?;

    verify_stream_drained(&mut reader).await?;
    finish_manifest(
        client, tape_key, contents.as_ref(), name, content_type, file_key_hash, size, profile, entries,
    )
    .await
}

/// The network's profile, which sets how big each chunk track is.
async fn stream_profile<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
) -> Result<ErasureCode, TapedriveError> {
    Ok(network_params(client, Some(Operation::WriteStream)).await?.profile)
}

/// The tape and segment count for a write, plus one listing of the tape on a resume, which skips the capacity preflight
async fn start_write<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    file_key_hash: Hash,
    size: StorageUnits,
    profile: ErasureCode,
) -> Result<(Tape, TrackNumber, Option<TapeContents>), TapedriveError> {
    if !client.write_options.resume {
        let (tape, chunk_count) =
            prepare_write(client, tape_key, file_key_hash, size, profile).await?;
        return Ok((tape, chunk_count, None));
    }
    let chunk_count = chunk_count_for_size(size, profile).map_err(stream_error)?;
    let contents = TapeContents::load(client, tape_key.address()).await?;
    let tape = client.get_tape(&tape_key.address()).await?;
    Ok((tape, chunk_count, Some(contents)))
}

/// Validate the write upfront, returning the fetched tape and the chunk
/// count. The tape carries the pre-stream track tree the pipeline seeds its
/// mirror from, so the pipeline does not refetch it.
async fn prepare_write<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    file_key_hash: Hash,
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
            build_manifest(file_key_hash, size, entries, profile).map_err(stream_error)?;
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

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use bytemuck::Zeroable;

    use tape_api::instruction::MAX_NAME_LEN;
    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::types::{EpochNumber, TapeNumber};
    use tape_crypto::address::Address;
    use tape_crypto::Hash;

    use crate::config::WriteOptions;
    use crate::testing::{entries, Cluster};
    use crate::track::write::{UNNAMED_TRACK, UNTYPED_TRACK};

    use super::*;

    // a stream with no name from a reader that is read once is refused before any request, public or private
    #[tokio::test]
    async fn unnamed_reader() {
        let cassette = TapeKey::generate();
        let payload = vec![0x5Au8; 1024];
        let size = StorageUnits::from_bytes(payload.len() as u64);

        for flags in [TrackFlags::NONE, TrackFlags::PRIVATE] {
            let cluster = Cluster::new();
            let options = WriteOptions { flags, ..WriteOptions::default() };
            let client = cluster.client.with_write_options(options);

            let refused =
                write_stream(&client, &cassette, UNNAMED_TRACK, UNTYPED_TRACK, size, payload.as_slice())
                    .await;

            assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
            assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
        }
    }

    // a stream under a plain name too long to store is refused before the reader is read or any request
    #[tokio::test]
    async fn long_name() {
        let cluster = Cluster::new();
        let cassette = TapeKey::generate();
        let long = vec![b'a'; MAX_NAME_LEN + 1];
        let reason = format!("name takes {} bytes, and the limit is {MAX_NAME_LEN}", long.len());
        let payload = vec![0x5Au8; 1024];
        let size = StorageUnits::from_bytes(payload.len() as u64);
        let mut unread = Cursor::new(payload);

        let refused =
            write_stream(&cluster.client, &cassette, &long, UNTYPED_TRACK, size, &mut unread).await;

        assert!(matches!(refused, Err(TapedriveError::InvalidArgument(told)) if told == reason));
        assert_eq!(unread.position(), 0);
        assert!(cluster.shelf.lock().expect("shelf").requests.is_empty());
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
}
