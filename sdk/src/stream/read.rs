//! Stream read implementation.
//!
//! Reads a manifest track, fetches its segment tracks with a short read-ahead,
//! and reassembles the original byte stream.

use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use futures::stream::{self, Stream, StreamExt};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::join;

use tape_rpc::Rpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_protocol::Api;

use crate::error::TapedriveError;
use crate::metrics::{Metrics, Operation, Phase, Timer};
use crate::progress::{Step, UnitKind};
use crate::tapedrive::Tapedrive;
use crate::track::ReadRole;

use super::error::StreamError;
use super::manifest::{ChunkEntry, ChunkManifest};

/// A file's chunk tracks are looked up this many at a time
const CHUNK_LOOKUPS: usize = 16;

/// Read a manifest track and return the full stream contents in memory.
pub async fn read_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    manifest_address: &Address,
) -> Result<Vec<u8>, TapedriveError> {
    let (manifest, manifest_track) = read_manifest(client, manifest_address).await?;
    read_manifest_bytes(client, &manifest, &manifest_track).await
}

/// Read a manifest track and write the reconstructed stream into an async sink.
pub async fn read_into<Blockchain: Rpc, Cluster: Api, Writer: AsyncWrite + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    manifest_address: &Address,
    mut writer: Writer,
) -> Result<(), TapedriveError> {
    let (manifest, manifest_track) = read_manifest(client, manifest_address).await?;
    read_manifest_into(client, &manifest, &manifest_track, &mut writer).await
}

/// Load and validate the manifest plus its track metadata.
pub(crate) async fn read_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    manifest_address: &Address,
) -> Result<(ChunkManifest, CompressedTrack), TapedriveError> {
    let metadata = client.timer(Operation::ReadStream, Phase::TrackMetadata);
    let manifest_track = client.get_track(manifest_address).await;
    metadata.finish_result(&manifest_track);
    let manifest_track = manifest_track?;
    let manifest_bytes = client
        .read_known(manifest_address, manifest_track, Operation::ReadStream, ReadRole::Part)
        .await?;
    let profile = client.params().await?.profile;
    let manifest = ChunkManifest::from_bytes(&manifest_bytes, profile)
        .map_err(|error| stream_error(StreamError::Manifest(format!("invalid manifest: {error}"))))?;
    Ok((manifest, manifest_track))
}

/// List the chunk tracks that belong to a file, in stream order
///
/// A large file's own track is its manifest. Its chunks are the tracks the
/// manifest lists that sit on the file's tape with `key_kind` `Chunk` and
/// the file track's `key_hash`, so bytes that only look like a manifest
/// reach no other file's tracks. A chunk that is gone is left out. A file of
/// one track has no chunks.
pub(crate) async fn list_file_chunks<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    file: &CompressedTrack,
) -> Result<Vec<CompressedTrack>, TapedriveError> {
    let Some(manifest) = read_file_manifest(client, file).await? else {
        return Ok(Vec::new());
    };

    let listed: Vec<Address> = manifest.chunks.iter().map(|entry| entry.track).collect();
    let lookups = listed
        .into_iter()
        .map(|track| async move { client.get_track(&track).await });
    let mut found = stream::iter(lookups).buffered(CHUNK_LOOKUPS);
    let mut chunks = Vec::with_capacity(manifest.chunks.len());
    while let Some(lookup) = found.next().await {
        let chunk = match lookup {
            Ok(chunk) => chunk,
            Err(TapedriveError::NotFound) => continue,
            Err(error) => return Err(error),
        };
        let is_chunk_of_file = chunk.tape == file.tape
            && chunk.key_kind_enum() == Some(KeyKind::Chunk)
            && chunk.key_hash == file.key_hash;
        if is_chunk_of_file {
            chunks.push(chunk);
        }
    }

    Ok(chunks)
}

/// Read a file's own track as a manifest, when it is one
///
/// A track whose size no manifest has is plain bytes and is not read. A
/// track that isn't certified can't be read, so it counts as plain bytes too.
async fn read_file_manifest<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    file: &CompressedTrack,
) -> Result<Option<ChunkManifest>, TapedriveError> {
    if !file.is_certified() || !ChunkManifest::is_size(file.size) {
        return Ok(None);
    }

    let bytes = client
        .read_known(&file.address(), *file, Operation::ReadStream, ReadRole::Part)
        .await?;
    let profile = client.params().await?.profile;

    Ok(ChunkManifest::from_bytes(&bytes, profile).ok())
}

/// Reassemble a stream in memory from a manifest the caller already parsed
pub(crate) async fn read_manifest_bytes<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    manifest: &ChunkManifest,
    manifest_track: &CompressedTrack,
) -> Result<Vec<u8>, TapedriveError> {
    let mut buffer = MemoryWriter::new(manifest.total_size)?;
    read_manifest_into(client, manifest, manifest_track, &mut buffer).await?;
    Ok(buffer.into_inner())
}

/// A stream read loads this many segments while it writes the previous one
pub const STREAM_READ_AHEAD: usize = 2;

/// Stream manifest segments into an async writer in order, reading ahead while each one is written.
pub(crate) async fn read_manifest_into<Blockchain: Rpc, Cluster: Api, Writer: AsyncWrite + Unpin>(
    client: &Tapedrive<Blockchain, Cluster>,
    manifest: &ChunkManifest,
    manifest_track: &CompressedTrack,
    writer: &mut Writer,
) -> Result<(), TapedriveError> {
    let tape = manifest_track.tape;
    let sizes = manifest.chunks.iter().map(|entry| entry.size).collect();
    client.report(Step::Planned { kind: UnitKind::Chunk, sizes });
    let reads = manifest
        .chunks
        .iter()
        .enumerate()
        .map(|(index, entry)| read_segment(client, tape, index, entry));
    let reads = pin!(stream::iter(reads).buffered(STREAM_READ_AHEAD));
    let total_written = write_in_order(reads, writer, client.metrics.as_ref()).await?;

    let write_sink = client.timer(Operation::ReadStream, Phase::WriteSink);
    let result = writer.flush().await;
    write_sink.finish_result(&result);
    result?;

    if total_written != manifest.total_size {
        return Err(stream_error(StreamError::Integrity(format!(
            "reassembled size mismatch: expected {}, got {total_written}",
            manifest.total_size
        ))));
    }

    Ok(())
}

async fn read_segment<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape: Address,
    index: usize,
    entry: &ChunkEntry,
) -> Result<Vec<u8>, TapedriveError> {
    let track = client.get_track(&entry.track).await?;
    if track.tape != tape || track.address() != entry.track {
        return Err(stream_error(StreamError::Chunk(format!(
            "segment {index} is another track: manifest lists {}",
            entry.track
        ))));
    }
    client.report(Step::Fetching { unit: index, track: entry.track });
    let data = client
        .read_known(&entry.track, track, Operation::ReadStream, ReadRole::Part)
        .await?;
    if StorageUnits::from_bytes(data.len() as u64) != entry.size {
        return Err(stream_error(StreamError::Chunk(format!(
            "segment {index} size mismatch: expected {}, got {}",
            entry.size,
            data.len()
        ))));
    }
    Ok(data)
}

/// Write each segment to the sink in order while the reads behind it keep loading
async fn write_in_order<Reads, Writer>(
    mut reads: Reads,
    writer: &mut Writer,
    metrics: &dyn Metrics,
) -> Result<StorageUnits, TapedriveError>
where
    Reads: Stream<Item = Result<Vec<u8>, TapedriveError>> + Unpin,
    Writer: AsyncWrite + Unpin,
{
    let mut written = StorageUnits::zero();
    let mut next = reads.next().await;
    while let Some(segment) = next {
        let segment = segment?;
        let write_sink = Timer::start(metrics, Operation::ReadStream, Phase::WriteSink)
            .bytes(segment.len() as u64);
        let (result, following) = join!(writer.write_all(&segment), reads.next());
        write_sink.finish_result(&result);
        result?;

        written = written
            .checked_add(StorageUnits::from_bytes(segment.len() as u64))
            .ok_or_else(|| stream_error(StreamError::Integrity("stream size overflow".into())))?;
        next = following;
    }
    Ok(written)
}

fn stream_error(error: StreamError) -> TapedriveError {
    TapedriveError::Stream(error.to_string())
}

struct MemoryWriter {
    data: Vec<u8>,
}

impl MemoryWriter {
    fn new(total_size: StorageUnits) -> Result<Self, TapedriveError> {
        let capacity = usize::try_from(total_size.to_bytes()).map_err(|_| {
            stream_error(StreamError::InvalidInput(
                "stream too large to fit in memory".into(),
            ))
        })?;

        Ok(Self {
            data: Vec::with_capacity(capacity),
        })
    }

    fn into_inner(self) -> Vec<u8> {
        self.data
    }
}

impl AsyncWrite for MemoryWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _ctx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        self.data.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _ctx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _ctx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tape_core::encoding::TAPENET_PROFILE;
    use tape_core::track::types::TrackFlags;
    use tape_core::types::TrackNumber;
    use tape_crypto::hash::hash;
    use tape_crypto::Hash;

    use crate::metrics::Noop;
    use crate::stream::manifest::{max_track_size, MANIFEST_VERSION};
    use crate::testing::{inline_track, Cluster, GET_TRACK_DATA};

    use super::*;

    const SEGMENTS: u8 = 4;
    const NAME: &[u8] = b"films/a.bin";
    const BYTES: &[u8] = b"stored bytes";

    /// The bytes of a manifest that lists these tracks as full chunks
    fn manifest_bytes(file_key_hash: Hash, listed: &[CompressedTrack]) -> Vec<u8> {
        let full = max_track_size(TAPENET_PROFILE) as u64;
        let mut chunks = Vec::new();
        for (position, track) in listed.iter().enumerate() {
            chunks.push(ChunkEntry {
                track: track.address(),
                offset: StorageUnits::from_bytes(position as u64 * full),
                size: StorageUnits::from_bytes(full),
            });
        }
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: StorageUnits::from_bytes(listed.len() as u64 * full),
            chunk_count: TrackNumber(listed.len() as u64),
            chunk_size: StorageUnits::from_bytes(full),
            file_key_hash,
            chunks,
        };

        manifest.to_bytes().expect("manifest bytes")
    }

    /// A public inline track of `BYTES` on a tape
    fn build_track(tape: Address, key_kind: KeyKind, key_hash: Hash, number: u64) -> CompressedTrack {
        inline_track(tape, key_kind, key_hash, number, TrackFlags::NONE, BYTES)
    }

    // a file's chunks are the listed `Chunk` tracks on its tape with its `key_hash`, and one that is gone is left out
    #[tokio::test]
    async fn file_chunks() {
        let named = (KeyKind::Name, hash(NAME));
        let unnamed = (KeyKind::Value, hash(b"a large file"));

        for (file_kind, file_key_hash) in [named, unnamed] {
            let cluster = Cluster::new();
            let tape = Address::new_unique();
            let first = build_track(tape, KeyKind::Chunk, file_key_hash, 0);
            let other_file = build_track(tape, KeyKind::Chunk, hash(b"another file"), 1);
            let elsewhere = build_track(Address::new_unique(), KeyKind::Chunk, file_key_hash, 2);
            let gone = build_track(tape, KeyKind::Chunk, file_key_hash, 3);
            let same_name = build_track(tape, KeyKind::Name, file_key_hash, 4);
            let same_value = build_track(tape, KeyKind::Value, file_key_hash, 5);
            let mut unset = build_track(tape, KeyKind::Chunk, file_key_hash, 6);
            unset.key_kind = 0;
            let last = build_track(tape, KeyKind::Chunk, file_key_hash, 7);
            let listed = [first, other_file, elsewhere, gone, same_name, same_value, unset, last];
            let manifest = manifest_bytes(file_key_hash, &listed);
            let flags = TrackFlags::NONE;
            let file = inline_track(tape, file_kind, file_key_hash, 8, flags, &manifest);
            cluster.hold(file, &manifest);
            for held in [first, other_file, elsewhere, same_name, same_value, unset, last] {
                cluster.hold(held, BYTES);
            }

            let chunks = list_file_chunks(&cluster.client, &file)
                .await
                .expect("list the chunks");

            assert_eq!(chunks, [first, last]);
        }
    }

    // a file whose size no manifest has is not read
    #[tokio::test]
    async fn plain_file() {
        let cluster = Cluster::new();
        let file = build_track(Address::new_unique(), KeyKind::Name, hash(NAME), 0);
        cluster.hold(file, BYTES);

        let chunks = list_file_chunks(&cluster.client, &file)
            .await
            .expect("list the chunks");

        assert!(chunks.is_empty());
        assert_eq!(cluster.count(GET_TRACK_DATA), 0);
    }

    // bytes of a manifest's size that decode as none are a plain file
    #[tokio::test]
    async fn manifest_sized() {
        let cluster = Cluster::new();
        let chunk = build_track(Address::new_unique(), KeyKind::Chunk, hash(NAME), 0);
        let bytes = vec![0x5A; manifest_bytes(hash(NAME), &[chunk]).len()];
        let flags = TrackFlags::NONE;
        let file = inline_track(Address::new_unique(), KeyKind::Name, hash(NAME), 1, flags, &bytes);
        cluster.hold(file, &bytes);

        let chunks = list_file_chunks(&cluster.client, &file)
            .await
            .expect("list the chunks");

        assert!(chunks.is_empty());
        assert_eq!(cluster.count(GET_TRACK_DATA), 1);
    }

    // segments reach the sink in order while later ones load during each write
    #[tokio::test]
    async fn read_ahead() {
        let loading = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let reads = (0..SEGMENTS).map(|index| {
            let (loading, peak) = (loading.clone(), peak.clone());
            async move {
                let now = loading.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                let delay = if index == 0 { 30 } else { 5 };
                tokio::time::sleep(Duration::from_millis(delay)).await;
                loading.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, TapedriveError>(vec![index; 2])
            }
        });
        let reads = pin!(stream::iter(reads).buffered(STREAM_READ_AHEAD));
        let mut sink = Vec::new();

        let written = write_in_order(reads, &mut sink, &Noop).await.expect("write");

        assert_eq!(sink, vec![0, 0, 1, 1, 2, 2, 3, 3]);
        assert_eq!(written, StorageUnits::from_bytes(8));
        assert!(peak.load(Ordering::SeqCst) >= 2);
    }
}
