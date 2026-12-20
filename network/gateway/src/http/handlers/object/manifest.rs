use axum::body::{Body, Bytes};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use std::future::Future;

use futures::stream::{self, Stream, StreamExt};
use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_core::track::types::CompressedTrack;
use tape_crypto::Hash;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_protocol::api::{current_request_id, with_request_id};
use tape_sdk::stream::manifest::ChunkManifest;
use tokio_util::task::AbortOnDropHandle;

use super::decode::decode_track_bytes;
use super::response::{ByteRange, ObjectResponseMetadata, ranged_object_headers};
use crate::http::error::RouteError;
use crate::http::handlers::auth::UpstreamAuth;
use crate::http::handlers::track::track_with_pending;
use crate::http::state::AppState;

/// One chunk a read will serve: its manifest index, the bytes the whole chunk
/// decodes to, and the byte window of it to send. A full read serves every
/// chunk whole; a ranged read skips the head of the first chunk and trims the
/// tail of the last.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedChunk {
    pub index: usize,
    pub decoded_size: u64,
    pub skip: u64,
    pub take: u64,
}

/// Map a byte window onto the manifest's chunk extents: every chunk the
/// half-open window touches, in order. Chunks are contiguous and ordered, so
/// the result is a consecutive run with at most the first and last entries
/// trimmed. Pure manifest arithmetic; no store access.
pub fn chunk_range_plan(
    manifest: &ChunkManifest,
    range: ByteRange,
) -> Vec<PlannedChunk> {
    let mut plan = Vec::new();
    for (index, entry) in manifest.chunks.iter().enumerate() {
        let (offset, size) = (entry.offset.to_bytes(), entry.size.to_bytes());
        if offset >= range.end {
            break;
        }
        if offset + size <= range.start {
            continue;
        }
        plan.push(PlannedChunk {
            index,
            decoded_size: size,
            skip: range.start.saturating_sub(offset),
            take: (offset + size).min(range.end) - offset.max(range.start),
        });
    }
    plan
}

/// One chunk of the response body: the resolved track to decode plus its
/// planned byte window.
#[derive(Clone, Copy)]
struct StreamChunk {
    index: usize,
    track_addr: Address,
    track: CompressedTrack,
    expected_size: u64,
    skip: u64,
    take: u64,
}

/// Resolve the planned chunks' track records, and only those: a ranged read
/// never touches the store for chunks outside its window.
fn resolve_planned_chunks<Db: Store, Cluster: Api, Blockchain: Rpc>(
    state: &AppState<Db, Cluster, Blockchain>,
    tape: Address,
    manifest: &ChunkManifest,
    plan: &[PlannedChunk],
) -> Result<Vec<StreamChunk>, RouteError> {
    let mut chunks = Vec::with_capacity(plan.len());
    for planned in plan {
        let entry = &manifest.chunks[planned.index];
        let chunk_addr = entry.track;
        let chunk = track_with_pending(state, chunk_addr)?.ok_or(RouteError::NotFound)?;
        if chunk.tape != tape {
            return Err(RouteError::BadGateway(format!(
                "manifest chunk {} is on another tape",
                planned.index
            )));
        }
        if !chunk.is_readable() {
            return Err(RouteError::BadGateway(format!(
                "manifest chunk {} is not readable",
                planned.index
            )));
        }

        chunks.push(StreamChunk {
            index: planned.index,
            track_addr: chunk_addr,
            track: chunk,
            expected_size: planned.decoded_size,
            skip: planned.skip,
            take: planned.take,
        });
    }

    Ok(chunks)
}

#[allow(clippy::too_many_arguments)]
pub fn object_stream_response<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    tape: Address,
    manifest: &ChunkManifest,
    plan: &[PlannedChunk],
    metadata: ObjectResponseMetadata,
    etag: Hash,
    total_size: u64,
    range: Option<ByteRange>,
    status: StatusCode,
    auth: UpstreamAuth,
) -> Result<Response, RouteError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let chunks = resolve_planned_chunks(&state, tape, manifest, plan)?;
    let (status, headers) = ranged_object_headers(range, total_size, &metadata, etag, status)?;
    let body = Body::from_stream(manifest_chunk_stream(
        state,
        chunks,
        current_request_id(),
        auth,
    ));
    Ok((status, headers, body).into_response())
}

/// A stream decodes this many segments ahead of the one it sends
const SEGMENT_READ_AHEAD: usize = 2;

fn manifest_chunk_stream<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    chunks: Vec<StreamChunk>,
    request_id: Option<String>,
    auth: UpstreamAuth,
) -> impl Stream<Item = Result<Bytes, RouteError>> + Send + 'static
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let decodes = chunks.into_iter().map(move |chunk| {
        decode_chunk(state.clone(), chunk, request_id.clone(), auth.clone())
    });
    read_ahead(decodes)
}

/// Run tasks on the runtime a few at a time and yield their results in order
fn read_ahead<Item, Task>(
    tasks: impl Iterator<Item = Task> + Send + 'static,
) -> impl Stream<Item = Result<Item, RouteError>> + Send + 'static
where
    Item: Send + 'static,
    Task: Future<Output = Result<Item, RouteError>> + Send + 'static,
{
    stream::iter(tasks.map(|task| AbortOnDropHandle::new(tokio::spawn(task))))
        .buffered(SEGMENT_READ_AHEAD)
        .map(|joined| match joined {
            Ok(result) => result,
            Err(error) => Err(RouteError::Internal(format!("segment decode task: {error}"))),
        })
}

async fn run_in_chunk_scope<F, T>(request_id: Option<String>, auth: UpstreamAuth, work: F) -> T
where
    F: Future<Output = T>,
{
    let scoped = auth.scope(work);
    match request_id {
        Some(id) => with_request_id(id, scoped).await,
        None => scoped.await,
    }
}

async fn decode_chunk<Db, Cluster, Blockchain>(
    state: AppState<Db, Cluster, Blockchain>,
    chunk: StreamChunk,
    request_id: Option<String>,
    auth: UpstreamAuth,
) -> Result<Bytes, RouteError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    // The body runs after the request handler returns Response, so each spawned chunk
    // decode task explicitly enters request_id, read_auth, and (for KeyKind::Chunk) object_name.
    let decoded = run_in_chunk_scope(
        request_id,
        auth.for_track(&chunk.track),
        decode_track_bytes(&state, chunk.track_addr, chunk.track),
    )
    .await?;
    if decoded.bytes.len() as u64 != chunk.expected_size {
        return Err(RouteError::BadGateway(format!(
            "manifest chunk {} size mismatch",
            chunk.index
        )));
    }

    state
        .context
        .metrics
        .add_downloaded(decoded.bytes.len() as u64);

    Ok(Bytes::from(decoded.bytes).slice(chunk.skip as usize..(chunk.skip + chunk.take) as usize))
}

#[cfg(test)]
mod tests {
    use tape_core::types::{StorageUnits, TrackNumber};
    use tape_crypto::Hash;
    use tape_crypto::address::Address;
    use tape_sdk::stream::manifest::{ChunkEntry, ChunkManifest, MANIFEST_VERSION};

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::StreamExt;

    use super::ByteRange;
    use super::{chunk_range_plan, read_ahead};
    use crate::http::error::RouteError;

    // Four contiguous 100-byte chunks with a short 50-byte tail.
    fn manifest() -> ChunkManifest {
        ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: StorageUnits::from_bytes(450),
            chunk_count: TrackNumber(5),
            chunk_size: StorageUnits::from_bytes(100),
            file_key_hash: Hash::default(),
            chunks: [(0, 100), (100, 100), (200, 100), (300, 100), (400, 50)]
                .into_iter()
                .map(|(offset, size)| ChunkEntry {
                    track: Address::new_unique(),
                    offset: StorageUnits::from_bytes(offset),
                    size: StorageUnits::from_bytes(size),
                })
                .collect(),
        }
    }

    fn plan(start: u64, end: u64) -> Vec<(usize, u64, u64)> {
        chunk_range_plan(&manifest(), ByteRange { start, end })
            .into_iter()
            .map(|chunk| (chunk.index, chunk.skip, chunk.take))
            .collect()
    }

    const SEGMENTS: u8 = 4;

    // segments come out in order while the next ones already decode
    #[tokio::test]
    async fn segment_read_ahead() {
        let loading = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (tracking, top) = (loading.clone(), peak.clone());
        let tasks = (0..SEGMENTS).map(move |index| {
            let (loading, peak) = (tracking.clone(), top.clone());
            async move {
                let now = loading.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                let delay = if index == 0 { 30 } else { 5 };
                tokio::time::sleep(Duration::from_millis(delay)).await;
                loading.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, RouteError>(index)
            }
        });

        let order: Vec<u8> = read_ahead(tasks)
            .map(|result| result.expect("segment"))
            .collect()
            .await;

        assert_eq!(order, vec![0, 1, 2, 3]);
        assert!(peak.load(Ordering::SeqCst) >= 2);
    }

    // a lazily streamed multi-chunk response retains ReadAuth and x-tape-object-name
    // inside every spawned chunk task even after the HTTP handler returns Response
    #[tokio::test]
    async fn lazy_stream_preserves_auth() {
        use std::sync::Mutex;

        use axum::body::{Body, Bytes, to_bytes};
        use axum::http::StatusCode;
        use axum::response::{IntoResponse, Response};
        use tape_crypto::ed25519::{Keypair, SecretKey};
        use tape_protocol::api::{
            ReadAuth, current_object_name, current_read_auth, current_request_id,
        };

        use super::run_in_chunk_scope;
        use crate::http::handlers::auth::UpstreamAuth;

        let bob = Keypair::from_secret(SecretKey::from_bytes([0x42; 32]));
        let tape = Address::new_unique();
        let bob_auth = ReadAuth::issue_default(&bob, tape);
        let stored_name = b"photos/2026/large.bin".to_vec();
        let observed = Arc::new(Mutex::new(Vec::new()));

        // Simulate a non-delegate gateway handler building a lazy streaming Response
        // and returning BEFORE any chunk task is polled.
        let build_response = |auth: UpstreamAuth, observed: Arc<Mutex<Vec<_>>>| -> Response {
            let tasks = (0u8..4).map(move |index| {
                let auth = auth.clone();
                let observed = observed.clone();
                run_in_chunk_scope(Some("req-42".to_string()), auth, async move {
                    tokio::task::yield_now().await;
                    observed.lock().expect("lock").push((
                        index,
                        current_read_auth(),
                        current_object_name(),
                        current_request_id(),
                    ));
                    Ok::<Bytes, RouteError>(Bytes::from(vec![index; 8]))
                })
            });
            (StatusCode::OK, Body::from_stream(read_ahead(tasks))).into_response()
        };

        let response = build_response(
            UpstreamAuth {
                read_auth: Some(bob_auth.clone()),
                object_name: Some(stored_name.clone()),
            },
            observed.clone(),
        );

        // Outside the handler, no task-locals exist on the caller task.
        assert_eq!(current_read_auth(), None);
        assert_eq!(current_object_name(), None);

        // Poll the lazy body stream to completion after the handler has returned.
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("stream body");
        assert_eq!(bytes.len(), 32);
        assert_eq!(&bytes[0..8], &[0u8; 8]);
        assert_eq!(&bytes[8..16], &[1u8; 8]);
        assert_eq!(&bytes[16..24], &[2u8; 8]);
        assert_eq!(&bytes[24..32], &[3u8; 8]);

        let seen = observed.lock().expect("lock");
        assert_eq!(seen.len(), 4);
        for (idx, seen_auth, seen_name, seen_req_id) in seen.iter() {
            assert_eq!(seen_auth.as_ref(), Some(&bob_auth), "chunk {idx} missing ReadAuth");
            assert_eq!(
                seen_name.as_deref(),
                Some(stored_name.as_slice()),
                "chunk {idx} missing x-tape-object-name"
            );
            assert_eq!(seen_req_id.as_deref(), Some("req-42"));
        }
    }

    // A range inside one middle chunk decodes only that chunk.
    #[test]
    fn range_within_single_chunk() {
        assert_eq!(plan(210, 260), vec![(2, 10, 50)]);
    }

    // A range spanning a chunk boundary trims head and tail.
    #[test]
    fn range_spanning_boundary() {
        assert_eq!(plan(150, 250), vec![(1, 50, 50), (2, 0, 50)]);
    }

    // A range aligned to chunk boundaries serves whole chunks.
    #[test]
    fn range_exact_chunk_boundaries() {
        assert_eq!(plan(100, 300), vec![(1, 0, 100), (2, 0, 100)]);
    }

    // A suffix range covers the shorter final chunk.
    #[test]
    fn range_short_last_chunk() {
        assert_eq!(plan(380, 450), vec![(3, 80, 20), (4, 0, 50)]);
    }

    #[test]
    fn full_range_serves_everything_untrimmed() {
        assert_eq!(
            plan(0, 450),
            vec![(0, 0, 100), (1, 0, 100), (2, 0, 100), (3, 0, 100), (4, 0, 50)]
        );
    }

    // Planned slice lengths always sum to the requested range length.
    #[test]
    fn range_served_length_sum() {
        for (start, end) in [(0, 1), (99, 101), (150, 420), (399, 450), (0, 450)] {
            let total: u64 = plan(start, end).iter().map(|(_, _, take)| take).sum();
            assert_eq!(total, end - start, "range {start}..{end}");
        }
    }

    // The range plan carries full decoded chunk sizes for metering.
    #[test]
    fn range_plan_metering_sizes() {
        let charged = |start, end| -> u64 {
            chunk_range_plan(&manifest(), ByteRange { start, end })
                .iter()
                .map(|chunk| chunk.decoded_size)
                .sum()
        };

        // One byte inside a middle chunk charges that whole chunk.
        assert_eq!(charged(250, 251), 100);
        // A boundary-spanning range charges both touched chunks.
        assert_eq!(charged(150, 250), 200);
        // The whole object charges every chunk.
        assert_eq!(charged(0, 450), 450);
    }
}
