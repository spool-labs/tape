//! Runs the chunk writes as stages: encode, register, resolve, store, collect and certify

use std::future::Future;
use std::sync::Arc;

use futures::stream::{FuturesOrdered, Stream, StreamExt};
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};

use tape_api::program::tapedrive::TrackAddress;
use tape_api::state::Tape;
use tape_core::prelude::{CompressedTrack, ErasureCode};
use tape_core::track::mirror::ArchiveMirror;
use tape_core::types::{StorageUnits, TrackNumber};
use tape_protocol::Api;
use tape_protocol::api::CertifyRes;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::progress::{Step, UnitKind};
use crate::tapedrive::Tapedrive;
use crate::track::certify::{collect_certification, confirm_certifies};
use crate::track::plan::{encode_blob, UploadPlan};
use crate::track::register::{register_blob_processed, resolve_sent_blob};
use crate::track::resume::{coded_content_address, finish_coded_track, TapeContents};
use crate::track::upload::upload_with_retry;
use crate::track::write::{WrittenTrack, UNTYPED_TRACK};

use super::certify::{certify_chunk_run, ChunkCertification};
use super::error::stream_error;
use super::layout::chunk_entry;
use super::manifest::ChunkEntry;
use super::mirror::{append_to_mirror, reseed_mirror};
use super::pace::{Slot, Slots, coded_chunk_bytes, guard_memory, hold_slices, pace};
use super::write::chunk_sizes;

/// Encoded chunks buffered ahead of the serial register submits, so encoding
/// (seconds of CPU per chunk) overlaps register confirmations.
const ENCODE_AHEAD: usize = 2;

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

/// Run chunk writes as a pipeline: register chunks one at a time at processed
/// level, resolve their track numbers concurrently in track order, keep up to
/// the configured store depth of slice uploads in flight, and certify stored
/// chunks strictly in track order behind the uploads. A local mirror of the tape's
/// track tree supplies certify proofs without per-chunk refetches. Stage
/// errors cancel the whole pipeline; incomplete tracks are left for the
/// recovery worker. Every chunk track is registered under `chunk_name`.
pub(crate) async fn pipeline_chunks<Blockchain, Cluster, Chunks>(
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

// A registered chunk whose encoded slices still need to be stored.
struct RegisteredChunk {
    entry: ChunkEntry,
    written: WrittenTrack,
    plan: UploadPlan,
}

// Chunks are internal fragments addressed by track number, never by name.
struct PendingChunk {
    pub entry: ChunkEntry,
    pub written: WrittenTrack,
    pub receipts: Vec<CertifyRes>,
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::stream;

    use tape_core::encoding::TAPENET_PROFILE;

    use super::*;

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
}
