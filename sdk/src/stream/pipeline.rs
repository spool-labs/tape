//! Runs the chunk writes as stages: encode, register, resolve and store

use std::future::Future;
use std::sync::Arc;

use futures::stream::{FuturesOrdered, Stream, StreamExt};
use tokio::sync::{mpsc, oneshot, watch};

use tape_api::program::tapedrive::TrackAddress;
use tape_core::prelude::{CompressedTrack, ErasureCode};
use tape_core::track::data::{KeyInput, KeyInputSlice};
use tape_core::types::{StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::hash::Hash;
use tape_protocol::Api;
use tape_rpc::Rpc;

use crate::error::TapedriveError;
use crate::keys::operator::TapeOperator;
use crate::metrics::Operation;
use crate::progress::{Step, UnitKind};
use crate::tapedrive::Tapedrive;
use crate::track::plan::{encode_blob, UploadPlan};
use crate::track::register::{register_coded_processed, resolve_sent_coded};
use crate::track::resume::{finish_coded_track, TapeContents};
use crate::track::upload::{ensure_on_tape, upload_with_retry};

use super::error::stream_error;
use super::layout::chunk_entry;
use super::manifest::ChunkEntry;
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

/// Run chunk writes as a pipeline: register chunks one at a time at processed
/// level, resolve their track numbers concurrently in track order, and keep up
/// to the configured store depth of slice uploads in flight. Stage errors
/// cancel the whole pipeline; incomplete tracks are left for the recovery
/// worker. Every chunk track carries `file_key_hash`, the `key_hash` of the
/// stream's file track.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn pipeline_chunks<Blockchain, Cluster, Chunks>(
    client: &Tapedrive<Blockchain, Cluster>,
    tape_key: &impl TapeOperator,
    tape_id: TapeNumber,
    size: StorageUnits,
    chunk_count: TrackNumber,
    profile: ErasureCode,
    contents: Option<&TapeContents>,
    file_key_hash: Hash,
    chunk_sources: Chunks,
) -> Result<Vec<ChunkEntry>, TapedriveError>
where
    Blockchain: Rpc,
    Cluster: Api,
    Chunks: Stream<Item = Result<Vec<u8>, TapedriveError>>,
{
    report_plan(client, size, profile)?;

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
    let register_stage = async move {
        let mut resumed = Vec::new();
        while let Some((chunk_index, plan)) = encoded_receiver.recv().await {
            if let Some(existing) = held_segment(client, tape_key, contents, file_key_hash, &plan)? {
                let finished = finish_coded_track(
                    client,
                    tape_key,
                    existing,
                    &plan,
                    Operation::WriteStream,
                    chunk_index,
                )
                .await?;
                let entry = chunk_entry(chunk_index, chunk_count, size, profile, finished.address());
                resumed.push((finished, entry.map_err(stream_error)?));
                continue;
            }

            client.report(Step::Registering { unit: chunk_index });
            let sent = register_coded_processed(
                client,
                tape_key,
                Some(tape_id),
                KeyInput::Chunk(file_key_hash),
                plan,
                Operation::WriteStream,
                client.write_options.flags,
            )
            .await?;
            if sent_sender.send((chunk_index, sent)).await.is_err() {
                return Ok(resumed);
            }
        }
        Ok::<_, TapedriveError>(resumed)
    };

    // Resolving fetches each register's track-written event at confirmed
    // level; FuturesOrdered overlaps those waits while emitting chunks in track
    // order.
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
                        Some((chunk_index, sent)) => in_flight.push_back(async move {
                            resolve_sent_coded(client, sent)
                                .await
                                .map(|resolved| (chunk_index, resolved))
                        }),
                        None => is_registering = false,
                    }
                }
                // Safe: FuturesOrdered::next only removes a future once it
                // completes; a cancelled poll leaves every resolve in place.
                resolved = in_flight.next(), if !in_flight.is_empty() => {
                    let Some(resolved) = resolved else { continue };
                    let (chunk_index, (written, plan)) = resolved?;
                    let address = written.address();
                    client.report(Step::Storing { unit: chunk_index, track: address });
                    let entry = chunk_entry(chunk_index, chunk_count, size, profile, address);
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
        let mut stored_entries = Vec::with_capacity(chunk_count.as_usize());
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
                        Some(registered) => {
                            in_flight.push_back(store_chunk(client, tape_key, registered))
                        }
                        None => is_registering = false,
                    }
                }
                // Safe: FuturesOrdered::next only removes a future once it
                // completes; a cancelled poll leaves every upload in place.
                stored = in_flight.next(), if !in_flight.is_empty() => {
                    let Some(stored) = stored else { continue };
                    stored_entries.push(stored?);
                }
            }
        }
        Ok::<_, TapedriveError>(stored_entries)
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

    let ((), (), resumed, (), mut stored) = tokio::try_join!(
        pace_stage,
        encode_stage,
        register_stage,
        resolve_stage,
        store_stage
    )?;

    stored.extend(resumed);
    // Ensure no chunk left the tape (via rewind/renew/close) while the stream was in flight
    // before the caller writes a manifest referencing these chunk tracks.
    if let Some((earliest, _)) = stored.iter().min_by_key(|(track, _)| track.track_number) {
        ensure_on_tape(client, earliest).await?;
    }

    let mut entries: Vec<ChunkEntry> = stored.into_iter().map(|(_, entry)| entry).collect();
    entries.sort_by_key(|entry| entry.offset);
    Ok(entries)
}

// A registered chunk whose encoded slices still need to be stored.
struct RegisteredChunk {
    entry: ChunkEntry,
    written: CompressedTrack,
    plan: UploadPlan,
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
    file_key_hash: Hash,
    plan: &UploadPlan,
) -> Result<Option<CompressedTrack>, TapedriveError> {
    let Some(contents) = contents else {
        return Ok(None);
    };
    let chunk = KeyInputSlice::Chunk(file_key_hash);
    contents.find_coded(tape_key.address(), chunk, plan, client.write_options.flags)
}

/// Upload a registered chunk's slices, dropping them once stored.
async fn store_chunk<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    operator: &impl TapeOperator,
    registered: RegisteredChunk,
) -> Result<(CompressedTrack, ChunkEntry), TapedriveError> {
    let RegisteredChunk { entry, written, plan } = registered;
    upload_with_retry(client, operator, &written, &plan, Operation::WriteStream).await?;
    ensure_on_tape(client, &written).await?;

    // A straggler push keeps its slice, and the chunk's slot, until it ends
    drop(plan);
    client.report(Step::Done { track: written.address() });
    Ok((written, entry))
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
