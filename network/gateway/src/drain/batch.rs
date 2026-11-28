//! Sends queued puts out together: which entry may share a batch, where a run is cut, one batch through the SDK.

use std::ops::Range;

use tracing::warn;

use tape_core::track::types::TrackFlags;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_sdk::object::{MAX_OBJECT_BATCH_BYTES, MAX_OBJECT_BATCH_ITEMS, ObjectBatchItem};
use tape_sdk::stream::manifest::max_track_size;
use tape_store::types::{PendingOp, PendingWrite};
use tape_store_api::Store;

use crate::http::handlers::resolve::resolve_object;
use super::failure::{Failure, classify};
use super::put::get_flags;
use super::run::WriteDrain;

/// A queued put headed for a batch
pub struct Candidate {
    name: String,
    write: PendingWrite,
    old_track: Option<Address>,
}

impl Candidate {
    fn size(&self) -> u64 {
        match self.write.op {
            PendingOp::Put { size, .. } => size,
            PendingOp::Delete { .. } => 0,
        }
    }

    fn flags(&self) -> u64 {
        get_flags(&self.write)
    }
}

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// A queued put that can share a batch: a fresh object of one track, or one replacing different content
    pub fn batch_candidate(&self, tape: Address, key: &[u8], write: &PendingWrite) -> Option<Candidate> {
        let PendingOp::Put { etag, size, old_track, .. } = write.op else {
            return None;
        };
        let name = String::from_utf8(key.to_vec()).ok()?;
        let max_size = max_track_size(self.context.params().profile) as u64;
        if name.is_empty() || name.contains(['\0', '\n', '\r']) || size > max_size {
            return None;
        }
        // The single path handles matching content, whether landed or left to finish.
        let indexed = resolve_object(self.context.store.as_ref(), tape, key).ok()?;
        if indexed.as_ref().is_some_and(|object| object.etag == etag) {
            return None;
        }
        Some(Candidate {
            name,
            write: write.clone(),
            old_track: old_track.or(indexed.map(|object| object.track_address)),
        })
    }

    /// Write consecutive batchable puts in runs within the batch limits, each run with one set of flags
    pub async fn write_run(&self, tape: Address, candidates: Vec<Candidate>) {
        let mut sizes = Vec::with_capacity(candidates.len());
        let mut flags = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            sizes.push(candidate.size());
            flags.push(candidate.flags());
        }
        let mut candidates = candidates.into_iter();
        for run in split_runs(&sizes, &flags) {
            let run_flags = flags.get(run.start).copied().unwrap_or(TrackFlags::NONE);
            let batch: Vec<Candidate> = candidates.by_ref().take(run.len()).collect();
            self.write_batch(tape, batch, run_flags).await;
        }
    }

    /// One batch through the SDK pipeline, every track with `flags`; a rejected batch retries its entries one by one
    async fn write_batch(&self, tape: Address, candidates: Vec<Candidate>, flags: u64) {
        let mut items = Vec::with_capacity(candidates.len());
        let mut entries = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let key = candidate.name.as_bytes().to_vec();
            let Ok(Some(data)) = self.staging.bytes(tape, &key) else {
                // A row without bytes gets the single path's error.
                self.attempt(tape, &key, &candidate.write).await;
                continue;
            };
            let PendingOp::Put { content_type, etag, .. } = candidate.write.op else {
                continue;
            };
            items.push(ObjectBatchItem {
                name: candidate.name,
                data,
                content_type,
                plan: self.staging.take_plan(&etag),
            });
            entries.push((key, candidate.write, candidate.old_track));
        }
        if items.is_empty() {
            return;
        }

        let written = self
            .write_ctx
            .write_objects(self.context.as_ref(), tape, items, flags)
            .await;
        match written {
            Ok(receipts) => {
                for ((key, write, old_track), receipt) in entries.iter().zip(receipts) {
                    let replaced = old_track.filter(|old_track| *old_track != receipt.address);
                    self.set_replaced(tape, key, write, replaced);
                    self.landed(tape, key, write, receipt.address);
                }
            }
            // The whole batch was in flight when its tape was cleared.
            Err(TapedriveError::TrackLeftTape) => {
                for (key, write, _) in &entries {
                    self.drop_left(tape, key, write);
                }
            }
            Err(error) if entries.len() == 1 || !matches!(classify(&error), Failure::Permanent) => {
                for (key, write, _) in &entries {
                    self.record_failure(tape, key, write, &error);
                }
            }
            Err(error) => {
                warn!(%error, %tape, entries = entries.len(), "s3 drain: batch rejected, writing its entries one by one");
                for (key, write, _) in &entries {
                    self.attempt(tape, key, write).await;
                }
            }
        }
    }
}

/// Cut consecutive puts into runs within the batch's item and byte limits, in queue order
///
/// A run also ends where the flags change, since one batch writes every track with one set.
fn split_runs(sizes: &[u64], flags: &[u64]) -> Vec<Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    let mut bytes = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        let is_full = index - start == MAX_OBJECT_BATCH_ITEMS
            || bytes + size > MAX_OBJECT_BATCH_BYTES;
        let is_flagged_apart = flags.get(index) != flags.get(start);
        if (is_full || is_flagged_apart) && index > start {
            runs.push(start..index);
            start = index;
            bytes = 0;
        }
        bytes += size;
    }
    if start < sizes.len() {
        runs.push(start..sizes.len());
    }
    runs
}

#[cfg(test)]
mod tests {
    use tape_sdk::stream::manifest::MAX_TRACK_SIZE;

    use super::*;

    // a burst of small puts goes out in runs of the batch's item limit
    #[test]
    fn item_runs() {
        let sizes = vec![4096; 40];
        let flags = vec![TrackFlags::NONE; 40];

        assert_eq!(split_runs(&sizes, &flags), vec![0..32, 32..40]);
    }

    // large puts cut a run at the batch's byte limit
    #[test]
    fn byte_runs() {
        let chunk = MAX_TRACK_SIZE as u64;
        let sizes = vec![chunk, chunk, chunk, chunk, chunk, 1];
        let flags = vec![TrackFlags::NONE; 6];

        assert_eq!(split_runs(&sizes, &flags), vec![0..4, 4..6]);
        assert!(split_runs(&[], &[]).is_empty());
    }

    // a run ends where the flags change, so no batch mixes marked and unmarked puts
    #[test]
    fn flag_runs() {
        let private = TrackFlags::PRIVATE;
        let none = TrackFlags::NONE;
        let sizes = vec![4096; 5];
        let flags = vec![none, none, private, private, none];

        assert_eq!(split_runs(&sizes, &flags), vec![0..2, 2..4, 4..5]);
    }
}
