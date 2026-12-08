//! Drops a landed entry once the index serves it, or once its track has left the tape.

use tracing::warn;

use tape_core::track::types::CompressedTrack;
use tape_crypto::address::Address;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_store::TapeStore;
use tape_store::ops::{TapeOps, TrackOps, track_has_left};
use tape_store::types::{PendingOp, PendingState, PendingWrite};
use tape_store_api::Store;

use crate::http::handlers::resolve::{ResolvedObject, resolve_object};
use crate::staging::StagingStore;
use super::put::{get_flags, is_same_privacy};
use super::run::WriteDrain;

impl<Db, Cluster, Blockchain> WriteDrain<Db, Cluster, Blockchain>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    /// Drop a landed entry once the object index agrees with it.
    pub fn reap(&self, tape: Address, key: &[u8], write: &PendingWrite) -> bool {
        let indexed = match resolve_object(self.context.store.as_ref(), tape, key) {
            Ok(indexed) => indexed,
            Err(error) => {
                warn!(%error, %tape, "s3 drain: object index lookup failed");
                return false;
            }
        };
        let flags = get_flags(write);
        let is_served = match &indexed {
            Some(resolved) => self.is_serving(tape, resolved.track_address, flags),
            None => false,
        };
        let store = self.context.store.as_ref();
        if !reap_landed(&self.staging, store, tape, key, write, indexed.as_ref(), is_served) {
            return false;
        }
        self.retries.clear(tape, key);
        true
    }

    /// Whether readers get a write with `flags` from this track
    ///
    /// The track is certified, which the read path checks the same way, and it is as
    /// private as the write lands. A put of the same bytes with other flags goes to a
    /// new track, and the old one would answer for it until the index moves on.
    fn is_serving(&self, tape: Address, track: Address, flags: u64) -> bool {
        let (serving, tape_row) = match self.get_track_and_tape(tape, track) {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, %track, "s3 drain: track lookup failed");
                return false;
            }
        };
        let is_certified = serving.as_ref().is_some_and(CompressedTrack::is_certified);
        is_certified && is_same_privacy(serving.as_ref(), tape_row.as_ref(), flags)
    }
}

/// Drop a landed entry from the queue once the object index agrees with it, which frees its bytes
///
/// A put stays until its indexed track serves it, certified and as private as the put lands,
/// since reads serve the staged copy until then.
/// An entry whose track left its tape goes too, since the index will never show it.
fn reap_landed<Db: Store>(
    staging: &StagingStore<Db>,
    store: &TapeStore<Db>,
    tape: Address,
    key: &[u8],
    write: &PendingWrite,
    indexed: Option<&ResolvedObject>,
    is_served: bool,
) -> bool {
    // A stream's index ETag is its manifest's, so a put also shows once the index binds the key to the track it landed on.
    let landed = match write.state {
        PendingState::Landed { track } => Some(track),
        PendingState::Queued | PendingState::Failed { .. } => None,
    };
    let is_visible = match write.op {
        PendingOp::Put { etag, .. } => is_served && indexed.is_some_and(|resolved| {
            resolved.etag == etag || landed == Some(resolved.track_address)
        }),
        PendingOp::Delete { .. } => indexed.is_none(),
    };
    if !is_visible && !is_stranded(store, tape, write) {
        return false;
    }

    if let Err(error) = staging.remove(tape, key, write.seq) {
        warn!(%error, %tape, "s3 drain: dropping a landed entry failed");
        return false;
    }
    true
}

/// Whether a landed entry's track has left its tape: the tape was rewound,
/// renewed or closed after the write landed. The index will never show the
/// object, so the entry would wait for good.
fn is_stranded<Db: Store>(store: &TapeStore<Db>, tape: Address, write: &PendingWrite) -> bool {
    let PendingState::Landed { track } = write.state else {
        return false;
    };
    let (Ok(Some(track)), Ok(tape_row)) = (store.get_track(track), store.get_tape(tape)) else {
        return false;
    };
    track_has_left(tape_row.as_ref(), &track)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tape_api::program::tapedrive::TrackAddress;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{ContentType, EpochNumber, StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::Hash;
    use tape_store::types::TapeInfo;
    use tape_store_memory::MemoryStore;

    use super::*;

    /// A certified track on `tape` with `flags`
    fn track_with(tape: Address, flags: u64) -> CompressedTrack {
        CompressedTrack {
            tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number: TrackNumber(0),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: flags as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(1024),
            group: VirtualGroup(0),
            value_hash: Hash::new_unique(),
        }
    }

    // a landed write is stranded once its tape is rewound past its track or
    // closed, and a queued write never is
    #[test]
    fn stranded_by_rewind() {
        let store = TapeStore::new(MemoryStore::new());
        let tape = Address::new_unique();
        let tape_number = TapeNumber(1);
        let row = TapeInfo::new(tape_number, 0, EpochNumber(100), TrackNumber(1));
        store.put_tape(tape, row.clone()).expect("tape row");

        let written = track_with(tape, TrackFlags::NONE);
        let track = written.address();
        store.put_track(track, written).expect("track");

        let put = PendingOp::Put {
            content_type: ContentType::Unknown,
            etag: Hash::new_unique(),
            size: 1024,
            block_time: 1_700_000_000,
            old_track: None,
            flags: TrackFlags::NONE,
        };
        let landed = PendingWrite { seq: 1, op: put.clone(), state: PendingState::Landed { track } };
        let queued = PendingWrite { seq: 2, op: put, state: PendingState::Queued };
        assert!(!is_stranded(&store, tape, &landed));

        let rewound = TapeInfo { tree_start: TrackNumber(1), ..row };
        store.put_tape(tape, rewound).expect("tape row");
        assert!(is_stranded(&store, tape, &landed));
        assert!(!is_stranded(&store, tape, &queued));

        store.delete_tape(tape).expect("close tape");
        assert!(is_stranded(&store, tape, &landed));
    }

    // a landed stream is reaped once the index binds its key to the manifest the drain wrote, which frees its bytes
    #[tokio::test]
    async fn landed_stream_is_reaped() {
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let tape = Address::new([5u8; 32]);
        let manifest = Address::new([6u8; 32]);
        let etag = Hash([1u8; 32]);
        let flags = TrackFlags::NONE;
        staging
            .enqueue_put(tape, b"big", vec![7u8; 16], ContentType::Unknown, etag, 1_700_000_000, flags)
            .await
            .expect("enqueue put");
        let seq = staging.entry(tape, b"big").expect("entry").expect("queued").seq;
        staging
            .set_state(tape, b"big", seq, PendingState::Landed { track: manifest })
            .expect("land");
        let write = staging.entry(tape, b"big").expect("entry").expect("landed");
        // The index holds the manifest's ETag, and the queue holds the whole body's.
        let indexed = ResolvedObject {
            track_address: manifest,
            size: 16,
            etag: Hash([2u8; 32]),
            block_time: None,
            content_type: ContentType::Unknown,
        };

        assert!(reap_landed(&staging, &store, tape, b"big", &write, Some(&indexed), true), "the landed stream stays queued");
        assert_eq!(staging.queued_bytes(), 0);
    }

    // a landed put keeps its staged bytes until its indexed track is certified, then the reap frees them
    #[tokio::test]
    async fn landed_put_waits_for_certify() {
        let store = Arc::new(TapeStore::new(MemoryStore::new()));
        let staging = StagingStore::try_new(store.clone()).expect("open queue");
        let tape = Address::new([5u8; 32]);
        let track = Address::new([6u8; 32]);
        let etag = Hash([1u8; 32]);
        let flags = TrackFlags::NONE;
        staging
            .enqueue_put(tape, b"key", vec![7u8; 16], ContentType::Unknown, etag, 1_700_000_000, flags)
            .await
            .expect("enqueue put");
        let seq = staging.entry(tape, b"key").expect("entry").expect("queued").seq;
        staging
            .set_state(tape, b"key", seq, PendingState::Landed { track })
            .expect("land");
        let write = staging.entry(tape, b"key").expect("entry").expect("landed");
        let indexed = ResolvedObject {
            track_address: track,
            size: 16,
            etag,
            block_time: None,
            content_type: ContentType::Unknown,
        };

        assert!(!reap_landed(&staging, &store, tape, b"key", &write, Some(&indexed), false), "an uncertified put was reaped");
        assert_eq!(staging.queued_bytes(), 16);
        assert!(reap_landed(&staging, &store, tape, b"key", &write, Some(&indexed), true), "a certified put stays queued");
        assert_eq!(staging.queued_bytes(), 0);
    }
}
