//! Fetch and decode snapshot logs from the network during bootstrap, and
//! persist the verified chunk-track metadata so a late node takes durable
//! custody. The `enumerate -> verify -> fetch -> decode` pipeline lives in
//! `tape_protocol::snapshot`; this wires it to the node's rpc/api/state.

use std::sync::Arc;

use tape_rpc::Rpc;
use tape_store_api::Store;
use tape_api::program::tapedrive::{snapshot_tape_pda, TrackAddress, SYSTEM_ADDRESS};
use tape_core::tape::{snapshot_tape_number, TapeFlags};
use tape_core::track::data::BlobData;
use tape_core::types::{EpochNumber, TrackNumber};
use tape_crypto::address::Address;
use tape_protocol::{read_snapshot_epoch, Api, DecodedSnapshot, ReaderScores};
use tape_store::ops::{ObjectInfoOps, TapeOps, TrackDataOps, TrackOps};
use tape_store::types::{ObjectInfo, SystemObjectKind, TapeInfo};
use tape_store::TapeStore;
use tokio_util::sync::CancellationToken;

use crate::context::NodeContext;
use crate::core::error::NodeError;

/// Fetch every chunk for an epoch's snapshot tape from peers, verify against the
/// on-chain committed root, decode, and return the reconstructed `SnapshotLog`.
/// `scores` picks the peers to ask and learns how they did.
pub async fn fetch_and_decode_epoch<Db, Cluster, Blockchain>(
    context: &Arc<NodeContext<Db, Cluster, Blockchain>>,
    epoch: EpochNumber,
    scores: &mut ReaderScores,
    cancel: &CancellationToken,
) -> Result<DecodedSnapshot, NodeError>
where
    Db: Store + 'static,
    Cluster: Api + 'static,
    Blockchain: Rpc + 'static,
{
    let tape = snapshot_tape_pda(epoch).0;

    // The committed merkle root the snapshot was voted on. The
    // reader verifies every chunk list against this before it
    // trusts metadata or decodes slices.
    let committed = context
        .rpc
        .get_snapshot_tape(epoch)
        .await
        .map_err(NodeError::Rpc)?;

    let state = context.state();

    read_snapshot_epoch(
        &context.api,
        state.as_ref(),
        &committed.tracks,
        tape,
        epoch,
        scores,
        cancel
    )
        .await
        .map_err(|error| NodeError::Store(error.to_string()))
}

/// Materialize the snapshot tape and its chunk-track metadata after a bootstrap
/// replay, so the node takes the same custody entry point a builder would have.
///
/// Mirrors `persist_snapshot_candidate` minus local slice data: the chunk tracks
/// and their `BlobData::Coded` metadata are written as
/// `ObjectInfo::System { Snapshot }` (always certified), and the generic spool
/// sync/repair then fetches the slices for owned spools. `decoded.tracks` was
/// verified against the committed merkle root before decode.
pub fn persist_snapshot_metadata<Db: Store>(
    store: &TapeStore<Db>,
    epoch: EpochNumber,
    decoded: &DecodedSnapshot,
) -> Result<(), NodeError> {
    let snapshot_tape = snapshot_tape_pda(epoch).0;

    store
        .put_tape(
            snapshot_tape,
            TapeInfo {
                id: snapshot_tape_number(epoch),
                flags: TapeFlags::SYSTEM,
                end_epoch: EpochNumber(u64::MAX),
                next_track_number: TrackNumber(decoded.tracks.len() as u64),
                tree_start: TrackNumber(0),
                authority: SYSTEM_ADDRESS,
                delegate: Address::default(),
                rewind_count: 0,
                encryption_index: 0,
            },
        )
        .map_err(store_err)?;

    for snapshot_track in &decoded.tracks {
        let track = snapshot_track.state;
        let track_address = track.address();

        store.put_track(track_address, track).map_err(store_err)?;

        store
            .put_track_data(track_address, BlobData::Coded(snapshot_track.blob))
            .map_err(store_err)?;

        store
            .put_object_info(
                track_address,
                ObjectInfo::System {
                    kind: SystemObjectKind::Snapshot { epoch },
                    track_address,
                    registered_epoch: epoch,
                    certified_epoch: Some(epoch),
                    slot: decoded.log.end_slot,
                },
            )
            .map_err(store_err)?;
    }

    Ok(())
}

fn store_err(error: impl std::fmt::Display) -> NodeError {
    NodeError::Store(error.to_string())
}

#[cfg(test)]
mod tests {
    use tape_store_memory::MemoryStore;
    use tape_api::program::tapedrive::{snapshot_tape_pda, TrackAddress, SYSTEM_ADDRESS};
    use tape_core::erasure::MAX_GROUP_SIZE;
    use tape_core::snapshot::replay::SnapshotLog;
    use tape_core::spooler::VirtualGroup;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::BlobData;
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{
        BlockNumber, EpochNumber, SlotNumber, StorageUnits, StripeCount, TapeNumber, TrackNumber,
    };
    use tape_crypto::address::Address;
    use tape_crypto::Hash;
    use tape_protocol::{DecodedSnapshot, DecodedSnapshotTrack};
    use tape_store::ops::{ObjectInfoOps, TapeOps, TrackDataOps, TrackOps};
    use tape_store::types::{ObjectInfo, SystemObjectKind, TapeInfo};
    use tape_store::TapeStore;

    use super::persist_snapshot_metadata;

    fn test_store() -> TapeStore<MemoryStore> {
        TapeStore::new(MemoryStore::new())
    }

    fn blob() -> BlobEncoding {
        BlobEncoding {
            size: StorageUnits::from_bytes(128),
            commitment: Hash::new_unique(),
            stripe_size: StorageUnits::from_bytes(64),
            stripe_count: StripeCount(2),
            leaves: [Hash::default(); MAX_GROUP_SIZE],
        }
    }

    #[test]
    fn materializes_snapshot_blob_metadata() {
        let store = test_store();
        let epoch = EpochNumber(12);
        let snapshot_tape = snapshot_tape_pda(epoch).0;
        let track_number = TrackNumber(0);
        let blob = blob();
        let track = CompressedTrack {
            tape: snapshot_tape,
            tape_number: TapeNumber(1),
            key_hash: Hash::new_unique(),
            track_number,
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: blob.size,
            group: VirtualGroup::from(0),
            value_hash: blob.get_hash(),
        };
        let track_address = track.address();
        let decoded = DecodedSnapshot {
            log: SnapshotLog {
                epoch,
                start_slot: SlotNumber(100),
                end_slot: SlotNumber(120),
                next_block_number: BlockNumber::zero(),
                next_track_height: 0,
                entries: Vec::new(),
            },
            tracks: vec![DecodedSnapshotTrack { state: track, blob }],
        };

        persist_snapshot_metadata(&store, epoch, &decoded).unwrap();

        assert_eq!(
            store.get_tape(snapshot_tape).unwrap(),
            Some(TapeInfo {
                id: tape_core::tape::snapshot_tape_number(epoch),
                flags: tape_core::tape::TapeFlags::SYSTEM,
                end_epoch: EpochNumber(u64::MAX),
                next_track_number: TrackNumber(1),
                tree_start: TrackNumber(0),
                authority: SYSTEM_ADDRESS,
                delegate: Address::default(),
                rewind_count: 0,
                encryption_index: 0,
            })
        );
        assert_eq!(store.get_track(track_address).unwrap(), Some(track));
        assert_eq!(
            store.get_track_data(track_address).unwrap(),
            Some(BlobData::Coded(blob))
        );
        assert_eq!(
            store.get_object_info(track_address).unwrap(),
            Some(ObjectInfo::System {
                kind: SystemObjectKind::Snapshot { epoch },
                track_address,
                registered_epoch: epoch,
                certified_epoch: Some(epoch),
                slot: decoded.log.end_slot,
            })
        );
    }
}
