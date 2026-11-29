//! Anchor a fetched snapshot chunk-track list to the consensus-committed track
//! merkle root, so a reader can trust metadata served by an arbitrary peer.

use bytemuck::Zeroable;

use tape_core::track::archive::TrackArchive;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof};

use crate::SnapshotError;

/// Verify that `tracks` is exactly the chunk-track set committed by `committed`
/// (the snapshot tape's on-chain [`TrackArchive`]). Rebuilds the archive from the
/// tracks in `track_number` order and compares the resulting merkle root and
/// count, so a peer cannot add, drop, reorder, or alter a chunk track. A track
/// with a byte set in `reserved` is refused by the check its proof gets on chain.
pub fn verify_snapshot_track_set(
    tracks: &[CompressedTrack],
    committed: &TrackArchive,
) -> Result<(), SnapshotError> {
    if tracks.len() as u64 != committed.num_tracks() {
        return Err(SnapshotError::TrackCountMismatch {
            expected: committed.num_tracks(),
            got: tracks.len(),
        });
    }

    let mut sorted: Vec<&CompressedTrack> = tracks.iter().collect();
    sorted.sort_by_key(|track| track.track_number.0);

    let mut rebuilt = TrackArchive::zeroed();
    for track in sorted {
        // No hash covers `reserved`, so each leaf takes the check a proof gets on chain.
        let proof = CompressedTrackProof { state: *track, proof: Zeroable::zeroed() };
        let leaf = proof
            .get_leaf_hash()
            .map_err(|_| SnapshotError::ReservedSet)?;

        // `append_hash` enforces contiguous track numbers starting at zero.
        rebuilt
            .append_hash(track.track_number, leaf)
            .map_err(|_| SnapshotError::Contiguity)?;
    }

    if rebuilt.tree.root() != committed.tree.root() {
        return Err(SnapshotError::RootMismatch);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use tape_core::spooler::VirtualGroup;
    use tape_core::track::types::{KeyKind, TrackFlags, TrackState, ValueKind};
    use tape_core::types::{StorageUnits, TapeNumber, TrackNumber};
    use tape_crypto::address::Address;
    use tape_crypto::Hash;

    fn track(n: u64) -> CompressedTrack {
        CompressedTrack {
            tape: Address::from([7u8; 32]),
            tape_number: TapeNumber(7),
            key_hash: Hash::default(),
            track_number: TrackNumber(n),
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
            size: StorageUnits::from_bytes(64),
            group: VirtualGroup(n),
            value_hash: Hash::default(),
        }
    }

    fn committed(tracks: &[CompressedTrack]) -> TrackArchive {
        let mut archive = TrackArchive::zeroed();
        for track in tracks {
            archive.append(track).unwrap();
        }
        archive
    }

    #[test]
    fn accepts_matching_set_in_any_order() {
        let tracks: Vec<_> = (0..5).map(track).collect();
        let archive = committed(&tracks);

        let mut shuffled = tracks.clone();
        shuffled.reverse();

        assert!(verify_snapshot_track_set(&shuffled, &archive).is_ok());
    }

    #[test]
    fn rejects_dropped_track() {
        let tracks: Vec<_> = (0..5).map(track).collect();
        let archive = committed(&tracks);

        assert!(matches!(
            verify_snapshot_track_set(&tracks[..4], &archive),
            Err(SnapshotError::TrackCountMismatch { .. })
        ));
    }

    #[test]
    fn rejects_altered_track() {
        let tracks: Vec<_> = (0..5).map(track).collect();
        let archive = committed(&tracks);

        let mut tampered = tracks.clone();
        tampered[2].value_hash = tape_crypto::hash::hash(b"tampered");

        assert!(matches!(
            verify_snapshot_track_set(&tampered, &archive),
            Err(SnapshotError::RootMismatch)
        ));
    }

    // a track with a byte set in `reserved` is refused, though the root matches
    #[test]
    fn junk_reserved() {
        let tracks: Vec<_> = (0..5).map(track).collect();
        let archive = committed(&tracks);

        let mut junk = tracks.clone();
        junk[2].reserved = [0, 0, 0, 1];

        assert_eq!(junk[2].get_hash(), tracks[2].get_hash());
        assert!(matches!(
            verify_snapshot_track_set(&junk, &archive),
            Err(SnapshotError::ReservedSet)
        ));
    }
}
