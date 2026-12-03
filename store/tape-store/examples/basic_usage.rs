//! Basic usage example for TapeStore
//!
//! Run with: cargo run -p tape-store --features rocks --example basic_usage

use tape_core::spooler::VirtualGroup;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
use tape_core::types::{
    EpochNumber, SlotNumber, SpoolIndex, StorageUnits, TapeNumber, TrackNumber,
};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_recover::state::SpoolState;
use tape_store::{ops::*, types::*, TapeStore};

fn sample_track(tape: Address, track_number: u64) -> CompressedTrack {
    CompressedTrack {
        tape,
        tape_number: TapeNumber(1),
        key_hash: Hash::new_unique(),
        track_number: TrackNumber(track_number),
        key_kind: KeyKind::Name as u8,
        value_kind: ValueKind::Inline as u8,
        state: TrackState::Certified as u8,
        flags: TrackFlags::NONE as u8,
        reserved: [0; 4],
        size: StorageUnits::from_bytes(1024),
        group: VirtualGroup(3),
        value_hash: Hash::new_unique(),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temp_dir = tempfile::tempdir()?;
    let store = TapeStore::open_primary(temp_dir.path())?;

    // Store tracks
    let tape_address = Address::new([0xAA; 32]);
    for i in 1..=5 {
        let track_address = Address::new([i as u8; 32]);
        let info = sample_track(tape_address, (i - 1) as u64);
        store.put_track(track_address, info)?;
        println!("Created track {}", i);
    }

    // Retrieve a track
    let track1 = store.get_track(Address::new([1; 32]))?;
    println!(
        "Track 1 tape address: {:?}",
        track1.map(|track| track.tape)
    );

    // Store slices
    let track_address = Address::new([1; 32]);
    for spool_id in 0..5u16 {
        store.put_slice(
            SpoolIndex(spool_id as u64),
            track_address,
            vec![spool_id as u8; 1024],
        )?;
    }
    println!("Stored 5 slices for track 1");

    // Query slices by spool
    let spool_slices = store.iter_slices_by_spool(SpoolIndex(0))?;
    println!("Spool 0 has {} slices", spool_slices.len());

    // Spool rows (NOT epoch-namespaced)
    let mut rows = Vec::new();
    for spool_id in 0..3u64 {
        rows.push((SpoolIndex(spool_id), SpoolState::new_scanning()));
    }
    store.put_spool_states(&rows)?;

    // List every spool row
    let spools = store.get_spool_states(None, STORED_SPOOL_COUNT)?;
    println!("Owned spools: {:?}", spools);

    // Tape info
    let tape_info = TapeInfo {
        id: TapeNumber(1),
        flags: 0,
        end_epoch: EpochNumber(200),
        next_track_number: TrackNumber(0),
        tree_start: TrackNumber(0),
        authority: Address::default(),
        delegate: Address::default(),
        rewind_count: 0,
        encryption_index: 0,
    };
    store.put_tape(tape_address, tape_info)?;
    println!("Stored tape info");

    // Object info
    let obj_address = Address::new_unique();
    store.put_object_info(
        obj_address,
        ObjectInfo::Valid {
            track_address,
            registered_epoch: EpochNumber(5),
            certified_epoch: Some(EpochNumber(6)),
            slot: SlotNumber(50),
        },
    )?;
    println!("Stored object info");

    // Verify storage
    println!("\nFinal state:");
    println!(
        "  Has tape info: {}",
        store.get_tape(tape_address)?.is_some()
    );
    Ok(())
}
