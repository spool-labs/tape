//! In-memory store example for testing and prototyping
//!
//! This example demonstrates:
//! - Using TapeStore with MemoryStore backend (no filesystem)
//! - Quick setup for unit tests
//! - All operations work identically to the reel backend a node runs on
//!
//! Run with: cargo run --example in_memory

use tape_store_memory::MemoryStore;
use tape_core::spooler::VirtualGroup;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
use tape_core::types::{SlotNumber, SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::address::Address;
use tape_recover::state::SpoolState;
use tape_crypto::Hash;
use tape_store::{ops::*, TapeStore};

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
    let store = TapeStore::new(MemoryStore::new());

    // Create tracks
    let tape_address = Address::new([0xAA; 32]);
    for i in 1..=3 {
        let track_address = Address::new([i as u8; 32]);
        let info = sample_track(tape_address, (i - 1) as u64);
        store.put_track(track_address, info)?;
        println!("Created track {}", i);
    }

    // Retrieve by address
    let track1 = Address::new([1; 32]);
    let retrieved = store.get_track(track1)?;
    println!("Retrieved track 1: {:?}", retrieved.is_some());

    // Store slices for track 1
    let track_address = Address::new([1; 32]);
    for spool_id in 0..5u16 {
        store.put_slice(
            SpoolIndex(spool_id as u64),
            track_address,
            vec![spool_id as u8; 1024],
        )?;
    }

    // Query slices by spool
    for spool_id in 0..5u16 {
        let slices = store.iter_slices_by_spool(SpoolIndex(spool_id as u64))?;
        println!("Spool {} has {} slices", spool_id, slices.len());
    }

    // Spool rows (NOT epoch-namespaced)
    let mut rows = Vec::new();
    for spool_id in 0..3u64 {
        rows.push((SpoolIndex(spool_id), SpoolState::new_scanning()));
    }
    store.put_spool_states(&rows)?;

    let spools = store.get_spool_states(None, STORED_SPOOL_COUNT)?;
    println!("All spools: {:?}", spools);

    // Metadata
    store.set_sync_cursor(SlotNumber(12345), None)?;

    println!("\nFinal state:");
    println!("  Sync cursor: {:?}", store.get_sync_cursor()?);

    Ok(())
}
