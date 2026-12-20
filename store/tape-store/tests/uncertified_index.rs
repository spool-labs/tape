//! Backend parity and persistence tests for the `track_uncertified` secondary index.

use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_store::ops::{
    TrackOps, batch_delete_uncertified_track, batch_put_uncertified_track,
};
use tape_store::TapeStore;
use tape_store_api::{Store, WriteBatch};
use tape_store_memory::MemoryStore;
use tempfile::TempDir;

#[derive(Debug, PartialEq, Eq)]
struct UncertifiedSnapshot {
    has_e1_a: bool,
    has_e255_b: bool,
    in_256: Vec<Address>,
    carryover_255_256: Vec<(EpochNumber, Address)>,
    up_to_256: Vec<(EpochNumber, Address)>,
    inverted: Vec<(EpochNumber, Address)>,
    tail_to_max: Vec<(EpochNumber, Address)>,
    after_batch_up_to_257: Vec<(EpochNumber, Address)>,
}

fn run_workload<S: Store>(store: &TapeStore<S>, flush: impl Fn(&TapeStore<S>)) -> UncertifiedSnapshot {
    let a = Address::new([0x01; 32]);
    let b = Address::new([0x02; 32]);
    let c = Address::new([0x10; 32]);
    let d = Address::new([0xFE; 32]);
    let missing = Address::new([0xAA; 32]);

    // Delete on empty index is a no-op.
    store
        .delete_uncertified_track(EpochNumber(1), missing)
        .expect("delete missing");

    // Insert out of order across multi-byte epoch boundaries and re-insert idempotently.
    store.put_uncertified_track(EpochNumber(256), d).expect("put");
    store.put_uncertified_track(EpochNumber(256), a).expect("put");
    store.put_uncertified_track(EpochNumber(256), a).expect("idempotent put");
    store.put_uncertified_track(EpochNumber(1), a).expect("put");
    store.put_uncertified_track(EpochNumber(255), b).expect("put");
    store.put_uncertified_track(EpochNumber(257), c).expect("put");
    store
        .put_uncertified_track(EpochNumber(u64::MAX), d)
        .expect("put max");

    flush(store);

    let has_e1_a = store
        .has_uncertified_track(EpochNumber(1), a)
        .expect("has");
    let has_e255_b = store
        .has_uncertified_track(EpochNumber(255), b)
        .expect("has");
    let in_256 = store
        .iter_uncertified_tracks_in_epoch(EpochNumber(256))
        .expect("in epoch");
    let carryover_255_256 = store
        .iter_uncertified_tracks_in_epoch_range(EpochNumber(255), EpochNumber(256))
        .expect("carryover range");
    let up_to_256 = store
        .iter_uncertified_tracks_up_to(EpochNumber(256))
        .expect("up to");
    let inverted = store
        .iter_uncertified_tracks_in_epoch_range(EpochNumber(257), EpochNumber(255))
        .expect("inverted");
    let tail_to_max = store
        .iter_uncertified_tracks_in_epoch_range(EpochNumber(257), EpochNumber(u64::MAX))
        .expect("max range");

    // Atomic batch mutating multiple epochs together.
    let mut batch = WriteBatch::new();
    batch_delete_uncertified_track(&mut batch, EpochNumber(1), a);
    batch_delete_uncertified_track(&mut batch, EpochNumber(256), d);
    batch_delete_uncertified_track(&mut batch, EpochNumber(256), missing);
    batch_put_uncertified_track(&mut batch, EpochNumber(257), b);
    store.inner().inner().write_batch(batch).expect("write batch");

    flush(store);

    let after_batch_up_to_257 = store
        .iter_uncertified_tracks_up_to(EpochNumber(257))
        .expect("up to after batch");

    UncertifiedSnapshot {
        has_e1_a,
        has_e255_b,
        in_256,
        carryover_255_256,
        up_to_256,
        inverted,
        tail_to_max,
        after_batch_up_to_257,
    }
}

#[test]
fn memory_and_reel_parity() {
    let memory = TapeStore::new(MemoryStore::new());
    let mem_snap = run_workload(&memory, |_| {});

    let reel_dir = TempDir::new().expect("tempdir");
    let reel = tape_store_reel::open_harness_store(reel_dir.path()).expect("open reel");
    let reel_snap = run_workload(&reel, |s| {
        s.inner().inner().flush().expect("flush reel");
    });

    assert_eq!(reel_snap, mem_snap);
    assert!(mem_snap.has_e1_a);
    assert!(mem_snap.has_e255_b);
    assert_eq!(mem_snap.in_256, vec![Address::new([0x01; 32]), Address::new([0xFE; 32])]);
    assert_eq!(
        mem_snap.carryover_255_256,
        vec![
            (EpochNumber(255), Address::new([0x02; 32])),
            (EpochNumber(256), Address::new([0x01; 32])),
            (EpochNumber(256), Address::new([0xFE; 32])),
        ]
    );
    assert_eq!(
        mem_snap.up_to_256,
        vec![
            (EpochNumber(1), Address::new([0x01; 32])),
            (EpochNumber(255), Address::new([0x02; 32])),
            (EpochNumber(256), Address::new([0x01; 32])),
            (EpochNumber(256), Address::new([0xFE; 32])),
        ]
    );
    assert!(mem_snap.inverted.is_empty());
    assert_eq!(
        mem_snap.tail_to_max,
        vec![
            (EpochNumber(257), Address::new([0x10; 32])),
            (EpochNumber(u64::MAX), Address::new([0xFE; 32])),
        ]
    );
    assert_eq!(
        mem_snap.after_batch_up_to_257,
        vec![
            (EpochNumber(255), Address::new([0x02; 32])),
            (EpochNumber(256), Address::new([0x01; 32])),
            (EpochNumber(257), Address::new([0x02; 32])),
            (EpochNumber(257), Address::new([0x10; 32])),
        ]
    );

    // Reopen the Reel store and verify index state persists across restart.
    reel.inner().inner().close().expect("close reel");
    drop(reel);

    let reopened = tape_store_reel::open_harness_store(reel_dir.path()).expect("reopen reel");
    assert_eq!(
        reopened
            .iter_uncertified_tracks_up_to(EpochNumber(257))
            .expect("reopened up to"),
        mem_snap.after_batch_up_to_257
    );
}

#[cfg(feature = "rocks")]
#[test]
fn rocks_matches_memory_and_reel() {
    let memory = TapeStore::new(MemoryStore::new());
    let mem_snap = run_workload(&memory, |_| {});

    let rocks_dir = TempDir::new().expect("tempdir");
    let rocks = TapeStore::open_primary(rocks_dir.path()).expect("open rocks");
    let rocks_snap = run_workload(&rocks, |s| {
        s.inner().inner().flush().expect("flush rocks");
    });

    assert_eq!(rocks_snap, mem_snap);

    // Reopen RocksDB and verify flushed rows persist cleanly.
    drop(rocks);
    let reopened = TapeStore::open_primary(rocks_dir.path()).expect("reopen rocks");
    assert_eq!(
        reopened
            .iter_uncertified_tracks_up_to(EpochNumber(257))
            .expect("reopened up to"),
        mem_snap.after_batch_up_to_257
    );
}
