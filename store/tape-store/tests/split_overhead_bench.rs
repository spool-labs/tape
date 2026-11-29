#![cfg(feature = "rocks")]

//! What a store layout costs, over four of them
//!
//! One rocks instance holding everything, the split meta/bulk rocks layout, the
//! reel serving every family, and rocks metadata beside a reel holding the bulk
//! families. Measures open time, slice write and read throughput, and metadata
//! latency both idle and under slice writes.
//!
//! The last arm is the shape a node would run the reel in, so its metadata rows
//! should track the split-rocks arm and only its slice rows should move.
//!
//! Ignored by default. Run with `--ignored --nocapture` on a release build.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tape_store_reel::{
    bench_cache, bench_db_options, bench_store_configs, scaled, BenchArm, MetaBulkStore, ReelStore,
};
use tape_store_api::Store;
use tape_store_rocks::{RocksStore, SplitStore};
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags, TrackState, ValueKind};
use tape_core::types::{VirtualGroup, SpoolIndex, StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_store::ops::{SliceOps, TrackOps};
use tape_store::TapeStore;
use tempfile::TempDir;

/// Slice payload size, matching typical erasure-coded slices
const SLICE_SIZE: usize = 1024 * 1024;

/// Slices written in the throughput and concurrent-load phases
const SLICE_COUNT: usize = 512;

/// Metadata operations sampled on the idle store
const IDLE_META_OPS: usize = 2_000;

/// Pause between metadata samples so the loop measures latency, not throughput
const META_PAUSE: Duration = Duration::from_micros(200);

/// Flushing is not part of the store trait, so the two arms provide it here
trait Flush {
    fn flush_store(&self);
}

impl Flush for RocksStore {
    fn flush_store(&self) {
        self.flush().unwrap();
    }
}

impl Flush for SplitStore {
    fn flush_store(&self) {
        self.flush().unwrap();
    }
}

impl Flush for ReelStore {
    fn flush_store(&self) {
        self.flush().unwrap();
    }
}

impl Flush for MetaBulkStore {
    fn flush_store(&self) {
        self.flush().unwrap();
    }
}

// Incompressible payload, like erasure-coded slice data.
fn random_payload(size: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut out = Vec::with_capacity(size + 8);
    while out.len() < size {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(size);
    out
}

fn certified_track(tape: Address) -> CompressedTrack {
    CompressedTrack {
        tape,
        tape_number: TapeNumber(1),
        key_hash: Hash::new_unique(),
        track_number: TrackNumber(0),
        key_kind: KeyKind::Name as u8,
        value_kind: ValueKind::Coded as u8,
        state: TrackState::Certified as u8,
        flags: TrackFlags::NONE as u8,
        reserved: [0; 4],
        size: StorageUnits::from_bytes(SLICE_SIZE as u64),
        group: VirtualGroup(3),
        value_hash: Hash::new_unique(),
    }
}

// One timed metadata write and read-back pair.
fn sample_meta<S: Store>(store: &TapeStore<S>, put: &mut Vec<Duration>, get: &mut Vec<Duration>) {
    let address = Address::new_unique();
    let info = certified_track(Address::new_unique());
    let t = Instant::now();
    store.put_track(address, info).unwrap();
    put.push(t.elapsed());
    let t = Instant::now();
    assert!(store.get_track(address).unwrap().is_some());
    get.push(t.elapsed());
}

fn stats(mut samples: Vec<Duration>) -> String {
    if samples.is_empty() {
        return "no samples".to_string();
    }
    samples.sort();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
    format!(
        "p50 {:?} p99 {:?} max {:?} ({} ops)",
        at(0.5),
        at(0.99),
        at(1.0),
        samples.len()
    )
}

fn throughput(slices: usize, elapsed: Duration) -> String {
    let mib = (slices * SLICE_SIZE) as f64 / (1024.0 * 1024.0);
    format!(
        "{mib:.0} MiB in {elapsed:.2?} ({:.0} MiB/s)",
        mib / elapsed.as_secs_f64()
    )
}

fn run_arm<S>(label: &str, store: TapeStore<S>, opened: Duration, payload: &[u8])
where
    S: Store + Flush + Send + Sync + 'static,
{
    let store = Arc::new(store);
    let idle_ops = scaled(IDLE_META_OPS);
    let slice_count = scaled(SLICE_COUNT);
    println!("{label}  open {opened:?}");

    // Metadata latency with no other traffic.
    let mut idle_put = Vec::with_capacity(idle_ops);
    let mut idle_get = Vec::with_capacity(idle_ops);
    for _ in 0..idle_ops {
        sample_meta(&store, &mut idle_put, &mut idle_get);
        thread::sleep(META_PAUSE);
    }
    println!("  meta idle    put {}", stats(idle_put));
    println!("               get {}", stats(idle_get));

    // Bulk write throughput, including the flush that makes the data durable.
    let spool = SpoolIndex(7);
    let mut addresses = Vec::with_capacity(slice_count);
    let t = Instant::now();
    for _ in 0..slice_count {
        let address = Address::new_unique();
        store.put_slice(spool, address, payload.to_vec()).unwrap();
        addresses.push(address);
    }
    store.inner().inner().flush_store();
    println!("  slice write  {}", throughput(slice_count, t.elapsed()));

    // Bulk read-back throughput.
    let t = Instant::now();
    for address in &addresses {
        assert!(store.get_slice(spool, *address).unwrap().is_some());
    }
    println!("  slice read   {}", throughput(slice_count, t.elapsed()));

    // Metadata latency while a background thread writes slices, the case where
    // a shared write-ahead log would queue small commits behind bulk data.
    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let store = Arc::clone(&store);
        let done = Arc::clone(&done);
        let payload = payload.to_vec();
        thread::spawn(move || {
            let t = Instant::now();
            for _ in 0..slice_count {
                store
                    .put_slice(spool, Address::new_unique(), payload.clone())
                    .unwrap();
            }
            store.inner().inner().flush_store();
            let elapsed = t.elapsed();
            done.store(true, Ordering::Release);
            elapsed
        })
    };

    let mut put = Vec::new();
    let mut get = Vec::new();
    while !done.load(Ordering::Acquire) {
        sample_meta(&store, &mut put, &mut get);
        thread::sleep(META_PAUSE);
    }
    let bulk = writer.join().unwrap();
    println!("  meta loaded  put {}", stats(put));
    println!("               get {}", stats(get));
    println!("  loaded bulk  {}", throughput(slice_count, bulk));
}

// what each store layout costs on open, slices and metadata
#[test]
#[ignore = "performance benchmark, run with --ignored --nocapture"]
fn layout_overhead() {
    let payload = random_payload(SLICE_SIZE);

    {
        let dir = TempDir::new().unwrap();
        let t = Instant::now();
        let cache = bench_cache();
        let store = TapeStore::new(
            RocksStore::open_with_cf_config(
                dir.path().join("db"),
                bench_db_options(),
                bench_store_configs(&cache),
            )
            .unwrap(),
        );
        run_arm("single-instance", store, t.elapsed(), &payload);
    }

    {
        let dir = TempDir::new().unwrap();
        let t = Instant::now();
        let store = SplitStore::open_bench(&dir.path().join("db"));
        run_arm("split-same-disk", store, t.elapsed(), &payload);
    }

    {
        let dir = TempDir::new().unwrap();
        let t = Instant::now();
        let store = ReelStore::open_bench(&dir.path().join("db"));
        run_arm("reel-everything", store, t.elapsed(), &payload);
    }

    {
        let dir = TempDir::new().unwrap();
        let t = Instant::now();
        let store = MetaBulkStore::open_bench(&dir.path().join("db"));
        run_arm("rocks-meta-reel-bulk", store, t.elapsed(), &payload);
    }
}
