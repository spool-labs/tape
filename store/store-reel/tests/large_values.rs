//! Values wider than an allocation chunk read back whole

use reel::sync::tension::block_on;
use tape_store_reel::open_harness_store;
use tape_core::track::types::TrackFlags;
use tape_core::types::ContentType;
use tape_crypto::address::Address;
use tape_crypto::Hash;
use tape_store::ops::{MultipartOps, PendingWriteOps};
use tape_store::types::{MultipartPart, PendingOp, PendingState, PendingWrite};
use tempfile::TempDir;

const PART_BYTES: usize = 5 * 1024 * 1024;
const PARTS: u32 = 60;

/// Deterministic bytes that differ per part, so a swap shows as well as a hole
fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn part(number: u32) -> MultipartPart {
    MultipartPart {
        part_number: number,
        etag: Hash::default(),
        last_modified: 0,
        size: PART_BYTES as u64,
    }
}

/// Every part read back, as (number, bytes returned, first bad offset, bad bytes)
fn mismatches(store: &impl MultipartOps) -> Vec<(u32, usize, usize, usize)> {
    let mut bad = Vec::new();
    for number in 1..=PARTS {
        let data = store
            .get_multipart_part_data("upload", number)
            .expect("read part")
            .expect("part present");
        let want = pattern(number as u64, PART_BYTES);
        if data != want {
            let first = data
                .iter()
                .zip(&want)
                .position(|(have, want)| have != want)
                .unwrap_or(data.len().min(want.len()));
            let wrong = data.iter().zip(&want).filter(|(have, want)| have != want).count();
            bad.push((number, data.len(), first, wrong));
        }
    }
    bad
}

#[test]
fn parts_read_back_whole() {
    let dir = TempDir::new().expect("temp dir");
    {
        let store = open_harness_store(dir.path()).expect("open");
        for number in 1..=PARTS {
            store
                .put_multipart_part("upload", &part(number), pattern(number as u64, PART_BYTES))
                .expect("put part");
        }
        let bad = mismatches(&store);
        assert!(bad.is_empty(), "parts differ before reopen (number, len, first bad, bad bytes): {bad:?}");
    }
    let store = open_harness_store(dir.path()).expect("reopen");
    let bad = mismatches(&store);
    assert!(bad.is_empty(), "parts differ after reopen (number, len, first bad, bad bytes): {bad:?}");
}

/// Parts written from four threads at once, the way a client uploads them
#[test]
#[ignore = "reel corrupts multi-MiB values written concurrently; red until the engine race is fixed"]
fn concurrent_parts_read_back_whole() {
    let dir = TempDir::new().expect("temp dir");
    let store = open_harness_store(dir.path()).expect("open");
    std::thread::scope(|scope| {
        for lane in 0..4u32 {
            let store = &store;
            scope.spawn(move || {
                for number in (1..=PARTS).filter(|number| number % 4 == lane) {
                    store
                        .put_multipart_part("upload", &part(number), pattern(number as u64, PART_BYTES))
                        .expect("put part");
                }
            });
        }
    });
    let bad = mismatches(&store);
    assert!(bad.is_empty(), "parts differ after concurrent writes (number, len, first bad, bad bytes): {bad:?}");
}

/// The value size the concurrent fault first appears at, one store per size
#[test]
#[ignore = "reel corrupts multi-MiB values written concurrently; red until the engine race is fixed"]
fn concurrent_size_sweep() {
    let mut faulty = Vec::new();
    for &bytes in &[64 * 1024, 512 * 1024, 1024 * 1024, 2 * 1024 * 1024, 4 * 1024 * 1024, 8 * 1024 * 1024] {
        let dir = TempDir::new().expect("temp dir");
        let store = open_harness_store(dir.path()).expect("open");
        std::thread::scope(|scope| {
            for lane in 0..4u32 {
                let store = &store;
                scope.spawn(move || {
                    for number in (1..=PARTS).filter(|number| number % 4 == lane) {
                        let mut meta = part(number);
                        meta.size = bytes as u64;
                        store
                            .put_multipart_part("upload", &meta, pattern(number as u64, bytes))
                            .expect("put part");
                    }
                });
            }
        });
        let mut wrong = 0usize;
        for number in 1..=PARTS {
            let data = store.get_multipart_part_data("upload", number).expect("read").expect("present");
            if data != pattern(number as u64, bytes) {
                wrong += 1;
            }
        }
        eprintln!("size {bytes}: {wrong} of {PARTS} values wrong");
        if wrong > 0 {
            faulty.push((bytes, wrong));
        }
    }
    assert!(faulty.is_empty(), "sizes with wrong values (bytes, count): {faulty:?}");
}

/// The same concurrent writes on the posix backend, wherever the test runs
#[test]
#[ignore = "reel corrupts multi-MiB values written concurrently; red until the engine race is fixed"]
fn concurrent_parts_posix() {
    use reel::IoBackend;
    use tape_store_reel::{node_config, NodeStoreOptions, ReelStore, Reserve, TAPE_COLUMNS};
    use tape_store::TapeStore;

    let dir = TempDir::new().expect("temp dir");
    let config = node_config(NodeStoreOptions {
        backend: IoBackend::Posix,
        reserve: Reserve::Small,
        ..NodeStoreOptions::default()
    });
    let store = TapeStore::new(ReelStore::open(dir.path(), config, TAPE_COLUMNS).expect("open posix"));
    std::thread::scope(|scope| {
        for lane in 0..4u32 {
            let store = &store;
            scope.spawn(move || {
                for number in (1..=PARTS).filter(|number| number % 4 == lane) {
                    store
                        .put_multipart_part("upload", &part(number), pattern(number as u64, PART_BYTES))
                        .expect("put part");
                }
            });
        }
    });
    let bad = mismatches(&store);
    assert!(bad.is_empty(), "posix parts differ after concurrent writes (number, len, first bad, bad bytes): {bad:?}");
}

/// A part as wide as a whole small-volume segment, the size a ClickHouse merge sends
const SEGMENT_PART_BYTES: usize = 32 * 1024 * 1024;

/// A part that fills a segment writes and reads back
#[test]
fn segment_sized_part() {
    let dir = TempDir::new().expect("temp dir");
    let store = open_harness_store(dir.path()).expect("open");
    let data = pattern(99, SEGMENT_PART_BYTES);
    let mut meta = part(1);
    meta.size = SEGMENT_PART_BYTES as u64;

    store.put_multipart_part("big", &meta, data.clone()).expect("put part");

    let parts = store.list_multipart_parts("big").expect("list parts");
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].size, SEGMENT_PART_BYTES as u64);
    assert_eq!(store.get_multipart_part_data("big", 1).expect("read"), Some(data));
}

/// A queued object twice as wide as a small-volume segment, the size CompleteMultipartUpload assembles
const QUEUED_OBJECT_BYTES: usize = 64 * 1024 * 1024;

/// An object wider than a segment enqueues and reads back
#[test]
fn queued_object() {
    let dir = TempDir::new().expect("temp dir");
    let store = open_harness_store(dir.path()).expect("open");
    let tape = Address::new([7u8; 32]);
    let data = pattern(7, QUEUED_OBJECT_BYTES);
    let write = PendingWrite {
        seq: 1,
        op: PendingOp::Put {
            content_type: ContentType::Unknown,
            etag: Hash::default(),
            size: QUEUED_OBJECT_BYTES as u64,
            block_time: 0,
            old_track: None,
            flags: TrackFlags::NONE,
        },
        state: PendingState::Queued,
    };

    block_on(store.put_pending_write(tape, b"big.bin", &write, Some(data.clone())))
        .expect("queue put");

    assert!(store.has_pending_write_data(tape, b"big.bin").expect("presence"));
    assert_eq!(store.get_pending_write_data(tape, b"big.bin").expect("read"), Some(data));
}
