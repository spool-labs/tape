// Failure-injection matrix for write resume, which a client asks for through
// its write options. Each case leaves a tape in a distinct interrupted state via
// the staged SDK API (reserve / write_coded / upload), or via a stream
// write whose source ends early, then calls the
// one-call `write_named` on a resuming client and asserts it converges to a
// single certified, readable track without re-spending capacity or duplicating
// tracks. Resume lists the tape on committee peers and matches the content, so
// every case waits for the pre-state to be peer-visible first, which is the
// cross-process timing real resume runs under. A client that does not ask to
// resume appends, and two cases cover that.
//
// Cases I and J cover the gateway overwrite path instead: a new track is
// written and the old one deleted, and a multi-track stream is deleted
// whole. Both assert the tape returns to its live track count once the old
// chunks and manifest are gone. Case K deletes an object as the delegate of
// two tapes and asserts the second tape keeps its track. Case L rewinds a tape
// in the middle of a stream write. Case M resumes a large file with no name
// whose write was dropped part way.

use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use tokio::io::{duplex, AsyncWriteExt};
use tape_rpc::Rpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::track::types::KeyKind;
use tape_core::types::{BasisPoints, ContentType, StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair;
use tape_crypto::hash::hash;
use tape_e2e_simnet::{run_simnet_test, NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE};
use tape_protocol::Api;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::TapeDelegate;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::stream::manifest::{ChunkEntry, ChunkManifest, MANIFEST_VERSION, MAX_TRACK_SIZE};
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::config::WriteOptions;

const TARGET_GROUPS: u64 = 5;
const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const OBJECT_NAME: &str = "resume/obj";
// Simnet epochs auto-advance on wall-clock, so a multi-case run crosses several
// boundaries; reserve well past the whole run so no tape expires mid-test.
const EPOCHS: u64 = 40;
// A stream write that crosses a rewind has to end within this, whatever it returns.
const STRADDLE_TIMEOUT: Duration = Duration::from_secs(300);
// A dying stream write's source holds this many bytes ahead of the write.
const FEED_BUFFER_BYTES: usize = 1024 * 1024;

#[test]
fn resume_flow() {
    run_simnet_test(resume_flow_inner);
}

async fn resume_flow_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register nodes");
        scenario.stake_all(1_000).await.expect("stake nodes");
        scenario
            .set_spool_groups_many(&all, TARGET_GROUPS)
            .await
            .expect("set spool group preferences");
        scenario.start_network().await.expect("start network");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start runtimes");

    {
        let scenario = harness.scenario();
        scenario
            .wait_nodes_healthy(health_timeout)
            .await
            .expect("nodes healthy");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active");
        assert_eq!(
            scenario.self_advance_epoch(epoch_timeout).await.expect("epoch 2"),
            2
        );
        assert_eq!(
            scenario.self_advance_epoch(epoch_timeout).await.expect("epoch 3"),
            3
        );
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active at epoch 3");
    }

    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let resuming = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        resume: true,
        ..WriteOptions::default()
    });

    let mut rng = StdRng::seed_from_u64(0x2E5_0000);
    let data = random_bytes(&mut rng, 128 * 1024);
    let other = random_bytes(&mut rng, 128 * 1024);
    let small = random_bytes(&mut rng, 512);
    let capacity = StorageUnits::from_bytes(data.len() as u64) + StorageUnits::mb(1);

    // Case A: interrupted after reserve, before any register. Resume finds no
    // track and writes the blob fresh.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        sdk.reserve(&key, capacity, EPOCHS).await.expect("A reserve");
        let track = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("A resume completes the write");
        assert!(track.is_coded() && track.is_registered(), "A: coded+registered");
        scenario
            .wait_for_certified_track(&track.address(), active_timeout)
            .await
            .expect("A: certified via block");
        assert_eq!(read_track(&sdk, &track.address(), active_timeout).await, data, "A: data roundtrips");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // Case B: interrupted after register, before any slice upload. Resume adopts
    // the registered track, uploads its slices, and certifies it.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        sdk.reserve(&key, capacity, EPOCHS).await.expect("B reserve");
        sdk.write_named_coded(&key, OBJECT_NAME, ContentType::Unknown, &data)
            .await
            .expect("B register");
        wait_track_state(&sdk, &key.address(), TrackWant::Registered, active_timeout).await;
        let track = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("B resume finishes registered track");
        assert!(track.is_registered() || track.is_certified(), "B: registered/certified after resume");
        scenario
            .wait_for_certified_track(&track.address(), active_timeout)
            .await
            .expect("B: certified via block");
        assert_eq!(read_track(&sdk, &track.address(), active_timeout).await, data, "B: data roundtrips");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // Case C: interrupted after register and slice upload while still Registered.
    // Resume re-uploads (idempotent) and block certification completes asynchronously.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        sdk.reserve(&key, capacity, EPOCHS).await.expect("C reserve");
        let (written, plan) = sdk
            .write_named_coded(&key, OBJECT_NAME, ContentType::Unknown, &data)
            .await
            .expect("C register");
        sdk.upload(&written, &plan).await.expect("C upload");
        wait_track_state(&sdk, &key.address(), TrackWant::Registered, active_timeout).await;
        let track = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("C resume certifies uploaded track");
        assert!(track.is_registered() || track.is_certified(), "C: registered/certified after resume");
        scenario
            .wait_for_certified_track(&track.address(), active_timeout)
            .await
            .expect("C: certified via block");
        assert_eq!(read_track(&sdk, &track.address(), active_timeout).await, data, "C: data roundtrips");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // The object store boundary returns after coded data lands but before the
    // track is certified. The returned receipts complete that same track.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        sdk.reserve(&key, capacity, EPOCHS)
            .await
            .expect("store reserve");
        let size = StorageUnits::from_bytes(data.len() as u64);
        let written = sdk
            .store_named_object(
                &key,
                OBJECT_NAME,
                ContentType::Unknown,
                size,
                data.as_slice(),
            )
            .await
            .expect("store object");
        assert!(written.is_coded(), "store: coded");
        assert!(!written.is_certified(), "store: certification pending");

        let track = scenario
            .wait_for_certified_track(&written.address(), active_timeout)
            .await
            .expect("store: certified via block");
        assert!(track.is_certified(), "store: certified");
        assert_eq!(
            read_track(&sdk, &track.address(), active_timeout).await,
            data,
            "store: data roundtrips"
        );
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // Case D: nothing was interrupted. A repeat of a completed write is a no-op
    // skip that spends no new capacity and adds no track.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let first = sdk
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("D first write");
        wait_track_state(&sdk, &key.address(), TrackWant::Certified, active_timeout).await;
        let used_before = sdk.get_tape(&key.address()).await.expect("D tape").used;

        let again = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("D resume skips");
        assert_eq!(again.track_number, first.track_number, "D: same track");
        assert!(again.is_certified(), "D: still certified");
        let used_after = sdk.get_tape(&key.address()).await.expect("D tape after").used;
        assert_eq!(used_after, used_before, "D: no new capacity spent");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // Case D2: the same repeat without resume appends. The tape then holds the
    // content twice, as two tracks with their own addresses, and each one reads.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let first = sdk
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("D2 first write");
        wait_track_state(&sdk, &key.address(), TrackWant::Certified, active_timeout).await;

        let again = sdk
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("D2 repeat appends");
        assert_ne!(again.track_number, first.track_number, "D2: a second track");
        assert_ne!(again.address(), first.address(), "D2: its own address");
        assert_eq!(again.content_address(), first.content_address(), "D2: one content");
        scenario
            .wait_for_certified_track(&again.address(), active_timeout)
            .await
            .expect("D2: second track certified");
        wait_track_count(&sdk, &key.address(), 2, active_timeout).await;
        assert_eq!(read_track(&sdk, &first.address(), active_timeout).await, data, "D2: first copy reads");
        assert_eq!(read_track(&sdk, &again.address(), active_timeout).await, data, "D2: second copy reads");
    }

    // Case E: a tape key reused for different content gets a second track,
    // resuming or otherwise, and the original stays as it was.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let first = sdk
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &data, EPOCHS)
            .await
            .expect("E first write");
        wait_track_state(&sdk, &key.address(), TrackWant::Certified, active_timeout).await;
        let second = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &other, EPOCHS)
            .await
            .expect("E: different content appends");
        assert_ne!(second.address(), first.address(), "E: another address");
        assert_eq!(read_track(&sdk, &second.address(), active_timeout).await, other, "E: new content reads");
        wait_track_count(&sdk, &key.address(), 2, active_timeout).await;
        assert_eq!(read_track_by_number(&sdk, &key.address(), active_timeout).await, data, "E: original intact");
    }

    // Case F: an inline write certifies at register, so a repeat is an
    // idempotent skip with nothing to finish.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let small_capacity = StorageUnits::from_bytes(small.len() as u64) + StorageUnits::mb(1);
        sdk.reserve(&key, small_capacity, EPOCHS).await.expect("F reserve");
        let inline = sdk
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &small, EPOCHS)
            .await
            .expect("F inline write");
        assert!(inline.is_inline() && inline.is_certified(), "F: inline+certified");
        wait_track_state(&sdk, &key.address(), TrackWant::Certified, active_timeout).await;
        let again = resuming
            .write_named(&key, OBJECT_NAME, ContentType::Unknown, &small, EPOCHS)
            .await
            .expect("F inline resume skips");
        assert_eq!(again.track_number, inline.track_number, "F: same track");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
    }

    // Case G: interrupted multi-track stream. A stream write registers chunk 0
    // and dies with it uncertified, then the resuming stream write finds chunk 0
    // by its content address and finishes it, writes the remaining chunk, and
    // writes the manifest. A 3-track tape (two chunks + manifest) reads back.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let stream_data = random_bytes(&mut rng, MAX_TRACK_SIZE + 1024);
        let capacity = StorageUnits::from_bytes(stream_data.len() as u64) + StorageUnits::mb(2);
        sdk.reserve(&key, capacity, EPOCHS).await.expect("G reserve");

        leave_first_chunk(&sdk, &key, &stream_data, active_timeout).await;
        wait_track_state(&sdk, &key.address(), TrackWant::Registered, active_timeout).await;

        let receipt = resuming
            .write_named_bytes(&key, OBJECT_NAME, ContentType::Unknown, &stream_data)
            .await
            .expect("G resume stream");
        let got = read_bytes_retry(&sdk, &receipt.manifest, active_timeout).await;
        assert_eq!(got, stream_data, "G: stream roundtrips");
        wait_track_count(&sdk, &key.address(), 3, active_timeout).await;
    }

    // Case H: interrupted reader stream. A stream write registers chunk 0 and
    // dies, then the resuming reader stream write reads chunk 0, finds its
    // track, finishes it, and reads the remaining chunk from the reader before
    // writing the manifest.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let stream_data = random_bytes(&mut rng, MAX_TRACK_SIZE + 2048);
        let capacity = StorageUnits::from_bytes(stream_data.len() as u64) + StorageUnits::mb(2);
        sdk.reserve(&key, capacity, EPOCHS).await.expect("H reserve");

        leave_first_chunk(&sdk, &key, &stream_data, active_timeout).await;
        wait_track_state(&sdk, &key.address(), TrackWant::Registered, active_timeout).await;

        let size = StorageUnits::from_bytes(stream_data.len() as u64);
        let receipt = resuming
            .write_named_stream(&key, OBJECT_NAME, ContentType::Unknown, size, stream_data.as_slice())
            .await
            .expect("H resume reader stream");
        let got = read_bytes_retry(&sdk, &receipt.manifest, active_timeout).await;
        assert_eq!(got, stream_data, "H: reader stream roundtrips");
        wait_track_count(&sdk, &key.address(), 3, active_timeout).await;
    }

    // Case I: gateway single-track overwrite. A certified track re-put under the
    // same name with different content overwrites: a new track is written and the
    // old one deleted, so the tape ends with exactly one live track.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        sdk.reserve(&key, capacity, EPOCHS).await.expect("I reserve");
        let first = sdk
            .write_or_resume_track_as(&key, OBJECT_NAME, ContentType::Unknown, &data, None, None)
            .await
            .expect("I first write");
        wait_track_state(&sdk, &key.address(), TrackWant::Certified, active_timeout).await;
        let second = sdk
            .write_or_resume_track_as(
                &key,
                OBJECT_NAME,
                ContentType::Unknown,
                &other,
                Some(first.address),
                None,
            )
            .await
            .expect("I overwrite");
        assert_ne!(second.address, first.address, "I: overwrite writes a new track");
        wait_track_count(&sdk, &key.address(), 1, active_timeout).await;
        assert_eq!(read_track(&sdk, &second.address, active_timeout).await, other, "I: reads overwritten bytes");
    }

    // Case J: gateway stream overwrite. A multi-track stream re-put under the same
    // name writes a fresh stream, then deletes the old object whole: every
    // old chunk and its manifest are deleted, returning the live count to the new
    // stream's three tracks with the new stream still readable.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let stream_v1 = random_bytes(&mut rng, MAX_TRACK_SIZE + 4096);
        let stream_v2 = random_bytes(&mut rng, MAX_TRACK_SIZE + 8192);
        let stream_capacity = StorageUnits::from_bytes((stream_v1.len() + stream_v2.len()) as u64)
            + StorageUnits::mb(2);
        sdk.reserve(&key, stream_capacity, EPOCHS).await.expect("J reserve");

        let first = sdk
            .write_named_bytes_as(&key, OBJECT_NAME, ContentType::Unknown, &stream_v1)
            .await
            .expect("J stream v1");
        wait_track_count(&sdk, &key.address(), 3, active_timeout).await;

        let second = sdk
            .write_named_bytes_as(&key, OBJECT_NAME, ContentType::Unknown, &stream_v2)
            .await
            .expect("J stream v2");
        wait_track_count(&sdk, &key.address(), 6, active_timeout).await;

        sdk.delete_object_as(&key, first.manifest).await.expect("J delete old stream");
        wait_track_count(&sdk, &key.address(), 3, active_timeout).await;

        let got = read_bytes_retry(&sdk, &second.manifest, active_timeout).await;
        assert_eq!(got, stream_v2, "J: new stream intact after delete");
    }

    // Case K: an object delete stays on the operator's tape. Two tapes delegate
    // to one key, as two buckets on one gateway do. The first holds a track
    // that parses as a manifest and lists the second tape's track. Deleting it
    // as the first tape's delegate deletes that one track and leaves the
    // second tape as it was.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let other_key = TapeKey::generate_ed25519().expect("tape key");
        let gateway = Keypair::new(&mut rand::thread_rng());
        let delegate = Address::from(gateway.pubkey());
        for tape_key in [&key, &other_key] {
            sdk.reserve(tape_key, capacity, EPOCHS).await.expect("K reserve");
            sdk.set_tape_delegate(tape_key, delegate).await.expect("K delegate");
        }

        let kept = sdk
            .write_named_track(&other_key, OBJECT_NAME, ContentType::Unknown, &data)
            .await
            .expect("K write on the second tape");
        let manifest = ChunkManifest {
            version: MANIFEST_VERSION,
            total_size: kept.size,
            chunk_count: TrackNumber(1),
            chunk_size: StorageUnits::from_bytes(MAX_TRACK_SIZE as u64),
            file_key_hash: kept.key_hash,
            chunks: vec![ChunkEntry {
                track: kept.address(),
                offset: StorageUnits::zero(),
                size: kept.size,
            }],
        };
        let manifest = manifest.to_bytes().expect("K manifest bytes");
        let listing = sdk
            .write_named_track(&key, OBJECT_NAME, ContentType::Unknown, &manifest)
            .await
            .expect("K write the manifest");
        // The delete reads the manifest back, so it must be readable first.
        assert_eq!(read_track(&sdk, &listing.address(), active_timeout).await, manifest, "K: manifest reads back");

        let operator = TapeDelegate::new(gateway, key.address());
        sdk.delete_object_as(&operator, listing.address()).await.expect("K delete");

        let tape = sdk.get_tape(&key.address()).await.expect("K tape");
        let other_tape = sdk.get_tape(&other_key.address()).await.expect("K second tape");
        assert_eq!(tape.tracks.num_tracks, 0, "K: the manifest track is deleted");
        assert_eq!(other_tape.tracks.num_tracks, 1, "K: the second tape keeps its track");
        assert_eq!(read_track(&sdk, &kept.address(), active_timeout).await, data, "K: the kept track still reads");
    }

    // Case L: the owner rewinds the tape while a stream write is under way.
    // The chunks registered before the rewind leave with it, so they can
    // never certify. The write ends with an error that says so, and the tape
    // then takes the whole stream and reads it back.
    {
        let key = TapeKey::generate_ed25519().expect("tape key");
        let tape = key.address();
        let stream_data = random_bytes(&mut rng, MAX_TRACK_SIZE + 4096);
        let stream_size = StorageUnits::from_bytes(stream_data.len() as u64);
        // Room for what the first write lands after the rewind and for the second write.
        let capacity = StorageUnits::from_bytes(2 * stream_data.len() as u64) + StorageUnits::mb(4);
        sdk.reserve(&key, capacity, EPOCHS).await.expect("L reserve");

        let (mut feed, source) = duplex(FEED_BUFFER_BYTES);
        let write = sdk.write_named_stream(
            &key,
            OBJECT_NAME,
            ContentType::Unknown,
            stream_size,
            source,
        );
        let rewind = async {
            feed.write_all(&stream_data[..MAX_TRACK_SIZE])
                .await
                .expect("L feed chunk 0");
            wait_chain_track(&sdk, &tape, active_timeout).await;
            sdk.rewind_tape(&key).await.expect("L rewind");
            let _ = feed.write_all(&stream_data[MAX_TRACK_SIZE..]).await;
            let _ = feed.shutdown().await;
        };
        let (straddled, ()) =
            tokio::time::timeout(STRADDLE_TIMEOUT, async { tokio::join!(write, rewind) })
                .await
                .expect("L: the stream write comes to an end");
        assert!(
            matches!(straddled, Err(TapedriveError::TrackLeftTape)),
            "L: the write across the rewind ended with {:?}",
            straddled.map(|receipt| receipt.manifest)
        );

        let receipt = sdk
            .write_named_bytes(&key, OBJECT_NAME, ContentType::Unknown, &stream_data)
            .await
            .expect("L write the stream after the rewind");
        let got = read_bytes_retry(&sdk, &receipt.manifest, active_timeout).await;
        assert_eq!(got, stream_data, "L: stream roundtrips after the rewind");
    }

    // Case M: interrupted large file with no name. A write from memory is
    // dropped once the chain holds its first chunk track. The resuming write
    // finds what landed by its content address, so the tape ends with two
    // chunk tracks and the file track, and the file reads back by its address.
    // A repeat of the finished write gives the same file track and no new track.
    {
        let tape_key = TapeKey::generate_ed25519().expect("tape key");
        let tape = tape_key.address();
        let stream_data = random_bytes(&mut rng, MAX_TRACK_SIZE + 3072);
        let capacity = StorageUnits::from_bytes(stream_data.len() as u64) + StorageUnits::mb(2);
        sdk.reserve(&tape_key, capacity, EPOCHS).await.expect("M reserve");

        leave_unnamed_chunk(&sdk, &tape_key, &stream_data, active_timeout).await;
        let left = sdk.get_tape(&tape).await.expect("M tape after the drop").tracks.num_tracks;
        assert!(left < 3, "M: the dropped write should leave the file unfinished, it left {left} tracks");

        let receipt = resuming
            .write_bytes(&tape_key, &stream_data)
            .await
            .expect("M resume the file with no name");
        let account = sdk.get_tape(&tape).await.expect("M tape");
        assert_eq!(account.tracks.num_tracks, 3, "M: two chunk tracks and the file track, none written twice");
        // the read waits for a node that has seen the file track, so the leaf is asked for after it
        let got = read_bytes_retry(&sdk, &receipt.manifest, active_timeout).await;
        assert!(got == stream_data, "M: the file reads back by its address");
        let file = sdk.get_track(&receipt.manifest).await.expect("M file track");
        assert_eq!(file.key_kind_enum(), Some(KeyKind::Value), "M: a file with no name has a `Value` file track");
        assert_eq!(file.key_hash, hash(&stream_data), "M: the file track holds the hash of the file's bytes");

        let again = resuming
            .write_bytes(&tape_key, &stream_data)
            .await
            .expect("M repeat the finished write");
        assert_eq!(again.manifest, receipt.manifest, "M: a repeat gives the same file track");
        let account = sdk.get_tape(&tape).await.expect("M tape after the repeat");
        assert_eq!(account.tracks.num_tracks, 3, "M: a repeat writes no track");
    }

    harness.stop_all().await.expect("stop runtimes");
}

fn random_bytes(rng: &mut StdRng, len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len];
    rng.fill_bytes(&mut bytes);
    bytes
}

#[derive(Clone, Copy, Debug)]
enum TrackWant {
    Registered,
    Certified,
}

/// Leave the first chunk track of a stream write that died: registered, with no certificate
///
/// No staged call writes a chunk track, so a stream write does. Its source
/// ends once the tape lists chunk 0, and the write fails before its second
/// chunk and its manifest. The chunk track holds the `key_hash` of the file
/// track the stream would have had.
async fn leave_first_chunk<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    tape_key: &TapeKey,
    stream_data: &[u8],
    timeout: Duration,
) {
    let tape = tape_key.address();
    let size = StorageUnits::from_bytes(stream_data.len() as u64);
    let (mut feed, source) = duplex(FEED_BUFFER_BYTES);
    let upload = sdk.write_named_stream(tape_key, OBJECT_NAME, ContentType::Unknown, size, source);
    let cut = async {
        feed.write_all(&stream_data[..MAX_TRACK_SIZE]).await.expect("feed chunk 0");
        wait_first_track(sdk, &tape, timeout).await;
        feed.shutdown().await.expect("end the source");
    };
    let (died, ()) = tokio::join!(upload, cut);
    assert!(died.is_err(), "the stream write should die where its source ends");

    let chunk = sdk
        .get_track_by_number(&tape, TrackNumber(0))
        .await
        .expect("the dead write's chunk 0");
    assert_eq!(chunk.key_kind_enum(), Some(KeyKind::Chunk), "track 0 should be a chunk track");
    assert_eq!(chunk.key_hash, hash(OBJECT_NAME.as_bytes()), "chunk 0 should carry the file's key_hash");
}

/// Leave what a write of a large file with no name landed before it was dropped
///
/// A file with no name is written from memory, so no source can end early.
/// The write is dropped once the chain holds its first track, as a client
/// stopped part way. A node lists a track some time after the chain holds
/// it, and a whole write can end in between, so the nodes are waited for
/// after the drop. Track 0 is then a chunk track that holds the `key_hash`
/// the file track would have had.
async fn leave_unnamed_chunk<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    tape_key: &TapeKey,
    stream_data: &[u8],
    timeout: Duration,
) {
    let tape = tape_key.address();
    let write = sdk.write_bytes(tape_key, stream_data);
    let landed = wait_chain_track(sdk, &tape, timeout);
    tokio::select! {
        // Safe: the write is dropped where it stands, which is the interruption this case needs
        ended = write => panic!("the write ended before the chain held its first track: {:?}", ended.err()),
        // Safe: the wait keeps nothing between two reads of the tape account
        () = landed => {}
    }
    wait_first_track(sdk, &tape, timeout).await;

    let chunk = sdk
        .get_track_by_number(&tape, TrackNumber(0))
        .await
        .expect("the dropped write's chunk 0");
    assert_eq!(chunk.key_kind_enum(), Some(KeyKind::Chunk), "track 0 should be a chunk track");
    assert_eq!(chunk.key_hash, hash(stream_data), "chunk 0 should carry the file's key_hash");
}

/// Wait until track 0 of `tape` is peer-visible in the wanted state. Resume
/// reads state from peers, so a case must not invoke resume until its pre-state
/// has propagated, matching the cross-process delay real resume runs after.
async fn wait_track_state<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    tape: &Address,
    want: TrackWant,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        if let Ok(track) = sdk.get_track_by_number(tape, TrackNumber(0)).await {
            let matched = match want {
                TrackWant::Registered => track.is_registered(),
                TrackWant::Certified => track.is_certified(),
            };
            if matched {
                return;
            }
        }
        if start.elapsed() >= timeout {
            panic!("timed out waiting for track 0 on {tape} to reach {want:?}");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Wait until the tape lists a track
async fn wait_first_track<B: Rpc, C: Api>(sdk: &Tapedrive<B, C>, tape: &Address, timeout: Duration) {
    let start = Instant::now();
    loop {
        if let Ok((tracks, _)) = sdk.list_tracks_by_tape(tape, None, 16).await {
            if !tracks.is_empty() {
                return;
            }
        }
        if start.elapsed() >= timeout {
            panic!("no track appeared on {tape}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait until the tape account on chain holds a track
async fn wait_chain_track<B: Rpc, C: Api>(sdk: &Tapedrive<B, C>, tape: &Address, timeout: Duration) {
    let start = Instant::now();
    loop {
        if let Ok(account) = sdk.get_tape(tape).await {
            if account.tracks.num_tracks > 0 {
                return;
            }
        }
        if start.elapsed() >= timeout {
            panic!("no track landed on {tape}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Wait until the tape lists exactly `expected` tracks. The listing query races
/// peers and a not-yet-synced peer can answer with a short list, so poll rather
/// than assert once; a genuinely wrong count (e.g. a duplicate) never reaches
/// `expected` and the timeout reports what was actually seen.
async fn wait_track_count<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    tape: &Address,
    expected: usize,
    timeout: Duration,
) {
    let start = Instant::now();
    let mut last = None;
    loop {
        if let Ok((tracks, _)) = sdk.list_tracks_by_tape(tape, None, 16).await {
            if tracks.len() == expected {
                return;
            }
            last = Some(tracks.len());
        }
        if start.elapsed() >= timeout {
            panic!("track count for {tape} = {last:?}, expected {expected}");
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}

/// Read a coded track, retrying until its slices are servable (a fresh read can
/// briefly race slice indexing or epoch-boundary spool migration).
async fn read_track<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    address: &Address,
    timeout: Duration,
) -> Vec<u8> {
    let start = Instant::now();
    loop {
        match sdk.read(address).await {
            Ok(data) => return data,
            Err(error) if start.elapsed() >= timeout => {
                panic!("read {address} timed out: {error:?}");
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(400)).await,
        }
    }
}

/// Read a stream by its manifest address, retrying while slices propagate.
async fn read_bytes_retry<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    manifest: &Address,
    timeout: Duration,
) -> Vec<u8> {
    let start = Instant::now();
    loop {
        match sdk.read_bytes(manifest).await {
            Ok(data) => return data,
            Err(error) if start.elapsed() >= timeout => {
                panic!("read_bytes {manifest} timed out: {error:?}");
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(400)).await,
        }
    }
}

async fn read_track_by_number<B: Rpc, C: Api>(
    sdk: &Tapedrive<B, C>,
    tape: &Address,
    timeout: Duration,
) -> Vec<u8> {
    let track = sdk
        .get_track_by_number(tape, TrackNumber(0))
        .await
        .expect("get track 0");
    read_track(sdk, &track.address(), timeout).await
}
