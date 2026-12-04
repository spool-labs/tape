use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::{hash, Hash};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE, run_simnet_test,
};
use tape_privacy::keys::read_key::ReadKey;
use tape_protocol::api::{with_object_name, ApiError, FindTrackVersion};
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::ListObjectsQuery;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::config::WriteOptions;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(3600);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
/// The tape lists this many tracks at most
const TRACK_LIMIT: u32 = 32;

const FOLDER: &str = "photos/";
const FILE: &str = "photos/a.txt";
const NESTED_FILE: &str = "photos/2024/b.txt";
const OUTSIDE_FILE: &str = "notes/c.txt";

/// The tape's listing once its names are decrypted and sorted, with no entry for a chunk track or a track with no name
const LISTED: [&str; 3] = [OUTSIDE_FILE, NESTED_FILE, FILE];

type Client = Tapedrive<LiteSvmRpc, HybridApi>;

// a folder token and a file token open the private files they cover with their chunk tracks and leave a track with no name closed, and the listing holds `Name` tracks only
#[test]
fn private_path_token() {
    run_simnet_test(private_path_token_inner);
}

async fn private_path_token_inner() {
    let node_count = TAPENET_GROUP_SIZE;
    let mut harness = SimnetBuilder::new()
        .node_count(node_count)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..node_count).collect();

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

    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
    let scenario = harness.scenario();
    scenario
        .wait_nodes_healthy(Duration::from_secs(30))
        .await
        .expect("nodes healthy");
    scenario
        .wait_nodes_active(&all, Duration::from_secs(60))
        .await
        .expect("all nodes active");
    let epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch, 2, "expected epoch 2");

    let owner = scenario.sdk(harness.admin());
    let bucket = TapeKey::generate();
    let tape = bucket.address();
    let tape_account = owner
        .reserve(&bucket, StorageUnits::mb(4), 4)
        .await
        .expect("reserve bucket tape");
    let read_key = bucket
        .derive_read_key(&tape_account)
        .expect("derive the read key")
        .expect("a cassette gives a read key");

    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    let file = vec![0x5Au8; 64 * 1024];
    let nested = b"a short note".to_vec();
    let outside = vec![0x3Cu8; 32 * 1024];
    let loose = vec![0xC3u8; 48 * 1024];

    // The file is a stream: a file track under its stored name, and a chunk track that carries the file track's `key_hash`.
    let receipt = writer
        .write_named_bytes(&bucket, FILE, ContentType::TextPlain, &file)
        .await
        .expect("write the file as a stream");
    writer
        .put_object(&bucket, NESTED_FILE, &nested, Some("text/plain"))
        .await
        .expect("write the nested file");
    let outside_track = writer
        .put_object(&bucket, OUTSIDE_FILE, &outside, Some("text/plain"))
        .await
        .expect("write the outside file");
    let loose_track = writer
        .write_track(&bucket, &loose)
        .await
        .expect("write a track with no name")
        .address();

    let stored_file = stored_name(&read_key, FILE);
    let file_key_hash = hash(stored_file.as_bytes());

    // reads go to whichever node answers first, so every node must hold the writes
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the writes");
    for name in [FILE, NESTED_FILE, OUTSIDE_FILE] {
        let key_hash = hash(stored_name(&read_key, name).as_bytes());
        wait_track_visible(&owner, &tape, key_hash, KeyKind::Name).await;
    }
    wait_track_visible(&owner, &tape, file_key_hash, KeyKind::Chunk).await;

    // the stream's one chunk track holds the file track's `key_hash`, and `key_kind` tells the two apart
    let chunks = chunk_tracks(&owner, &tape, file_key_hash).await;
    assert_eq!(chunks.len(), 1, "the stream should have one chunk track with its file track's key_hash");
    let chunk_track = chunks[0].address();
    assert_ne!(chunk_track, receipt.manifest, "the chunk should be another track than the manifest");

    // a lookup by name gives the file track and never the chunk track that shares its `key_hash`
    let by_name = owner
        .find_track_by_name(&tape, stored_file.as_bytes())
        .await
        .expect("look the file up by its stored name");
    assert_eq!(by_name.address(), receipt.manifest, "the lookup by name should give the file track");
    assert_eq!(by_name.key_kind_enum(), Some(KeyKind::Name));

    let folder_identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    owner
        .register_reader_key(&folder_identity)
        .await
        .expect("register folder reader PQ key");
    let folder_share = owner
        .share(&bucket, FOLDER.as_bytes(), folder_identity.pubkey().address(), SHARE_TTL)
        .await
        .expect("share the folder");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the folder share");
    let folder_reader = scenario.reader_sdk(folder_identity.clone()).expect("folder reader sdk");
    let folder_read_key = folder_reader
        .decrypt_share(&folder_share, &folder_identity)
        .await
        .expect("decrypt folder share");

    // a folder share opens every file under the folder, since a private read presents the file's stored name
    assert_eq!(
        read_private(&folder_reader, &folder_read_key, FILE).await.expect("folder read"),
        file,
        "the folder share should open a stream in the folder, manifest and chunk"
    );
    assert_eq!(
        read_private(&folder_reader, &folder_read_key, NESTED_FILE).await.expect("nested read"),
        nested,
        "the folder share should open a file in a subfolder"
    );

    // the chunk fetched under the folder share holds the stream's stored bytes
    let stored = read_stored(&folder_reader, &receipt.manifest, &stored_file)
        .await
        .expect("stored stream read");
    assert_eq!(
        read_track(&folder_reader, &chunk_track, &stored_file).await.expect("chunk read"),
        stored,
        "the folder share should fetch the file's chunk track"
    );

    // with no name presented the folder share opens nothing
    assert!(folder_reader.get_object(&tape, &stored_file).await.is_err());
    assert!(folder_reader.read(&chunk_track).await.is_err());

    // a file outside the folder stays closed, under its own name and under a name in the folder
    assert!(read_private(&folder_reader, &read_key, OUTSIDE_FILE).await.is_err());
    assert!(read_track(&folder_reader, &outside_track, &stored_file).await.is_err());

    // a track with no name sits under no path, so the folder share leaves it closed under any name presented
    assert!(is_refused(&folder_reader.read(&loose_track).await));
    assert!(is_refused(&read_track(&folder_reader, &loose_track, &stored_file).await));

    let file_identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    owner
        .register_reader_key(&file_identity)
        .await
        .expect("register file reader PQ key");
    let file_share = owner
        .share(&bucket, FILE.as_bytes(), file_identity.pubkey().address(), SHARE_TTL)
        .await
        .expect("share the file");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the file share");
    let file_reader = scenario.reader_sdk(file_identity.clone()).expect("file reader sdk");
    let file_read_key = file_reader
        .decrypt_share(&file_share, &file_identity)
        .await
        .expect("decrypt file share");

    // a file share opens its file and the file's chunk track, and no other file in the folder
    assert_eq!(
        read_private(&file_reader, &file_read_key, FILE).await.expect("file read"),
        file,
        "the file share should open its file"
    );
    assert_eq!(
        read_track(&file_reader, &chunk_track, &stored_file).await.expect("chunk read"),
        stored,
        "the file share should fetch the file's chunk track"
    );
    assert!(read_private(&file_reader, &read_key, NESTED_FILE).await.is_err());

    // a share for one `key_hash` covers `Name` and `Chunk` leaves, so a track with no name stays closed to it
    assert!(is_refused(&file_reader.read(&loose_track).await));
    assert!(is_refused(&read_track(&file_reader, &loose_track, &stored_file).await));

    let listed = wait_listed(&owner, &read_key).await;
    assert_eq!(listed, LISTED, "the listing should hold the three files");

    harness.stop_all().await.expect("stop runtimes");
}

/// The name a plain name is stored under on the read key's tape
fn stored_name(read_key: &ReadKey, name: &str) -> String {
    read_key.encrypt_name(name.as_bytes()).expect("encrypt the name")
}

/// Read a private object by its plain name and return its plaintext
async fn read_private(
    client: &Client,
    read_key: &ReadKey,
    name: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let mut plain = Vec::new();
    client
        .get_private_object_into(read_key, name.as_bytes(), &mut plain)
        .await?;

    Ok(plain)
}

/// Read a stream's stored bytes by its manifest while presenting the stored name of its file
async fn read_stored(
    client: &Client,
    manifest: &Address,
    stored_file: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let presented = Some(stored_file.as_bytes().to_vec());

    with_object_name(presented, client.read_bytes(manifest)).await
}

/// Read one track's stored bytes by address while presenting the stored name of the file it belongs to
async fn read_track(
    client: &Client,
    track: &Address,
    stored_file: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let presented = Some(stored_file.as_bytes().to_vec());

    with_object_name(presented, client.read(track)).await
}

/// Whether a read failed because the nodes refused the reader's token
fn is_refused<Value>(read: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Peer(ApiError::ServerError { status, .. })) = read else {
        return false;
    };

    *status == StatusCode::FORBIDDEN.as_u16()
}

/// The chunk tracks the nodes list for the file track with this `key_hash`
async fn chunk_tracks(client: &Client, tape: &Address, file_key_hash: Hash) -> Vec<CompressedTrack> {
    let (tracks, _) = client
        .list_tracks_by_tape(tape, None, TRACK_LIMIT)
        .await
        .expect("list the tape's tracks");
    let mut found = Vec::new();
    for track in tracks {
        let is_chunk = track.key_kind_enum() == Some(KeyKind::Chunk);
        if is_chunk && track.key_hash == file_key_hash {
            found.push(track);
        }
    }

    found
}

/// A write can confirm before every node replays its block, so reads wait for the track
async fn wait_track_visible(client: &Client, tape: &Address, key_hash: Hash, key_kind: KeyKind) {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    while client.find_track(tape, key_hash, key_kind, FindTrackVersion::Latest).await.is_err() {
        assert!(Instant::now() < deadline, "track was not visible on nodes within {VISIBILITY_TIMEOUT:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Poll the tape's object listing until it holds the expected files, then report its names decrypted and sorted
///
/// A chunk track or a track with no name in the listing fails here, since the nodes list `Name` tracks only.
async fn wait_listed(client: &Client, read_key: &ReadKey) -> Vec<String> {
    let tape = read_key.tape();
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        let page = client
            .list_objects(&tape, ListObjectsQuery::default())
            .await
            .expect("list objects");
        let mut names = Vec::with_capacity(page.objects.len());
        for object in page.objects {
            let listed = client.get_track(&object.track).await.expect("read a listed track");
            assert_eq!(listed.key_kind_enum(), Some(KeyKind::Name), "the listing should hold `Name` tracks only");
            let plain = read_key.decrypt_name(&object.name).expect("decrypt a listed name");
            names.push(String::from_utf8(plain).expect("object name should be utf-8"));
        }
        names.sort();

        if names == LISTED || Instant::now() >= deadline {
            return names;
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
