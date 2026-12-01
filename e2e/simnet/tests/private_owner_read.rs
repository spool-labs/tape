use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::tempdir;
use tokio::io::{duplex, AsyncWriteExt};

use tape_peer_http::HttpApi;
use rpc_litesvm::LiteSvmRpc;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::share::ALL_TRACKS;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags};
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::hash;
use tape_digest::content_digest::{hash_content, ContentDigest};
use tape_digest::types::{PayloadLength, DEFAULT_BLOCK_BYTES};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetScenario, TAPENET_GROUP_SIZE, run_simnet_test,
};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::errors::ObjectError;
use tape_privacy::object::header::is_well_formed;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::{TapeDelegate, TapeOperator};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::ListObjectsQuery;
use tape_sdk::config::ReadOptions;
use tape_sdk::stream::manifest::MAX_TRACK_SIZE;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::config::WriteOptions;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
/// The tape stays reserved through every epoch the test runs into
const RESERVE_EPOCHS: u64 = 32;
/// The tape lists this many tracks at most
const TRACK_LIMIT: u32 = 64;

const NOTE_NAME: &str = "private/note.txt";
const PAGE_NAME: &str = "private/page.bin";
const BOOK_NAME: &str = "private/book.bin";
const LEDGER_NAME: &str = "private/ledger.bin";
/// Written by a second client that loaded the cassette from a file
const REPLY_NAME: &str = "private/reply.txt";
const REPLY: &[u8] = b"a note from the second machine";
/// A file of two chunks: one full track and this much of a second
const FILM_NAME: &str = "private/film.bin";
const FILM_TAIL_BYTES: usize = 1024 * 1024;
/// The dying upload's source holds this many bytes ahead of the write
const FEED_BUFFER_BYTES: usize = 1024 * 1024;

type Client = Tapedrive<LiteSvmRpc, HttpApi>;

// an owner opens its own encrypted objects through a client that presents a reader key, under a token the cassette signs for that key
#[test]
fn private_owner_read() {
    run_simnet_test(private_owner_read_inner);
}

async fn private_owner_read_inner() {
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
    owner
        .reserve(&bucket, StorageUnits::mb(96), RESERVE_EPOCHS)
        .await
        .expect("reserve bucket tape");
    let read_key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");

    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    let note = b"a short note".to_vec();
    writer
        .put_object(&bucket, NOTE_NAME, &note, Some("text/plain"))
        .await
        .expect("private inline write");
    let page = vec![0x5Au8; 64 * 1024];
    let page_track = writer
        .put_object(&bucket, PAGE_NAME, &page, None)
        .await
        .expect("private coded write");
    let book = vec![0xA5u8; 96 * 1024];
    let receipt = writer
        .write_named_bytes(&bucket, BOOK_NAME, ContentType::ApplicationPdf, &book)
        .await
        .expect("private stream write");

    // reads go to whichever node answers first, so every node must hold the writes
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the private writes");

    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let reader = reader_client(&scenario, identity, &bucket).await;

    let (note_meta, read_note) = read_private(&reader, &read_key, NOTE_NAME)
        .await
        .expect("read the inline object");
    assert_eq!(read_note, note, "the private inline object should round-trip");
    assert_eq!(note_meta.content_type, ContentType::TextPlain);
    let (page_meta, read_page) = read_private(&reader, &read_key, PAGE_NAME)
        .await
        .expect("read the coded object");
    assert_eq!(read_page, page, "the private coded object should round-trip");
    assert_eq!(page_meta.size, StorageUnits::from_bytes(page.len() as u64));
    assert_eq!(page_meta.content_type, ContentType::Unknown);

    // an existing read gives the stored bytes, which are the encrypted object
    let stored_page = reader.read(&page_track).await.expect("read the coded track by address");
    assert!(
        is_well_formed(&stored_page, EncryptedLength(stored_page.len() as u64)),
        "the private track should hold an encrypted object"
    );
    let read_page = read_track(&reader, &read_key, &page_track, PAGE_NAME).await;
    assert_eq!(read_page, page, "the private track should decrypt by its address");

    // a stream's chunk tracks carry the `key_hash` of its file track, and the all-tracks token covers them
    let stored_book_name = read_key.encrypt_name(BOOK_NAME.as_bytes()).expect("encrypt the name");
    let book_chunks = chunk_tracks(&owner, &tape, &stored_book_name).await;
    assert_eq!(book_chunks.len(), 1, "the stream should have one chunk track with its file track's key_hash");
    assert!(book_chunks[0].is_private(), "the chunk should be private");
    let (book_meta, read_book) = read_private(&reader, &read_key, BOOK_NAME)
        .await
        .expect("read the stream by name");
    assert_eq!(read_book, book, "the private stream should round-trip by name");
    assert_eq!(book_meta.size, StorageUnits::from_bytes(book.len() as u64));
    assert_eq!(book_meta.content_type, ContentType::ApplicationPdf);
    let read_book = read_track(&reader, &read_key, &receipt.manifest, BOOK_NAME).await;
    assert_eq!(read_book, book, "the private stream should round-trip by its manifest");
    let stored_book = reader
        .read_bytes(&receipt.manifest)
        .await
        .expect("read the stored stream by manifest");
    assert!(
        is_well_formed(&stored_book, EncryptedLength(stored_book.len() as u64)),
        "the stored stream should be one encrypted object"
    );

    // the client that wrote the objects presents no reader key and opens none of them
    assert!(read_private(&owner, &read_key, NOTE_NAME).await.is_err());
    assert!(read_private(&owner, &read_key, PAGE_NAME).await.is_err());

    // the reader's token presented under another reader key is refused
    let stranger = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let borrowed = scenario
        .reader_sdk(stranger)
        .expect("stranger sdk")
        .with_read_options(reader.read_options);
    assert!(read_private(&borrowed, &read_key, PAGE_NAME).await.is_err());

    assert_second_machine(&scenario, &reader, &bucket, &note, &page, &book).await;
    assert_repeatable_stream(&scenario, &owner, &writer, &reader, &bucket).await;
    assert_resumed_upload(&scenario, &owner, &writer, &reader, &bucket).await;

    harness.stop_all().await.expect("stop runtimes");
}

/// A cassette saved to a file and loaded by a second client gives the same encryption key
///
/// The second machine lists and reads the first one's files by plain name, and the first reads what the second writes.
async fn assert_second_machine(
    scenario: &SimnetScenario<'_>,
    first: &Client,
    bucket: &TapeKey,
    note: &[u8],
    page: &[u8],
    book: &[u8],
) {
    let folder = tempdir().expect("scratch folder");
    let path = folder.path().join("cassette.json");
    bucket.save(&path).expect("save the cassette");
    let cassette = TapeKey::load(&path).expect("load the cassette");
    assert_eq!(cassette.address(), bucket.address(), "the loaded cassette should control the same tape");
    let first_key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let read_key = cassette
        .derive_read_key()
        .expect("derive the read key")
        .expect("a loaded cassette gives a read key");

    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let second = reader_client(scenario, identity, &cassette).await;

    let listed = second
        .list_objects_with_key(&read_key, ListObjectsQuery::default())
        .await
        .expect("list on the second machine");
    let mut names = Vec::new();
    for object in &listed.private_objects {
        names.push(String::from_utf8_lossy(&object.name).into_owned());
    }
    names.sort();
    assert_eq!(names, [BOOK_NAME, NOTE_NAME, PAGE_NAME], "the second machine should list the plain names");

    for (name, plain) in [(NOTE_NAME, note), (PAGE_NAME, page), (BOOK_NAME, book)] {
        let (_, read) = read_private(&second, &read_key, name)
            .await
            .expect("read on the second machine");
        assert_eq!(read, plain, "{name} should decrypt on the second machine");
    }

    let writer = scenario.sdk(scenario.harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });
    writer
        .put_object(&cassette, REPLY_NAME, REPLY, Some("text/plain"))
        .await
        .expect("write on the second machine");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the second machine's write");
    let (_, reply) = read_private(first, &first_key, REPLY_NAME)
        .await
        .expect("read the second machine's write on the first");
    assert_eq!(reply, REPLY, "the first machine should decrypt what the second wrote");
}

/// A stream encrypted under its content digest gives the same stored bytes and the same track content
/// every time, and a write with resume on reuses the tracks that landed
async fn assert_repeatable_stream(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
    reader: &Client,
    bucket: &TapeKey,
) {
    let tape = bucket.address();
    let read_key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let stored_name = read_key.encrypt_name(LEDGER_NAME.as_bytes()).expect("encrypt the name");
    let ledger = vec![0x3Cu8; 80 * 1024];
    let digest = hash_ledger(&ledger);

    let first = writer
        .write_named_stream_with_digest(
            bucket,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest.clone(),
            ledger.as_slice(),
        )
        .await
        .expect("first digest stream write");
    let second = writer
        .write_named_stream_with_digest(
            bucket,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest.clone(),
            ledger.as_slice(),
        )
        .await
        .expect("second digest stream write");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the digest streams");

    let first_stored = reader.read_bytes(&first.manifest).await.expect("first stored stream");
    let second_stored = reader.read_bytes(&second.manifest).await.expect("second stored stream");
    assert_eq!(first_stored, second_stored, "the same payload should encrypt to the same stored bytes");
    let chunks = chunk_tracks(owner, &tape, &stored_name).await;
    assert_eq!(chunks.len(), 2, "each write should land one chunk track with its file track's key_hash");
    assert_eq!(
        chunks[0].content_address(),
        chunks[1].content_address(),
        "the two chunks should hold the same content"
    );
    let (meta, plain) = read_private(reader, &read_key, LEDGER_NAME)
        .await
        .expect("read the digest stream");
    assert_eq!(plain, ledger, "the digest stream should round-trip");
    assert_eq!(meta.content_type, ContentType::TextCsv);

    // a write with resume on finds the chunk and the manifest that landed, and writes nothing
    let resumer = scenario.sdk(scenario.harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        resume: true,
        ..WriteOptions::default()
    });
    let before = list_tracks(owner, &tape).await.len();
    let resumed = resumer
        .write_named_stream_with_digest(
            bucket,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest.clone(),
            ledger.as_slice(),
        )
        .await
        .expect("resumed digest stream write");
    assert_eq!(resumed.manifest, second.manifest, "the resume should reuse the manifest that landed");
    assert_eq!(list_tracks(owner, &tape).await.len(), before, "the resume should write no track");

    // a payload that changed since the hash pass is refused, and so is a write that can't encrypt
    let mut changed = ledger.clone();
    changed[0] ^= 0xFF;
    let refused = writer
        .write_named_stream_with_digest(
            bucket,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest.clone(),
            changed.as_slice(),
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::ContentChanged)))
        ),
        "a changed payload should be refused"
    );
    let unflagged = owner
        .write_named_stream_with_digest(
            bucket,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest.clone(),
            ledger.as_slice(),
        )
        .await;
    assert!(
        matches!(unflagged, Err(TapedriveError::InvalidArgument(_))),
        "a digest write with no private flag should be refused"
    );
    let delegate = TapeDelegate::new(CryptoKeypair::new(&mut rand::thread_rng()), tape);
    let keyless = writer
        .write_named_stream_with_digest(
            &delegate,
            LEDGER_NAME,
            ContentType::TextCsv,
            digest,
            ledger.as_slice(),
        )
        .await;
    assert!(
        matches!(keyless, Err(TapedriveError::Privacy(PrivacyError::MissingKey))),
        "a digest write with no encryption key should be refused"
    );
    assert_eq!(list_tracks(owner, &tape).await.len(), before, "a refused write should land no track");
}

/// A private upload of two chunks dies once its first chunk's track is on the tape, and a write
/// with resume on finishes it on that track
///
/// The first write's source ends short of the file, so the write fails before its second chunk and
/// its manifest. The chunk it leaves is registered and has no certificate yet.
async fn assert_resumed_upload(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
    reader: &Client,
    bucket: &TapeKey,
) {
    let tape = bucket.address();
    let read_key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let stored_name = read_key.encrypt_name(FILM_NAME.as_bytes()).expect("encrypt the name");
    // the two chunks hold different bytes, so a read that swaps them shows
    let mut film = vec![0x3Cu8; MAX_TRACK_SIZE + FILM_TAIL_BYTES];
    film[MAX_TRACK_SIZE..].fill(0xC3);
    let length = PayloadLength(film.len() as u64);
    let digest = hash_content(film.as_slice(), DEFAULT_BLOCK_BYTES, length).expect("hash pass");
    let before = list_tracks(owner, &tape).await.len();

    // the plain bytes fed here encrypt to a little over one full track, so the first chunk goes out
    // and the second waits on the source
    let (mut feed, source) = duplex(FEED_BUFFER_BYTES);
    let upload = writer.write_named_stream_with_digest(
        bucket,
        FILM_NAME,
        ContentType::VideoMp4,
        digest.clone(),
        source,
    );
    let cut = async {
        feed.write_all(&film[..MAX_TRACK_SIZE]).await.expect("feed the first chunk");
        wait_chunks(owner, &tape, &stored_name, 1).await;
        feed.shutdown().await.expect("end the source");
    };
    let (died, ()) = tokio::join!(upload, cut);
    assert!(
        matches!(
            died,
            Err(TapedriveError::Privacy(PrivacyError::Object(ObjectError::PayloadLength)))
        ),
        "the upload should die where its source ends"
    );
    // one node listed the chunk, and the next listing may go to another
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the dead upload's chunk");
    let landed = chunk_tracks(owner, &tape, &stored_name).await;
    assert_eq!(landed.len(), 1, "the dead upload should leave its first chunk");
    assert!(!landed[0].is_certified(), "the dead upload should leave its chunk with no certificate");
    assert_eq!(list_tracks(owner, &tape).await.len(), before + 1, "the dead upload should leave no manifest");

    let resumer = scenario.sdk(scenario.harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        resume: true,
        ..WriteOptions::default()
    });
    resumer
        .write_named_stream_with_digest(
            bucket,
            FILM_NAME,
            ContentType::VideoMp4,
            digest,
            film.as_slice(),
        )
        .await
        .expect("resume the dead upload");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the resumed upload");

    let chunks = chunk_tracks(owner, &tape, &stored_name).await;
    assert_eq!(chunks.len(), 2, "the resume should write the second chunk alone");
    assert_eq!(
        chunks[0].track_number, landed[0].track_number,
        "the resume should finish the chunk that landed"
    );
    assert!(chunks[0].is_certified() && chunks[1].is_certified(), "both chunks should be certified");
    assert_eq!(
        list_tracks(owner, &tape).await.len(),
        before + 3,
        "the film should be two chunks and a manifest"
    );
    let (meta, plain) = read_private(reader, &read_key, FILM_NAME)
        .await
        .expect("read the resumed film");
    assert!(plain == film, "the resumed film should round-trip");
    assert_eq!(meta.content_type, ContentType::VideoMp4);
}

/// The hash pass a caller runs over its file before a digest stream write
fn hash_ledger(ledger: &[u8]) -> ContentDigest {
    let length = PayloadLength(ledger.len() as u64);

    hash_content(ledger, DEFAULT_BLOCK_BYTES, length).expect("hash pass")
}

/// Every track on the tape, as the nodes list it
async fn list_tracks(client: &Client, tape: &Address) -> Vec<CompressedTrack> {
    let (tracks, next) = client
        .list_tracks_by_tape(tape, None, TRACK_LIMIT)
        .await
        .expect("list the tape's tracks");
    assert!(next.is_none(), "the tape should list in one page");

    tracks
}

/// The chunk tracks of the file with this stored name, which carry the `key_hash` of its file track
async fn chunk_tracks(client: &Client, tape: &Address, stored_name: &str) -> Vec<CompressedTrack> {
    let file_key_hash = hash(stored_name.as_bytes());
    let mut chunks = Vec::new();
    for track in list_tracks(client, tape).await {
        let is_chunk = track.key_kind_enum() == Some(KeyKind::Chunk);
        if is_chunk && track.key_hash == file_key_hash {
            chunks.push(track);
        }
    }

    chunks
}

/// Wait until the tape lists `expected` chunk tracks of the file with this stored name
async fn wait_chunks(client: &Client, tape: &Address, stored_name: &str, expected: usize) {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        let listed = chunk_tracks(client, tape, stored_name).await.len();
        if listed == expected {
            return;
        }

        assert!(Instant::now() < deadline, "the tape lists {listed} chunks, expected {expected}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Read a private object by its plain name, with the plaintext it decrypted to
async fn read_private(
    client: &Client,
    read_key: &ReadKey,
    name: &str,
) -> Result<(PlainObjectMeta, Vec<u8>), TapedriveError> {
    let mut plain = Vec::new();
    let meta = client
        .get_private_object_into(read_key, name.as_bytes(), &mut plain)
        .await?;

    Ok((meta, plain))
}

/// Read a private track by its address and decrypt it under the plain name it was written with
async fn read_track(client: &Client, read_key: &ReadKey, track: &Address, name: &str) -> Vec<u8> {
    let mut plain = Vec::new();
    client
        .read_private_into(read_key, track, name.as_bytes(), &mut plain)
        .await
        .expect("read the private track by address");

    plain
}

/// Build a read client the way the CLI does: it presents a reader key, and the cassette signs that key a token for every track on the tape
async fn reader_client(
    scenario: &SimnetScenario<'_>,
    identity: Arc<CryptoKeypair>,
    cassette: &TapeKey,
) -> Client {
    let reader_pubkey = NetworkTlsPubkey::new(identity.pubkey().to_bytes());
    let client = scenario.reader_sdk(identity).expect("reader sdk");
    let token = client
        .share(cassette, ALL_TRACKS, reader_pubkey, SHARE_TTL)
        .await
        .expect("sign a token for the reader key");
    let options = ReadOptions {
        share_token: Some(token),
        ..client.read_options
    };

    client.with_read_options(options)
}
