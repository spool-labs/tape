use std::fs::write;
use std::sync::Arc;
use std::time::Duration;

use tape_peer_http::HttpApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::encoding::ErasureCode;
use tape_core::share::{to_marker_name, ALL_TRACKS};
use tape_core::track::types::TrackFlags;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::{hash, Hash};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetScenario, TAPENET_GROUP_SIZE, run_simnet_test,
};
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::header::get_encrypted_size;
use tape_privacy::object::types::PlainObjectMeta;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{
    ListObjectsQuery, ListedObject, ObjectBatchItem, ObjectBatchReceipt, PlainListPage,
};
use tape_sdk::config::ReadOptions;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::track::plan::private_content_etag;
use tape_sdk::track::write::{UNNAMED_TRACK, UNTYPED_TRACK};
use tape_sdk::config::WriteOptions;
use tempfile::tempdir;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
const SEPARATOR: &[u8] = b"/";
/// The tape lists this many tracks at most
const TRACK_LIMIT: u32 = 64;

const README_NAME: &str = "docs/readme.txt";
const PLAN_NAME: &str = "docs/plan.txt";
const PHOTO_NAME: &str = "photos/2024/a.jpg";
const FILM_NAME: &str = "photos/2024/film.bin";
const BOOK_NAME: &str = "photos/book.pdf";

const README: &[u8] = b"a public readme";
const PLAN: &[u8] = b"a private plan";
const SCRAP: &[u8] = b"a private scrap with no name";

/// The folder a sync writes its files under
const SITE_FOLDER: &str = "site/";
const PAGE_NAME: &str = "site/index.html";
const LOGO_NAME: &str = "site/img/logo.png";
const REEL_NAME: &str = "site/img/reel.mp4";
const PAGE: &[u8] = b"<p>a private page</p>";
/// Encrypted as one segment
const LOGO_BYTES: usize = 64 * 1024;
/// Encrypted as two segments, and still one track
const REEL_BYTES: usize = 300 * 1024;

type Client = Tapedrive<LiteSvmRpc, HttpApi>;

/// The tracks of the private writes that go by address
struct Tracks {
    film: Address,
    book: Address,
    loose: Address,
    scrap: Address,
}

/// One local file of a sync, under the object name it syncs to
struct LocalFile {
    name: &'static str,
    content_type: ContentType,
    data: Vec<u8>,
}

// an owner lists, heads, reads, writes and deletes private objects by their plain names beside a public one
#[test]
fn private_objects() {
    run_simnet_test(private_objects_inner);
}

async fn private_objects_inner() {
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
    owner
        .reserve(&bucket, StorageUnits::mb(4), 4)
        .await
        .expect("reserve bucket tape");
    let key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    owner
        .put_object(&bucket, README_NAME, README, Some("text/plain"))
        .await
        .expect("public write");
    let batch = vec![
        batch_item(PLAN_NAME, PLAN.to_vec(), ContentType::TextPlain),
        batch_item(PHOTO_NAME, photo(), ContentType::ImageJpeg),
    ];
    let receipts = writer
        .put_objects_batch(&bucket, batch)
        .await
        .expect("private batch write");
    let tracks = write_tracks(&scenario, &writer, &bucket).await;

    // reads go to whichever node answers first, so every node must hold the writes
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the writes");

    assert_listing(&owner, &key, &receipts).await;
    assert_folders(&owner, &key).await;
    assert_pages(&owner, &key).await;
    assert_etags(&owner, &key, &receipts).await;
    assert_head(&owner, &key, &receipts[0]).await;

    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let reader = reader_client(&scenario, identity, &bucket).await;
    assert_reads(&reader, &key, &receipts, &tracks).await;

    // a delete reads a stream's manifest to find its chunks, so the deleting client reads as the owner and pays
    let payer = CryptoKeypair::from_solana_keypair(harness.admin()).expect("convert the payer");
    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let deleter = reader_client(&scenario, identity, &bucket).await.with_payer(payer);
    assert_deletes(&scenario, &deleter, &bucket).await;
    assert_sync(&scenario, &owner, &writer).await;

    harness.stop_all().await.expect("stop runtimes");
}

/// Write a private stream, a private track with no name, and two private files from disk
///
/// The film is written twice. The second write has resume on and gives the
/// track of the first.
async fn write_tracks(
    scenario: &SimnetScenario<'_>,
    writer: &Client,
    bucket: &TapeKey,
) -> Tracks {
    let book = writer
        .write_named_bytes(bucket, BOOK_NAME, ContentType::ApplicationPdf, &book())
        .await
        .expect("private stream write");
    let loose = writer
        .write_track(bucket, &loose())
        .await
        .expect("private write with no name");

    let folder = tempdir().expect("scratch folder");
    let film_path = folder.path().join("film.bin");
    let scrap_path = folder.path().join("scrap.txt");
    write(&film_path, film()).expect("write the film to disk");
    write(&scrap_path, SCRAP).expect("write the scrap to disk");
    let name = FILM_NAME.as_bytes();

    let first = writer
        .put_file(bucket, name, ContentType::VideoMp4, &film_path)
        .await
        .expect("first write from disk");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the first write");
    let resumer = scenario.sdk(scenario.harness.admin()).with_write_options(WriteOptions {
        resume: true,
        ..writer.write_options
    });
    let second = resumer
        .put_file(bucket, name, ContentType::VideoMp4, &film_path)
        .await
        .expect("resumed write from disk");
    assert_eq!(second, first, "the same file should give the same track");

    let scrap = writer
        .put_file(bucket, UNNAMED_TRACK, UNTYPED_TRACK, &scrap_path)
        .await
        .expect("write a file with no name");

    Tracks {
        film: first,
        book: book.manifest,
        loose: loose.address(),
        scrap,
    }
}

/// The listing shows private objects under plain names and sizes, and the public one as stored
async fn assert_listing(owner: &Client, key: &ReadKey, receipts: &[ObjectBatchReceipt]) {
    let root = list(owner, key, ListObjectsQuery::default()).await;
    assert_eq!(names(&root.private_objects), [PLAN_NAME, PHOTO_NAME, FILM_NAME, BOOK_NAME]);
    assert_eq!(names(&root.objects), [README_NAME]);
    assert!(root.common_prefixes.is_empty());
    assert!(!root.is_truncated, "the tape should list in one page");

    let public = &root.objects[0];
    assert_eq!(public.size, StorageUnits::from_bytes(README.len() as u64));
    assert_eq!(public.content_type, ContentType::TextPlain);

    let sizes = [PLAN.len(), photo().len(), film().len(), book().len()];
    for (name, size) in [PLAN_NAME, PHOTO_NAME, FILM_NAME, BOOK_NAME].into_iter().zip(sizes) {
        let listed = find(&root.private_objects, name);
        let plain = StorageUnits::from_bytes(size as u64);
        assert_eq!(listed.size, plain, "{name} should list at its plain size");
        assert_eq!(listed.content_type, ContentType::Unknown);
    }
    for receipt in receipts {
        let listed = find(&root.private_objects, &receipt.name);
        let encrypted = get_encrypted_size(listed.size).expect("encrypted size");
        assert_eq!(listed.etag, receipt.etag, "{} should list its write's etag", receipt.name);
        assert_eq!(listed.track, receipt.address);
        assert_eq!(receipt.bytes_written, encrypted.to_bytes());
    }

    // a folder takes two listings, the plain prefix and the encrypted one
    let docs = list(owner, key, ListObjectsQuery::new("docs/")).await;
    assert_eq!(names(&docs.private_objects), [PLAN_NAME]);
    assert_eq!(names(&docs.objects), [README_NAME]);

    // a prefix that ends inside a name part keeps the rows under it
    let partial = list(owner, key, ListObjectsQuery::new("photos/20")).await;
    assert_eq!(names(&partial.private_objects), [PHOTO_NAME, FILM_NAME]);
    assert!(partial.objects.is_empty());
    let first_part = list(owner, key, ListObjectsQuery::new("doc")).await;
    assert_eq!(names(&first_part.private_objects), [PLAN_NAME]);
    assert_eq!(names(&first_part.objects), [README_NAME]);
}

/// A listing by `/` gives folders under plain names, and refuses any other delimiter
async fn assert_folders(owner: &Client, key: &ReadKey) {
    let by_folder = ListObjectsQuery::default().with_delimiter(SEPARATOR);
    let root = list(owner, key, by_folder).await;
    assert!(root.private_objects.is_empty(), "every object sits in a folder");
    assert!(root.objects.is_empty(), "every object sits in a folder");
    assert_eq!(sorted(&root.common_prefixes), [b"docs/".to_vec(), b"photos/".to_vec()]);

    let in_photos = ListObjectsQuery::new("photos/").with_delimiter(SEPARATOR);
    let nested = list(owner, key, in_photos).await;
    assert_eq!(nested.common_prefixes, [b"photos/2024/".to_vec()]);
    assert_eq!(names(&nested.private_objects), [BOOK_NAME]);

    let by_dash = ListObjectsQuery::default().with_delimiter("-");
    let refused = owner.list_objects_with_key(key, by_dash).await;
    assert!(matches!(refused, Err(TapedriveError::InvalidArgument(_))));
}

/// Pages with a small limit are full, and their cursors give every row once
async fn assert_pages(owner: &Client, key: &ReadKey) {
    let whole = list(owner, key, ListObjectsQuery::default()).await;
    let paged = list_pages(owner, key, "", 2).await;
    assert_eq!(names(&paged.private_objects), names(&whole.private_objects));
    assert_eq!(names(&paged.objects), names(&whole.objects));
    assert_eq!(paged.private_objects.len(), 4);
    assert_eq!(paged.objects.len(), 1);

    // one row a page walks from the public listing of the folder into the private one
    let docs = list_pages(owner, key, "docs/", 1).await;
    assert_eq!(names(&docs.private_objects), [PLAN_NAME]);
    assert_eq!(names(&docs.objects), [README_NAME]);
}

/// The etag worked out for a file is the one its write stored, and changed bytes give another
async fn assert_etags(owner: &Client, key: &ReadKey, receipts: &[ObjectBatchReceipt]) {
    let profile = owner.params().await.expect("network params").profile;
    let root = list(owner, key, ListObjectsQuery::default()).await;

    let plan = etag(profile, key, PLAN_NAME, ContentType::TextPlain, PLAN.to_vec()).await;
    let page = etag(profile, key, PHOTO_NAME, ContentType::ImageJpeg, photo()).await;
    let reel = etag(profile, key, FILM_NAME, ContentType::VideoMp4, film()).await;
    assert_eq!(plan, receipts[0].etag, "an inline write should store the worked-out etag");
    assert_eq!(page, receipts[1].etag, "a coded write should store the worked-out etag");
    assert_eq!(reel, find(&root.private_objects, FILM_NAME).etag, "a file write should too");

    let mut changed = photo();
    changed[0] ^= 0xFF;
    let other = etag(profile, key, PHOTO_NAME, ContentType::ImageJpeg, changed).await;
    assert_ne!(other, receipts[1].etag, "changed bytes should give another etag");
}

/// A head by plain name gives the plain size, and the plain name itself heads nothing
async fn assert_head(owner: &Client, key: &ReadKey, receipt: &ObjectBatchReceipt) {
    let tape = key.tape();

    let meta = owner
        .head_private_object(key, PLAN_NAME.as_bytes())
        .await
        .expect("head the plan by its plain name");
    assert_eq!(meta.size, PLAN.len() as u64, "the head should give the plain size");
    assert_eq!(meta.etag, receipt.etag);
    assert_eq!(meta.content_type, ContentType::Unknown);

    let stored = owner.head_object(&tape, PLAN_NAME).await;
    assert!(
        matches!(stored, Err(TapedriveError::NotFound)),
        "the tape holds no object under the plain name"
    );
    let public = owner.head_private_object(key, README_NAME.as_bytes()).await;
    assert!(
        matches!(public, Err(TapedriveError::NotFound)),
        "a public object is no private one"
    );
}

/// Every private track decrypts by its address alone: named ones, ones with no name, a file and a stream
async fn assert_reads(
    reader: &Client,
    key: &ReadKey,
    receipts: &[ObjectBatchReceipt],
    tracks: &Tracks,
) {
    let (meta, plan) = read_track(reader, key, &receipts[0].address).await;
    assert_eq!(plan, PLAN, "the inline named track should decrypt by its address");
    assert_eq!(meta.content_type, ContentType::TextPlain);
    let (_, page) = read_track(reader, key, &receipts[1].address).await;
    assert_eq!(page, photo(), "the coded named track should decrypt by its address");

    let (_, loose_plain) = read_track(reader, key, &tracks.loose).await;
    assert_eq!(loose_plain, loose(), "the coded track with no name should decrypt");
    let (_, scrap) = read_track(reader, key, &tracks.scrap).await;
    assert_eq!(scrap, SCRAP, "the inline track with no name should decrypt");

    let (meta, reel) = read_track(reader, key, &tracks.film).await;
    assert_eq!(reel, film(), "the file written from disk should decrypt by its address");
    assert_eq!(meta.size, StorageUnits::from_bytes(film().len() as u64));
    assert_eq!(meta.content_type, ContentType::VideoMp4);
    let (_, pages) = read_track(reader, key, &tracks.book).await;
    assert_eq!(pages, book(), "the stream should decrypt by its manifest");
}

/// A delete by plain name takes the private object and a stream's chunks, and leaves the public object
///
/// `owner` reads the tape's private tracks and pays, since a stream's manifest is read to find its chunks.
async fn assert_deletes(scenario: &SimnetScenario<'_>, owner: &Client, bucket: &TapeKey) {
    let tape = bucket.address();
    let key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let stored_book = key.encrypt_name(BOOK_NAME.as_bytes()).expect("encrypt the name");
    let marker_name = to_marker_name(hash(stored_book.as_bytes()));
    let book_keys = [hash(stored_book.as_bytes()), hash(&marker_name)];
    assert_eq!(count_tracks(owner, &tape, &book_keys).await, 2, "a manifest and a chunk");

    let public = owner
        .delete_private_object(bucket, README_NAME.as_bytes())
        .await;
    assert!(
        matches!(public, Err(TapedriveError::NotFound)),
        "a public object is no private one to delete"
    );
    owner
        .delete_private_object(bucket, PLAN_NAME.as_bytes())
        .await
        .expect("delete the plan by its plain name");
    owner
        .delete_private_object(bucket, BOOK_NAME.as_bytes())
        .await
        .expect("delete the book by its plain name");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the deletes");

    let left = list(owner, &key, ListObjectsQuery::default()).await;
    assert_eq!(names(&left.private_objects), [PHOTO_NAME, FILM_NAME]);
    assert_eq!(names(&left.objects), [README_NAME], "the public object should stay");
    assert_eq!(count_tracks(owner, &tape, &book_keys).await, 0, "the chunk goes with the stream");
    let readme = owner
        .get_object(&tape, README_NAME)
        .await
        .expect("read the public object");
    assert_eq!(readme, README);
}

/// A sync writes every private file once, skips each one the tape's listing still matches, and writes a changed one alone
///
/// The files are an inline one, a coded one of one segment and a coded one of two. A skipped pass sends no write.
async fn assert_sync(scenario: &SimnetScenario<'_>, owner: &Client, writer: &Client) {
    let site = TapeKey::generate();
    let tape = site.address();
    owner
        .reserve(&site, StorageUnits::mb(2), 4)
        .await
        .expect("reserve the site tape");
    let mut files = vec![
        local_file(PAGE_NAME, ContentType::TextHtml, PAGE.to_vec()),
        local_file(LOGO_NAME, ContentType::ImagePng, vec![0x5Au8; LOGO_BYTES]),
        local_file(REEL_NAME, ContentType::VideoMp4, vec![0x3Cu8; REEL_BYTES]),
    ];

    let first = sync(scenario, writer, &site, &files).await;
    assert_eq!(first, [PAGE_NAME, LOGO_NAME, REEL_NAME], "a first sync should write every file");

    let landed = owner.get_tape(&tape).await.expect("tape after the first sync");
    let second = sync(scenario, writer, &site, &files).await;
    assert!(second.is_empty(), "a sync of unchanged files should skip them all, wrote {second:?}");
    let unchanged = owner.get_tape(&tape).await.expect("tape after the second sync");
    assert_eq!(unchanged.tracks, landed.tracks, "a skipped sync should send no write");

    files[2].data[0] ^= 0xFF;
    let third = sync(scenario, writer, &site, &files).await;
    assert_eq!(third, [REEL_NAME], "a sync should write the changed file alone");
    let fourth = sync(scenario, writer, &site, &files).await;
    assert!(fourth.is_empty(), "the changed file should match the listing once written, wrote {fourth:?}");
}

/// Sync local files to a tape with the SDK calls the CLI's sync makes, and return the names it wrote
///
/// A file is skipped when the folder's listing holds a private object under its name, at its
/// plain size and with the etag worked out for it. The rest go out as one batch.
async fn sync(
    scenario: &SimnetScenario<'_>,
    writer: &Client,
    cassette: &TapeKey,
    files: &[LocalFile],
) -> Vec<String> {
    let key = cassette
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let profile = writer.params().await.expect("network params").profile;
    let remote = list(writer, &key, ListObjectsQuery::new(SITE_FOLDER)).await;
    assert!(!remote.is_truncated, "the folder should list in one page");

    let mut changed = Vec::new();
    for file in files {
        if !is_listed(profile, &key, &remote.private_objects, file).await {
            changed.push(batch_item(file.name, file.data.clone(), file.content_type));
        }
    }
    if changed.is_empty() {
        return Vec::new();
    }

    let receipts = writer
        .put_objects_batch(cassette, changed)
        .await
        .expect("write the changed files");
    // the next sync lists from whichever node answers first, so every node must hold the writes
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the synced files");

    let mut written = Vec::new();
    for receipt in receipts {
        written.push(receipt.name);
    }

    written
}

/// Whether the listing holds a file as it is on disk: under its name, at its plain size and with its worked-out etag
async fn is_listed(
    profile: ErasureCode,
    key: &ReadKey,
    listed: &[ListedObject],
    file: &LocalFile,
) -> bool {
    let mut remote = None;
    for object in listed {
        if object.name == file.name.as_bytes() {
            remote = Some(object);
        }
    }
    // a name the listing lacks is written with no etag worked out
    let Some(remote) = remote else {
        return false;
    };
    let local = etag(profile, key, file.name, file.content_type, file.data.clone()).await;

    remote.size.to_bytes() == file.data.len() as u64 && remote.etag == local
}

fn local_file(name: &'static str, content_type: ContentType, data: Vec<u8>) -> LocalFile {
    LocalFile {
        name,
        content_type,
        data,
    }
}

fn photo() -> Vec<u8> {
    vec![0x5Au8; 64 * 1024]
}

fn film() -> Vec<u8> {
    vec![0x3Cu8; 80 * 1024]
}

fn book() -> Vec<u8> {
    vec![0xA5u8; 96 * 1024]
}

fn loose() -> Vec<u8> {
    vec![0xC3u8; 48 * 1024]
}

fn batch_item(name: &str, data: Vec<u8>, content_type: ContentType) -> ObjectBatchItem {
    ObjectBatchItem {
        name: name.to_string(),
        data,
        content_type,
        plan: None,
    }
}

async fn list(owner: &Client, key: &ReadKey, query: ListObjectsQuery) -> PlainListPage {
    owner
        .list_objects_with_key(key, query)
        .await
        .expect("list with the read key")
}

/// Walk every page under a prefix with a row limit, and gather their rows
///
/// A truncated page holds exactly the limit, and the last one ends the walk with no cursor.
async fn list_pages(owner: &Client, key: &ReadKey, prefix: &str, limit: u32) -> PlainListPage {
    let mut gathered = PlainListPage {
        private_objects: Vec::new(),
        objects: Vec::new(),
        common_prefixes: Vec::new(),
        next_cursor: None,
        is_truncated: false,
    };
    let mut cursor = None;
    loop {
        let mut query = ListObjectsQuery::new(prefix).with_limit(limit);
        if let Some(cursor) = cursor {
            query = query.with_cursor(cursor);
        }
        let page = list(owner, key, query).await;
        let rows = page.private_objects.len() + page.objects.len();
        gathered.private_objects.extend(page.private_objects);
        gathered.objects.extend(page.objects);
        if !page.is_truncated {
            assert_eq!(page.next_cursor, None, "the last page should carry no cursor");
            return gathered;
        }

        assert_eq!(rows, limit as usize, "a truncated page should be full");
        cursor = page.next_cursor;
    }
}

/// The names of listed objects, sorted
fn names(objects: &[ListedObject]) -> Vec<String> {
    let mut names = Vec::new();
    for object in objects {
        names.push(String::from_utf8_lossy(&object.name).into_owned());
    }
    names.sort();

    names
}

fn sorted(folders: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut sorted = folders.to_vec();
    sorted.sort();

    sorted
}

fn find(objects: &[ListedObject], name: &str) -> ListedObject {
    let mut found = None;
    for object in objects {
        if object.name == name.as_bytes() {
            found = Some(object.clone());
        }
    }

    found.expect("the object should be listed")
}

/// Work out the etag a private write of these bytes would store
async fn etag(
    profile: ErasureCode,
    key: &ReadKey,
    name: &str,
    content_type: ContentType,
    data: Vec<u8>,
) -> Hash {
    private_content_etag(profile, key, name.as_bytes(), content_type, data)
        .await
        .expect("work out the etag")
}

/// Read a private track by its address alone, and return its plaintext too
async fn read_track(
    client: &Client,
    key: &ReadKey,
    track: &Address,
) -> (PlainObjectMeta, Vec<u8>) {
    let mut plain = Vec::new();
    let meta = client
        .read_private_track_into(key, track, &mut plain)
        .await
        .expect("read the private track by address");

    (meta, plain)
}

/// Count the tracks a tape lists under any of these keys
async fn count_tracks(client: &Client, tape: &Address, keys: &[Hash]) -> usize {
    let (tracks, next) = client
        .list_tracks_by_tape(tape, None, TRACK_LIMIT)
        .await
        .expect("list the tape's tracks");
    assert!(next.is_none(), "the tape should list in one page");

    let mut count = 0;
    for track in tracks {
        if keys.contains(&track.key) {
            count += 1;
        }
    }

    count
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
