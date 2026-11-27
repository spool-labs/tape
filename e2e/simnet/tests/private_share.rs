use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Response, StatusCode};
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use solana_signer::Signer;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::share::{ShareToken, ALL_TRACKS};
use tape_core::track::types::TrackFlags;
use tape_core::types::tls::NetworkTlsPubkey;
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair as CryptoKeypair, Pubkey};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, SimnetScenario, TAPENET_GROUP_SIZE,
    TestGateway, run_simnet_test,
};
use tape_peer_http::HttpApi;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::types::PlainObjectMeta;
use tape_privacy::share::share_file::{open_share_file, DecryptedShare};
use tape_protocol::api::{
    encode_share_token, read_request_headers, with_file_name, ApiError,
};
use tape_rpc::{InstructionError, RpcError, TransactionError};
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{ListObjectsQuery, ListedObject};
use tape_sdk::read_options::ReadOptions;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::write_options::WriteOptions;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(3600);
const REQUEST_TTL: Duration = Duration::from_secs(60);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const SEPARATOR: &[u8] = b"/";
/// The reader's wallet pays the fees of its own writes from this many lamports
const WALLET_LAMPORTS: u64 = 1_000_000_000;

const FOLDER: &str = "photos/";
const NOTE_NAME: &str = "photos/note.txt";
const FILM_NAME: &str = "photos/film.bin";
const NESTED_NAME: &str = "photos/2024/a.jpg";
const LATER_NAME: &str = "photos/later.txt";
const OUTSIDE_NAME: &str = "notes/plan.txt";
/// The reader tries to write this file into the shared folder
const PLANTED_NAME: &str = "photos/planted.jpg";

const NOTE: &[u8] = b"a short note";
const LATER: &[u8] = b"a note added after the share";

type Client = Tapedrive<LiteSvmRpc, HttpApi>;

/// The tracks of the owner's writes that the test goes to by address
struct Tracks {
    film: Address,
    nested: Address,
    outside: Address,
}

/// A reader that tries to write: it signs with its reader key and encrypts with the key of its share file
struct ShareHolder {
    signer: CryptoKeypair,
    share_file: Vec<u8>,
    tape: Address,
}

impl TapeOperator for ShareHolder {
    fn keypair(&self) -> &CryptoKeypair {
        &self.signer
    }

    fn pubkey(&self) -> Pubkey {
        self.signer.pubkey()
    }

    fn address(&self) -> Address {
        self.tape
    }

    fn derive_read_key(&self) -> Result<Option<ReadKey>, PrivacyError> {
        let share = open_share_file(&self.share_file, &self.signer)?;

        Ok(Some(share.read_key))
    }
}

// a reader with a share file lists and reads the shared folder or file, from nodes and through a gateway, until the owner revokes
#[test]
fn private_share() {
    run_simnet_test(private_share_inner);
}

async fn private_share_inner() {
    tape_peer_tls::install_default_provider();

    let node_count = TAPENET_GROUP_SIZE;
    let mut harness = SimnetBuilder::new()
        .node_count(node_count)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");
    let mut gateway =
        TestGateway::new(0, harness.chain().rpc().clone()).expect("build gateway fixture");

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
        .wait_nodes_active(&all, ACTIVE_TIMEOUT)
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
    let owner_key = bucket
        .derive_read_key()
        .expect("derive the read key")
        .expect("a cassette gives a read key");
    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    let tracks = write_files(&writer, &bucket).await;
    // reads go to whichever node answers first, so every node must hold the writes
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the writes");
    start_gateway(&harness, &mut gateway, &owner, &bucket).await;

    // the reader has a key of its own and no payer
    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let reader_tls = NetworkTlsPubkey::new(identity.pubkey().to_bytes());
    let stranger = CryptoKeypair::new(&mut rand::thread_rng());

    let folder_file = owner
        .share_path(&bucket, FOLDER.as_bytes(), reader_tls, SHARE_TTL)
        .await
        .expect("share the folder");
    assert!(
        matches!(open_share_file(&folder_file, &stranger), Err(PrivacyError::Share(_))),
        "a second reader key should not open the share file"
    );
    let folder = open_share_file(&folder_file, &identity).expect("open the folder share");
    let folder_reader = reader_client(&scenario, identity.clone(), folder.token);

    assert_folder_listing(&folder_reader, &folder.read_key).await;
    assert_folder_reads(&folder_reader, &folder.read_key, &tracks).await;
    assert_writes_refused(&scenario, &owner, &identity, &folder_file).await;

    // the folder share was made before this file was written
    writer
        .put_object(&bucket, LATER_NAME, LATER, Some("text/plain"))
        .await
        .expect("write a file after the share");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the later write");
    let (_, later) = read_private(&folder_reader, &folder.read_key, LATER_NAME)
        .await
        .expect("read the file added after the share");
    assert_eq!(later, LATER, "the folder share should open a file added later");

    assert_outside_closed(&folder_reader, &folder.read_key, &owner_key, &tracks).await;

    let film_file = owner
        .share_path(&bucket, FILM_NAME.as_bytes(), reader_tls, SHARE_TTL)
        .await
        .expect("share the film");
    let film = open_share_file(&film_file, &identity).expect("open the file share");
    let film_reader = reader_client(&scenario, identity.clone(), film.token);
    assert_file_share(&film_reader, &film.read_key, &folder.read_key, &tracks).await;

    assert_gateway_read(&gateway, &folder, &identity, &folder_reader, &owner_key, &tracks).await;

    owner
        .revoke_shared_tokens(&bucket)
        .await
        .expect("revoke every shared token");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the revoke");
    assert!(
        is_refused(&read_private(&folder_reader, &folder.read_key, NOTE_NAME).await),
        "nodes should refuse the old folder share"
    );
    assert!(
        is_refused(&read_private(&film_reader, &film.read_key, FILM_NAME).await),
        "nodes should refuse the old file share"
    );

    // no key changes on a revoke, so a share made after it reads the same files
    let fresh_file = owner
        .share_path(&bucket, FOLDER.as_bytes(), reader_tls, SHARE_TTL)
        .await
        .expect("share the folder again");
    let fresh = open_share_file(&fresh_file, &identity).expect("open the new folder share");
    let fresh_reader = reader_client(&scenario, identity, fresh.token);
    let (_, note) = read_private(&fresh_reader, &fresh.read_key, NOTE_NAME)
        .await
        .expect("read with the new share");
    assert_eq!(note, NOTE, "a share made after the revoke should open the folder");

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");
}

/// Write a small file, a stream and a file in a subfolder under the folder, and one file outside it
async fn write_files(writer: &Client, bucket: &TapeKey) -> Tracks {
    writer
        .put_object(bucket, NOTE_NAME, NOTE, Some("text/plain"))
        .await
        .expect("write the note");
    let film = writer
        .write_named_bytes(bucket, FILM_NAME, ContentType::VideoMp4, &film())
        .await
        .expect("write the film as a stream");
    let nested = writer
        .put_object(bucket, NESTED_NAME, &photo(), Some("image/jpeg"))
        .await
        .expect("write the file in the subfolder");
    let outside = writer
        .put_object(bucket, OUTSIDE_NAME, &plan(), Some("text/plain"))
        .await
        .expect("write the file outside the folder");

    Tracks {
        film: film.manifest,
        nested,
        outside,
    }
}

/// Give the gateway a token for its own fetches from nodes, then register and start it
async fn start_gateway(
    harness: &SimnetHarness,
    gateway: &mut TestGateway,
    owner: &Client,
    bucket: &TapeKey,
) {
    let token = owner
        .share(bucket, ALL_TRACKS, gateway.tls_pubkey(), SHARE_TTL)
        .await
        .expect("share with the gateway");
    gateway.set_share_tokens(vec![encode_share_token(&token)]);

    let scenario = harness.scenario();
    scenario
        .register_gateway(gateway, BasisPoints(100))
        .await
        .expect("register gateway");
    scenario
        .stake_gateway(gateway, 2_000)
        .await
        .expect("stake gateway");
    // a node learns the gateway from the registration block
    harness
        .wait_ingest_current(ACTIVE_TIMEOUT)
        .await
        .expect("nodes ingested the gateway registration");
    harness
        .wait_gateway_known(gateway, ACTIVE_TIMEOUT)
        .await
        .expect("nodes learned gateway peer");

    gateway.start().await.expect("start gateway");
    gateway
        .wait_healthy(GATEWAY_HEALTH_TIMEOUT)
        .await
        .expect("gateway healthy");
}

/// The folder lists under plain names and plain sizes, with its subfolder, and a folder outside it is refused
async fn assert_folder_listing(reader: &Client, key: &ReadKey) {
    let flat = reader
        .list_objects_with_key(key, ListObjectsQuery::new(FOLDER))
        .await
        .expect("list the shared folder");
    assert_eq!(names(&flat.private_objects), [NESTED_NAME, FILM_NAME, NOTE_NAME]);
    assert!(flat.objects.is_empty(), "the folder holds private files only");
    let sizes = [photo().len(), film().len(), NOTE.len()];
    for (name, size) in [NESTED_NAME, FILM_NAME, NOTE_NAME].into_iter().zip(sizes) {
        let listed = find(&flat.private_objects, name);
        let plain = StorageUnits::from_bytes(size as u64);
        assert_eq!(listed.size, plain, "{name} should list at its plain size");
    }

    let by_folder = ListObjectsQuery::new(FOLDER).with_delimiter(SEPARATOR);
    let grouped = reader
        .list_objects_with_key(key, by_folder)
        .await
        .expect("list the shared folder by subfolder");
    assert_eq!(grouped.common_prefixes, [b"photos/2024/".to_vec()]);
    assert_eq!(names(&grouped.private_objects), [FILM_NAME, NOTE_NAME]);

    let outside = reader
        .list_objects_with_key(key, ListObjectsQuery::new("notes/"))
        .await;
    assert!(
        matches!(outside, Err(TapedriveError::Privacy(PrivacyError::OutsidePath))),
        "the folder's key should list no folder outside it"
    );
}

/// Every file under the folder opens by its plain name, and by its address alone
async fn assert_folder_reads(reader: &Client, key: &ReadKey, tracks: &Tracks) {
    let (plain_meta, note) = read_private(reader, key, NOTE_NAME).await.expect("read the note");
    assert_eq!(note, NOTE, "the folder share should open a small file");
    assert_eq!(plain_meta.content_type, ContentType::TextPlain);
    let (plain_meta, reel) = read_private(reader, key, FILM_NAME).await.expect("read the film");
    assert_eq!(reel, film(), "the folder share should open a stream, manifest and chunk");
    assert_eq!(plain_meta.size, StorageUnits::from_bytes(film().len() as u64));
    let (_, page) = read_private(reader, key, NESTED_NAME).await.expect("read the nested file");
    assert_eq!(page, photo(), "the folder share should open a file in a subfolder");

    let meta = reader
        .head_private_object(key, NOTE_NAME.as_bytes())
        .await
        .expect("head the note by its plain name");
    assert_eq!(meta.size, NOTE.len() as u64, "the head should give the plain size");

    // a folder token fetches nothing until a name is presented, so the name comes from the listing first
    let page = read_track(reader, key, &tracks.nested).await;
    assert_eq!(page, photo(), "a coded track under the folder should open by its address");
    let reel = read_track(reader, key, &tracks.film).await;
    assert_eq!(reel, film(), "a stream under the folder should open by its manifest");
}

/// A reader's key signs for nothing on the tape: the program refuses its plain write and its write encrypted under the folder's key, and no track lands
///
/// The reader pays its own fees from a funded wallet, so the tape's signer check is all that refuses it.
async fn assert_writes_refused(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    identity: &Arc<CryptoKeypair>,
    share_file: &[u8],
) {
    let folder = open_share_file(share_file, identity).expect("open the folder share");
    let tape = folder.read_key.tape();
    let holder = ShareHolder {
        signer: copy_keypair(identity),
        share_file: share_file.to_vec(),
        tape,
    };
    let before = owner.get_tape(&tape).await.expect("tape before the writes");

    let plain_writer = paying_reader(scenario, identity, folder.token, TrackFlags::NONE);
    let plain = plain_writer
        .write_named_track_as(&holder, PLANTED_NAME, ContentType::TextPlain, NOTE, None)
        .await;
    assert!(is_signer_refused(&plain), "the program should refuse a reader's plain write: {plain:?}");

    // the folder's key encrypts a file under the folder, and the reader's signature still lands nothing
    let private_writer = paying_reader(scenario, identity, folder.token, TrackFlags::PRIVATE);
    let private = private_writer
        .write_named_track_as(&holder, PLANTED_NAME, ContentType::ImageJpeg, &photo(), None)
        .await;
    assert!(is_signer_refused(&private), "the program should refuse a reader's private write: {private:?}");

    let after = owner.get_tape(&tape).await.expect("tape after the writes");
    assert_eq!(after.tracks, before.tracks, "a refused write should land no track");
    assert_eq!(after.used, before.used, "a refused write should use no space");
}

/// The file outside the folder stays closed: its name doesn't decrypt, and nodes refuse its bytes
async fn assert_outside_closed(reader: &Client, key: &ReadKey, owner_key: &ReadKey, tracks: &Tracks) {
    let stored_outside = stored_name(owner_key, OUTSIDE_NAME);
    let stored_note = stored_name(owner_key, NOTE_NAME);

    assert!(matches!(
        key.decrypt_name(stored_outside.as_bytes()),
        Err(PrivacyError::OutsidePath)
    ));
    assert!(matches!(
        key.encrypt_name(OUTSIDE_NAME.as_bytes()),
        Err(PrivacyError::OutsidePath)
    ));
    let by_name = read_private(reader, key, OUTSIDE_NAME).await;
    assert!(
        matches!(by_name, Err(TapedriveError::Privacy(PrivacyError::OutsidePath))),
        "the folder's key should decrypt no name outside it"
    );

    // the token is refused under no name, under the file's own name and under a name in the folder
    let tape = key.tape();
    assert!(is_refused(&reader.read(&tracks.outside).await));
    assert!(is_refused(&reader.get_object(&tape, &stored_outside).await));
    assert!(is_refused(&read_stored(reader, &tracks.outside, &stored_outside).await));
    assert!(is_refused(&read_stored(reader, &tracks.outside, &stored_note).await));
}

/// A file share opens its file, a stream here, and no other file of the folder
async fn assert_file_share(reader: &Client, key: &ReadKey, folder_key: &ReadKey, tracks: &Tracks) {
    assert_eq!(key.path(), FILM_NAME.as_bytes());
    let (_, reel) = read_private(reader, key, FILM_NAME).await.expect("read the film");
    assert_eq!(reel, film(), "the file share should open its stream, manifest and chunk");
    let reel = read_track(reader, key, &tracks.film).await;
    assert_eq!(reel, film(), "the file share should open its stream by the manifest");

    assert!(matches!(
        key.encrypt_name(NOTE_NAME.as_bytes()),
        Err(PrivacyError::OutsidePath)
    ));
    // with the folder's key in hand, the file's token still fetches no other file
    assert!(is_refused(&read_private(reader, folder_key, NOTE_NAME).await));
    assert!(is_refused(&read_private(reader, folder_key, NESTED_NAME).await));
}

/// A reader signs a gateway read with the folder's token: a file in the folder comes back, and one outside is refused
///
/// The gateway holds no encryption key, so it serves the stored bytes the nodes hold.
async fn assert_gateway_read(
    gateway: &TestGateway,
    folder: &DecryptedShare,
    identity: &CryptoKeypair,
    reader: &Client,
    owner_key: &ReadKey,
    tracks: &Tracks,
) {
    let tape = folder.read_key.tape();
    let stored_nested = stored_name(&folder.read_key, NESTED_NAME);
    let stored_outside = stored_name(owner_key, OUTSIDE_NAME);
    let nested_path = format!("/bucket/{tape}/{stored_nested}");
    let outside_path = format!("/bucket/{tape}/{stored_outside}");

    let opened = wait_signed_get(gateway, &nested_path, &folder.token, identity).await;
    assert_eq!(
        opened.status(),
        StatusCode::OK,
        "a signed read with the folder's token should open a file in the folder"
    );
    let served = opened.bytes().await.expect("body");
    let stored = read_stored(reader, &tracks.nested, &stored_nested)
        .await
        .expect("read the stored bytes from nodes");
    assert_eq!(served.as_ref(), stored.as_slice(), "the gateway should serve the stored bytes");

    let unsigned = reqwest::get(format!("{}{nested_path}", gateway.base_url()))
        .await
        .expect("unsigned read");
    assert_eq!(
        unsigned.status(),
        StatusCode::FORBIDDEN,
        "an unsigned read of a file in the folder should be refused"
    );
    let outside = wait_signed_get(gateway, &outside_path, &folder.token, identity).await;
    assert_eq!(
        outside.status(),
        StatusCode::FORBIDDEN,
        "the folder's token should open no file outside the folder"
    );
}

/// Sign a read of one gateway path as the token's reader, and poll until the gateway has ingested the object
async fn wait_signed_get(
    gateway: &TestGateway,
    path: &str,
    token: &ShareToken,
    reader: &CryptoKeypair,
) -> Response {
    let url = format!("{}{path}", gateway.base_url());
    let client = reqwest::Client::new();
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        let mut headers = HeaderMap::new();
        for (name, value) in read_request_headers(token, reader, "GET", path, REQUEST_TTL) {
            let value = HeaderValue::from_str(&value).expect("header value");
            headers.insert(HeaderName::from_static(name), value);
        }
        let response = client
            .get(&url)
            .headers(headers)
            .send()
            .await
            .expect("signed read");
        if response.status() != StatusCode::NOT_FOUND || Instant::now() >= deadline {
            return response;
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn film() -> Vec<u8> {
    vec![0x5Au8; 64 * 1024]
}

fn photo() -> Vec<u8> {
    vec![0x3Cu8; 32 * 1024]
}

fn plan() -> Vec<u8> {
    vec![0xA5u8; 32 * 1024]
}

/// Build a read client the way a reader does: it presents its own key and the share's token
fn reader_client(
    scenario: &SimnetScenario<'_>,
    identity: Arc<CryptoKeypair>,
    token: ShareToken,
) -> Client {
    scenario
        .reader_sdk(identity)
        .expect("reader sdk")
        .with_read_options(ReadOptions {
            share_token: Some(token),
            ..ReadOptions::default()
        })
}

/// Build the reader's client with a funded wallet of its own, for writes that carry `flags`
fn paying_reader(
    scenario: &SimnetScenario<'_>,
    identity: &Arc<CryptoKeypair>,
    token: ShareToken,
    flags: u64,
) -> Client {
    let wallet = Keypair::new();
    scenario
        .harness
        .chain()
        .airdrop(&wallet.pubkey(), WALLET_LAMPORTS)
        .expect("fund the reader's wallet");
    let payer = CryptoKeypair::from_solana_keypair(&wallet).expect("wallet keypair");

    reader_client(scenario, identity.clone(), token)
        .with_payer(payer)
        .with_write_options(WriteOptions {
            flags,
            ..WriteOptions::default()
        })
}

fn copy_keypair(keypair: &CryptoKeypair) -> CryptoKeypair {
    CryptoKeypair::from_keypair_bytes(keypair.to_keypair_bytes()).expect("copy the keypair")
}

/// The name a plain name is stored under, by a key that covers it
fn stored_name(key: &ReadKey, name: &str) -> String {
    key.encrypt_name(name.as_bytes()).expect("encrypt the name")
}

/// Read a private object by its plain name, and return its plaintext too
async fn read_private(
    client: &Client,
    key: &ReadKey,
    name: &str,
) -> Result<(PlainObjectMeta, Vec<u8>), TapedriveError> {
    let mut plain = Vec::new();
    let meta = client
        .get_private_object_into(key, name.as_bytes(), &mut plain)
        .await?;

    Ok((meta, plain))
}

/// Read a private track by its address alone, and return its plaintext
async fn read_track(client: &Client, key: &ReadKey, track: &Address) -> Vec<u8> {
    let mut plain = Vec::new();
    client
        .read_private_track_into(key, track, &mut plain)
        .await
        .expect("read the private track by address");

    plain
}

/// Read one track's stored bytes by address while presenting a stored file name
async fn read_stored(
    client: &Client,
    track: &Address,
    stored_file: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let presented = Some(stored_file.as_bytes().to_vec());

    with_file_name(presented, client.read(track)).await
}

/// Whether a read failed because the nodes refused the reader's token
fn is_refused<Value>(read: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Peer(ApiError::ServerError { status, .. })) = read else {
        return false;
    };

    *status == StatusCode::FORBIDDEN.as_u16()
}

/// Whether a write failed because the program refused its signer for the tape
fn is_signer_refused<Value>(write: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Rpc(RpcError::Transaction { err: Some(error), .. })) = write else {
        return false;
    };

    matches!(
        error,
        TransactionError::InstructionError(_, InstructionError::InvalidAccountData)
    )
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

fn find(objects: &[ListedObject], name: &str) -> ListedObject {
    let mut found = None;
    for object in objects {
        if object.name == name.as_bytes() {
            found = Some(object.clone());
        }
    }

    found.expect("the object should be listed")
}
