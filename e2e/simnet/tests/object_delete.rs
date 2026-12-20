//! Deleting or overwriting an object past one track leaves none of its tracks on the tape
//!
//! Every case runs on its own public tape. The first three go through the
//! gateway's S3 listener, and the last three through the owner's SDK.

use std::fmt::{self, Display, Formatter};
use std::fs::write;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, RequestBuilder, StatusCode};

use rpc_litesvm::LiteSvmRpc;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_core::types::{BasisPoints, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::hash::{hash, Hash};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestGateway,
    run_simnet_test,
};
use tape_peer_http::HybridApi;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::stream::manifest::MAX_TRACK_SIZE;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::track::write::{UNNAMED_TRACK, UNTYPED_TRACK};
use tape_store::ops::{PendingWriteOps, TapeOps};
use tempfile::tempdir;

use common::sigv4::{derive_signing_key, hmac_sha256, sha256_hex};

mod common;

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const TARGET_GROUPS: u64 = 1;
/// The tapes stay reserved through every epoch the test runs into
const RESERVE_EPOCHS: u64 = 64;
const ACCESS_KEY_ID: &str = "AKIAEXAMPLES3GATEWAY";
const SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const SIGV4_REGION: &str = "us-east-1";
const SIGV4_SERVICE: &str = "s3";

const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const INGEST_TIMEOUT: Duration = Duration::from_secs(120);
/// The gateway gets this long to land a queued write and find it in its index
const DRAIN_TIMEOUT: Duration = Duration::from_secs(180);
/// A tape gets this long to reach the track count a case expects
const SETTLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Every case writes its object under this key
const OBJECT_KEY: &str = "films/reel.bin";
const COPY_KEY: &str = "films/copy.bin";
const OBJECT_TYPE: &str = "application/octet-stream";
/// Past one track, so it is stored as two chunk tracks and a manifest track
const LARGE_BYTES: usize = MAX_TRACK_SIZE + 1024 * 1024;
const LARGE_TRACKS: u64 = 3;
/// Small enough for one track
const SMALL_BYTES: usize = 64 * 1024;
const SMALL_TRACKS: u64 = 1;
/// No tape in this test lists more tracks than this
const TRACK_LIMIT: u32 = 16;

type Client = Tapedrive<LiteSvmRpc, HybridApi>;

/// A caller of one bucket on the gateway's S3 listener
struct Bucket {
    client: reqwest::Client,
    s3_base: String,
    host: String,
    tape: Address,
}

impl Bucket {
    fn new(gateway: &TestGateway, tape: Address) -> Self {
        let s3_base = gateway.s3_base_url();

        Self {
            client: reqwest::Client::new(),
            host: s3_base.trim_start_matches("http://").to_string(),
            s3_base,
            tape,
        }
    }

    /// Start a request for the object, signed with the gateway's bootstrap credential
    fn signed(&self, method: Method, body: &[u8]) -> RequestBuilder {
        let path = format!("/{}/{OBJECT_KEY}", self.tape);
        let headers = sigv4_headers(method.as_str(), &self.host, &path, body);
        let url = format!("{}{path}", self.s3_base);

        self.client.request(method, url).headers(headers).body(body.to_vec())
    }

    /// Put the object as a stock S3 tool does
    async fn put(&self, body: &[u8]) {
        let request = self.signed(Method::PUT, body).header(CONTENT_TYPE, OBJECT_TYPE);
        let response = request.send().await.expect("signed put");
        let status = response.status();
        let answer = response.text().await.unwrap_or_default();

        assert_eq!(status, StatusCode::OK, "the put of {} bytes: {answer}", body.len());
    }

    /// Delete the object as a stock S3 tool does
    async fn delete(&self) {
        let request = self.signed(Method::DELETE, b"");
        let response = request.send().await.expect("signed delete");
        let status = response.status();
        let answer = response.text().await.unwrap_or_default();

        assert_eq!(status, StatusCode::NO_CONTENT, "the delete: {answer}");
    }
}

/// What one case left on its tape
struct Outcome {
    case: &'static str,
    tracks_before: u64,
    tracks_after: u64,
    tracks_expected: u64,
    used_after: StorageUnits,
    left: String,
}

impl Outcome {
    fn is_clean(&self) -> bool {
        self.tracks_after == self.tracks_expected
    }
}

impl Display for Outcome {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let verdict = match self.is_clean() {
            true => "clean",
            false => "LEAK",
        };

        write!(
            formatter,
            "{verdict} {}: {} tracks before, {} after, {} expected, {} still used, tape holds [{}]",
            self.case,
            self.tracks_before,
            self.tracks_after,
            self.tracks_expected,
            self.used_after.human(),
            self.left,
        )
    }
}

// a delete or an overwrite of an object past one track removes its chunk tracks along with its manifest track
#[test]
fn object_delete() {
    run_simnet_test(object_delete_inner);
}

async fn object_delete_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");
    let mut gateway =
        TestGateway::new(0, harness.chain().rpc().clone()).expect("build gateway fixture");
    gateway
        .enable_s3_writes(ACCESS_KEY_ID, SECRET_ACCESS_KEY)
        .expect("enable s3 listener");

    start_network(&mut harness).await;

    let owner = harness.scenario().sdk(harness.admin());
    let delete_key = TapeKey::generate_ed25519().expect("tape key");
    let shrink_key = TapeKey::generate_ed25519().expect("tape key");
    let replace_key = TapeKey::generate_ed25519().expect("tape key");
    let sdk_key = TapeKey::generate_ed25519().expect("tape key");
    let unnamed_key = TapeKey::generate_ed25519().expect("tape key");
    let copy_key = TapeKey::generate_ed25519().expect("tape key");
    let one_object = StorageUnits::from_bytes(LARGE_BYTES as u64) + StorageUnits::mb(2);
    let two_objects = StorageUnits::from_bytes(2 * LARGE_BYTES as u64) + StorageUnits::mb(2);
    let delegate = Address::from(gateway.authority());
    for (cassette, capacity) in [
        (&delete_key, one_object),
        (&shrink_key, one_object),
        (&replace_key, two_objects),
        (&sdk_key, one_object),
        (&unnamed_key, one_object),
        (&copy_key, one_object),
    ] {
        owner
            .reserve(cassette, capacity, RESERVE_EPOCHS)
            .await
            .expect("reserve the tape");
    }
    for cassette in [&delete_key, &shrink_key, &replace_key] {
        owner
            .set_tape_delegate(cassette, delegate)
            .await
            .expect("delegate writes to the gateway");
    }

    start_gateway(&harness, &mut gateway).await;
    let delete_bucket = Bucket::new(&gateway, delete_key.address());
    let shrink_bucket = Bucket::new(&gateway, shrink_key.address());
    let replace_bucket = Bucket::new(&gateway, replace_key.address());
    for bucket in [&delete_bucket, &shrink_bucket, &replace_bucket] {
        wait_tape_known(&gateway, bucket.tape).await;
    }

    let outcomes = [
        delete_by_s3(&owner, &gateway, &delete_bucket).await,
        shrink_by_s3(&owner, &gateway, &shrink_bucket).await,
        replace_by_s3(&owner, &gateway, &replace_bucket).await,
        delete_by_sdk(&owner, &harness, &sdk_key).await,
        delete_unnamed(&owner, &harness, &unnamed_key).await,
        delete_copy(&owner, &harness, &copy_key).await,
    ];

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");

    let mut report = Vec::new();
    let mut leaks = 0;
    for outcome in &outcomes {
        report.push(outcome.to_string());
        if !outcome.is_clean() {
            leaks += 1;
        }
    }
    let report = report.join("\n");
    assert_eq!(leaks, 0, "{leaks} of {} cases left tracks behind:\n{report}", outcomes.len());
}

/// Case a: an S3 DeleteObject of an object past one track leaves its tape empty
async fn delete_by_s3(owner: &Client, gateway: &TestGateway, bucket: &Bucket) -> Outcome {
    let tracks_before = put_large(owner, gateway, bucket, 1).await;

    bucket.delete().await;
    wait_drained(gateway, bucket.tape).await;

    let case = "a (S3 put past one track, S3 delete)";
    measure(case, owner, bucket.tape, tracks_before, 0).await
}

/// Case b: a small S3 PutObject over an object past one track leaves only the small object's track
async fn shrink_by_s3(owner: &Client, gateway: &TestGateway, bucket: &Bucket) -> Outcome {
    let tracks_before = put_large(owner, gateway, bucket, 2).await;

    bucket.put(&payload(SMALL_BYTES, 3)).await;
    wait_drained(gateway, bucket.tape).await;

    let case = "b (S3 put past one track, small S3 put to the same key)";
    measure(case, owner, bucket.tape, tracks_before, SMALL_TRACKS).await
}

/// Case c: a second S3 PutObject past one track over the first leaves only the second object's tracks
async fn replace_by_s3(owner: &Client, gateway: &TestGateway, bucket: &Bucket) -> Outcome {
    let tracks_before = put_large(owner, gateway, bucket, 4).await;

    bucket.put(&payload(LARGE_BYTES, 5)).await;
    wait_drained(gateway, bucket.tape).await;

    let case = "c (S3 put past one track, second such put to the same key)";
    measure(case, owner, bucket.tape, tracks_before, LARGE_TRACKS).await
}

/// Case d: the SDK's delete of an object past one track that the SDK wrote leaves its tape empty
async fn delete_by_sdk(owner: &Client, harness: &SimnetHarness, cassette: &TapeKey) -> Outcome {
    let tape = cassette.address();
    let object = owner
        .put_object(cassette, OBJECT_KEY, &payload(LARGE_BYTES, 6), Some(OBJECT_TYPE))
        .await
        .expect("put the object through the SDK");
    let tracks_before = wait_track_count(owner, tape, LARGE_TRACKS).await;
    assert_eq!(tracks_before, LARGE_TRACKS, "the SDK's object should take three tracks");

    // The delete asks the nodes for the object's track and its proof, so they must hold the write first.
    harness
        .wait_ingest_current(INGEST_TIMEOUT)
        .await
        .expect("nodes ingested the object");
    assert_file_leaves(owner, tape, object, KeyKind::Name, hash(OBJECT_KEY.as_bytes())).await;
    owner
        .delete_object(cassette, OBJECT_KEY)
        .await
        .expect("delete the object through the SDK");

    let case = "d (SDK put_object past one track, SDK delete_object)";
    measure(case, owner, tape, tracks_before, 0).await
}

/// Case e: the SDK's delete of a file past one track with no name, by its address, leaves its tape empty
async fn delete_unnamed(owner: &Client, harness: &SimnetHarness, cassette: &TapeKey) -> Outcome {
    let tape = cassette.address();
    let folder = tempdir().expect("scratch folder");
    let path = folder.path().join("reel.bin");
    let body = payload(LARGE_BYTES, 7);
    write(&path, &body).expect("write the file to disk");
    let file = owner
        .put_file(cassette, UNNAMED_TRACK, UNTYPED_TRACK, &path)
        .await
        .expect("put the file with no name through the SDK");
    let tracks_before = wait_track_count(owner, tape, LARGE_TRACKS).await;
    assert_eq!(tracks_before, LARGE_TRACKS, "the SDK's file should take three tracks");

    harness
        .wait_ingest_current(INGEST_TIMEOUT)
        .await
        .expect("nodes ingested the file");
    // a public file with no name is known by the hash of its payload
    assert_file_leaves(owner, tape, file, KeyKind::Value, hash(&body)).await;
    let read = owner.read_bytes(&file).await.expect("read the file by its address");
    assert!(read == body, "the file with no name should read back whole by its address");
    owner
        .delete_object_as(cassette, file)
        .await
        .expect("delete the file by its address");

    let case = "e (SDK put_file past one track with no name, SDK delete_object_as)";
    measure(case, owner, tape, tracks_before, 0).await
}

/// Case f: deleting a small object whose bytes copy another object's manifest leaves that object whole
async fn delete_copy(owner: &Client, harness: &SimnetHarness, cassette: &TapeKey) -> Outcome {
    let tape = cassette.address();
    let body = payload(LARGE_BYTES, 8);
    let object = owner
        .put_object(cassette, OBJECT_KEY, &body, Some(OBJECT_TYPE))
        .await
        .expect("put the object through the SDK");
    harness
        .wait_ingest_current(INGEST_TIMEOUT)
        .await
        .expect("nodes ingested the object");
    let manifest = owner.read(&object).await.expect("read the object's manifest track");
    owner
        .put_object(cassette, COPY_KEY, &manifest, Some(OBJECT_TYPE))
        .await
        .expect("put the manifest's bytes under another name");
    let tracks_before = wait_track_count(owner, tape, LARGE_TRACKS + 1).await;
    assert_eq!(tracks_before, LARGE_TRACKS + 1, "the object and the copy should take four tracks");

    harness
        .wait_ingest_current(INGEST_TIMEOUT)
        .await
        .expect("nodes ingested the copy");
    owner
        .delete_object(cassette, COPY_KEY)
        .await
        .expect("delete the copy through the SDK");

    let case = "f (SDK delete_object of a copy of another object's manifest)";
    let outcome = measure(case, owner, tape, tracks_before, LARGE_TRACKS).await;
    let kept = owner.get_object(&tape, OBJECT_KEY).await.expect("read the object");
    assert_eq!(hash(&kept), hash(&body), "the object should read back whole after the copy is deleted");

    outcome
}

/// Check the leaves of a file past one track that has its tape to itself
///
/// The file track holds the `key_kind` and the `key_hash` its write gives. The
/// two chunk tracks hold `Chunk` and the file track's `key_hash`.
async fn assert_file_leaves(
    owner: &Client,
    tape: Address,
    file: Address,
    key_kind: KeyKind,
    key_hash: Hash,
) {
    let file_track = owner.get_track(&file).await.expect("read the file track");
    assert_eq!(file_track.key_kind_enum(), Some(key_kind), "the file track's key_kind");
    assert_eq!(file_track.key_hash, key_hash, "the file track's key_hash");

    let (tracks, _) = owner
        .list_tracks_by_tape(&tape, None, TRACK_LIMIT)
        .await
        .expect("list the tape's tracks");
    let mut chunks = 0;
    for track in tracks {
        if track.track_number == file_track.track_number {
            continue;
        }
        let number = track.track_number;
        assert_eq!(track.key_kind_enum(), Some(KeyKind::Chunk), "track {number} should be a chunk track");
        assert_eq!(track.key_hash, key_hash, "chunk track {number} should carry its file track's key_hash");
        chunks += 1;
    }
    assert_eq!(chunks, LARGE_TRACKS - 1, "the file should have two chunk tracks");
}

/// Put an object past one track through S3 and return its tape's track count once the write queue has drained
async fn put_large(owner: &Client, gateway: &TestGateway, bucket: &Bucket, seed: u64) -> u64 {
    bucket.put(&payload(LARGE_BYTES, seed)).await;
    wait_drained(gateway, bucket.tape).await;

    let tracks = wait_track_count(owner, bucket.tape, LARGE_TRACKS).await;
    assert_eq!(tracks, LARGE_TRACKS, "an object past one track should take three tracks");

    tracks
}

/// Record what a tape holds once it has had time to reach the expected track count
async fn measure(
    case: &'static str,
    owner: &Client,
    tape: Address,
    tracks_before: u64,
    tracks_expected: u64,
) -> Outcome {
    let tracks_after = wait_track_count(owner, tape, tracks_expected).await;
    let account = owner.get_tape(&tape).await.expect("read the tape account");
    let outcome = Outcome {
        case,
        tracks_before,
        tracks_after,
        tracks_expected,
        used_after: account.used,
        left: list_tracks(owner, tape, tracks_after).await,
    };
    eprintln!("object_delete: {outcome}");

    outcome
}

/// Poll the tape account until it holds `expected` tracks or the wait runs out, and return the last count
async fn wait_track_count(owner: &Client, tape: Address, expected: u64) -> u64 {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        let account = owner.get_tape(&tape).await.expect("read the tape account");
        let tracks = account.tracks.num_tracks();
        if tracks == expected || Instant::now() >= deadline {
            return tracks;
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Describe the tracks the nodes list on a tape
///
/// The nodes ingest a delete a moment after the chain takes it, so the
/// listing is polled until it agrees with the tape account.
async fn list_tracks(owner: &Client, tape: Address, expected: u64) -> String {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        let listed = owner.list_tracks_by_tape(&tape, None, TRACK_LIMIT).await;
        let is_late = Instant::now() >= deadline;
        match listed {
            Ok((tracks, _)) if tracks.len() as u64 == expected || is_late => {
                return describe_tracks(&tracks);
            }
            Err(error) if is_late => return format!("no listing: {error}"),
            Ok(_) | Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

/// Describe each track by its number, its `key_kind` and its size
fn describe_tracks(tracks: &[CompressedTrack]) -> String {
    let mut described = Vec::new();
    for track in tracks {
        let role = match track.key_kind_enum() {
            Some(KeyKind::Name) => "name",
            Some(KeyKind::Value) => "value",
            Some(KeyKind::Chunk) => "chunk",
            Some(KeyKind::System) => "system",
            Some(KeyKind::Share) => "share",
            None => "unknown",
        };
        let size = track.size.human();
        described.push(format!("{} {role} {size}", track.track_number));
    }

    described.join(", ")
}

/// Initialize the chain, start every node and reach the second epoch
async fn start_network(harness: &mut SimnetHarness) {
    let all: Vec<usize> = (0..NODE_COUNT).collect();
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

    let scenario = harness.scenario();
    scenario
        .wait_nodes_healthy(Duration::from_secs(30))
        .await
        .expect("nodes healthy");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active");
    scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
}

/// Register, stake and start the gateway
async fn start_gateway(harness: &SimnetHarness, gateway: &mut TestGateway) {
    let scenario = harness.scenario();
    scenario
        .register_gateway(gateway, BasisPoints(100))
        .await
        .expect("register gateway");
    scenario
        .stake_gateway(gateway, 2_000)
        .await
        .expect("stake gateway");
    // A node learns the gateway from the registration block, so its peer
    // cache cannot hold it before ingest reaches that slot.
    harness
        .wait_ingest_current(INGEST_TIMEOUT)
        .await
        .expect("nodes ingested the gateway registration");
    harness
        .wait_gateway_known(gateway, INGEST_TIMEOUT)
        .await
        .expect("nodes learned gateway peer");

    gateway.start().await.expect("start gateway");
    gateway
        .wait_healthy(GATEWAY_HEALTH_TIMEOUT)
        .await
        .expect("gateway healthy");
}

/// Wait until the gateway's store holds the tape, so its writes know the tape is public
async fn wait_tape_known(gateway: &TestGateway, tape: Address) {
    let deadline = Instant::now() + GATEWAY_HEALTH_TIMEOUT;
    loop {
        let known = gateway.context().store.get_tape(tape).expect("read the gateway's store");
        if known.is_some() {
            return;
        }

        assert!(Instant::now() < deadline, "the gateway should ingest tape {tape}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Wait until the gateway's write queue holds nothing for the tape
///
/// The queue drops an entry once its write has landed and the gateway's index shows it.
/// A queue that never empties is reported and the case goes on to its track count.
async fn wait_drained(gateway: &TestGateway, tape: Address) {
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    loop {
        let store = gateway.context().store.clone();
        let queued = store.scan_pending_writes(tape).expect("read the write queue");
        if queued.is_empty() {
            return;
        }
        if Instant::now() >= deadline {
            eprintln!("object_delete: the write queue of {tape} still holds {queued:?}");
            return;
        }

        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Bytes that differ by position and by seed, so two objects never share content
fn payload(length: usize, seed: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(length);
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for _ in 0..length {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        bytes.push(state as u8);
    }

    bytes
}

/// SigV4 headers for a request with no query, signed with the gateway's bootstrap credential
fn sigv4_headers(method: &str, host: &str, path: &str, body: &[u8]) -> HeaderMap {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs() as i64;
    let amz_date = format_amz_datetime(now);
    let date_stamp = &amz_date[..8];
    let scope = format!("{date_stamp}/{SIGV4_REGION}/{SIGV4_SERVICE}/aws4_request");
    let payload_hash = sha256_hex(body);

    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let canonical_request =
        format!("{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let key = derive_signing_key(SECRET_ACCESS_KEY, date_stamp, SIGV4_REGION, SIGV4_SERVICE);
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}/{scope}, \
         SignedHeaders={signed_headers}, Signature={signature}"
    );

    let sent = [
        ("x-amz-content-sha256", payload_hash),
        ("x-amz-date", amz_date),
        ("authorization", authorization),
    ];
    let mut headers = HeaderMap::new();
    for (name, value) in sent {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_str(&value).expect("sigv4 header"),
        );
    }

    headers
}

/// Unix seconds as the AWS `YYYYMMDDTHHMMSSZ` timestamp
fn format_amz_datetime(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (hour, minute, second) = (rem / 3_600, (rem % 3_600) / 60, rem % 60);

    // Howard Hinnant's civil_from_days
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);

    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}
