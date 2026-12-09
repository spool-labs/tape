use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::{
    CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, HeaderMap, HeaderName,
    HeaderValue, IF_MATCH, IF_NONE_MATCH, RANGE,
};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use tempfile::tempdir;

use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::state::Tape;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::tape::TapeFlags;
use tape_core::track::types::{KeyKind, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::hash;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetScenario, TAPENET_GROUP_SIZE, TestGateway,
    run_simnet_test,
};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::header::MARKER;
use tape_privacy::segment::types::DEFAULT_SEGMENT_BYTES;
use tape_protocol::api::ApiError;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::helpers::save_encryption_key;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::ListObjectsQuery;
use tape_sdk::stream::manifest::MAX_TRACK_SIZE;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::config::WriteOptions;
use tape_store::ops::{PendingWriteOps, TapeOps};

use common::privacy::is_encrypted_object;
use common::sigv4::{derive_signing_key, hmac_sha256, sha256_hex};

mod common;

const TARGET_GROUPS: u64 = 1;
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
const SHARE_TTL: Duration = Duration::from_secs(3600);
/// The tapes stay reserved through every epoch the test runs into
const RESERVE_EPOCHS: u64 = 32;
/// An S3 upload sends this header as `true` to mark its object private
const PRIVATE_HEADER: &str = "x-amz-meta-tape-private";
/// A PUT with this header asks for a copy of another object
const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";
const ACCESS_KEY_ID: &str = "AKIAEXAMPLES3GATEWAY";
const SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const SIGV4_REGION: &str = "us-east-1";
const SIGV4_SERVICE: &str = "s3";

/// An upload past this size once encrypted streams onto the tape during the request, and a smaller one waits in the write queue
const BUFFER_LIMIT_BYTES: usize = 4 * 1024 * 1024;
/// A private object is encrypted in segments of this many plain bytes
const SEGMENT_BYTES: usize = DEFAULT_SEGMENT_BYTES.0 as usize;
/// The tape lists this many tracks at most
const TRACK_LIMIT: u32 = 64;

/// A text note, queued and written as one small track
const NOTE_KEY: &str = "notes/todo.txt";
const NOTE: &[u8] = b"the gateway encrypts this note at the door, and nobody else reads it\n";
/// Twelve segments held whole, queued and written as one coded track
const LEDGER_KEY: &str = "ledger/2026.pdf";
const LEDGER_BYTES: usize = 3 * 1024 * 1024 + 17;
/// Encrypted as its body streams in. Past one track, so it is a manifest and two chunk tracks
const REEL_KEY: &str = "films/reel.mp4";
const REEL_BYTES: usize = MAX_TRACK_SIZE + 1024 * 1024 + 300 * 1024;
/// A multipart upload small enough for the write queue
const SMALL_PARTS_KEY: &str = "parts/small.jpg";
const SMALL_PARTS_BYTES: usize = 300 * 1024;
/// A multipart upload of three parts, encrypted from its staged parts. Past one track too
const LARGE_PARTS_KEY: &str = "parts/large.jpg";
const PART_BYTES: usize = 30 * 1024 * 1024;
const LAST_PART_BYTES: usize = 5 * 1024 * 1024 + 200 * 1024 + 3;
const LARGE_PARTS_BYTES: usize = 2 * PART_BYTES + LAST_PART_BYTES;
/// Objects past one track have this many chunk tracks
const LARGE_CHUNKS: usize = 2;
/// The owner shares this folder of the private tape with a reader
const SHARED_FOLDER: &str = "parts/";
/// Written by the owner's SDK with the cassette, and read through the gateway
const LETTER_KEY: &str = "sdk/letter.md";
const LETTER_BYTES: usize = 48 * 1024;

/// The objects of the ordinary tape: three marked private, two public
const ALPHA_KEY: &str = "alpha.txt";
const BETA_KEY: &str = "beta.txt";
const PLAN_KEY: &str = "docs/plan.txt";
const README_KEY: &str = "docs/readme.txt";
const ZETA_KEY: &str = "zeta.bin";
const SHELF_BYTES: usize = 2_000;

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

    fn object_path(&self, key: &str) -> String {
        format!("/{}/{key}", self.tape)
    }

    fn url(&self, path: &str, query: &str) -> String {
        match query.is_empty() {
            true => format!("{}{path}", self.s3_base),
            false => format!("{}{path}?{query}", self.s3_base),
        }
    }

    /// Start a request signed with the gateway's bootstrap credential, which passes the private-read check
    fn signed(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: &[u8],
        mark: Option<&str>,
    ) -> RequestBuilder {
        let query = canonical_query(query);
        let headers = sigv4_headers(method.as_str(), &self.host, path, &query, body, mark);

        self.client
            .request(method, self.url(path, &query))
            .headers(headers)
            .body(body.to_vec())
    }

    /// Start a request with no credential, which fails the private-read check
    fn unsigned(&self, method: Method, path: &str, query: &[(&str, &str)]) -> RequestBuilder {
        let query = canonical_query(query);

        self.client.request(method, self.url(path, &query))
    }

    /// Put an object as a stock S3 tool does, and return its ETag
    async fn put(&self, key: &str, body: &[u8], content_type: &str, mark: Option<&str>) -> String {
        let path = self.object_path(key);
        let response = self
            .signed(Method::PUT, &path, &[], body, mark)
            .header(CONTENT_TYPE, content_type)
            .send()
            .await
            .expect("signed put");
        assert_eq!(response.status(), StatusCode::OK, "the put of {key} should land");

        header_text(&response, ETAG)
    }

    /// Put an object as a multipart upload, with the private header on the create alone, and return its ETag
    async fn put_multipart(
        &self,
        key: &str,
        parts: &[&[u8]],
        content_type: &str,
        mark: Option<&str>,
    ) -> String {
        let path = self.object_path(key);
        let created = self
            .signed(Method::POST, &path, &[("uploads", "")], b"", mark)
            .header(CONTENT_TYPE, content_type)
            .send()
            .await
            .expect("create multipart upload");
        assert_eq!(created.status(), StatusCode::OK, "the upload of {key} should open");
        let created = created.text().await.expect("create body");
        let upload_id = xml_tags(&created, "UploadId").remove(0);

        let mut listed = String::new();
        for (index, part) in parts.iter().enumerate() {
            let number = (index + 1).to_string();
            let query = [("partNumber", number.as_str()), ("uploadId", upload_id.as_str())];
            let staged = self
                .signed(Method::PUT, &path, &query, part, None)
                .send()
                .await
                .expect("upload part");
            assert_eq!(staged.status(), StatusCode::OK, "part {number} of {key} should stage");
            let etag = header_text(&staged, ETAG);
            listed.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>"
            ));
        }

        let parts = format!("<CompleteMultipartUpload>{listed}</CompleteMultipartUpload>");
        let query = [("uploadId", upload_id.as_str())];
        let completed = self
            .signed(Method::POST, &path, &query, parts.as_bytes(), None)
            .send()
            .await
            .expect("complete multipart upload");
        assert_eq!(completed.status(), StatusCode::OK, "the upload of {key} should complete");
        let completed = completed.text().await.expect("complete body");
        assert!(!completed.contains("<Error>"), "the upload of {key} failed: {completed}");

        xml_tags(&completed, "ETag").remove(0).replace("&quot;", "\"")
    }

    /// A signed GET of an object by its plain key, with an optional `Range`
    async fn get(&self, key: &str, range: Option<&str>) -> Response {
        let path = self.object_path(key);
        let mut request = self.signed(Method::GET, &path, &[], b"", None);
        if let Some(range) = range {
            request = request.header(RANGE, range);
        }

        request.send().await.expect("signed get")
    }

    /// The answer to a signed GET that carries one conditional header
    async fn get_if(&self, key: &str, condition: HeaderName, etag: &str) -> StatusCode {
        let path = self.object_path(key);
        let request = self
            .signed(Method::GET, &path, &[], b"", None)
            .header(condition, etag);

        request.send().await.expect("conditional get").status()
    }

    /// A signed HEAD of an object by its plain key
    async fn head(&self, key: &str) -> Response {
        let path = self.object_path(key);
        let request = self.signed(Method::HEAD, &path, &[], b"", None);

        request.send().await.expect("signed head")
    }

    /// An unsigned GET of an object
    async fn get_unsigned(&self, key: &str) -> Response {
        let path = self.object_path(key);
        let request = self.unsigned(Method::GET, &path, &[]);

        request.send().await.expect("unsigned get")
    }

    /// Poll a signed HEAD until the gateway serves the object, which it does once it has ingested the object's tracks
    async fn wait_readable(&self, key: &str) {
        let deadline = Instant::now() + VISIBILITY_TIMEOUT;
        loop {
            let status = self.head(key).await.status();
            if status == StatusCode::OK {
                return;
            }

            assert!(Instant::now() < deadline, "the gateway should serve {key}, got {status}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// A signed ListObjectsV2 page
    async fn list(&self, query: &[(&str, &str)]) -> String {
        let path = format!("/{}", self.tape);
        let mut pairs = vec![("list-type", "2")];
        pairs.extend_from_slice(query);
        let response = self
            .signed(Method::GET, &path, &pairs, b"", None)
            .send()
            .await
            .expect("signed list");
        assert_eq!(response.status(), StatusCode::OK, "a signed list should open");

        response.text().await.expect("list body")
    }

    /// A signed ListObjects V1 page
    async fn list_v1(&self, query: &[(&str, &str)]) -> String {
        let path = format!("/{}", self.tape);
        let response = self
            .signed(Method::GET, &path, query, b"", None)
            .send()
            .await
            .expect("signed v1 list");
        assert_eq!(response.status(), StatusCode::OK, "a signed v1 list should open");

        response.text().await.expect("list body")
    }

    /// An unsigned ListObjectsV2 of the whole bucket
    async fn list_unsigned(&self) -> Response {
        let path = format!("/{}", self.tape);
        let request = self.unsigned(Method::GET, &path, &[("list-type", "2")]);

        request.send().await.expect("unsigned list")
    }

    /// A signed DeleteObject by plain key
    async fn delete(&self, key: &str) -> StatusCode {
        let path = self.object_path(key);
        let request = self.signed(Method::DELETE, &path, &[], b"", None);

        request.send().await.expect("signed delete").status()
    }

    /// A signed copy request onto a key
    async fn copy(&self, key: &str, source: &str) -> StatusCode {
        let path = self.object_path(key);
        let request = self
            .signed(Method::PUT, &path, &[], b"", None)
            .header(COPY_SOURCE_HEADER, source);

        request.send().await.expect("signed copy").status()
    }

    /// A signed GET returns the plain bytes with the plain size, the uploaded content type, the stored ETag and no caching, and a HEAD agrees
    async fn assert_decrypted(&self, key: &str, plain: &[u8], content_type: &str, etag: &str) {
        let length = plain.len().to_string();

        let got = self.get(key, None).await;
        assert_eq!(got.status(), StatusCode::OK, "a signed get should decrypt {key}");
        assert_eq!(header_text(&got, CONTENT_LENGTH), length, "{key} content length");
        assert_eq!(header_text(&got, CONTENT_TYPE), content_type, "{key} content type");
        assert_eq!(header_text(&got, CACHE_CONTROL), "private, no-store", "{key} caching");
        assert_eq!(header_text(&got, ETAG), etag, "{key} etag");
        let body = got.bytes().await.expect("body");
        assert!(body.as_ref() == plain, "{key} should read back as it was uploaded");

        let head = self.head(key).await;
        assert_eq!(head.status(), StatusCode::OK, "a signed head should decrypt {key}");
        assert_eq!(header_text(&head, CONTENT_LENGTH), length, "{key} head content length");
        assert_eq!(header_text(&head, CONTENT_TYPE), content_type, "{key} head content type");
        assert_eq!(header_text(&head, CACHE_CONTROL), "private, no-store", "{key} head caching");
        assert_eq!(header_text(&head, ETAG), etag, "{key} head etag");
    }

    /// Ranged GETs answer in plain bytes: across a segment edge, the last bytes, an open end, and a refusal past the end
    async fn assert_ranges(&self, key: &str, plain: &[u8]) {
        let total = plain.len();
        let (first, last) = (SEGMENT_BYTES - 700, SEGMENT_BYTES + 299);
        let tail = 1_000;

        let across = self.get(key, Some(&format!("bytes={first}-{last}"))).await;
        assert_eq!(across.status(), StatusCode::PARTIAL_CONTENT, "{key} across a segment edge");
        assert_eq!(header_text(&across, CONTENT_RANGE), format!("bytes {first}-{last}/{total}"));
        assert_eq!(header_text(&across, CONTENT_LENGTH), (last - first + 1).to_string());
        assert_eq!(header_text(&across, CACHE_CONTROL), "private, no-store");
        let body = across.bytes().await.expect("body");
        assert!(body.as_ref() == &plain[first..=last], "{key} bytes across a segment edge");

        let suffix = self.get(key, Some(&format!("bytes=-{tail}"))).await;
        let open_end = self.get(key, Some(&format!("bytes={}-", total - tail))).await;
        for response in [suffix, open_end] {
            let expected = format!("bytes {}-{}/{total}", total - tail, total - 1);
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT, "{key} last bytes");
            assert_eq!(header_text(&response, CONTENT_RANGE), expected);
            let body = response.bytes().await.expect("body");
            assert!(body.as_ref() == &plain[total - tail..], "{key} last bytes");
        }

        let past = self.get(key, Some(&format!("bytes={total}-"))).await;
        assert_eq!(past.status(), StatusCode::RANGE_NOT_SATISFIABLE, "{key} past the end");
        assert_eq!(header_text(&past, CONTENT_RANGE), format!("bytes */{total}"));
    }

    /// A ranged GET reads across the edge between the two chunk tracks of an object past one track
    ///
    /// The encrypted segment that ends at this plain offset is stored on both sides of the edge.
    async fn assert_track_edge(&self, key: &str, plain: &[u8]) {
        let (first, last) = (MAX_TRACK_SIZE - 5_000, MAX_TRACK_SIZE + 4_999);

        let across = self.get(key, Some(&format!("bytes={first}-{last}"))).await;

        assert_eq!(across.status(), StatusCode::PARTIAL_CONTENT, "{key} across its tracks");
        let body = across.bytes().await.expect("body");
        assert!(body.as_ref() == &plain[first..=last], "{key} bytes across its tracks");
    }
}

// a gateway that holds a tape's encryption key encrypts plain S3 uploads at the door and decrypts reads and listings by plain name for a caller that passes the private-read check
#[test]
fn private_s3_encryption() {
    run_simnet_test(private_s3_encryption_inner);
}

async fn private_s3_encryption_inner() {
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
    gateway
        .enable_s3_writes(ACCESS_KEY_ID, SECRET_ACCESS_KEY)
        .expect("enable s3 listener");
    gateway.s3_config_mut().max_buffered_bytes = BUFFER_LIMIT_BYTES;

    // The vault is reserved private, so every write to it lands private. The shelf is an ordinary tape, where an upload marks its own object.
    let vault_key = TapeKey::generate();
    let shelf_key = TapeKey::generate();
    let vault = vault_key.address();
    let shelf = shelf_key.address();
    let key_folder = tempdir().expect("key folder");
    for (file, cassette) in [("vault.key", &vault_key), ("shelf.key", &shelf_key)] {
        let path = key_folder.path().join(file);
        let encryption_key = EncryptionKey::from_cassette(cassette.keypair().secret_key())
            .expect("the cassette's encryption key");
        save_encryption_key(&encryption_key, &path).expect("save the key file");
        gateway
            .s3_config_mut()
            .encryption_keys
            .insert(cassette.address(), path);
    }

    let all: Vec<usize> = (0..node_count).collect();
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

    let owner = harness.scenario().sdk(harness.admin());
    let delegate = Address::from(gateway.authority());
    let vault_tape = owner
        .reserve_with_flags(&vault_key, StorageUnits::mb(512), RESERVE_EPOCHS, TapeFlags::PRIVATE)
        .await
        .expect("reserve the private tape");
    let shelf_tape = owner
        .reserve(&shelf_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve the ordinary tape");
    for cassette in [&vault_key, &shelf_key] {
        owner
            .set_tape_delegate(cassette, delegate)
            .await
            .expect("delegate writes to the gateway");
    }

    {
        let scenario = harness.scenario();
        scenario
            .register_gateway(&gateway, BasisPoints(100))
            .await
            .expect("register gateway");
        scenario
            .stake_gateway(&gateway, 2_000)
            .await
            .expect("stake gateway");
        // A node learns the gateway from the registration block, so its peer
        // cache cannot hold it before ingest reaches that slot.
        harness
            .wait_ingest_current(active_timeout)
            .await
            .expect("nodes ingested the gateway registration");
        harness
            .wait_gateway_known(&gateway, active_timeout)
            .await
            .expect("nodes learned gateway peer");
    }

    gateway.start().await.expect("start gateway");
    gateway
        .wait_healthy(GATEWAY_HEALTH_TIMEOUT)
        .await
        .expect("gateway healthy");
    // Bootstrap dev key defaults to deny on private reads; grant explicit read policy for this fixture.
    {
        use tape_store::ops::PolicyOps;
        use tape_store::types::{PolicyAction, PolicyEffect, PolicyRule, PolicyRuleKey};

        gateway
            .context()
            .store
            .put_policy_rule(
                PolicyRuleKey::new(1, 1),
                &PolicyRule {
                    principal: Some(Address::default()),
                    bucket: None,
                    action: PolicyAction::Read,
                    effect: PolicyEffect::Allow,
                    reason: "simnet bootstrap read".to_string(),
                },
            )
            .expect("seed bootstrap read policy");
    }
    for tape in [vault, shelf] {
        wait_tape_known(&gateway, tape).await;
    }

    let vault_bucket = Bucket::new(&gateway, vault);
    let shelf_bucket = Bucket::new(&gateway, shelf);
    let vault_read_key = read_key(&vault_key, &vault_tape);
    let reader = operator_client(&harness.scenario(), &vault_key);

    assert_vault_writes(&gateway, &vault_bucket).await;
    // SDK reads go to whichever node answers first, so every node must hold the gateway's writes.
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the gateway's writes");
    assert_encrypted_at_rest(&owner, &reader, &vault_read_key).await;
    assert_interop(&harness.scenario(), &reader, &vault_bucket, &vault_key, &vault_tape).await;
    assert_shared_folder(&harness.scenario(), &owner, &vault_key, &vault_tape).await;
    assert_vault_listing(&vault_bucket).await;
    assert_refused_caller(&vault_bucket, &vault_read_key).await;
    assert_shelf(&shelf_bucket, &read_key(&shelf_key, &shelf_tape)).await;

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");
}

/// Plain uploads to the private tape read back by plain key: queued, streamed and multipart, from the write queue and from their tracks
async fn assert_vault_writes(gateway: &TestGateway, bucket: &Bucket) {
    let ledger = payload(LEDGER_BYTES, 1);
    let reel = payload(REEL_BYTES, 2);
    let small_parts = payload(SMALL_PARTS_BYTES, 3);
    let large_parts = payload(LARGE_PARTS_BYTES, 4);
    let large_parts = large_parts.as_slice();
    let (first_part, rest) = large_parts.split_at(PART_BYTES);
    let (second_part, last_part) = rest.split_at(PART_BYTES);

    // The same small upload is encrypted from its content, so it stores the same bytes and gets the same ETag.
    let note_etag = bucket.put(NOTE_KEY, NOTE, "text/plain", None).await;
    let note_again = bucket.put(NOTE_KEY, NOTE, "text/plain", None).await;
    assert_eq!(note_again, note_etag, "the same small put should get the same etag");

    // These reads find the write queue, which holds the encrypted bytes whole.
    let ledger_etag = bucket.put(LEDGER_KEY, &ledger, "application/pdf", None).await;
    bucket.assert_decrypted(NOTE_KEY, NOTE, "text/plain", &note_etag).await;
    bucket.assert_decrypted(LEDGER_KEY, &ledger, "application/pdf", &ledger_etag).await;
    bucket.assert_ranges(LEDGER_KEY, &ledger).await;

    // Conditional headers weigh the stored object's ETag, the one the put returned.
    let unchanged = bucket.get_if(NOTE_KEY, IF_NONE_MATCH, &note_etag).await;
    let mismatched = bucket.get_if(NOTE_KEY, IF_MATCH, &ledger_etag).await;
    assert_eq!(unchanged, StatusCode::NOT_MODIFIED);
    assert_eq!(mismatched, StatusCode::PRECONDITION_FAILED);

    // A body past the buffer is encrypted as it streams in and lands during the request.
    let reel_etag = bucket.put(REEL_KEY, &reel, "video/mp4", None).await;
    bucket.wait_readable(REEL_KEY).await;
    bucket.assert_decrypted(REEL_KEY, &reel, "video/mp4", &reel_etag).await;
    bucket.assert_ranges(REEL_KEY, &reel).await;
    bucket.assert_track_edge(REEL_KEY, &reel).await;

    let small_etag = bucket
        .put_multipart(SMALL_PARTS_KEY, &[small_parts.as_slice()], "image/jpeg", None)
        .await;
    bucket.assert_decrypted(SMALL_PARTS_KEY, &small_parts, "image/jpeg", &small_etag).await;

    // A large Complete takes a hash pass over its staged parts, then encrypts them as it writes.
    let parts = [first_part, second_part, last_part];
    let large_etag = bucket
        .put_multipart(LARGE_PARTS_KEY, &parts, "image/jpeg", None)
        .await;
    bucket.wait_readable(LARGE_PARTS_KEY).await;
    bucket.assert_decrypted(LARGE_PARTS_KEY, large_parts, "image/jpeg", &large_etag).await;
    bucket.assert_ranges(LARGE_PARTS_KEY, large_parts).await;
    bucket.assert_track_edge(LARGE_PARTS_KEY, large_parts).await;

    // Once the queue has drained, the same reads fetch stored ranges from the objects' tracks.
    wait_drained(gateway, bucket.tape).await;
    bucket.assert_decrypted(NOTE_KEY, NOTE, "text/plain", &note_etag).await;
    bucket.assert_decrypted(LEDGER_KEY, &ledger, "application/pdf", &ledger_etag).await;
    bucket.assert_ranges(LEDGER_KEY, &ledger).await;
    bucket.assert_decrypted(SMALL_PARTS_KEY, &small_parts, "image/jpeg", &small_etag).await;
}

/// A reader with no encryption key sees encrypted names and encrypted objects on the network
async fn assert_encrypted_at_rest(owner: &Client, reader: &Client, read_key: &ReadKey) {
    let tape = read_key.tape();
    let stored_note = read_key.encrypt_name(NOTE_KEY.as_bytes()).expect("encrypt the name");

    let listed = owner
        .list_objects(&tape, ListObjectsQuery::default())
        .await
        .expect("list the tape");
    let mut names = Vec::new();
    for object in &listed.objects {
        names.push(String::from_utf8_lossy(&object.name).into_owned());
    }
    assert!(names.contains(&stored_note), "the nodes should list the note's encrypted name");
    for plain in ["notes", "todo", "ledger", "films", "parts"] {
        for name in &names {
            assert!(!name.contains(plain), "the stored name {name} shows {plain:?}");
        }
    }

    let stored = reader
        .get_object(&tape, &stored_note)
        .await
        .expect("read the stored bytes");
    assert!(stored.starts_with(MARKER), "the stored note should start with the format marker");
    assert!(is_encrypted_object(&stored), "the stored note should be an encrypted object");
    assert!(find(&stored, &NOTE[..32]).is_none(), "the stored note should hold no plaintext");

    // An object past one track is a manifest and two chunks, and each chunk track carries the `key_hash` of its object's file track.
    let (tracks, next) = owner
        .list_tracks_by_tape(&tape, None, TRACK_LIMIT)
        .await
        .expect("list the tape's tracks");
    assert!(next.is_none(), "the tape should list in one page");
    for track in &tracks {
        assert!(track.is_private(), "track {} should be private", track.track_number);
    }
    let chunk_counts = [
        (REEL_KEY, LARGE_CHUNKS),
        (LARGE_PARTS_KEY, LARGE_CHUNKS),
        (LEDGER_KEY, 0),
    ];
    for (key, chunks) in chunk_counts {
        let stored_name = read_key.encrypt_name(key.as_bytes()).expect("encrypt the name");
        let file_key_hash = hash(stored_name.as_bytes());
        let mut found = 0;
        for track in &tracks {
            let is_chunk = track.key_kind_enum() == Some(KeyKind::Chunk);
            if is_chunk && track.key_hash == file_key_hash {
                found += 1;
            }
        }
        assert_eq!(found, chunks, "{key} should have {chunks} chunk tracks");
    }
}

/// The owner's SDK decrypts what the gateway wrote, and the gateway reads, lists and deletes what the SDK wrote
async fn assert_interop(
    scenario: &SimnetScenario<'_>,
    reader: &Client,
    bucket: &Bucket,
    cassette: &TapeKey,
    tape: &Tape,
) {
    let read_key = read_key(cassette, tape);
    let reel = payload(REEL_BYTES, 2);
    let large_parts = payload(LARGE_PARTS_BYTES, 4);
    let letter = payload(LETTER_BYTES, 6);

    let mut note = Vec::new();
    let meta = reader
        .get_private_object_into(&read_key, NOTE_KEY.as_bytes(), &mut note)
        .await
        .expect("the SDK should decrypt the gateway's queued write");
    assert_eq!(note, NOTE);
    assert_eq!(meta.content_type, ContentType::TextPlain);

    let mut film = Vec::new();
    let meta = reader
        .get_private_object_into(&read_key, REEL_KEY.as_bytes(), &mut film)
        .await
        .expect("the SDK should decrypt the gateway's streamed write");
    assert!(film == reel, "the SDK should read the streamed object as it was uploaded");
    assert_eq!(meta.content_type, ContentType::VideoMp4);

    let mut picture = Vec::new();
    let meta = reader
        .get_private_object_into(&read_key, LARGE_PARTS_KEY.as_bytes(), &mut picture)
        .await
        .expect("the SDK should decrypt the gateway's large multipart write");
    assert!(picture == large_parts, "the SDK should read the multipart object as it was uploaded");
    assert_eq!(meta.content_type, ContentType::ImageJpeg);

    let writer = scenario.sdk(scenario.harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });
    writer
        .put_object(cassette, LETTER_KEY, &letter, Some("text/markdown"))
        .await
        .expect("private write through the SDK");
    bucket.wait_readable(LETTER_KEY).await;
    let got = bucket.get(LETTER_KEY, None).await;
    assert_eq!(got.status(), StatusCode::OK, "the gateway should decrypt the SDK's write");
    assert_eq!(header_text(&got, CONTENT_TYPE), "text/markdown");
    assert_eq!(header_text(&got, CONTENT_LENGTH), LETTER_BYTES.to_string());
    assert_eq!(header_text(&got, CACHE_CONTROL), "private, no-store");
    assert!(got.bytes().await.expect("body").as_ref() == letter.as_slice());
}

/// A reader with an on-chain share for one folder lists and opens what the gateway wrote into it, and opens nothing outside it
///
/// The folder holds a queued multipart upload and one past a track, whose chunks the folder's share has to cover.
async fn assert_shared_folder(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    cassette: &TapeKey,
    tape: &Tape,
) {
    let identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    owner
        .register_reader(&identity)
        .await
        .expect("register folder reader PQ key");
    let share_info = owner
        .share(
            cassette,
            SHARED_FOLDER.as_bytes(),
            identity.pubkey().address(),
            SHARE_TTL,
        )
        .await
        .expect("share the folder");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the folder share");
    let reader = scenario.reader_sdk(identity.clone()).expect("reader sdk");
    let shared_key = reader
        .decrypt_share(&share_info, &identity)
        .await
        .expect("decrypt the folder share keyring");

    let listed = reader
        .list_objects_with_key(&shared_key, ListObjectsQuery::new(SHARED_FOLDER))
        .await
        .expect("list the shared folder");
    let mut names = Vec::new();
    for object in &listed.private_objects {
        names.push(String::from_utf8_lossy(&object.name).into_owned());
    }
    names.sort();
    assert_eq!(names, [LARGE_PARTS_KEY, SMALL_PARTS_KEY], "the folder should list by plain name");

    let mut small = Vec::new();
    let meta = reader
        .get_private_object_into(&shared_key, SMALL_PARTS_KEY.as_bytes(), &mut small)
        .await
        .expect("the share should open the gateway's queued write");
    assert!(small == payload(SMALL_PARTS_BYTES, 3), "the reader should read the queued object as it was uploaded");
    assert_eq!(meta.content_type, ContentType::ImageJpeg);

    let mut large = Vec::new();
    reader
        .get_private_object_into(&shared_key, LARGE_PARTS_KEY.as_bytes(), &mut large)
        .await
        .expect("the share should open the gateway's large multipart write");
    assert!(large == payload(LARGE_PARTS_BYTES, 4), "the reader should read the large object as it was uploaded");

    // the folder's key decrypts no name outside it, and with the tape's key in hand the folder's share still fetches nothing there
    let mut outside = Vec::new();
    let by_key = reader
        .get_private_object_into(&shared_key, NOTE_KEY.as_bytes(), &mut outside)
        .await;
    assert!(
        matches!(by_key, Err(TapedriveError::Privacy(PrivacyError::OutsidePath))),
        "the folder's key should decrypt no name outside it"
    );
    let by_share = reader
        .get_private_object_into(&read_key(cassette, tape), NOTE_KEY.as_bytes(), &mut outside)
        .await;
    assert!(is_refused(&by_share), "nodes should refuse the folder's share outside the folder");
    assert!(outside.is_empty(), "a refused read should write no plaintext");
}

/// The private tape lists under plain names in byte order with plain sizes, and rolls folders up by delimiter
async fn assert_vault_listing(bucket: &Bucket) {
    let flat = bucket.list(&[]).await;
    assert_eq!(
        xml_tags(&flat, "Key"),
        [REEL_KEY, LEDGER_KEY, NOTE_KEY, LARGE_PARTS_KEY, SMALL_PARTS_KEY, LETTER_KEY]
    );
    let sizes = [
        REEL_BYTES,
        LEDGER_BYTES,
        NOTE.len(),
        LARGE_PARTS_BYTES,
        SMALL_PARTS_BYTES,
        LETTER_BYTES,
    ];
    let mut plain_sizes = Vec::new();
    for size in sizes {
        plain_sizes.push(size.to_string());
    }
    assert_eq!(xml_tags(&flat, "Size"), plain_sizes, "sizes should be plain sizes");

    let folders = bucket.list(&[("delimiter", "/")]).await;
    assert!(xml_tags(&folders, "Key").is_empty(), "every object sits in a folder");
    assert_eq!(
        common_prefixes(&folders),
        ["films/", "ledger/", "notes/", "parts/", "sdk/"]
    );

    let parts = bucket.list(&[("prefix", "parts/"), ("delimiter", "/")]).await;
    assert_eq!(xml_tags(&parts, "Key"), [LARGE_PARTS_KEY, SMALL_PARTS_KEY]);

    // A delete by plain key takes the SDK's private write, and a copy is refused.
    assert_eq!(bucket.delete(LETTER_KEY).await, StatusCode::NO_CONTENT);
    assert_eq!(bucket.get(LETTER_KEY, None).await.status(), StatusCode::NOT_FOUND);
    assert!(!xml_tags(&bucket.list(&[]).await, "Key").contains(&LETTER_KEY.to_string()));
    let source = format!("/{}/{NOTE_KEY}", bucket.tape);
    assert_eq!(bucket.copy("notes/copy.txt", &source).await, StatusCode::NOT_IMPLEMENTED);
}

/// A caller that fails the private-read check gets what a gateway with no key gives: no plain bytes and no plain names
async fn assert_refused_caller(bucket: &Bucket, read_key: &ReadKey) {
    let stored_note = read_key.encrypt_name(NOTE_KEY.as_bytes()).expect("encrypt the name");

    let by_plain_key = bucket.get_unsigned(NOTE_KEY).await;
    assert_eq!(
        by_plain_key.status(),
        StatusCode::NOT_FOUND,
        "the tape holds nothing under the plain key for a caller with no key"
    );
    let by_stored_name = bucket.get_unsigned(&stored_note).await;
    assert_eq!(
        by_stored_name.status(),
        StatusCode::FORBIDDEN,
        "an unsigned read of the stored name should be refused"
    );
    let listing = bucket.list_unsigned().await;
    assert_eq!(
        listing.status(),
        StatusCode::FORBIDDEN,
        "an unsigned list of a private tape should be refused"
    );

    // A caller that passes the check and asks by the stored name gets the stored bytes, as on a gateway with no key.
    let stored = bucket.get(&stored_note, None).await;
    assert_eq!(stored.status(), StatusCode::OK);
    let stored = stored.bytes().await.expect("body");
    assert!(is_encrypted_object(&stored), "a read by stored name should serve the encrypted object");
}

/// An ordinary tape holds public and marked private objects side by side under one plain listing
async fn assert_shelf(bucket: &Bucket, read_key: &ReadKey) {
    let marked = Some("true");
    let alpha = payload(SHELF_BYTES, 11);
    let beta = payload(SHELF_BYTES + 1, 12);
    let plan = payload(SHELF_BYTES + 2, 13);
    let readme = payload(SHELF_BYTES + 3, 14);
    let zeta = payload(SHELF_BYTES + 4, 15);
    let public_plan = payload(SHELF_BYTES + 5, 16);
    bucket.put(ZETA_KEY, &zeta, "application/octet-stream", marked).await;
    bucket.put(README_KEY, &readme, "text/plain", None).await;
    bucket.put(PLAN_KEY, &plan, "text/plain", marked).await;
    bucket.put(BETA_KEY, &beta, "text/plain", None).await;
    let alpha_etag = bucket.put(ALPHA_KEY, &alpha, "text/plain", marked).await;
    bucket.assert_decrypted(ALPHA_KEY, &alpha, "text/plain", &alpha_etag).await;

    // Private and public objects list together by plain name, each at its plain size.
    let keys = [ALPHA_KEY, BETA_KEY, PLAN_KEY, README_KEY, ZETA_KEY];
    let flat = bucket.list(&[]).await;
    assert_eq!(xml_tags(&flat, "Key"), keys);
    let mut sizes = Vec::new();
    for extra in 0..keys.len() {
        sizes.push((SHELF_BYTES + extra).to_string());
    }
    assert_eq!(xml_tags(&flat, "Size"), sizes);
    assert!(flat.contains(alpha_etag.trim_matches('"')), "a row should carry its stored etag");

    let folders = bucket.list(&[("delimiter", "/")]).await;
    assert_eq!(xml_tags(&folders, "Key"), [ALPHA_KEY, BETA_KEY, ZETA_KEY]);
    assert_eq!(common_prefixes(&folders), ["docs/"]);
    let docs = bucket.list(&[("prefix", "docs/")]).await;
    assert_eq!(xml_tags(&docs, "Key"), [PLAN_KEY, README_KEY]);
    let after = bucket.list(&[("start-after", "c")]).await;
    assert_eq!(xml_tags(&after, "Key"), [PLAN_KEY, README_KEY, ZETA_KEY]);

    // Pages of two walk every key once, in order, by continuation token.
    let mut paged = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut query = vec![("max-keys", "2")];
        if let Some(token) = token.as_deref() {
            query.push(("continuation-token", token));
        }
        let page = bucket.list(&query).await;
        paged.extend(xml_tags(&page, "Key"));
        token = xml_tags(&page, "NextContinuationToken").pop();
        if token.is_none() {
            break;
        }
    }
    assert_eq!(paged, keys);

    // The V1 listing pages by plain names too, and its marker is a plain key.
    let first = bucket.list_v1(&[("max-keys", "2")]).await;
    assert_eq!(xml_tags(&first, "Key"), [ALPHA_KEY, BETA_KEY]);
    assert_eq!(xml_tags(&first, "NextMarker"), [PLAN_KEY]);
    let second = bucket.list_v1(&[("marker", PLAN_KEY), ("delimiter", "/")]).await;
    assert_eq!(xml_tags(&second, "Key"), [ZETA_KEY]);
    assert_eq!(common_prefixes(&second), ["docs/"]);

    // A caller with no credential lists the ordinary tape as stored: public names, and encrypted ones for the private objects.
    let stored_alpha = read_key.encrypt_name(ALPHA_KEY.as_bytes()).expect("encrypt the name");
    let unsigned = bucket.list_unsigned().await;
    assert_eq!(unsigned.status(), StatusCode::OK, "anyone lists an ordinary tape");
    let stored_keys = xml_tags(&unsigned.text().await.expect("list body"), "Key");
    assert!(stored_keys.contains(&stored_alpha), "the private object should list as stored");
    assert!(stored_keys.contains(&BETA_KEY.to_string()));
    for private in [ALPHA_KEY, PLAN_KEY, ZETA_KEY] {
        assert!(!stored_keys.contains(&private.to_string()), "{private} leaked to an open list");
    }
    assert_eq!(bucket.get_unsigned(ALPHA_KEY).await.status(), StatusCode::NOT_FOUND);
    assert_eq!(bucket.get_unsigned(&stored_alpha).await.status(), StatusCode::FORBIDDEN);
    let public = bucket.get_unsigned(BETA_KEY).await;
    assert_eq!(public.status(), StatusCode::OK, "anyone reads the public object");
    assert!(public.bytes().await.expect("body").as_ref() == beta.as_slice());

    // A public put to the same key takes the place of the private object: one entry, readable by anyone.
    bucket.put(PLAN_KEY, &public_plan, "text/plain", None).await;
    let replaced = bucket.list(&[("prefix", "docs/")]).await;
    assert_eq!(xml_tags(&replaced, "Key"), [PLAN_KEY, README_KEY]);
    assert_eq!(xml_tags(&replaced, "Size")[0], public_plan.len().to_string());
    let open_plan = bucket.get_unsigned(PLAN_KEY).await;
    assert_eq!(open_plan.status(), StatusCode::OK, "anyone reads the key once it is public");
    assert!(open_plan.bytes().await.expect("body").as_ref() == public_plan.as_slice());

    // A private put to a key that holds a public object takes its place the same way.
    let private_readme = payload(SHELF_BYTES + 6, 17);
    let readme_etag = bucket.put(README_KEY, &private_readme, "text/plain", marked).await;
    let replaced = bucket.list(&[("prefix", "docs/")]).await;
    assert_eq!(xml_tags(&replaced, "Key"), [PLAN_KEY, README_KEY]);
    assert_eq!(xml_tags(&replaced, "Size")[1], private_readme.len().to_string());
    assert_eq!(bucket.get_unsigned(README_KEY).await.status(), StatusCode::NOT_FOUND);
    bucket.assert_decrypted(README_KEY, &private_readme, "text/plain", &readme_etag).await;

    // A delete by plain key takes whichever object the key holds, and a copy is refused.
    for key in [PLAN_KEY, ALPHA_KEY] {
        assert_eq!(bucket.delete(key).await, StatusCode::NO_CONTENT, "delete {key}");
        assert_eq!(bucket.get(key, None).await.status(), StatusCode::NOT_FOUND, "{key} is gone");
    }
    assert_eq!(xml_tags(&bucket.list(&[]).await, "Key"), [BETA_KEY, README_KEY, ZETA_KEY]);
    let source = format!("/{}/{BETA_KEY}", bucket.tape);
    assert_eq!(bucket.copy("copy.txt", &source).await, StatusCode::NOT_IMPLEMENTED);
}

/// Bytes that differ by position and by seed, so a read of the wrong range or the wrong object shows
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

/// The read key of a cassette's whole tape
fn read_key(cassette: &TapeKey, tape: &Tape) -> ReadKey {
    cassette
        .derive_read_key(tape)
        .expect("derive the read key")
        .expect("a cassette gives a read key")
}

/// Whether a read failed because the nodes refused the reader's token
fn is_refused<Value>(read: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Peer(ApiError::ServerError { status, .. })) = read else {
        return false;
    };

    *status == StatusCode::FORBIDDEN.as_u16()
}

/// First position of `needle` in `haystack`
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    for at in 0..haystack.len().saturating_sub(needle.len() - 1) {
        if haystack[at..].starts_with(needle) {
            return Some(at);
        }
    }

    None
}

fn header_text(response: &Response, name: HeaderName) -> String {
    let Some(value) = response.headers().get(&name) else {
        panic!("the response should carry {name}");
    };

    value.to_str().expect("header text").to_string()
}

/// The text of every `tag` element in an XML body, in order
fn xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let from = start + open.len();
        let end = rest[from..].find(&close).expect("closing tag") + from;
        found.push(rest[from..end].to_string());
        rest = &rest[end + close.len()..];
    }

    found
}

/// The folders a listing rolled up, in order
fn common_prefixes(xml: &str) -> Vec<String> {
    let mut prefixes = Vec::new();
    for block in xml_tags(xml, "CommonPrefixes") {
        prefixes.extend(xml_tags(&block, "Prefix"));
    }

    prefixes
}

/// Build a read client presenting the tape authority's own key over mTLS (direct operator access)
fn operator_client(scenario: &SimnetScenario<'_>, cassette: &TapeKey) -> Client {
    let identity = Arc::new(
        CryptoKeypair::from_keypair_bytes(cassette.keypair().to_keypair_bytes())
            .expect("copy cassette keypair"),
    );

    scenario.reader_sdk(identity).expect("operator sdk")
}

/// Wait until the gateway's store holds the tape, so its writes know whether the tape is private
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

/// Wait until the gateway's write queue holds nothing for the tape, so its objects are served from their tracks
async fn wait_drained(gateway: &TestGateway, tape: Address) {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        let store = gateway.context().store.clone();
        let queued = store.scan_pending_writes(tape).expect("read the write queue");
        if queued.is_empty() {
            return;
        }

        assert!(Instant::now() < deadline, "the write queue of {tape} should drain");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Encode query pairs as the gateway canonicalizes them: sorted by key, with every byte outside the unreserved set escaped
fn canonical_query(pairs: &[(&str, &str)]) -> String {
    let mut encoded = Vec::new();
    for (key, value) in pairs {
        encoded.push(format!("{}={}", uri_encode(key), uri_encode(value)));
    }
    encoded.sort();

    encoded.join("&")
}

fn uri_encode(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(char::from(byte));
            }
            other => encoded.push_str(&format!("%{other:02X}")),
        }
    }

    encoded
}

/// SigV4 headers for a request, signed with the gateway's bootstrap credential
///
/// `query` is the canonical query string. A `mark` goes out as the private header and is signed with the rest.
fn sigv4_headers(
    method: &str,
    host: &str,
    path: &str,
    query: &str,
    body: &[u8],
    mark: Option<&str>,
) -> HeaderMap {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs() as i64;
    let amz_date = format_amz_datetime(now);
    let date_stamp = &amz_date[..8];
    let scope = format!("{date_stamp}/{SIGV4_REGION}/{SIGV4_SERVICE}/aws4_request");
    let payload_hash = sha256_hex(body);

    // The canonical request lists the signed headers sorted by name.
    let mut sent = vec![
        ("x-amz-content-sha256", payload_hash.clone()),
        ("x-amz-date", amz_date.clone()),
    ];
    if let Some(mark) = mark {
        sent.push((PRIVATE_HEADER, mark.to_string()));
    }
    let mut canonical_headers = format!("host:{host}\n");
    let mut signed_headers = String::from("host");
    for (name, value) in &sent {
        canonical_headers.push_str(&format!("{name}:{value}\n"));
        signed_headers.push_str(&format!(";{name}"));
    }

    let canonical_request =
        format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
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
    sent.push(("authorization", authorization));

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
