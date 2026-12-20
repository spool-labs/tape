use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, ETAG, HeaderMap, HeaderName, HeaderValue};

use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::track::types::{CompressedTrack, KeyKind};
use tape_core::types::{BasisPoints, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::hash::{hash, Hash};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE, TestGateway, run_simnet_test,
};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tapedrive::Tapedrive;

use common::privacy::{decrypt_object, encrypt_object};
use common::sigv4::{derive_signing_key, hmac_sha256, sha256_hex};

mod common;

const TARGET_GROUPS: u64 = 1;
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
/// An S3 upload sends this header as `true` to mark its object private
const PRIVATE_HEADER: &str = "x-amz-meta-tape-private";
/// A put past this size streams onto the tape during the request, and a smaller one waits in the write queue
const BUFFER_LIMIT_BYTES: usize = 64 * 1024;
const QUEUED_BYTES: usize = 16 * 1024;
const PUBLIC_KEY: &str = "public/readme.txt";
const STREAMED_KEY: &str = "private/ledger.bin";
const QUEUED_KEY: &str = "private/note.txt";
const QUEUED_PARTS_KEY: &str = "private/parts-small.bin";
const STREAMED_PARTS_KEY: &str = "private/parts-large.bin";
/// Put unmarked first, then again with the same bytes and the mark
const CHANGED_KEY: &str = "changed/report.txt";
/// The tape lists this many tracks at most: one per object, a chunk for each streamed one, and the changed object's old track
const TRACK_LIMIT: u32 = 32;
const ACCESS_KEY_ID: &str = "AKIAEXAMPLES3GATEWAY";
const SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const SIGV4_REGION: &str = "us-east-1";
const SIGV4_SERVICE: &str = "s3";

type Client = Tapedrive<LiteSvmRpc, HybridApi>;

/// A caller of one bucket that signs its S3 requests with the gateway's bootstrap credential
struct Bucket {
    client: reqwest::Client,
    s3_base: String,
    native_base: String,
    host: String,
    path: String,
}

impl Bucket {
    fn object_path(&self, key: &str) -> String {
        format!("{}/{key}", self.path)
    }

    fn object_url(&self, key: &str) -> String {
        format!("{}{}", self.s3_base, self.object_path(key))
    }

    /// Put an object with the private header set to `mark`, signed as a stock S3 tool signs it
    async fn put(&self, key: &str, body: &[u8], mark: &str) -> reqwest::Response {
        let path = self.object_path(key);
        self.client
            .put(self.object_url(key))
            .headers(sigv4_headers("PUT", &self.host, &path, "", body, Some(mark)))
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(body.to_vec())
            .send()
            .await
            .expect("signed put")
    }

    /// Put an object as a multipart upload of one part, which has to complete
    async fn put_multipart(&self, key: &str, body: &[u8], mark: &str) {
        let completed = self.complete_multipart(key, body, mark).await;
        assert_eq!(completed.status(), StatusCode::OK, "the upload should complete");
        let completed = completed.text().await.expect("complete body");
        assert!(!completed.contains("<Error>"), "the upload failed in its 200 body: {completed}");
    }

    /// Run a multipart upload of one part, with the private header on the create alone, and return the answer to its complete
    async fn complete_multipart(&self, key: &str, body: &[u8], mark: &str) -> reqwest::Response {
        let path = self.object_path(key);
        let url = self.object_url(key);

        let created = self
            .client
            .post(format!("{url}?uploads"))
            .headers(sigv4_headers("POST", &self.host, &path, "uploads=", b"", Some(mark)))
            .send()
            .await
            .expect("create multipart upload");
        assert_eq!(created.status(), StatusCode::OK, "a marked multipart upload should open");
        let created = created.text().await.expect("create body");
        let upload_id = xml_tag(&created, "UploadId");

        let part_query = format!("partNumber=1&uploadId={upload_id}");
        let part = self
            .client
            .put(format!("{url}?{part_query}"))
            .headers(sigv4_headers("PUT", &self.host, &path, &part_query, body, None))
            .body(body.to_vec())
            .send()
            .await
            .expect("upload part");
        assert_eq!(part.status(), StatusCode::OK, "the part should stage");
        let etag = part.headers().get(ETAG).expect("part etag").to_str().expect("etag text");

        let parts = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part>\
             </CompleteMultipartUpload>"
        );
        let complete_query = format!("uploadId={upload_id}");
        let headers =
            sigv4_headers("POST", &self.host, &path, &complete_query, parts.as_bytes(), None);
        self.client
            .post(format!("{url}?{complete_query}"))
            .headers(headers)
            .body(parts)
            .send()
            .await
            .expect("complete multipart upload")
    }

    /// An unsigned GET's answer
    async fn get_status(&self, key: &str) -> StatusCode {
        let response = self.client.get(self.object_url(key)).send().await;
        response.expect("anonymous get").status()
    }

    /// A signed GET's answer
    async fn signed_status(&self, key: &str) -> StatusCode {
        let path = self.object_path(key);
        let response = self
            .client
            .get(self.object_url(key))
            .headers(sigv4_headers("GET", &self.host, &path, "", b"", None))
            .send()
            .await;
        response.expect("signed get").status()
    }

    /// Poll an unsigned GET until the gateway has ingested the object, then report its answer
    async fn wait_status(&self, key: &str) -> StatusCode {
        let deadline = Instant::now() + VISIBILITY_TIMEOUT;
        loop {
            let status = self.get_status(key).await;
            if status != StatusCode::NOT_FOUND || Instant::now() >= deadline {
                return status;
            }

            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Poll an unsigned ListObjectsV2 until it opens and its page holds `key`
    async fn wait_listed(&self, key: &str) {
        let url = format!("{}{}?list-type=2", self.s3_base, self.path);
        let deadline = Instant::now() + VISIBILITY_TIMEOUT;
        loop {
            let response = self.client.get(&url).send().await.expect("anonymous list");
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            if status == StatusCode::OK && body.contains(key) {
                return;
            }

            assert!(
                Instant::now() < deadline,
                "an unsigned list should open and hold {key:?}, got {status}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Poll the native listener until it serves a public track, which the gateway has then indexed
    async fn wait_indexed(&self, track: Address) {
        let url = format!("{}/object/{track}", self.native_base);
        let deadline = Instant::now() + VISIBILITY_TIMEOUT;
        loop {
            let response = self.client.get(&url).send().await.expect("native get");
            if response.status() == StatusCode::OK {
                return;
            }

            assert!(Instant::now() < deadline, "the gateway should serve track {track}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// An unsigned GET, HEAD and native GET of the object are refused, and a signed GET returns its bytes
    async fn assert_private(&self, key: &str, body: &[u8]) {
        let url = self.object_url(key);
        assert_eq!(
            self.wait_status(key).await,
            StatusCode::FORBIDDEN,
            "an unsigned get of {key} should be refused"
        );
        let head = self.client.head(&url).send().await.expect("anonymous head");
        assert_eq!(
            head.status(),
            StatusCode::FORBIDDEN,
            "an unsigned head of {key} should be refused"
        );
        let native = format!("{}/bucket{}", self.native_base, self.object_path(key));
        let native = self.client.get(native).send().await.expect("unsigned native get");
        assert_eq!(
            native.status(),
            StatusCode::FORBIDDEN,
            "an unsigned native get of {key} should be refused"
        );

        let path = self.object_path(key);
        let signed = self
            .client
            .get(&url)
            .headers(sigv4_headers("GET", &self.host, &path, "", b"", None))
            .send()
            .await
            .expect("signed get");
        assert_eq!(signed.status(), StatusCode::OK, "a signed get should open {key}");
        assert_eq!(signed.bytes().await.expect("body").as_ref(), body);
    }
}

// one ordinary tape holds a public object beside private ones put through S3 with the mark: streamed, queued, multipart, and one that was public first
#[test]
fn private_s3_object() {
    run_simnet_test(private_s3_object_inner);
}

async fn private_s3_object_inner() {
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

    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    let tape = tape_key.address();
    let owner = harness.scenario().sdk(harness.admin());
    let tape_account = owner
        .reserve(&tape_key, StorageUnits::mb(8), 4)
        .await
        .expect("reserve bucket tape");
    owner
        .set_tape_delegate(&tape_key, Address::from(gateway.authority()))
        .await
        .expect("delegate bucket writes to the gateway");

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

    let s3_base = gateway.s3_base_url();
    let bucket = Bucket {
        client: reqwest::Client::new(),
        host: s3_base.trim_start_matches("http://").to_string(),
        s3_base,
        native_base: gateway.base_url(),
        path: format!("/{tape}"),
    };
    let public_body = vec![0x5au8; QUEUED_BYTES];
    let streamed_plain = vec![0x77u8; BUFFER_LIMIT_BYTES + 1];
    let queued_plain = vec![0x33u8; QUEUED_BYTES];
    let queued_parts_plain = vec![0x44u8; BUFFER_LIMIT_BYTES / 2];
    let streamed_parts_plain = vec![0x55u8; BUFFER_LIMIT_BYTES + 2];
    let changed_plain = vec![0x66u8; QUEUED_BYTES];

    // The gateway holds no encryption key, so the client encrypts each marked object before it uploads.
    let streamed_body =
        encrypt_object(&tape_key, &tape_account, STREAMED_KEY.as_bytes(), &streamed_plain);
    let queued_body =
        encrypt_object(&tape_key, &tape_account, QUEUED_KEY.as_bytes(), &queued_plain);
    let queued_parts_body = encrypt_object(
        &tape_key,
        &tape_account,
        QUEUED_PARTS_KEY.as_bytes(),
        &queued_parts_plain,
    );
    let streamed_parts_body = encrypt_object(
        &tape_key,
        &tape_account,
        STREAMED_PARTS_KEY.as_bytes(),
        &streamed_parts_plain,
    );
    let changed_body =
        encrypt_object(&tape_key, &tape_account, CHANGED_KEY.as_bytes(), &changed_plain);

    // The gateway counts a tape it has yet to ingest as private, so an open listing means it is ready.
    bucket.wait_listed("").await;

    let junk = bucket.put(STREAMED_KEY, b"junk", "yes").await;
    assert_eq!(
        junk.status(),
        StatusCode::BAD_REQUEST,
        "a private header that is neither true nor false should be refused"
    );

    // A marked upload in the clear is refused on the streamed, the queued and both multipart paths, and leaves nothing behind.
    let plain_streamed = bucket.put(STREAMED_KEY, &streamed_plain, "true").await;
    let plain_queued = bucket.put(QUEUED_KEY, &queued_plain, "true").await;
    let plain_parts = bucket
        .complete_multipart(QUEUED_PARTS_KEY, &queued_parts_plain, "true")
        .await;
    let plain_large_parts = bucket
        .complete_multipart(STREAMED_PARTS_KEY, &streamed_parts_plain, "true")
        .await;
    for refused in [plain_streamed, plain_queued, plain_parts, plain_large_parts] {
        assert_eq!(
            refused.status(),
            StatusCode::BAD_REQUEST,
            "a marked upload that is no encrypted object should be refused"
        );
    }
    for key in [STREAMED_KEY, QUEUED_KEY, QUEUED_PARTS_KEY, STREAMED_PARTS_KEY] {
        assert_eq!(
            bucket.signed_status(key).await,
            StatusCode::NOT_FOUND,
            "a refused upload should leave no object under {key}"
        );
    }

    let unmarked = bucket.put(PUBLIC_KEY, &public_body, "false").await;
    assert_eq!(unmarked.status(), StatusCode::OK, "an unmarked put should land");
    let public = bucket.client.get(bucket.object_url(PUBLIC_KEY)).send().await;
    let public = public.expect("anonymous public get");
    assert_eq!(public.status(), StatusCode::OK, "anyone should read the unmarked object");
    assert_eq!(public.bytes().await.expect("body").as_ref(), public_body.as_slice());

    let streamed = bucket.put(STREAMED_KEY, &streamed_body, "true").await;
    assert_eq!(streamed.status(), StatusCode::OK, "a marked put past the buffer should land");
    bucket.assert_private(STREAMED_KEY, &streamed_body).await;

    // The write queue holds the object until the index has its track, so this read finds the queue.
    let queued = bucket.put(QUEUED_KEY, &queued_body, "true").await;
    assert_eq!(queued.status(), StatusCode::OK, "a marked put should queue");
    assert_eq!(
        bucket.get_status(QUEUED_KEY).await,
        StatusCode::FORBIDDEN,
        "an unsigned get of a queued marked object should be refused"
    );
    bucket.assert_private(QUEUED_KEY, &queued_body).await;

    bucket.put_multipart(QUEUED_PARTS_KEY, &queued_parts_body, "true").await;
    bucket.assert_private(QUEUED_PARTS_KEY, &queued_parts_body).await;
    bucket.put_multipart(STREAMED_PARTS_KEY, &streamed_parts_body, "true").await;
    bucket.assert_private(STREAMED_PARTS_KEY, &streamed_parts_body).await;

    // The same bytes under the same name, first unmarked and then marked, end up private.
    let changed_key_hash = hash(CHANGED_KEY.as_bytes());
    let first = bucket.put(CHANGED_KEY, &changed_body, "false").await;
    assert_eq!(first.status(), StatusCode::OK, "the unmarked put should land");
    let public_track = wait_public_track(&owner, &tape, changed_key_hash).await;
    bucket.wait_indexed(public_track.address()).await;
    let second = bucket.put(CHANGED_KEY, &changed_body, "true").await;
    assert_eq!(second.status(), StatusCode::OK, "the marked put of the same bytes should queue");
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    while !is_replaced(&owner, &tape, changed_key_hash).await {
        assert_ne!(
            bucket.get_status(CHANGED_KEY).await,
            StatusCode::OK,
            "an unsigned get should never open the object once it is marked"
        );
        assert!(Instant::now() < deadline, "a private track should replace the public one");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bucket.assert_private(CHANGED_KEY, &changed_body).await;

    let names = [
        PUBLIC_KEY,
        STREAMED_KEY,
        QUEUED_KEY,
        QUEUED_PARTS_KEY,
        STREAMED_PARTS_KEY,
        CHANGED_KEY,
    ];
    let tracks = wait_tracks(&owner, &tape, &names).await;
    let public_key_hash = hash(PUBLIC_KEY.as_bytes());
    for track in &tracks {
        // Every other track on the tape is a marked object's own track or one of its chunks.
        assert_eq!(
            track.is_private(),
            !is_name_track(track, public_key_hash),
            "track {} should carry the private flag only for a marked object",
            track.track_number
        );
    }

    // A marked stream's chunk tracks carry the `key_hash` of their object's file track, so a token for its path covers them.
    for key in [STREAMED_KEY, STREAMED_PARTS_KEY] {
        let file_key_hash = hash(key.as_bytes());
        let mut chunks = 0;
        for track in &tracks {
            let is_chunk = track.key_kind_enum() == Some(KeyKind::Chunk);
            if is_chunk && track.key_hash == file_key_hash {
                chunks += 1;
            }
        }
        assert!(chunks > 0, "{key} should have a chunk track with its file track's key_hash");
    }

    // What the gateway stored decrypts with the client's own key.
    assert_eq!(
        decrypt_object(&tape_key, &tape_account, QUEUED_KEY.as_bytes(), &queued_body),
        queued_plain
    );

    // A tape with mixed objects lists to anyone, as the chain already shows its names.
    for name in names {
        bucket.wait_listed(name).await;
    }

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");
}

/// Wait until the nodes list a public track under `key_hash`, and return it
async fn wait_public_track(client: &Client, tape: &Address, key_hash: Hash) -> CompressedTrack {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        if let Ok((tracks, _)) = client.list_tracks_by_tape(tape, None, TRACK_LIMIT).await {
            for track in tracks {
                if is_name_track(&track, key_hash) && !track.is_private() {
                    return track;
                }
            }
        }

        assert!(Instant::now() < deadline, "tape {tape} should list the unmarked object");
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}

/// Whether every track the nodes list under `key_hash` is private, and there is one
async fn is_replaced(client: &Client, tape: &Address, key_hash: Hash) -> bool {
    let Ok((tracks, _)) = client.list_tracks_by_tape(tape, None, TRACK_LIMIT).await else {
        return false;
    };
    let mut found = 0;
    for track in &tracks {
        if !is_name_track(track, key_hash) {
            continue;
        }
        if !track.is_private() {
            return false;
        }
        found += 1;
    }
    found > 0
}

/// Wait until the nodes list a track for every object name, and return every track on the tape
async fn wait_tracks(client: &Client, tape: &Address, names: &[&str]) -> Vec<CompressedTrack> {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        if let Ok((tracks, _)) = client.list_tracks_by_tape(tape, None, TRACK_LIMIT).await {
            let mut found = 0;
            for name in names {
                let key_hash = hash(name.as_bytes());
                if tracks.iter().any(|track| is_name_track(track, key_hash)) {
                    found += 1;
                }
            }
            if found == names.len() {
                return tracks;
            }
        }

        assert!(Instant::now() < deadline, "tape {tape} should list every object");
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}

/// Whether a track is the `Name` track with this `key_hash`, which a chunk track of the same object shares
fn is_name_track(track: &CompressedTrack, key_hash: Hash) -> bool {
    track.key_kind_enum() == Some(KeyKind::Name) && track.key_hash == key_hash
}

/// The text of the first `tag` element in an XML body
fn xml_tag(xml: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open).expect("opening tag") + open.len();
    let end = xml[start..].find(&close).expect("closing tag") + start;
    xml[start..end].to_string()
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
