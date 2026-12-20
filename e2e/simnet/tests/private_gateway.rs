use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, IF_MODIFIED_SINCE};

use tape_api::state::Tape;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::types::unix_now;
use tape_core::tape::TapeFlags;
use tape_core::track::types::TrackFlags;
use tape_core::types::{BasisPoints, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_e2e_simnet::fixtures::store_scan::find_in_store;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE, TestGateway, run_simnet_test,
};
use tape_protocol::api::{
    format_authorization_header, ReadAuth, AUTHORIZATION_HEADER, AUTHORIZATION_SCHEME,
};
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::config::WriteOptions;
use tape_store::ops::TapeOps;

use common::privacy::{decrypt_object, encrypt_object, is_encrypted_object};
use common::sigv4::{derive_signing_key, hmac_sha256, sha256_hex};

mod common;

const TARGET_GROUPS: u64 = 1;
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const SHARE_TTL: Duration = Duration::from_secs(3600);
const REQUEST_TTL: Duration = Duration::from_secs(60);
/// A run of a payload this long shows up in no other bytes by chance
const RUN_BYTES: usize = 32;

/// The key a signed S3 put writes to the private tape, read while the write queue still holds it
const QUEUED_KEY: &str = "queued/note.txt";
const ACCESS_KEY_ID: &str = "AKIAEXAMPLES3GATEWAY";
const SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const SIGV4_REGION: &str = "us-east-1";
const SIGV4_SERVICE: &str = "s3";
const SIGNED_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

// the gateway refuses unsigned native and S3 reads of a private object, queued or landed, opens native routes to a reader who signs the call, and takes a private upload only as an encrypted object
#[test]
fn private_gateway() {
    run_simnet_test(private_gateway_inner);
}

async fn private_gateway_inner() {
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

    let bucket = TapeKey::generate_ed25519().expect("tape key");
    let name = "private/gated.txt";
    let payload = vec![0x77u8; 32 * 1024];
    let track_address;
    let bucket_tape;
    let stored_name;
    let reader = tape_sdk::SigningKey::generate_ed25519().expect("reader");
    let reader_addr = reader.address();
    let private_bucket = TapeKey::generate_ed25519().expect("tape key");
    let private_bucket_tape;
    let queued_name;
    {
        let scenario = harness.scenario();
        let owner = scenario.sdk(harness.admin());
        bucket_tape = owner
            .reserve(&bucket, StorageUnits::mb(1), 4)
            .await
            .expect("reserve bucket tape");
        stored_name = encrypt_name(&bucket, &bucket_tape, name);
        // Delegate bucket to the gateway so it can sign ReadAuth for delegated S3 reads.
        owner
            .set_tape_delegate(&bucket, Address::from(gateway.authority()))
            .await
            .expect("delegate bucket to the gateway");

        let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
            flags: TrackFlags::PRIVATE,
            ..WriteOptions::default()
        });
        track_address = writer
            .put_object(&bucket, name, &payload, Some("text/plain"))
            .await
            .expect("private write");

        owner
            .register_reader(&reader)
            .await
            .expect("register reader PQ key");
        owner
            .share(&bucket, name.as_bytes(), reader_addr, SHARE_TTL)
            .await
            .expect("share with the reader");

        // Every track on this tape lands private, and the gateway writes to it as delegate.
        private_bucket_tape = owner
            .reserve_with_flags(&private_bucket, StorageUnits::mb(1), 4, TapeFlags::PRIVATE)
            .await
            .expect("reserve private bucket tape");
        queued_name = encrypt_name(&private_bucket, &private_bucket_tape, QUEUED_KEY);
        owner
            .set_tape_delegate(&private_bucket, Address::from(gateway.authority()))
            .await
            .expect("delegate private bucket writes to the gateway");
        owner
            .share(&private_bucket, QUEUED_KEY.as_bytes(), reader_addr, SHARE_TTL)
            .await
            .expect("share the queued object with the reader");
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

    let native = format!("{}/object/{}", gateway.base_url(), track_address);
    assert_eq!(
        wait_status(&native, Duration::from_secs(120)).await,
        StatusCode::FORBIDDEN,
        "the native listener should refuse a private object"
    );

    let anonymous = format!(
        "{}/{}/{}",
        gateway.s3_base_url(),
        bucket.address(),
        stored_name
    );
    assert_eq!(
        wait_status(&anonymous, Duration::from_secs(120)).await,
        StatusCode::FORBIDDEN,
        "an unsigned s3 read of a private object should be refused"
    );

    for path in [
        format!("/object/{track_address}"),
        format!("/track/{track_address}"),
    ] {
        let url = format!("{}{path}", gateway.base_url());
        let client = reqwest::Client::new();

        let missing_payload = client
            .get(&url)
            .header(AUTHORIZATION_HEADER, AUTHORIZATION_SCHEME)
            .send()
            .await
            .expect("header-only read");
        assert_eq!(
            missing_payload.status(),
            StatusCode::FORBIDDEN,
            "an Authorization: Tapedrive header with no ReadAuth payload should be refused on {path}"
        );

        let stranger = CryptoKeypair::new(&mut rand::thread_rng());
        let mut forged = ReadAuth::issue(&stranger, bucket.address(), unix_now() + 30);
        forged.signer = reader_addr;
        let borrowed = client
            .get(&url)
            .headers(auth_headers(&forged))
            .send()
            .await
            .expect("wrong-key read");
        assert_eq!(
            borrowed.status(),
            StatusCode::FORBIDDEN,
            "a signature by another key should be refused on {path}"
        );

        let stranger_signed = client
            .get(&url)
            .headers(signed_headers(bucket.address(), &stranger, unix_now() + 30))
            .send()
            .await
            .expect("stranger read");
        assert_eq!(
            stranger_signed.status(),
            StatusCode::FORBIDDEN,
            "a valid ReadAuth from an unshared stranger should be refused on {path}"
        );

        let stale = client
            .get(&url)
            .headers(signed_headers(bucket.address(), &reader, unix_now() - 30))
            .send()
            .await
            .expect("expired read");
        assert_eq!(
            stale.status(),
            StatusCode::FORBIDDEN,
            "an expired request should be refused on {path}"
        );

        let auth = ReadAuth::issue_with_ttl(&reader, bucket.address(), REQUEST_TTL.as_secs() as i64);
        let opened = client
            .get(&url)
            .headers(auth_headers(&auth))
            .send()
            .await
            .expect("signed read");
        assert_eq!(
            opened.status(),
            StatusCode::OK,
            "a signed reader request should open {path}"
        );
        // The gateway holds no encryption key, so it serves the encrypted object and the owner's key decrypts it.
        let stored = opened.bytes().await.expect("body");
        assert!(is_encrypted_object(&stored), "{path} should serve an encrypted object");
        assert_eq!(
            decrypt_object(&bucket, &bucket_tape, name.as_bytes(), &stored),
            payload,
            "{path} should serve bytes that decrypt to the object"
        );
    }
    assert_store_encrypted(&gateway, &[name.as_bytes(), &payload[..RUN_BYTES]], &stored_name);

    wait_tape_known(&gateway, private_bucket.address()).await;
    assert_queued_private(
        &gateway,
        &private_bucket,
        &private_bucket_tape,
        &queued_name,
        &reader,
    )
    .await;

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");
}

/// Put an object to a private tape through S3 as a client that encrypts for itself, then read it while the write queue holds it
///
/// `stored_name` is the encrypted name of `QUEUED_KEY` under the cassette. The gateway holds no
/// encryption key, so it refuses the plain bytes and takes the encrypted object.
async fn assert_queued_private(
    gateway: &TestGateway,
    cassette: &TapeKey,
    tape_account: &Tape,
    stored_name: &str,
    reader: &tape_sdk::SigningKey,
) {
    let client = reqwest::Client::new();
    let s3_base = gateway.s3_base_url();
    let host = s3_base.trim_start_matches("http://").to_string();
    let path = format!("/{}/{stored_name}", cassette.address());
    let s3_url = format!("{s3_base}{path}");
    let plain = vec![0x5au8; 16 * 1024];
    let payload = encrypt_object(cassette, tape_account, QUEUED_KEY.as_bytes(), &plain);

    let refused = client
        .put(&s3_url)
        .headers(sigv4_headers("PUT", &host, &path, &plain))
        .header(CONTENT_TYPE, "text/plain")
        .body(plain.clone())
        .send()
        .await
        .expect("signed plain put");
    assert_eq!(
        refused.status(),
        StatusCode::BAD_REQUEST,
        "a plain put to a private tape should be refused"
    );
    let missing = client
        .get(&s3_url)
        .headers(sigv4_headers("GET", &host, &path, b""))
        .send()
        .await
        .expect("signed get after the refusal");
    assert_eq!(
        missing.status(),
        StatusCode::NOT_FOUND,
        "a refused put should leave nothing in the write queue"
    );

    let put = client
        .put(&s3_url)
        .headers(sigv4_headers("PUT", &host, &path, &payload))
        .header(CONTENT_TYPE, "text/plain")
        .body(payload.clone())
        .send()
        .await
        .expect("signed put");
    assert_eq!(
        put.status(),
        StatusCode::OK,
        "a signed put of an encrypted object to a private tape should queue"
    );

    // The drain ticks every 500 ms and a write takes slots to land, so these reads find the queue.
    let get = client.get(&s3_url).send().await.expect("anonymous get");
    assert_eq!(
        get.status(),
        StatusCode::FORBIDDEN,
        "an unsigned s3 get of a queued private object should be refused"
    );

    let head = client.head(&s3_url).send().await.expect("anonymous head");
    assert_eq!(
        head.status(),
        StatusCode::FORBIDDEN,
        "an unsigned s3 head of a queued private object should be refused"
    );

    let conditional = client
        .get(&s3_url)
        .header(IF_MODIFIED_SINCE, "Fri, 01 Jan 2100 00:00:00 GMT")
        .send()
        .await
        .expect("anonymous conditional get");
    assert_eq!(
        conditional.status(),
        StatusCode::FORBIDDEN,
        "an unsigned conditional get of a queued private object should be refused before a 304"
    );

    let native_path = format!("/bucket{path}");
    let native_url = format!("{}{native_path}", gateway.base_url());
    let native = client.get(&native_url).send().await.expect("unsigned native read");
    assert_eq!(
        native.status(),
        StatusCode::FORBIDDEN,
        "an unsigned native read of a queued private object should be refused"
    );

    let opened = client
        .get(&native_url)
        .headers(signed_headers(cassette.address(), reader, unix_now() + 30))
        .send()
        .await
        .expect("signed native read");
    assert_eq!(
        opened.status(),
        StatusCode::OK,
        "an on-chain share for the object's name should open the queued object"
    );
    assert_eq!(opened.bytes().await.expect("body").as_ref(), payload.as_slice());

    let signed = client
        .get(&s3_url)
        .headers(sigv4_headers("GET", &host, &path, b""))
        .send()
        .await
        .expect("signed s3 get");
    assert_eq!(
        signed.status(),
        StatusCode::OK,
        "a signed s3 get should open the queued object"
    );
    let stored = signed.bytes().await.expect("body");
    assert_eq!(stored.as_ref(), payload.as_slice());
    assert_eq!(
        decrypt_object(cassette, tape_account, QUEUED_KEY.as_bytes(), &stored),
        plain,
        "the client's own key should decrypt what the gateway serves"
    );
    assert_store_encrypted(gateway, &[QUEUED_KEY.as_bytes(), &plain[..RUN_BYTES]], stored_name);
}

/// The gateway's store holds neither an object's plain name nor a run of its plaintext in any column family
///
/// The same walk finds the object's stored name, so it reads rows as the gateway keeps them.
fn assert_store_encrypted(gateway: &TestGateway, plain: &[&[u8]], stored_name: &str) {
    let store = gateway.context().store.clone();
    for needle in plain {
        let found = find_in_store(&store, needle).expect("walk the gateway's store");
        assert!(found.is_empty(), "the gateway holds plain bytes in {found:?}");
    }

    let found = find_in_store(&store, stored_name.as_bytes()).expect("walk the gateway's store");
    assert!(!found.is_empty(), "the walk should find the stored name");
}

/// The name a cassette's client stores a plain name under
fn encrypt_name(cassette: &TapeKey, tape: &Tape, name: &str) -> String {
    cassette
        .derive_read_key(tape)
        .expect("derive the read key")
        .expect("a cassette gives a read key")
        .encrypt_name(name.as_bytes())
        .expect("encrypt the name")
}

/// Wait until the gateway's store holds the tape, so its writes know the tape is private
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

    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let canonical_request =
        format!("{method}\n{path}\n\n{canonical_headers}\n{SIGNED_HEADERS}\n{payload_hash}");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let key = derive_signing_key(SECRET_ACCESS_KEY, date_stamp,SIGV4_REGION, SIGV4_SERVICE);
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}/{scope}, \
         SignedHeaders={SIGNED_HEADERS}, Signature={signature}"
    );

    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("authorization", authorization),
        ("x-amz-date", amz_date.clone()),
        ("x-amz-content-sha256", payload_hash),
    ] {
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

/// Format a `ReadAuth` into an `Authorization: Tapedrive <base64(ReadAuth)>` header map
fn auth_headers(auth: &ReadAuth) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static(AUTHORIZATION_HEADER),
        HeaderValue::from_str(&format_authorization_header(auth)).expect("authorization header"),
    );

    headers
}

/// Sign a `ReadAuth` with the given key and expiry for `tape`
fn signed_headers(tape: Address, signer: &dyn tape_sdk::Signer, expiry: i64) -> HeaderMap {
    let auth = ReadAuth::issue(signer, tape, expiry);
    auth_headers(&auth)
}

/// Poll until the gateway has ingested the object, then report its answer
async fn wait_status(url: &str, timeout: Duration) -> StatusCode {
    let client = reqwest::Client::new();
    let start = Instant::now();
    loop {
        let status = client
            .get(url)
            .send()
            .await
            .map(|response| response.status())
            .unwrap_or(StatusCode::BAD_GATEWAY);
        if status != StatusCode::NOT_FOUND || start.elapsed() >= timeout {
            return status;
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
