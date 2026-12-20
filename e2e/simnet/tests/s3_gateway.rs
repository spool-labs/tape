//! Live end-to-end test for the S3-compatible gateway: anonymous reads plus the
//! fail-closed, admin-gated, delegate-signed write path.
//!
//! Mirrors `gateway_read.rs` (the proven gateway boot/stake/serve sequence) but
//! enables the `[gateway.s3]` listener together with the write-authorization
//! control plane (`enable_s3_admin_writes`) and exercises both surfaces against a
//! real LiteSVM chain.
//!
//! Configuration (fail-closed): the bucket tape delegates writes to the gateway's
//! keypair (`set_tape_delegate`), and the gateway is configured with that same
//! key as its S3 delegate signer plus:
//! - a bootstrap SigV4 credential (so a signature can be *verified*),
//! - `write.default = Deny` (a verified signature is *authorized* only when a
//!   stored policy rule allows it),
//! - a server pepper (so the admin API can issue credentials), and
//! - an operator bearer token (so the admin control-plane listener starts).
//!
//! Reads (anonymous, unsigned): a named 64 KiB object is written to the reserved
//! tape via the owner SDK, then read back through the gateway's S3 listener with
//! ListObjectsV2 / GetObject / HeadObject and the NoSuchKey error path.
//!
//! Writes (AWS SigV4-signed), end to end through the live gateway and admin API:
//! - an **anonymous** PutObject is rejected `403 AccessDenied` (writes require a
//!   signature),
//! - a **SigV4-signed** PutObject with **no issued credential** is rejected `403`
//!   (default-deny: a verified signature with no store credential and no policy
//!   rule is not authorized),
//! - via the **admin API** (operator bearer token) a credential scoped to the
//!   tape is issued and a policy rule allows it; the same SigV4-signed PutObject
//!   now **authorizes** and performs a **real delegate-signed on-chain
//!   `TrackWrite`**, which is confirmed (a) network-wide via the owner SDK listing
//!   and (b) by reading the bytes back through the gateway's S3 GET (after the
//!   gateway ingests + certifies the write),
//! - the credential is **revoked** via the admin API and the same signed
//!   PutObject is again rejected `403`,
//! - the global write **kill switch** is engaged via the admin API and a signed
//!   PutObject (with the credential re-issued and active) is denied.
//!
//! The SigV4 request signer is implemented in-test (see the `sigv4` helpers
//! below, on the HMAC and SHA-256 in `common::sigv4`) and mirrors the gateway's own canonicalization in
//! `network/gateway/src/http/handlers/s3/sigv4.rs`, so no `aws-sigv4` dependency
//! is pulled in.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use reqwest::{Method, StatusCode};
use solana_signer::Signer;

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_api::instruction::MAX_NAME_LEN;
use tape_api::program::tapedrive::TrackAddress;
use tape_core::tape::TapeFlags;
use tape_core::track::types::ValueKind;
use tape_core::types::{BasisPoints, ContentType, StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_sdk::error::TapedriveError;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestGateway,
    run_simnet_test,
};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{ListedObject, ListObjectsQuery};
use tape_sdk::config::WriteOptions;

use common::sigv4::{derive_signing_key, hmac_sha256, sha256_hex};

mod common;

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const TARGET_GROUPS: u64 = 1;
const GATEWAY_STAKE: u64 = 2_000;
const STORAGE_NODE_STAKE: u64 = 1_000;
/// Epochs the bucket tape is reserved for. Generous so it stays unexpired through
/// the multi-epoch activation sequence and the on-chain write precondition check
/// (`tape.expiry_epoch > current_epoch`) when the signed writes run.
const RESERVE_EPOCHS: u64 = 32;

/// Object key (with a `/` so it also exercises the wildcard `{*key}` route and a
/// non-empty list prefix). Written by the owner SDK as a 64 KiB coded object and
/// read back through the gateway.
const OBJECT_KEY: &str = "photos/cat.jpg";
const OBJECT_PREFIX: &str = "photos/";
/// Content type written with the object and asserted on GET/HEAD. `text/plain`
/// maps to the `ContentType::TextPlain` -> `text/plain` header.
const OBJECT_CONTENT_TYPE: &str = "text/plain";

/// Object key written through the gateway's S3 surface with a SigV4-signed
/// PutObject (a real delegate-signed on-chain write). Used across every write
/// phase — anonymous (denied), signed-without-credential (denied), authorized
/// (written + read back), revoked (denied), and kill-switched (denied) — so the
/// "same signed PutObject" flips on the authorization state alone.
const PUT_KEY: &str = "uploads/note.txt";
const PUT_PREFIX: &str = "uploads/";
const PUT_CONTENT_TYPE: &str = "text/plain";

/// A copy of `PUT_KEY` is asked for under this key, and refused
const COPY_KEY: &str = "copies/note.txt";

/// A PUT with this header asks for a copy of another object
const COPY_SOURCE_HEADER: &str = "x-amz-copy-source";

/// Size of both coded objects written in this test (the owner-SDK named object and
/// the SigV4 PutObject body). 64 KiB matches the proven coded path in `gateway_read.rs`.
const OBJECT_SIZE_BYTES: usize = 64 * 1024;

/// The gateway's buffer limit. It equals S3's 5 MiB minimum part size, so an
/// UploadPart of that size still fits the buffer and two of them cross it.
const BUFFER_LIMIT_BYTES: usize = 5 * 1024 * 1024;

/// Bootstrap SigV4 credential the gateway is configured with. A request signed
/// with this access key id / secret *verifies* against the gateway; whether it is
/// *authorized* is then governed by the store credential + policy (default-deny).
/// The admin-issued store credential is keyed by this same access key id (the
/// SigV4 layer can only verify against the configured bootstrap secret).
const ACCESS_KEY_ID: &str = "AKIAEXAMPLES3GATEWAY";
const SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const SIGV4_REGION: &str = "us-east-1";
const SIGV4_SERVICE: &str = "s3";

/// Operator bearer token authenticating the admin control plane.
const OPERATOR_TOKEN: &str = "s3-operator-secret-token";
/// Server pepper for credential-secret hashing (`HMAC-SHA256(secret, pepper)`).
const SERVER_PEPPER: &str = "s3-server-pepper";

/// Policy rule key (priority, id) for the allow rule that admits the credential's
/// principal to write the bucket under default-deny.
const POLICY_PRIORITY: u32 = 10;
const POLICY_ID: u64 = 1;
/// The allow rule for the bucket whose tape is reserved immutable
const IMMUTABLE_POLICY_ID: u64 = 2;

/// Object written to the immutable bucket with a signed PutObject that sets no option
const IMMUTABLE_KEY: &str = "ledger/entry.bin";

// anonymous S3 reads plus the fail-closed, admin-gated, delegate-signed write path
#[test]
fn read_write() {
    run_simnet_test(read_write_inner);
}

async fn read_write_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");
    let mut gateway =
        TestGateway::new(0, harness.chain().rpc().clone()).expect("build gateway fixture");
    // Enable the S3 listener, the delegate-signed write path, AND the
    // fail-closed write-authorization admin control plane: the gateway's own
    // keypair becomes the S3 delegate signer, with a bootstrap SigV4 credential,
    // `write.default = Deny`, a server pepper, and an operator-token-guarded admin
    // listener.
    let (s3_addr, admin_addr) = gateway
        .enable_s3_admin_writes(ACCESS_KEY_ID, SECRET_ACCESS_KEY, OPERATOR_TOKEN, SERVER_PEPPER)
        .expect("enable s3 admin write path");
    gateway.s3_config_mut().max_buffered_bytes = BUFFER_LIMIT_BYTES;
    eprintln!("s3_gateway: fixtures built, s3 listener on {s3_addr}, admin on {admin_addr}");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        eprintln!("s3_gateway: system initialized");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register storage nodes");
        scenario
            .stake_all(STORAGE_NODE_STAKE)
            .await
            .expect("stake storage nodes");
        scenario
            .set_spool_groups_many(&all, TARGET_GROUPS)
            .await
            .expect("set spool group preferences");
        scenario.start_network().await.expect("start network");
        eprintln!("s3_gateway: network started");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start storage nodes");
    eprintln!("s3_gateway: storage runtimes started");

    {
        let scenario = harness.scenario();
        scenario
            .wait_nodes_healthy(health_timeout)
            .await
            .expect("storage nodes healthy");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("storage nodes active");

        let epoch2 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 2");
        assert_eq!(epoch2, 2, "expected epoch 2");
        let epoch3 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 3");
        assert_eq!(epoch3, 3, "expected epoch 3");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("storage nodes active at epoch 3");
        eprintln!("s3_gateway: storage nodes active at epoch 3");
    }

    // Reserve the bucket tape, write the 64 KiB coded object as the owner, and
    // point the tape's on-chain `delegate` at the gateway's keypair so the
    // gateway can later sign writes for it as a delegate.
    let object_data = deterministic_bytes(OBJECT_SIZE_BYTES);
    // The SigV4-signed write below lands a real coded+certified track so it can be
    // read back through the gateway's S3 GET (the read path requires the track to
    // be certified).
    let put_body = deterministic_bytes(OBJECT_SIZE_BYTES);
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    let bucket = tape_key.address();
    let immutable_key = TapeKey::generate_ed25519().expect("tape key");
    let immutable_bucket = immutable_key.address();
    let gateway_delegate = Address::from(gateway.authority());
    // The owner authority the issued credential acts on behalf of: the tape's
    // on-chain authority (the admin keypair that reserved it). This is the
    // `principal` recorded in the credential and matched by the policy allow rule.
    let principal = Address::from(harness.admin().pubkey());
    {
        let scenario = harness.scenario();
        let writer = scenario.sdk(harness.admin());
        // Room for the streamed puts and the streamed multipart object on top.
        let reserve_capacity = StorageUnits::from_bytes((object_data.len() + put_body.len()) as u64)
            + StorageUnits::mb(128);
        writer
            .reserve(&tape_key, reserve_capacity, RESERVE_EPOCHS)
            .await
            .expect("reserve bucket tape");
        eprintln!("s3_gateway: bucket tape {bucket} reserved");
        writer
            .put_object(&tape_key, OBJECT_KEY, &object_data, Some(OBJECT_CONTENT_TYPE))
            .await
            .expect("put named object");
        eprintln!("s3_gateway: named object written + certified");

        // Confirm the object is visible (ingested + certified) via the SDK list
        // against the storage nodes before booting the gateway.
        wait_sdk_object_listed(&harness, &bucket, OBJECT_PREFIX, OBJECT_KEY, active_timeout).await;
        eprintln!("s3_gateway: named object visible via SDK list");

        // Delegate writes on this tape to the gateway's keypair. After this the
        // tape's on-chain `delegate` equals the gateway's S3 delegate signer, so
        // the on-chain write precondition (`tape.delegate == our_delegate`) holds.
        writer
            .set_tape_delegate(&tape_key, gateway_delegate)
            .await
            .expect("delegate bucket writes to the gateway keypair");
        eprintln!("s3_gateway: bucket delegated writes to gateway {gateway_delegate}");

        // A second bucket whose tape is reserved immutable, delegated the same way.
        writer
            .reserve_with_flags(
                &immutable_key,
                StorageUnits::mb(1),
                RESERVE_EPOCHS,
                TapeFlags::IMMUTABLE,
            )
            .await
            .expect("reserve immutable bucket tape");
        writer
            .set_tape_delegate(&immutable_key, gateway_delegate)
            .await
            .expect("delegate immutable bucket writes to the gateway keypair");
        eprintln!("s3_gateway: immutable bucket tape {immutable_bucket} reserved and delegated");
    }

    // Register, stake, and boot the gateway with the S3 listener enabled. This is
    // the proven `gateway_read.rs` activation sequence so the gateway becomes a
    // recognized staked peer that can pull slices from (and resolve proofs on) the
    // storage nodes.
    {
        let scenario = harness.scenario();
        scenario
            .register_gateway(&gateway, BasisPoints(100))
            .await
            .expect("register gateway");
        scenario
            .stake_gateway(&gateway, GATEWAY_STAKE)
            .await
            .expect("stake gateway");
        harness
            .wait_gateway_known(&gateway, active_timeout)
            .await
            .expect("storage nodes learned gateway peer");
        eprintln!("s3_gateway: storage nodes learned gateway peer");

        gateway.start().await.expect("start gateway");
        gateway
            .wait_healthy(Duration::from_secs(180))
            .await
            .expect("gateway healthy");
        eprintln!("s3_gateway: gateway runtime healthy");

        let epoch4 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 4");
        assert!(epoch4 >= 4, "expected at least epoch 4, got {epoch4}");
        let epoch5 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 5");
        assert!(epoch5 > epoch4, "expected epoch beyond {epoch4}, got {epoch5}");

        scenario
            .advance_gateway_pool_ok(&gateway)
            .await
            .expect("advance gateway pool");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("storage nodes active after gateway activation");
        eprintln!("s3_gateway: gateway pool advanced, nodes active");
    }

    let s3_base = gateway.s3_base_url();
    let admin_base = gateway.s3_admin_base_url();
    let host = s3_host(&s3_base);
    let bucket_label = bucket.to_string();
    let principal_label = principal.to_string();

    // ----- READ surface (anonymous / unsigned) -----------------------------

    // Wait until the 64 KiB object is fully readable through the gateway's S3
    // surface (the gateway ingested the track registration and object-list entry).
    wait_s3_head_ok(&s3_base, &bucket_label, OBJECT_KEY, Duration::from_secs(180)).await;
    eprintln!("s3_gateway: object readable via S3 HEAD");

    assert_s3_list_objects_v2(&s3_base, &bucket_label, OBJECT_KEY).await;
    eprintln!("s3_gateway: ListObjectsV2 assertion passed");

    let get_etag = assert_s3_get_object(
        &s3_base,
        &bucket_label,
        OBJECT_KEY,
        &object_data,
        OBJECT_CONTENT_TYPE,
    )
    .await;
    eprintln!("s3_gateway: GetObject assertion passed");

    let head_etag = assert_s3_head_object(
        &s3_base,
        &bucket_label,
        OBJECT_KEY,
        object_data.len(),
        OBJECT_CONTENT_TYPE,
    )
    .await;
    assert_eq!(
        get_etag, head_etag,
        "GET and HEAD must report the same ETag for the same object"
    );
    eprintln!("s3_gateway: HeadObject assertion passed");

    assert_s3_no_such_key(&s3_base, &bucket_label, "missing/object.bin").await;
    eprintln!("s3_gateway: NoSuchKey assertion passed");

    // ----- WRITE surface: fail-closed authorization ------------------------

    // The admin control plane comes up alongside the data plane; wait for it.
    wait_admin_healthy(&admin_base, OPERATOR_TOKEN, Duration::from_secs(60)).await;
    eprintln!("s3_gateway: admin control plane healthy");

    // (1a) An *unsigned* write is rejected: anonymous reads are public, but writes
    // require a signature (rejected at the SigV4 gate, before authorization).
    assert_s3_unsigned_put_forbidden(&s3_base, &bucket_label, PUT_KEY).await;
    eprintln!("s3_gateway: unsigned PutObject correctly rejected (403 AccessDenied)");

    // (1b) A *signed* write with NO issued credential is rejected: the signature
    // verifies (bootstrap credential), but with `write.default = Deny` and no
    // store credential / policy rule the authorization chokepoint denies it.
    let denied = signed_put_response(&s3_base, &host, &bucket_label, PUT_KEY, &put_body, PUT_CONTENT_TYPE).await;
    assert_access_denied(denied, "signed PutObject with no issued credential").await;
    eprintln!("s3_gateway: signed PutObject with no credential correctly rejected (403)");

    // (2) Issue a credential scoped to the bucket and a policy rule allowing the
    // principal to write it. After this the same signed request authorizes.
    admin_issue_credential(&admin_base, OPERATOR_TOKEN, &principal_label, &[&bucket_label]).await;
    admin_create_policy_rule(&admin_base, OPERATOR_TOKEN, &principal_label, &bucket_label, POLICY_ID).await;
    eprintln!("s3_gateway: credential issued + policy allow rule created via admin API");

    // ListBuckets is credential-scoped: a signed request lists exactly the bucket
    // the credential is scoped to, named by its lowercase label; an anonymous
    // request is denied (account op).
    assert_s3_list_buckets(&s3_base, &host, &bucket.to_subdomain_label()).await;
    assert_s3_list_buckets_anonymous_denied(&s3_base).await;
    eprintln!("s3_gateway: ListBuckets listed the scoped bucket (signed) and denied anonymous");

    // Crossing the configured buffer limit exercises a chunk and an inline manifest.
    let stream_key = "uploads/streamed.bin";
    let stream_body = deterministic_bytes(BUFFER_LIMIT_BYTES + 1);
    let stream_etag =
        assert_s3_streamed_put(&s3_base, &host, &bucket_label, stream_key, &stream_body, PUT_CONTENT_TYPE)
            .await;
    eprintln!("s3_gateway: streamed (UNSIGNED-PAYLOAD) PutObject succeeded (200, etag {stream_etag})");
    let listed = wait_sdk_object_listed(&harness, &bucket, stream_key, stream_key, active_timeout).await;
    assert_eq!(listed.value_kind, ValueKind::Inline as u64);
    assert_eq!(stream_etag, format!("\"{}\"", listed.etag));
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, active_timeout).await;
    wait_s3_head_ok(&s3_base, &bucket_label, stream_key, Duration::from_secs(180)).await;
    let stream_read_etag =
        assert_s3_get_object(&s3_base, &bucket_label, stream_key, &stream_body, PUT_CONTENT_TYPE).await;
    assert_eq!(stream_etag, stream_read_etag);
    let stream_head_etag = assert_s3_head_object(
        &s3_base, &bucket_label, stream_key, stream_body.len(), PUT_CONTENT_TYPE,
    ).await;
    assert_eq!(stream_etag, stream_head_etag);
    eprintln!("s3_gateway: streamed object read back through gateway GET (etag {stream_read_etag})");
    // A ranged GET of the manifest-backed object serves through the stream
    // range path (chunk-subset decode) on the S3 listener.
    assert_s3_get_range(&s3_base, &bucket_label, stream_key, &stream_body, 1000, 2023).await;
    eprintln!("s3_gateway: streamed object ranged GET returned 206");

    // A signed body hash past the threshold streams too, checked before the manifest lands.
    let signed_stream_key = "uploads/signed-streamed.bin";
    let signed_stream_body = deterministic_bytes(BUFFER_LIMIT_BYTES + 7);
    let signed_stream_etag = assert_s3_signed_put(
        &s3_base, &host, &bucket_label, signed_stream_key, &signed_stream_body, PUT_CONTENT_TYPE,
    )
    .await;
    let listed =
        wait_sdk_object_listed(&harness, &bucket, signed_stream_key, signed_stream_key, active_timeout).await;
    assert_eq!(signed_stream_etag, format!("\"{}\"", listed.etag));
    eprintln!("s3_gateway: signed-hash PutObject past the threshold streamed (etag {signed_stream_etag})");

    let tampered_key = "uploads/tampered.bin";
    let mut tampered = signed_stream_body.clone();
    tampered[BUFFER_LIMIT_BYTES] ^= 0xff;
    let refused = signed_put_with_hash_response(
        &s3_base, &host, &bucket_label, tampered_key, &signed_stream_body, &tampered,
    )
    .await;
    let refused_status = refused.status();
    let refused_body = refused.text().await.unwrap_or_default();
    assert_eq!(refused_status, StatusCode::BAD_REQUEST, "tampered body: {refused_body}");
    assert!(
        refused_body.contains("<Code>XAmzContentSHA256Mismatch</Code>"),
        "tampered body should fail its signed hash: {refused_body}"
    );
    wait_s3_head_status(&s3_base, &bucket_label, tampered_key, StatusCode::NOT_FOUND, Duration::from_secs(5)).await;
    eprintln!("s3_gateway: streamed PutObject whose body missed its signed hash refused (400)");

    // A long name forces a coded manifest while keeping the upload small.
    let coded_key = format!("uploads/{}", "m".repeat(MAX_NAME_LEN - PUT_PREFIX.len()));
    let coded_etag = assert_s3_streamed_put(
        &s3_base, &host, &bucket_label, &coded_key, &stream_body, PUT_CONTENT_TYPE,
    ).await;
    let listed = wait_sdk_object_listed(&harness, &bucket, &coded_key, &coded_key, active_timeout).await;
    
    assert_eq!(listed.value_kind, ValueKind::Coded as u64);
    assert_eq!(coded_etag, format!("\"{}\"", listed.etag));
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, active_timeout).await;
    
    let coded_head_etag = assert_s3_head_object(
        &s3_base, &bucket_label, &coded_key, stream_body.len(), PUT_CONTENT_TYPE,
    ).await;
    let coded_read_etag = assert_s3_get_object(
        &s3_base, &bucket_label, &coded_key, &stream_body, PUT_CONTENT_TYPE,
    ).await;
    
    assert_eq!(coded_etag, coded_head_etag);
    assert_eq!(coded_etag, coded_read_etag);
    assert_s3_not_modified(&s3_base, &bucket_label, &coded_key, &coded_etag).await;
    assert_resumed_manifest(&harness, stream_key, false).await;
    assert_resumed_manifest(&harness, &coded_key, true).await;

    let put_etag = assert_s3_signed_put(
        &s3_base,
        &host,
        &bucket_label,
        PUT_KEY,
        &put_body,
        PUT_CONTENT_TYPE,
    )
    .await;
    assert!(
        put_etag.starts_with('"') && put_etag.ends_with('"') && put_etag.len() > 2,
        "PutObject ETag should be quoted and non-empty, got {put_etag}"
    );
    eprintln!("s3_gateway: authorized SigV4 PutObject succeeded (200, etag {put_etag})");

    // The delegate-signed write must land on-chain and be indexed network-wide:
    // confirm it via the owner SDK listing (served by the storage nodes), which is
    // independent of the gateway's own ingestion.
    wait_sdk_object_listed(&harness, &bucket, PUT_PREFIX, PUT_KEY, active_timeout).await;
    eprintln!("s3_gateway: SigV4-written object visible via SDK list (on-chain write confirmed)");

    // ... and the gateway, once it ingests + certifies its own write, serves the
    // exact bytes back through the public S3 read surface.
    wait_s3_head_ok(&s3_base, &bucket_label, PUT_KEY, Duration::from_secs(180)).await;
    let read_back_etag =
        assert_s3_get_object(&s3_base, &bucket_label, PUT_KEY, &put_body, PUT_CONTENT_TYPE).await;
    eprintln!(
        "s3_gateway: delegate-signed object read back through gateway GET (etag {read_back_etag})"
    );

    // A copy on a public tape is refused and stores nothing under the new key.
    let copy_source = format!("/{bucket_label}/{PUT_KEY}");
    let copied = signed_copy_response(&s3_base, &host, &bucket_label, COPY_KEY, &copy_source).await;
    assert_eq!(copied.status(), StatusCode::NOT_IMPLEMENTED);
    wait_s3_head_status(&s3_base, &bucket_label, COPY_KEY, StatusCode::NOT_FOUND, Duration::from_secs(5)).await;
    eprintln!("s3_gateway: copy refused (501) and nothing stored under the new key");

    // HeadBucket returns 200 for the existing bucket tape; a single-track object
    // serves a `206 Partial Content` slice for an HTTP `Range` request.
    assert_s3_head_bucket(&s3_base, &bucket_label).await;
    assert_s3_get_range(&s3_base, &bucket_label, PUT_KEY, &put_body, 0, 3).await;
    eprintln!("s3_gateway: HeadBucket 200 + ranged GET 206 verified");

    // (2a2) Conditional writes: `If-None-Match: *` writes a key that holds nothing and
    // is refused 412 once it does, and a matching `If-None-Match` read is answered 304.
    let conditional_key = "uploads/conditional.txt";
    let conditional_body = deterministic_bytes(4 * 1024);
    let conditional_etag = assert_s3_conditional_put(
        &s3_base,
        &host,
        &bucket_label,
        conditional_key,
        &conditional_body,
        ("if-none-match", "*"),
    )
    .await;
    eprintln!("s3_gateway: conditional PutObject on an empty key succeeded ({conditional_etag})");

    let refused = conditional_put_response(
        &s3_base,
        &host,
        &bucket_label,
        conditional_key,
        &conditional_body,
        ("if-none-match", "*"),
    )
    .await;
    assert_precondition_failed(refused).await;
    eprintln!("s3_gateway: second conditional PutObject correctly refused (412)");

    assert_s3_not_modified(&s3_base, &bucket_label, conditional_key, &conditional_etag).await;
    eprintln!("s3_gateway: conditional GET answered 304 for the etag the client holds");

    // (2c) A store-backed (durable) multipart upload round-trips on-chain:
    // create -> upload one part -> complete -> read back through GET.
    let mp_key = "uploads/multipart.bin";
    let mp_body = deterministic_bytes(40 * 1024);
    let upload_id = s3_create_multipart(&s3_base, &host, &bucket_label, mp_key, PUT_CONTENT_TYPE).await;
    let part_etag = s3_upload_part(&s3_base, &host, &bucket_label, mp_key, &upload_id, 1, &mp_body).await;
    let complete_etag =
        s3_complete_multipart(&s3_base, &host, &bucket_label, mp_key, &upload_id, &[(1, part_etag)]).await;
    eprintln!("s3_gateway: multipart upload completed (200, etag {complete_etag})");
    wait_s3_head_ok(&s3_base, &bucket_label, mp_key, Duration::from_secs(180)).await;
    let mp_read_etag =
        assert_s3_get_object(&s3_base, &bucket_label, mp_key, &mp_body, PUT_CONTENT_TYPE).await;
    eprintln!("s3_gateway: multipart object read back through gateway GET (etag {mp_read_etag})");

    // (2c2) Past the buffer, CompleteMultipartUpload streams the stored parts onto
    // segment tracks. A refused condition keeps the parts for a retry, and the retry
    // lands the object byte for byte and drops them.
    let streamed_mp_key = "uploads/multipart-streamed.bin";
    let streamed_mp_body = deterministic_bytes(3 * BUFFER_LIMIT_BYTES + 1027);
    let streamed_upload_id =
        s3_create_multipart(&s3_base, &host, &bucket_label, streamed_mp_key, PUT_CONTENT_TYPE).await;
    let mut streamed_parts = Vec::new();
    // Part 1 is twice the buffer, which only a part streamed into the store can be.
    let part_bodies = [
        &streamed_mp_body[..2 * BUFFER_LIMIT_BYTES],
        &streamed_mp_body[2 * BUFFER_LIMIT_BYTES..3 * BUFFER_LIMIT_BYTES],
        &streamed_mp_body[3 * BUFFER_LIMIT_BYTES..],
    ];

    // A part whose body misses its signed hash is refused and leaves nothing staged.
    let mut tampered_part = part_bodies[1].to_vec();
    tampered_part[0] ^= 0xff;
    let refused = s3_upload_part_response(
        &s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id, 2, part_bodies[1], &tampered_part,
    )
    .await;
    let refused_status = refused.status();
    let refused_body = refused.text().await.unwrap_or_default();
    assert_eq!(refused_status, StatusCode::BAD_REQUEST, "tampered part: {refused_body}");
    assert!(
        refused_body.contains("<Code>XAmzContentSHA256Mismatch</Code>"),
        "tampered part should fail its signed hash: {refused_body}"
    );
    let staged = s3_list_parts_response(&s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id).await;
    let staged_body = staged.text().await.unwrap_or_default();
    assert_eq!(staged_body.matches("<Part>").count(), 0, "a refused part stays out: {staged_body}");
    eprintln!("s3_gateway: UploadPart whose body missed its signed hash refused (400)");

    for (index, part_body) in part_bodies.into_iter().enumerate() {
        let part_number = index as u32 + 1;
        let etag = s3_upload_part(
            &s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id, part_number, part_body,
        )
        .await;
        streamed_parts.push((part_number, etag));
    }

    // The key holds nothing, so an If-Match fails once the write takes the bucket
    // lock. Complete answers 200 at once, so the failure is an <Error> in the body.
    let refused = s3_complete_multipart_response(
        &s3_base,
        &host,
        &bucket_label,
        streamed_mp_key,
        &streamed_upload_id,
        &streamed_parts,
        Some(("if-match", "\"no-such-etag\"")),
    )
    .await;
    let refused_status = refused.status();
    let refused_body = refused.text().await.unwrap_or_default();
    assert_eq!(refused_status, StatusCode::OK, "Complete answers 200 at once: {refused_body}");
    assert!(
        refused_body.contains("<Error><Code>PreconditionFailed</Code>"),
        "the refused condition comes back in the 200 body: {refused_body}"
    );
    let kept = s3_list_parts_response(&s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id).await;
    let kept_status = kept.status();
    let kept_body = kept.text().await.unwrap_or_default();
    assert_eq!(kept_status, StatusCode::OK, "ListParts after a refused Complete: {kept_body}");
    assert_eq!(kept_body.matches("<Part>").count(), 3, "a refused Complete keeps every part: {kept_body}");
    eprintln!("s3_gateway: refused streamed CompleteMultipartUpload kept its 3 parts");

    // A client that hangs up once the 200 arrives cancels nothing: the write lands.
    let hangup = s3_complete_multipart_response(
        &s3_base,
        &host,
        &bucket_label,
        streamed_mp_key,
        &streamed_upload_id,
        &streamed_parts,
        None,
    )
    .await;
    assert_eq!(hangup.status(), StatusCode::OK, "Complete answers 200 at once");
    drop(hangup);
    let listed =
        wait_sdk_object_listed(&harness, &bucket, streamed_mp_key, streamed_mp_key, active_timeout).await;
    eprintln!("s3_gateway: Complete landed after its client hung up");
    let gone = s3_list_parts_response(&s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id).await;
    let gone_status = gone.status();
    let gone_body = gone.text().await.unwrap_or_default();
    assert_eq!(gone_status, StatusCode::NOT_FOUND, "ListParts after Complete: {gone_body}");
    assert!(gone_body.contains("<Code>NoSuchUpload</Code>"), "parts should be gone: {gone_body}");

    // A retry of that Complete gets the landed answer, though its parts are gone.
    let streamed_mp_etag = s3_complete_multipart(
        &s3_base, &host, &bucket_label, streamed_mp_key, &streamed_upload_id, &streamed_parts,
    )
    .await;
    assert_eq!(streamed_mp_etag, format!("\"{}\"", listed.etag));
    eprintln!("s3_gateway: retried Complete reused the landed answer");
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, active_timeout).await;
    wait_s3_head_ok(&s3_base, &bucket_label, streamed_mp_key, Duration::from_secs(180)).await;
    let streamed_mp_read_etag = assert_s3_get_object(
        &s3_base, &bucket_label, streamed_mp_key, &streamed_mp_body, PUT_CONTENT_TYPE,
    )
    .await;
    assert_eq!(streamed_mp_etag, streamed_mp_read_etag);
    eprintln!(
        "s3_gateway: streamed multipart object ({} bytes) read back through gateway GET (etag {streamed_mp_read_etag})",
        streamed_mp_body.len()
    );

    // ListObjects V1 (legacy `GET /{bucket}` without `list-type=2`) lists the
    // bucket's objects in the V1 `<Marker>` wire shape, including a known key.
    assert_s3_list_objects_v1(&s3_base, &bucket_label, mp_key).await;
    eprintln!("s3_gateway: ListObjects V1 listed the bucket (Marker shape) including {mp_key}");

    // (2d) Overwrite: a PutObject over an existing key writes a new track
    // and rebinds the name; the gateway then deletes the orphaned old track. The
    // object's original track number becomes unresolvable while GET serves v2.
    let overwrite_key = "uploads/overwrite.bin";
    let v1 = deterministic_bytes(20 * 1024);
    let v2 = deterministic_bytes(24 * 1024);
    assert_s3_signed_put(&s3_base, &host, &bucket_label, overwrite_key, &v1, PUT_CONTENT_TYPE).await;
    wait_sdk_object_listed(&harness, &bucket, "uploads/", overwrite_key, active_timeout).await;
    let v1_track = sdk_object_track_number(&harness, &bucket, "uploads/", overwrite_key).await;

    // HEAD answers from the queue, so wait for the drain before the overwrite needs v1 in the index.
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, Duration::from_secs(180)).await;

    let v2_etag =
        assert_s3_signed_put(&s3_base, &host, &bucket_label, overwrite_key, &v2, PUT_CONTENT_TYPE)
            .await;

    // HEAD right after an overwrite must report the new size and ETag.
    let head_etag =
        assert_s3_head_object(&s3_base, &bucket_label, overwrite_key, v2.len(), PUT_CONTENT_TYPE)
            .await;
    assert_eq!(
        head_etag, v2_etag,
        "HEAD straight after an overwrite must report the ETag the PUT returned"
    );
    eprintln!("s3_gateway: HEAD after the overwrite reported v2 before the drain landed it");

    wait_track_deleted(&harness, &bucket, v1_track, Duration::from_secs(180)).await;
    wait_s3_get_size(&s3_base, &bucket_label, overwrite_key, v2.len(), Duration::from_secs(180)).await;
    assert_s3_get_object(&s3_base, &bucket_label, overwrite_key, &v2, PUT_CONTENT_TYPE).await;
    eprintln!("s3_gateway: overwrite deleted old track {v1_track} and served v2 ({} bytes)", v2.len());
    // (2e) DeleteObjects removes both objects in one request and reports a missing key as deleted too.
    assert_s3_delete_objects(
        &s3_base,
        &host,
        &bucket_label,
        &[stream_key, mp_key, "missing/never-was.bin"],
    )
    .await;
    eprintln!("s3_gateway: DeleteObjects returned Deleted for both objects + the idempotent miss");
    let gone = StatusCode::NOT_FOUND;
    wait_s3_head_status(&s3_base, &bucket_label, stream_key, gone, Duration::from_secs(180)).await;
    wait_s3_head_status(&s3_base, &bucket_label, mp_key, gone, Duration::from_secs(180)).await;
    eprintln!("s3_gateway: bulk-deleted objects gone from the S3 read surface");

    // (2f) A bucket whose tape was reserved immutable: an object PUT with no
    // option can't be deleted, alone or in a DeleteObjects, and stays readable.
    let immutable_label = immutable_bucket.to_string();
    admin_issue_credential(
        &admin_base,
        OPERATOR_TOKEN,
        &principal_label,
        &[&bucket_label, &immutable_label],
    )
    .await;
    admin_create_policy_rule(
        &admin_base,
        OPERATOR_TOKEN,
        &principal_label,
        &immutable_label,
        IMMUTABLE_POLICY_ID,
    )
    .await;
    let entry = deterministic_bytes(24 * 1024);
    assert_s3_signed_put(&s3_base, &host, &immutable_label, IMMUTABLE_KEY, &entry, PUT_CONTENT_TYPE)
        .await;
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, Duration::from_secs(180)).await;
    wait_s3_head_ok(&s3_base, &immutable_label, IMMUTABLE_KEY, Duration::from_secs(180)).await;

    let refused = signed_delete_response(&s3_base, &host, &immutable_label, IMMUTABLE_KEY).await;
    assert_access_denied(refused, "DeleteObject of an immutable object").await;
    assert_s3_delete_objects_denied(&s3_base, &host, &immutable_label, IMMUTABLE_KEY).await;
    // Neither request queued a delete, so the queue is empty and the object is still served.
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, Duration::from_secs(5)).await;
    assert_s3_get_object(&s3_base, &immutable_label, IMMUTABLE_KEY, &entry, PUT_CONTENT_TYPE).await;
    eprintln!("s3_gateway: immutable bucket refused DeleteObject and DeleteObjects (403) and kept the object");

    // (2g) Rewind the bucket's tape. Every object it held leaves the S3 read
    // surface and the listing, and the bucket takes new writes, since a rewind
    // keeps the delegate.
    let owner = harness.scenario().sdk(harness.admin());
    owner.rewind_tape(&tape_key).await.expect("rewind the bucket tape");
    for key in [OBJECT_KEY, PUT_KEY, overwrite_key] {
        wait_s3_head_status(&s3_base, &bucket_label, key, gone, Duration::from_secs(180)).await;
    }
    assert_s3_bucket_empty(&s3_base, &bucket_label).await;
    eprintln!("s3_gateway: rewound bucket serves and lists nothing");

    let rewritten = deterministic_bytes(16 * 1024);
    assert_s3_signed_put(&s3_base, &host, &bucket_label, OBJECT_KEY, &rewritten, PUT_CONTENT_TYPE)
        .await;
    wait_pending_drained(&admin_base, OPERATOR_TOKEN, Duration::from_secs(180)).await;
    wait_s3_get_size(&s3_base, &bucket_label, OBJECT_KEY, rewritten.len(), Duration::from_secs(180))
        .await;
    assert_s3_get_object(&s3_base, &bucket_label, OBJECT_KEY, &rewritten, PUT_CONTENT_TYPE).await;
    eprintln!("s3_gateway: rewound bucket took a new object under an old key");

    // (3) Revoke the credential; the same signed PutObject is now denied (the
    // credential resolves but is no longer usable — step 3 of the chokepoint).
    admin_revoke_credential(&admin_base, OPERATOR_TOKEN).await;
    let denied = signed_put_response(&s3_base, &host, &bucket_label, PUT_KEY, &put_body, PUT_CONTENT_TYPE).await;
    assert_access_denied(denied, "signed PutObject after credential revoke").await;
    eprintln!("s3_gateway: signed PutObject after revoke correctly rejected (403)");

    // (4) Re-issue the credential (active again) and engage the global write kill
    // switch; a signed PutObject is denied by the kill switch alone (step 1).
    admin_issue_credential(&admin_base, OPERATOR_TOKEN, &principal_label, &[&bucket_label]).await;
    admin_set_kill_switch(&admin_base, OPERATOR_TOKEN, true).await;
    let denied = signed_put_response(&s3_base, &host, &bucket_label, PUT_KEY, &put_body, PUT_CONTENT_TYPE).await;
    assert_access_denied(denied, "signed PutObject with kill switch engaged").await;
    eprintln!("s3_gateway: signed PutObject with kill switch engaged correctly denied (403)");

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop storage nodes");
}

// =========================================================================
// Admin control-plane API (operator bearer token)
// =========================================================================

/// Send a request to the admin control plane carrying the operator bearer token,
/// optionally with a JSON body. Returns the raw response.
async fn admin_request(
    method: Method,
    url: &str,
    operator_token: &str,
    json_body: Option<String>,
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build admin client");
    let mut request = client
        .request(method, url)
        .header(AUTHORIZATION, format!("Bearer {operator_token}"));
    if let Some(body) = json_body {
        request = request
            .header(CONTENT_TYPE, "application/json")
            .body(body);
    }
    request.send().await.expect("admin request send")
}

/// Poll the admin control plane (`GET /kill-switch` with the operator token)
/// until it answers `200 OK`, proving the listener is bound and authenticating.
async fn wait_admin_healthy(admin_base: &str, operator_token: &str, timeout: Duration) {
    let url = format!("{admin_base}/kill-switch");
    let start = Instant::now();
    let mut last: Option<StatusCode>;
    loop {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build admin client");
        match client
            .get(&url)
            .header(AUTHORIZATION, format!("Bearer {operator_token}"))
            .send()
            .await
        {
            Ok(response) => {
                if response.status() == StatusCode::OK {
                    return;
                }
                last = Some(response.status());
            }
            Err(_) => last = None,
        }
        if start.elapsed() >= timeout {
            panic!("admin control plane never became healthy within {timeout:?} (last {last:?})");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Poll `GET /pending` until every queued write reached the chain and the index shows it.
async fn wait_pending_drained(admin_base: &str, operator_token: &str, timeout: Duration) {
    let url = format!("{admin_base}/pending");
    let start = Instant::now();
    loop {
        let response = admin_request(Method::GET, &url, operator_token, None).await;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, StatusCode::OK, "GET /pending returned {status}: {body}");
        // Only buckets with entries are listed, so an empty list is a drained queue.
        if body.contains(r#""buckets":[]"#) {
            return;
        }
        if start.elapsed() >= timeout {
            panic!("write queue never drained within {timeout:?}: {body}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// `POST /credentials` — issue (or re-issue) a credential keyed by the bootstrap
/// access key id, scoped to exactly these buckets, with put+delete caps, acting on
/// behalf of `principal`. Asserts the admin API accepts it (`200`).
async fn admin_issue_credential(
    admin_base: &str,
    operator_token: &str,
    principal: &str,
    buckets: &[&str],
) {
    let url = format!("{admin_base}/credentials");
    let buckets = buckets
        .iter()
        .map(|bucket| format!(r#""{bucket}""#))
        .collect::<Vec<_>>()
        .join(",");
    let body = format!(
        r#"{{"access_key_id":"{ACCESS_KEY_ID}","secret_access_key":"{SECRET_ACCESS_KEY}",
        "principal":"{principal}","scope":{{"type":"buckets","buckets":[{buckets}]}},
        "caps":{{"can_put":true,"can_delete":true,"can_multipart":true}}}}"#
    );
    let response = admin_request(Method::POST, &url, operator_token, Some(body)).await;
    let status = response.status();
    if status != StatusCode::OK {
        let text = response.text().await.unwrap_or_default();
        panic!("admin issue-credential should return 200, got {status}: {text}");
    }
}

/// `POST /policy/rules` — add an allow rule admitting `principal` to write
/// `bucket` under the fail-closed default-deny policy. Asserts `200`.
async fn admin_create_policy_rule(
    admin_base: &str,
    operator_token: &str,
    principal: &str,
    bucket: &str,
    id: u64,
) {
    let url = format!("{admin_base}/policy/rules");
    let body = format!(
        r#"{{"priority":{POLICY_PRIORITY},"id":{id},"principal":"{principal}",
        "bucket":"{bucket}","action":"any","effect":"allow",
        "reason":"allow test principal to write the test bucket"}}"#
    );
    let response = admin_request(Method::POST, &url, operator_token, Some(body)).await;
    let status = response.status();
    if status != StatusCode::OK {
        let text = response.text().await.unwrap_or_default();
        panic!("admin create-policy-rule should return 200, got {status}: {text}");
    }
}

/// `DELETE /credentials/{access_key_id}` — revoke the bootstrap-keyed credential.
/// Asserts `200` (the credential existed).
async fn admin_revoke_credential(admin_base: &str, operator_token: &str) {
    let url = format!("{admin_base}/credentials/{ACCESS_KEY_ID}");
    let response = admin_request(Method::DELETE, &url, operator_token, None).await;
    let status = response.status();
    if status != StatusCode::OK {
        let text = response.text().await.unwrap_or_default();
        panic!("admin revoke-credential should return 200, got {status}: {text}");
    }
}

/// `POST /kill-switch` — engage or release the global write kill switch. Asserts
/// `200`.
async fn admin_set_kill_switch(admin_base: &str, operator_token: &str, is_engaged: bool) {
    let url = format!("{admin_base}/kill-switch");
    let body = format!(r#"{{"is_kill_switch_engaged":{is_engaged}}}"#);
    let response = admin_request(Method::POST, &url, operator_token, Some(body)).await;
    let status = response.status();
    if status != StatusCode::OK {
        let text = response.text().await.unwrap_or_default();
        panic!("admin set-kill-switch should return 200, got {status}: {text}");
    }
}

// =========================================================================
// SigV4 request signing (mirrors network/gateway/.../s3/sigv4.rs)
// =========================================================================

/// Host authority a `reqwest` client sends in its `Host` header for `s3_base`
/// (`http://127.0.0.1:PORT` -> `127.0.0.1:PORT`); the value the canonical request
/// signs for the `host` signed header.
fn s3_host(s3_base: &str) -> String {
    s3_base
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .to_string()
}

/// The signed headers carried on every request, lowercase and already sorted.
const SIGNED_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

/// Build the SigV4 auth headers for a request, mirroring the gateway's canonical
/// request assembly exactly. Returns `(authorization, x-amz-date,
/// x-amz-content-sha256)`.
fn sigv4_headers(method: &str, host: &str, path: &str, body: &[u8]) -> (String, String, String) {
    sigv4_headers_with_payload(method, host, path, "", &sha256_hex(body))
}

/// Canonicalize a raw query string the way the gateway does (split, sort by key,
/// `key=value` with bare flags as `key=`). The multipart test params are
/// alphanumeric, so no percent-encoding is needed.
fn canonical_query(raw_query: &str) -> String {
    let mut pairs: Vec<(String, String)> = Vec::new();
    for part in raw_query.split('&').filter(|part| !part.is_empty()) {
        let (key, value) = part.split_once('=').unwrap_or((part, ""));
        pairs.push((key.to_string(), value.to_string()));
    }
    pairs.sort();
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// As [`sigv4_headers`] but with an explicit canonical query string and
/// `x-amz-content-sha256` payload hash (so streamed uploads can sign the
/// `UNSIGNED-PAYLOAD` sentinel and multipart requests can sign their query).
/// Returns `(authorization, x-amz-date, x-amz-content-sha256)`.
fn sigv4_headers_with_payload(
    method: &str,
    host: &str,
    path: &str,
    canonical_query: &str,
    payload_hash: &str,
) -> (String, String, String) {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs() as i64;
    let amz_date = format_amz_datetime(now_secs);
    let date_stamp = amz_date[..8].to_string();
    let scope = format!("{date_stamp}/{SIGV4_REGION}/{SIGV4_SERVICE}/aws4_request");

    // Canonical headers block: one `name:value\n` per signed header, in sorted
    // order. The signed-headers/payload follow the gateway's
    // `"{method}\n{uri}\n{query}\n{headers}\n{signed}\n{payload}"`.
    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let canonical_request = format!(
        "{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{SIGNED_HEADERS}\n{payload_hash}"
    );

    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let signing_key =
        derive_signing_key(SECRET_ACCESS_KEY, &date_stamp, SIGV4_REGION, SIGV4_SERVICE);
    let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}/{scope}, \
         SignedHeaders={SIGNED_HEADERS}, Signature={signature}"
    );
    (authorization, amz_date, payload_hash.to_string())
}

/// Format unix seconds as the AWS `YYYYMMDDTHHMMSSZ` basic-UTC timestamp, via the
/// inverse of the gateway's `days_from_civil` (Howard Hinnant's `civil_from_days`).
fn format_amz_datetime(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (hour, minute, second) = (rem / 3_600, (rem % 3_600) / 60, rem % 60);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if month <= 2 { year + 1 } else { year }, month, day)
}

// =========================================================================
// S3 write assertions
// =========================================================================

/// Assert an *unsigned* `PUT /{bucket}/{key}` is rejected `403 AccessDenied`:
/// writes require a SigV4 signature (anonymous reads are public, anonymous writes
/// are not).
async fn assert_s3_unsigned_put_forbidden(base: &str, bucket: &str, key: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{key}");
    let response = client
        .put(&url)
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(b"unsigned write should be rejected".to_vec())
        .send()
        .await
        .expect("unsigned put send");
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "unsigned PutObject should be rejected with 403"
    );
    let body = response.text().await.expect("unsigned put body");
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "unsigned write should map to AccessDenied, got: {body}"
    );
}

/// Send a SigV4-signed `PUT /{bucket}/{key}` and return the raw response (so the
/// caller can assert either success or an authorization denial).
async fn signed_put_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
    content_type: &str,
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) = sigv4_headers("PUT", host, &path, body);

    client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, content_type)
        .body(body.to_vec())
        .send()
        .await
        .expect("signed put send")
}

/// Send a signed copy of `source` onto `key`, and return the raw response.
async fn signed_copy_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    source: &str,
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) = sigv4_headers("PUT", host, &path, b"");

    client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(COPY_SOURCE_HEADER, source)
        .send()
        .await
        .expect("signed copy send")
}

/// Send a PUT whose `x-amz-content-sha256` is the hash of `signed` while the
/// body is `body`, and return the raw response.
async fn signed_put_with_hash_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    signed: &[u8],
    body: &[u8],
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) = sigv4_headers("PUT", host, &path, signed);

    client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, PUT_CONTENT_TYPE)
        .body(body.to_vec())
        .send()
        .await
        .expect("signed put send")
}

/// Send a SigV4-signed `DELETE /{bucket}/{key}` and return the raw response.
async fn signed_delete_response(base: &str, host: &str, bucket: &str, key: &str) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) = sigv4_headers("DELETE", host, &path, b"");

    client
        .delete(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .send()
        .await
        .expect("signed delete send")
}

/// Send a SigV4-signed `PUT /{bucket}/{key}` carrying one conditional header. The
/// condition is not a signed header, so the signature is the unconditional one.
async fn conditional_put_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
    condition: (&str, &str),
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) = sigv4_headers("PUT", host, &path, body);

    client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, PUT_CONTENT_TYPE)
        .header(condition.0, condition.1)
        .body(body.to_vec())
        .send()
        .await
        .expect("conditional put send")
}

/// A conditional PutObject that must succeed; returns the quoted ETag it answered with.
async fn assert_s3_conditional_put(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
    condition: (&str, &str),
) -> String {
    let response = conditional_put_response(base, host, bucket, key, body, condition).await;
    let status = response.status();
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let text = response.text().await.unwrap_or_default();
    assert_eq!(status, StatusCode::OK, "conditional PutObject should succeed: {text}");
    etag.expect("conditional PutObject should return an ETag")
}

/// Assert a request was refused with the S3 `412 PreconditionFailed` error body.
async fn assert_precondition_failed(response: reqwest::Response) {
    let status = response.status();
    let body = response.text().await.expect("precondition failed body");
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "expected 412, got {status}: {body}");
    assert!(
        body.contains("<Code>PreconditionFailed</Code>"),
        "expected the PreconditionFailed error body, got: {body}"
    );
}

/// Assert an `If-None-Match` GET of a key the client already holds answers `304` with no body.
async fn assert_s3_not_modified(base: &str, bucket: &str, key: &str, etag: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let response = client
        .get(format!("{base}/{bucket}/{key}"))
        .header("if-none-match", etag)
        .send()
        .await
        .expect("conditional get send");

    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        response.headers().get(ETAG).and_then(|value| value.to_str().ok()),
        Some(etag),
        "a 304 must carry the ETag the client already holds"
    );
    let body = response.bytes().await.expect("conditional get body");
    assert!(body.is_empty(), "a 304 carries no body");
}

/// Signed `GET /` (ListBuckets); asserts `200` and that the credential's scoped
/// bucket appears in the `ListAllMyBucketsResult` body.
async fn assert_s3_list_buckets(base: &str, host: &str, bucket: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let (authorization, amz_date, payload_hash) = sigv4_headers("GET", host, "/", b"");
    let response = client
        .get(format!("{base}/"))
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .send()
        .await
        .expect("signed list-buckets send");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::OK,
        "ListBuckets should return 200, got {status}: {body}"
    );
    assert!(
        body.contains(&format!("<Name>{bucket}</Name>")),
        "ListBuckets should list the credential's scoped bucket {bucket}, got: {body}"
    );
}

/// Anonymous `GET /{bucket}` (ListObjects V1); asserts a `200` V1 `ListBucketResult`
/// (carries `<Marker>`, not the V2 `<KeyCount>`) that includes `expected_key`.
async fn assert_s3_list_objects_v1(base: &str, bucket: &str, expected_key: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let response = client
        .get(format!("{base}/{bucket}"))
        .send()
        .await
        .expect("list-objects-v1 send");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::OK,
        "ListObjects V1 should return 200, got {status}: {body}"
    );
    assert!(
        body.contains("<ListBucketResult"),
        "expected a ListBucketResult, got: {body}"
    );
    assert!(
        body.contains("<Marker>"),
        "V1 listing should carry <Marker>, got: {body}"
    );
    assert!(
        !body.contains("<KeyCount>"),
        "V1 listing must not carry the V2 <KeyCount>, got: {body}"
    );
    assert!(
        body.contains(&format!("<Key>{expected_key}</Key>")),
        "ListObjects V1 should include {expected_key}, got: {body}"
    );
}

/// Anonymous `HEAD /{bucket}` (HeadBucket); asserts `200` for an existing bucket.
async fn assert_s3_head_bucket(base: &str, bucket: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let response = client
        .head(format!("{base}/{bucket}"))
        .send()
        .await
        .expect("head bucket send");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "HeadBucket should return 200 for an existing bucket"
    );
}

/// `GET /{bucket}/{key}` with `Range: bytes={start}-{end_inclusive}`; asserts
/// `206 Partial Content`, the requested byte window, and a matching
/// `Content-Range`.
async fn assert_s3_get_range(
    base: &str,
    bucket: &str,
    key: &str,
    full: &[u8],
    start: usize,
    end_inclusive: usize,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let response = client
        .get(format!("{base}/{bucket}/{key}"))
        .header(
            reqwest::header::RANGE,
            format!("bytes={start}-{end_inclusive}"),
        )
        .send()
        .await
        .expect("range get send");
    let status = response.status();
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = response.bytes().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::PARTIAL_CONTENT,
        "ranged GET should return 206"
    );
    assert_eq!(
        &body[..],
        &full[start..=end_inclusive],
        "ranged GET should return the requested window"
    );
    assert_eq!(
        content_range.as_deref(),
        Some(format!("bytes {start}-{end_inclusive}/{}", full.len()).as_str()),
        "ranged GET should set Content-Range"
    );
}

/// Anonymous `GET /` (ListBuckets); asserts `403 AccessDenied` (an account
/// operation requires authentication).
async fn assert_s3_list_buckets_anonymous_denied(base: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let response = client
        .get(format!("{base}/"))
        .send()
        .await
        .expect("anonymous list-buckets send");
    assert_access_denied(response, "anonymous ListBuckets").await;
}

/// Assert a response is a `403 AccessDenied` S3 XML error.
async fn assert_access_denied(response: reqwest::Response, context: &str) {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "{context} should be denied with 403, got {status}: {body}"
    );
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "{context} should map to AccessDenied, got: {body}"
    );
}

/// Assert a SigV4-signed `PUT /{bucket}/{key}` succeeds (`200 OK`) and returns a
/// quoted ETag. Returns the ETag.
async fn assert_s3_signed_put(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
    content_type: &str,
) -> String {
    let response = signed_put_response(base, host, bucket, key, body, content_type).await;
    let status = response.status();
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if status != StatusCode::OK {
        let body = response.text().await.unwrap_or_default();
        panic!("signed PutObject should return 200, got {status}: {body}");
    }
    etag.expect("signed PutObject response should include an ETag")
}

/// Assert a streamed (`UNSIGNED-PAYLOAD`) SigV4 `PUT /{bucket}/{key}` succeeds
/// (`200 OK`) and returns its quoted ETag.
///
/// The caller supplies a body above the configured buffer limit to exercise
/// the stream writer with the `UNSIGNED-PAYLOAD` sentinel.
async fn assert_s3_streamed_put(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
    content_type: &str,
) -> String {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let url = format!("{base}{path}");
    let (authorization, amz_date, payload_hash) =
        sigv4_headers_with_payload("PUT", host, &path, "", "UNSIGNED-PAYLOAD");

    let response = client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, content_type)
        .body(body.to_vec())
        .send()
        .await
        .expect("streamed put send");
    let status = response.status();
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if status != StatusCode::OK {
        let body = response.text().await.unwrap_or_default();
        panic!("streamed PutObject should return 200, got {status}: {body}");
    }
    etag.expect("streamed PutObject response should include an ETag")
}

/// Extract the text content of the first `<tag>...</tag>` in an XML body.
fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

/// CreateMultipartUpload (`POST /{bucket}/{key}?uploads`); returns the upload id.
async fn s3_create_multipart(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    content_type: &str,
) -> String {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let raw_query = "uploads";
    let url = format!("{base}{path}?{raw_query}");
    let (authorization, amz_date, payload_hash) =
        sigv4_headers_with_payload("POST", host, &path, &canonical_query(raw_query), &sha256_hex(b""));

    let response = client
        .post(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, content_type)
        .send()
        .await
        .expect("create multipart send");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::OK,
        "CreateMultipartUpload should return 200, got {status}: {body}"
    );
    extract_xml_tag(&body, "UploadId").expect("CreateMultipartUpload should return an UploadId")
}

/// UploadPart (`PUT /{bucket}/{key}?uploadId=..&partNumber=..`); returns the part
/// ETag the gateway minted (echoed back at completion).
async fn s3_upload_part(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    body: &[u8],
) -> String {
    let response = s3_upload_part_response(base, host, bucket, key, upload_id, part_number, body, body).await;
    let status = response.status();
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if status != StatusCode::OK {
        let body = response.text().await.unwrap_or_default();
        panic!("UploadPart should return 200, got {status}: {body}");
    }
    etag.expect("UploadPart response should include an ETag")
}

/// Send an UploadPart whose `x-amz-content-sha256` is the hash of `signed`
/// while the body is `body`, and return the raw response.
async fn s3_upload_part_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    signed: &[u8],
    body: &[u8],
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let raw_query = format!("partNumber={part_number}&uploadId={upload_id}");
    let url = format!("{base}{path}?{raw_query}");
    let (authorization, amz_date, payload_hash) =
        sigv4_headers_with_payload("PUT", host, &path, &canonical_query(&raw_query), &sha256_hex(signed));

    client
        .put(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .body(body.to_vec())
        .send()
        .await
        .expect("upload part send")
}

/// CompleteMultipartUpload (`POST /{bucket}/{key}?uploadId=..`) with the part list
/// XML; returns the object ETag.
async fn s3_complete_multipart(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[(u32, String)],
) -> String {
    let response = s3_complete_multipart_response(base, host, bucket, key, upload_id, parts, None).await;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::OK,
        "CompleteMultipartUpload should return 200, got {status}: {body}"
    );
    assert!(!body.contains("<Error>"), "CompleteMultipartUpload failed in its 200 body: {body}");
    extract_xml_tag(&body, "ETag").expect("CompleteMultipartUpload result should hold an ETag")
}

/// Send a signed CompleteMultipartUpload, with an optional condition header, and
/// return the raw response.
async fn s3_complete_multipart_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[(u32, String)],
    condition: Option<(&str, &str)>,
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let raw_query = format!("uploadId={upload_id}");
    let url = format!("{base}{path}?{raw_query}");

    let mut xml = String::from("<CompleteMultipartUpload>");
    for (part_number, etag) in parts {
        xml.push_str(&format!(
            "<Part><PartNumber>{part_number}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");

    let (authorization, amz_date, payload_hash) = sigv4_headers_with_payload(
        "POST",
        host,
        &path,
        &canonical_query(&raw_query),
        &sha256_hex(xml.as_bytes()),
    );

    let mut request = client
        .post(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header(CONTENT_TYPE, "application/xml");
    if let Some((name, value)) = condition {
        request = request.header(name, value);
    }
    request
        .body(xml.into_bytes())
        .send()
        .await
        .expect("complete multipart send")
}

/// Send a signed ListParts (`GET /{bucket}/{key}?uploadId=..`) and return the raw response.
async fn s3_list_parts_response(
    base: &str,
    host: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> reqwest::Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let path = format!("/{bucket}/{key}");
    let raw_query = format!("uploadId={upload_id}");
    let url = format!("{base}{path}?{raw_query}");
    let (authorization, amz_date, payload_hash) =
        sigv4_headers_with_payload("GET", host, &path, &canonical_query(&raw_query), &sha256_hex(b""));

    client
        .get(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .send()
        .await
        .expect("list parts send")
}

// =========================================================================
// SDK / read helpers (mirror gateway_read.rs)
// =========================================================================

/// The track number the named object currently resolves to via the SDK listing.
async fn sdk_object_track_number(
    harness: &SimnetHarness,
    bucket: &Address,
    prefix: &str,
    key: &str,
) -> TrackNumber {
    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let page = sdk
        .list_objects(bucket, ListObjectsQuery::new(prefix))
        .await
        .expect("sdk list objects");
    page.objects
        .iter()
        .find(|object| object.name.as_slice() == key.as_bytes())
        .unwrap_or_else(|| panic!("object {key} not listed"))
        .track_number
}

/// Wait until `track_number` on `bucket` is deleted (no longer resolvable),
/// confirming an overwrite deleted the orphaned old track on the storage nodes.
async fn wait_track_deleted(
    harness: &SimnetHarness,
    bucket: &Address,
    track_number: TrackNumber,
    timeout: Duration,
) {
    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let start = Instant::now();
    loop {
        if matches!(
            sdk.get_track_by_number(bucket, track_number).await,
            Err(TapedriveError::NotFound)
        ) {
            return;
        }
        if start.elapsed() >= timeout {
            panic!("track {track_number} on {bucket} was not deleted within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Wait until the gateway serves the object at `expected_len` bytes, confirming
/// it has ingested the overwrite and rebound the name to the new track.
async fn wait_s3_get_size(
    base: &str,
    bucket: &str,
    key: &str,
    expected_len: usize,
    timeout: Duration,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{key}");
    let start = Instant::now();
    loop {
        if let Ok(response) = client.head(&url).send().await {
            if response.status() == StatusCode::OK
                && response
                    .headers()
                    .get(CONTENT_LENGTH)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<usize>().ok())
                    == Some(expected_len)
            {
                return;
            }
        }
        if start.elapsed() >= timeout {
            panic!("gateway never served {key} at {expected_len} bytes within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Poll the SDK object listing until the key appears, proving the named write
/// was ingested and certified network-wide.
async fn wait_sdk_object_listed(
    harness: &SimnetHarness,
    bucket: &Address,
    prefix: &str,
    key: &str,
    timeout: Duration,
) -> ListedObject {
    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let start = Instant::now();
    loop {
        let page = sdk
            .list_objects(bucket, ListObjectsQuery::new(prefix))
            .await
            .expect("sdk list objects");
        if let Some(object) = page
            .objects
            .into_iter()
            .find(|object| object.name.as_slice() == key.as_bytes())
        {
            return object;
        }
        if start.elapsed() >= timeout {
            panic!("object {key} never became visible via SDK list within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn assert_resumed_manifest(harness: &SimnetHarness, name: &str, is_coded: bool) {
    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    let data = b"resumable stream payload";
    let size = StorageUnits::from_bytes(data.len() as u64);
    sdk.reserve(&tape_key, StorageUnits::mb(1), RESERVE_EPOCHS)
        .await
        .expect("reserve stream tape");

    // The store boundary leaves a coded manifest registered until async blocks certify it.
    let stored = sdk.store_named_stream(
        &tape_key, name, ContentType::TextPlain, size, data.as_slice(),
    ).await.expect("store stream before final certification");
    assert_eq!(stored.is_coded(), is_coded);
    assert_eq!(stored.is_certified(), !is_coded);

    let resuming = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        resume: true,
        ..WriteOptions::default()
    });
    let receipt = resuming.write_named_bytes(&tape_key, name, ContentType::TextPlain, data)
        .await
        .expect("resume stored stream");
    let listed = wait_sdk_object_listed(
        harness, &tape_key.address(), name, name, Duration::from_secs(60),
    ).await;
    assert_eq!(receipt.etag, listed.etag);
    assert_eq!(receipt.manifest, stored.address());
    if is_coded {
        assert_ne!(receipt.etag, stored.value_hash);
    } else {
        assert_eq!(receipt.etag, stored.value_hash);
    }

    // Repeating the reader write exercises resume of an already certified manifest.
    let repeated = resuming.write_named_stream(
        &tape_key, name, ContentType::TextPlain, size, data.as_slice(),
    ).await.expect("resume certified stream");
    assert_eq!(repeated.etag, receipt.etag);
    assert_eq!(repeated.manifest, receipt.manifest);
    let tape = sdk.get_tape(&tape_key.address()).await.expect("fetch stream tape");
    assert_eq!(tape.tracks.next_number(), TrackNumber(2));
}

/// Send a signed DeleteObjects request and assert every key is reported deleted.
async fn assert_s3_delete_objects(base: &str, host: &str, bucket: &str, keys: &[&str]) {
    let body = delete_objects_body(base, host, bucket, keys).await;
    assert!(
        !body.contains("<Error>"),
        "DeleteObjects reported a per-key error: {body}"
    );
    for key in keys {
        assert!(
            body.contains(&format!("<Deleted><Key>{key}</Key></Deleted>")),
            "DeleteObjects result missing <Deleted> for {key}: {body}"
        );
    }
}

/// Send a signed DeleteObjects request for one immutable key and assert it is
/// reported as an AccessDenied error with nothing deleted.
async fn assert_s3_delete_objects_denied(base: &str, host: &str, bucket: &str, key: &str) {
    let body = delete_objects_body(base, host, bucket, &[key]).await;
    assert!(
        !body.contains("<Deleted>"),
        "DeleteObjects deleted an immutable object: {body}"
    );
    assert!(
        body.contains(&format!("<Key>{key}</Key>")) && body.contains("<Code>AccessDenied</Code>"),
        "DeleteObjects should report AccessDenied for {key}: {body}"
    );
}

/// Send a signed DeleteObjects request, assert it answers 200, and return its body.
async fn delete_objects_body(base: &str, host: &str, bucket: &str, keys: &[&str]) -> String {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("build s3 client");
    let mut delete_xml = String::from("<Delete>");
    for key in keys {
        delete_xml.push_str(&format!("<Object><Key>{key}</Key></Object>"));
    }
    delete_xml.push_str("</Delete>");

    let path = format!("/{bucket}");
    let raw_query = "delete";
    let url = format!("{base}{path}?{raw_query}");
    let (authorization, amz_date, payload_hash) = sigv4_headers_with_payload(
        "POST",
        host,
        &path,
        &canonical_query(raw_query),
        &sha256_hex(delete_xml.as_bytes()),
    );

    let response = client
        .post(&url)
        .header("authorization", authorization)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .body(delete_xml)
        .send()
        .await
        .expect("delete objects send");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(
        status,
        StatusCode::OK,
        "DeleteObjects should return 200, got {status}: {body}"
    );
    body
}

/// Poll `HEAD /{bucket}/{key}` until it returns `expected`.
async fn wait_s3_head_status(
    base: &str,
    bucket: &str,
    key: &str,
    expected: StatusCode,
    timeout: Duration,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{key}");
    let start = Instant::now();
    let mut last: Option<StatusCode>;
    loop {
        match client.head(&url).send().await {
            Ok(response) => {
                if response.status() == expected {
                    return;
                }
                last = Some(response.status());
            }
            Err(_) => last = None,
        }
        if start.elapsed() >= timeout {
            panic!(
                "S3 HEAD never returned {expected} within {timeout:?} (last status {last:?})"
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Poll `HEAD /{bucket}/{key}` until it returns `200 OK`.
async fn wait_s3_head_ok(base: &str, bucket: &str, key: &str, timeout: Duration) {
    wait_s3_head_status(base, bucket, key, StatusCode::OK, timeout).await;
}

/// Assert `GET /{bucket}?list-type=2&prefix=photos/` returns a valid
/// `ListBucketResult` containing exactly the expected key.
async fn assert_s3_list_objects_v2(base: &str, bucket: &str, expected_key: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}?list-type=2&prefix={OBJECT_PREFIX}");
    let response = client.get(&url).send().await.expect("list-objects-v2 send");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "ListObjectsV2 should return 200"
    );
    assert_eq!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/xml"),
        "ListObjectsV2 should be served as XML"
    );
    let body = response.text().await.expect("list-objects-v2 body");

    assert!(
        body.contains("<ListBucketResult"),
        "listing should be a ListBucketResult document, got: {body}"
    );
    assert!(
        body.contains(&format!("<Name>{bucket}</Name>")),
        "listing Name should echo the bucket label, got: {body}"
    );
    assert!(
        body.contains(&format!("<Key>{expected_key}</Key>")),
        "listing should contain the written object key, got: {body}"
    );
    assert!(
        body.contains("<KeyCount>1</KeyCount>"),
        "listing should report a single key, got: {body}"
    );
    assert!(
        body.contains("<IsTruncated>false</IsTruncated>"),
        "single-object listing should not be truncated, got: {body}"
    );
    assert!(
        body.contains("<StorageClass>STANDARD</StorageClass>"),
        "object should report the STANDARD storage class, got: {body}"
    );
}

/// Assert `GET /{bucket}?list-type=2&delimiter=/` lists no key and no folder.
async fn assert_s3_bucket_empty(base: &str, bucket: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}?list-type=2&delimiter=/");
    let response = client.get(&url).send().await.expect("list-objects-v2 send");
    assert_eq!(response.status(), StatusCode::OK, "ListObjectsV2 should return 200");
    let body = response.text().await.expect("list-objects-v2 body");

    assert!(!body.contains("<Key>"), "listing should hold no key, got: {body}");
    assert!(!body.contains("<CommonPrefixes>"), "listing should hold no folder, got: {body}");
}

/// Assert `GET /{bucket}/{key}` returns the exact object bytes plus the expected
/// headers. Returns the (quoted) ETag for cross-checking against HEAD.
async fn assert_s3_get_object(
    base: &str,
    bucket: &str,
    key: &str,
    expected: &[u8],
    expected_content_type: &str,
) -> String {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{key}");
    let response = client.get(&url).send().await.expect("get-object send");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "GetObject should return 200"
    );

    let headers = response.headers().clone();
    assert_eq!(
        headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok()),
        Some(expected_content_type),
        "GetObject Content-Type should match the written content type"
    );
    assert_eq!(
        headers
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(expected.len().to_string().as_str()),
        "GetObject Content-Length should match the object size"
    );
    assert_eq!(
        headers
            .get(CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("public, max-age=31536000, immutable"),
        "immutable object should be edge-cacheable"
    );
    let etag = headers
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .expect("GetObject response should include an ETag")
        .to_string();
    assert!(
        etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2,
        "ETag should be quoted and non-empty, got {etag}"
    );

    let bytes = response.bytes().await.expect("get-object body");
    assert_eq!(
        bytes.as_ref(),
        expected,
        "GetObject bytes should match the written object exactly"
    );
    etag
}

/// Assert `HEAD /{bucket}/{key}` returns the right metadata headers and an empty
/// body. Returns the (quoted) ETag for cross-checking against GET.
async fn assert_s3_head_object(
    base: &str,
    bucket: &str,
    key: &str,
    expected_len: usize,
    expected_content_type: &str,
) -> String {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{key}");
    let response = client.head(&url).send().await.expect("head-object send");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "HeadObject should return 200"
    );

    let headers = response.headers().clone();
    assert_eq!(
        headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok()),
        Some(expected_content_type),
        "HeadObject Content-Type should match the written content type"
    );
    assert_eq!(
        headers
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(expected_len.to_string().as_str()),
        "HeadObject Content-Length should match the object size"
    );
    let etag = headers
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .expect("HeadObject response should include an ETag")
        .to_string();
    assert!(
        etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2,
        "ETag should be quoted and non-empty, got {etag}"
    );

    let body = response.bytes().await.expect("head-object body");
    assert!(body.is_empty(), "HeadObject must not carry a body");
    etag
}

/// Assert `GET /{bucket}/{missing}` returns a NoSuchKey S3 XML error (HTTP 404).
async fn assert_s3_no_such_key(base: &str, bucket: &str, missing_key: &str) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build s3 client");
    let url = format!("{base}/{bucket}/{missing_key}");
    let response = client.get(&url).send().await.expect("missing-key send");
    assert_eq!(
        response.status(),
        StatusCode::NOT_FOUND,
        "GET on a missing key should return 404"
    );
    assert_eq!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/xml"),
        "S3 error body should be XML"
    );
    let body = response.text().await.expect("missing-key body");
    assert!(
        body.contains("<Code>NoSuchKey</Code>"),
        "missing key should map to the NoSuchKey S3 error code, got: {body}"
    );
    assert!(
        body.contains("<Error>") && body.contains("</Error>"),
        "S3 error should be an <Error> document, got: {body}"
    );
}



/// Deterministic pseudo-random bytes, matching `gateway_read.rs`.
fn deterministic_bytes(len: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len);
    for index in 0..len {
        let mixed = index.wrapping_mul(31) ^ index.rotate_left(5);
        bytes.push(mixed as u8);
    }
    bytes
}
