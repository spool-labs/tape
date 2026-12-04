//! End-to-end simnet verification of Tapedrive's production read topologies:
//! - Flow #1: Bare `Tapedrive::new(rpc, payer)` with `local_access_threshold == 0`
//!   (`put_object` -> `share` reader 1 -> `share` reader 2 [reads K0] -> `unshare` -> `delete_private_object`)
//! - Flow #2/#3: Non-delegate staked gateway + `local_access_threshold > 0`
//!   (hybrid `.with_gateway(url)` for unstaked owner & unstaked reader Bob across single-track
//!   `KeyKind::Name` and multi-chunk `KeyKind::Chunk` objects, raw gateway read with zero
//!   `x-tape-object-name` header on `KeyKind::Name`, `share` update, `unshare`, and `delete_private_object`)
//! - Flow #5: Staked peer mTLS + different reader's `ReadAuth` directly against storage nodes
//!   under `local_access_threshold > 0` (proving mTLS transport stake and `ReadAuth` tape auth are decoupled).

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::StatusCode;
use rpc_litesvm::LiteSvmRpc;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::spooler::VirtualGroup;
use tape_core::tape::TapeFlags;
use tape_core::track::types::{KeyKind, TrackFlags};
use tape_core::types::{BasisPoints, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::hash;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestGateway,
    run_simnet_test,
};
use tape_privacy::decrypt::payload::decrypt_payload_with_resolver;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::types::EncryptedLength;
use tape_protocol::Api;
use tape_protocol::api::{
    AUTHORIZATION_HEADER, ApiError, ReadAuth, format_authorization_header, slice_url,
};
use tape_sdk::config::{ReadOptions, WriteOptions};
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::TapeOperator;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::stream::manifest::MAX_TRACK_SIZE;
use tape_sdk::tapedrive::Tapedrive;

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const TARGET_GROUPS: u64 = 1;
const STORAGE_NODE_STAKE: u64 = 1_000;
const GATEWAY_STAKE: u64 = 2_000;
const ACCESS_THRESHOLD: u64 = 1;
const RESERVE_EPOCHS: u64 = 40;
const SHARE_TTL: Duration = Duration::from_secs(3600);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);

#[test]
fn read_topologies() {
    run_simnet_test(read_topologies_inner);
}

async fn read_topologies_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");
    let mut gateway =
        TestGateway::new(0, harness.chain().rpc().clone()).expect("build gateway fixture");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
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
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start storage nodes");

    {
        let scenario = harness.scenario();
        scenario
            .wait_nodes_healthy(HEALTH_TIMEOUT)
            .await
            .expect("storage nodes healthy");
        scenario
            .wait_nodes_active(&all, ACTIVE_TIMEOUT)
            .await
            .expect("storage nodes active");
        let epoch2 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 2");
        assert_eq!(epoch2, 2, "expected epoch 2");
    }

    // ========================================================================
    // Phase 1: Flow #1 — Bare `Tapedrive::new(rpc, payer)` with access_threshold == 0
    // ========================================================================
    flow_1_bare_direct_client(&harness).await;

    // ========================================================================
    // Transition: register + stake a non-delegate gateway, activate its stake,
    // and enforce `local_access_threshold > 0` across all storage nodes.
    // ========================================================================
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
            .wait_ingest_current(ACTIVE_TIMEOUT)
            .await
            .expect("storage nodes ingested gateway registration");
        harness
            .wait_gateway_known(&gateway, ACTIVE_TIMEOUT)
            .await
            .expect("storage nodes learned gateway peer");

        gateway.start().await.expect("start gateway");
        gateway
            .wait_healthy(GATEWAY_HEALTH_TIMEOUT)
            .await
            .expect("gateway healthy");

        let epoch3 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 3");
        assert!(epoch3 >= 3, "expected epoch >= 3, got {epoch3}");
        let epoch4 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 4");
        assert!(epoch4 > epoch3, "expected epoch > {epoch3}, got {epoch4}");

        scenario
            .advance_gateway_pool_ok(&gateway)
            .await
            .expect("advance gateway pool");
        scenario
            .wait_nodes_active(&all, ACTIVE_TIMEOUT)
            .await
            .expect("storage nodes active after gateway stake activation");
    }

    harness.stop_all().await.expect("stop storage nodes for threshold update");
    {
        let scenario = harness.scenario();
        scenario
            .set_access_threshold_many(&all, ACCESS_THRESHOLD)
            .await
            .expect("set storage-node access thresholds");
    }
    harness
        .start_nodes_with_retry(&all, 3, Duration::from_millis(200))
        .await
        .expect("restart gated storage nodes");
    {
        let scenario = harness.scenario();
        scenario
            .wait_nodes_healthy(HEALTH_TIMEOUT)
            .await
            .expect("restarted storage nodes healthy");
        scenario
            .wait_nodes_active(&all, ACTIVE_TIMEOUT)
            .await
            .expect("restarted storage nodes active");
    }
    wait_all_ingested(&harness, &gateway, VISIBILITY_TIMEOUT).await;

    // ========================================================================
    // Phase 2: Flow #2/#3 (Non-delegate staked gateway + threshold > 0)
    //        + Flow #5 (Staked peer mTLS + Bob's ReadAuth direct to nodes)
    // ========================================================================
    flows_2_3_and_5_gated_network(&harness, &gateway).await;

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop storage nodes");
}

/// Flow #1: Bare `Tapedrive::new(rpc, payer)` (NO `new_with_identity`, NO `.with_identity`)
/// works end-to-end when `local_access_threshold == 0`:
/// `put_object` -> `share` (reader 1) -> `share` (reader 2, reading K0) -> `unshare` -> `delete_private_object`.
async fn flow_1_bare_direct_client(harness: &SimnetHarness) {
    let rpc = harness.chain().rpc().clone();
    let payer = admin_payer(harness);

    // Strictly bare constructor — no mTLS identity, no `.with_identity(...)`.
    let client = Tapedrive::new(rpc.clone(), payer).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });
    assert!(
        client.identity.is_none(),
        "Flow #1 must exercise a bare Tapedrive::new client with no identity"
    );

    let tape_key = TapeKey::generate();
    let tape = tape_key.address();
    client
        .reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("bare client reserves tape");

    let payload = deterministic_bytes(32 * 1024);
    client
        .put_object(&tape_key, "notes/plan.bin", &payload, Some("application/octet-stream"))
        .await
        .expect("bare client puts private object");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Flow #1 object");

    let reader1 = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let reader2 = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    client
        .register_reader_key(&reader1)
        .await
        .expect("register reader 1 PQ key");
    client
        .register_reader_key(&reader2)
        .await
        .expect("register reader 2 PQ key");

    // First share creates K0.
    client
        .share(&tape_key, b"notes/", reader1.pubkey().address(), SHARE_TTL)
        .await
        .expect("bare client shares notes/ with reader 1");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested reader 1 share");

    // Second share MUST read existing PRIVATE keyring K0 and update it using auto-signed ReadAuth.
    client
        .share(&tape_key, b"notes/", reader2.pubkey().address(), SHARE_TTL)
        .await
        .expect("bare client adds reader 2 (reads + updates existing private K0)");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested reader 2 share");

    // Verify reader 2 can discover & decrypt via a bare read-only client + identity.
    let reader2_client = Tapedrive::new_read_only(rpc.clone()).with_identity(reader2.clone());
    let reader2_keys = reader2_client
        .decrypt_shares(&tape, &reader2)
        .await
        .expect("reader 2 decrypts share");
    assert_eq!(reader2_keys.len(), 1);
    let plain = read_private(&reader2_client, &reader2_keys[0], "notes/plan.bin")
        .await
        .expect("reader 2 reads notes/plan.bin");
    assert_eq!(plain, payload);

    // Bare client unshares reader 1 (reads K0, writes K1, commits CloseShare + RotateTapeKey).
    client
        .unshare(&tape_key, b"notes/", reader1.pubkey().address())
        .await
        .expect("bare client unshares reader 1");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested reader 1 unshare");

    // Reader 1 is cut off; reader 2 still has access.
    let reader1_client = Tapedrive::new_read_only(rpc).with_identity(reader1.clone());
    assert!(
        reader1_client
            .decrypt_shares(&tape, &reader1)
            .await
            .expect("reader 1 decrypt_shares")
            .is_empty(),
        "unshared reader 1 should have no active shares"
    );

    // Bare client deletes the private object (auto-attaches ReadAuth for catalog/proof if needed).
    client
        .delete_private_object(&tape_key, b"notes/plan.bin")
        .await
        .expect("bare client deletes private object");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Flow #1 delete");

    assert!(
        read_private(&reader2_client, &reader2_keys[0], "notes/plan.bin")
            .await
            .is_err(),
        "deleted object must no longer be readable"
    );
}

/// Flows #2/#3 (Non-delegate staked gateway + `local_access_threshold > 0`) and
/// Flow #5 (Staked peer mTLS + Bob's `ReadAuth` direct to storage nodes).
async fn flows_2_3_and_5_gated_network(harness: &SimnetHarness, gateway: &TestGateway) {
    let rpc = harness.chain().rpc().clone();
    let gw_url = gateway.base_url();

    // Unstaked owner builds hybrid client: reads via gateway, writes direct to storage nodes.
    let tape_key = TapeKey::generate();
    let tape = tape_key.address();
    let owner_kp = Arc::new(copy_keypair(tape_key.keypair()));
    let owner_hybrid = Tapedrive::new(rpc.clone(), admin_payer(harness))
        .with_identity(owner_kp.clone())
        .with_gateway(gw_url.clone())
        .expect("owner hybrid gateway")
        .with_write_options(WriteOptions {
            flags: TrackFlags::PRIVATE,
            ..WriteOptions::default()
        });

    // Prepare both a single-track (KeyKind::Name) payload and a multi-chunk (KeyKind::Chunk) payload
    // exceeding MAX_TRACK_SIZE so `put_object` creates a manifest + 2 chunk tracks.
    let small_plain = deterministic_bytes(32 * 1024);
    let large_plain = deterministic_bytes(MAX_TRACK_SIZE + 4 * 1024);
    let capacity = StorageUnits::from_bytes((small_plain.len() + large_plain.len()) as u64)
        + StorageUnits::mb(8);

    // Reserve a private tape WITHOUT setting any delegate on the gateway.
    let tape_account = owner_hybrid
        .reserve_with_flags(&tape_key, capacity, RESERVE_EPOCHS, TapeFlags::PRIVATE)
        .await
        .expect("owner reserves private tape");
    assert_eq!(
        tape_account.delegate,
        Address::default(),
        "gateway must NOT hold tape.delegate for Flows #2/#3"
    );

    let owner_read_key = tape_key
        .derive_read_key(&tape_account)
        .expect("derive owner read key")
        .expect("cassette yields read key");

    // Upload both objects through the hybrid client (writes go directly to storage nodes).
    let small_track_addr = owner_hybrid
        .put_object(
            &tape_key,
            "photos/small.bin",
            &small_plain,
            Some("application/octet-stream"),
        )
        .await
        .expect("owner uploads small private object");
    let large_manifest_addr = owner_hybrid
        .put_object(
            &tape_key,
            "photos/large.bin",
            &large_plain,
            Some("application/octet-stream"),
        )
        .await
        .expect("owner uploads multi-chunk private object");

    wait_all_ingested(harness, gateway, VISIBILITY_TIMEOUT).await;

    // Verify track shapes through the gateway catalog: small is coded Name, large has >= 2 coded Chunks.
    let small_track = owner_hybrid
        .get_track(&small_track_addr)
        .await
        .expect("owner fetches small track metadata via gateway");
    assert_eq!(small_track.key_kind_enum(), Some(KeyKind::Name));
    assert!(small_track.is_coded(), "small object should be a coded track");

    let large_manifest = owner_hybrid
        .get_track(&large_manifest_addr)
        .await
        .expect("owner fetches large manifest metadata via gateway");
    assert_eq!(large_manifest.key_kind_enum(), Some(KeyKind::Name));

    let stored_large = owner_read_key
        .encrypt_name(b"photos/large.bin")
        .expect("encrypt large name");
    let large_key_hash = hash(stored_large.as_bytes());
    let (all_tracks, _) = owner_hybrid
        .list_tracks_by_tape(&tape, None, 32)
        .await
        .expect("list tracks via gateway");
    let large_chunks: Vec<_> = all_tracks
        .iter()
        .filter(|t| t.key_kind_enum() == Some(KeyKind::Chunk) && t.key_hash == large_key_hash)
        .collect();
    assert!(
        large_chunks.len() >= 2,
        "large object must span multiple KeyKind::Chunk tracks, found {}",
        large_chunks.len()
    );
    assert!(
        large_chunks.iter().all(|t| t.is_coded()),
        "every chunk track should be coded"
    );

    // Verify direct unstaked read to storage nodes is rejected under `local_access_threshold > 0`
    // (both anonymous slice GET and unstaked owner mTLS SDK client!).
    assert_direct_slice_forbidden(harness, &small_track_addr, small_track.group, None)
        .await
        .expect("anonymous direct storage-node slice read should be forbidden");
    assert_direct_slice_forbidden(
        harness,
        &small_track_addr,
        small_track.group,
        Some(owner_kp.clone()),
    )
    .await
    .expect("unstaked owner direct storage-node slice read should be forbidden");

    let unstaked_direct_owner = Tapedrive::new_with_identity(rpc.clone(), owner_kp.clone())
        .expect("unstaked direct owner client");
    assert!(
        is_forbidden(&read_private(&unstaked_direct_owner, &owner_read_key, "photos/small.bin").await),
        "unstaked owner direct SDK read must be rejected when local_access_threshold > 0"
    );

    // Unstaked owner shares `photos/` with unstaked reader Bob, then adds Carol
    // (proving existing private K0 read + update works end-to-end through the non-delegate gateway).
    let bob_kp = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let bob_addr = bob_kp.pubkey().address();
    let carol_kp = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let carol_addr = carol_kp.pubkey().address();

    owner_hybrid
        .register_reader_key(&bob_kp)
        .await
        .expect("register Bob PQ key");
    owner_hybrid
        .register_reader_key(&carol_kp)
        .await
        .expect("register Carol PQ key");

    owner_hybrid
        .share(&tape_key, b"photos/", bob_addr, SHARE_TTL)
        .await
        .expect("owner shares photos/ with Bob through hybrid gateway client");
    wait_all_ingested(harness, gateway, VISIBILITY_TIMEOUT).await;

    owner_hybrid
        .share(&tape_key, b"photos/", carol_addr, SHARE_TTL)
        .await
        .expect("owner adds Carol to photos/ (reads + updates K0 via gateway)");
    wait_all_ingested(harness, gateway, VISIBILITY_TIMEOUT).await;

    // Owner reads back both small (KeyKind::Name) and large (KeyKind::Chunk) objects via gateway.
    assert_eq!(
        read_private(&owner_hybrid, &owner_read_key, "photos/small.bin")
            .await
            .expect("owner reads small object via gateway"),
        small_plain
    );
    assert_eq!(
        read_private(&owner_hybrid, &owner_read_key, "photos/large.bin")
            .await
            .expect("owner reads large multi-chunk object via gateway"),
        large_plain
    );

    // Unstaked reader Bob uses `Tapedrive::new_read_only(rpc).with_identity(bob).with_gateway(gw_url)`.
    let bob_hybrid = Tapedrive::new_read_only(rpc.clone())
        .with_identity(bob_kp.clone())
        .with_gateway(gw_url.clone())
        .expect("bob hybrid gateway");

    let bob_keys = bob_hybrid
        .decrypt_shares(&tape, &bob_kp)
        .await
        .expect("Bob decrypts shares via non-delegate gateway");
    assert_eq!(bob_keys.len(), 1);
    let bob_key = &bob_keys[0];
    assert!(bob_key.is_folder());
    assert_eq!(bob_key.plain_path(), b"photos");

    assert_eq!(
        read_private(&bob_hybrid, bob_key, "photos/small.bin")
            .await
            .expect("Bob reads KeyKind::Name object via non-delegate gateway"),
        small_plain
    );
    assert_eq!(
        read_private(&bob_hybrid, bob_key, "photos/large.bin")
            .await
            .expect("Bob reads multi-chunk KeyKind::Chunk object via non-delegate gateway"),
        large_plain
    );

    // Raw gateway HTTP request for the `KeyKind::Name` track succeeds with ONLY
    // `Authorization: Tapedrive <bob_auth>` and ZERO `x-tape-object-name` header!
    let http = reqwest::Client::new();
    let raw_url = format!("{gw_url}/object/{small_track_addr}");

    let unauthed = http.get(&raw_url).send().await.expect("unauthed raw gateway get");
    assert_eq!(
        unauthed.status(),
        StatusCode::FORBIDDEN,
        "unauthenticated raw gateway request for private track must be 403"
    );

    let bob_auth = ReadAuth::issue_default(&bob_kp, tape);
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static(AUTHORIZATION_HEADER),
        HeaderValue::from_str(&format_authorization_header(&bob_auth)).expect("auth header"),
    );
    let raw_opened = http
        .get(&raw_url)
        .headers(headers)
        .send()
        .await
        .expect("raw gateway get with Bob ReadAuth and no x-tape-object-name");
    assert_eq!(
        raw_opened.status(),
        StatusCode::OK,
        "raw gateway GET /object/<KeyKind::Name> must succeed with Bob's ReadAuth and NO x-tape-object-name header"
    );
    let raw_stored = raw_opened.bytes().await.expect("raw gateway bytes");
    let mut raw_plain = Vec::new();
    decrypt_payload_with_resolver(
        |index| bob_key.content_key_for(b"photos/small.bin", index),
        raw_stored.as_ref(),
        EncryptedLength(raw_stored.len() as u64),
        &mut raw_plain,
    )
    .expect("Bob decrypts raw gateway response");
    assert_eq!(raw_plain, small_plain);

    // Also verify Bob cannot bypass the gateway directly against storage nodes (unstaked mTLS).
    let bob_direct = Tapedrive::new_with_identity(rpc.clone(), bob_kp.clone())
        .expect("bob direct client");
    assert!(
        is_forbidden(&read_private(&bob_direct, bob_key, "photos/small.bin").await),
        "unstaked Bob direct storage-node read must be rejected under local_access_threshold > 0"
    );

    // ========================================================================
    // Flow #5: Staked peer mTLS + Bob's ReadAuth directly against storage nodes
    // while `local_access_threshold > 0`!
    //
    // Use the staked gateway's TLS keypair: it satisfies `StakedPeer` (stake 2000 >= 1),
    // is NOT an `ActivePeer` (holds zero storage spools), is NOT the tape owner/delegate,
    // and is NOT Bob.
    // ========================================================================
    let staked_peer_tls = Arc::new(copy_keypair(gateway.tls_keypair()));

    // Without Bob's ReadAuth, the staked peer's own mTLS identity is rejected on private tracks
    // (proving it is NOT bypassing private checks as a group peer or delegate!).
    let staked_without_bob_auth =
        Tapedrive::new_with_identity(rpc.clone(), staked_peer_tls.clone())
            .expect("staked peer direct client");
    assert!(
        is_forbidden(
            &read_private(&staked_without_bob_auth, bob_key, "photos/small.bin").await
        ),
        "staked peer mTLS without Bob's ReadAuth must be refused on private track"
    );

    // With Bob's ReadAuth attached via ReadOptions, the SAME staked peer mTLS client reads
    // BOTH KeyKind::Name (`photos/small.bin`) and KeyKind::Chunk (`photos/large.bin`) directly
    // from storage nodes under `local_access_threshold > 0`!
    let staked_with_bob_auth = Tapedrive::new_with_identity(rpc.clone(), staked_peer_tls)
        .expect("staked peer direct client with Bob auth")
        .with_read_options(ReadOptions {
            read_auth: Some(ReadAuth::issue_default(&bob_kp, tape)),
            ..ReadOptions::default()
        });
    assert_eq!(
        read_private(&staked_with_bob_auth, bob_key, "photos/small.bin")
            .await
            .expect("Flow #5: staked mTLS + Bob ReadAuth reads KeyKind::Name direct from nodes"),
        small_plain
    );
    assert_eq!(
        read_private(&staked_with_bob_auth, bob_key, "photos/large.bin")
            .await
            .expect("Flow #5: staked mTLS + Bob ReadAuth reads KeyKind::Chunk direct from nodes"),
        large_plain
    );

    // ========================================================================
    // Back to Flow #2/#3: Owner calls `unshare` and `delete_private_object`
    // through the same hybrid `.with_gateway(gw_url)` client!
    // ========================================================================
    owner_hybrid
        .unshare(&tape_key, b"photos/", bob_addr)
        .await
        .expect("owner unshares Bob through hybrid gateway client");
    wait_all_ingested(harness, gateway, VISIBILITY_TIMEOUT).await;

    // Bob is immediately cut off on gateway reads and share discovery.
    assert!(
        bob_hybrid
            .decrypt_shares(&tape, &bob_kp)
            .await
            .expect("Bob decrypt_shares after unshare")
            .is_empty(),
        "Bob should have no active shares after unshare"
    );
    assert!(
        is_forbidden(&read_private(&bob_hybrid, bob_key, "photos/small.bin").await),
        "Bob must be cut off from photos/small.bin via gateway after unshare"
    );

    let fresh_bob_auth = ReadAuth::issue_default(&bob_kp, tape);
    let mut post_unshare_headers = HeaderMap::new();
    post_unshare_headers.insert(
        HeaderName::from_static(AUTHORIZATION_HEADER),
        HeaderValue::from_str(&format_authorization_header(&fresh_bob_auth)).expect("auth header"),
    );
    let raw_refused = http
        .get(&raw_url)
        .headers(post_unshare_headers)
        .send()
        .await
        .expect("raw gateway get after unshare");
    assert_eq!(
        raw_refused.status(),
        StatusCode::FORBIDDEN,
        "raw gateway GET with Bob's ReadAuth must be 403 after unshare"
    );

    // Carol (still shared) can still decrypt her updated K1 keyring and read via gateway.
    let carol_hybrid = Tapedrive::new_read_only(rpc)
        .with_identity(carol_kp.clone())
        .with_gateway(gw_url)
        .expect("carol hybrid gateway");
    let carol_keys = carol_hybrid
        .decrypt_shares(&tape, &carol_kp)
        .await
        .expect("Carol decrypts shares after Bob's unshare");
    assert_eq!(carol_keys.len(), 1);
    assert_eq!(
        read_private(&carol_hybrid, &carol_keys[0], "photos/small.bin")
            .await
            .expect("Carol still reads photos/small.bin via gateway"),
        small_plain
    );

    // Owner deletes `photos/small.bin` through the same hybrid gateway client.
    owner_hybrid
        .delete_private_object(&tape_key, b"photos/small.bin")
        .await
        .expect("owner deletes private object through hybrid gateway client");
    wait_all_ingested(harness, gateway, VISIBILITY_TIMEOUT).await;

    assert!(
        read_private(&owner_hybrid, &owner_read_key, "photos/small.bin")
            .await
            .is_err(),
        "deleted private object must no longer be readable via gateway"
    );
}

async fn read_private<Cluster: Api>(
    client: &Tapedrive<LiteSvmRpc, Cluster>,
    read_key: &ReadKey,
    name: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let mut plain = Vec::new();
    client
        .get_private_object_into(read_key, name.as_bytes(), &mut plain)
        .await?;
    Ok(plain)
}

fn is_forbidden<T>(result: &Result<T, TapedriveError>) -> bool {
    let Err(TapedriveError::Peer(ApiError::ServerError { status, .. })) = result else {
        return false;
    };
    *status == StatusCode::FORBIDDEN.as_u16()
}

async fn assert_direct_slice_forbidden(
    harness: &SimnetHarness,
    track: &Address,
    group: VirtualGroup,
    client_identity: Option<Arc<CryptoKeypair>>,
) -> anyhow::Result<()> {
    let scenario = harness.scenario();
    let system = scenario.read_system().await?;
    let live_group = system
        .live_group(group)
        .map_err(|_| anyhow::anyhow!("no spool group is live"))?;
    let group_account = scenario.read_group(system.current_epoch, live_group).await?;
    let (position, owner) = group_account
        .spools
        .iter()
        .enumerate()
        .find_map(|(position, spool)| {
            (spool.node != Address::default()).then_some((position, spool.node))
        })
        .expect("group has at least one assigned spool");
    let owner_node = harness
        .nodes()
        .iter()
        .find(|node| {
            node.is_running() && Address::from(scenario.node_address(node.id())) == owner
        })
        .expect("assigned owner node is running");
    let spool = group.spool_at(position);

    let builder = reqwest::Client::builder().timeout(Duration::from_secs(5));
    let builder = match client_identity {
        Some(identity) => {
            tape_peer_tls::apply_pinned_tls_with_identity(builder, owner_node.tls_pubkey(), &identity)
                .expect("pinned mtls")
        }
        None => tape_peer_tls::apply_pinned_tls(builder, owner_node.tls_pubkey())
            .expect("anonymous pinned tls"),
    };
    let client = builder.build().expect("direct client build");
    let response = client
        .get(format!(
            "{}{}",
            owner_node.base_url(),
            slice_url(&track.to_string(), spool)
        ))
        .send()
        .await?;

    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "unstaked storage-node slice read should be blocked by local_access_threshold"
    );
    Ok(())
}

async fn wait_all_ingested(harness: &SimnetHarness, gateway: &TestGateway, timeout: Duration) {
    let tip = harness.chain().current_slot().await.expect("current_slot");
    let target = tip + 1;
    harness
        .wait_ingest_slot(target, timeout)
        .await
        .expect("storage nodes ingested slot");
    let start = Instant::now();
    loop {
        let dispatched = gateway.context().ingest.progress().last_dispatched_slot();
        if dispatched >= target {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "gateway did not ingest slot {target} within {timeout:?} (last_dispatched={dispatched})"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn admin_payer(harness: &SimnetHarness) -> CryptoKeypair {
    CryptoKeypair::from_solana_keypair(harness.admin()).expect("convert admin payer")
}

fn copy_keypair(kp: &CryptoKeypair) -> CryptoKeypair {
    CryptoKeypair::from_keypair_bytes(kp.to_keypair_bytes()).expect("copy keypair")
}

fn deterministic_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| {
            let mixed = i.wrapping_mul(31) ^ i.rotate_left(5);
            mixed as u8
        })
        .collect()
}
