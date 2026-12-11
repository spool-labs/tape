//! End-to-end simnet verification of on-chain permissions (`Permission` PDAs), signed encrypted
//! keyring tracks (`KeyKind::Share`), forward-secret revocation (`encryption_index`),
//! immutable tape sharing, lifecycle invalidation (`RewindTape`, `RenewTape`, `CloseTape` +
//! re-reserve, permissionless stale/expired `ClosePermission`), and delegate rotation/revocation.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Response, StatusCode};
use rpc_litesvm::LiteSvmRpc;
use solana_keypair::Keypair;
use solana_signer::Signer;
use tape_api::instruction::{build_close_permission_ix, build_create_permission_ix};
use tape_api::program::tapedrive::{permission_pda, reader_pda, TrackAddress};
use tape_api::state::{Tape, READER_ALG_MLKEM768};
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::share::keyring_key_hash;
use tape_core::tape::TapeFlags;
use tape_core::track::types::{KeyKind, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair as CryptoKeypair, Pubkey};
use tape_crypto::hash::hash;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, SimnetScenario, TAPENET_GROUP_SIZE,
    TestGateway, run_simnet_test,
};
use tape_peer_http::HybridApi;
use tape_privacy::decrypt::payload::decrypt_payload_with_resolver;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_privacy::share::keyring::decrypt_keyring_as_reader;
use tape_privacy::share::reader_mlkem_encapsulation_key;
use tape_protocol::api::{
    format_authorization_header, with_object_name, ApiError, FindTrackVersion, ReadAuth,
    AUTHORIZATION_HEADER,
};
use tape_rpc::{InstructionError, Rpc, RpcError, TransactionError};
use tape_sdk::config::{ReadOptions, WriteOptions};
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::{TapeDelegate, TapeOperator};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::{ListObjectsQuery, ListedObject};
use tape_sdk::tape::ShareInfo;
use tape_sdk::tapedrive::Tapedrive;
use tape_store::ops::TapeOps;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(3600);
const REQUEST_TTL: Duration = Duration::from_secs(60);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
const GATEWAY_HEALTH_TIMEOUT: Duration = Duration::from_secs(180);
const RESERVE_EPOCHS: u64 = 40;
const SEPARATOR: &[u8] = b"/";
/// Funded third-party wallets for write-refusal and permissionless stale-share cleanup
const WALLET_LAMPORTS: u64 = 1_000_000_000;

const FOLDER: &str = "photos/";
const NOTE_NAME: &str = "photos/note.txt";
const FILM_NAME: &str = "photos/film.bin";
const NESTED_NAME: &str = "photos/2024/a.jpg";
const LATER_NAME: &str = "photos/later.txt";
const OUTSIDE_NAME: &str = "notes/plan.txt";
const PLANTED_NAME: &str = "photos/planted.jpg";

const NOTE: &[u8] = b"a short note";
const LATER: &[u8] = b"a note added after the share";

type Client = Tapedrive<LiteSvmRpc, HybridApi>;

/// The tracks of the owner's writes that Scenario 1 accesses by address
struct Tracks {
    film: Address,
    nested: Address,
    outside: Address,
}

/// A reader that tries to write: signs with its reader key and encrypts with its decrypted `ReadKey`
struct ShareHolder {
    signer: CryptoKeypair,
    read_key: ReadKey,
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

    fn derive_read_key(&self, _tape: &Tape) -> Result<Option<ReadKey>, PrivacyError> {
        Ok(Some(self.read_key.clone()))
    }
}

/// Full end-to-end simnet coverage of all on-chain share scenarios:
/// 1. File & folder sharing (hybrid PQ coded keyrings), zero `.share` files, direct mTLS + gateway
/// 2. Selective revocation across multiple scopes (`photos/` and `taxes/`) + aborted `Prepare` (`NoSpace`)
/// 3. Immutable tape share + unshare without deleting `K_prev`
/// 4. `RewindTape`, `RenewTape`, `CloseTape` + re-reserve invalidation + permissionless stale/expired `ClosePermission`
/// 5. Pure on-chain `set_tape_delegate` / `revoke_tape_delegate` cut-off and `Permission` PDA survival
/// 6. Post-quantum `Reader` PDA lifecycle: fail-closed unregistered share, idempotent re-register,
///    PQ share/read/unshare, and `close_reader` rent refund to fee payer + DoS resistance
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
    gateway
        .enable_s3_writes("AKIAEXAMPLESHARE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYSHAREKEY")
        .expect("enable gateway delegate signer");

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
    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    start_gateway(&harness, &mut gateway).await;

    // Scenario 1: file & folder sharing (inline + coded keyrings), direct mTLS + gateway
    scenario_file_folder_and_coded_keyring(&scenario, &owner, &writer, &gateway).await;

    // Scenario 2: selective revocation across multiple scopes + aborted Prepare (NoSpace)
    scenario_selective_revoke_and_aborted_prepare(&scenario, &owner, &writer).await;

    // Scenario 3: immutable tape share + unshare succeeds without deleting K_prev
    scenario_immutable_tape_share_unshare(&scenario, &owner, &writer).await;

    // Scenario 5: delegate rotation & revocation (run before epoch advances in Scenario 4)
    scenario_delegate_rotation_and_revocation(&scenario, &owner, &writer).await;

    // Scenario 6: PQ Reader PDA lifecycle (fail-closed, idempotent upsert, rent refund, DoS resistance)
    scenario_pq_reader_lifecycle(&scenario, &owner, &writer).await;

    // Scenario 4: RewindTape, RenewTape, CloseTape + re-reserve & permissionless ClosePermission
    scenario_lifecycle_invalidation_and_permissionless_close(
        &scenario,
        &owner,
        &writer,
        epoch_timeout,
    )
    .await;

    gateway.stop().await.expect("stop gateway");
    harness.stop_all().await.expect("stop runtimes");
}

// ============================================================================
// Scenario 1: File & folder sharing (inline & coded keyrings), mTLS + gateway
// ============================================================================

async fn scenario_file_folder_and_coded_keyring(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
    gateway: &TestGateway,
) {
    let bucket = TapeKey::generate();
    let tape = bucket.address();
    let tape_account = owner
        .reserve(&bucket, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve bucket tape");
    owner
        .set_tape_delegate(&bucket, Address::from(gateway.authority()))
        .await
        .expect("delegate bucket to gateway");
    let owner_key = bucket
        .derive_read_key(&tape_account)
        .expect("derive the read key")
        .expect("a cassette gives a read key");

    let tracks = write_files(writer, &bucket).await;
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the writes");

    let alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let alice_addr = alice.pubkey().address();
    let stranger = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));

    // Share `photos/` with Alice (hybrid PQ coded keyring track)
    let bucket_op = paying_operator(scenario, &bucket);
    bucket_op
        .register_reader(&alice)
        .await
        .expect("register Alice PQ key");
    let alice_folder_share = bucket_op
        .share(&bucket, FOLDER.as_bytes(), alice_addr, SHARE_TTL)
        .await
        .expect("share folder with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Alice's folder share");

    // Verify hybrid PQ keyring track properties on the cluster:
    // a 1-reader ML-KEM-768 + X25519 keyring is ~1,580 B > MAX_INLINE_WRITE (1,024 B),
    // so it is stored as a coded certified track.
    let k0_hash = keyring_key_hash(alice_folder_share.key_hash, 0);
    let k0_track = owner
        .find_track(&tape, k0_hash, KeyKind::Share, FindTrackVersion::Latest)
        .await
        .expect("find keyring track");
    assert!(
        !k0_track.is_inline(),
        "single-reader hybrid PQ keyring (~1,580 B > MAX_INLINE_WRITE) should be a coded track (size={})",
        k0_track.size.to_bytes()
    );
    let k0_certified = scenario
        .wait_for_certified_track(&k0_track.address(), VISIBILITY_TIMEOUT)
        .await
        .expect("keyring track should certify via block");
    assert!(k0_certified.is_certified(), "keyring track should be certified");
    assert!(k0_track.is_private(), "keyring track must carry TrackFlags::PRIVATE");

    // Verify share listing endpoints (by tape and by reader)
    let by_tape = owner.list_shared(&tape).await.expect("list shares by tape");
    assert!(by_tape.contains(&alice_folder_share));
    let by_reader = owner
        .list_shared_with(&alice_addr)
        .await
        .expect("list shares by reader");
    assert!(by_reader.contains(&alice_folder_share));

    // Stranger cannot fetch or decrypt Alice's share
    let stranger_client = scenario.reader_sdk(stranger.clone()).expect("stranger sdk");
    assert!(
        stranger_client
            .decrypt_share(&alice_folder_share, &stranger)
            .await
            .is_err(),
        "stranger must not decrypt Alice's share"
    );

    // Alice discovers and decrypts her share directly from Solana + nodes (zero `.share` files)
    let alice_client = scenario.reader_sdk(alice.clone()).expect("alice sdk");
    let alice_keys = alice_client
        .decrypt_shares(&tape, &alice)
        .await
        .expect("Alice decrypts her on-chain shares");
    assert_eq!(alice_keys.len(), 1);
    let folder_key = &alice_keys[0];
    assert!(folder_key.is_folder());
    assert_eq!(folder_key.plain_path(), b"photos");

    assert_folder_listing(&alice_client, folder_key).await;
    assert_folder_reads(&alice_client, folder_key, &tracks).await;
    assert_writes_refused(scenario, owner, &alice, folder_key).await;

    // A file written AFTER the share is readable seamlessly under the folder share
    writer
        .put_object(&bucket, LATER_NAME, LATER, Some("text/plain"))
        .await
        .expect("write file after share");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested later write");
    let (_, later) = read_private(&alice_client, folder_key, LATER_NAME)
        .await
        .expect("read file added after share");
    assert_eq!(later, LATER);

    assert_outside_closed(&alice_client, folder_key, &owner_key, &tracks).await;

    // Single-file share with Carol
    let carol = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    bucket_op
        .register_reader(&carol)
        .await
        .expect("register Carol PQ key");
    let carol_share = bucket_op
        .share(&bucket, FILM_NAME.as_bytes(), carol.pubkey().address(), SHARE_TTL)
        .await
        .expect("share single file with Carol");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Carol's file share");
    let carol_client = scenario.reader_sdk(carol.clone()).expect("carol sdk");
    let carol_key = carol_client
        .decrypt_share(&carol_share, &carol)
        .await
        .expect("Carol decrypts file share");
    assert_file_share(&carol_client, &carol_key, folder_key, &tracks).await;

    // Gateway read via `Authorization: Tapedrive <ReadAuth>`
    wait_tape_known(gateway, tape).await;
    assert_gateway_read(gateway, folder_key, &alice, &alice_client, &owner_key, &tracks).await;

    // Coded keyring (10 readers > inline threshold -> coded erasure-coded track)
    let many_tape_key = TapeKey::generate();
    let many_tape = many_tape_key.address();
    owner
        .reserve(&many_tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve coded-keyring tape");
    let shared_payload = b"payload protected by a coded keyring with ten readers".to_vec();
    writer
        .put_object(&many_tape_key, "team/handbook.txt", &shared_payload, Some("text/plain"))
        .await
        .expect("write team handbook");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested team handbook");

    let many_op = paying_operator(scenario, &many_tape_key);
    let mut team_readers = Vec::with_capacity(10);
    let mut last_share = None;
    for _ in 0..10 {
        let member = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
        many_op
            .register_reader(&member)
            .await
            .expect("register team member PQ key");
        let info = many_op
            .share(&many_tape_key, b"team/", member.pubkey().address(), SHARE_TTL)
            .await
            .expect("share team folder with member");
        scenario
            .harness
            .wait_ingest_current(VISIBILITY_TIMEOUT)
            .await
            .expect("nodes ingested team member share");
        last_share = Some(info);
        team_readers.push(member);
    }

    let scope_hash = last_share.expect("at least one share").key_hash;
    let coded_k_hash = keyring_key_hash(scope_hash, 0);
    let coded_track = owner
        .find_track(&many_tape, coded_k_hash, KeyKind::Share, FindTrackVersion::Latest)
        .await
        .expect("find coded keyring track");
    assert!(
        !coded_track.is_inline(),
        "10-reader keyring should spill into a coded track (size={})",
        coded_track.size.to_bytes()
    );
    let coded_certified = scenario
        .wait_for_certified_track(&coded_track.address(), VISIBILITY_TIMEOUT)
        .await
        .expect("coded keyring track should certify via block");
    assert!(coded_certified.is_certified(), "coded keyring track must be certified");

    // First and last member both decrypt the coded keyring and read `team/handbook.txt`
    for idx in [0usize, 9usize] {
        let member = &team_readers[idx];
        let member_client = scenario.reader_sdk(member.clone()).expect("member sdk");
        let keys = member_client
            .decrypt_shares(&many_tape, member)
            .await
            .expect("member decrypts coded keyring");
        assert_eq!(keys.len(), 1);
        let (_, plain) = read_private(&member_client, &keys[0], "team/handbook.txt")
            .await
            .expect("member reads handbook");
        assert_eq!(plain, shared_payload);
    }
}

// ============================================================================
// Scenario 2: Selective revocation across multiple scopes + aborted Prepare
// ============================================================================

async fn scenario_selective_revoke_and_aborted_prepare(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
) {
    let tape_key = TapeKey::generate();
    let tape = tape_key.address();
    let tape_v0 = owner
        .reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve multi-scope tape");

    let photo_a = vec![0x11u8; 32 * 1024];
    let photo_b = vec![0x22u8; 32 * 1024];
    let tax_2026 = b"2026 tax return".to_vec();
    let tax_2027 = b"2027 tax return".to_vec();

    writer
        .put_object(&tape_key, "photos/a.jpg", &photo_a, Some("image/jpeg"))
        .await
        .expect("write photos/a.jpg");
    writer
        .put_object(&tape_key, "taxes/2026.txt", &tax_2026, Some("text/plain"))
        .await
        .expect("write taxes/2026.txt");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested initial multi-scope files");

    let alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let dave = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));

    let tape_op = paying_operator(scenario, &tape_key);
    tape_op
        .register_reader(&alice)
        .await
        .expect("register Alice PQ key");
    tape_op
        .register_reader(&bob)
        .await
        .expect("register Bob PQ key");
    tape_op
        .register_reader(&dave)
        .await
        .expect("register Dave PQ key");
    let alice_share = tape_op
        .share(&tape_key, b"photos/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share photos/ with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Alice's share");
    let bob_share = tape_op
        .share(&tape_key, b"photos/", bob.pubkey().address(), SHARE_TTL)
        .await
        .expect("share photos/ with Bob");
    let dave_share = tape_op
        .share(&tape_key, b"taxes/", dave.pubkey().address(), SHARE_TTL)
        .await
        .expect("share taxes/ with Dave");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested multi-scope shares");

    // Snapshot Bob's and Dave's on-chain Permission PDA bytes before Alice is revoked
    let rpc = scenario.harness.chain().rpc();
    let bob_pda_before = rpc
        .get_account(&bob_share.address)
        .await
        .expect("Bob's Permission PDA exists before revoke");
    let dave_pda_before = rpc
        .get_account(&dave_share.address)
        .await
        .expect("Dave's Permission PDA exists before revoke");

    let alice_client = scenario.reader_sdk(alice.clone()).expect("alice sdk");
    let bob_client = scenario.reader_sdk(bob.clone()).expect("bob sdk");
    let dave_client = scenario.reader_sdk(dave.clone()).expect("dave sdk");

    let alice_key_v0 = alice_client
        .decrypt_share(&alice_share, &alice)
        .await
        .expect("Alice decrypts K0");
    let bob_key_v0 = bob_client
        .decrypt_share(&bob_share, &bob)
        .await
        .expect("Bob decrypts K0");
    let dave_key_v0 = dave_client
        .decrypt_share(&dave_share, &dave)
        .await
        .expect("Dave decrypts K0");

    assert_eq!(read_private(&alice_client, &alice_key_v0, "photos/a.jpg").await.unwrap().1, photo_a);
    assert_eq!(read_private(&bob_client, &bob_key_v0, "photos/a.jpg").await.unwrap().1, photo_a);
    assert_eq!(read_private(&dave_client, &dave_key_v0, "taxes/2026.txt").await.unwrap().1, tax_2026);

    // Revoke Alice from `photos/` (Prepare -> Commit -> Cleanup)
    tape_op
        .unshare(&tape_key, b"photos/", alice.pubkey().address())
        .await
        .expect("unshare Alice from photos/");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Alice's revocation");

    // Verify on-chain state: encryption_index bumped 0 -> 1, Alice's PDA closed, Bob/Dave PDAs untouched
    let tape_v1 = owner.get_tape(&tape).await.expect("tape after revoke");
    assert_eq!(tape_v1.encryption_index, 1, "encryption_index must advance to 1");
    assert!(
        matches!(rpc.get_account(&alice_share.address).await, Err(RpcError::AccountNotFound(_))),
        "Alice's Permission PDA must be closed on Solana"
    );
    let bob_pda_after = rpc
        .get_account(&bob_share.address)
        .await
        .expect("Bob's Permission PDA must remain open");
    let dave_pda_after = rpc
        .get_account(&dave_share.address)
        .await
        .expect("Dave's Permission PDA must remain open");
    assert_eq!(bob_pda_after.data, bob_pda_before.data, "Bob's Permission PDA must be untouched");
    assert_eq!(dave_pda_after.data, dave_pda_before.data, "Dave's Permission PDA must be untouched");

    // Write new post-revoke files (encrypted at encryption_index = 1)
    let photo_b_track = writer
        .put_object(&tape_key, "photos/b.jpg", &photo_b, Some("image/jpeg"))
        .await
        .expect("write photos/b.jpg at index 1");
    writer
        .put_object(&tape_key, "taxes/2027.txt", &tax_2027, Some("text/plain"))
        .await
        .expect("write taxes/2027.txt at index 1");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested post-revoke files");

    // 1. Alice is denied by honest nodes on both old and new files and on K1
    assert!(
        is_refused(&read_private(&alice_client, &alice_key_v0, "photos/a.jpg").await),
        "honest nodes must deny revoked Alice on old file"
    );
    assert!(
        is_refused(&read_private(&alice_client, &alice_key_v0, "photos/b.jpg").await),
        "honest nodes must deny revoked Alice on new file"
    );
    assert!(
        alice_client.decrypt_share(&alice_share, &alice).await.is_err(),
        "Alice cannot fetch or decrypt K1"
    );

    // 2. Even handed raw K1 bytes and raw ciphertext of photos/b.jpg directly (malicious node),
    //    Alice cannot decrypt K1 or a single byte of photos/b.jpg
    let operator = operator_client(scenario, &tape_key);
    let k1_photos_hash = keyring_key_hash(bob_share.key_hash, 1);
    let k1_photos_track = owner
        .find_track(&tape, k1_photos_hash, KeyKind::Share, FindTrackVersion::Latest)
        .await
        .expect("find K1 for photos/");
    let raw_k1 = operator
        .read(&k1_photos_track.address())
        .await
        .expect("owner reads raw K1 bytes");
    assert!(
        decrypt_keyring_as_reader(
            &raw_k1,
            &alice,
            tape,
            tape_v1.id.as_u64(),
            tape_v1.rewind_count,
            1,
            bob_share.key_hash,
            tape_v1.authority,
            tape_v1.delegate,
        )
        .is_err(),
        "revoked Alice must not decrypt K1 even when given raw K1 bytes"
    );

    let raw_photo_b = operator
        .read(&photo_b_track)
        .await
        .expect("owner reads raw ciphertext of photos/b.jpg");
    let mut leaked = Vec::new();
    let decrypt_res = decrypt_payload_with_resolver(
        |index| alice_key_v0.content_key_for(b"photos/b.jpg", index),
        raw_photo_b.as_slice(),
        EncryptedLength(raw_photo_b.len() as u64),
        &mut leaked,
    );
    assert!(
        matches!(decrypt_res, Err(PrivacyError::UnknownEncryptionIndex { index: 1 })),
        "Alice's v0 key must reject index-1 ciphertext with UnknownEncryptionIndex: {decrypt_res:?}"
    );
    assert!(leaked.is_empty(), "failed decrypt must emit zero plaintext");

    // 3. Bob seamlessly reads BOTH pre-revoke (index 0) and post-revoke (index 1) files
    let bob_keys_v1 = bob_client
        .decrypt_shares(&tape, &bob)
        .await
        .expect("Bob decrypts updated K1");
    assert_eq!(bob_keys_v1.len(), 1);
    let bob_key_v1 = &bob_keys_v1[0];
    assert_eq!(bob_key_v1.encryption_index(), 1);
    assert_eq!(read_private(&bob_client, bob_key_v1, "photos/a.jpg").await.unwrap().1, photo_a);
    assert_eq!(read_private(&bob_client, bob_key_v1, "photos/b.jpg").await.unwrap().1, photo_b);

    // 4. Dave's unrelated `taxes/` scope was rebuilt via OwnerEncryptedKeyringKey and stays readable
    let dave_keys_v1 = dave_client
        .decrypt_shares(&tape, &dave)
        .await
        .expect("Dave decrypts rebuilt K1 for taxes/");
    assert_eq!(dave_keys_v1.len(), 1);
    let dave_key_v1 = &dave_keys_v1[0];
    assert_eq!(dave_key_v1.encryption_index(), 1);
    assert_eq!(read_private(&dave_client, dave_key_v1, "taxes/2026.txt").await.unwrap().1, tax_2026);
    assert_eq!(read_private(&dave_client, dave_key_v1, "taxes/2027.txt").await.unwrap().1, tax_2027);

    // Verify tape_v0 was at encryption_index 0 before revoke
    assert_eq!(tape_v0.encryption_index, 0);

    // 5. Aborted `Prepare` (`NoSpace` on a tight-capacity tape) leaves Solana untouched & K0 intact
    let tight_key = TapeKey::generate();
    let tight_tape = tight_key.address();
    owner
        .reserve(&tight_key, StorageUnits::mb(1), RESERVE_EPOCHS)
        .await
        .expect("reserve tight-capacity tape");
    let tight_doc = b"important doc on a full tape".to_vec();
    writer
        .put_object(&tight_key, "docs/a.txt", &tight_doc, Some("text/plain"))
        .await
        .expect("write docs/a.txt");
    let tight_op = paying_operator(scenario, &tight_key);
    let tight_alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let tight_bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    tight_op
        .register_reader(&tight_alice)
        .await
        .expect("register tight Alice PQ key");
    tight_op
        .register_reader(&tight_bob)
        .await
        .expect("register tight Bob PQ key");
    let tight_alice_share = tight_op
        .share(&tight_key, b"docs/", tight_alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share tight docs/ with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested tight Alice share");
    let tight_bob_share = tight_op
        .share(&tight_key, b"docs/", tight_bob.pubkey().address(), SHARE_TTL)
        .await
        .expect("share tight docs/ with Bob");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested tight shares");

    // Fill the remaining capacity so `K1` cannot fit on the tape
    let before_fill = owner.get_tape(&tight_tape).await.expect("tight tape state");
    let remaining = before_fill
        .capacity
        .to_bytes()
        .saturating_sub(before_fill.used.to_bytes());
    assert!(remaining > 64, "expected free space to fill");
    let filler = vec![0xABu8; (remaining - 64) as usize];
    owner
        .write_track(&tight_key, &filler)
        .await
        .expect("fill tight tape to leave only 64 bytes free");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested filler track");

    let aborted = tight_op
        .unshare(&tight_key, b"docs/", tight_alice.pubkey().address())
        .await;
    assert!(
        aborted.is_err(),
        "unshare on a full tape must fail during Prepare before mutating Solana"
    );

    // Solana state must be completely untouched: encryption_index still 0, both PDAs intact
    let tight_after = owner.get_tape(&tight_tape).await.expect("tight tape after abort");
    assert_eq!(tight_after.encryption_index, 0, "aborted Prepare must not bump encryption_index");
    assert!(
        rpc.get_account(&tight_alice_share.address).await.is_ok(),
        "aborted Prepare must not close Alice's Permission PDA"
    );
    assert!(
        rpc.get_account(&tight_bob_share.address).await.is_ok(),
        "aborted Prepare must not affect Bob's Permission PDA"
    );

    // K0 remains intact and Bob can still decrypt and read `docs/a.txt`
    let tight_bob_client = scenario.reader_sdk(tight_bob.clone()).expect("tight bob sdk");
    let bob_tight_key = tight_bob_client
        .decrypt_share(&tight_bob_share, &tight_bob)
        .await
        .expect("Bob still decrypts K0 after aborted Prepare");
    assert_eq!(
        read_private(&tight_bob_client, &bob_tight_key, "docs/a.txt").await.unwrap().1,
        tight_doc
    );
}

// ============================================================================
// Scenario 3: Immutable tape share + unshare without deleting K_prev
// ============================================================================

async fn scenario_immutable_tape_share_unshare(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
) {
    let imm_key = TapeKey::generate();
    let imm_tape = imm_key.address();
    owner
        .reserve_with_flags(
            &imm_key,
            StorageUnits::mb(4),
            RESERVE_EPOCHS,
            TapeFlags::PRIVATE | TapeFlags::IMMUTABLE,
        )
        .await
        .expect("reserve private immutable tape");

    let secret_v0 = b"immutable record v0".to_vec();
    let secret_v1 = b"immutable record v1 after revoke".to_vec();
    writer
        .put_object(&imm_key, "vault/v0.txt", &secret_v0, Some("text/plain"))
        .await
        .expect("write immutable v0.txt");

    let imm_op = paying_operator(scenario, &imm_key);
    let alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    imm_op
        .register_reader(&alice)
        .await
        .expect("register immutable Alice PQ key");
    imm_op
        .register_reader(&bob)
        .await
        .expect("register immutable Bob PQ key");
    let alice_share = imm_op
        .share(&imm_key, b"vault/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share immutable vault/ with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested immutable Alice share");
    let bob_share = imm_op
        .share(&imm_key, b"vault/", bob.pubkey().address(), SHARE_TTL)
        .await
        .expect("share immutable vault/ with Bob");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested immutable shares");

    let k0_hash = keyring_key_hash(bob_share.key_hash, 0);
    let k0_track = owner
        .find_track(&imm_tape, k0_hash, KeyKind::Share, FindTrackVersion::Latest)
        .await
        .expect("find immutable K0");
    assert!(k0_track.is_immutable(), "K0 on immutable tape inherits IMMUTABLE");

    // Unshare Alice on an immutable tape succeeds without attempting to delete immutable K0
    imm_op
        .unshare(&imm_key, b"vault/", alice.pubkey().address())
        .await
        .expect("unshare on immutable tape must succeed");
    writer
        .put_object(&imm_key, "vault/v1.txt", &secret_v1, Some("text/plain"))
        .await
        .expect("write immutable v1.txt");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested immutable unshare and v1.txt");

    let imm_after = owner.get_tape(&imm_tape).await.expect("immutable tape state");
    assert_eq!(imm_after.encryption_index, 1);

    // K0 was NOT deleted (immutability preserved); K1 exists and is immutable + certified
    let k0_still_there = owner
        .get_track(&k0_track.address())
        .await
        .expect("K0 must remain intact on immutable tape");
    assert!(k0_still_there.is_immutable());
    let k1_hash = keyring_key_hash(bob_share.key_hash, 1);
    let k1_track = owner
        .find_track(&imm_tape, k1_hash, KeyKind::Share, FindTrackVersion::Latest)
        .await
        .expect("find immutable K1");
    let k1_certified = scenario
        .wait_for_certified_track(&k1_track.address(), VISIBILITY_TIMEOUT)
        .await
        .expect("immutable K1 should certify via block");
    assert!(k1_certified.is_immutable() && k1_certified.is_certified());

    // Alice is denied; Bob reads both v0 and v1 seamlessly
    let alice_client = scenario.reader_sdk(alice.clone()).expect("alice sdk");
    assert!(alice_client.decrypt_share(&alice_share, &alice).await.is_err());

    let bob_client = scenario.reader_sdk(bob.clone()).expect("bob sdk");
    let bob_key = bob_client
        .decrypt_share(&bob_share, &bob)
        .await
        .expect("Bob decrypts immutable K1");
    assert_eq!(read_private(&bob_client, &bob_key, "vault/v0.txt").await.unwrap().1, secret_v0);
    assert_eq!(read_private(&bob_client, &bob_key, "vault/v1.txt").await.unwrap().1, secret_v1);
}

// ============================================================================
// Scenario 5: Delegate rotation (`set_tape_delegate`) & `revoke_tape_delegate`
// ============================================================================

async fn scenario_delegate_rotation_and_revocation(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
) {
    let tape_key = TapeKey::generate();
    let tape = tape_key.address();
    let tape_account = owner
        .reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve delegate-test tape");
    let owner_read_key = tape_key
        .derive_read_key(&tape_account)
        .expect("derive owner key")
        .expect("owner read key");
    let encryption_key = tape_key
        .encryption_key()
        .expect("encryption key")
        .expect("cassette encryption key");

    let item = b"delegate-governed secret".to_vec();
    writer
        .put_object(&tape_key, "docs/item.txt", &item, Some("text/plain"))
        .await
        .expect("write docs/item.txt");

    let del_a_kp = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let del_b_kp = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let mut del_a = TapeDelegate::new(copy_keypair(&del_a_kp), tape);
    del_a.set_encryption_key(encryption_key.clone());
    let mut del_b = TapeDelegate::new(copy_keypair(&del_b_kp), tape);
    del_b.set_encryption_key(encryption_key);

    owner
        .set_tape_delegate(&tape_key, del_a.pubkey().address())
        .await
        .expect("set delegate A");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested delegate A");

    // Delegate A reads via direct mTLS AND via ReadAuth
    let del_a_client = scenario.reader_sdk(del_a_kp.clone()).expect("delegate A sdk");
    assert_eq!(
        read_private(&del_a_client, &owner_read_key, "docs/item.txt").await.unwrap().1,
        item,
        "delegate A direct mTLS should read private object"
    );
    let proxy_id = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let auth_a = ReadAuth::issue_default(&del_a_kp, tape);
    let proxy_with_a = scenario
        .reader_sdk(proxy_id.clone())
        .expect("proxy sdk")
        .with_read_options(ReadOptions {
            read_auth: Some(auth_a),
            ..ReadOptions::default()
        });
    assert_eq!(
        read_private(&proxy_with_a, &owner_read_key, "docs/item.txt").await.unwrap().1,
        item,
        "ReadAuth signed by delegate A should open private object"
    );

    // Delegate A shares `docs/` with Alice (Share.signer == delegate A; K0 signed by delegate A)
    let del_a_op = paying_operator(scenario, &del_a);
    let alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    del_a_op
        .register_reader(&alice)
        .await
        .expect("register delegate-A Alice PQ key");
    let alice_share = del_a_op
        .share(&del_a, b"docs/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("delegate A shares docs/ with Alice");
    assert_eq!(alice_share.signer, del_a.pubkey().address());
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested delegate A's share");

    let rpc = scenario.harness.chain().rpc();
    let alice_pda_before = rpc
        .get_account(&alice_share.address)
        .await
        .expect("Alice's Permission PDA exists");
    let alice_client = scenario.reader_sdk(alice.clone()).expect("alice sdk");
    let alice_key = alice_client
        .decrypt_share(&alice_share, &alice)
        .await
        .expect("Alice decrypts K0 signed by delegate A");
    assert_eq!(read_private(&alice_client, &alice_key, "docs/item.txt").await.unwrap().1, item);

    // Routine pure on-chain `set_tape_delegate` from A -> B (no auto-resign)
    owner
        .set_tape_delegate(&tape_key, del_b.pubkey().address())
        .await
        .expect("rotate delegate A -> B");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested delegate rotation");

    // Old delegate A is immediately cut off (direct mTLS, ReadAuth, and keyrings it signed)
    assert!(
        is_refused(&read_private(&del_a_client, &owner_read_key, "docs/item.txt").await),
        "old delegate A direct mTLS must be refused immediately after rotation"
    );
    assert!(
        is_refused(&read_private(&proxy_with_a, &owner_read_key, "docs/item.txt").await),
        "ReadAuth signed by old delegate A must be refused immediately after rotation"
    );
    assert!(
        alice_client.decrypt_share(&alice_share, &alice).await.is_err(),
        "keyring signed by old delegate A must fail signer verification after rotation"
    );

    // New delegate B works immediately (direct mTLS + ReadAuth)
    let del_b_client = scenario.reader_sdk(del_b_kp.clone()).expect("delegate B sdk");
    assert_eq!(
        read_private(&del_b_client, &owner_read_key, "docs/item.txt").await.unwrap().1,
        item
    );
    let auth_b = ReadAuth::issue_default(&del_b_kp, tape);
    let proxy_with_b = scenario
        .reader_sdk(proxy_id.clone())
        .expect("proxy sdk")
        .with_read_options(ReadOptions {
            read_auth: Some(auth_b),
            ..ReadOptions::default()
        });
    assert_eq!(
        read_private(&proxy_with_b, &owner_read_key, "docs/item.txt").await.unwrap().1,
        item
    );

    // Delegate B grants Bob access to `docs/` and re-signs the keyring; Alice's old
    // Permission PDA (signed by replaced delegate A) stays inactive on storage nodes.
    let del_b_op = paying_operator(scenario, &del_b);
    let bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    del_b_op
        .register_reader(&bob)
        .await
        .expect("register delegate-B Bob PQ key");
    let bob_share = del_b_op
        .share(&del_b, b"docs/", bob.pubkey().address(), SHARE_TTL)
        .await
        .expect("delegate B updates docs/ keyring");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested re-signed keyring");

    let alice_pda_after = rpc
        .get_account(&alice_share.address)
        .await
        .expect("Alice's Permission PDA survived delegate rotation");
    assert_eq!(
        alice_pda_after.data, alice_pda_before.data,
        "Alice's Permission PDA must remain untouched across delegate rotation"
    );
    assert!(
        alice_client.decrypt_share(&alice_share, &alice).await.is_err(),
        "share created by replaced delegate A must remain inactive"
    );
    let bob_client = scenario.reader_sdk(bob.clone()).expect("bob sdk");
    let bob_key = bob_client
        .decrypt_share(&bob_share, &bob)
        .await
        .expect("Bob decrypts share signed by active delegate B");
    assert_eq!(
        read_private(&bob_client, &bob_key, "docs/item.txt").await.unwrap().1,
        item
    );

    // `revoke_tape_delegate` immediately cuts off delegate B (mTLS, ReadAuth, and shares signed by B)
    owner
        .revoke_tape_delegate(&tape_key)
        .await
        .expect("revoke delegate B");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested delegate revocation");

    assert!(
        is_refused(&read_private(&del_b_client, &owner_read_key, "docs/item.txt").await),
        "revoked delegate B direct mTLS must be refused immediately"
    );
    assert!(
        is_refused(&read_private(&proxy_with_b, &owner_read_key, "docs/item.txt").await),
        "ReadAuth signed by revoked delegate B must be refused immediately"
    );
    assert!(
        bob_client.decrypt_share(&bob_share, &bob).await.is_err(),
        "share signed by revoked delegate B must fail immediately"
    );

    // Authority direct mTLS remains unaffected
    let authority_client = operator_client(scenario, &tape_key);
    assert_eq!(
        read_private(&authority_client, &owner_read_key, "docs/item.txt").await.unwrap().1,
        item
    );
}

// ============================================================================
// Scenario 6: Post-quantum Reader PDA lifecycle & DoS resistance
// ============================================================================

async fn scenario_pq_reader_lifecycle(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
) {
    let rpc = scenario.harness.chain().rpc();

    let pq_key = TapeKey::generate();
    let pq_tape = pq_key.address();
    let pq_tape_account = owner
        .reserve(&pq_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve PQ reader-key lifecycle tape");
    let owner_read_key = pq_key
        .derive_read_key(&pq_tape_account)
        .expect("derive owner read key")
        .expect("cassette gives read key");

    let secret_v0 = b"post-quantum protected secret v0".to_vec();
    let secret_v1 = b"post-quantum protected secret v1".to_vec();
    let secret_v2 = b"post-quantum protected secret v2".to_vec();
    writer
        .put_object(&pq_key, "vault/secret.txt", &secret_v0, Some("text/plain"))
        .await
        .expect("write vault/secret.txt");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested vault/secret.txt");

    let pq_op = paying_operator(scenario, &pq_key);
    let bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let bob_addr = bob.pubkey().address();
    let carol = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let carol_addr = carol.pubkey().address();
    let dave = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let dave_addr = dave.pubkey().address();

    // 1. Calling share() for an unregistered reader fails closed with ReaderNotRegistered
    //    and creates NO on-chain Permission PDA.
    assert!(
        owner
            .get_reader(&bob_addr)
            .await
            .expect("query unregistered reader")
            .is_none(),
        "Bob must start without a Reader PDA"
    );
    let stored_scope = owner_read_key
        .encrypt_name(b"vault/")
        .expect("encrypt vault/ scope");
    let scope_key_hash = hash(stored_scope.as_bytes());
    let (expected_bob_perm_pda, _) = permission_pda(pq_tape, bob_addr, scope_key_hash);

    let err = pq_op
        .share(&pq_key, b"vault/", bob_addr, SHARE_TTL)
        .await
        .expect_err("share() for unregistered reader must fail closed");
    assert!(
        matches!(err, TapedriveError::ReaderNotRegistered(addr) if addr == bob_addr),
        "expected ReaderNotRegistered({bob_addr}), got {err:?}"
    );
    assert!(
        matches!(
            rpc.get_account(&expected_bob_perm_pda).await,
            Err(RpcError::AccountNotFound(_))
        ),
        "failed share() must NOT create an on-chain Permission PDA"
    );
    assert!(
        owner
            .list_shared(&pq_tape)
            .await
            .expect("list shares after rejected share")
            .is_empty(),
        "tape must have zero shares after rejected share()"
    );

    // 2. register_reader succeeds in 1 Solana v1 tx, is idempotent on re-register,
    //    and enables PQ share -> decrypt_shares -> read -> unshare.
    let expected_bob_rk_pda = reader_pda(bob_addr, READER_ALG_MLKEM768).0;
    let registered_pda = owner
        .register_reader(&bob)
        .await
        .expect("register Bob's PQ Reader in 1 v1 tx");
    assert_eq!(registered_pda, expected_bob_rk_pda);

    let (rk_first, rk_first_key) = owner
        .get_reader(&bob_addr)
        .await
        .expect("fetch Bob's Reader")
        .expect("Bob's Reader must exist");
    assert_eq!(rk_first.reader, bob_addr);
    assert_eq!(rk_first.alg, READER_ALG_MLKEM768);
    assert_eq!(rk_first_key.as_slice(), &reader_mlkem_encapsulation_key(&bob)[..]);

    // Re-register with a distinct fee payer and verify idempotent in-place update.
    let other_payer_solana = Keypair::new();
    scenario
        .harness
        .chain()
        .airdrop(&other_payer_solana.pubkey(), WALLET_LAMPORTS)
        .expect("fund secondary fee payer");
    let other_payer_client = scenario.sdk(&other_payer_solana);
    let reregistered_pda = other_payer_client
        .register_reader(&bob)
        .await
        .expect("idempotent re-register from another payer");
    assert_eq!(reregistered_pda, expected_bob_rk_pda);

    let (rk_second, rk_second_key) = owner
        .get_reader(&bob_addr)
        .await
        .expect("fetch Bob's Reader after re-register")
        .expect("Bob's Reader must still exist");
    assert_eq!(rk_second.reader, bob_addr);
    assert_eq!(rk_second_key, rk_first_key);

    // Full PQ share -> decrypt_shares -> private read -> unshare lifecycle for Bob.
    pq_op
        .share(&pq_key, b"vault/", bob_addr, SHARE_TTL)
        .await
        .expect("share vault/ with registered Bob");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Bob's PQ share");

    let bob_client = scenario.reader_sdk(bob.clone()).expect("bob sdk");
    let bob_keys = bob_client
        .decrypt_shares(&pq_tape, &bob)
        .await
        .expect("Bob decrypts PQ share");
    assert_eq!(bob_keys.len(), 1);
    assert_eq!(
        read_private(&bob_client, &bob_keys[0], "vault/secret.txt")
            .await
            .expect("Bob reads vault/secret.txt")
            .1,
        secret_v0
    );

    pq_op
        .unshare(&pq_key, b"vault/", bob_addr)
        .await
        .expect("unshare Bob");
    writer
        .put_object(&pq_key, "vault/v1.txt", &secret_v1, Some("text/plain"))
        .await
        .expect("write vault/v1.txt after Bob unshare");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Bob unshare and v1.txt");

    assert!(
        bob_client
            .decrypt_shares(&pq_tape, &bob)
            .await
            .expect("Bob decrypt_shares after unshare")
            .is_empty(),
        "Bob must have no shares after unshare"
    );
    assert!(
        is_refused(&read_private(&bob_client, &bob_keys[0], "vault/v1.txt").await),
        "Bob must be denied after unshare"
    );

    // 3. close_reader closes the PDA, refunds rent to the fee payer (matching CloseTape), and subsequent
    //    share() / unshare() on the same scope for surviving readers still succeed (no DoS).
    owner
        .register_reader(&carol)
        .await
        .expect("register Carol's PQ Reader");
    owner
        .register_reader(&dave)
        .await
        .expect("register Dave's PQ Reader");

    // Re-share vault/ with Bob and Carol so both are active readers on the scope.
    pq_op
        .share(&pq_key, b"vault/", bob_addr, SHARE_TTL)
        .await
        .expect("re-share vault/ with Bob");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Bob re-share");
    pq_op
        .share(&pq_key, b"vault/", carol_addr, SHARE_TTL)
        .await
        .expect("share vault/ with Carol");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Carol share");

    // Close Bob's Reader PDA (paid by other_payer_client, which receives the rent refund).
    let other_payer_addr: Address = other_payer_solana.pubkey().into();
    let rk_lamports = rpc
        .get_account(&expected_bob_rk_pda)
        .await
        .expect("Bob Reader account before close")
        .lamports;
    assert!(rk_lamports > 0, "Reader PDA should hold rent lamports");
    let fee_payer_before = rpc
        .get_account(&other_payer_addr)
        .await
        .expect("fee_payer before close_reader")
        .lamports;

    other_payer_client
        .close_reader(&bob)
        .await
        .expect("close Bob's Reader PDA");

    assert!(
        matches!(
            rpc.get_account(&expected_bob_rk_pda).await,
            Err(RpcError::AccountNotFound(_))
        ),
        "Bob's Reader PDA must be closed on-chain"
    );
    assert!(
        owner
            .get_reader(&bob_addr)
            .await
            .expect("query closed reader")
            .is_none(),
        "get_reader must return None after close_reader"
    );
    let fee_payer_after = rpc
        .get_account(&other_payer_addr)
        .await
        .expect("fee_payer after close_reader")
        .lamports;
    assert!(
        fee_payer_after > fee_payer_before && fee_payer_after <= fee_payer_before + rk_lamports,
        "close_reader must refund rent lamports to fee_payer ({fee_payer_before} -> {fee_payer_after}, rent={rk_lamports})"
    );

    // Bob still has an active Permission PDA on vault/, yet sharing with Dave and unsharing Dave
    // on the same scope must still succeed cleanly without Bob's closed Reader DoSing anyone.
    pq_op
        .share(&pq_key, b"vault/", dave_addr, SHARE_TTL)
        .await
        .expect("share() with Dave must succeed even after Bob closed his Reader");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Dave share");

    let carol_client = scenario.reader_sdk(carol.clone()).expect("carol sdk");
    let dave_client = scenario.reader_sdk(dave.clone()).expect("dave sdk");
    let carol_keys = carol_client
        .decrypt_shares(&pq_tape, &carol)
        .await
        .expect("Carol decrypts share after Bob closed Reader");
    let dave_keys = dave_client
        .decrypt_shares(&pq_tape, &dave)
        .await
        .expect("Dave decrypts share after Bob closed Reader");
    assert_eq!(carol_keys.len(), 1);
    assert_eq!(dave_keys.len(), 1);
    assert_eq!(
        read_private(&carol_client, &carol_keys[0], "vault/v1.txt")
            .await
            .expect("Carol reads vault/v1.txt")
            .1,
        secret_v1
    );
    assert_eq!(
        read_private(&dave_client, &dave_keys[0], "vault/v1.txt")
            .await
            .expect("Dave reads vault/v1.txt")
            .1,
        secret_v1
    );

    // Unsharing Dave while Bob's Reader is still closed also succeeds, and Carol keeps access.
    pq_op
        .unshare(&pq_key, b"vault/", dave_addr)
        .await
        .expect("unshare() Dave must succeed even while Bob's Reader is closed");
    writer
        .put_object(&pq_key, "vault/v2.txt", &secret_v2, Some("text/plain"))
        .await
        .expect("write vault/v2.txt after Dave unshare");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested Dave unshare and v2.txt");

    assert!(
        dave_client
            .decrypt_shares(&pq_tape, &dave)
            .await
            .expect("Dave decrypt_shares after unshare")
            .is_empty(),
        "Dave must have no shares after unshare"
    );
    let carol_keys_after = carol_client
        .decrypt_shares(&pq_tape, &carol)
        .await
        .expect("Carol decrypts rotated K_next after Dave unshare");
    assert_eq!(carol_keys_after.len(), 1);
    assert_eq!(
        read_private(&carol_client, &carol_keys_after[0], "vault/v2.txt")
            .await
            .expect("Carol reads vault/v2.txt")
            .1,
        secret_v2
    );
}

// ============================================================================
// Scenario 4: RewindTape, RenewTape, CloseTape + re-reserve & permissionless ClosePermission
// ============================================================================

async fn scenario_lifecycle_invalidation_and_permissionless_close(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    writer: &Client,
    epoch_timeout: Duration,
) {
    let rpc = scenario.harness.chain().rpc();

    // Create a funded third-party cleaner (neither tape authority nor delegate)
    let cleaner_solana = Keypair::new();
    scenario
        .harness
        .chain()
        .airdrop(&cleaner_solana.pubkey(), WALLET_LAMPORTS)
        .expect("fund permissionless cleaner");
    let cleaner_kp =
        CryptoKeypair::from_solana_keypair(&cleaner_solana).expect("cleaner crypto keypair");
    let cleaner_addr = cleaner_kp.pubkey().address();

    // --- 4a. RewindTape ---
    let rewind_key = TapeKey::generate();
    owner
        .reserve(&rewind_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve rewind tape");
    writer
        .put_object(&rewind_key, "docs/v1.txt", b"before rewind", Some("text/plain"))
        .await
        .expect("write docs/v1.txt");
    let alice = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    owner
        .register_reader(&alice)
        .await
        .expect("register lifecycle Alice PQ key");
    let rewind_share = owner
        .share(&rewind_key, b"docs/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share rewind docs/ with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested rewind share");
    let alice_client = scenario.reader_sdk(alice.clone()).expect("alice sdk");
    let alice_pre_rewind_key = alice_client
        .decrypt_share(&rewind_share, &alice)
        .await
        .expect("Alice decrypts pre-rewind share");
    assert_eq!(
        read_private(&alice_client, &alice_pre_rewind_key, "docs/v1.txt").await.unwrap().1,
        b"before rewind"
    );

    let rewound = owner.rewind_tape(&rewind_key).await.expect("rewind tape");
    assert_eq!(rewound.rewind_count, 1);
    assert_eq!(rewound.encryption_index, 0);
    let post_rewind_track = writer
        .put_object(&rewind_key, "docs/v2.txt", b"after rewind", Some("text/plain"))
        .await
        .expect("write docs/v2.txt after rewind");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested rewind and post-rewind file");

    // Honest nodes deny Alice; raw ciphertext does NOT decrypt under pre-rewind key
    assert!(
        is_refused(&read_private(&alice_client, &alice_pre_rewind_key, "docs/v2.txt").await),
        "honest nodes must deny pre-rewind reader"
    );
    let rewind_op = operator_client(scenario, &rewind_key);
    let raw_post_rewind = rewind_op
        .read(&post_rewind_track)
        .await
        .expect("owner reads raw post-rewind ciphertext");
    assert_cannot_decrypt_raw(&alice_pre_rewind_key, b"docs/v2.txt", &raw_post_rewind);

    // Stale Permission PDA closes permissionlessly, refunding rent_payer without bumping encryption_index
    assert_permissionless_close_refunds(
        rpc,
        owner,
        &cleaner_kp,
        cleaner_addr,
        &rewind_share,
        Some(0),
    )
    .await;

    // --- 4b. Expired Permission PDA closes permissionlessly without bumping encryption_index ---
    // LiteSVM's Clock sysvar ticks from 0 independently of wall-clock time, so stamp the
    // short-lived Permission PDA relative to `rpc.unix_timestamp()` to exercise Solana's expiry gate.
    let expiring_reader = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let expiring_reader_addr = expiring_reader.pubkey().address();
    let expiring_expiry = rpc.unix_timestamp().expect("chain clock") + 2;
    let (expiring_share_addr, _) =
        permission_pda(rewind_key.address(), expiring_reader_addr, rewind_share.key_hash);
    let admin_payer =
        CryptoKeypair::from_solana_keypair(scenario.harness.admin()).expect("admin payer");
    let create_expiring_ix = build_create_permission_ix(
        admin_payer.pubkey().address(),
        rewind_key.pubkey().address(),
        rewind_key.address(),
        expiring_reader_addr,
        rewind_share.key_hash,
        expiring_expiry,
    );
    owner
        .rpc()
        .send_instructions_with_signers(
            &admin_payer,
            vec![create_expiring_ix],
            &[rewind_key.keypair()],
        )
        .await
        .expect("create short-lived Permission PDA");
    let expired_share = ShareInfo {
        address: expiring_share_addr,
        tape: rewind_key.address(),
        tape_number: rewound.id,
        tape_rewind_count: rewound.rewind_count,
        reader: expiring_reader_addr,
        key_hash: rewind_share.key_hash,
        signer: rewind_key.pubkey().address(),
        rent_payer: admin_payer.pubkey().address(),
        expiry: expiring_expiry,
    };
    let expire_deadline = Instant::now() + Duration::from_secs(30);
    while rpc.unix_timestamp().expect("chain clock") < expired_share.expiry {
        assert!(
            Instant::now() < expire_deadline,
            "chain clock did not reach share expiry"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_permissionless_close_refunds(
        rpc,
        owner,
        &cleaner_kp,
        cleaner_addr,
        &expired_share,
        Some(0),
    )
    .await;

    // --- 4c. CloseTape + re-reserve ---
    let close_key = TapeKey::generate();
    let close_tape = close_key.address();
    let first_life = owner
        .reserve(&close_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve closeable tape");
    writer
        .put_object(&close_key, "docs/life1.txt", b"first life", Some("text/plain"))
        .await
        .expect("write life1.txt");
    let close_alice_share = owner
        .share(&close_key, b"docs/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share docs/ with Alice on closeable tape");
    let bob = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    owner
        .register_reader(&bob)
        .await
        .expect("register closeable Bob PQ key");
    let close_bob_share = owner
        .share(&close_key, b"other/", bob.pubkey().address(), SHARE_TTL)
        .await
        .expect("share other/ with Bob on closeable tape");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested closeable shares");
    let alice_life1_key = alice_client
        .decrypt_share(&close_alice_share, &alice)
        .await
        .expect("Alice decrypts first-life share");

    owner.close_tape(&close_key).await.expect("close tape");

    // Bob's Permission PDA closes permissionlessly while the tape is closed
    assert_permissionless_close_refunds(
        rpc,
        owner,
        &cleaner_kp,
        cleaner_addr,
        &close_bob_share,
        None,
    )
    .await;

    // Re-reserve the same TapeKey address -> gets a new monotonic tape_number
    let second_life = owner
        .reserve(&close_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("re-reserve same tape address");
    assert!(
        second_life.id > first_life.id,
        "re-reserved tape must receive a higher monotonic tape_number"
    );
    assert_eq!(second_life.encryption_index, 0);
    let life2_track = writer
        .put_object(&close_key, "docs/life2.txt", b"second life", Some("text/plain"))
        .await
        .expect("write life2.txt");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested re-reserved tape and life2.txt");

    assert!(
        is_refused(&read_private(&alice_client, &alice_life1_key, "docs/life2.txt").await),
        "honest nodes must deny stale share from prior tape_number"
    );
    let close_op = operator_client(scenario, &close_key);
    let raw_life2 = close_op
        .read(&life2_track)
        .await
        .expect("owner reads raw life2 ciphertext");
    assert_cannot_decrypt_raw(&alice_life1_key, b"docs/life2.txt", &raw_life2);

    // Alice's stale Permission PDA (wrong tape_number) closes permissionlessly without bumping index
    assert_permissionless_close_refunds(
        rpc,
        owner,
        &cleaner_kp,
        cleaner_addr,
        &close_alice_share,
        Some(0),
    )
    .await;
    assert_eq!(owner.get_tape(&close_tape).await.unwrap().encryption_index, 0);

    // --- 4d. RenewTape (short-lived tape expires, then renews) ---
    let renew_key = TapeKey::generate();
    let renew_tape_addr = renew_key.address();
    let renew_v0 = owner
        .reserve(&renew_key, StorageUnits::mb(2), 1)
        .await
        .expect("reserve 1-epoch tape for renewal");
    writer
        .put_object(&renew_key, "docs/old.txt", b"before renew", Some("text/plain"))
        .await
        .expect("write docs/old.txt");
    let renew_share = owner
        .share(&renew_key, b"docs/", alice.pubkey().address(), SHARE_TTL)
        .await
        .expect("share renew tape docs/ with Alice");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested renew share");
    let alice_pre_renew_key = alice_client
        .decrypt_share(&renew_share, &alice)
        .await
        .expect("Alice decrypts pre-renew share");

    // Advance epochs until the 1-epoch tape expires
    loop {
        let current = owner
            .rpc()
            .get_system()
            .await
            .expect("get system")
            .current_epoch;
        if current >= renew_v0.expiry_epoch {
            break;
        }
        scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance epoch to expire short-lived tape");
    }

    let renewed = owner
        .renew_tape(&renew_key, StorageUnits::mb(2), 20)
        .await
        .expect("renew expired tape");
    assert_eq!(renewed.rewind_count, 1, "RenewTape must bump rewind_count");
    assert_eq!(renewed.encryption_index, 0);

    let post_renew_track = writer
        .put_object(&renew_key, "docs/new.txt", b"after renew", Some("text/plain"))
        .await
        .expect("write docs/new.txt after renew");
    scenario
        .harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested renew and post-renew file");

    assert!(
        is_refused(&read_private(&alice_client, &alice_pre_renew_key, "docs/new.txt").await),
        "honest nodes must deny pre-renew reader"
    );
    let renew_op = operator_client(scenario, &renew_key);
    let raw_post_renew = renew_op
        .read(&post_renew_track)
        .await
        .expect("owner reads raw post-renew ciphertext");
    assert_cannot_decrypt_raw(&alice_pre_renew_key, b"docs/new.txt", &raw_post_renew);

    assert_permissionless_close_refunds(
        rpc,
        owner,
        &cleaner_kp,
        cleaner_addr,
        &renew_share,
        Some(0),
    )
    .await;
    assert_eq!(owner.get_tape(&renew_tape_addr).await.unwrap().rewind_count, 1);
}

// ============================================================================
// Helpers
// ============================================================================

/// Assert that a stale/expired/tape-closed `Share` PDA can be closed permissionlessly by
/// `cleaner`, refunding rent to `share.rent_payer` without altering `tape.encryption_index`.
async fn assert_permissionless_close_refunds(
    rpc: &LiteSvmRpc,
    owner: &Client,
    cleaner_kp: &CryptoKeypair,
    cleaner_addr: Address,
    share: &ShareInfo,
    expected_encryption_index: Option<u64>,
) {
    let rent_before = rpc
        .get_account(&share.rent_payer)
        .await
        .expect("rent_payer account before close")
        .lamports;
    let ix = build_close_permission_ix(
        cleaner_addr,
        cleaner_addr,
        share.tape,
        share.address,
        share.rent_payer,
    );
    owner
        .rpc()
        .send_instructions_with_signers(cleaner_kp, vec![ix], &[])
        .await
        .expect("permissionless ClosePermission must succeed for stale/expired/closed-tape PDA");

    assert!(
        matches!(rpc.get_account(&share.address).await, Err(RpcError::AccountNotFound(_))),
        "Permission PDA must be closed"
    );
    let rent_after = rpc
        .get_account(&share.rent_payer)
        .await
        .expect("rent_payer account after close")
        .lamports;
    assert!(
        rent_after > rent_before,
        "rent_payer must receive rent refund ({rent_before} -> {rent_after})"
    );
    if let Some(expected_idx) = expected_encryption_index {
        let tape = owner.get_tape(&share.tape).await.expect("tape after close");
        assert_eq!(
            tape.encryption_index, expected_idx,
            "permissionless ClosePermission must not bump encryption_index"
        );
    }
}

/// Assert that `old_key` cannot decrypt raw ciphertext `stored` for `plain_name`
fn assert_cannot_decrypt_raw(old_key: &ReadKey, plain_name: &[u8], stored: &[u8]) {
    let mut leaked = Vec::new();
    let res = decrypt_payload_with_resolver(
        |index| old_key.content_key_for(plain_name, index),
        stored,
        EncryptedLength(stored.len() as u64),
        &mut leaked,
    );
    assert!(res.is_err(), "stale key must not decrypt rotated ciphertext");
    assert!(leaked.is_empty(), "failed decrypt must emit zero plaintext");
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

/// Register, stake, and start the gateway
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

/// Wait until the gateway's store holds `tape`
async fn wait_tape_known(gateway: &TestGateway, tape: Address) {
    let deadline = Instant::now() + GATEWAY_HEALTH_TIMEOUT;
    loop {
        if gateway
            .context()
            .store
            .get_tape(tape)
            .expect("read gateway store")
            .is_some()
        {
            return;
        }
        assert!(Instant::now() < deadline, "gateway did not ingest tape {tape}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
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

    let page = read_track(reader, key, &tracks.nested).await;
    assert_eq!(page, photo(), "a coded track under the folder should open by its address");
    let reel = read_track(reader, key, &tracks.film).await;
    assert_eq!(reel, film(), "a stream under the folder should open by its manifest");
}

/// A reader's key signs for nothing on the tape: the program refuses its plain write and private write
async fn assert_writes_refused(
    scenario: &SimnetScenario<'_>,
    owner: &Client,
    identity: &Arc<CryptoKeypair>,
    read_key: &ReadKey,
) {
    let tape = read_key.tape();
    let holder = ShareHolder {
        signer: copy_keypair(identity),
        read_key: read_key.clone(),
        tape,
    };
    let before = owner.get_tape(&tape).await.expect("tape before the writes");

    let plain_writer = paying_reader(scenario, identity, TrackFlags::NONE);
    let plain = plain_writer
        .write_named_track_as(&holder, PLANTED_NAME, ContentType::TextPlain, NOTE, None)
        .await;
    assert!(is_signer_refused(&plain), "the program should refuse a reader's plain write: {plain:?}");

    let private_writer = paying_reader(scenario, identity, TrackFlags::PRIVATE);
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

    let tape = key.tape();
    assert!(is_refused(&reader.read(&tracks.outside).await));
    assert!(is_refused(&reader.get_object(&tape, &stored_outside).await));
    assert!(is_refused(&read_stored(reader, &tracks.outside, &stored_outside).await));
    assert!(is_refused(&read_stored(reader, &tracks.outside, &stored_note).await));
}

/// A file share opens its file, a stream here, and no other file of the folder
async fn assert_file_share(reader: &Client, key: &ReadKey, folder_key: &ReadKey, tracks: &Tracks) {
    assert_eq!(key.plain_path(), FILM_NAME.as_bytes());
    let (_, reel) = read_private(reader, key, FILM_NAME).await.expect("read the film");
    assert_eq!(reel, film(), "the file share should open its stream, manifest and chunk");
    let reel = read_track(reader, key, &tracks.film).await;
    assert_eq!(reel, film(), "the file share should open its stream by the manifest");

    assert!(matches!(
        key.encrypt_name(NOTE_NAME.as_bytes()),
        Err(PrivacyError::OutsidePath)
    ));
    assert!(is_refused(&read_private(reader, folder_key, NOTE_NAME).await));
    assert!(is_refused(&read_private(reader, folder_key, NESTED_NAME).await));
}

/// A reader signs a gateway read via `Authorization: Tapedrive <ReadAuth>`:
/// a file in the shared folder comes back and decrypts, while an outside file is refused
async fn assert_gateway_read(
    gateway: &TestGateway,
    folder_key: &ReadKey,
    identity: &CryptoKeypair,
    reader: &Client,
    owner_key: &ReadKey,
    tracks: &Tracks,
) {
    let tape = folder_key.tape();
    let stored_nested = stored_name(folder_key, NESTED_NAME);
    let stored_outside = stored_name(owner_key, OUTSIDE_NAME);
    let nested_path = format!("/bucket/{tape}/{stored_nested}");
    let outside_path = format!("/bucket/{tape}/{stored_outside}");

    let opened = wait_signed_get(gateway, tape, &nested_path, identity).await;
    assert_eq!(
        opened.status(),
        StatusCode::OK,
        "a signed reader request should open a file in the shared folder"
    );
    let served = opened.bytes().await.expect("body");
    let stored = read_stored(reader, &tracks.nested, &stored_nested)
        .await
        .expect("read the stored bytes from nodes");
    assert_eq!(served.as_ref(), stored.as_slice(), "the gateway should serve the stored bytes");

    let mut plain = Vec::new();
    decrypt_payload_with_resolver(
        |index| folder_key.content_key_for(NESTED_NAME.as_bytes(), index),
        served.as_ref(),
        EncryptedLength(served.len() as u64),
        &mut plain,
    )
    .expect("reader decrypts bytes served by gateway");
    assert_eq!(plain, photo());

    let unsigned = reqwest::get(format!("{}{nested_path}", gateway.base_url()))
        .await
        .expect("unsigned read");
    assert_eq!(
        unsigned.status(),
        StatusCode::FORBIDDEN,
        "an unsigned read of a file in the folder should be refused"
    );
    let outside = wait_signed_get(gateway, tape, &outside_path, identity).await;
    assert_eq!(
        outside.status(),
        StatusCode::FORBIDDEN,
        "the reader's folder share should open no file outside the folder"
    );
}

/// Sign a read of one gateway path as `reader` (`Authorization: Tapedrive <ReadAuth>`), polling until
/// the gateway has ingested both the object and the on-chain share
async fn wait_signed_get(
    gateway: &TestGateway,
    tape: Address,
    path: &str,
    reader: &CryptoKeypair,
) -> Response {
    let url = format!("{}{path}", gateway.base_url());
    let client = reqwest::Client::new();
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        let auth = ReadAuth::issue_with_ttl(reader, tape, REQUEST_TTL.as_secs() as i64);
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static(AUTHORIZATION_HEADER),
            HeaderValue::from_str(&format_authorization_header(&auth)).expect("header value"),
        );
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

fn operator_client(scenario: &SimnetScenario<'_>, cassette: &TapeKey) -> Client {
    let identity = Arc::new(copy_keypair(cassette.keypair()));
    scenario.reader_sdk(identity).expect("operator sdk")
}

/// Build an SDK client presenting `operator`'s mTLS identity and paying tx fees with the simnet admin
fn paying_operator(scenario: &SimnetScenario<'_>, operator: &impl TapeOperator) -> Client {
    let identity = Arc::new(copy_keypair(operator.keypair()));
    let payer = CryptoKeypair::from_solana_keypair(scenario.harness.admin())
        .expect("convert admin payer");

    scenario
        .reader_sdk(identity)
        .expect("operator sdk")
        .with_payer(payer)
}

/// Build the reader's client with a funded wallet of its own, for writes that carry `flags`
fn paying_reader(
    scenario: &SimnetScenario<'_>,
    identity: &Arc<CryptoKeypair>,
    flags: u64,
) -> Client {
    let wallet = Keypair::new();
    scenario
        .harness
        .chain()
        .airdrop(&wallet.pubkey(), WALLET_LAMPORTS)
        .expect("fund the reader's wallet");
    let payer = CryptoKeypair::from_solana_keypair(&wallet).expect("wallet keypair");

    scenario
        .reader_sdk(identity.clone())
        .expect("reader sdk")
        .with_payer(payer)
        .with_write_options(WriteOptions {
            flags,
            ..WriteOptions::default()
        })
}

fn copy_keypair(keypair: &CryptoKeypair) -> CryptoKeypair {
    CryptoKeypair::from_keypair_bytes(keypair.to_keypair_bytes()).expect("copy the keypair")
}

fn stored_name(key: &ReadKey, name: &str) -> String {
    key.encrypt_name(name.as_bytes()).expect("encrypt the name")
}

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

async fn read_track(client: &Client, key: &ReadKey, track: &Address) -> Vec<u8> {
    let mut plain = Vec::new();
    client
        .read_private_track_into(key, track, &mut plain)
        .await
        .expect("read the private track by address");

    plain
}

async fn read_stored(
    client: &Client,
    track: &Address,
    stored_file: &str,
) -> Result<Vec<u8>, TapedriveError> {
    let presented = Some(stored_file.as_bytes().to_vec());

    with_object_name(presented, client.read(track)).await
}

fn is_refused<Value>(read: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Peer(ApiError::ServerError { status, .. })) = read else {
        return false;
    };

    *status == StatusCode::FORBIDDEN.as_u16()
}

fn is_signer_refused<Value>(write: &Result<Value, TapedriveError>) -> bool {
    let Err(TapedriveError::Rpc(RpcError::Transaction { err: Some(error), .. })) = write else {
        return false;
    };

    matches!(
        error,
        TransactionError::InstructionError(_, InstructionError::InvalidAccountData)
    )
}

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
