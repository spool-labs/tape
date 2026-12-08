use std::sync::Arc;
use std::time::{Duration, Instant};

use tape_peer_http::HybridApi;
use rpc_litesvm::LiteSvmRpc;
use tape_api::program::tapedrive::TrackAddress;
use tape_replay::wire::Block;
use tape_replay::{parse, RawInstruction};
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::tape::TapeFlags;
use tape_core::track::data::BlobData;
use tape_core::track::types::{CompressedTrack, KeyKind, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, StorageUnits, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::hash::{hash, Hash};
use tape_e2e_simnet::fixtures::store_scan::{find_in_store, holds};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, SimnetScenario, TAPENET_GROUP_SIZE,
    run_simnet_test,
};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::read_key::ReadKey;
use tape_privacy::object::header::is_well_formed;
use tape_privacy::object::types::{EncryptedLength, PlainObjectMeta};
use tape_protocol::api::FindTrackVersion;
use tape_rpc::Rpc;
use tape_sdk::error::TapedriveError;
use tape_sdk::keys::operator::{TapeDelegate, TapeOperator};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::ListObjectsQuery;
use tape_sdk::tapedrive::Tapedrive;
use tape_sdk::config::WriteOptions;

const TARGET_GROUPS: u64 = 1;
const SHARE_TTL: Duration = Duration::from_secs(3600);
const VISIBILITY_TIMEOUT: Duration = Duration::from_secs(120);
/// A run of a payload this long shows up in no other bytes by chance
const RUN_BYTES: usize = 32;

const NAME: &str = "private/notes.txt";
const TINY_NAME: &str = "private/tiny.txt";
const COPY_NAME: &str = "private/copy.txt";

type Client = Tapedrive<LiteSvmRpc, HybridApi>;

// an owner's private objects are encrypted under encrypted names, serve only to a reader with a share token, and decrypt only with the read key
#[test]
fn private_tracks() {
    run_simnet_test(private_tracks_inner);
}

async fn private_tracks_inner() {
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
    let tape_account = owner
        .reserve(&bucket, StorageUnits::mb(4), 4)
        .await
        .expect("reserve bucket tape");
    let read_key = bucket
        .derive_read_key(&tape_account)
        .expect("derive the read key")
        .expect("a cassette gives a read key");

    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    let first_slot = harness
        .chain()
        .current_slot()
        .await
        .expect("slot before the writes");
    let data = vec![0x5Au8; 64 * 1024];
    let first_track = writer
        .put_object(&bucket, NAME, &data, Some("text/plain"))
        .await
        .expect("private coded write");
    let tiny = b"a short note".to_vec();
    let tiny_track = writer
        .put_object(&bucket, TINY_NAME, &tiny, Some("text/plain"))
        .await
        .expect("private inline write");
    let stored_tiny_name = read_key
        .encrypt_name(TINY_NAME.as_bytes())
        .expect("encrypt the tiny name");
    // the write has just landed, and the lookup by name finds it with no wait for ingest or a listing
    let found = wait_named_track(&owner, &tape, stored_tiny_name.as_bytes()).await;
    assert_eq!(found.address(), tiny_track, "the lookup by name should find the inline write");
    assert_eq!(found.key_kind_enum(), Some(KeyKind::Name));
    assert!(found.is_inline(), "the short note should be an inline track");
    // a plain name or a run of plaintext, on chain or in a store, would show the file
    let plain_runs: [&[u8]; 4] = [NAME.as_bytes(), TINY_NAME.as_bytes(), &data[..RUN_BYTES], &tiny];

    let stored_name = read_key.encrypt_name(NAME.as_bytes()).expect("encrypt the name");
    let key_hash = hash(stored_name.as_bytes());
    wait_track_visible(&owner, &tape, key_hash).await;

    // the chain holds the encrypted names and no content type, so the plain name finds no track
    let by_plain_name = owner
        .find_track(&tape, hash(NAME.as_bytes()), KeyKind::Name, FindTrackVersion::Latest)
        .await;
    assert!(by_plain_name.is_err(), "the plain name should find no track");
    assert_listed_encrypted(&owner, &read_key, &[NAME, TINY_NAME]).await;
    let stored_names = [stored_name.as_str(), stored_tiny_name.as_str()];
    assert_chain_encrypted(&harness, &bucket, first_slot, &stored_names, &plain_runs).await;

    // a caller with no mTLS identity and no share token cannot fetch either object
    assert!(owner.get_object(&tape, &stored_name).await.is_err());
    assert!(owner.get_object(&tape, &stored_tiny_name).await.is_err());
    assert!(read_private(&owner, &read_key, NAME).await.is_err());

    let payer = CryptoKeypair::from_solana_keypair(harness.admin()).expect("convert admin payer");
    let bucket_op = operator_client(&scenario, &bucket).with_payer(payer);
    let reader_identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let reader_addr = reader_identity.pubkey().address();
    bucket_op
        .register_reader(&reader_identity)
        .await
        .expect("register reader PQ key");
    let share_info = bucket_op
        .share(&bucket, NAME.as_bytes(), reader_addr, SHARE_TTL)
        .await
        .expect("share one object");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the share");
    let reader = scenario.reader_sdk(reader_identity.clone()).expect("reader sdk");
    let shared_key = reader
        .decrypt_share(&share_info, &reader_identity)
        .await
        .expect("decrypt shared object key");

    // an existing read gives the encrypted object, and a private read with the read key gives the plaintext
    let stored = reader.get_object(&tape, &stored_name).await.expect("shared read");
    assert!(
        is_well_formed(&stored, EncryptedLength(stored.len() as u64)),
        "an existing read should give the encrypted object"
    );
    assert!(stored.len() > data.len(), "the stored object should hold the header and the tags");
    let (meta, plain) = read_private(&reader, &shared_key, NAME).await.expect("private read");
    assert_eq!(plain, data, "private coded object should round-trip");
    assert_eq!(meta.size, StorageUnits::from_bytes(data.len() as u64));
    assert_eq!(meta.content_type, ContentType::TextPlain);

    let mut by_address = Vec::new();
    reader
        .read_private_into(&shared_key, &first_track, NAME.as_bytes(), &mut by_address)
        .await
        .expect("private read by track address");
    assert_eq!(by_address, data, "the private track should decrypt by its address");

    // the plain name finds no object, and another name's key decrypts nothing
    assert!(reader.get_object(&tape, NAME).await.is_err());
    let mut wrong_name = Vec::new();
    let refused = reader
        .read_private_into(&read_key, &first_track, TINY_NAME.as_bytes(), &mut wrong_name)
        .await;
    assert!(refused.is_err(), "another name's key should decrypt nothing");
    assert!(wrong_name.is_empty(), "a refused decrypt should write no plaintext");

    // direct operator mTLS reads every track on the tape without any on-chain Permission PDA
    let tape_reader = operator_client(&scenario, &bucket);
    let (tiny_meta, plain_tiny) = read_private(&tape_reader, &read_key, TINY_NAME)
        .await
        .expect("operator direct mTLS read");
    assert_eq!(plain_tiny, tiny, "private inline object should round-trip");
    assert_eq!(tiny_meta.content_type, ContentType::TextPlain);

    // every node has replayed both writes, and the walk looks for them as plain bytes and as stored ones
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the private writes");
    let stored_tiny = tape_reader
        .get_object(&tape, &stored_tiny_name)
        .await
        .expect("read the stored inline file");
    let stored_run = &stored[stored.len() / 2..][..RUN_BYTES];
    let held: [&[u8]; 4] = [
        stored_name.as_bytes(),
        stored_tiny_name.as_bytes(),
        stored_run,
        &stored_tiny,
    ];
    assert_stores_encrypted(&harness, &plain_runs, &held);

    // an unshared identity is refused
    let impostor = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    let borrowed = scenario.reader_sdk(impostor).expect("impostor sdk");
    assert!(borrowed.get_object(&tape, &stored_name).await.is_err());
    assert!(read_private(&borrowed, &read_key, NAME).await.is_err());

    // zero TTL is rejected, and a short-lived share expires on the nodes
    let zero_ttl = owner
        .share(&bucket, NAME.as_bytes(), reader_addr, Duration::from_secs(0))
        .await;
    assert!(matches!(zero_ttl, Err(TapedriveError::InvalidArgument(_))));
    let expiring_identity = Arc::new(CryptoKeypair::new(&mut rand::thread_rng()));
    bucket_op
        .register_reader(&expiring_identity)
        .await
        .expect("register expiring reader PQ key");
    bucket_op
        .share(
            &bucket,
            NAME.as_bytes(),
            expiring_identity.pubkey().address(),
            Duration::from_secs(1),
        )
        .await
        .expect("share with 1s lifetime");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the expiring share");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let stale = scenario.reader_sdk(expiring_identity).expect("expiring reader sdk");
    assert!(stale.get_object(&tape, &stored_name).await.is_err());

    // a put-over keeps the name, so the share for that key opens the new version once certified
    let previous = track_number(&owner, &tape, key_hash).await;
    let second = vec![0xA5u8; 32 * 1024];
    let second_track = writer
        .put_object(&bucket, NAME, &second, Some("text/plain"))
        .await
        .expect("put over the private object");
    // reads go to whichever node answers first, so every node must hold the put-over
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the put-over");
    wait_track_advanced(&owner, &tape, key_hash, previous).await;
    scenario
        .wait_for_certified_track(&second_track, VISIBILITY_TIMEOUT)
        .await
        .expect("put-over track should certify via block");
    let (_, read_over) = read_private(&reader, &shared_key, NAME)
        .await
        .expect("read the put-over");
    assert_eq!(read_over, second, "the put-over should round-trip");

    // the same bytes under one name encrypt to the same stored bytes, and under another name they differ
    let again_track = writer
        .put_object(&bucket, NAME, &second, Some("text/plain"))
        .await
        .expect("write the same bytes again");
    let copy_track = writer
        .put_object(&bucket, COPY_NAME, &second, Some("text/plain"))
        .await
        .expect("write the same bytes under another name");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the repeated writes");
    let second_stored = tape_reader.read(&second_track).await.expect("read the second write");
    let again_stored = tape_reader.read(&again_track).await.expect("read the repeated write");
    let copy_stored = tape_reader.read(&copy_track).await.expect("read the copy");
    assert_eq!(second_stored, again_stored, "one name should encrypt equal bytes alike");
    assert_ne!(second_stored, copy_stored, "another name should encrypt the same bytes apart");
    assert_eq!(second_stored.len(), copy_stored.len());
    let second_record = owner.get_track(&second_track).await.expect("second track");
    let again_record = owner.get_track(&again_track).await.expect("repeated track");
    assert_eq!(second_record.content_address(), again_record.content_address());

    assert_refused_plain(&owner, &writer, &bucket, &tiny).await;

    bucket_op
        .unshare_all(&bucket)
        .await
        .expect("revoke all on-chain shares");
    harness
        .wait_ingest_current(VISIBILITY_TIMEOUT)
        .await
        .expect("nodes ingested the unshare");
    assert!(reader.get_object(&tape, &stored_name).await.is_err());
    assert!(read_private(&reader, &shared_key, NAME).await.is_err());
    // direct operator mTLS access survives unshare_all
    let (_, owner_tiny) = read_private(&tape_reader, &read_key, TINY_NAME)
        .await
        .expect("operator keeps direct access after unshare_all");
    assert_eq!(owner_tiny, tiny);

    harness.stop_all().await.expect("stop runtimes");
}

/// A delegate with no encryption key is refused plain bytes before any transaction, and a write that
/// leaves the private flag off a private tape hears that its bytes landed plain
async fn assert_refused_plain(owner: &Client, writer: &Client, bucket: &TapeKey, plain: &[u8]) {
    let delegate_keypair = CryptoKeypair::new(&mut rand::thread_rng());
    let delegate = TapeDelegate::new(delegate_keypair, bucket.address());
    let refused = writer
        .write_named_track_as(&delegate, "private/delegate.txt", ContentType::Unknown, plain, None)
        .await;
    assert!(
        matches!(refused, Err(TapedriveError::Privacy(PrivacyError::PlainBytes))),
        "a private write with no encryption key should be refused plain bytes"
    );

    let private_bucket = TapeKey::generate();
    owner
        .reserve_with_flags(&private_bucket, StorageUnits::mb(1), 4, TapeFlags::PRIVATE)
        .await
        .expect("reserve a private tape");
    let landed = owner.put_object(&private_bucket, "plain.txt", plain, None).await;
    assert!(
        matches!(landed, Err(TapedriveError::Privacy(PrivacyError::LandedPlain))),
        "a write with no private flag should hear that it landed plain on a private tape"
    );
    writer
        .put_object(&private_bucket, "encrypted.txt", plain, None)
        .await
        .expect("a write with the private flag should encrypt on a private tape");
}

/// The chain's blocks hold each write of the cassette under its encrypted name, with no content type and no plain bytes
///
/// An inline write puts its payload on chain, which has to be the encrypted object.
async fn assert_chain_encrypted(
    harness: &SimnetHarness,
    cassette: &TapeKey,
    first_slot: u64,
    stored_names: &[&str],
    plain: &[&[u8]],
) {
    let rpc = harness.chain().rpc();
    let profile = harness.config().profile;
    let tip = rpc.get_slot().await.expect("chain tip");
    let slots = rpc
        .get_blocks(first_slot, tip)
        .await
        .expect("slots that hold a block");

    let stored: Vec<&[u8]> = stored_names.iter().map(|name| name.as_bytes()).collect();
    let mut names = Vec::new();
    let mut is_stored_found = false;
    for slot in slots {
        let block = rpc.get_block(slot).await.expect("read the block");
        assert!(!block_holds(&block, plain), "the block at slot {slot} carries plain bytes");
        is_stored_found |= block_holds(&block, &stored);

        let parsed = parse(&block, profile).expect("parse the block");
        for instruction in parsed.raw_instructions {
            names.extend(encrypted_write_name(instruction, cassette));
        }
    }

    assert!(is_stored_found, "the walk should find the encrypted names the chain does hold");
    names.sort();
    let mut expected: Vec<String> = stored_names.iter().map(|name| name.to_string()).collect();
    expected.sort();
    assert_eq!(names, expected, "the chain should hold each write under its encrypted name");
}

/// The name a write instruction of the cassette carries, once its content type and inline bytes are checked
fn encrypted_write_name(instruction: RawInstruction, cassette: &TapeKey) -> Option<String> {
    let RawInstruction::TrackWrite { authority, object, value, .. } = instruction else {
        return None;
    };
    if authority != cassette.keypair().address() {
        return None;
    }

    let object = object.expect("a named write carries its name");
    assert_eq!(object.content_type, ContentType::Unknown, "the chain should hold no content type");
    if let BlobData::Inline(payload) = value {
        assert!(
            is_well_formed(&payload, EncryptedLength(payload.len() as u64)),
            "an inline write should put an encrypted object on chain"
        );
    }

    Some(String::from_utf8(object.name).expect("a stored name is text"))
}

/// Whether any instruction of a block carries one of these runs of bytes
fn block_holds(block: &Block, needles: &[&[u8]]) -> bool {
    for transaction in block.transactions.iter().flatten() {
        for instruction in &transaction.transaction.message.instructions {
            for needle in needles {
                if holds(&instruction.data, needle) {
                    return true;
                }
            }
        }
    }

    false
}

/// No node's store holds a plain name or a run of plaintext in any column family
///
/// The same walk finds the stored names and the stored bytes, so it reads rows as the nodes keep them.
fn assert_stores_encrypted(harness: &SimnetHarness, plain: &[&[u8]], held: &[&[u8]]) {
    for node in harness.nodes() {
        let store = node.context().store.clone();
        for needle in plain {
            let found = find_in_store(&store, needle).expect("walk the node's store");
            assert!(found.is_empty(), "node {} holds plain bytes in {found:?}", node.id());
        }
    }

    for needle in held {
        let mut holders = 0;
        for node in harness.nodes() {
            let found = find_in_store(&node.context().store, needle).expect("walk the node's store");
            if !found.is_empty() {
                holders += 1;
            }
        }
        assert!(holders > 0, "the walk should find the stored bytes on a node");
    }
}

/// The tape's listing holds each name encrypted, with no content type
async fn assert_listed_encrypted(client: &Client, read_key: &ReadKey, names: &[&str]) {
    let tape = read_key.tape();
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    let objects = loop {
        let page = client
            .list_objects(&tape, ListObjectsQuery::default())
            .await
            .expect("list objects");
        if page.objects.len() == names.len() {
            break page.objects;
        }
        assert!(Instant::now() < deadline, "the listing should hold {} objects", names.len());
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    let mut listed = Vec::with_capacity(objects.len());
    for object in &objects {
        assert_eq!(object.content_type, ContentType::Unknown, "the chain should hold no content type");
        let plain = read_key.decrypt_name(&object.name).expect("decrypt a listed name");
        assert_ne!(plain, object.name, "the chain should hold the encrypted name");
        listed.push(String::from_utf8(plain).expect("plain name should be utf-8"));
    }
    listed.sort();
    let mut expected: Vec<String> = names.iter().map(|name| name.to_string()).collect();
    expected.sort();
    assert_eq!(listed, expected, "the listing should decrypt to the plain names");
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

fn operator_client(scenario: &SimnetScenario<'_>, cassette: &TapeKey) -> Client {
    let identity = Arc::new(
        CryptoKeypair::from_keypair_bytes(cassette.keypair().to_keypair_bytes())
            .expect("copy cassette keypair"),
    );

    scenario.reader_sdk(identity).expect("operator sdk")
}

/// A write can confirm before every node replays its block, so reads by name wait for the track
async fn wait_track_visible(client: &Client, tape: &Address, key_hash: Hash) {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    while client.find_track(tape, key_hash, KeyKind::Name, FindTrackVersion::Latest).await.is_err() {
        assert!(Instant::now() < deadline, "track was not visible on nodes within {VISIBILITY_TIMEOUT:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Look a stored name up until a node that has seen its write answers, and return the leaf
async fn wait_named_track(client: &Client, tape: &Address, stored_name: &[u8]) -> CompressedTrack {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        if let Ok(track) = client.find_track_by_name(tape, stored_name).await {
            return track;
        }
        assert!(Instant::now() < deadline, "the name was not found on nodes within {VISIBILITY_TIMEOUT:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Ask the nodes for a name's latest version
async fn track_number(client: &Client, tape: &Address, key_hash: Hash) -> TrackNumber {
    client
        .find_track(tape, key_hash, KeyKind::Name, FindTrackVersion::Latest)
        .await
        .expect("track visible before the put-over")
        .track_number
}

/// Wait until the answering node's latest version for a name moves past `previous`
async fn wait_track_advanced(client: &Client, tape: &Address, key_hash: Hash, previous: TrackNumber) {
    let deadline = Instant::now() + VISIBILITY_TIMEOUT;
    loop {
        if let Ok(track) = client.find_track(tape, key_hash, KeyKind::Name, FindTrackVersion::Latest).await {
            if track.track_number > previous {
                return;
            }
        }
        assert!(Instant::now() < deadline, "nodes still report {previous:?} after {VISIBILITY_TIMEOUT:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
