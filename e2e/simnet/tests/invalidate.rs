use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::track::types::CompressedTrackProof;
use tape_core::types::{BasisPoints, StorageUnits};
use tape_crypto::address::Address;
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, SimnetHarness, run_simnet_test};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::tapedrive::Tapedrive;
use tape_store::ops::{ObjectInfoOps, TrackDataOps};
use tape_store::types::ObjectInfo;

const TARGET_GROUPS: u64 = 5;

#[test]
fn invalidate_track() {
    run_simnet_test(invalidate_track_inner);
}

async fn invalidate_track_inner() {
    let node_count = 20;
    let mut harness = SimnetBuilder::new()
        .node_count(node_count)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..node_count).collect();
    let health_timeout = Duration::from_secs(30);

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

    let active_timeout = Duration::from_secs(60);
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
    {
        let scenario = harness.scenario();

        scenario
            .wait_nodes_healthy(health_timeout)
            .await
            .expect("nodes healthy");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active");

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
            .expect("all nodes active at epoch 3");
    }

    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());

    let mut rng = StdRng::seed_from_u64(0x1BAD_7AC4);
    let blob_data = random_bytes(&mut rng, 128 * 1024);
    let reserve_capacity = StorageUnits::from_bytes(4 * blob_data.len() as u64)
        + StorageUnits::mb(2);

    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    let tape_address = tape_key.address();
    sdk.reserve(&tape_key, reserve_capacity, 8)
        .await
        .expect("reserve tape");

    let track = sdk
        .write_track(&tape_key, &blob_data)
        .await
        .expect("write blob track");
    assert!(track.is_registered(), "coded blob track starts Registered");

    let track_address = track.address();
    let certified = scenario
        .wait_for_certified_track(&track_address, epoch_timeout)
        .await
        .expect("blob track should certify via block");
    assert!(certified.is_certified(), "blob track should be certified");

    // `get_track_proof` returns the on-chain `Tape.tracks` leaf (`onchain_leaf`),
    // which stays `Registered` for non-system coded tracks even after block
    // certification marks the track `Certified`.
    let proof = wait_track_proof(&sdk, &track_address, active_timeout, |proof| {
        proof.state.is_registered() || proof.state.is_certified()
    })
    .await;

    let tape_before = sdk.get_tape(&tape_address).await.expect("tape before");
    assert_eq!(
        tape_before.used, track.size,
        "tape should charge the track size"
    );

    submit_invalidate(&harness, &proof)
        .await
        .expect("invalidate track");

    let tape_after = sdk.get_tape(&tape_address).await.expect("tape after");
    assert_eq!(
        tape_after.used,
        StorageUnits(0),
        "invalidation should return the track capacity"
    );
    assert_eq!(
        tape_after.capacity, tape_before.capacity,
        "capacity itself should not change"
    );

    // Nodes converge on the invalidated leaf once they ingest the event; the
    // proof only verifies against the updated on-chain root.
    let invalidated_proof = wait_track_proof(&sdk, &track_address, active_timeout, |proof| {
        proof.state.is_invalidated()
    })
    .await;

    let result = submit_invalidate(&harness, &invalidated_proof).await;
    assert!(result.is_err(), "re-invalidation must be rejected");

    let tape_after_retry = sdk.get_tape(&tape_address).await.expect("tape after retry");
    assert_eq!(
        tape_after_retry.used,
        StorageUnits(0),
        "rejected re-invalidation must not touch capacity"
    );

    let blob_data_b = random_bytes(&mut rng, 128 * 1024);
    let track_b = sdk
        .write_track(&tape_key, &blob_data_b)
        .await
        .expect("write blob track after invalidate");
    assert!(track_b.is_registered(), "second coded blob track starts Registered");
    let certified_b = scenario
        .wait_for_certified_track(&track_b.address(), epoch_timeout)
        .await
        .expect("second blob track should certify via block");
    assert!(certified_b.is_certified(), "second blob track should be certified");

    let tape_final = sdk.get_tape(&tape_address).await.expect("tape final");
    assert_eq!(
        tape_final.used, track_b.size,
        "returned capacity should be reusable"
    );

    // The second track was certified before this epoch turn, so the next
    // epoch's round counts it. An invalidate in that epoch must leave every
    // node counting it, or the round finds no agreement and the epoch never
    // turns.
    let epoch_before_counted = scenario
        .current_epoch_number()
        .await
        .expect("read epoch before counted round");
    let counted_epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to counted epoch");
    assert_eq!(
        counted_epoch,
        epoch_before_counted + 1,
        "expected epoch to advance by 1"
    );
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active at counted epoch");

    let counted_address = track_b.address();
    let counted_proof = wait_track_proof(&sdk, &counted_address, active_timeout, |proof| {
        proof.state.is_registered() || proof.state.is_certified()
    })
    .await;
    submit_invalidate(&harness, &counted_proof)
        .await
        .expect("invalidate a counted track");
    wait_kept_counted(&harness, counted_address, active_timeout).await;

    let final_epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance past counted epoch");
    assert_eq!(
        final_epoch,
        counted_epoch + 1,
        "expected epoch to advance past counted epoch"
    );
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active at final epoch");

    drop(sdk);
    harness.stop_all().await.expect("stop runtimes");
}

// Propose and submit `VoteInvalidation` txs from the live group.
async fn submit_invalidate(
    harness: &SimnetHarness,
    proof: &CompressedTrackProof,
) -> anyhow::Result<()> {
    harness.scenario().vote_invalidation(proof).await
}

// Wait until every node holds the invalid record that keeps the track counted, and its data.
async fn wait_kept_counted(harness: &SimnetHarness, track: Address, timeout: Duration) {
    let start = Instant::now();
    loop {
        let is_everywhere = harness.nodes().iter().all(|node| {
            let context = node.context();
            let info = context.store.get_object_info(track).expect("object info");
            let data = context.store.get_track_data(track).expect("track data");

            matches!(info, Some(ObjectInfo::Invalid { counted: Some(_), .. })) && data.is_some()
        });
        if is_everywhere {
            return;
        }
        if start.elapsed() >= timeout {
            panic!("timed out waiting for every node to keep the invalidated track counted");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// Poll peers for the track proof until one passes the accept predicate.
async fn wait_track_proof<Blockchain, Cluster>(
    sdk: &Tapedrive<Blockchain, Cluster>,
    track: &Address,
    timeout: Duration,
    accept: impl Fn(&CompressedTrackProof) -> bool,
) -> CompressedTrackProof
where
    Blockchain: tape_rpc::Rpc,
    Cluster: tape_protocol::Api,
{
    let start = Instant::now();
    loop {
        if let Ok(proof) = sdk.get_track_proof(track).await {
            if accept(&proof) {
                return proof;
            }
        }
        if start.elapsed() >= timeout {
            panic!("timed out waiting for a track proof");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn random_bytes(rng: &mut StdRng, len: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; len];
    rng.fill_bytes(&mut bytes);
    bytes
}
