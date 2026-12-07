use std::time::Duration;

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::types::{BasisPoints, ContentType, EpochNumber, StorageUnits};
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE, run_simnet_test};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::object::ObjectBatchItem;
use tape_store::ops::BlockOps;

const TARGET_GROUPS: u64 = 1;

/// Coded objects in the batch; each one certifies asynchronously via blocks.
const BATCH_ITEMS: usize = 4;

#[test]
fn epoch_turn_certify() {
    run_simnet_test(epoch_turn_certify_inner);
}

/// A coded batch uploaded during an epoch certifies asynchronously via blocks
/// (and/or close-out during `close_grace`) and stays certified and readable
/// across the epoch turn.
async fn epoch_turn_certify_inner() {
    let node_count = TAPENET_GROUP_SIZE;
    let mut harness = SimnetBuilder::new()
        .node_count(node_count)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..node_count).collect();
    let health_timeout = Duration::from_secs(30);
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
        .wait_nodes_healthy(health_timeout)
        .await
        .expect("nodes healthy");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active");
    let stored_epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");

    let sdk = scenario.sdk(harness.admin());
    let bucket = TapeKey::generate();

    sdk.reserve(&bucket, StorageUnits::mb(1), 4)
        .await
        .expect("reserve bucket tape");

    let payloads: Vec<(String, Vec<u8>)> = (0..BATCH_ITEMS)
        .map(|index| (format!("sheet-{index}.css"), vec![b'a' + index as u8; 4 * 1024]))
        .collect();
    let objects: Vec<ObjectBatchItem> = payloads
        .iter()
        .map(|(name, data)| ObjectBatchItem {
            name: name.clone(),
            data: data.clone(),
            content_type: ContentType::TextCss,
            plan: None,
        })
        .collect();

    let receipts = sdk
        .put_objects_batch(&bucket, objects)
        .await
        .expect("put batch during active epoch");
    assert_eq!(receipts.len(), BATCH_ITEMS, "every object gets a receipt");

    // Advance across the epoch turn (including close-out grace before Snapshot).
    let next_epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("turn the epoch across close-out grace");
    assert_eq!(
        next_epoch,
        stored_epoch + 1,
        "epoch should advance cleanly after close-out grace"
    );
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active after the turn");

    // Every running node must have cut blocks for `stored_epoch`.
    for node in harness.nodes() {
        let cuts = node
            .context()
            .store
            .iter_blocks_for_epoch(EpochNumber(stored_epoch))
            .expect("iter_blocks_for_epoch");
        assert!(
            !cuts.is_empty(),
            "node {} should have cut at least one block in epoch {stored_epoch}",
            node.id()
        );
    }

    // Every coded object in the batch must be certified on all nodes and readable.
    for (receipt, (name, expected)) in receipts.iter().zip(&payloads) {
        let track = scenario
            .wait_for_certified_track(&receipt.address, Duration::from_secs(30))
            .await
            .expect("batch track should be certified after the turn");
        assert!(
            track.is_certified(),
            "{} should be certified after the turn",
            receipt.name
        );

        let read = sdk
            .get_object(&bucket.address(), name)
            .await
            .expect("read batch object after epoch turn");
        assert_eq!(
            &read, expected,
            "{name} should round-trip identically after epoch turn"
        );
    }

    harness.stop_all().await.expect("stop runtimes");
}
