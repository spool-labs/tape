use std::time::{Duration, Instant};

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::spooler::GroupIndex;
use tape_core::system::EpochPhase;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_crypto::Address;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, run_simnet_test,
};

// The cap is the group floor. A lower stake spare joins every epoch from past
// the cap, so the epoch still has a full group when a holder misses its join.
const HOLDERS: usize = TAPENET_GROUP_SIZE;
const NODE_COUNT: usize = HOLDERS + 1;
const SPARE_NODE: usize = HOLDERS;
const ABSENT_NODE: usize = 0;
const HOLDER_STAKE: u64 = 1_000;
const SPARE_STAKE: u64 = 500;

// The node joins epoch 2, then is down for all of epoch 2's join window.
const DOWN_EPOCH: EpochNumber = EpochNumber(2);
const MISSED_EPOCH: EpochNumber = EpochNumber(3);
const RETURN_EPOCH: EpochNumber = EpochNumber(4);

const POLL: Duration = Duration::from_millis(100);

// a node that misses the join for an epoch holds no spool in it, and takes
// its place back the epoch after
#[test]
fn missed_join() {
    run_simnet_test(missed_join_inner);
}

async fn missed_join_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let holders: Vec<usize> = (0..HOLDERS).collect();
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
        scenario
            .stake_many(&holders, HOLDER_STAKE)
            .await
            .expect("stake holders");
        scenario
            .stake_node(SPARE_NODE, SPARE_STAKE)
            .await
            .expect("stake spare node");
        scenario.start_network().await.expect("start network");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start runtimes");
    harness
        .scenario()
        .wait_nodes_healthy(health_timeout)
        .await
        .expect("nodes healthy");
    harness
        .scenario()
        .wait_nodes_active(&holders, active_timeout)
        .await
        .expect("holders active");

    // The node goes down with its join for epoch 2 on chain, so it holds a
    // spool there and sends no join from it.
    wait_joined(&harness, ABSENT_NODE, DOWN_EPOCH, active_timeout).await;
    harness
        .stop_nodes(&[ABSENT_NODE])
        .await
        .expect("stop the node");

    // The commit closes epoch 2's joins. The node comes back after it.
    wait_joins_closed(&harness, DOWN_EPOCH, epoch_timeout * 2).await;
    let missed = harness
        .scenario()
        .read_seat(ABSENT_NODE, MISSED_EPOCH)
        .await
        .expect("read the missed seat");
    assert!(missed.is_none(), "the node joined epoch 3 while it was down");
    harness
        .start_nodes_with_retry(&[ABSENT_NODE], 3, Duration::from_millis(200))
        .await
        .expect("restart the node");

    advance_to_epoch(&harness, MISSED_EPOCH, epoch_timeout).await;
    let absent = Address::from(harness.scenario().node_address(ABSENT_NODE));
    let group = harness
        .scenario()
        .read_group(MISSED_EPOCH, GroupIndex(0))
        .await
        .expect("read epoch 3 group");
    assert!(
        group.spools.iter().all(|spool| spool.node != absent),
        "the node holds a spool in the epoch it did not join"
    );
    let epoch = harness
        .scenario()
        .read_epoch_at(MISSED_EPOCH)
        .await
        .expect("read epoch 3");
    assert_eq!(
        epoch.joined_count, HOLDERS as u64,
        "every node but the absent one should count in epoch 3"
    );
    assert_eq!(
        epoch.active_count, HOLDERS as u64,
        "the spare should fill the absent node's place"
    );
    assert_eq!(
        read_spools(&harness, SPARE_NODE, MISSED_EPOCH).await,
        1,
        "the spare should hold the absent node's spool"
    );

    advance_to_epoch(&harness, RETURN_EPOCH, epoch_timeout).await;
    harness
        .scenario()
        .wait_nodes_active(&[ABSENT_NODE], active_timeout)
        .await
        .expect("the node is active again");
    assert_eq!(
        read_spools(&harness, ABSENT_NODE, RETURN_EPOCH).await,
        1,
        "the node did not take a spool back in epoch 4"
    );
    assert_eq!(
        read_spools(&harness, SPARE_NODE, RETURN_EPOCH).await,
        0,
        "the spare should join epoch 4 and hold no spool past the cap"
    );

    harness.stop_all().await.expect("stop runtimes");
}

// Wait until the node's join for the epoch is on chain.
async fn wait_joined(harness: &SimnetHarness, node: usize, epoch: EpochNumber, timeout: Duration) {
    let start = Instant::now();
    loop {
        let seat = harness
            .scenario()
            .read_seat(node, epoch)
            .await
            .expect("read seat");
        if seat.is_some() {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "node {node} did not join epoch {} within {timeout:?}",
            epoch.0
        );
        tokio::time::sleep(POLL).await;
    }
}

// Wait until the epoch has left Active, when the program refuses a join.
async fn wait_joins_closed(harness: &SimnetHarness, epoch: EpochNumber, timeout: Duration) {
    let start = Instant::now();
    loop {
        let account = harness
            .scenario()
            .read_epoch_at(epoch)
            .await
            .expect("read epoch");
        if account.state.phase() >= Some(EpochPhase::Closing) {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "epoch {} did not close its joins within {timeout:?}",
            epoch.0
        );
        tokio::time::sleep(POLL).await;
    }
}

// Advance epochs until the current epoch reaches the target.
async fn advance_to_epoch(harness: &SimnetHarness, target: EpochNumber, epoch_timeout: Duration) {
    let scenario = harness.scenario();
    loop {
        if scenario.current_epoch_number().await.expect("current epoch") >= target.0 {
            return;
        }
        scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance epoch toward target");
    }
}

// Read the spools a node's seat for the epoch holds. Panics when the node did
// not join it.
async fn read_spools(harness: &SimnetHarness, node: usize, epoch: EpochNumber) -> u64 {
    harness
        .scenario()
        .read_seat(node, epoch)
        .await
        .expect("read seat")
        .expect("node joined the epoch")
        .spools
}
