//! More nodes than a group has spools reach Active with the commit window open.
//!
//! Two late nodes out-stake the two lowest genesis nodes and take their spools
//! in epoch 2. They stop before the turn, so epoch 2 stays in Sync until its
//! duration has passed. Once they return the epoch reaches Active, and the
//! program takes a commit as soon as n nodes have joined, with six nodes
//! joining. Which of them should win is undecided, so this records the outcome
//! and checks only what holds for every one.
//! Nodes only fail here and every count is k.

use std::time::{Duration, Instant};

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::system::EpochPhase;
use tape_core::thresholds::TrustModel;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_e2e_simnet::log::append_log;
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, SimnetHarness, run_simnet_test};

const THREE_OF_FOUR: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const GROUP_SIZE: usize = THREE_OF_FOUR.n() as usize;

/// Genesis seats the first n nodes, and these two hold the lowest stake of them
const BUMPED: [usize; 2] = [0, 1];
const SEATED: [usize; 2] = [2, 3];
const LATE: [usize; 2] = [GROUP_SIZE, GROUP_SIZE + 1];
const NODE_COUNT: usize = GROUP_SIZE + LATE.len();

const SEATED_STAKE: u64 = 1_000;
const BUMPED_STAKE: u64 = 500;
const LATE_STAKE: u64 = 3_000;

const GENESIS_EPOCH: EpochNumber = EpochNumber(1);
/// The late nodes hold two of this epoch's four spools, and Sync needs three
const STALLED_EPOCH: EpochNumber = EpochNumber(2);
const RACED_EPOCH: EpochNumber = EpochNumber(3);

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
const POLL: Duration = Duration::from_millis(100);

// an epoch whose Sync outlasted its duration still turns: the commit takes at
// least n joins, and the nodes with spools stay within the cap
#[test]
fn open_commit() {
    run_simnet_test(open_commit_inner);
}

async fn open_commit_inner() {
    let mut harness = start().await;

    // Every join for epoch 2 is on chain. The late nodes hold no spool in
    // epoch 1, so its votes land with them down.
    harness
        .scenario()
        .wait_next_joined(NODE_COUNT, ACTIVE_TIMEOUT)
        .await
        .expect("every node joined epoch 2");
    harness.stop_nodes(&LATE).await.expect("stop the late nodes");
    let turned = harness
        .scenario()
        .wait_epoch_change(GENESIS_EPOCH.0, EPOCH_TIMEOUT)
        .await
        .expect("epoch 1 turns");
    assert_eq!(turned, STALLED_EPOCH.0, "expected epoch 2");
    for &node in &LATE {
        let seat = harness
            .scenario()
            .read_seat(node, STALLED_EPOCH)
            .await
            .expect("read the late node's seat");
        assert!(
            seat.is_some_and(|seat| seat.spools == 1),
            "late node {node} should hold a spool in epoch 2"
        );
    }

    wait_window(&harness).await;
    harness
        .start_nodes_with_retry(&LATE, 3, Duration::from_millis(200))
        .await
        .expect("restart the late nodes");
    for &node in &LATE {
        harness
            .scenario()
            .wait_node_healthy(node, HEALTH_TIMEOUT)
            .await
            .expect("late node healthy");
    }

    let raced = harness
        .scenario()
        .wait_epoch_change(STALLED_EPOCH.0, EPOCH_TIMEOUT)
        .await
        .expect("the epoch turns after the commit");
    assert_eq!(raced, RACED_EPOCH.0, "expected epoch 3");

    let scenario = harness.scenario();
    let stalled = scenario
        .read_epoch_at(STALLED_EPOCH)
        .await
        .expect("read epoch 2");
    let epoch = scenario
        .read_epoch_at(RACED_EPOCH)
        .await
        .expect("read epoch 3");
    let mut spools = String::new();
    for node in 0..NODE_COUNT {
        let seat = scenario
            .read_seat(node, RACED_EPOCH)
            .await
            .expect("read seat");
        match seat {
            Some(seat) => spools.push_str(&format!(" node{node}={}", seat.spools)),
            None => spools.push_str(&format!(" node{node}=unjoined")),
        }
    }
    let outcome = format!(
        "open commit: joined={} holders={} spools:{spools}",
        epoch.joined_count, epoch.holder_count
    );
    println!("{outcome}");
    append_log(&outcome);

    // The cap was the committee size in force while epoch 3's assignment was
    // built, which epoch 2's settings hold.
    assert!(
        epoch.joined_count >= GROUP_SIZE as u64,
        "the commit landed with {} joins",
        epoch.joined_count
    );
    assert!(
        epoch.holder_count <= stalled.preferences.committee_size,
        "{} nodes hold spools past the cap",
        epoch.holder_count
    );

    harness.stop_all().await.expect("stop runtimes");
}

/// Start every node, with the genesis nodes seated and the late nodes staked
/// above them
async fn start() -> SimnetHarness {
    let mut harness = SimnetBuilder::new()
        .network(THREE_OF_FOUR, TrustModel::Trusted)
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");
    let genesis: Vec<usize> = (0..GROUP_SIZE).collect();

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register nodes");
        scenario
            .stake_many(&SEATED, SEATED_STAKE)
            .await
            .expect("stake seated nodes");
        scenario
            .stake_many(&BUMPED, BUMPED_STAKE)
            .await
            .expect("stake bumped nodes");
        scenario
            .stake_many(&LATE, LATE_STAKE)
            .await
            .expect("stake late nodes");
        scenario.start_network().await.expect("start network");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start runtimes");
    harness
        .scenario()
        .wait_nodes_healthy(HEALTH_TIMEOUT)
        .await
        .expect("nodes healthy");
    harness
        .scenario()
        .wait_nodes_active(&genesis, ACTIVE_TIMEOUT)
        .await
        .expect("genesis nodes active");

    harness
}

/// Wait until the chain clock has passed the stalled epoch's duration, with
/// the epoch still in Sync, so the program takes a commit the moment the
/// epoch is Active and n nodes have joined
async fn wait_window(harness: &SimnetHarness) {
    let deadline = Instant::now() + EPOCH_TIMEOUT;
    loop {
        let epoch = harness.scenario().read_epoch().await.expect("read epoch");
        assert_eq!(epoch.id, STALLED_EPOCH, "epoch 2 turned with two owners down");
        assert_eq!(
            epoch.state.phase(),
            Some(EpochPhase::Sync),
            "Sync should wait for a third spool"
        );

        let now = harness
            .chain()
            .rpc()
            .unix_timestamp()
            .expect("read the chain clock");
        let elapsed = now.saturating_sub(epoch.start_time);
        if elapsed >= epoch.preferences.epoch_duration.0 as i64 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the chain clock never passed epoch 2's duration"
        );
        tokio::time::sleep(POLL).await;
    }
}
