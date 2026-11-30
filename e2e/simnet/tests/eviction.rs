use std::time::{Duration, Instant};

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::spooler::GroupIndex;
use tape_core::system::NodeStatus;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_crypto::Address;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, run_simnet_test,
};

// The cap is the group floor. A lower stake spare joins every epoch from past
// the cap, so the active set refills after an eviction, and the evicted node
// later takes its place back by out-staking the spare.
const COMMITTEE_NODES: usize = TAPENET_GROUP_SIZE;
const NODE_COUNT: usize = COMMITTEE_NODES + 1;
const SPARE_NODE: usize = COMMITTEE_NODES;
const TARGET_GROUPS: u64 = 1;
const EVICT_NODE: usize = 0;
const SEATED_STAKE: u64 = 1_000;
const SPARE_STAKE: u64 = 500;
const STEADY_EPOCH: u64 = 3;
const VOTE_GROUP: GroupIndex = GroupIndex(0);
// Long enough for a node that signed proposals on its own to have landed one.
const UNSIGNED_WAIT: Duration = Duration::from_secs(5);

#[test]
fn eviction() {
    run_simnet_test(eviction_inner);
}

async fn eviction_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let committee: Vec<usize> = (0..COMMITTEE_NODES).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
    // Nothing has to be waited out: the vote opens on the proposal and lands
    // with the group's signatures.
    let evict_timeout = Duration::from_secs(90);

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register nodes");
        scenario
            .stake_many(&committee, SEATED_STAKE)
            .await
            .expect("stake committee nodes");
        scenario
            .stake_node(SPARE_NODE, SPARE_STAKE)
            .await
            .expect("stake spare node");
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

    harness
        .scenario()
        .wait_nodes_healthy(health_timeout)
        .await
        .expect("nodes healthy");
    harness
        .scenario()
        .wait_nodes_active(&committee, active_timeout)
        .await
        .expect("committee active");

    // Settle into a steady state a few epochs in.
    advance_to_epoch(&harness, EpochNumber(STEADY_EPOCH), epoch_timeout).await;

    let target = Address::from(harness.scenario().node_address(EVICT_NODE));

    // No node acts on a proposal. With the vote open and nobody signing by
    // hand, the target is not suspended.
    harness
        .scenario()
        .propose_eviction(EVICT_NODE)
        .await
        .expect("propose the eviction");
    tokio::time::sleep(UNSIGNED_WAIT).await;
    let untouched = harness
        .scenario()
        .read_node(EVICT_NODE)
        .await
        .expect("read target node");
    assert_eq!(
        untouched.suspended_until,
        EpochNumber(0),
        "a node signed an eviction on its own"
    );

    // The test now casts the vote itself, with the holders' keys. The target
    // stays up and answers everything asked of it.
    let target_epoch = wait_eviction_landed(&harness, evict_timeout).await;

    // The landing vote cleared the target's seat for the epoch it targeted.
    let cleared = harness
        .scenario()
        .read_seat(EVICT_NODE, target_epoch)
        .await
        .expect("read target seat");
    assert!(
        cleared.is_none(),
        "evicted node still holds a seat for epoch {}",
        target_epoch.0
    );

    // Advance into the target epoch and confirm the node holds no spool in
    // it. The spare joined every epoch from past the cap, and now takes the
    // freed place in the active set.
    advance_to_epoch(&harness, target_epoch, epoch_timeout).await;
    assert_eq!(
        harness.scenario().node_status(EVICT_NODE),
        Some(NodeStatus::Standby),
        "evicted node should be standby in the target epoch"
    );
    let group = harness
        .scenario()
        .read_group(target_epoch, VOTE_GROUP)
        .await
        .expect("read target group");
    assert!(
        group.spools.iter().all(|spool| spool.node != target),
        "evicted node still holds a spool in the target epoch"
    );
    let epoch = harness
        .scenario()
        .read_epoch_at(target_epoch)
        .await
        .expect("read target epoch");
    assert_eq!(
        epoch.joined_count, COMMITTEE_NODES as u64,
        "every node but the target should count in the target epoch"
    );
    assert_eq!(
        epoch.holder_count, COMMITTEE_NODES as u64,
        "every place should stay filled after the spare backfills"
    );
    assert_eq!(
        read_spools(&harness, SPARE_NODE, target_epoch).await,
        1,
        "the spare should hold the freed spool"
    );

    // After the one-epoch cooldown suspended_until passes, and the node takes
    // its place back by out-staking the spare, which the cap cuts again.
    let rejoin_epoch = target_epoch.next();
    advance_to_epoch(&harness, rejoin_epoch, epoch_timeout).await;
    harness
        .scenario()
        .wait_nodes_active(&[EVICT_NODE], active_timeout)
        .await
        .expect("evicted node rejoins after cooldown");
    assert_eq!(
        read_spools(&harness, EVICT_NODE, rejoin_epoch).await,
        1,
        "node did not take a spool back in epoch {} after cooldown",
        rejoin_epoch.0
    );
    assert_eq!(
        read_spools(&harness, SPARE_NODE, rejoin_epoch).await,
        0,
        "the spare should join epoch {} and hold no spool past the cap",
        rejoin_epoch.0
    );

    harness.stop_all().await.expect("stop runtimes");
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

// Propose the eviction, cast the group's vote by hand, and poll the target
// node account until its suspension lands, returning the epoch it is suspended
// through. A proposal expires with its voting epoch, so the poll proposes and
// votes again each round; a duplicate of either is rejected, which the poll
// ignores.
async fn wait_eviction_landed(harness: &SimnetHarness, timeout: Duration) -> EpochNumber {
    let start = Instant::now();
    loop {
        let _ = harness.scenario().propose_eviction(EVICT_NODE).await;
        let _ = harness.scenario().vote_eviction(EVICT_NODE, VOTE_GROUP).await;

        let suspended = harness
            .scenario()
            .read_node(EVICT_NODE)
            .await
            .expect("read target node")
            .suspended_until;
        if suspended != EpochNumber(0) {
            return suspended;
        }
        assert!(
            start.elapsed() < timeout,
            "eviction did not land within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
