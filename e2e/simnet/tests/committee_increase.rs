use std::collections::HashSet;
use std::time::Duration;

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::system::NodeStatus;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_crypto::Address;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetScenario, TAPENET_GROUP_SIZE, run_simnet_test,
};

const TARGET_GROUPS: u64 = 10;
const NODE_COUNT: usize = 25;
const GENESIS_STAKE: u64 = 1_000;
// Half the genesis nodes' stake, so the cap cuts the late nodes first, and
// with ten groups the stake split alone would give each of them spools.
const LATE_STAKE: u64 = 500;
// The group count is voted before genesis, so epoch 1's tally counts it and
// epoch 3 is the first with ten groups. The wider cap is voted in epoch 1
// after its joins, so epoch 2's tally counts it, it reaches System at the
// advance into epoch 3, and it cuts the active set built during epoch 3.
const GENESIS_EPOCH: EpochNumber = EpochNumber(1);
const CAPPED_EPOCH: EpochNumber = EpochNumber(2);
const CUT_EPOCH: EpochNumber = EpochNumber(3);
const WIDE_EPOCH: EpochNumber = EpochNumber(4);

// more nodes join than the cap allows: the highest-stake nodes hold every
// spool, also where the stake split would give the rest some, and the rest
// take spools in the first epoch built under a wider cap
#[test]
fn committee_increase() {
    run_simnet_test(committee_increase_inner);
}

async fn committee_increase_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let genesis_committee: Vec<usize> = (0..TAPENET_GROUP_SIZE).collect();
    let late_nodes: Vec<usize> = (TAPENET_GROUP_SIZE..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register nodes");
        scenario
            .stake_many(&genesis_committee, GENESIS_STAKE)
            .await
            .expect("stake genesis nodes");
        scenario
            .stake_many(&late_nodes, LATE_STAKE)
            .await
            .expect("stake late nodes");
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
    let scenario = harness.scenario();

    scenario
        .wait_nodes_healthy(health_timeout)
        .await
        .expect("nodes healthy");
    scenario
        .wait_nodes_active(&genesis_committee, active_timeout)
        .await
        .expect("genesis committee active");
    assert_eq!(
        scenario.committee_size().await.expect("committee size"),
        genesis_committee.len(),
        "unexpected genesis committee size"
    );

    let late_node_addresses = late_nodes
        .iter()
        .map(|&i| Address::from(scenario.node_address(i)))
        .collect::<HashSet<_>>();

    let genesis_owners = assert_group_owners(&scenario, 1, 1).await;
    assert!(
        late_node_addresses
            .iter()
            .all(|node| !genesis_owners.contains(node)),
        "late nodes should not own genesis spools"
    );

    // Every join for epoch 2 is on chain, so none of them carries the wider
    // cap, and it lands one epoch behind the group count.
    scenario
        .wait_next_joined(NODE_COUNT, active_timeout)
        .await
        .expect("every node joined epoch 2");
    scenario
        .set_committee_size_many(&all, NODE_COUNT as u64)
        .await
        .expect("set committee size preferences");
    assert_eq!(
        scenario.current_epoch_number().await.expect("current epoch"),
        GENESIS_EPOCH.0,
        "the committee size votes should land in epoch 1"
    );

    // Every node joined epoch 2, and its assignment was built under the
    // genesis cap.
    let epoch2 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, CAPPED_EPOCH.0, "expected epoch 2");
    scenario
        .wait_nodes_active(&genesis_committee, active_timeout)
        .await
        .expect("genesis committee active at epoch 2");
    let capped = scenario.read_epoch().await.expect("read epoch 2");
    assert_eq!(
        capped.joined_count, NODE_COUNT as u64,
        "every node should hold a seat for epoch 2"
    );
    assert_eq!(
        capped.active_count, TAPENET_GROUP_SIZE as u64,
        "the nodes with spools should stay within the cap"
    );
    for &node in &genesis_committee {
        let seat = scenario.read_seat(node, CAPPED_EPOCH).await.expect("read seat");
        assert!(
            seat.is_some_and(|seat| seat.spools == 1),
            "genesis node {node} should hold one spool under the cap"
        );
    }
    for &node in &late_nodes {
        assert_eq!(
            scenario.node_status(node),
            Some(NodeStatus::Standby),
            "late node {node} should not be active before the committee expands"
        );
        let seat = scenario.read_seat(node, CAPPED_EPOCH).await.expect("read seat");
        assert!(
            seat.is_some_and(|seat| seat.spools == 0),
            "late node {node} should hold a seat with no spools past the cap"
        );
    }
    let system = scenario.read_system().await.expect("read system");
    assert_eq!(
        system.committee_size, TAPENET_GROUP_SIZE as u64,
        "the cap should stay at the genesis size through epoch 2"
    );
    assert_eq!(
        scenario.committee_size().await.expect("committee size"),
        genesis_committee.len(),
        "unexpected epoch 2 committee size"
    );
    let capped_owners = assert_group_owners(&scenario, TARGET_GROUPS, 1).await;
    assert!(
        late_node_addresses
            .iter()
            .all(|node| !capped_owners.contains(node)),
        "late nodes should not own spools under the cap"
    );

    // Epoch 3's assignment is built during epoch 2: ten groups, under the
    // genesis cap. Ten groups are 200 spools and a node holds at most one
    // per group. The stake split over all 25 nodes would give each genesis
    // node nine and each late node four: the 200 largest quotients end at
    // 1,000 / 17, above a late node's fifth, 500 / 9. The cut at the cap
    // leaves the late nodes out, so each genesis node holds ten.
    scenario
        .wait_next_joined(NODE_COUNT, active_timeout)
        .await
        .expect("every node joined epoch 3");
    let epoch3 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 3");
    assert_eq!(epoch3, CUT_EPOCH.0, "expected epoch 3");
    scenario
        .wait_nodes_active(&genesis_committee, active_timeout)
        .await
        .expect("genesis committee active at epoch 3");
    let cut = scenario.read_epoch().await.expect("read epoch 3");
    assert_eq!(
        cut.joined_count, NODE_COUNT as u64,
        "every node should hold a seat for epoch 3"
    );
    assert_eq!(
        cut.active_count, TAPENET_GROUP_SIZE as u64,
        "the nodes with spools should stay within the cap across ten groups"
    );
    for &node in &genesis_committee {
        let seat = scenario.read_seat(node, CUT_EPOCH).await.expect("read seat");
        assert!(
            seat.is_some_and(|seat| seat.spools == TARGET_GROUPS),
            "genesis node {node} should hold one spool in every group"
        );
    }
    for &node in &late_nodes {
        let seat = scenario.read_seat(node, CUT_EPOCH).await.expect("read seat");
        assert!(
            seat.is_some_and(|seat| seat.spools == 0),
            "late node {node} should hold a seat with no spools past the cap"
        );
    }
    let system = scenario.read_system().await.expect("read system");
    assert_eq!(
        system.committee_size, NODE_COUNT as u64,
        "epoch 3 should carry the new committee-size preference"
    );
    assert_eq!(
        scenario.committee_size().await.expect("committee size"),
        genesis_committee.len(),
        "unexpected epoch 3 committee size"
    );
    let cut_owners = assert_group_owners(&scenario, TARGET_GROUPS, TARGET_GROUPS).await;
    assert!(
        late_node_addresses
            .iter()
            .all(|node| !cut_owners.contains(node)),
        "late nodes should not own spools past the cap"
    );

    // Epoch 4's assignment was built during epoch 3, under the voted cap.
    scenario
        .wait_next_joined(NODE_COUNT, active_timeout)
        .await
        .expect("every node joined epoch 4");
    let epoch4 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 4");
    assert_eq!(epoch4, WIDE_EPOCH.0, "expected epoch 4");
    assert_eq!(
        scenario.committee_size().await.expect("committee size"),
        NODE_COUNT,
        "the wider active set should appear in epoch 4"
    );
    let wide = scenario.read_epoch().await.expect("read epoch 4");
    assert_eq!(
        wide.active_count, NODE_COUNT as u64,
        "every node should hold a spool under the wider cap"
    );
    for &node in &late_nodes {
        let seat = scenario.read_seat(node, WIDE_EPOCH).await.expect("read seat");
        assert!(
            seat.is_some_and(|seat| seat.spools > 0),
            "late node {node} should hold spools under the wider cap"
        );
    }
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active once the committee expanded");

    let expanded_owners = assert_group_owners(&scenario, TARGET_GROUPS, TARGET_GROUPS).await;
    assert_ne!(
        genesis_owners, expanded_owners,
        "expected spool ownership to change after committee increase"
    );
    for node in &late_node_addresses {
        assert!(
            expanded_owners.contains(node),
            "late node {node} did not receive any spool ownership"
        );
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn assert_group_owners(
    scenario: &SimnetScenario<'_>,
    expected_target: u64,
    expected_live: u64,
) -> Vec<Address> {
    let system = scenario.read_system().await.expect("read system");

    assert_eq!(
        system.target_group_count, expected_target,
        "unexpected target group count"
    );
    assert_eq!(
        system.live_group_count, expected_live,
        "unexpected live group count"
    );

    let groups = scenario
        .read_groups(system.current_epoch, expected_live)
        .await
        .expect("read current groups");
    assert_eq!(groups.len(), expected_live as usize, "unexpected group count");

    let mut owners = Vec::with_capacity(expected_live as usize * TAPENET_GROUP_SIZE);
    for (index, group) in groups.iter().enumerate() {
        assert_eq!(
            group.epoch, system.current_epoch,
            "unexpected group epoch for group {index}"
        );
        assert_eq!(
            group.id.as_u64(), index as u64,
            "unexpected group id for group {index}"
        );

        for spool in &group.spools {
            assert_ne!(
                spool.node,
                Address::default(),
                "group {index} has empty spool owner"
            );
            owners.push(spool.node);
        }
    }

    owners
}
