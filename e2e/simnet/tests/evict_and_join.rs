//! An eviction and a standby's join in one epoch, in both orders.
//! Nodes only fail here and every count is k.

use std::time::{Duration, Instant};

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::spooler::{GroupIndex, VirtualGroup};
use tape_core::thresholds::TrustModel;
use tape_core::types::coin::TAPE;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_crypto::address::Address;
use tape_e2e_simnet::fixtures::err::is_already_joined;
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, SimnetHarness, run_simnet_test};

const THREE_OF_FOUR: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const GROUP_SIZE: usize = THREE_OF_FOUR.n() as usize;

/// The standby is registered and staked, and its operator joins for it
const STANDBY_NODE: usize = GROUP_SIZE;
const NODE_COUNT: usize = GROUP_SIZE + 1;

const STAKE: u64 = 1_000;
const VOTE_EPOCH: EpochNumber = EpochNumber(2);
const TARGET_EPOCH: EpochNumber = EpochNumber(3);

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const EVICT_TIMEOUT: Duration = Duration::from_secs(90);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

enum Order {
    EvictFirst,
    JoinFirst,
}

// the eviction lands, then the standby joins the same epoch
#[test]
fn evict_first() {
    run_simnet_test(|| evict_and_join_inner(Order::EvictFirst));
}

// the standby joins, then the eviction lands in the same epoch
#[test]
fn join_first() {
    run_simnet_test(|| evict_and_join_inner(Order::JoinFirst));
}

// either way the standby ends with the evicted node's spool, and every other
// owner keeps its own
async fn evict_and_join_inner(order: Order) {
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
        scenario.stake_all(STAKE).await.expect("stake nodes");
        scenario.start_network().await.expect("start network");
    }

    // The standby's runtime stays off, so nothing joins for it on its own.
    harness
        .start_nodes_with_retry(&genesis, 3, Duration::from_millis(200))
        .await
        .expect("start genesis runtimes");
    for &node in &genesis {
        harness
            .scenario()
            .wait_node_healthy(node, HEALTH_TIMEOUT)
            .await
            .expect("genesis node healthy");
    }
    harness
        .scenario()
        .wait_nodes_active(&genesis, ACTIVE_TIMEOUT)
        .await
        .expect("genesis nodes active");

    let epoch = harness
        .scenario()
        .self_advance_epoch(EPOCH_TIMEOUT)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch, VOTE_EPOCH.0, "expected epoch 2");
    harness
        .scenario()
        .wait_next_quorum(GROUP_SIZE, ACTIVE_TIMEOUT)
        .await
        .expect("every owner joined epoch 3");

    let before = owners(&harness).await;
    let target = before[0];
    match order {
        Order::EvictFirst => {
            let suspended = wait_eviction(&harness, target).await;
            assert_eq!(suspended, TARGET_EPOCH, "the eviction should land in epoch 2");
            assert_joined(&harness, GROUP_SIZE - 1).await;

            join_standby(&harness).await;
            assert_joined(&harness, GROUP_SIZE).await;
        }
        Order::JoinFirst => {
            join_standby(&harness).await;
            assert_joined(&harness, GROUP_SIZE + 1).await;

            let suspended = wait_eviction(&harness, target).await;
            assert_eq!(suspended, TARGET_EPOCH, "the eviction should land in epoch 2");
            assert_joined(&harness, GROUP_SIZE).await;
        }
    }

    // The program refuses a second join, and counts the standby once.
    let repeat = harness.scenario().join_committee(STANDBY_NODE).await;
    let refused = repeat.expect_err("a second join for epoch 3 landed");
    assert!(is_already_joined(&refused), "the second join failed with {refused:#}");
    assert_joined(&harness, GROUP_SIZE).await;

    harness
        .start_nodes_with_retry(&[STANDBY_NODE], 3, Duration::from_millis(200))
        .await
        .expect("start the standby");
    harness
        .scenario()
        .wait_node_healthy(STANDBY_NODE, HEALTH_TIMEOUT)
        .await
        .expect("standby healthy");

    let epoch = harness
        .scenario()
        .self_advance_epoch(EPOCH_TIMEOUT)
        .await
        .expect("advance to epoch 3");
    assert_eq!(epoch, TARGET_EPOCH.0, "expected epoch 3");

    // The standby took the evicted node's position, and no other moved.
    let after = owners(&harness).await;
    for position in 0..GROUP_SIZE {
        let old = before[position];
        let new = after[position];
        let expected = if old == target { STANDBY_NODE } else { old };
        assert_eq!(new, expected, "position {position} moved from node {old} to node {new}");
    }

    let scenario = harness.scenario();
    let evicted = scenario
        .read_seat(target, TARGET_EPOCH)
        .await
        .expect("read the evicted node's seat");
    assert!(evicted.is_none(), "the evicted node holds a seat for epoch 3");
    let standby = scenario
        .read_seat(STANDBY_NODE, TARGET_EPOCH)
        .await
        .expect("read the standby's seat");
    assert!(
        standby.is_some_and(|seat| seat.spools == 1),
        "the standby should hold a seat and one spool in epoch 3"
    );
    let turned = scenario.read_epoch().await.expect("read epoch 3");
    assert_eq!(turned.holder_count, GROUP_SIZE as u64, "every spool should have an owner");
    scenario
        .wait_nodes_active(&[STANDBY_NODE], ACTIVE_TIMEOUT)
        .await
        .expect("the standby is active");

    harness.stop_all().await.expect("stop runtimes");
}

/// Join epoch 3 for the standby, and check its seat is for that epoch
async fn join_standby(harness: &SimnetHarness) {
    let scenario = harness.scenario();
    scenario
        .join_committee(STANDBY_NODE)
        .await
        .expect("join for the standby");
    let seat = scenario
        .read_seat(STANDBY_NODE, TARGET_EPOCH)
        .await
        .expect("read the standby's seat");
    assert!(seat.is_some(), "the standby's join should land in epoch 2");
}

/// Check epoch 3's joined count, and its joined stake against the seats the
/// nodes hold for it
async fn assert_joined(harness: &SimnetHarness, count: usize) {
    let scenario = harness.scenario();
    let epoch = scenario
        .read_epoch_at(TARGET_EPOCH)
        .await
        .expect("read epoch 3");
    let seats = scenario
        .read_seats(TARGET_EPOCH)
        .await
        .expect("read the seats for epoch 3");
    let mut stake = TAPE(0);
    for seat in &seats {
        stake = stake.saturating_add(seat.stake);
    }

    assert_eq!(epoch.joined_count, count as u64, "joined count");
    assert_eq!(seats.len(), count, "seats for epoch 3");
    assert_eq!(epoch.joined_stake, stake, "joined stake");
}

/// The nodes that hold the group's spools this epoch, in spool order
async fn owners(harness: &SimnetHarness) -> Vec<usize> {
    let scenario = harness.scenario();
    let system = scenario.read_system().await.expect("read system");
    let live_group = system.live_group(VirtualGroup(0)).expect("live group");
    let account = scenario
        .read_group(system.current_epoch, live_group)
        .await
        .expect("read group");

    let mut owners = Vec::with_capacity(GROUP_SIZE);
    for spool in &account.spools[..GROUP_SIZE] {
        let mut owner = None;
        for index in 0..harness.nodes().len() {
            if Address::from(scenario.node_address(index)) == spool.node {
                owner = Some(index);
            }
        }
        owners.push(owner.expect("every spool has an owner in this cluster"));
    }

    owners
}

/// Propose the eviction and cast the group's vote by hand until it lands, and
/// return the epoch the node is suspended through
async fn wait_eviction(harness: &SimnetHarness, target: usize) -> EpochNumber {
    let deadline = Instant::now() + EVICT_TIMEOUT;
    loop {
        // A proposal expires with its epoch, and a repeat inside one epoch is refused.
        let _ = harness.scenario().propose_eviction(target).await;
        let _ = harness.scenario().vote_eviction(target, GroupIndex(0)).await;

        let suspended = harness
            .scenario()
            .read_node(target)
            .await
            .expect("read the node")
            .suspended_until;
        if suspended != EpochNumber(0) {
            return suspended;
        }
        assert!(Instant::now() < deadline, "the eviction never landed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
