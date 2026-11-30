use std::time::Duration;

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::bft::is_supermajority;
use tape_core::system::NodePreferences;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, TAPENET_GROUP_SIZE, run_simnet_test};

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const WIDE_SIZE: u64 = NODE_COUNT as u64 + 4;

// One group, so every node holds one spool and votes with a weight of one.
const PASSING_VOTES: usize = 14;
const FAILING_VOTES: usize = 13;
const _: () = assert!(is_supermajority(PASSING_VOTES as u64, NODE_COUNT as u64));
const _: () = assert!(!is_supermajority(FAILING_VOTES as u64, NODE_COUNT as u64));

// The votes are set in epoch 1 after its joins, so the joins sent in epoch 2
// carry them, epoch 2's tally counts them, and its result is on the epoch 3
// account and on System from the advance into epoch 3.
const VOTE_EPOCH: EpochNumber = EpochNumber(1);
const COUNTED_EPOCH: EpochNumber = EpochNumber(2);
const RESULT_EPOCH: EpochNumber = EpochNumber(3);

// a setting voted by two thirds of the weight is adopted on schedule, and one
// voted by less stays as it was
#[test]
fn settings_vote() {
    run_simnet_test(settings_vote_inner);
}

async fn settings_vote_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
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

    let genesis = scenario.read_epoch().await.expect("read epoch 1").preferences;
    let long_cadence = genesis.challenge_cadence * 2;

    // Every join for epoch 2 is on chain, so none of them carries the votes.
    scenario
        .wait_next_quorum(NODE_COUNT, active_timeout)
        .await
        .expect("every node joined epoch 2");
    scenario
        .set_committee_size_many(&all[..PASSING_VOTES], WIDE_SIZE)
        .await
        .expect("vote the wider committee size");
    scenario
        .set_challenge_cadence_many(&all[..FAILING_VOTES], long_cadence)
        .await
        .expect("vote the longer cadence");
    assert_eq!(
        scenario.current_epoch_number().await.expect("current epoch"),
        VOTE_EPOCH.0,
        "the votes should land in epoch 1"
    );

    let epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch, COUNTED_EPOCH.0, "expected epoch 2");
    let counted = scenario.read_epoch().await.expect("read epoch 2");
    assert_eq!(
        counted.preferences, genesis,
        "epoch 1's tally should count none of the votes"
    );
    let system = scenario.read_system().await.expect("read system");
    assert_eq!(
        system.committee_size, NODE_COUNT as u64,
        "the cap should stay at the genesis size through epoch 2"
    );

    let epoch = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 3");
    assert_eq!(epoch, RESULT_EPOCH.0, "expected epoch 3");
    let result = scenario.read_epoch().await.expect("read epoch 3");
    let expected = NodePreferences {
        committee_size: WIDE_SIZE,
        ..genesis
    };
    assert_eq!(
        result.preferences, expected,
        "epoch 2's tally should adopt the size {PASSING_VOTES} nodes voted \
         and keep the cadence {FAILING_VOTES} nodes voted to change"
    );
    let system = scenario.read_system().await.expect("read system");
    assert_eq!(
        system.committee_size, WIDE_SIZE,
        "the advance into epoch 3 should copy the voted size to System"
    );

    harness.stop_all().await.expect("stop runtimes");
}
