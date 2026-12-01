//! A node that restarts inside an epoch signs the assignment vote with the others.
//! Nodes only fail here and every count is k.

use std::time::Duration;

use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::system::EpochPhase;
use tape_core::thresholds::TrustModel;
use tape_core::types::{BasisPoints, EpochNumber};
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, run_simnet_test};

// The assignment vote needs three of the group's four signatures.
const THREE_OF_FOUR: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const RESTARTED_NODE: usize = 0;
const STOPPED_NODE: usize = 1;

const STAKE: u64 = 1_000;
const RESTART_EPOCH: EpochNumber = EpochNumber(2);

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

// a node restarted after the epoch's joins rebuilds them from its event log:
// with one other node down, the epoch closes only on its signature over the
// vote hash the other two signed
#[test]
fn restart_vote() {
    run_simnet_test(restart_vote_inner);
}

async fn restart_vote_inner() {
    let node_count = usize::from(THREE_OF_FOUR.n());
    let mut harness = SimnetBuilder::new()
        .network(THREE_OF_FOUR, TrustModel::Trusted)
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
        scenario.stake_all(STAKE).await.expect("stake nodes");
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
        .wait_nodes_active(&all, ACTIVE_TIMEOUT)
        .await
        .expect("all nodes active");

    let epoch = harness
        .scenario()
        .self_advance_epoch(EPOCH_TIMEOUT)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch, RESTART_EPOCH.0, "expected epoch 2");

    // Every join for epoch 3 is on chain and in every node's event log.
    harness
        .scenario()
        .wait_next_quorum(node_count, ACTIVE_TIMEOUT)
        .await
        .expect("every node joined epoch 3");
    harness
        .wait_ingest_current(ACTIVE_TIMEOUT)
        .await
        .expect("every node ingested the joins");

    // From here three nodes are left, so no vote lands without the restarted
    // node's signature.
    harness
        .stop_nodes(&[STOPPED_NODE])
        .await
        .expect("stop the other node");
    harness
        .stop_nodes(&[RESTARTED_NODE])
        .await
        .expect("stop the node");
    // The epoch has no vote hash before its commit, so the node signed
    // nothing for this vote before it went down.
    let open = harness.scenario().read_epoch().await.expect("read epoch 2");
    assert!(
        open.id == RESTART_EPOCH && open.state.phase() == Some(EpochPhase::Active),
        "both nodes should be down before the vote opens"
    );
    harness
        .start_nodes_with_retry(&[RESTARTED_NODE], 3, Duration::from_millis(200))
        .await
        .expect("restart the node");
    harness
        .scenario()
        .wait_node_healthy(RESTARTED_NODE, HEALTH_TIMEOUT)
        .await
        .expect("restarted node healthy");
    let next = harness
        .scenario()
        .read_epoch_at(RESTART_EPOCH.next())
        .await
        .expect("read epoch 3");
    assert!(
        !next.has_assignment_hash(),
        "the assignment vote landed before the restarted node was back"
    );

    let turned = harness
        .scenario()
        .wait_epoch_change(RESTART_EPOCH.0, EPOCH_TIMEOUT)
        .await
        .expect("the epoch closes with the restarted node signing");
    assert_eq!(turned, RESTART_EPOCH.next().0, "expected epoch 3");
    let seat = harness
        .scenario()
        .read_seat(RESTARTED_NODE, RESTART_EPOCH.next())
        .await
        .expect("read the restarted node's seat");
    assert!(
        seat.is_some_and(|seat| seat.spools == 1),
        "the restarted node should hold its spool in epoch 3"
    );

    harness.stop_all().await.expect("stop runtimes");
}
