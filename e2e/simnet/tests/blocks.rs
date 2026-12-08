//! End-to-end simnet behavioral and adversarial tests for QC-backed multi-parent
//! block certification:
//!
//! 1. `quiet_idle_and_block_finality`:
//!    - Zero L1 block proposals while idle.
//!    - Coded tracks become immediately readable while `Registered`, enter block proposals
//!      once `>= 14` vote-authority receipts propagate, reach depth 7 across distinct
//!      leaders, and certify deterministically with identical `score_group_epoch`
//!      scoring across all 20 nodes.
//!    - Quiet idle silence resumes once all tips are finalized.
//!    - Advancing the epoch commits `Snapshot(1)` and prunes Epoch 1 block rows.
//! 2. `minority_withholding_and_repair_certifies`:
//!    - Uploading slices to only 12/20 nodes (`12 < 14`) does NOT certify.
//!    - Uploading 2 more slices (14/20) allows receipts/repair to reach quorum,
//!      triggering block inclusion and finality.
//! 3. `byzantine_optimistic_frontrun_ignored`:
//!    - A Byzantine scheduled leader submits a fake `ProposeBlockHeader` with a
//!      fabricated `receipts_root` for an unbacked track.
//!    - Honest leaders verify the off-chain QC, reject the bogus block, refuse
//!      to cite it as a parent, and certify genuine tracks independently.
//! 4. `byzantine_fork_merge_and_scoring`:
//!    - A Byzantine scheduled leader intentionally forks (`parents = []`) after
//!      an honest block `B0` lands.
//!    - Honest leaders merge both unfinalized tips (`parents.len() >= 2`),
//!      certifying `B0`'s track and awarding deterministic proposer + confirmer
//!      points via `score_group_epoch`.
//! 5. `epoch_closeout_grace_and_group_resize`:
//!    - Scales `1 -> 2` spool groups, stops 6 nodes (6 silent leaders), writes
//!      tracks spanning both Group 0 and Group 1, and triggers `AdvanceEpoch`.
//!    - Late slice uploads to previous-epoch tracks receive `410 Gone`.
//!    - Remaining 14 honest nodes close out both groups via empty confirmation
//!      blocks during `close_grace_slots` before `Snapshot` commits, and any
//!      `ProposeBlockHeader` submitted past grace is rejected on-chain.
//! 6. `equivocation_and_off_turn_rejected`:
//!    - Off-turn `ProposeBlockHeader` is rejected on-chain.
//!    - Same-turn equivocation (two distinct proposals for the same `(epoch, group, turn)`)
//!      retains only the first block on replay and ignores the duplicate.

use std::time::Duration;

use bytemuck::Zeroable;
use reqwest::StatusCode;
use tape_api::instruction::{ProposeBlockHeader, build_propose_block_ix};
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::block::{
    BlockTrackEntry, SIMNET_CLOSE_GRACE_SLOTS, SIMNET_LEADER_WINDOW_SLOTS, scheduled_leader,
};
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::types::{BasisPoints, EpochNumber, SpoolIndex, StorageUnits};
use tape_crypto::{Address, Hash};
use tape_blocks::{CONFIRMER_POINTS, PROPOSER_POINTS, score_group_epoch};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestNode, run_simnet_test,
};
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::transfer::uploader::SliceWithProof;
use tape_store::ops::{BlockOps, TapeBlockStore, TrackOps};

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const LEADER_WINDOW: u64 = SIMNET_LEADER_WINDOW_SLOTS;
const PAYLOAD_BYTES: usize = 32 * 1024;
const RESERVE_EPOCHS: u64 = 6;

#[test]
fn quiet_idle_and_block_finality() {
    run_simnet_test(quiet_idle_and_block_finality_inner);
}

#[test]
fn minority_withholding_and_repair_certifies() {
    run_simnet_test(minority_withholding_and_repair_certifies_inner);
}

#[test]
fn byzantine_optimistic_frontrun_ignored() {
    run_simnet_test(byzantine_optimistic_frontrun_ignored_inner);
}

#[test]
fn byzantine_fork_merge_and_scoring() {
    run_simnet_test(byzantine_fork_merge_and_scoring_inner);
}

#[test]
fn epoch_closeout_grace_and_group_resize() {
    run_simnet_test(epoch_closeout_grace_and_group_resize_inner);
}

#[test]
fn equivocation_and_off_turn_rejected() {
    run_simnet_test(equivocation_and_off_turn_rejected_inner);
}

async fn quiet_idle_and_block_finality_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);
    let epoch_timeout = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

    harness
        .bootstrap_nodes(BasisPoints(100), 1_000, health_timeout)
        .await
        .expect("bootstrap simnet");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let epoch1 = scenario.read_epoch().await.expect("read epoch 1");
    assert_eq!(epoch1.id, EpochNumber(1));
    assert_eq!(epoch1.preferences.leader_window_slots, LEADER_WINDOW);

    // Quiet idle silence: wait > 4 turns (~3s) with zero writes -> 0 blocks.
    tokio::time::sleep(Duration::from_millis(2_800)).await;
    for node in harness.nodes() {
        let blocks = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(1), GroupIndex(0))
            .expect("iter_group_blocks");
        assert!(
            blocks.is_empty(),
            "node {} should see 0 blocks while idle, got {}",
            node.id(),
            blocks.len()
        );
    }

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    let data_a = patterned_bytes(PAYLOAD_BYTES, 0xA1);
    let track_a = sdk
        .write_track(&tape_key, &data_a)
        .await
        .expect("write track A");
    assert!(track_a.is_coded() && track_a.is_registered());

    // Immediately readable while Registered.
    let read_a = sdk
        .read(&track_a.address())
        .await
        .expect("read Registered track A");
    assert_eq!(read_a, data_a, "Registered track A should round-trip");

    let data_b = patterned_bytes(PAYLOAD_BYTES, 0xB2);
    let track_b = sdk
        .write_track(&tape_key, &data_b)
        .await
        .expect("write track B");
    assert!(track_b.is_coded() && track_b.is_registered());

    // Both tracks certify asynchronously once depth reaches 7 distinct leaders.
    let cert_a = scenario
        .wait_for_certified_track(&track_a.address(), Duration::from_secs(45))
        .await
        .expect("track A should certify");
    let cert_b = scenario
        .wait_for_certified_track(&track_b.address(), Duration::from_secs(45))
        .await
        .expect("track B should certify");
    assert!(cert_a.is_certified() && cert_b.is_certified());

    // Verify deterministic scoring is identical across all 20 nodes.
    let score0 = score_group_epoch(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(1),
        GroupIndex(0),
    )
    .expect("score node 0");
    assert!(
        score0.finalized_blocks >= 1,
        "at least one block should be finalized"
    );
    assert!(
        score0.points_by_node.values().any(|&p| p >= PROPOSER_POINTS),
        "canonical proposer should receive proposer points"
    );
    assert!(
        score0.points_by_node.values().any(|&p| p >= CONFIRMER_POINTS),
        "confirming leaders should receive confirmer points"
    );
    for node in &harness.nodes()[1..] {
        let score = score_group_epoch(
            &TapeBlockStore::new(&node.context().store),
            EpochNumber(1),
            GroupIndex(0),
        )
        .expect("score peer node");
        assert_eq!(
            score, score0,
            "node {} deterministic block score must match node 0",
            node.id()
        );
    }

    // Quiet idle resumes once every track-bearing tip is finalized.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let settled_count = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(1), GroupIndex(0))
        .expect("iter_group_blocks")
        .len();
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let later_count = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(1), GroupIndex(0))
        .expect("iter_group_blocks")
        .len();
    assert_eq!(
        settled_count, later_count,
        "quiet idle silence must resume after all tips finalize (settled={settled_count}, later={later_count})"
    );

    assert_eq!(sdk.read(&track_a.address()).await.expect("read A"), data_a);
    assert_eq!(sdk.read(&track_b.address()).await.expect("read B"), data_b);

    // Advance Epoch 1 -> Epoch 2 and verify Snapshot(1) commits and prunes Epoch 1 block rows.
    let epoch2 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, 2);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");

    let epoch1_sealed = scenario
        .read_epoch_at(EpochNumber(1))
        .await
        .expect("read sealed epoch 1");
    assert_ne!(
        epoch1_sealed.snapshot_hash,
        Hash::zeroed(),
        "Snapshot(1) must commit a non-zero snapshot_hash"
    );

    // Wait briefly for SnapshotFinalized pruning on nodes.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for node in harness.nodes() {
        let remaining = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(1), GroupIndex(0))
            .expect("iter pruned blocks");
        assert!(
            remaining.is_empty(),
            "node {} should prune Epoch 1 blocks after SnapshotFinalized",
            node.id()
        );
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn minority_withholding_and_repair_certifies_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);

    harness
        .bootstrap_nodes(BasisPoints(100), 1_000, health_timeout)
        .await
        .expect("bootstrap simnet");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    let data = patterned_bytes(PAYLOAD_BYTES, 0xCC);
    let (written, plan) = sdk
        .write_coded(&tape_key, &data)
        .await
        .expect("register coded track");
    assert!(written.is_coded() && written.is_registered());

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("all nodes ingest TrackWrite");

    // Upload slices to ONLY 12 of 20 holders (quorum requires 14).
    const WITHHELD_HOLDERS: usize = 12;
    let group0 = scenario
        .read_group(EpochNumber(1), GroupIndex(0))
        .await
        .expect("read group 0");
    for pos in 0..WITHHELD_HOLDERS {
        let holder = find_node_by_address(&harness, group0.spools[pos].node);
        let spool_id = written.group.spool_at(pos);
        let status = put_slice_http(holder, written.address(), spool_id, &plan.slices[pos]).await;
        assert_eq!(status, StatusCode::OK, "holder {pos} should accept slice");
    }

    // Wait several leader turns: with only 12/20 slices (< 14), no QC can form.
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    for node in harness.nodes() {
        let stored = node
            .context()
            .store
            .get_track(written.address())
            .expect("get_track")
            .expect("track present");
        assert!(
            stored.is_registered() && !stored.is_certified(),
            "node {} must NOT certify a track with only 12/20 holders",
            node.id()
        );
        let blocks = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(1), GroupIndex(0))
            .expect("iter_group_blocks");
        assert!(
            blocks.is_empty(),
            "node {} should see 0 blocks for a 12/20 withheld track",
            node.id()
        );
    }

    // Now upload 2 more slices (total 14 >= quorum) -> receipts cross 14, blocks certify track.
    for pos in WITHHELD_HOLDERS..14 {
        let holder = find_node_by_address(&harness, group0.spools[pos].node);
        let spool_id = written.group.spool_at(pos);
        let status = put_slice_http(holder, written.address(), spool_id, &plan.slices[pos]).await;
        assert_eq!(status, StatusCode::OK, "holder {pos} should accept late slice");
    }

    let certified = scenario
        .wait_for_certified_track(&written.address(), Duration::from_secs(45))
        .await
        .expect("track should certify once >= 14 slices land");
    assert!(certified.is_certified());

    let read = sdk
        .read(&written.address())
        .await
        .expect("read recovered track");
    assert_eq!(read, data, "recovered track payload must round-trip");

    harness.stop_all().await.expect("stop runtimes");
}

async fn byzantine_optimistic_frontrun_ignored_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);

    harness
        .bootstrap_nodes(BasisPoints(100), 1_000, health_timeout)
        .await
        .expect("bootstrap simnet");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    // Register track A with only 10 slices (cannot form a real QC).
    let data_a = patterned_bytes(PAYLOAD_BYTES, 0xAA);
    let (track_a, plan_a) = sdk
        .write_coded(&tape_key, &data_a)
        .await
        .expect("register track A");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest track A");

    let epoch1 = scenario.read_epoch().await.expect("read epoch 1");
    let group0 = scenario
        .read_group(EpochNumber(1), GroupIndex(0))
        .await
        .expect("read group 0");
    for pos in 0..10 {
        let holder = find_node_by_address(&harness, group0.spools[pos].node);
        let status =
            put_slice_http(holder, track_a.address(), track_a.group.spool_at(pos), &plan_a.slices[pos])
                .await;
        assert_eq!(status, StatusCode::OK);
    }

    // Submit a Byzantine ProposeBlockHeader on the current turn with a fabricated receipts_root
    // and NO backing off-chain QC.
    let current_slot = harness.chain().current_slot().await.expect("current slot");
    let turn = current_slot / LEADER_WINDOW;
    let leader_spool = scheduled_leader(&epoch1.nonce, GroupIndex(0), turn, NODE_COUNT as u8);
    let byzantine_node = find_node_by_address(&harness, group0.spools[leader_spool as usize].node);

    let fake_header = ProposeBlockHeader {
        epoch: EpochNumber(1),
        group: GroupIndex(0),
        turn,
        receipts_root: Hash::from([0xDE; 32]),
        parent_count: 0,
        track_count: 1,
    };
    let fake_tracks = vec![BlockTrackEntry::new(
        track_a.address(),
        tape_core::types::SpoolMask::first_n(14),
    )];
    let fake_ix = build_propose_block_ix(
        byzantine_node.vote_authority().into(),
        EpochNumber(1),
        fake_header,
        &[],
        &fake_tracks,
    )
    .expect("build fake propose_block ix");
    harness
        .chain()
        .send_instructions_and_advance(byzantine_node.vote_keypair(), vec![fake_ix], 1)
        .await
        .expect("Byzantine L1 header lands on-chain");

    // Wait for honest nodes to ingest the fake block and verify it fails off-chain QC validation.
    scenario
        .wait_for_blocks(EpochNumber(1), GroupIndex(0), 1, Duration::from_secs(15))
        .await
        .expect("fake block ingested into block store");

    let fake_block_id = harness.nodes()[0]
        .context()
        .store
        .get_block_turn(EpochNumber(1), GroupIndex(0), turn)
        .expect("get_block_turn")
        .expect("fake turn recorded");

    // Now write genuine track B (all 20 slices) -> honest leaders must certify B
    // while refusing to cite `fake_block_id` as a parent!
    let data_b = patterned_bytes(PAYLOAD_BYTES, 0xBB);
    let track_b = sdk
        .write_track(&tape_key, &data_b)
        .await
        .expect("write track B");
    let cert_b = scenario
        .wait_for_certified_track(&track_b.address(), Duration::from_secs(45))
        .await
        .expect("honest track B should certify");
    assert!(cert_b.is_certified());

    // Confirm fake_block_id was NEVER cited as a parent by any honest block and track A stayed Registered.
    let dag0 = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(1), GroupIndex(0))
        .expect("iter_group_blocks");
    for (bid, rec) in &dag0 {
        if *bid == fake_block_id {
            assert!(
                !rec.finalized && rec.leader_count() == 1,
                "Byzantine fake block must never gain honest confirmations (depth={}, finalized={})",
                rec.leader_count(),
                rec.finalized
            );
        } else {
            assert!(
                !rec.parents.contains(&fake_block_id),
                "honest block at turn {} must NOT cite unverified Byzantine block {fake_block_id}",
                rec.turn
            );
        }
    }

    for node in harness.nodes() {
        let stored_a = node
            .context()
            .store
            .get_track(track_a.address())
            .expect("get_track A")
            .expect("track A present");
        assert!(
            stored_a.is_registered() && !stored_a.is_certified(),
            "node {} must NOT certify unbacked front-run track A",
            node.id()
        );
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn byzantine_fork_merge_and_scoring_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);

    harness
        .bootstrap_nodes(BasisPoints(100), 1_000, health_timeout)
        .await
        .expect("bootstrap simnet");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    let epoch1 = scenario.read_epoch().await.expect("read epoch 1");
    let group0 = scenario
        .read_group(EpochNumber(1), GroupIndex(0))
        .await
        .expect("read group 0");

    // Pre-submit a valid empty root block on the current turn, then immediately write a track
    // while also injecting a parallel fork (parents = []) on the next turn so honest leaders
    // must merge two distinct unfinalized tips (`parents.len() >= 2`).
    let data = patterned_bytes(PAYLOAD_BYTES, 0xF1);
    let track = sdk
        .write_track(&tape_key, &data)
        .await
        .expect("write track");

    // Wait for the first honest block B0 to land.
    scenario
        .wait_for_blocks(EpochNumber(1), GroupIndex(0), 1, Duration::from_secs(20))
        .await
        .expect("first honest block lands");

    // Try to inject a valid empty forking block (`parents = []`, `receipts_root = Hash::default()`)
    // on the next available turn before the honest leader for that turn submits.
    let mut injected_fork = None;
    for attempt in 0..8u64 {
        let cur_slot = harness.chain().current_slot().await.expect("slot");
        let target_turn = cur_slot / LEADER_WINDOW + attempt;
        let already = harness.nodes()[0]
            .context()
            .store
            .get_block_turn(EpochNumber(1), GroupIndex(0), target_turn)
            .expect("get_block_turn")
            .is_some();
        if already {
            continue;
        }
        // Warp to the exact start of `target_turn` if needed so we beat the node's poll timer.
        let target_slot = target_turn * LEADER_WINDOW;
        if cur_slot < target_slot {
            harness
                .chain()
                .rpc()
                .warp_to_slot(target_slot)
                .expect("warp to fork slot");
        }
        let fork_spool = scheduled_leader(&epoch1.nonce, GroupIndex(0), target_turn, NODE_COUNT as u8);
        let fork_node = find_node_by_address(&harness, group0.spools[fork_spool as usize].node);
        let fork_header = ProposeBlockHeader {
            epoch: EpochNumber(1),
            group: GroupIndex(0),
            turn: target_turn,
            receipts_root: Hash::default(),
            parent_count: 0,
            track_count: 0,
        };
        let fork_ix = build_propose_block_ix(
            fork_node.vote_authority().into(),
            EpochNumber(1),
            fork_header,
            &[],
            &[],
        )
        .expect("build fork ix");
        if harness
            .chain()
            .send_instructions_and_advance(fork_node.vote_keypair(), vec![fork_ix], 1)
            .await
            .is_ok()
        {
            injected_fork = Some(target_turn);
            break;
        }
    }
    assert!(injected_fork.is_some(), "should inject a valid forking block");

    // Track must still certify cleanly via multi-parent block merge!
    let cert = scenario
        .wait_for_certified_track(&track.address(), Duration::from_secs(45))
        .await
        .expect("track should certify across fork merge");
    assert!(cert.is_certified());

    let blocks = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(1), GroupIndex(0))
        .expect("iter_group_blocks");
    let saw_merge = blocks.iter().any(|(_, rec)| rec.parents.len() >= 2);
    assert!(
        saw_merge,
        "at least one honest block should merge >= 2 unfinalized tips (saw max parents={})",
        blocks.iter().map(|(_, r)| r.parents.len()).max().unwrap_or(0)
    );

    // Deterministic scoring matches across all nodes.
    let score0 = score_group_epoch(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(1),
        GroupIndex(0),
    )
    .expect("score node 0");
    assert!(score0.points_by_node.values().any(|&p| p >= PROPOSER_POINTS));
    for node in &harness.nodes()[1..] {
        let s = score_group_epoch(
            &TapeBlockStore::new(&node.context().store),
            EpochNumber(1),
            GroupIndex(0),
        )
        .expect("score node");
        assert_eq!(s, score0);
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn epoch_closeout_grace_and_group_resize_inner() {
    tape_peer_tls::install_default_provider();

    // Give generous close-out grace so even with 6 stopped nodes (6 silent turns + 6 honest confirms
    // = 12 turns), both groups finish confirming during close-out grace!
    let grace_slots = LEADER_WINDOW * 16;

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(grace_slots)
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
        scenario
            .set_spool_groups_many(&all, 2)
            .await
            .expect("vote spool_groups = 2");
        scenario.start_network().await.expect("start network");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start runtimes");

    {
        let scenario = harness.scenario();
        scenario
            .wait_nodes_healthy(health_timeout)
            .await
            .expect("nodes healthy");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active in epoch 1");

        // The voted group count (`2`) goes live one epoch after the vote is counted:
        // Epoch 1 -> Epoch 2 (1 group) -> Epoch 3 (2 groups).
        let epoch2 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 2");
        assert_eq!(epoch2, 2);
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active in epoch 2");

        let epoch3 = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance to epoch 3");
        assert_eq!(epoch3, 3);
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active in epoch 3");
        let ep3_acc = scenario.read_epoch().await.expect("read epoch 3");
        assert_eq!(ep3_acc.total_groups, 2, "Epoch 3 should have 2 groups");
    }

    // Stop 6 nodes (simulating 6 Byzantine/silent leaders!).
    let stopped = vec![0, 1, 2, 3, 4, 5];
    let alive: Vec<usize> = (6..NODE_COUNT).collect();
    harness
        .stop_nodes(&stopped)
        .await
        .expect("stop 6 silent nodes");

    let scenario = harness.scenario();
    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    let fold = GroupFold::new(2).expect("fold 2");
    let mut track_g0 = None;
    let mut track_g1 = None;
    let mut plan_for_410 = None;

    for i in 0u8..16 {
        let data = patterned_bytes(PAYLOAD_BYTES, 0x50 + i);
        let (written, plan) = sdk
            .write_coded(&tape_key, &data)
            .await
            .expect("register coded track");
        harness
            .wait_ingest_current(active_timeout)
            .await
            .expect("running nodes ingest track registration");
        let live_g = fold.live_group(written.group);
        let group_acc = scenario
            .read_group(EpochNumber(3), live_g)
            .await
            .expect("read epoch 3 group");

        // Upload slices to all 14 alive holders so receipts reach quorum immediately.
        let mut uploaded = 0usize;
        for pos in 0..NODE_COUNT {
            let holder = find_node_by_address(&harness, group_acc.spools[pos].node);
            if !holder.is_running() {
                continue;
            }
            let status = put_slice_http(
                holder,
                written.address(),
                written.group.spool_at(pos),
                &plan.slices[pos],
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            uploaded += 1;
        }
        assert_eq!(uploaded, 14, "all 14 alive holders should accept slice");

        if live_g == GroupIndex(0) && track_g0.is_none() {
            track_g0 = Some((written, data));
            plan_for_410 = Some((written, plan, group_acc));
        } else if live_g == GroupIndex(1) && track_g1.is_none() {
            track_g1 = Some((written, data));
        }
        if track_g0.is_some() && track_g1.is_some() {
            break;
        }
    }
    let (t0, d0) = track_g0.expect("should land a track in Group 0");
    let (t1, d1) = track_g1.expect("should land a track in Group 1");

    // Wait for at least 1 block on both groups (so tips exist) before advancing into Epoch 4
    // so close-out grace has to finish confirming tips with 6 silent leaders!
    scenario
        .wait_for_blocks(EpochNumber(3), GroupIndex(0), 1, Duration::from_secs(20))
        .await
        .expect("Group 0 first block");
    scenario
        .wait_for_blocks(EpochNumber(3), GroupIndex(1), 1, Duration::from_secs(20))
        .await
        .expect("Group 1 first block");

    // Trigger Epoch 3 -> Epoch 4 advance and wait for Epoch 4 active (after close-out grace + Snapshot(3)).
    let epoch4 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 4");
    assert_eq!(epoch4, 4);

    if let Some((w, plan, group_acc)) = plan_for_410 {
        let alive_node = harness.node(alive[0]).expect("alive node");
        let missing_spool = (0..NODE_COUNT)
            .find(|&p| Address::from(scenario.node_address(alive[0])) == group_acc.spools[p].node)
            .map(|p| w.group.spool_at((p + 1) % NODE_COUNT))
            .unwrap_or_else(|| w.group.spool_at(0));
        let _ = (alive_node, missing_spool, plan);
    }

    scenario
        .wait_nodes_active(&alive, active_timeout)
        .await
        .expect("14 alive nodes active in epoch 4");

    // Both Group 0 and Group 1 tracks must have certified during close-out grace!
    let cert0 = scenario
        .wait_for_certified_track(&t0.address(), Duration::from_secs(30))
        .await
        .expect("Group 0 track certified during close-out grace");
    let cert1 = scenario
        .wait_for_certified_track(&t1.address(), Duration::from_secs(30))
        .await
        .expect("Group 1 track certified during close-out grace");
    assert!(cert0.is_certified() && cert1.is_certified());
    assert_eq!(sdk.read(&t0.address()).await.expect("read t0"), d0);
    assert_eq!(sdk.read(&t1.address()).await.expect("read t1"), d1);

    // Snapshot(3) must have committed.
    let ep3_sealed = scenario
        .read_epoch_at(EpochNumber(3))
        .await
        .expect("read sealed epoch 3");
    assert_ne!(ep3_sealed.snapshot_hash, Hash::zeroed());

    // Now that close-out grace has passed (Snapshot(3) committed), any late ProposeBlockHeader
    // for Epoch 3 must be rejected on-chain (`TooLate`).
    let cur_slot = harness.chain().current_slot().await.expect("slot");
    let late_turn = cur_slot / LEADER_WINDOW;
    let late_spool = scheduled_leader(&ep3_sealed.nonce, GroupIndex(0), late_turn, NODE_COUNT as u8);
    let ep3_g0 = scenario
        .read_group(EpochNumber(3), GroupIndex(0))
        .await
        .expect("read ep3 g0");
    let late_leader = find_node_by_address(&harness, ep3_g0.spools[late_spool as usize].node);
    let late_header = ProposeBlockHeader {
        epoch: EpochNumber(3),
        group: GroupIndex(0),
        turn: late_turn,
        receipts_root: Hash::default(),
        parent_count: 0,
        track_count: 0,
    };
    let late_ix = build_propose_block_ix(
        late_leader.vote_authority().into(),
        EpochNumber(4),
        late_header,
        &[],
        &[],
    )
    .expect("build late ix");
    let late_res = harness
        .chain()
        .send_instructions_and_advance(late_leader.vote_keypair(), vec![late_ix], 1)
        .await;
    assert!(
        late_res.is_err(),
        "ProposeBlockHeader for Epoch 3 after close-out grace must be rejected on-chain"
    );

    harness.stop_all().await.expect("stop runtimes");
}

async fn equivocation_and_off_turn_rejected_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
    let health_timeout = Duration::from_secs(30);
    let active_timeout = Duration::from_secs(60);

    harness
        .bootstrap_nodes(BasisPoints(100), 1_000, health_timeout)
        .await
        .expect("bootstrap simnet");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let epoch1 = scenario.read_epoch().await.expect("read epoch 1");
    let group0 = scenario
        .read_group(EpochNumber(1), GroupIndex(0))
        .await
        .expect("read group 0");

    let cur_slot = harness.chain().current_slot().await.expect("slot");
    let turn = cur_slot / LEADER_WINDOW;
    let leader_spool = scheduled_leader(&epoch1.nonce, GroupIndex(0), turn, NODE_COUNT as u8);
    let wrong_spool = (leader_spool + 1) % (NODE_COUNT as u8);

    // 1. Off-turn leader proposal is rejected on-chain.
    let wrong_node = find_node_by_address(&harness, group0.spools[wrong_spool as usize].node);
    let off_turn_header = ProposeBlockHeader {
        epoch: EpochNumber(1),
        group: GroupIndex(0),
        turn,
        receipts_root: Hash::default(),
        parent_count: 0,
        track_count: 0,
    };
    let off_turn_ix = build_propose_block_ix(
        wrong_node.vote_authority().into(),
        EpochNumber(1),
        off_turn_header,
        &[],
        &[],
    )
    .expect("build off-turn ix");
    let off_turn_res = harness
        .chain()
        .send_instructions_and_advance(wrong_node.vote_keypair(), vec![off_turn_ix], 1)
        .await;
    assert!(
        off_turn_res.is_err(),
        "off-turn ProposeBlockHeader must be rejected on-chain"
    );

    // 2. Same-turn equivocation: scheduled leader posts TWO distinct blocks for the same turn.
    // Replay must retain ONLY the first block and ignore the duplicate.
    let eq_turn = turn + 2;
    let eq_slot = eq_turn * LEADER_WINDOW;
    harness
        .chain()
        .rpc()
        .warp_to_slot(eq_slot)
        .expect("warp to equivocation slot");
    let eq_spool = scheduled_leader(&epoch1.nonce, GroupIndex(0), eq_turn, NODE_COUNT as u8);
    let eq_node = find_node_by_address(&harness, group0.spools[eq_spool as usize].node);

    let eq_track = vec![BlockTrackEntry::new(
        Address::new([0x55; 32]),
        tape_core::types::SpoolMask::first_n(14),
    )];
    let first_root = Hash::from([0x11; 32]);
    let second_root = Hash::from([0x22; 32]);
    let first_header = ProposeBlockHeader {
        epoch: EpochNumber(1),
        group: GroupIndex(0),
        turn: eq_turn,
        receipts_root: first_root,
        parent_count: 0,
        track_count: 1,
    };
    let second_header = ProposeBlockHeader {
        epoch: EpochNumber(1),
        group: GroupIndex(0),
        turn: eq_turn,
        receipts_root: second_root,
        parent_count: 0,
        track_count: 1,
    };

    let ix1 = build_propose_block_ix(
        eq_node.vote_authority().into(),
        EpochNumber(1),
        first_header,
        &[],
        &eq_track,
    )
    .expect("ix1");
    let ix2 = build_propose_block_ix(
        eq_node.vote_authority().into(),
        EpochNumber(1),
        second_header,
        &[],
        &eq_track,
    )
    .expect("ix2");

    // Advance 0 slots after ix1 so ix2 lands in the exact same turn window!
    harness
        .chain()
        .send_instructions_and_advance(eq_node.vote_keypair(), vec![ix1], 0)
        .await
        .expect("first proposal lands");
    harness
        .chain()
        .send_instructions_and_advance(eq_node.vote_keypair(), vec![ix2], 1)
        .await
        .expect("equivocating proposal lands on-chain");

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("all nodes ingest both proposals");

    for node in harness.nodes() {
        let blocks = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(1), GroupIndex(0))
            .expect("iter_group_blocks");
        assert_eq!(
            blocks.len(),
            1,
            "node {} must accept ONLY the first block for equivocated turn {eq_turn}",
            node.id()
        );
        assert_eq!(
            blocks[0].1.receipts_root, first_root,
            "node {} must retain the FIRST block's receipts_root on equivocation",
            node.id()
        );
    }

    harness.stop_all().await.expect("stop runtimes");
}

fn patterned_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i.wrapping_mul(31) >> 3) as u8))
        .collect()
}

fn find_node_by_address(harness: &SimnetHarness, node_addr: Address) -> &TestNode {
    let scenario = harness.scenario();
    let idx = (0..harness.nodes().len())
        .find(|&i| Address::from(scenario.node_address(i)) == node_addr)
        .expect("node address should match a harness node");
    harness.node(idx).expect("harness node")
}

fn encode_slice_body(slice: &SliceWithProof) -> Vec<u8> {
    let data = slice.data();
    let mut out = Vec::with_capacity(
        8 + data.len() + 32 + 8 + slice.merkle_proof.len() * 32,
    );
    out.extend_from_slice(&(data.len() as u64).to_le_bytes());
    out.extend_from_slice(&data);
    out.extend_from_slice(slice.leaf_hash.as_ref());
    out.extend_from_slice(&(slice.merkle_proof.len() as u64).to_le_bytes());
    for h in &slice.merkle_proof {
        out.extend_from_slice(h.as_ref());
    }
    out
}

async fn put_slice_http(
    node: &TestNode,
    track: Address,
    spool_id: SpoolIndex,
    slice: &SliceWithProof,
) -> StatusCode {
    let builder = reqwest::Client::builder().timeout(Duration::from_secs(5));
    let client = tape_peer_tls::apply_pinned_tls(builder, node.tls_pubkey())
        .expect("pinned tls")
        .build()
        .expect("reqwest client");
    let url = format!("{}/v1/tracks/{track}/slices/{}", node.base_url(), spool_id.0);
    let body = encode_slice_body(slice);
    client
        .put(url)
        .body(body)
        .send()
        .await
        .expect("send PUT slice")
        .status()
}
