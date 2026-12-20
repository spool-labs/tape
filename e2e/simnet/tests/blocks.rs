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
//! 5. `cross_epoch_certification_and_group_resize`:
//!    - Cross-epoch certification across steady epochs, a 1 -> 2 split, and a 2 -> 1 shrink,
//!      confirming abandoned 0-slice tracks never stall SyncSpool.
//!    - Prior-epoch block proposals fail immediately after an epoch advance.
//! 6. `equivocation_and_off_turn_rejected`:
//!    - Off-turn `ProposeBlockHeader` is rejected on-chain.
//!    - Same-turn equivocation (two distinct proposals for the same `(epoch, group, turn)`)
//!      retains only the first block on replay and ignores the duplicate.
//! 7. `cross_epoch_lineage`:
//!    - Immediate rejection of prior-epoch proposals, next-epoch root blocks linking to
//!      finalized tips during Sync before the previous snapshot commits, Byzantine root
//!      omission rejection, and continuous lineage across idle epochs.
//! 8. `mid_epoch_turn_upload`:
//!    - Registers a track before an epoch advance and finishes uploading in the next epoch,
//!      handling stale-topology retries without 410 Gone errors.
//! 9. `bft_double_certification_rejection`:
//!    - Rejects a Byzantine block repacking a prior-epoch certified track, while keeping
//!      same-epoch certified tracks valid during replay so verifiers never split.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use bytemuck::Zeroable;
use reqwest::StatusCode;
use tape_api::errors::TapeError;
use tape_api::instruction::{ProposeBlockHeader, build_propose_block_ix};
use tape_api::prelude::Epoch;
use tape_api::program::tapedrive::TrackAddress;
use tape_blocks::{
    CONFIRMER_POINTS, EpochLineage, PROPOSER_POINTS, compute_receipts_root, finalized_dag_tips,
    score_group_epoch,
};
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::block::{
    BlockTrackEntry, SIMNET_LEADER_WINDOW_SLOTS, compute_block_id, receipt_message,
    scheduled_leader,
};
use tape_core::spooler::{GroupFold, GroupIndex, VirtualGroup};
use tape_core::types::{BasisPoints, EpochNumber, SpoolIndex, SpoolMask, StorageUnits, WallTime};
use tape_crypto::ed25519::Keypair as CryptoKeypair;
use tape_crypto::{Address, Hash, SigningKey};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestNode, run_simnet_test,
};
use tape_node::features::block::cache::BlockVerdict;
use tape_protocol::api::SignedTrackReceipt;
use tape_recover::attempt::{Attempt, AttemptFailure, Method};
use tape_recover::track::{MissingTrack, TrackOrigin};
use tape_sdk::error::UploadError;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::transfer::uploader::{DistributedUploader, SliceWithProof, UploadProgress};
use tape_store::ops::{BlockOps, MetaOps, ObjectInfoOps, SpoolOps, TapeBlockStore, TrackOps};
use tape_store::types::ObjectInfo;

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
fn cross_epoch_certification_and_group_resize() {
    run_simnet_test(cross_epoch_certification_and_group_resize_inner);
}

#[test]
fn equivocation_and_off_turn_rejected() {
    run_simnet_test(equivocation_and_off_turn_rejected_inner);
}

#[test]
fn cross_epoch_lineage() {
    run_simnet_test(cross_epoch_lineage_inner);
}

#[test]
fn mid_epoch_turn_upload() {
    run_simnet_test(mid_epoch_turn_upload_inner);
}

#[test]
fn bft_double_certification_rejection() {
    run_simnet_test(bft_double_certification_rejection_inner);
}

async fn quiet_idle_and_block_finality_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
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
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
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
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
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

    // Upload slices to ONLY 6 of 20 holders (below recovery threshold k = 7 and quorum 14).
    const WITHHELD_HOLDERS: usize = 6;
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

    // Wait several leader turns: with only 6/20 slices (< k = 7), neither repair nor a QC can proceed.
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
            "node {} must NOT certify a track with only {WITHHELD_HOLDERS}/20 holders",
            node.id()
        );
        let blocks = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(1), GroupIndex(0))
            .expect("iter_group_blocks");
        assert!(
            blocks.is_empty(),
            "node {} should see 0 blocks for a {WITHHELD_HOLDERS}/20 withheld track",
            node.id()
        );
    }

    // Now upload 8 more slices (total 14 >= quorum) -> receipts cross 14, blocks certify track.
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
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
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
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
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

async fn cross_epoch_certification_and_group_resize_inner() {
    tape_peer_tls::install_default_provider();

    // 4 slots (~1.2s) per leader turn means 7 confirmations take at least ~8.4s,
    // so writing late in an epoch guarantees < 7 confirmations before AdvanceEpoch.
    let window = 4u64;

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(window)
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

    let scenario = harness.scenario();
    scenario
        .wait_nodes_healthy(health_timeout)
        .await
        .expect("nodes healthy");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 1");

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(8), 10)
        .await
        .expect("reserve tape");

    // Epoch 1 -> Epoch 2 (steady 1 -> 1 group):
    // 1. Register an abandoned coded track with 0 slices uploaded (crashed client).
    // 2. Late in Epoch 1, write a valid track that cannot reach 7 confirms before AdvanceEpoch.
    let abandoned_data = patterned_bytes(PAYLOAD_BYTES, 0x01);
    let (abandoned_e1, _) = sdk
        .write_coded(&tape_key, &abandoned_data)
        .await
        .expect("register abandoned epoch 1 track");
    assert!(abandoned_e1.is_coded() && abandoned_e1.is_registered());

    let ep1 = scenario.read_epoch().await.expect("read epoch 1");
    wait_until_late_in_epoch(&harness, &ep1, 3).await;

    let steady_data = patterned_bytes(PAYLOAD_BYTES, 0x12);
    let t_steady = sdk
        .write_track(&tape_key, &steady_data)
        .await
        .expect("write late epoch 1 track");

    // Advance Epoch 1 -> 2. Abandoned track must not stall SyncSpool.
    let epoch2 = scenario
        .wait_epoch_change(1, epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, 2);

    // ProposeBlock for Epoch 1 must fail immediately with TooLate after AdvanceEpoch.
    assert_propose_prior_epoch_too_late(&harness, EpochNumber(1), window).await;

    scenario
        .wait_phase("Active", epoch_timeout)
        .await
        .expect("epoch 2 active without SyncSpool stall");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");

    let ep1_sealed = scenario
        .read_epoch_at(EpochNumber(1))
        .await
        .expect("read sealed epoch 1");
    assert_ne!(ep1_sealed.snapshot_hash, Hash::zeroed(), "Snapshot(1) committed");

    // Late Epoch 1 track must carry over via TrackOrigin::Upload and certify in Epoch 2.
    let cert_steady = scenario
        .wait_for_certified_track(&t_steady.address(), Duration::from_secs(45))
        .await
        .expect("late epoch 1 track certifies in epoch 2");
    assert!(cert_steady.is_certified());
    assert_certified_in_epoch(&harness, t_steady.address(), EpochNumber(1), EpochNumber(2));
    assert_eq!(sdk.read(&t_steady.address()).await.expect("read t_steady"), steady_data);

    // Abandoned 0-slice track remains uncertified.
    for node in harness.nodes() {
        let stored = node
            .context()
            .store
            .get_track(abandoned_e1.address())
            .expect("get abandoned track")
            .expect("abandoned track present");
        assert!(
            stored.is_registered() && !stored.is_certified(),
            "abandoned 0-slice track must stay uncertified on node {}",
            node.id()
        );
    }

    // Epoch 2 -> Epoch 3 (group split 1 -> 2 groups):
    // Late in Epoch 2, write tracks that fold into both Group 0 and Group 1 in Epoch 3.
    let ep2 = scenario.read_epoch().await.expect("read epoch 2");
    assert_eq!(ep2.total_groups, 1, "Epoch 2 still has 1 group before split");
    wait_until_late_in_epoch(&harness, &ep2, 4).await;

    let fold2 = GroupFold::new(2).expect("fold 2");
    let mut split_g0 = None;
    let mut split_g1 = None;
    for i in 0u8..24 {
        let data = patterned_bytes(PAYLOAD_BYTES, 0x30 + i);
        let written = sdk
            .write_track(&tape_key, &data)
            .await
            .expect("write late epoch 2 track");
        let target_g = fold2.live_group(written.group);
        if target_g == GroupIndex(0) && split_g0.is_none() {
            split_g0 = Some((written, data));
        } else if target_g == GroupIndex(1) && split_g1.is_none() {
            split_g1 = Some((written, data));
        }
        if split_g0.is_some() && split_g1.is_some() {
            break;
        }
    }
    let (t_split_g0, d_split_g0) = split_g0.expect("late epoch 2 track mapping to group 0");
    let (t_split_g1, d_split_g1) = split_g1.expect("late epoch 2 track mapping to group 1");

    let epoch3 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 3 (split 1 -> 2)");
    assert_eq!(epoch3, 3);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 3");
    let ep3 = scenario.read_epoch().await.expect("read epoch 3");
    assert_eq!(ep3.total_groups, 2, "Epoch 3 should have 2 groups");

    let cert_g0 = scenario
        .wait_for_certified_track(&t_split_g0.address(), Duration::from_secs(45))
        .await
        .expect("split group 0 track certifies in epoch 3");
    let cert_g1 = scenario
        .wait_for_certified_track(&t_split_g1.address(), Duration::from_secs(45))
        .await
        .expect("split group 1 track certifies in epoch 3");
    assert!(cert_g0.is_certified() && cert_g1.is_certified());
    assert_certified_in_epoch(&harness, t_split_g0.address(), EpochNumber(2), EpochNumber(3));
    assert_certified_in_epoch(&harness, t_split_g1.address(), EpochNumber(2), EpochNumber(3));
    assert_eq!(sdk.read(&t_split_g0.address()).await.expect("read split g0"), d_split_g0);
    assert_eq!(sdk.read(&t_split_g1.address()).await.expect("read split g1"), d_split_g1);

    // Group shrink (2 -> 1): vote back down to 1 group and advance until the target
    // drops to 1 while 2 groups are still live, avoiding races with nodes that already
    // joined the next epoch during the split test.
    scenario
        .set_spool_groups_many(&all, 1)
        .await
        .expect("vote spool_groups = 1");

    let (pre_shrink_num, pre_shrink_ep) = loop {
        let num = scenario
            .self_advance_epoch(epoch_timeout)
            .await
            .expect("advance toward pre-shrink epoch");
        scenario
            .wait_nodes_active(&all, active_timeout)
            .await
            .expect("all nodes active while awaiting target_group_count = 1");
        let sys = scenario.read_system().await.expect("read system");
        let ep = scenario.read_epoch().await.expect("read epoch");
        if sys.target_group_count == 1 && ep.total_groups == 2 {
            break (num, ep);
        }
        assert!(
            num <= epoch3 + 3,
            "target_group_count = 1 did not land by epoch {num} (target={}, live={})",
            sys.target_group_count,
            ep.total_groups
        );
    };

    // Register another abandoned 0-slice track during the shrink transition too.
    let (abandoned_pre_shrink, _) = sdk
        .write_coded(&tape_key, &patterned_bytes(PAYLOAD_BYTES, 0x04))
        .await
        .expect("register abandoned pre-shrink track");
    assert!(abandoned_pre_shrink.is_coded() && abandoned_pre_shrink.is_registered());

    assert_eq!(
        pre_shrink_ep.total_groups, 2,
        "pre-shrink epoch still has 2 groups before shrink"
    );
    wait_until_late_in_epoch(&harness, &pre_shrink_ep, 3).await;

    let shrink_data = patterned_bytes(PAYLOAD_BYTES, 0x77);
    let t_shrink = sdk
        .write_track(&tape_key, &shrink_data)
        .await
        .expect("write late pre-shrink track before shrink");

    let shrunk_num = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to shrunk epoch (2 -> 1)");
    assert_eq!(shrunk_num, pre_shrink_num + 1);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in shrunk epoch");
    let ep_shrunk = scenario.read_epoch().await.expect("read shrunk epoch");
    assert_eq!(ep_shrunk.total_groups, 1, "shrunk epoch should have 1 group");

    let pre_shrink_sealed = scenario
        .read_epoch_at(EpochNumber(pre_shrink_num))
        .await
        .expect("read sealed pre-shrink epoch");
    assert_ne!(
        pre_shrink_sealed.snapshot_hash,
        Hash::zeroed(),
        "Snapshot({pre_shrink_num}) committed"
    );

    let cert_shrink = scenario
        .wait_for_certified_track(&t_shrink.address(), Duration::from_secs(45))
        .await
        .expect("late pre-shrink track certifies in shrunk epoch");
    assert!(cert_shrink.is_certified());
    assert_certified_in_epoch(
        &harness,
        t_shrink.address(),
        EpochNumber(pre_shrink_num),
        EpochNumber(shrunk_num),
    );
    assert_eq!(sdk.read(&t_shrink.address()).await.expect("read t_shrink"), shrink_data);

    harness.stop_all().await.expect("stop runtimes");
}

async fn equivocation_and_off_turn_rejected_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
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
        first_header,
        &[],
        &eq_track,
    )
    .expect("ix1");
    let ix2 = build_propose_block_ix(
        eq_node.vote_authority().into(),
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

async fn cross_epoch_lineage_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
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

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    let mut lineage_graph: HashMap<Hash, Vec<Hash>> = HashMap::new();

    // Epoch 1: certify a coded track to create finalized tips.
    let data_e1 = patterned_bytes(PAYLOAD_BYTES, 0x11);
    let track_e1 = sdk
        .write_track(&tape_key, &data_e1)
        .await
        .expect("write epoch 1 track");
    let cert_e1 = scenario
        .wait_for_certified_track(&track_e1.address(), Duration::from_secs(45))
        .await
        .expect("epoch 1 track certified");
    assert!(cert_e1.is_certified());

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 1 blocks");

    record_epoch_blocks(&harness, EpochNumber(1), GroupIndex(0), &mut lineage_graph);
    let e1_tips = finalized_dag_tips(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(1),
        GroupIndex(0),
    )
    .expect("epoch 1 finalized_dag_tips");
    assert!(!e1_tips.is_empty(), "epoch 1 should have finalized tip(s)");
    let e1_tip = e1_tips[0];
    let e1_ancestors = walk_to_genesis(&lineage_graph, e1_tip);
    assert!(e1_ancestors.contains(&e1_tip));

    // Hold Epoch 2 in Sync while all nodes stay online and propose blocks: plant a
    // future-dated handover entry on every spool so no node attests SyncSpool until released.
    let hold_future = WallTime(WallTime::now().0.saturating_add(600_000));
    let mut sync_holds: Vec<(usize, MissingTrack)> = Vec::new();
    for node_id in 0..NODE_COUNT {
        let holder = harness.node(node_id).expect("hold node");
        for pos in 0..NODE_COUNT {
            let hold = MissingTrack {
                spool: VirtualGroup(0).spool_at(pos),
                track: Address::new([0xEE; 32]),
                origin: TrackOrigin::Handover,
                added_at: hold_future,
                last_attempt: Some(Attempt {
                    at: hold_future,
                    method: Method::Repair,
                    failure: AttemptFailure::NotHeld,
                }),
                failures: 1,
                failing_since: None,
                owner_epoch_tried: EpochNumber(0),
            };
            holder
                .context()
                .store
                .put_missing_track(&hold)
                .expect("insert deterministic Sync hold");
            sync_holds.push((node_id, hold));
        }
    }

    // Epoch 1 -> Epoch 2: immediately verify TooLate on Epoch 1 proposals and
    // verify honest Epoch 2 root blocks land during EpochPhase::Sync before Snapshot(1).
    let ep2_num = scenario
        .wait_epoch_change(1, epoch_timeout)
        .await
        .expect("epoch 1 -> 2 change");
    assert_eq!(ep2_num, 2);

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("all nodes catch up through epoch 2 start_slot");
    record_epoch_blocks(&harness, EpochNumber(1), GroupIndex(0), &mut lineage_graph);

    let epoch2 = scenario.read_epoch().await.expect("read epoch 2");
    let group2 = scenario
        .read_group(EpochNumber(2), GroupIndex(0))
        .await
        .expect("read ep2 group 0");

    assert_eq!(
        scenario.current_epoch_phase().await.expect("phase"),
        "Sync",
        "Epoch 2 should still be in Sync while handover scans are paced"
    );
    let ep1_pre_snap = scenario
        .read_epoch_at(EpochNumber(1))
        .await
        .expect("read epoch 1 before snapshot");
    assert_eq!(
        ep1_pre_snap.snapshot_hash,
        Hash::zeroed(),
        "Snapshot(1) must not have finalized during Epoch 2 Sync"
    );

    // Any ProposeBlock for Epoch 1 fails immediately with TooLate.
    assert_propose_prior_epoch_too_late(&harness, EpochNumber(1), LEADER_WINDOW).await;

    // Write a track during Epoch 2 Sync and verify the Epoch 2 root block lands
    // immediately while Sync is active and Snapshot(1) is still unfinalized.
    let data_e2_sync = patterned_bytes(PAYLOAD_BYTES, 0x21);
    let track_e2_sync = sdk
        .write_track(&tape_key, &data_e2_sync)
        .await
        .expect("write track during Epoch 2 Sync");
    scenario
        .wait_for_blocks(EpochNumber(2), GroupIndex(0), 1, Duration::from_secs(10))
        .await
        .expect("Epoch 2 root block lands during Sync");

    assert_eq!(
        scenario.current_epoch_phase().await.expect("phase after root block"),
        "Sync",
        "Epoch 2 root block must land while EpochPhase::Sync is still active"
    );
    let ep1_during_sync = scenario
        .read_epoch_at(EpochNumber(1))
        .await
        .expect("read epoch 1 after root block");
    assert_eq!(
        ep1_during_sync.snapshot_hash,
        Hash::zeroed(),
        "Epoch 2 root block must land before Snapshot(1) finalizes"
    );

    let sync_blocks = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(2), GroupIndex(0))
        .expect("iter epoch 2 sync blocks");
    assert!(
        sync_blocks.iter().any(|(_, rec)| rec.parents == e1_tips),
        "Epoch 2 root block during Sync must link directly to sealed Epoch 1 tips"
    );

    let cert_e2_sync = scenario
        .wait_for_certified_track(&track_e2_sync.address(), Duration::from_secs(45))
        .await
        .expect("Epoch 2 Sync track certified");
    assert!(cert_e2_sync.is_certified());

    assert_eq!(
        scenario.current_epoch_phase().await.expect("phase after Sync certification"),
        "Sync",
        "Epoch 2 track must even certify while EpochPhase::Sync is held active"
    );

    // Release the Sync hold so Epoch 2 transitions Sync -> Snapshot -> Active.
    for (node_id, hold) in sync_holds {
        harness
            .node(node_id)
            .expect("hold node")
            .context()
            .store
            .delete_missing_track(&hold)
            .expect("release deterministic Sync hold");
    }

    scenario
        .wait_phase("Active", epoch_timeout)
        .await
        .expect("epoch 2 active");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest SnapshotFinalized(1)");
    tokio::time::sleep(Duration::from_millis(400)).await;

    let expected_e1_lineage = EpochLineage {
        group_count: 1,
        group_tips: vec![e1_tips.clone()],
    };
    for node in harness.nodes() {
        let sealed = node
            .context()
            .store
            .get_epoch_lineage(EpochNumber(1))
            .expect("get_epoch_lineage(1)");
        assert_eq!(
            sealed.as_ref(),
            Some(&expected_e1_lineage),
            "node {} must seal Epoch 1 lineage",
            node.id()
        );
    }

    // Byzantine Epoch 2 root omitting e1_tip (`parents = []`).
    let mut byz_turn = None;
    for attempt in 0..6u64 {
        let slot_now = harness.chain().current_slot().await.expect("slot");
        let target_turn = slot_now / LEADER_WINDOW + 1 + attempt;
        let target_slot = target_turn * LEADER_WINDOW;
        if slot_now < target_slot {
            harness
                .chain()
                .rpc()
                .warp_to_slot(target_slot)
                .expect("warp to byzantine root slot");
        }
        let spool = scheduled_leader(&epoch2.nonce, GroupIndex(0), target_turn, NODE_COUNT as u8);
        let leader = find_node_by_address(&harness, group2.spools[spool as usize].node);
        let header = ProposeBlockHeader {
            epoch: EpochNumber(2),
            group: GroupIndex(0),
            turn: target_turn,
            receipts_root: Hash::default(),
            parent_count: 0,
            track_count: 0,
        };
        let ix = build_propose_block_ix(
            leader.vote_authority().into(),
            header,
            &[],
            &[],
        )
        .expect("build byzantine root ix");
        if harness
            .chain()
            .send_instructions_and_advance(leader.vote_keypair(), vec![ix], 1)
            .await
            .is_ok()
        {
            byz_turn = Some(target_turn);
            break;
        }
    }
    let byz_turn = byz_turn.expect("submit Byzantine Epoch 2 root omitting e1_tip");

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("Byzantine root ingested");
    let byz_block_id = harness.nodes()[0]
        .context()
        .store
        .get_block_turn(EpochNumber(2), GroupIndex(0), byz_turn)
        .expect("get_block_turn")
        .expect("Byzantine block recorded");

    let data_e2 = patterned_bytes(PAYLOAD_BYTES, 0x22);
    let track_e2 = sdk
        .write_track(&tape_key, &data_e2)
        .await
        .expect("write epoch 2 track");
    let cert_e2 = scenario
        .wait_for_certified_track(&track_e2.address(), Duration::from_secs(45))
        .await
        .expect("epoch 2 track certified");
    assert!(cert_e2.is_certified());

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 2 blocks");

    let e2_blocks = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(2), GroupIndex(0))
        .expect("iter epoch 2 blocks");
    let e2_ids: HashSet<Hash> = e2_blocks.iter().map(|(id, _)| *id).collect();
    for (bid, rec) in &e2_blocks {
        if *bid == byz_block_id {
            assert!(
                !rec.finalized && rec.leader_count() == 1,
                "Byzantine root omitting e1_tip must stay unfinalized (depth={}, finalized={})",
                rec.leader_count(),
                rec.finalized
            );
        } else {
            assert!(
                !rec.parents.contains(&byz_block_id),
                "honest Epoch 2 block at turn {} must not cite Byzantine root {byz_block_id}",
                rec.turn
            );
            if rec.finalized && rec.parents.iter().all(|p| !e2_ids.contains(p)) {
                assert_eq!(
                    rec.parents, e1_tips,
                    "honest Epoch 2 root block must cite sealed Epoch 1 tips"
                );
            }
        }
        lineage_graph.insert(*bid, rec.parents.clone());
    }

    let e2_tips = finalized_dag_tips(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(2),
        GroupIndex(0),
    )
    .expect("epoch 2 finalized_dag_tips");
    assert!(!e2_tips.is_empty(), "epoch 2 should have finalized tip(s)");
    let e2_tip = e2_tips[0];
    let e2_ancestors = walk_to_genesis(&lineage_graph, e2_tip);
    assert!(
        e2_ancestors.contains(&e1_tip),
        "Epoch 2 lineage must walk back through e1_tip to Genesis"
    );

    // Idle Epoch 3 -> Active Epoch 4 carry-forward.
    let ep3_num = scenario
        .wait_epoch_change(2, epoch_timeout)
        .await
        .expect("epoch 2 -> 3 change");
    assert_eq!(ep3_num, 3);
    record_epoch_blocks(&harness, EpochNumber(2), GroupIndex(0), &mut lineage_graph);

    scenario
        .wait_phase("Active", epoch_timeout)
        .await
        .expect("epoch 3 active");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 3");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 3 active");
    tokio::time::sleep(Duration::from_millis(400)).await;

    let expected_e2_lineage = EpochLineage {
        group_count: 1,
        group_tips: vec![e2_tips.clone()],
    };
    assert_eq!(
        harness.nodes()[0]
            .context()
            .store
            .get_epoch_lineage(EpochNumber(2))
            .expect("get_epoch_lineage(2)"),
        Some(expected_e2_lineage.clone())
    );

    let ep4_num = scenario
        .wait_epoch_change(3, epoch_timeout)
        .await
        .expect("epoch 3 -> 4 change");
    assert_eq!(ep4_num, 4);
    for node in harness.nodes() {
        let ep3_blocks = node
            .context()
            .store
            .iter_group_blocks(EpochNumber(3), GroupIndex(0))
            .expect("iter epoch 3 blocks");
        assert!(
            ep3_blocks.is_empty(),
            "node {} must emit 0 blocks during idle Epoch 3",
            node.id()
        );
    }

    scenario
        .wait_phase("Active", epoch_timeout)
        .await
        .expect("epoch 4 active");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 4");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest SnapshotFinalized(3)");
    tokio::time::sleep(Duration::from_millis(400)).await;

    for node in harness.nodes() {
        assert_eq!(
            node.context()
                .store
                .get_epoch_lineage(EpochNumber(3))
                .expect("get_epoch_lineage(3)"),
            Some(expected_e2_lineage.clone()),
            "node {} must carry forward e2_tip across idle Epoch 3",
            node.id()
        );
    }

    let data_e4 = patterned_bytes(PAYLOAD_BYTES, 0x44);
    let track_e4 = sdk
        .write_track(&tape_key, &data_e4)
        .await
        .expect("write epoch 4 track");
    let cert_e4 = scenario
        .wait_for_certified_track(&track_e4.address(), Duration::from_secs(45))
        .await
        .expect("epoch 4 track certified");
    assert!(cert_e4.is_certified());

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 4 blocks");
    record_epoch_blocks(&harness, EpochNumber(4), GroupIndex(0), &mut lineage_graph);

    let e4_tips = finalized_dag_tips(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(4),
        GroupIndex(0),
    )
    .expect("epoch 4 finalized_dag_tips");
    assert!(!e4_tips.is_empty(), "epoch 4 should have finalized tip(s)");
    let e4_tip = e4_tips[0];

    for node in &harness.nodes()[1..] {
        let tips = finalized_dag_tips(
            &TapeBlockStore::new(&node.context().store),
            EpochNumber(4),
            GroupIndex(0),
        )
        .expect("peer epoch 4 finalized_dag_tips");
        assert_eq!(
            tips, e4_tips,
            "node {} finalized Epoch 4 tips must match node 0",
            node.id()
        );
    }

    let e4_ancestors = walk_to_genesis(&lineage_graph, e4_tip);
    assert!(
        e4_ancestors.contains(&e2_tip),
        "Epoch 4 lineage must bridge idle Epoch 3 to e2_tip"
    );
    assert!(
        e4_ancestors.contains(&e1_tip),
        "Epoch 4 lineage must walk through e2_tip to e1_tip and Genesis"
    );

    harness.stop_all().await.expect("stop runtimes");
}

async fn mid_epoch_turn_upload_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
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

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    // Capture Epoch 1 topology before AdvanceEpoch.
    let ep1_state = harness.nodes()[0].context().state();
    let ep1_group = scenario
        .read_group(EpochNumber(1), GroupIndex(0))
        .await
        .expect("read epoch 1 group 0");

    // Register a coded track in Epoch 1 and upload only 6/20 slices (< k = 7)
    // so it cannot repair or certify before AdvanceEpoch.
    let data = patterned_bytes(PAYLOAD_BYTES, 0x61);
    let (written, plan) = sdk
        .write_coded(&tape_key, &data)
        .await
        .expect("register coded track in epoch 1");
    assert!(written.is_coded() && written.is_registered());
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("nodes ingest track registration");

    for pos in 0..6 {
        let holder = find_node_by_address(&harness, ep1_group.spools[pos].node);
        let status = put_slice_http(
            holder,
            written.address(),
            written.group.spool_at(pos),
            &plan.slices[pos],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "epoch 1 holder {pos} should accept slice");
    }

    // Advance Epoch 1 -> Epoch 2 and wait until every node is active on Epoch 2.
    let epoch2 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, 2);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("all nodes caught up on epoch 2");

    // With stale Epoch 1 topology against Epoch 2 nodes, rotated spool owners
    // return NotResponsible (never 410 Gone), surfacing UploadError::EpochChanged.
    let ep2_group = scenario
        .read_group(EpochNumber(2), GroupIndex(0))
        .await
        .expect("read epoch 2 group 0");
    let rotated_positions = (0..NODE_COUNT)
        .filter(|&p| ep1_group.spools[p].node != ep2_group.spools[p].node)
        .count();
    if rotated_positions > 6 {
        let stale_uploader = DistributedUploader::new(
            written.address(),
            written.group,
            plan.slices.clone(),
            &ep1_state,
            NODE_COUNT,
        )
        .expect("build stale epoch 1 uploader");
        let mut stale_progress = UploadProgress::default();
        let stale_res = stale_uploader
            .upload_all(harness.nodes()[0].context().api.clone(), &mut stale_progress)
            .await;
        assert!(
            matches!(stale_res, Err(UploadError::EpochChanged { .. })),
            "stale Epoch 1 topology must surface EpochChanged (not 410 Gone), got: {stale_res:?}"
        );
    }

    // Direct slice PUT to a current Epoch 2 holder must succeed with 200 OK (no 410 Gone).
    let ep2_holder6 = find_node_by_address(&harness, ep2_group.spools[6].node);
    let status6 = put_slice_http(
        ep2_holder6,
        written.address(),
        written.group.spool_at(6),
        &plan.slices[6],
    )
    .await;
    assert_eq!(
        status6,
        StatusCode::OK,
        "Epoch 2 holder must accept slice for Epoch 1 track without 410 Gone"
    );

    // SDK upload refreshes topology to Epoch 2 and pushes the remaining slices cleanly.
    sdk.upload(&written, &plan)
        .await
        .expect("SDK upload in Epoch 2 succeeds after epoch turn");

    // Track certifies in Epoch 2 and round-trips identically.
    let cert = scenario
        .wait_for_certified_track(&written.address(), Duration::from_secs(45))
        .await
        .expect("mid-turn uploaded track certifies in epoch 2");
    assert!(cert.is_certified());
    assert_certified_in_epoch(&harness, written.address(), EpochNumber(1), EpochNumber(2));
    assert_eq!(sdk.read(&written.address()).await.expect("read track"), data);

    harness.stop_all().await.expect("stop runtimes");
}

async fn bft_double_certification_rejection_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .leader_window_slots(LEADER_WINDOW)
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

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    // Epoch 1: write and certify track_e1 (`certified_epoch == Some(1)`).
    let data_e1 = patterned_bytes(PAYLOAD_BYTES, 0x81);
    let track_e1 = sdk
        .write_track(&tape_key, &data_e1)
        .await
        .expect("write epoch 1 track");
    let cert_e1 = scenario
        .wait_for_certified_track(&track_e1.address(), Duration::from_secs(45))
        .await
        .expect("epoch 1 track certified");
    assert!(cert_e1.is_certified());
    assert_certified_in_epoch(&harness, track_e1.address(), EpochNumber(1), EpochNumber(1));

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 1 blocks");
    let e1_tips = finalized_dag_tips(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(1),
        GroupIndex(0),
    )
    .expect("epoch 1 finalized tips");
    assert!(!e1_tips.is_empty());

    // Advance to Epoch 2 and wait until active.
    let epoch2_num = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2_num, 2);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("nodes caught up on epoch 2");

    let epoch2 = scenario.read_epoch().await.expect("read epoch 2");
    let group2 = scenario
        .read_group(EpochNumber(2), GroupIndex(0))
        .await
        .expect("read epoch 2 group 0");

    // Part A: a Byzantine leader in Epoch 2 packs a track already certified in Epoch 1.
    let byz_mask = SpoolMask::first_n(14);
    let byz_tracks = vec![BlockTrackEntry::new(track_e1.address(), byz_mask)];
    let (byz_root, byz_receipts) = build_signed_receipts(
        &harness,
        EpochNumber(2),
        GroupIndex(0),
        &group2,
        track_e1.address(),
        track_e1.value_hash,
        byz_mask,
    );

    let (byz_block_id, byz_proposer_id) = submit_signed_block_on_next_turn(
        &harness,
        &epoch2,
        &group2,
        &e1_tips,
        byz_root,
        &byz_tracks,
        byz_receipts,
        LEADER_WINDOW,
    )
    .await;

    // Every honest peer must reject the prior-epoch double-certification block as Invalid.
    wait_for_peer_verdict(
        &harness,
        EpochNumber(2),
        GroupIndex(0),
        byz_block_id,
        byz_proposer_id,
        BlockVerdict::Invalid,
        Duration::from_secs(15),
    )
    .await;

    // Certify a genuine Epoch 2 track (`certified_epoch == Some(2)`) and verify
    // no honest block cites `byz_block_id`.
    let data_e2 = patterned_bytes(PAYLOAD_BYTES, 0x82);
    let track_e2 = sdk
        .write_track(&tape_key, &data_e2)
        .await
        .expect("write epoch 2 track");
    let cert_e2 = scenario
        .wait_for_certified_track(&track_e2.address(), Duration::from_secs(45))
        .await
        .expect("epoch 2 track certified");
    assert!(cert_e2.is_certified());
    assert_certified_in_epoch(&harness, track_e2.address(), EpochNumber(2), EpochNumber(2));

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest epoch 2 blocks");

    let e2_blocks = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(EpochNumber(2), GroupIndex(0))
        .expect("iter epoch 2 blocks");
    for (bid, rec) in &e2_blocks {
        if *bid == byz_block_id {
            assert!(
                !rec.finalized && rec.leader_count() == 1,
                "prior-epoch double-cert block must stay unfinalized (depth={}, finalized={})",
                rec.leader_count(),
                rec.finalized
            );
        } else {
            assert!(
                !rec.parents.contains(&byz_block_id),
                "honest Epoch 2 block at turn {} must not cite Invalid double-cert block",
                rec.turn
            );
        }
    }

    // Part B: re-evaluating a valid Epoch 2 block carrying a track already certified
    // earlier in Epoch 2 must stay Valid so replay never splits verifier views.
    let e2_tips = finalized_dag_tips(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(2),
        GroupIndex(0),
    )
    .expect("epoch 2 finalized tips");
    assert!(!e2_tips.is_empty());

    let replay_mask = SpoolMask::first_n(14);
    let replay_tracks = vec![BlockTrackEntry::new(track_e2.address(), replay_mask)];
    let (replay_root, replay_receipts) = build_signed_receipts(
        &harness,
        EpochNumber(2),
        GroupIndex(0),
        &group2,
        track_e2.address(),
        track_e2.value_hash,
        replay_mask,
    );

    let (replay_block_id, replay_proposer_id) = submit_signed_block_on_next_turn(
        &harness,
        &epoch2,
        &group2,
        &e2_tips,
        replay_root,
        &replay_tracks,
        replay_receipts,
        LEADER_WINDOW,
    )
    .await;

    wait_for_peer_verdict(
        &harness,
        EpochNumber(2),
        GroupIndex(0),
        replay_block_id,
        replay_proposer_id,
        BlockVerdict::Valid,
        Duration::from_secs(15),
    )
    .await;

    // Wait briefly for any confirming turns, then verify deterministic scoring matches on all nodes.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("ingest settled epoch 2 blocks");

    let score0 = score_group_epoch(
        &TapeBlockStore::new(&harness.nodes()[0].context().store),
        EpochNumber(2),
        GroupIndex(0),
    )
    .expect("score node 0");
    for node in &harness.nodes()[1..] {
        let s = score_group_epoch(
            &TapeBlockStore::new(&node.context().store),
            EpochNumber(2),
            GroupIndex(0),
        )
        .expect("score peer node");
        assert_eq!(s, score0, "node {} score must match node 0", node.id());
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn wait_until_late_in_epoch(
    harness: &SimnetHarness,
    epoch: &Epoch,
    seconds_before_close: i64,
) {
    let target =
        epoch.start_time + (epoch.preferences.epoch_duration.0 as i64) - seconds_before_close;
    let deadline = Instant::now() + Duration::from_secs(60);
    while harness
        .chain()
        .rpc()
        .unix_timestamp()
        .expect("unix_timestamp")
        < target
    {
        assert!(
            Instant::now() < deadline,
            "timed out waiting until late in epoch {}",
            epoch.id.0
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn assert_certified_in_epoch(
    harness: &SimnetHarness,
    track: Address,
    expected_registered: EpochNumber,
    expected_certified: EpochNumber,
) {
    for node in harness.nodes() {
        if !node.is_running() {
            continue;
        }
        let info = node
            .context()
            .store
            .get_object_info(track)
            .expect("get_object_info")
            .expect("object info present");
        match info {
            ObjectInfo::Valid {
                registered_epoch,
                certified_epoch,
                ..
            } => {
                assert_eq!(
                    registered_epoch, expected_registered,
                    "node {} registered_epoch mismatch for {track}",
                    node.id()
                );
                assert_eq!(
                    certified_epoch,
                    Some(expected_certified),
                    "node {} certified_epoch mismatch for {track}",
                    node.id()
                );
            }
            other => panic!("node {} expected Valid ObjectInfo, got {other:?}", node.id()),
        }
    }
}

async fn assert_propose_prior_epoch_too_late(
    harness: &SimnetHarness,
    prior_epoch: EpochNumber,
    window: u64,
) {
    let scenario = harness.scenario();
    let prior = scenario
        .read_epoch_at(prior_epoch)
        .await
        .expect("read prior epoch");
    let prior_group = scenario
        .read_group(prior_epoch, GroupIndex(0))
        .await
        .expect("read prior group 0");
    let cur_slot = harness.chain().current_slot().await.expect("current slot");
    let turn = cur_slot / window;
    let spool = scheduled_leader(&prior.nonce, GroupIndex(0), turn, NODE_COUNT as u8);
    let leader = find_node_by_address(harness, prior_group.spools[spool as usize].node);
    let header = ProposeBlockHeader {
        epoch: prior_epoch,
        group: GroupIndex(0),
        turn,
        receipts_root: Hash::default(),
        parent_count: 0,
        track_count: 0,
    };
    let ix = build_propose_block_ix(
        leader.vote_authority().into(),
        header,
        &[],
        &[],
    )
    .expect("build prior epoch propose_block ix");
    let err = harness
        .chain()
        .send_instructions_and_advance(leader.vote_keypair(), vec![ix], 0)
        .await
        .expect_err("ProposeBlock for prior epoch must fail immediately with TooLate");
    let err_text = format!("{err:?}");
    let too_late_hex = format!("0x{:x}", TapeError::TooLate as u32);
    let too_late_custom = format!("Custom({})", TapeError::TooLate as u32);
    assert!(
        err_text.contains(&too_late_hex) || err_text.contains(&too_late_custom),
        "expected TooLate ({too_late_hex}/{too_late_custom}), got: {err_text}"
    );
}

fn build_signed_receipts(
    harness: &SimnetHarness,
    epoch: EpochNumber,
    group_id: GroupIndex,
    group: &tape_api::prelude::Group,
    track: Address,
    value_hash: Hash,
    mask: SpoolMask,
) -> (Hash, Vec<SignedTrackReceipt>) {
    let msg = receipt_message(epoch, group_id, &track);
    let mut receipts = Vec::new();
    let mut sig_by_spool: HashMap<u8, Vec<u8>> = HashMap::new();
    for spool in mask.iter_spools() {
        let holder = find_node_by_address(harness, group.spools[usize::from(spool)].node);
        let vote_key = SigningKey::Ed25519(
            CryptoKeypair::from_solana_keypair(holder.vote_keypair()).expect("vote keypair"),
        );
        let signature = vote_key.sign_typed_deterministic(msg.as_ref());
        sig_by_spool.insert(spool, signature.to_bytes());
        receipts.push(SignedTrackReceipt {
            epoch,
            group: group_id,
            spool_index: spool,
            track,
            value_hash,
            signature,
        });
    }
    let entries = [BlockTrackEntry::new(track, mask)];
    let root = compute_receipts_root(&entries, |_, spool| sig_by_spool.get(&spool).cloned())
        .expect("compute receipts_root");
    (root, receipts)
}

#[allow(clippy::too_many_arguments)]
async fn submit_signed_block_on_next_turn(
    harness: &SimnetHarness,
    epoch: &Epoch,
    group: &tape_api::prelude::Group,
    parents: &[Hash],
    receipts_root: Hash,
    tracks: &[BlockTrackEntry],
    receipts: Vec<SignedTrackReceipt>,
    window: u64,
) -> (Hash, usize) {
    for attempt in 0..8u64 {
        let slot_now = harness.chain().current_slot().await.expect("slot");
        let turn = slot_now / window + 1 + attempt;
        let target_slot = turn * window;
        if slot_now < target_slot {
            harness
                .chain()
                .rpc()
                .warp_to_slot(target_slot)
                .expect("warp to target turn slot");
        }
        let spool = scheduled_leader(&epoch.nonce, GroupIndex(0), turn, NODE_COUNT as u8);
        let leader_addr = group.spools[usize::from(spool)].node;
        let leader = find_node_by_address(harness, leader_addr);
        let block_id = compute_block_id(
            epoch.id,
            GroupIndex(0),
            turn,
            spool,
            &leader_addr,
            &receipts_root,
            parents,
            tracks,
        );
        {
            let ctx = leader.context();
            let mut cache = ctx
                .blocks
                .cache()
                .lock()
                .expect("block cert cache lock");
            cache.store_block_receipts(epoch.id, block_id, receipts.clone());
            cache.set_block_verdict(epoch.id, GroupIndex(0), block_id, BlockVerdict::Valid);
        }
        let header = ProposeBlockHeader {
            epoch: epoch.id,
            group: GroupIndex(0),
            turn,
            receipts_root,
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };
        let ix = build_propose_block_ix(
            leader.vote_authority().into(),
            header,
            parents,
            tracks,
        )
        .expect("build propose_block ix");
        if harness
            .chain()
            .send_instructions_and_advance(leader.vote_keypair(), vec![ix], 1)
            .await
            .is_ok()
        {
            return (block_id, leader.id());
        }
    }
    panic!("failed to submit signed block on next turn");
}

async fn wait_for_peer_verdict(
    harness: &SimnetHarness,
    epoch: EpochNumber,
    group: GroupIndex,
    block_id: Hash,
    proposer_id: usize,
    expected: BlockVerdict,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        let mut all_match = true;
        for node in harness.nodes() {
            if !node.is_running() || node.id() == proposer_id {
                continue;
            }
            let verdict = node
                .context()
                .blocks
                .cache()
                .lock()
                .expect("block cert cache lock")
                .block_verdict(epoch, group, &block_id);
            if verdict != Some(expected) {
                all_match = false;
                break;
            }
        }
        if all_match {
            return;
        }
        if Instant::now() >= deadline {
            let summary: Vec<String> = harness
                .nodes()
                .iter()
                .filter(|n| n.is_running() && n.id() != proposer_id)
                .map(|n| {
                    let v = n
                        .context()
                        .blocks
                        .cache()
                        .lock()
                        .expect("cache lock")
                        .block_verdict(epoch, group, &block_id);
                    format!("n{}={v:?}", n.id())
                })
                .collect();
            panic!(
                "timed out waiting for peers to reach {expected:?} for {block_id}: {}",
                summary.join(", ")
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn record_epoch_blocks(
    harness: &SimnetHarness,
    epoch: EpochNumber,
    group: GroupIndex,
    graph: &mut HashMap<Hash, Vec<Hash>>,
) {
    let blocks = harness.nodes()[0]
        .context()
        .store
        .iter_group_blocks(epoch, group)
        .expect("iter_group_blocks");
    for (id, rec) in blocks {
        graph.insert(id, rec.parents);
    }
}

fn walk_to_genesis(graph: &HashMap<Hash, Vec<Hash>>, start: Hash) -> HashSet<Hash> {
    let mut visited = HashSet::new();
    let mut stack = vec![start];
    let mut reached_genesis = false;
    while let Some(id) = stack.pop() {
        if !visited.insert(id) {
            continue;
        }
        let parents = graph
            .get(&id)
            .unwrap_or_else(|| panic!("missing ancestor block {id} in lineage graph"));
        if parents.is_empty() {
            reached_genesis = true;
        } else {
            for &parent in parents {
                assert_ne!(parent, id, "self-parent cycle at {id}");
                stack.push(parent);
            }
        }
    }
    assert!(reached_genesis, "lineage walk from {start} never reached Genesis");
    visited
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
