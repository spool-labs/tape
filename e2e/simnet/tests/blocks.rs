//! End-to-end simnet tests for asynchronous block certification:
//!
//! 1. Multi-track block fill (`block_size = 2`): tracks stay `Registered` and
//!    readable while `< block_size`, cut & freeze after `upload_window` once the
//!    2nd track lands, nodes submit `ProposeBlock` bitmaps, both tracks
//!    certify (`>= 14` ones), `FeeVault` collects `2 * block_fee`, `Snapshot`
//!    commits `payout_root`, and a participating node claims its payout via
//!    `ClaimBlockFees`.
//! 2. Partial epoch close-out, `410 Gone` upload rejection at `AdvanceEpoch`,
//!    monotonic global counters, and `1 -> 2` group resize: a leftover
//!    `< block_size` track closes out via Epoch 1's nodes during `close_grace`,
//!    Epoch 2 (`2` groups) continues monotonically from the next global
//!    `block_number` and `track_height` with both groups voting independently on
//!    only their own tracks.
//! 3. Selective withholding (`12 < 14` holders): a track uploaded to only 12
//!    nodes does NOT certify even after its block freezes and all 20 bitmaps
//!    land (and post-freeze uploads to non-holders receive `410 Gone`, while
//!    idempotent retries to holders still return `200 OK`).

use std::collections::BTreeMap;
use std::time::Duration;

use bytemuck::Zeroable;
use reqwest::StatusCode;
use solana_signer::Signer;
use tape_api::compute::CLAIM_BLOCK_FEES_CU;
use tape_api::instruction::build_claim_block_fees_ix;
use tape_api::program::tapedrive::{TrackAddress, fee_vault_pda};
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::block::{FEE_VAULT_COUNT, SIMNET_CLOSE_GRACE_SLOTS, verify_payout_proof};
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::track::types::CompressedTrack;
use tape_core::types::coin::SOL;
use tape_core::types::{BasisPoints, EpochNumber, SpoolIndex, StorageUnits};
use tape_crypto::{Address, Hash};
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, TAPENET_GROUP_SIZE, TestNode, run_simnet_test,
};
use tape_node::features::block::payouts::{build_payout_proof, compute_epoch_payouts};
use tape_rpc::Rpc;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::transfer::uploader::SliceWithProof;
use tape_store::ops::{BlockOps, TrackOps};

const NODE_COUNT: usize = TAPENET_GROUP_SIZE;
const BLOCK_FEE: tape_core::types::coin::Coin<SOL> = SOL(1_000);
const UPLOAD_WINDOW: u64 = 6;
const PAYLOAD_BYTES: usize = 32 * 1024;
const RESERVE_EPOCHS: u64 = 6;

#[test]
fn block_fill_and_claim() {
    run_simnet_test(block_fill_and_claim_inner);
}

#[test]
fn epoch_closeout_and_resize() {
    run_simnet_test(epoch_closeout_and_resize_inner);
}

#[test]
fn below_quorum_withholding() {
    run_simnet_test(below_quorum_withholding_inner);
}

/// Scenario 1:
/// - `block_size = 2`, `upload_window = 6`, `block_fee = SOL(1_000)`.
/// - 1st coded track stays `Registered` and readable while `< 2` tracks, with 0
///   blocks cut.
/// - 2nd coded track cuts Block 0 `[0, 2)`, freezes after `upload_window`,
///   triggers async `ProposeBlock`, certifies both tracks (`>= 14` ones), and
///   collects `2 * block_fee` in `FeeVault`.
/// - Epoch 1 -> Epoch 2 `Snapshot` commits `payout_root`.
/// - Participating node claims its payout via `ClaimBlockFees` and double-claim
///   is rejected.
async fn block_fill_and_claim_inner() {
    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .block_size(2)
        .upload_window(UPLOAD_WINDOW)
        .block_fee(BLOCK_FEE)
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

    let epoch1_initial = scenario.read_epoch().await.expect("read epoch 1");
    assert_eq!(epoch1_initial.id, EpochNumber(1));
    assert_eq!(epoch1_initial.preferences.block_size, 2);
    assert_eq!(epoch1_initial.preferences.upload_window, UPLOAD_WINDOW);
    assert_eq!(epoch1_initial.preferences.block_fee, BLOCK_FEE);

    let vaults_before = total_fee_vault_lamports(&harness).await;

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    // 1st coded track: `< block_size = 2`, so Block 0 must NOT cut yet.
    let data_a = patterned_bytes(PAYLOAD_BYTES, 0xA1);
    let track_a = sdk
        .write_track(&tape_key, &data_a)
        .await
        .expect("write track A");
    assert!(track_a.is_coded() && track_a.is_registered());

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("nodes ingest track A");

    // Even after waiting past `upload_window` slots (~2.5s > 6 * 300ms), Block 0
    // has not cut because only 1 of 2 tracks has landed.
    tokio::time::sleep(Duration::from_millis(2_500)).await;

    for node in harness.nodes() {
        let store = &node.context().store;
        let stored = store
            .get_track(track_a.address())
            .expect("get_track A")
            .expect("track A present");
        assert!(
            stored.is_registered() && !stored.is_certified(),
            "node {} must keep track A Registered while < block_size",
            node.id()
        );
        let cursor = store.get_block_cursor().expect("cursor");
        assert_eq!(cursor.next_block_number, 0, "no block cut yet");
        assert_eq!(cursor.next_track_height, 1, "global track height incremented");
        assert_eq!(cursor.open_block_start_height, 0);
        assert!(store.get_block_cut(0).expect("cut 0").is_none());
    }

    // Track A is immediately readable while still Registered.
    let read_a = sdk.read(&track_a.address()).await.expect("read Registered track A");
    assert_eq!(read_a, data_a, "Registered track A should round-trip");

    // 2nd coded track: fills Block 0 `[0, 2)`.
    let data_b = patterned_bytes(PAYLOAD_BYTES, 0xB2);
    let track_b = sdk
        .write_track(&tape_key, &data_b)
        .await
        .expect("write track B");
    assert!(track_b.is_coded() && track_b.is_registered());

    let cut0 = scenario
        .wait_for_block_cut(0, Duration::from_secs(20))
        .await
        .expect("Block 0 should cut once 2nd track lands");
    assert_eq!(cut0.epoch, EpochNumber(1));
    assert_eq!(cut0.start_height, 0);
    assert_eq!(cut0.end_height, 2);

    let entry1 = harness.nodes()[0]
        .context()
        .store
        .get_track_height(1)
        .expect("height 1")
        .expect("height 1 present");
    assert_eq!(entry1.track, track_b.address());
    assert_eq!(
        cut0.freeze_slot.0,
        entry1.write_slot.0 + UPLOAD_WINDOW,
        "Block 0 freeze_slot should equal last track write_slot + upload_window"
    );

    // Both tracks certify asynchronously once Block 0 freezes and >= 14 ProposeBlock land.
    let cert_a = scenario
        .wait_for_certified_track(&track_a.address(), Duration::from_secs(30))
        .await
        .expect("track A should certify");
    let cert_b = scenario
        .wait_for_certified_track(&track_b.address(), Duration::from_secs(30))
        .await
        .expect("track B should certify");
    assert!(cert_a.is_certified() && cert_b.is_certified());

    // Wait for at least quorum bitmaps across all running nodes on (Block 0, Group 0).
    let quorum = harness.nodes()[0].context().params().thresholds.certify as usize;
    let bitmap_count = scenario
        .wait_for_block_bitmaps(0, GroupIndex(0), quorum, Duration::from_secs(20))
        .await
        .expect("quorum bitmaps on Block 0");
    assert!(bitmap_count >= quorum, "expected >= {quorum} bitmaps, got {bitmap_count}");

    // Verify both tracks still read back identically after certification.
    assert_eq!(sdk.read(&track_a.address()).await.expect("read A"), data_a);
    assert_eq!(sdk.read(&track_b.address()).await.expect("read B"), data_b);

    // FeeVaults collected exactly `2 * block_fee`.
    let vaults_after = total_fee_vault_lamports(&harness).await;
    let expected_fees = 2 * BLOCK_FEE.0;
    assert_eq!(
        vaults_after.saturating_sub(vaults_before),
        expected_fees,
        "FeeVaults should collect exactly 2 * block_fee ({expected_fees} lamports)"
    );

    // Advance Epoch 1 -> Epoch 2 so Snapshot(1) commits payout_root.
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
        epoch1_sealed.payout_root,
        Hash::zeroed(),
        "Snapshot(1) must commit a non-zero payout_root"
    );

    // Compute canonical payouts from node 0's store and verify root matches on-chain.
    let payouts = compute_epoch_payouts(
        &harness.nodes()[0].context().store,
        EpochNumber(1),
        BLOCK_FEE,
    )
    .expect("compute_epoch_payouts");
    assert_eq!(payouts.payout_root, epoch1_sealed.payout_root);
    let total_payout: u64 = payouts.entries.iter().map(|(_, amt)| amt.0).sum();
    assert_eq!(
        total_payout, expected_fees,
        "payout entries must sum to 2 * block_fee"
    );
    assert!(
        payouts.entries.len() >= quorum,
        "at least quorum nodes earned block fees"
    );

    // Participating node claims its payout via ClaimBlockFees.
    let (target_node_addr, expected_amount) = payouts.entries[0];
    assert!(expected_amount.0 > 0);
    let (leaf_index, proof_amount, proof) = build_payout_proof(&payouts.entries, target_node_addr)
        .expect("build_payout_proof")
        .expect("target node present in payout tree");
    assert_eq!(proof_amount, expected_amount);
    assert!(verify_payout_proof(
        epoch1_sealed.payout_root,
        target_node_addr,
        expected_amount,
        leaf_index,
        &proof,
    ));

    let target_idx = (0..NODE_COUNT)
        .find(|&idx| Address::from(scenario.node_address(idx)) == target_node_addr)
        .expect("find target node in harness");
    let target_node = harness.node(target_idx).expect("target node");
    let authority_addr: Address = target_node.authority().into();
    let balance_before = harness
        .chain()
        .rpc()
        .get_account(&authority_addr)
        .await
        .expect("target authority account before claim")
        .lamports;

    let all_vaults: Vec<u8> = (0..FEE_VAULT_COUNT).collect();
    let claim_ix = build_claim_block_fees_ix(
        harness.admin().pubkey().into(),
        authority_addr,
        target_node_addr,
        EpochNumber(1),
        expected_amount,
        leaf_index,
        &proof,
        &all_vaults,
    )
    .expect("build_claim_block_fees_ix");

    harness
        .chain()
        .send_capped_with_signers_and_advance(
            harness.admin(),
            CLAIM_BLOCK_FEES_CU,
            vec![claim_ix.clone()],
            &[target_node.keypair()],
            harness.config().slot_advance_per_tx,
        )
        .await
        .expect("ClaimBlockFees should succeed");

    let balance_after = harness
        .chain()
        .rpc()
        .get_account(&authority_addr)
        .await
        .expect("target authority account after claim")
        .lamports;
    assert_eq!(
        balance_after - balance_before,
        expected_amount.0,
        "node authority balance should increase by exact payout share"
    );

    let vaults_after_claim = total_fee_vault_lamports(&harness).await;
    assert_eq!(
        vaults_after.saturating_sub(vaults_after_claim),
        expected_amount.0,
        "FeeVaults should decrease by exact claimed payout"
    );

    let epoch1_after_claim = scenario
        .read_epoch_at(EpochNumber(1))
        .await
        .expect("read epoch 1 after claim");
    assert_eq!(
        epoch1_after_claim.payout_root, epoch1_sealed.payout_root,
        "Epoch is read-only during ClaimBlockFees"
    );

    // Duplicate claim for the same epoch must be rejected.
    let dup = harness
        .chain()
        .send_capped_with_signers_and_advance(
            harness.admin(),
            CLAIM_BLOCK_FEES_CU,
            vec![claim_ix],
            &[target_node.keypair()],
            harness.config().slot_advance_per_tx,
        )
        .await;
    assert!(dup.is_err(), "duplicate ClaimBlockFees must be rejected");

    harness.stop_all().await.expect("stop runtimes");
}

/// Scenario 2:
/// - `block_size = 2`, `upload_window = 6`, `close_grace_slots = 4`.
/// - Nodes vote `spool_groups = 2`, so Epoch 1 has `total_groups = 1` and Epoch 2
///   expands to `total_groups = 2`.
/// - In Epoch 1: 2 tracks fill Block 0 `[0, 2)` and certify; 1 leftover track
///   (`height 2`) is uploaded to 19/20 nodes just before `AdvanceEpoch`.
/// - On `AdvanceEpoch` (`1 -> 2`):
///   - Uploading the missing slice for the Epoch 1 track immediately returns
///     `410 Gone` (`UploadWindowExpired`).
///   - Leftover track cuts Block 1 `[2, 3)` with `freeze_slot == Epoch(2).start_slot`,
///     closes out via Epoch 1's nodes during `close_grace`, and certifies before
///     `Snapshot(1)`.
/// - In Epoch 2 (`total_groups = 2`, cuts every `2 * 2 = 4` tracks):
///   - Global counters continue monotonically (`next_block_number == 2`,
///     `next_track_height == 3`).
///   - A 4-track block containing tracks for both Group 0 and Group 1 cuts
///     cleanly, both groups submit bitmaps sized strictly to their own tracks,
///     and all tracks certify and round-trip.
async fn epoch_closeout_and_resize_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .block_size(2)
        .upload_window(UPLOAD_WINDOW)
        .block_fee(BLOCK_FEE)
        .close_grace_slots(SIMNET_CLOSE_GRACE_SLOTS)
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
        // Vote to expand 1 -> 2 groups starting in Epoch 2.
        scenario
            .set_spool_groups_many(&all, 2)
            .await
            .expect("set spool_groups = 2");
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

    let epoch1 = scenario.read_epoch().await.expect("read epoch 1");
    assert_eq!(epoch1.id, EpochNumber(1));
    assert_eq!(epoch1.total_groups, 1);

    // Advance Epoch 1 -> Epoch 2 so `preferences.spool_groups = 2` is active on
    // Epoch 2 and the upcoming `Epoch 2 -> Epoch 3` turn expands `total_groups`
    // from `1 -> 2`.
    let epoch2 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, 2);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");

    let epoch2_state = scenario.read_epoch().await.expect("read epoch 2");
    assert_eq!(epoch2_state.id, EpochNumber(2));
    assert_eq!(epoch2_state.total_groups, 1);
    assert_eq!(epoch2_state.preferences.spool_groups, 2);

    let sdk = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate();
    sdk.reserve(&tape_key, StorageUnits::mb(4), RESERVE_EPOCHS)
        .await
        .expect("reserve tape");

    // Epoch 2 Block 0 `[0, 2)`: upload 2 full coded tracks and certify both.
    let d0 = patterned_bytes(PAYLOAD_BYTES, 0x10);
    let d1 = patterned_bytes(PAYLOAD_BYTES, 0x11);
    let t0 = sdk.write_track(&tape_key, &d0).await.expect("write t0");
    let t1 = sdk.write_track(&tape_key, &d1).await.expect("write t1");
    scenario
        .wait_for_certified_track(&t0.address(), Duration::from_secs(30))
        .await
        .expect("t0 certifies in Block 0");
    scenario
        .wait_for_certified_track(&t1.address(), Duration::from_secs(30))
        .await
        .expect("t1 certifies in Block 0");

    // Wait for Epoch 2 to enter Closing so AdvanceEpoch (2 -> 3, expanding
    // `1 -> 2` groups) is imminent, then write 1 leftover track `t2` (height 2,
    // `< block_size = 2`) and push slices to 19 of 20 nodes (leaving position
    // 19 empty so we can assert `410 Gone` immediately after AdvanceEpoch).
    scenario
        .wait_phase("Closing", epoch_timeout)
        .await
        .expect("wait for Epoch 2 Closing");

    let d2 = patterned_bytes(PAYLOAD_BYTES, 0x12);
    let (t2, t2_plan) = sdk
        .write_coded(&tape_key, &d2)
        .await
        .expect("register leftover track t2");
    assert!(t2.is_coded() && t2.is_registered());

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("nodes ingest t2");

    let epoch2_g0 = scenario
        .read_group(EpochNumber(2), GroupIndex(0))
        .await
        .expect("read epoch 2 group 0");
    for pos in 0..(NODE_COUNT - 1) {
        let holder_addr = epoch2_g0.spools[pos].node;
        let holder = find_node_by_address(&harness, holder_addr);
        let spool_id = t2.group.spool_at(pos);
        let status = put_slice_http(holder, t2.address(), spool_id, &t2_plan.slices[pos]).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "uploading t2 slice {pos} before AdvanceEpoch must succeed"
        );
    }

    // Confirm Block 1 has NOT cut yet while still in Epoch 2 (`< block_size`).
    if scenario.current_epoch_number().await.expect("epoch") == 2 {
        let cursor = harness.nodes()[0]
            .context()
            .store
            .get_block_cursor()
            .expect("cursor");
        assert_eq!(cursor.next_block_number, 1);
        assert_eq!(cursor.next_track_height, 3);
        assert_eq!(cursor.open_block_start_height, 2);
        assert!(harness.nodes()[0]
            .context()
            .store
            .get_block_cut(1)
            .expect("cut 1")
            .is_none());
    }

    // Wait for AdvanceEpoch (Epoch 2 -> Epoch 3, expanding `1 -> 2` groups).
    let next_epoch = scenario
        .wait_epoch_change(2, epoch_timeout)
        .await
        .expect("AdvanceEpoch 2 -> 3");
    assert_eq!(next_epoch, 3);

    harness
        .wait_ingest_current(active_timeout)
        .await
        .expect("nodes ingest AdvanceEpoch");

    // Immediately verify upload rejection (`410 Gone`) for the missing slice 19
    // of Epoch 2 track `t2` on its current Epoch 3 group owner.
    let epoch3_header = scenario
        .read_epoch_at(EpochNumber(3))
        .await
        .expect("read epoch 3");
    assert_eq!(
        epoch3_header.total_groups, 2,
        "Epoch 3 should expand from 1 -> 2 groups"
    );
    let fold3 = GroupFold::new(epoch3_header.total_groups).expect("fold 2");
    let t2_live_group_e3 = fold3.live_group(t2.group);
    let epoch3_t2_group = scenario
        .read_group(EpochNumber(3), t2_live_group_e3)
        .await
        .expect("read epoch 3 live group for t2");
    let pos19_owner_e3 = find_node_by_address(&harness, epoch3_t2_group.spools[19].node);
    let status_after_advance = put_slice_http(
        pos19_owner_e3,
        t2.address(),
        t2.group.spool_at(19),
        &t2_plan.slices[19],
    )
    .await;
    assert_eq!(
        status_after_advance,
        StatusCode::GONE,
        "uploads for previous-epoch tracks must be rejected with 410 Gone after AdvanceEpoch"
    );

    // Wait for Epoch 3 Active (meaning Epoch 2 close-out + Snapshot(2) completed).
    scenario
        .wait_phase("Active", epoch_timeout)
        .await
        .expect("Epoch 3 reaches Active");
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 3");

    // Leftover track `t2` must have cut Block 1 `[2, 3)` at `Epoch(3).start_slot`
    // and certified via Epoch 2's nodes during `close_grace`!
    let cut1 = scenario
        .wait_for_block_cut(1, Duration::from_secs(15))
        .await
        .expect("Block 1 cut for Epoch 2 leftover track");
    assert_eq!(cut1.epoch, EpochNumber(2));
    assert_eq!(cut1.start_height, 2);
    assert_eq!(cut1.end_height, 3);
    assert_eq!(
        cut1.freeze_slot, epoch3_header.start_slot,
        "partial close-out block freezes immediately at AdvanceEpoch start_slot"
    );

    let cert_t2 = scenario
        .wait_for_certified_track(&t2.address(), Duration::from_secs(20))
        .await
        .expect("leftover track t2 should certify during close_grace");
    assert!(cert_t2.is_certified());
    assert_eq!(sdk.read(&t2.address()).await.expect("read t2"), d2);

    // Monotonic global counters entering Epoch 3 (no reset across epoch/resize).
    for node in harness.nodes() {
        let cursor = node.context().store.get_block_cursor().expect("cursor");
        assert_eq!(cursor.next_block_number, 2, "node {} next_block_number", node.id());
        assert_eq!(cursor.next_track_height, 3, "node {} next_track_height", node.id());
        assert_eq!(cursor.open_block_start_height, 3);
    }

    // Epoch 3 (`total_groups = 2`, `block_size = 2`) cuts every `2 * 2 = 4` tracks.
    // Use a fresh SDK client so it loads Epoch 3's expanded 2-group layout immediately.
    let sdk_e3 = scenario.sdk(harness.admin());
    // Upload 4-track blocks until one cut block spans BOTH Group 0 and Group 1.
    let mut next_block_num = 2u64;
    let mut next_start_height = 3u64;
    let mut verified_both_groups = false;

    for attempt in 0..4u8 {
        let mut batch_tracks: Vec<(CompressedTrack, Vec<u8>)> = Vec::with_capacity(4);
        for i in 0..4u8 {
            let payload = patterned_bytes(PAYLOAD_BYTES, 0x40 + attempt * 10 + i);
            let track = sdk_e3
                .write_track(&tape_key, &payload)
                .await
                .expect("write epoch 3 track");
            assert!(track.is_coded() && track.is_registered());
            batch_tracks.push((track, payload));
        }

        let cut = scenario
            .wait_for_block_cut(next_block_num, Duration::from_secs(20))
            .await
            .expect("Epoch 3 4-track block should cut");
        assert_eq!(cut.epoch, EpochNumber(3));
        assert_eq!(cut.start_height, next_start_height);
        assert_eq!(cut.end_height, next_start_height + 4);

        for (track, payload) in &batch_tracks {
            let cert = scenario
                .wait_for_certified_track(&track.address(), Duration::from_secs(30))
                .await
                .expect("Epoch 3 track should certify");
            assert!(cert.is_certified());
            assert_eq!(
                &sdk_e3.read(&track.address()).await.expect("read epoch 3 track"),
                payload
            );
        }

        let store0 = &harness.nodes()[0].context().store;
        let entries = store0
            .iter_track_heights_in_range(cut.start_height, cut.end_height)
            .expect("height entries");
        let mut per_group: BTreeMap<GroupIndex, usize> = BTreeMap::new();
        for (_, entry) in &entries {
            *per_group.entry(entry.group).or_insert(0) += 1;
        }

        let g0 = per_group.get(&GroupIndex(0)).copied().unwrap_or(0);
        let g1 = per_group.get(&GroupIndex(1)).copied().unwrap_or(0);
        assert_eq!(g0 + g1, 4);

        if g0 > 0 && g1 > 0 {
            let quorum = harness.nodes()[0].context().params().thresholds.certify as usize;
            let bms_g0 = scenario
                .wait_for_block_bitmaps(next_block_num, GroupIndex(0), quorum, Duration::from_secs(20))
                .await
                .expect("Group 0 bitmaps");
            let bms_g1 = scenario
                .wait_for_block_bitmaps(next_block_num, GroupIndex(1), quorum, Duration::from_secs(20))
                .await
                .expect("Group 1 bitmaps");
            assert!(bms_g0 >= quorum && bms_g1 >= quorum);

            for (_, rec) in store0
                .iter_block_bitmaps(next_block_num, GroupIndex(0))
                .expect("g0 bitmaps")
            {
                assert_eq!(
                    rec.bitmap.len(),
                    g0.div_ceil(8),
                    "Group 0 bitmap should size strictly to Group 0's tracks"
                );
            }
            for (_, rec) in store0
                .iter_block_bitmaps(next_block_num, GroupIndex(1))
                .expect("g1 bitmaps")
            {
                assert_eq!(
                    rec.bitmap.len(),
                    g1.div_ceil(8),
                    "Group 1 bitmap should size strictly to Group 1's tracks"
                );
            }

            verified_both_groups = true;
            break;
        }

        next_block_num += 1;
        next_start_height += 4;
    }

    assert!(
        verified_both_groups,
        "expected at least one Epoch 2 block with tracks in both Group 0 and Group 1"
    );

    harness.stop_all().await.expect("stop runtimes");
}

/// Scenario 3:
/// - `block_size = 1`, `upload_window = 6`.
/// - Upload valid slices of a coded track to ONLY 12 of the 20 group nodes
///   (`12 < 14` certification quorum).
/// - Once Block 0 freezes and all 20 `ProposeBlock` bitmaps land:
///   - Exactly 12 ones are recorded (`< 14`).
///   - Every running node keeps the track `Registered` (NOT `Certified`).
///   - Post-freeze upload to a non-holder returns `410 Gone`, while an
///     idempotent retry to a holder still returns `200 OK`.
///   - Even after advancing to Epoch 2, the withheld track remains uncertified.
async fn below_quorum_withholding_inner() {
    tape_peer_tls::install_default_provider();

    let mut harness = SimnetBuilder::new()
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .block_size(1)
        .upload_window(UPLOAD_WINDOW)
        .block_fee(BLOCK_FEE)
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

    // Upload valid slices to ONLY 12 of the 20 holders (quorum requires 14).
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

    // Block 0 `[0, 1)` cuts immediately (`block_size = 1`), freezes after
    // `upload_window = 6` slots, and all 20 nodes submit their `ProposeBlock` bitmaps.
    let cut0 = scenario
        .wait_for_block_cut(0, Duration::from_secs(15))
        .await
        .expect("Block 0 cuts");
    assert_eq!(cut0.start_height, 0);
    assert_eq!(cut0.end_height, 1);

    let received = scenario
        .wait_for_block_bitmaps(0, GroupIndex(0), NODE_COUNT, Duration::from_secs(30))
        .await
        .expect("all 20 bitmaps land for Block 0");
    assert_eq!(received, NODE_COUNT);

    // Tally bit 0 across all 20 bitmaps: exactly 12 ones (< 14 quorum).
    let bitmaps = harness.nodes()[0]
        .context()
        .store
        .iter_block_bitmaps(0, GroupIndex(0))
        .expect("iter_block_bitmaps");
    let ones = bitmaps
        .iter()
        .filter(|(_, rec)| (rec.bitmap.first().copied().unwrap_or(0) & 1) != 0)
        .count();
    assert_eq!(
        ones, WITHHELD_HOLDERS,
        "expected exactly {WITHHELD_HOLDERS} 1-votes, got {ones}"
    );

    // Track must NOT certify on any running node.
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
    }

    // Post-freeze `put_slice` to a non-holder (pos 12) returns `410 Gone`,
    // whereas an idempotent retry to an existing holder (pos 0) returns `200 OK`.
    let non_holder = find_node_by_address(&harness, group0.spools[WITHHELD_HOLDERS].node);
    let gone_status = put_slice_http(
        non_holder,
        written.address(),
        written.group.spool_at(WITHHELD_HOLDERS),
        &plan.slices[WITHHELD_HOLDERS],
    )
    .await;
    assert_eq!(
        gone_status,
        StatusCode::GONE,
        "frozen block must reject late slice uploads with 410 Gone"
    );

    let existing_holder = find_node_by_address(&harness, group0.spools[0].node);
    let idempotent_status = put_slice_http(
        existing_holder,
        written.address(),
        written.group.spool_at(0),
        &plan.slices[0],
    )
    .await;
    assert_eq!(
        idempotent_status,
        StatusCode::OK,
        "idempotent retry for an already-held slice must still return 200 OK after freeze"
    );

    // Even after advancing to Epoch 2, the withheld track remains uncertified.
    let epoch2 = scenario
        .self_advance_epoch(epoch_timeout)
        .await
        .expect("advance to epoch 2");
    assert_eq!(epoch2, 2);
    scenario
        .wait_nodes_active(&all, active_timeout)
        .await
        .expect("all nodes active in epoch 2");

    for node in harness.nodes() {
        let stored = node
            .context()
            .store
            .get_track(written.address())
            .expect("get_track after epoch 2")
            .expect("track present");
        assert!(
            !stored.is_certified(),
            "withheld track must stay uncertified after Epoch 2 on node {}",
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

async fn total_fee_vault_lamports(harness: &SimnetHarness) -> u64 {
    let mut sum = 0u64;
    for vault_index in 0..FEE_VAULT_COUNT {
        let (vault_addr, _) = fee_vault_pda(vault_index);
        let account = harness
            .chain()
            .rpc()
            .get_account(&vault_addr)
            .await
            .expect("read FeeVault account");
        sum = sum.saturating_add(account.lamports);
    }
    sum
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
