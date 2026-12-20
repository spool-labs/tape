//! Standby votes, warm-up, private access, and restart replay on a multi-group cluster.

use std::time::{Duration, Instant};

use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::bft::is_supermajority;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::system::EpochPhase;
use tape_core::thresholds::TrustModel;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, EpochNumber, SpoolIndex, StorageUnits};
use tape_crypto::address::Address;
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, SimnetHarness, run_simnet_test};
use tape_protocol::Api;
use tape_protocol::api::{SYNC_MAX_BYTES, SyncSlicesReq};
use tape_sdk::config::WriteOptions;
use tape_sdk::keys::tape_key::TapeKey;
use tape_store::ops::SliceOps;

const THREE_OF_FOUR: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const GROUP_SIZE: usize = THREE_OF_FOUR.n() as usize;
const GROUPS: u64 = 2;

const TARGET_NODE: usize = 0;
const RESTARTED_NODE: usize = 1;
const STANDBY_NODE: usize = GROUP_SIZE;
const SPARE_NODE: usize = GROUP_SIZE + 1;
const FULL_NODE_COUNT: usize = GROUP_SIZE + 2;
const PRIVATE_NODE_COUNT: usize = GROUP_SIZE + 1;

const GENESIS_STAKE: u64 = 1_000;
const STANDBY_STAKE: u64 = 400;

const TRACK_BYTES: usize = 64 * 1024;
const LEASE_EPOCHS: u64 = 32;
const MAX_UPLOAD_ATTEMPTS: usize = 48;

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const SLICE_TIMEOUT: Duration = Duration::from_secs(120);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
const POLL: Duration = Duration::from_millis(100);

enum VoteOrder {
    VoteFirst,
    EvictFirst,
}

struct WrittenTrack {
    track: CompressedTrack,
    data: Vec<u8>,
}

// standby votes land before eviction, standby warms before the turn and takes A's position as stake allows
#[test]
fn vote_first() {
    run_simnet_test(|| ordered_standby_inner(VoteOrder::VoteFirst));
}

// eviction lands before standby votes, standby warms before the turn and takes A's position as stake allows
#[test]
fn evict_first() {
    run_simnet_test(|| ordered_standby_inner(VoteOrder::EvictFirst));
}

// a standby vote alone opens private slice fetch in A's group during epoch N with no eviction
#[test]
fn private_access() {
    run_simnet_test(private_access_inner);
}

// a holder that restarts between vote landings and commit replays the log and signs the same assignment root
#[test]
fn restart() {
    run_simnet_test(restart_inner);
}

async fn ordered_standby_inner(order: VoteOrder) {
    let mut harness = start_multi_group(FULL_NODE_COUNT, STANDBY_STAKE).await;
    let tracks = upload_public_per_group(&harness).await;

    let extra = [STANDBY_NODE, SPARE_NODE];
    let vote_epoch = enter_vote_epoch(&mut harness, &extra).await;
    let before = all_group_owners(&harness, vote_epoch).await;
    let positions = node_positions(&before, TARGET_NODE);

    match order {
        VoteOrder::VoteFirst => {
            land_standby_for_positions(&harness, STANDBY_NODE, &positions).await;
            harness
                .wait_ingest_current(ACTIVE_TIMEOUT)
                .await
                .expect("nodes ingested standby votes");
            wait_standby_warmed(&harness, STANDBY_NODE, &tracks, &positions).await;

            let suspended = land_eviction(&harness, TARGET_NODE).await;
            assert_eq!(suspended, vote_epoch.next(), "eviction should target N+1");
        }
        VoteOrder::EvictFirst => {
            let suspended = land_eviction(&harness, TARGET_NODE).await;
            assert_eq!(suspended, vote_epoch.next(), "eviction should target N+1");
            harness
                .wait_ingest_current(ACTIVE_TIMEOUT)
                .await
                .expect("nodes ingested eviction");

            land_standby_for_positions(&harness, STANDBY_NODE, &positions).await;
            wait_standby_warmed(&harness, STANDBY_NODE, &tracks, &positions).await;
        }
    }

    let current = harness
        .scenario()
        .current_epoch_number()
        .await
        .expect("read epoch before turn");
    assert_eq!(current, vote_epoch.0, "standby should hold slices before the turn");

    let turned = EpochNumber(
        harness
            .scenario()
            .wait_epoch_change(vote_epoch.0, EPOCH_TIMEOUT)
            .await
            .expect("advance to target epoch"),
    );
    assert_eq!(turned, vote_epoch.next(), "expected epoch N+1");

    assert_turn_assignment(&harness, vote_epoch, TARGET_NODE, &before, &positions).await;
    for written in &tracks {
        wait_full_group(&harness, &written.track).await;
        let read = harness
            .scenario()
            .download(harness.admin(), &written.track.address())
            .await
            .expect("download public track after turn");
        assert_eq!(read, written.data, "track bytes changed after turn");
    }

    harness.stop_all().await.expect("stop runtimes");
}

async fn private_access_inner() {
    let mut harness = start_multi_group(PRIVATE_NODE_COUNT, GENESIS_STAKE).await;
    let private_tracks = upload_private_per_group(&harness).await;

    let extra = [STANDBY_NODE];
    let vote_epoch = enter_vote_epoch(&mut harness, &extra).await;
    let before = all_group_owners(&harness, vote_epoch).await;
    let positions = node_positions(&before, TARGET_NODE);

    let (voted_group, voted_position, voted_spool) = positions[0];
    let (other_group, other_position, _) = positions[1];
    let voted_track = &private_tracks[voted_group.as_usize()];
    let other_track = &private_tracks[other_group.as_usize()];
    let voted_stored = voted_track.group.spool_at(voted_position);
    let other_stored = other_track.group.spool_at(other_position);

    assert!(
        !node_has_slice(&harness, STANDBY_NODE, voted_stored, voted_track.address()),
        "standby should lack the private slice before the vote"
    );
    assert!(
        !node_has_slice(&harness, STANDBY_NODE, other_stored, other_track.address()),
        "standby should lack the other group's private slice"
    );

    let landed_epoch = harness
        .scenario()
        .land_standby_vote(STANDBY_NODE, voted_spool)
        .await
        .expect("land standby vote for group 0");
    assert_eq!(landed_epoch, vote_epoch, "standby vote should land in epoch N");

    wait_node_slice(&harness, STANDBY_NODE, voted_stored, voted_track.address()).await;

    let current = harness
        .scenario()
        .current_epoch_number()
        .await
        .expect("read epoch after private warm-up");
    assert_eq!(current, vote_epoch.0, "private slice should arrive during epoch N");

    let target_account = harness
        .scenario()
        .read_node(TARGET_NODE)
        .await
        .expect("read target node");
    assert_eq!(
        target_account.suspended_until,
        EpochNumber(0),
        "private access requires no eviction"
    );

    // The unvoted group stays closed to the standby.
    assert!(
        !node_has_slice(&harness, STANDBY_NODE, other_stored, other_track.address()),
        "standby should hold no slice of the unvoted group's private track"
    );
    let other_holder = Address::from(
        harness
            .scenario()
            .node_address(before[other_group.as_usize()][other_position]),
    );
    let request = SyncSlicesReq {
        spool_index: other_group.spool_at(other_position),
        live_groups: GROUPS,
        tracks: vec![other_track.address()],
        max_bytes: SYNC_MAX_BYTES,
    };
    let response = harness
        .node(STANDBY_NODE)
        .expect("standby node")
        .context()
        .api
        .sync_slices(other_holder, &request)
        .await
        .expect("sync slices against unvoted group holder");
    assert!(
        response.entries.is_empty(),
        "unvoted group holder should serve no private slice"
    );
    assert_eq!(
        response.missing,
        vec![other_track.address()],
        "unvoted private track should be reported missing"
    );

    harness.stop_all().await.expect("stop runtimes");
}

async fn restart_inner() {
    let mut harness = start_multi_group(FULL_NODE_COUNT, STANDBY_STAKE).await;
    let _tracks = upload_public_per_group(&harness).await;

    let extra = [STANDBY_NODE, SPARE_NODE];
    let vote_epoch = enter_vote_epoch(&mut harness, &extra).await;
    let before = all_group_owners(&harness, vote_epoch).await;
    let positions = node_positions(&before, TARGET_NODE);

    land_standby_for_positions(&harness, STANDBY_NODE, &positions).await;
    let suspended = land_eviction(&harness, TARGET_NODE).await;
    assert_eq!(suspended, vote_epoch.next(), "eviction should target N+1");

    harness
        .wait_ingest_current(ACTIVE_TIMEOUT)
        .await
        .expect("every running node ingested the votes");

    // Stopping A leaves three holders per group, which matches the assignment threshold.
    // Restarting one of those three proves it rebuilds the same root from its event log.
    harness
        .stop_nodes(&[TARGET_NODE])
        .await
        .expect("stop evicted node");
    harness
        .stop_nodes(&[RESTARTED_NODE])
        .await
        .expect("stop holder to restart");

    let open = harness.scenario().read_epoch().await.expect("read epoch N");
    assert!(
        open.id == vote_epoch && open.state.phase() == Some(EpochPhase::Active),
        "holder should restart between the vote landings and commit"
    );
    let next = harness
        .scenario()
        .read_epoch_at(vote_epoch.next())
        .await
        .expect("read epoch N+1");
    assert!(
        !next.has_assignment_hash(),
        "assignment vote cannot land while two holders are stopped"
    );

    harness
        .start_nodes_with_retry(&[RESTARTED_NODE], 3, Duration::from_millis(200))
        .await
        .expect("restart holder");
    harness
        .scenario()
        .wait_node_healthy(RESTARTED_NODE, HEALTH_TIMEOUT)
        .await
        .expect("restarted holder healthy");

    let turned = EpochNumber(
        harness
            .scenario()
            .wait_epoch_change(vote_epoch.0, EPOCH_TIMEOUT)
            .await
            .expect("epoch turns once the restarted holder signs"),
    );
    assert_eq!(turned, vote_epoch.next(), "expected epoch N+1");

    assert_turn_assignment(&harness, vote_epoch, TARGET_NODE, &before, &positions).await;

    harness.stop_all().await.expect("stop runtimes");
}

/// Build and start a trusted small-profile cluster with `GROUPS` live groups
/// and only the genesis holders running
async fn start_multi_group(node_count: usize, standby_stake: u64) -> SimnetHarness {
    let mut harness = SimnetBuilder::new()
        .network(THREE_OF_FOUR, TrustModel::Trusted)
        .node_count(node_count)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..node_count).collect();
    let genesis: Vec<usize> = (0..GROUP_SIZE).collect();

    {
        let scenario = harness.scenario();
        scenario.init_system().await.expect("init system");
        scenario
            .register_nodes(BasisPoints(100))
            .await
            .expect("register nodes");
        scenario
            .stake_many(&genesis, GENESIS_STAKE)
            .await
            .expect("stake genesis nodes");
        scenario
            .stake_node(STANDBY_NODE, standby_stake)
            .await
            .expect("stake standby node");
        if node_count > SPARE_NODE {
            scenario
                .stake_node(SPARE_NODE, GENESIS_STAKE)
                .await
                .expect("stake spare node");
        }
        scenario
            .set_spool_groups_many(&all, GROUPS)
            .await
            .expect("set spool group preferences");
        scenario
            .set_committee_size_many(&all, node_count as u64)
            .await
            .expect("set committee size preferences");
        scenario.start_network().await.expect("start network");
    }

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

    wait_live_groups(&harness, GROUPS).await;
    harness
        .scenario()
        .wait_phase("Active", EPOCH_TIMEOUT)
        .await
        .expect("multi-group epoch active");
    harness
        .scenario()
        .wait_nodes_active(&genesis, ACTIVE_TIMEOUT)
        .await
        .expect("genesis nodes active with multiple groups");

    harness
}

/// Upload certified public coded tracks until every live group holds at least one
async fn upload_public_per_group(harness: &SimnetHarness) -> Vec<WrittenTrack> {
    let sdk = harness.scenario().sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(4), LEASE_EPOCHS)
        .await
        .expect("reserve public tape");

    let fold = GroupFold::new(GROUPS).expect("live group fold");
    let mut by_group: Vec<Option<WrittenTrack>> = (0..GROUPS).map(|_| None).collect();

    for attempt in 0..MAX_UPLOAD_ATTEMPTS {
        let data = payload(TRACK_BYTES, attempt);
        let track = sdk
            .write_track(&tape_key, &data)
            .await
            .expect("write public coded track");
        assert!(track.is_coded(), "track should be coded");
        assert!(
            track.is_registered() || track.is_certified(),
            "coded track should be registered or certified"
        );

        let slot = fold.live_group(track.group).as_usize();
        if by_group[slot].is_none() {
            wait_full_group(harness, &track).await;
            by_group[slot] = Some(WrittenTrack { track, data });
        }
        if by_group.iter().all(|entry| entry.is_some()) {
            break;
        }
    }

    assert!(
        by_group.iter().all(|entry| entry.is_some()),
        "uploads never covered all {GROUPS} live groups"
    );
    let mut result = Vec::with_capacity(GROUPS as usize);
    for entry in by_group {
        result.push(entry.expect("covered group"));
    }
    result
}

/// Upload certified private coded tracks until every live group holds at least one
async fn upload_private_per_group(harness: &SimnetHarness) -> Vec<CompressedTrack> {
    let scenario = harness.scenario();
    let owner = scenario.sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    owner
        .reserve(&tape_key, StorageUnits::mb(4), LEASE_EPOCHS)
        .await
        .expect("reserve private tape");

    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });
    let fold = GroupFold::new(GROUPS).expect("live group fold");
    let mut by_group: Vec<Option<CompressedTrack>> = (0..GROUPS).map(|_| None).collect();

    for attempt in 0..MAX_UPLOAD_ATTEMPTS {
        let data = payload(TRACK_BYTES, attempt + 100);
        let name = format!("private-{attempt}.bin");
        let track = writer
            .write_named_track(&tape_key, &name, ContentType::Unknown, &data)
            .await
            .expect("write private coded track");
        assert!(track.is_private() && track.is_coded(), "track should be private and coded");
        assert!(
            track.is_registered() || track.is_certified(),
            "private coded track should be registered or certified"
        );

        let slot = fold.live_group(track.group).as_usize();
        if by_group[slot].is_none() {
            wait_full_group(harness, &track).await;
            by_group[slot] = Some(track);
        }
        if by_group.iter().all(|entry| entry.is_some()) {
            break;
        }
    }

    assert!(
        by_group.iter().all(|entry| entry.is_some()),
        "private uploads never covered all {GROUPS} live groups"
    );
    let mut result = Vec::with_capacity(GROUPS as usize);
    for entry in by_group {
        result.push(entry.expect("covered group"));
    }
    result
}

/// Advance into the voting epoch, boot the non-genesis nodes, and wait until
/// every running node sees them active in N+1
async fn enter_vote_epoch(harness: &mut SimnetHarness, extra: &[usize]) -> EpochNumber {
    let previous = harness
        .scenario()
        .current_epoch_number()
        .await
        .expect("current epoch");
    let vote_epoch = EpochNumber(
        harness
            .scenario()
            .wait_epoch_change(previous, EPOCH_TIMEOUT)
            .await
            .expect("advance to voting epoch"),
    );

    harness
        .start_nodes_with_retry(extra, 3, Duration::from_millis(200))
        .await
        .expect("start extra runtimes");
    for &node in extra {
        harness
            .scenario()
            .wait_node_healthy(node, HEALTH_TIMEOUT)
            .await
            .expect("extra node healthy");
    }

    harness
        .scenario()
        .wait_phase("Active", EPOCH_TIMEOUT)
        .await
        .expect("voting epoch active");
    harness
        .scenario()
        .wait_next_joined(harness.nodes().len(), ACTIVE_TIMEOUT)
        .await
        .expect("every node joined N+1");
    wait_active_in_next(harness, extra).await;

    vote_epoch
}

/// Land a standby vote for each of A's live spools
async fn land_standby_for_positions(
    harness: &SimnetHarness,
    standby: usize,
    positions: &[(GroupIndex, usize, SpoolIndex)],
) {
    for &(_, _, spool) in positions {
        harness
            .scenario()
            .land_standby_vote(standby, spool)
            .await
            .expect("land standby vote");
    }
}

/// Propose and vote A's eviction across a supermajority of live groups
async fn land_eviction(harness: &SimnetHarness, target: usize) -> EpochNumber {
    let scenario = harness.scenario();
    let voting = scenario.read_epoch().await.expect("read voting epoch");
    scenario
        .propose_eviction(target)
        .await
        .expect("propose eviction");

    let mut voted = 0u64;
    for group in 0..voting.total_groups {
        scenario
            .vote_eviction(target, GroupIndex(group))
            .await
            .expect("vote eviction");
        voted += 1;
        if is_supermajority(voted, voting.total_groups) {
            break;
        }
    }

    let suspended = scenario
        .read_node(target)
        .await
        .expect("read evicted node")
        .suspended_until;
    assert_eq!(suspended, voting.id.next(), "eviction did not land");
    suspended
}

/// Wait until the standby holds its slice for every track of the voted spools
async fn wait_standby_warmed(
    harness: &SimnetHarness,
    standby: usize,
    tracks: &[WrittenTrack],
    positions: &[(GroupIndex, usize, SpoolIndex)],
) {
    for &(group, position, _) in positions {
        let track = &tracks[group.as_usize()].track;
        let stored_spool = track.group.spool_at(position);
        wait_node_slice(harness, standby, stored_spool, track.address()).await;
    }
}

/// Verify the standby took group 0's freed position, the spare took group 1's,
/// and no other holder moved
async fn assert_turn_assignment(
    harness: &SimnetHarness,
    vote_epoch: EpochNumber,
    target: usize,
    before: &[Vec<usize>],
    positions: &[(GroupIndex, usize, SpoolIndex)],
) {
    let turned = vote_epoch.next();
    let after = all_group_owners(harness, turned).await;

    for &(group, target_position, _) in positions {
        let group_index = group.as_usize();
        let expected_replacement = if group == GroupIndex(0) {
            STANDBY_NODE
        } else {
            SPARE_NODE
        };
        for position in 0..GROUP_SIZE {
            let expected = if position == target_position {
                expected_replacement
            } else {
                before[group_index][position]
            };
            assert_eq!(
                after[group_index][position], expected,
                "group {group_index} position {position} expected node {expected}"
            );
        }
    }

    let scenario = harness.scenario();
    let evicted_seat = scenario
        .read_seat(target, turned)
        .await
        .expect("read evicted seat");
    assert!(evicted_seat.is_none(), "evicted node should hold no seat in N+1");

    let standby_seat = scenario
        .read_seat(STANDBY_NODE, turned)
        .await
        .expect("read standby seat");
    assert!(
        standby_seat.is_some_and(|seat| seat.spools == 1),
        "standby should hold one spool in N+1"
    );

    let spare_seat = scenario
        .read_seat(SPARE_NODE, turned)
        .await
        .expect("read spare seat");
    assert!(
        spare_seat.is_some_and(|seat| seat.spools == 1),
        "spare should hold the leftover spool in N+1"
    );

    scenario
        .wait_nodes_active(&[STANDBY_NODE, SPARE_NODE], ACTIVE_TIMEOUT)
        .await
        .expect("standby and spare active in N+1");
}

async fn wait_live_groups(harness: &SimnetHarness, expected: u64) {
    let deadline = Instant::now() + EPOCH_TIMEOUT * 2;
    loop {
        let system = harness.scenario().read_system().await.expect("read system");
        if system.live_group_count == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "live_group_count never reached {expected}, got {}",
            system.live_group_count
        );
        tokio::time::sleep(POLL).await;
    }
}

async fn wait_active_in_next(harness: &SimnetHarness, members: &[usize]) {
    let scenario = harness.scenario();
    let mut addresses = Vec::with_capacity(members.len());
    for &member in members {
        addresses.push(Address::from(scenario.node_address(member)));
    }

    let deadline = Instant::now() + ACTIVE_TIMEOUT;
    loop {
        let mut is_ready = true;
        for node in harness.nodes() {
            if !node.is_running() {
                continue;
            }
            let state = node.context().state();
            for &address in &addresses {
                if !state.next_joined.is_active(address) {
                    is_ready = false;
                    break;
                }
            }
            if !is_ready {
                break;
            }
        }
        if is_ready {
            return;
        }
        assert!(Instant::now() < deadline, "extra nodes never became active in N+1");
        tokio::time::sleep(POLL).await;
    }
}

async fn wait_full_group(harness: &SimnetHarness, track: &CompressedTrack) {
    let deadline = Instant::now() + SLICE_TIMEOUT;
    loop {
        let held = harness
            .scenario()
            .count_current_owner_slices(&track.address(), track.group)
            .await
            .expect("count current owner slices");
        if held == GROUP_SIZE {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{held} of {GROUP_SIZE} owners hold a slice of {}",
            track.address()
        );
        tokio::time::sleep(POLL).await;
    }
}

async fn wait_node_slice(
    harness: &SimnetHarness,
    node: usize,
    spool: SpoolIndex,
    track: Address,
) {
    let deadline = Instant::now() + SLICE_TIMEOUT;
    loop {
        if node_has_slice(harness, node, spool, track) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} never stored slice for {spool} track {track}"
        );
        tokio::time::sleep(POLL).await;
    }
}

fn node_has_slice(
    harness: &SimnetHarness,
    node: usize,
    spool: SpoolIndex,
    track: Address,
) -> bool {
    harness
        .node(node)
        .expect("node exists")
        .context()
        .store
        .has_slice(spool, track)
        .expect("check slice in store")
}

async fn all_group_owners(harness: &SimnetHarness, epoch: EpochNumber) -> Vec<Vec<usize>> {
    let scenario = harness.scenario();
    let groups = scenario
        .read_groups(epoch, GROUPS)
        .await
        .expect("read epoch groups");
    let mut result = Vec::with_capacity(groups.len());

    for group in &groups {
        let mut holders = Vec::with_capacity(GROUP_SIZE);
        for slot in &group.spools[..GROUP_SIZE] {
            let mut found = None;
            for index in 0..harness.nodes().len() {
                if Address::from(scenario.node_address(index)) == slot.node {
                    found = Some(index);
                    break;
                }
            }
            holders.push(found.expect("every spool has a harness owner"));
        }
        result.push(holders);
    }

    result
}

fn node_positions(
    group_owners: &[Vec<usize>],
    target: usize,
) -> Vec<(GroupIndex, usize, SpoolIndex)> {
    let mut result = Vec::with_capacity(group_owners.len());
    for (group_index, holders) in group_owners.iter().enumerate() {
        let group = GroupIndex(group_index as u64);
        let mut found = None;
        for (position, &holder) in holders.iter().enumerate() {
            if holder == target {
                found = Some(position);
                break;
            }
        }
        let position = found.expect("target node holds one spool in every group");
        result.push((group, position, group.spool_at(position)));
    }
    result
}

fn payload(len: usize, seed: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len);
    for index in 0..len {
        bytes.push(((index + seed) % 251) as u8);
    }
    bytes
}
