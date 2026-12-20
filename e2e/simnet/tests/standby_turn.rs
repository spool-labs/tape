//! Evicted-holder handoff across an epoch turn with two standbys and a fill node.
//!
//! Node A is stopped and evicted in epoch N while two standbys of different
//! stake are voted for A's four live spools. At the turn, the larger standby
//! takes two positions, the smaller standby takes one, and the normal fill
//! takes the leftover position and transfers its slices from the standby while
//! A stays stopped. Every group's SyncSpool lands in N+1.
//!
//! One simnet per test binary: two of them in one file race for ports.

use std::time::{Duration, Instant};

use tape_api::instruction::MAX_INLINE_WRITE;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::bft::is_supermajority;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::spooler::{GroupFold, GroupIndex};
use tape_core::system::EpochPhase;
use tape_core::thresholds::TrustModel;
use tape_core::track::data::BlobData;
use tape_core::track::types::CompressedTrack;
use tape_core::types::{BasisPoints, BitmapRead, EpochNumber, SpoolIndex, StorageUnits};
use tape_crypto::Address;
use tape_e2e_simnet::{
    NodeRuntimeMode, SimnetBuilder, SimnetHarness, SimnetScenario, run_simnet_test,
};
use tape_sdk::keys::tape_key::TapeKey;
use tape_store::ops::{SliceOps, SpoolOps, TrackDataOps};

const THREE_OF_FOUR: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const GROUP_SIZE: usize = THREE_OF_FOUR.n() as usize;
const GROUPS: u64 = 4;

const TARGET_NODE: usize = 0;
const BIG_STANDBY: usize = GROUP_SIZE;
const SMALL_STANDBY: usize = GROUP_SIZE + 1;
const FILL_NODE: usize = GROUP_SIZE + 2;
const NODE_COUNT: usize = GROUP_SIZE + 3;

const GENESIS_STAKE: u64 = 2_000;
const BIG_STANDBY_STAKE: u64 = 1_000;
const SMALL_STANDBY_STAKE: u64 = 500;
const FILL_STAKE: u64 = 500;

const CODED_BYTES: usize = 64 * 1024;
const LEASE_EPOCHS: u64 = 32;
const MAX_UPLOAD_ATTEMPTS: usize = 96;

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(90);
const SLICE_TIMEOUT: Duration = Duration::from_secs(180);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);
const POLL: Duration = Duration::from_millis(100);

struct WrittenTrack {
    track: CompressedTrack,
    data: Vec<u8>,
}

// stopped evicted holder hands off to two standbys by stake and normal fill for the leftover, and SyncSpool lands
#[test]
fn hand_off() {
    run_simnet_test(hand_off_inner);
}

async fn hand_off_inner() {
    let mut harness = start_cluster().await;
    let (coded, inline) = write_tracks_per_group(&harness).await;

    let extra = [BIG_STANDBY, SMALL_STANDBY, FILL_NODE];
    let vote_epoch = enter_vote_epoch(&mut harness, &extra).await;
    let before = all_group_owners(&harness, vote_epoch).await;
    let positions = node_positions(&before, TARGET_NODE);

    // Stop A before the votes and the turn so A can never answer any transfer or sync call.
    harness
        .stop_nodes(&[TARGET_NODE])
        .await
        .expect("stop evicted node");

    let suspended = land_eviction(&harness, TARGET_NODE).await;
    assert_eq!(suspended, vote_epoch.next(), "eviction should target N+1");

    for &(_, _, spool) in &positions {
        harness
            .scenario()
            .land_standby_vote(BIG_STANDBY, spool)
            .await
            .expect("land big standby vote");
        harness
            .scenario()
            .land_standby_vote(SMALL_STANDBY, spool)
            .await
            .expect("land small standby vote");
    }

    harness
        .wait_ingest_current(ACTIVE_TIMEOUT)
        .await
        .expect("every running node ingested eviction and standby votes");

    wait_standby_warmed(&harness, BIG_STANDBY, &coded, &positions).await;
    wait_standby_warmed(&harness, SMALL_STANDBY, &coded, &positions).await;

    let fill_group_track = &coded[3].track;
    let fill_stored_spool = fill_group_track.group.spool_at(positions[3].1);
    assert!(
        !node_has_slice(&harness, FILL_NODE, fill_stored_spool, fill_group_track.address()),
        "fill node should hold no slice before the turn"
    );
    let current = harness
        .scenario()
        .current_epoch_number()
        .await
        .expect("read epoch before turn");
    assert_eq!(current, vote_epoch.0, "standbys should finish warming before the turn");

    let turned = EpochNumber(
        harness
            .scenario()
            .wait_epoch_change(vote_epoch.0, EPOCH_TIMEOUT)
            .await
            .expect("epoch turns"),
    );
    assert_eq!(turned, vote_epoch.next(), "expected epoch N+1");
    assert!(
        !harness.node(TARGET_NODE).expect("target node").is_running(),
        "evicted node should remain stopped across the turn"
    );

    assert_turn_assignment(&harness, vote_epoch, &before, &positions).await;
    wait_handoff_owners(&harness, FILL_NODE, vote_epoch, positions[3].1).await;

    for written in &coded {
        wait_full_group(&harness, &written.track).await;
    }
    assert!(
        node_has_slice(&harness, BIG_STANDBY, fill_stored_spool, fill_group_track.address()),
        "larger standby should keep group 3's warmed slice for transfer"
    );
    assert!(
        node_has_slice(&harness, FILL_NODE, fill_stored_spool, fill_group_track.address()),
        "fill node should hold group 3's slice after handoff"
    );

    wait_inline(&harness, BIG_STANDBY, &inline[0]).await;
    wait_inline(&harness, BIG_STANDBY, &inline[1]).await;
    wait_inline(&harness, SMALL_STANDBY, &inline[2]).await;
    wait_inline(&harness, FILL_NODE, &inline[3]).await;

    let scenario = harness.scenario();
    for written in coded.iter().chain(inline.iter()) {
        let read = scenario
            .download(harness.admin(), &written.track.address())
            .await
            .expect("read track back after handoff");
        assert_eq!(
            read,
            written.data,
            "track {} read back changed",
            written.track.address()
        );
    }

    wait_active(&scenario, turned).await;
    assert_every_group_synced(&scenario, turned).await;

    scenario
        .wait_epoch_change(turned.0, EPOCH_TIMEOUT)
        .await
        .expect("epoch advances cleanly after handoff");

    harness.stop_all().await.expect("stop runtimes");
}

/// Build and start the cluster with four live groups and only genesis nodes running
async fn start_cluster() -> SimnetHarness {
    let mut harness = SimnetBuilder::new()
        .network(THREE_OF_FOUR, TrustModel::Trusted)
        .node_count(NODE_COUNT)
        .runtime_mode(NodeRuntimeMode::Full)
        .file_log(true)
        .build()
        .expect("build harness");

    let all: Vec<usize> = (0..NODE_COUNT).collect();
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
            .stake_node(BIG_STANDBY, BIG_STANDBY_STAKE)
            .await
            .expect("stake big standby");
        scenario
            .stake_node(SMALL_STANDBY, SMALL_STANDBY_STAKE)
            .await
            .expect("stake small standby");
        scenario
            .stake_node(FILL_NODE, FILL_STAKE)
            .await
            .expect("stake fill node");
        scenario
            .set_spool_groups_many(&all, GROUPS)
            .await
            .expect("set spool group preferences");
        scenario
            .set_committee_size_many(&all, NODE_COUNT as u64)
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
        .expect("four-group epoch active");
    harness
        .scenario()
        .wait_nodes_active(&genesis, ACTIVE_TIMEOUT)
        .await
        .expect("genesis nodes active across all groups");

    harness
}

/// Write one certified coded track and one certified inline track into each live group
async fn write_tracks_per_group(
    harness: &SimnetHarness,
) -> (Vec<WrittenTrack>, Vec<WrittenTrack>) {
    let sdk = harness.scenario().sdk(harness.admin());
    let tape_key = TapeKey::generate_ed25519().expect("tape key");
    sdk.reserve(&tape_key, StorageUnits::mb(8), LEASE_EPOCHS)
        .await
        .expect("reserve tape");

    let fold = GroupFold::new(GROUPS).expect("live group fold");
    let mut coded_by_group: Vec<Option<WrittenTrack>> = (0..GROUPS).map(|_| None).collect();
    for attempt in 0..MAX_UPLOAD_ATTEMPTS {
        let data = payload(CODED_BYTES, attempt);
        let track = sdk
            .write_track(&tape_key, &data)
            .await
            .expect("write coded track");
        assert!(track.is_coded(), "track should be coded");
        assert!(
            track.is_registered() || track.is_certified(),
            "coded track should be registered or certified"
        );

        let slot = fold.live_group(track.group).as_usize();
        if coded_by_group[slot].is_none() {
            wait_full_group(harness, &track).await;
            coded_by_group[slot] = Some(WrittenTrack { track, data });
        }
        if coded_by_group.iter().all(|entry| entry.is_some()) {
            break;
        }
    }
    assert!(
        coded_by_group.iter().all(|entry| entry.is_some()),
        "coded uploads never covered all {GROUPS} live groups"
    );

    let mut inline_by_group: Vec<Option<WrittenTrack>> = (0..GROUPS).map(|_| None).collect();
    for attempt in 0..MAX_UPLOAD_ATTEMPTS {
        let data = payload(MAX_INLINE_WRITE, attempt + 100);
        let track = sdk
            .write_inline(&tape_key, &data)
            .await
            .expect("write inline track");
        assert!(track.is_inline(), "track should be inline");
        assert!(track.is_certified(), "inline track should certify");

        let slot = fold.live_group(track.group).as_usize();
        if inline_by_group[slot].is_none() {
            inline_by_group[slot] = Some(WrittenTrack { track, data });
        }
        if inline_by_group.iter().all(|entry| entry.is_some()) {
            break;
        }
    }
    assert!(
        inline_by_group.iter().all(|entry| entry.is_some()),
        "inline uploads never covered all {GROUPS} live groups"
    );

    let mut coded = Vec::with_capacity(GROUPS as usize);
    for entry in coded_by_group {
        coded.push(entry.expect("covered coded group"));
    }
    let mut inline = Vec::with_capacity(GROUPS as usize);
    for entry in inline_by_group {
        inline.push(entry.expect("covered inline group"));
    }

    (coded, inline)
}

/// Advance into the voting epoch, boot the standbys and fill node, and wait
/// until every running node sees them active in N+1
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
        .expect("start standby and fill runtimes");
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
        .wait_next_joined(NODE_COUNT, ACTIVE_TIMEOUT)
        .await
        .expect("every node joined N+1");
    wait_active_in_next(harness, extra).await;

    vote_epoch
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

/// Wait until the standby holds its slice for every coded track of A's spools
async fn wait_standby_warmed(
    harness: &SimnetHarness,
    standby: usize,
    coded: &[WrittenTrack],
    positions: &[(GroupIndex, usize, SpoolIndex)],
) {
    for &(group, position, _) in positions {
        let track = &coded[group.as_usize()].track;
        let stored_spool = track.group.spool_at(position);
        wait_node_slice(harness, standby, stored_spool, track.address()).await;
    }
}

/// Verify the larger standby took groups 0 and 1, the smaller took group 2,
/// the normal fill took group 3, and every other holder stayed put
async fn assert_turn_assignment(
    harness: &SimnetHarness,
    vote_epoch: EpochNumber,
    before: &[Vec<usize>],
    positions: &[(GroupIndex, usize, SpoolIndex)],
) {
    let turned = vote_epoch.next();
    let after = all_group_owners(harness, turned).await;
    let replacements = [BIG_STANDBY, BIG_STANDBY, SMALL_STANDBY, FILL_NODE];

    for &(group, target_position, _) in positions {
        let group_index = group.as_usize();
        for position in 0..GROUP_SIZE {
            let expected = if position == target_position {
                replacements[group_index]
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
        .read_seat(TARGET_NODE, turned)
        .await
        .expect("read evicted seat");
    assert!(evicted_seat.is_none(), "evicted node should hold no seat in N+1");

    let expected_spools = [
        (BIG_STANDBY, 2u64),
        (SMALL_STANDBY, 1u64),
        (FILL_NODE, 1u64),
        (1usize, GROUPS),
        (2usize, GROUPS),
        (3usize, GROUPS),
    ];
    for (node, expected) in expected_spools {
        let seat = scenario
            .read_seat(node, turned)
            .await
            .expect("read node seat")
            .expect("node joined N+1");
        assert_eq!(
            seat.spools, expected,
            "node {node} should hold {expected} spools in N+1"
        );
    }
}

/// Wait until the fill node's owner history points group 3's evicted position
/// at the larger standby in epoch N and clears the evicted node from N-1
async fn wait_handoff_owners(
    harness: &SimnetHarness,
    node: usize,
    vote_epoch: EpochNumber,
    position: usize,
) {
    let big_standby = Address::from(harness.scenario().node_address(BIG_STANDBY));
    let group = GroupFold::new(GROUPS)
        .expect("live group fold")
        .virtual_group(GroupIndex(3))
        .expect("virtual group for group 3");
    let store = &harness.node(node).expect("fill node").context().store;
    let deadline = Instant::now() + ACTIVE_TIMEOUT;

    loop {
        let closed_owners = store
            .get_owners(vote_epoch, group, THREE_OF_FOUR)
            .expect("read closed epoch owners");
        if closed_owners
            .as_ref()
            .is_some_and(|owners| owners[position] == big_standby)
        {
            let earlier_owners = store
                .get_owners(vote_epoch.prev(), group, THREE_OF_FOUR)
                .expect("read earlier epoch owners");
            if let Some(owners) = earlier_owners {
                assert_eq!(
                    owners[position],
                    Address::default(),
                    "evicted node should be cleared from earlier kept epochs"
                );
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fill node owner history never pointed group 3 position {position} at the standby"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Verify every live group reached the synced threshold in N+1
async fn assert_every_group_synced(scenario: &SimnetScenario<'_>, epoch: EpochNumber) {
    let thresholds = scenario
        .read_system()
        .await
        .expect("read system")
        .thresholds()
        .expect("system thresholds");

    for group_index in 0..GROUPS {
        let group = scenario
            .read_group(epoch, GroupIndex(group_index))
            .await
            .expect("read group in N+1");
        let synced = group.synced.count_ones() as u64;
        assert!(
            synced >= thresholds.synced,
            "group {group_index} synced {synced} spools, below threshold {}",
            thresholds.synced
        );
    }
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
        assert!(Instant::now() < deadline, "standbys and fill never became active in N+1");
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

async fn wait_inline(harness: &SimnetHarness, node: usize, written: &WrittenTrack) {
    let ctx = harness.node(node).expect("node").context();
    let expected = Some(BlobData::Inline(written.data.clone()));
    let deadline = Instant::now() + SLICE_TIMEOUT;
    loop {
        let held = ctx
            .store
            .get_track_data(written.track.address())
            .expect("read track data");
        if held == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} lacks the inline payload of {}",
            written.track.address()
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

async fn wait_active(scenario: &SimnetScenario<'_>, epoch: EpochNumber) {
    let deadline = Instant::now() + EPOCH_TIMEOUT;
    loop {
        let account = scenario.read_epoch_at(epoch).await.expect("read epoch");
        if account.state.phase() >= Some(EpochPhase::Active) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "epoch {} never reached Active",
            epoch.0
        );
        tokio::time::sleep(POLL).await;
    }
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
