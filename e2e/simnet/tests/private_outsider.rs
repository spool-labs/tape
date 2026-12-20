use std::time::{Duration, Instant};

use reqwest::StatusCode;
use tape_api::program::tapedrive::TrackAddress;
use tape_chain_harness::TEST_MAX_EPOCH_DURATION;
use tape_core::encoding::{ErasureCode, RSParams};
use tape_core::spooler::VirtualGroup;
use tape_core::thresholds::TrustModel;
use tape_core::track::types::{CompressedTrack, TrackFlags};
use tape_core::types::{BasisPoints, ContentType, StorageUnits};
use tape_crypto::address::Address;
use tape_e2e_simnet::{NodeRuntimeMode, SimnetBuilder, SimnetHarness, run_simnet_test};
use tape_protocol::api::{ApiError, GetSliceReq, SyncSlicesReq, SyncSlicesRes, SYNC_MAX_BYTES};
use tape_protocol::Api;
use tape_sdk::keys::tape_key::TapeKey;
use tape_sdk::config::WriteOptions;

/// A group of four spools, so a committee of five leaves one member with no spool in it
const PROFILE: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
const TARGET_GROUPS: u64 = 1;
const STAKE: u64 = 1_000;
/// The tape stays reserved through every epoch the test runs into
const RESERVE_EPOCHS: u64 = 32;
/// Both tracks are coded, and their slices fit one sync answer
const TRACK_BYTES: usize = 256 * 1024;
/// The group's first spool, which the asked node holds
const POSITION: usize = 0;

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);
const ACTIVE_TIMEOUT: Duration = Duration::from_secs(60);
const SLICE_TIMEOUT: Duration = Duration::from_secs(120);
const EPOCH_TIMEOUT: Duration = Duration::from_secs(TEST_MAX_EPOCH_DURATION.0 * 5);

// a committee member with no spool in a private track's group gets none of its slices, by sync or by read, and a peer in the group gets them
#[test]
fn private_outsider() {
    run_simnet_test(private_outsider_inner);
}

async fn private_outsider_inner() {
    let node_count = usize::from(PROFILE.n()) + 1;
    let mut harness = start_cluster(node_count).await;

    let scenario = harness.scenario();
    let owner = scenario.sdk(harness.admin());
    let bucket = TapeKey::generate_ed25519().expect("tape key");
    owner
        .reserve(&bucket, StorageUnits::mb(2), RESERVE_EPOCHS)
        .await
        .expect("reserve bucket tape");
    let writer = scenario.sdk(harness.admin()).with_write_options(WriteOptions {
        flags: TrackFlags::PRIVATE,
        ..WriteOptions::default()
    });

    // the public track shows that the same calls are answered when no private gate stands in the way
    let data = vec![0x5Au8; TRACK_BYTES];
    let public = owner
        .write_named_track(&bucket, "public.bin", ContentType::Unknown, &data)
        .await
        .expect("public write");
    let private = writer
        .write_named_track(&bucket, "private.bin", ContentType::Unknown, &data)
        .await
        .expect("private write");
    assert!(private.is_private() && private.is_coded(), "the private write should be coded");
    wait_full_group(&harness, &public).await;
    wait_full_group(&harness, &private).await;

    let holders = owners(&harness, private.group).await;
    let mut outsider = None;
    for index in 0..node_count {
        if !holders.contains(&index) {
            outsider = Some(index);
        }
    }
    let outsider = outsider.expect("one committee member should hold no spool of the group");
    let holder = Address::from(scenario.node_address(holders[POSITION]));
    let peer_api = harness.nodes()[holders[POSITION + 1]].context().api.clone();
    let outsider_api = harness.nodes()[outsider].context().api.clone();

    // A member with no spool is a committee peer through the next epoch's
    // active set, which every epoch's joins build again.
    let member = Address::from(scenario.node_address(outsider));
    let asked = harness.nodes()[holders[POSITION]].context();
    let deadline = Instant::now() + EPOCH_TIMEOUT;
    while !asked.state().next_joined.is_active(member) {
        assert!(Instant::now() < deadline, "the outsider never joined the next epoch");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let system = scenario.read_system().await.expect("read system");
    let live_group = system.live_group(private.group).expect("live group");
    let sync = SyncSlicesReq {
        spool_index: live_group.spool_at(POSITION),
        live_groups: system.live_group_count,
        tracks: vec![public.address(), private.address()],
        max_bytes: SYNC_MAX_BYTES,
    };
    let to_peer = peer_api
        .sync_slices(holder, &sync)
        .await
        .expect("sync for a peer in the group");
    let to_outsider = outsider_api
        .sync_slices(holder, &sync)
        .await
        .expect("sync for a member outside the group");
    assert_eq!(
        synced(&to_peer),
        [public.address(), private.address()],
        "a peer in the group should get both slices"
    );
    assert_eq!(
        synced(&to_outsider),
        [public.address()],
        "a member outside the group should get the public slice alone"
    );
    assert_eq!(to_outsider.missing, [private.address()], "the private slice should come back as missing");

    let read_private = GetSliceReq {
        track: private.address(),
        spool: private.group.spool_at(POSITION),
    };
    let read_public = GetSliceReq {
        track: public.address(),
        spool: public.group.spool_at(POSITION),
    };
    peer_api
        .get_slice(holder, &read_private)
        .await
        .expect("a peer in the group should read the private slice");
    outsider_api
        .get_slice(holder, &read_public)
        .await
        .expect("a member outside the group should read the public slice");
    let refused = outsider_api.get_slice(holder, &read_private).await;
    assert!(is_refused(&refused), "a member outside the group should be refused the private slice: {refused:?}");

    harness.stop_all().await.expect("stop runtimes");
}

/// Start a trusted cluster on one group, with every node in the active set
async fn start_cluster(node_count: usize) -> SimnetHarness {
    let mut harness = SimnetBuilder::new()
        .network(PROFILE, TrustModel::Trusted)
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
        scenario
            .set_spool_groups_many(&all, TARGET_GROUPS)
            .await
            .expect("set spool group preferences");
        // Genesis seats one node per spool. The last node joins from epoch 2
        // on and is in the active set once the voted size is the cap.
        scenario
            .set_committee_size_many(&all, node_count as u64)
            .await
            .expect("set committee size preferences");
        scenario.start_network().await.expect("start network");
    }

    harness
        .start_all_with_retry(3, Duration::from_millis(200))
        .await
        .expect("start runtimes");

    let scenario = harness.scenario();
    scenario
        .wait_nodes_healthy(HEALTH_TIMEOUT)
        .await
        .expect("nodes healthy");
    scenario
        .wait_committee_size(node_count, EPOCH_TIMEOUT * 2)
        .await
        .expect("every node in the active set");
    // The one group has no spool for the last member, which stands by.
    let holders = owners(&harness, VirtualGroup(0)).await;
    scenario
        .wait_nodes_active(&holders, ACTIVE_TIMEOUT)
        .await
        .expect("every owner active");

    harness
}

/// The nodes that hold a virtual group's spools this epoch, in spool order
async fn owners(harness: &SimnetHarness, group: VirtualGroup) -> Vec<usize> {
    let scenario = harness.scenario();
    let system = scenario.read_system().await.expect("read system");
    let live_group = system.live_group(group).expect("live group");
    let account = scenario
        .read_group(system.current_epoch, live_group)
        .await
        .expect("read group");
    let group_size = usize::from(harness.config().profile.n());

    let mut owners = Vec::with_capacity(group_size);
    for spool in &account.spools[..group_size] {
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

/// Wait until every current owner of the track's group holds its slice
async fn wait_full_group(harness: &SimnetHarness, track: &CompressedTrack) {
    let group_size = usize::from(harness.config().profile.n());
    let deadline = Instant::now() + SLICE_TIMEOUT;
    loop {
        let held = harness
            .scenario()
            .count_current_owner_slices(&track.address(), track.group)
            .await
            .expect("count slices");
        if held == group_size {
            return;
        }

        assert!(Instant::now() < deadline, "{held} of {group_size} owners hold their slice");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The tracks a sync answer carries a slice of, in answer order
fn synced(answer: &SyncSlicesRes) -> Vec<Address> {
    let mut tracks = Vec::with_capacity(answer.entries.len());
    for entry in &answer.entries {
        tracks.push(Address::new(entry.track_address));
    }

    tracks
}

/// Whether a slice read failed because the node refused the caller
fn is_refused<Value>(read: &Result<Value, ApiError>) -> bool {
    let Err(ApiError::ServerError { status, .. }) = read else {
        return false;
    };

    *status == StatusCode::FORBIDDEN.as_u16()
}
