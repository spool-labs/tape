//! The seeded world against the program and the state fetch
//!
//! The harness writes accounts by hand. These tests send real instructions at
//! them and fetch the state back, so a seed the program or the fetch reads
//! another way fails here.

use tape_api::instruction::{
    build_advance_epoch_ix, build_commit_epoch_ix, build_join_committee_ix,
};
use tape_chain_harness::ChainHarness;
use tape_core::system::EpochPhase;
use tape_core::types::{EpochNumber, SpoolCount};
use tape_crypto::ed25519::Keypair;
use tape_crypto::Address;
use tape_protocol::fetch::{fetch_state, fetch_state_speculative, EpochGuess};
use tape_rpc_client::RpcClient;
use rpc_litesvm::LiteSvmRpc;

const EPOCH: EpochNumber = EpochNumber(3);
const NODES: usize = 25;
const GROUP_SIZE: u64 = 20;
const SENDER: usize = 7;
const JOINER: usize = 24;

fn client(harness: &ChainHarness) -> RpcClient<LiteSvmRpc> {
    RpcClient::from_rpc(harness.rpc().clone())
}

fn signer(harness: &ChainHarness, index: usize) -> Keypair {
    Keypair::from_solana_keypair(harness.node(index).keypair()).expect("keypair")
}

fn address(harness: &ChainHarness, index: usize) -> Address {
    harness.node(index).node_address.into()
}

// the fetched state has the seeded groups, holders and epochs, and no join yet
#[tokio::test]
async fn fetched_state() {
    let harness = ChainHarness::builder()
        .nodes(NODES)
        .epoch(EPOCH)
        .prev_committee_size(20)
        .next_committee_size(22)
        .candidate_ready()
        .build()
        .await
        .expect("build harness");
    let seeded = harness.protocol_state();

    let state = fetch_state(&client(&harness)).await.expect("fetch state");

    assert_eq!(state.epoch(), EPOCH);
    assert_eq!(state.current.groups(), seeded.current.groups());
    assert_eq!(state.current.epoch, seeded.current.epoch);
    assert_eq!(state.current.holder_count(), 20);
    assert_eq!(
        state.find_holder(address(&harness, 0)).map(|holder| holder.spools),
        Some(SpoolCount(1)),
    );
    assert!(state.find_holder(address(&harness, 20)).is_none());

    let previous = state.previous.as_ref().expect("previous bundle");
    let seeded_previous = seeded.previous.as_ref().expect("seeded previous");
    assert_eq!(previous.groups(), seeded_previous.groups());
    assert_eq!(previous.epoch, seeded_previous.epoch);
    assert!(state.find_holder_prev(address(&harness, 0)).is_some());

    assert_eq!(state.next_epoch, seeded.next_epoch);
    assert_eq!(state.next_epoch.map(|epoch| epoch.joined_count), Some(22));
    assert_eq!(state.candidate_epoch, seeded.candidate_epoch);
    assert!(state.candidate_epoch.is_some());

    // The joins come from events, which no account read replaces.
    assert_eq!(state.next_joined.cap(), seeded.system.committee_size);
    assert!(state.next_joined.is_empty());
    assert_eq!(seeded.next_joined.len(), 22);

    // Each state the harness hands out has a joined set of its own.
    assert!(harness.protocol_state().next_joined.remove(address(&harness, 0)));
    assert_eq!(seeded.next_joined.len(), 22);
}

// a remembered epoch gives the same current bundle in one round trip, and a stale one is refetched
#[tokio::test]
async fn speculative_fetch() {
    let harness = ChainHarness::builder()
        .nodes(NODES)
        .epoch(EPOCH)
        .current_group_count(2)
        .build()
        .await
        .expect("build harness");
    let seeded = harness.protocol_state();
    let client = client(&harness);
    let right = EpochGuess { epoch: EPOCH, total_groups: 2 };
    let stale = EpochGuess { epoch: EpochNumber(2), total_groups: 1 };

    let guessed = fetch_state_speculative(&client, right).await.expect("guessed");
    let refetched = fetch_state_speculative(&client, stale).await.expect("refetched");

    for state in [guessed, refetched] {
        assert_eq!(state.epoch(), EPOCH);
        assert_eq!(state.current.groups(), seeded.current.groups());
        assert_eq!(state.current.holder_count(), 20);
        assert!(state.previous.is_none());
    }
}

// a join writes the node's seat and adds to the next epoch's counters
#[tokio::test]
async fn join() {
    let harness = ChainHarness::builder()
        .nodes(NODES)
        .epoch(EPOCH)
        .phase(EpochPhase::Active)
        .build()
        .await
        .expect("build harness");
    let client = client(&harness);
    let payer = signer(&harness, JOINER);
    let node = address(&harness, JOINER);
    let authority = harness.node(JOINER).authority.into();
    let ix = build_join_committee_ix(authority, authority, node, EPOCH);

    client.send_instructions(&payer, vec![ix]).await.expect("join");

    let account = client.get_node_by_address(&node).await.expect("node");
    let seat = account.get_seat(EPOCH.next()).expect("seat");
    let next = client.get_epoch(EPOCH.next()).await.expect("next epoch");
    assert_eq!(seat.stake, account.pool.stake);
    assert_eq!(seat.spools, 0);
    assert!(account.get_seat(EPOCH).is_none());
    assert_eq!(next.joined_count, 1);
    assert_eq!(next.joined_stake, seat.stake);
}

// the commit lands on a next epoch that n seeded nodes joined
#[tokio::test]
async fn commit() {
    let harness = ChainHarness::builder()
        .nodes(NODES)
        .epoch(EPOCH)
        .phase(EpochPhase::Active)
        .onchain_time_elapsed()
        .next_committee_size(GROUP_SIZE as usize)
        .build()
        .await
        .expect("build harness");
    let client = client(&harness);
    let payer = signer(&harness, SENDER);
    let fee_payer = harness.node(SENDER).authority.into();
    let ix = build_commit_epoch_ix(fee_payer, EPOCH);

    client.send_instructions(&payer, vec![ix]).await.expect("commit");

    let current = client.get_epoch(EPOCH).await.expect("current epoch");
    let next = client.get_epoch(EPOCH.next()).await.expect("next epoch");
    assert_eq!(current.state.phase(), Some(EpochPhase::Closing));
    assert_eq!(next.joined_count, GROUP_SIZE);
}

// the advance lands on a finalized next epoch, and the state fetched after it holds the new holders
#[tokio::test]
async fn advance() {
    let harness = ChainHarness::builder()
        .nodes(NODES)
        .epoch(EPOCH)
        .phase(EpochPhase::Closing)
        .next_committee_size(GROUP_SIZE as usize)
        .advance_ready()
        .build()
        .await
        .expect("build harness");
    let seeded = harness.protocol_state();
    let settings = seeded.next_epoch.expect("next epoch").preferences;
    let client = client(&harness);
    let payer = signer(&harness, SENDER);
    let fee_payer = harness.node(SENDER).authority.into();
    let ix = build_advance_epoch_ix(fee_payer, EPOCH);

    client.send_instructions(&payer, vec![ix]).await.expect("advance");

    let state = fetch_state(&client).await.expect("fetch state");
    assert_eq!(state.epoch(), EPOCH.next());
    assert_eq!(state.phase(), EpochPhase::Sync);
    assert_eq!(state.system.committee_size, settings.committee_size);
    assert_eq!(state.current.epoch.preferences, settings);
    assert_eq!(state.current.holder_count() as u64, GROUP_SIZE);
    assert_eq!(state.current.epoch.holder_count, GROUP_SIZE);
    let previous = state.previous.as_ref().expect("previous bundle");
    assert_eq!(previous.groups(), seeded.current.groups());
    assert!(state.next_joined.is_empty());
    assert_eq!(state.next_joined.cap(), settings.committee_size);
}
