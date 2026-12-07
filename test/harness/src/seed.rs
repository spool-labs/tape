use std::sync::Arc;

use anyhow::{anyhow, ensure, Context, Result};
use bytemuck::Zeroable;
use solana_keypair::Keypair;
use solana_program_option::COption;
use solana_program_pack::Pack;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use spl_token::state::{Account as TokenAccount, AccountState, Mint};
use tape_api::program::{MAX_SUPPLY, TOKEN_DECIMALS};
use tape_api::program::tapedrive::{
    archive_pda, blacklist_pda, epoch_pda, fee_vault_pda, group_pda, history_pda, node_pda,
    snapshot_tape_pda, system_pda, ARCHIVE_ADDRESS, ARCHIVE_ATA,
    SUBSIDY_ADDRESS, SUBSIDY_ATA,
};
use tape_api::program::token::{MINT_ADDRESS, TREASURY_ADDRESS};
use tape_api::state::{Archive, Epoch, FeeVault, Group, Node, System, Tape};
use tape_core::block::FEE_VAULT_COUNT;
use tape_core::encoding::ErasureCode;
use tape_core::spooler::GroupIndex;
use tape_core::staking::StakingPool;
use tape_core::system::{
    EpochPhase, EpochSchedule, EpochState, NodeMetadata, NodePreferences, Seat, Spool,
};
use tape_core::types::coin::TAPE;
use tape_core::types::{EpochNumber, NodeId, ShareAmount, StorageUnits};
use tape_crypto::{Address, Hash};
use tape_protocol::{EpochBundle, Joined, ProtocolState};

use crate::node::HarnessNode;
use crate::spec::{previous_epoch, HarnessNodeSpec, HarnessSpec};
use crate::{TEST_EPOCH_DURATION, TEST_MAX_EPOCH_DURATION, TEST_MIN_EPOCH_DURATION};

const DEFAULT_GROUP_SIZE: StorageUnits = StorageUnits(StorageUnits::GB);

pub struct SeedAccount {
    pub address: Pubkey,
    pub data: Vec<u8>,
}

pub struct SeededWorld {
    pub protocol_state: ProtocolState,
    pub system: SeedAccount,
    pub fee_vaults: Vec<SeedAccount>,
    pub epochs: Vec<SeedAccount>,
    pub groups: Vec<SeedAccount>,
    pub archive: SeedAccount,
    pub mint: SeedAccount,
    pub archive_ata: SeedAccount,
    pub subsidy_ata: SeedAccount,
    pub prev_snapshot_tape: Option<SeedAccount>,
    pub nodes: Vec<HarnessNode>,
    pub node_accounts: Vec<SeedAccount>,
    pub history_accounts: Vec<SeedAccount>,
    pub blacklist_accounts: Vec<SeedAccount>,
}

pub fn build_seeded_world(spec: &HarnessSpec) -> Result<SeededWorld> {
    let identities = build_identities(spec.nodes.len());

    let committee_size = committee_size(spec);
    let prev_epoch = previous_epoch(spec.epoch);
    let next_epoch = spec.epoch.next();
    let candidate_epoch = spec.epoch.saturating_add(EpochNumber(2));

    let prev = build_epoch_bundle(
        prev_epoch,
        &spec.prev_committee_nodes,
        spec.prev_group_count,
        spec,
        &identities,
    );
    let current = build_epoch_bundle(
        spec.epoch,
        &spec.current_committee_nodes,
        spec.current_group_count,
        spec,
        &identities,
    );
    // Until the assignment is finalized the next epoch has its joins and no group.
    let next_group_count = match spec.next_assignment_ready {
        true => spec.next_group_count,
        false => 0,
    };
    let next = build_epoch_bundle(
        next_epoch,
        &spec.next_committee_nodes,
        next_group_count,
        spec,
        &identities,
    );

    let system = System {
        current_epoch: spec.epoch,
        total_nodes: spec.nodes.len() as u64,
        committee_size,
        target_group_count: spec.next_group_count,
        live_group_count: spec.current_group_count,
        previous_group_count: spec.prev_group_count,
        min_epoch_duration: TEST_MIN_EPOCH_DURATION,
        max_epoch_duration: TEST_MAX_EPOCH_DURATION,
        profile: spec.profile.into(),
        trust_model: spec.trust_model.into(),
        close_grace_slots: spec.close_grace_slots,
    };

    let current_epoch_account = Epoch {
        id: spec.epoch,
        start_time: spec.last_epoch,
        state: spec.epoch_state(),
        nonce: Hash::default(),
        total_groups: spec.current_group_count,
        total_assigned: total_assigned(current.groups(), spec.profile),
        preferences: current_preferences(spec),
        ..current.epoch
    };

    let prev_epoch_account = Epoch {
        id: prev_epoch,
        state: epoch_state(EpochPhase::Completed),
        nonce: Hash::default(),
        total_groups: spec.prev_group_count,
        total_assigned: total_assigned(prev.groups(), spec.profile),
        ..prev.epoch
    };

    // The assignment vote writes the root and the settings together, so an
    // epoch with no assignment yet has no settings either.
    let next_epoch_account = match spec.next_assignment_ready {
        true => Epoch {
            assignment_hash: Hash::from([0x88; 32]),
            preferences: seeded_settings(spec, &system, &current, &identities)
                .context("seed the next epoch's settings")?,
            ..next.epoch
        },
        false => next.epoch,
    };

    let candidate_epoch_account = spec.candidate_ready.then(|| Epoch {
        id: candidate_epoch,
        state: epoch_state(EpochPhase::Unknown),
        ..Epoch::zeroed()
    });

    let archive = Archive {
        schedule: EpochSchedule::new_at(spec.epoch),
        ..Archive::zeroed()
    };

    let prev_snapshot_tape = if spec.seed_prev_snapshot_tape && spec.epoch > EpochNumber(1) {
        let (snapshot_address, _) = snapshot_tape_pda(prev_epoch);
        let tape = Tape::snapshot(prev_epoch);
        Some(SeedAccount {
            address: snapshot_address.into(),
            data: tape.pack(),
        })
    } else {
        None
    };

    let mut nodes = Vec::with_capacity(spec.nodes.len());
    let mut node_accounts = Vec::with_capacity(spec.nodes.len());
    let mut history_accounts = Vec::with_capacity(spec.nodes.len());
    let mut blacklist_accounts = Vec::with_capacity(spec.nodes.len());

    for (index, identity) in identities.iter().enumerate() {
        let node_spec = &spec.nodes[index];
        let node_id = NodeId(index as u64);
        let vote_authority = identity.vote_authority;
        let preferences = node_preferences(node_spec, committee_size, spec.next_group_count);

        let rate_span_start = node_spec.latest_advance_epoch.next().min(spec.epoch);

        let mut node = Node {
            id: node_id,
            authority: identity.authority.into(),
            metadata: NodeMetadata {
                vote_authority: vote_authority.into(),
                ..NodeMetadata::zeroed()
            },
            preferences,
            pool: StakingPool {
                shares: ShareAmount(node_spec.stake.as_u64()),
                stake: node_spec.stake,
                commission_rate: node_spec.commission_rate,
                ..StakingPool::zeroed()
            },
            registered_epoch: node_spec.registered_epoch,
            latest_sync_epoch: node_spec.latest_sync_epoch,
            latest_advance_epoch: node_spec.latest_advance_epoch,
            rate_span_start,
            ..Node::zeroed()
        };

        let seats = [
            seat_of(&prev, &spec.prev_committee_nodes, index, node_spec, identity),
            seat_of(&current, &spec.current_committee_nodes, index, node_spec, identity),
            seat_of(&next, &spec.next_committee_nodes, index, node_spec, identity),
        ];
        for seat in seats.into_iter().flatten() {
            node.set_seat(seat);
        }

        let (history_address, _) = history_pda(identity.node_address.into());
        let history_tape = Tape::history(node_id, node_spec.registered_epoch);

        let (blacklist_address, _) = blacklist_pda(identity.node_address.into());
        let blacklist_tape = Tape::blacklist(node_id, node_spec.registered_epoch);

        nodes.push(HarnessNode::new(
            index,
            node_id,
            identity.authority,
            identity.vote_authority,
            identity.node_address,
            identity.keypair.clone(),
            identity.vote_keypair.clone(),
        ));
        node_accounts.push(SeedAccount {
            address: identity.node_address,
            data: node.pack(),
        });
        history_accounts.push(SeedAccount {
            address: history_address.into(),
            data: history_tape.pack(),
        });
        blacklist_accounts.push(SeedAccount {
            address: blacklist_address.into(),
            data: blacklist_tape.pack(),
        });
    }

    let mut protocol_current = current.clone();
    protocol_current.epoch = current_epoch_account;

    let mut protocol_prev = prev.clone();
    protocol_prev.epoch = prev_epoch_account;

    let protocol_previous = if spec.epoch.is_zero() {
        None
    } else {
        Some(protocol_prev)
    };

    // A node that replayed the epoch's join events holds the same set.
    let mut protocol_state = ProtocolState::new(system, protocol_current);
    protocol_state.previous = protocol_previous;
    protocol_state.next_epoch = Some(next_epoch_account);
    protocol_state.candidate_epoch = candidate_epoch_account;
    for &index in &spec.next_committee_nodes {
        let node_spec = &spec.nodes[index];
        let joined = Joined {
            node: identities[index].node_address.into(),
            stake: node_spec.stake,
            preferences: node_preferences(node_spec, committee_size, spec.next_group_count),
        };
        protocol_state.apply_join(next_epoch, joined);
    }

    let mut epochs = vec![
        seed(epoch_pda(prev_epoch).0, prev_epoch_account.pack()),
        seed(epoch_pda(spec.epoch).0, current_epoch_account.pack()),
        seed(epoch_pda(next_epoch).0, next_epoch_account.pack()),
    ];
    if let Some(epoch) = candidate_epoch_account {
        epochs.push(seed(epoch_pda(candidate_epoch).0, epoch.pack()));
    }

    let fee_vaults = (0..FEE_VAULT_COUNT)
        .map(|vault_index| {
            seed(
                fee_vault_pda(vault_index).0,
                FeeVault { vault_index: u64::from(vault_index) }.pack(),
            )
        })
        .collect();

    Ok(SeededWorld {
        protocol_state,
        system: seed(system_pda().0, system.pack()),
        fee_vaults,
        epochs,
        groups: seed_groups(prev.groups())
            .into_iter()
            .chain(seed_groups(current.groups()))
            .chain(seed_groups(next.groups()))
            .collect(),
        archive: seed(archive_pda().0, archive.pack()),
        mint: seed_mint(),
        archive_ata: seed_token_account(ARCHIVE_ATA, ARCHIVE_ADDRESS, 0),
        subsidy_ata: seed_token_account(SUBSIDY_ATA, SUBSIDY_ADDRESS, 0),
        prev_snapshot_tape,
        nodes,
        node_accounts,
        history_accounts,
        blacklist_accounts,
    })
}

#[derive(Clone)]
struct NodeIdentity {
    authority: Pubkey,
    vote_authority: Pubkey,
    node_address: Pubkey,
    keypair: Arc<Keypair>,
    vote_keypair: Arc<Keypair>,
}

fn build_identities(count: usize) -> Vec<NodeIdentity> {
    (0..count)
        .map(|_| {
            let keypair = Arc::new(Keypair::new());
            let authority = keypair.pubkey();
            let vote_keypair = Arc::new(Keypair::new());
            let vote_authority = vote_keypair.pubkey();
            let (node_address, _) = node_pda(authority.into());
            NodeIdentity {
                authority,
                vote_authority,
                node_address: node_address.into(),
                keypair,
                vote_keypair,
            }
        })
        .collect()
}

fn build_epoch_bundle(
    epoch: EpochNumber,
    indices: &[usize],
    group_count: u64,
    spec: &HarnessSpec,
    identities: &[NodeIdentity],
) -> EpochBundle {
    let groups = groups_for_members(epoch, indices, identities, group_count, spec.profile);

    let mut joined_stake = TAPE(0);
    for &index in indices {
        joined_stake = joined_stake.saturating_add(spec.nodes[index].stake);
    }

    let mut bundle = EpochBundle::new(
        Epoch {
            id: epoch,
            total_groups: group_count,
            total_assigned: total_assigned(&groups, spec.profile),
            joined_count: indices.len() as u64,
            joined_stake,
            ..Epoch::zeroed()
        },
        groups,
    );
    bundle.epoch.active_count = bundle.holder_count() as u64;
    bundle
}

/// The seat a node holds for a seeded epoch, when it is one of the epoch's
/// committee nodes
///
/// The seat counts the node's spools and leaves `assigned` at zero.
fn seat_of(
    bundle: &EpochBundle,
    indices: &[usize],
    index: usize,
    node_spec: &HarnessNodeSpec,
    identity: &NodeIdentity,
) -> Option<Seat> {
    if !indices.contains(&index) {
        return None;
    }

    let mut seat = Seat::new(bundle.epoch.id, node_spec.stake);
    if let Some(holder) = bundle.find_holder(identity.node_address.into()) {
        seat.spools = holder.spools.0;
    }
    Some(seat)
}

fn groups_for_members(
    epoch: EpochNumber,
    indices: &[usize],
    identities: &[NodeIdentity],
    group_count: u64,
    profile: ErasureCode,
) -> Vec<Group> {
    if indices.is_empty() || group_count == 0 {
        return Vec::new();
    }

    // Spools at or past n stay zeroed, as the chain leaves them.
    let width = usize::from(profile.n());

    (0..group_count)
        .map(|group_number| {
            let group_id = GroupIndex(group_number);
            let mut group = Group {
                id: group_id,
                epoch,
                size: DEFAULT_GROUP_SIZE,
                ..Group::zeroed()
            };

            for position in 0..width {
                let member_idx = ((group_number as usize * width) + position) % indices.len();
                let node_index = indices[member_idx];
                let identity = &identities[node_index];
                // The seeded Node accounts carry no network address or TLS
                // key, and a group entry copies its Node account.
                group.spools[position] = Spool {
                    node: identity.node_address.into(),
                    vote_authority: identity.vote_authority.into(),
                    ..Spool::zeroed()
                };
            }

            group
        })
        .collect()
}

/// The settings a landed assignment vote wrote to the next epoch
///
/// The harness runs no tally. It seeds the preferences every voter asks for,
/// which is the tally's result when they all agree. A voter is a current
/// holder that joined the next epoch.
fn seeded_settings(
    spec: &HarnessSpec,
    system: &System,
    current: &EpochBundle,
    identities: &[NodeIdentity],
) -> Result<NodePreferences> {
    let mut settings = None;
    for &index in &spec.next_committee_nodes {
        if current.find_holder(identities[index].node_address.into()).is_none() {
            continue;
        }
        let preferences =
            node_preferences(&spec.nodes[index], system.committee_size, spec.next_group_count);
        if let Some(agreed) = settings {
            ensure!(
                agreed == preferences,
                "the voters ask for different settings, and the harness runs no tally"
            );
        }
        settings = Some(preferences);
    }

    let settings = settings.context("no current holder joined the next epoch")?;
    let bounds = system
        .get_preference_bounds()
        .map_err(|error| anyhow!("preference bounds: {error:?}"))?;
    ensure!(settings.is_within(&bounds), "the seeded settings are outside the bounds");
    Ok(settings)
}

// The current epoch's preferences carry the group count voted for the next one.
fn current_preferences(spec: &HarnessSpec) -> NodePreferences {
    NodePreferences {
        spool_groups: spec.next_group_count,
        ..NodePreferences::zeroed()
    }
}

fn node_preferences(
    spec: &HarnessNodeSpec,
    committee_size: u64,
    spool_groups: u64,
) -> NodePreferences {
    NodePreferences {
        network_capacity: spec.network_capacity,
        storage_price: spec.storage_price,
        committee_size,
        spool_groups,
        burn_fee_bps: spec.burn_fee_bps,
        subsidy_decay_bps: spec.subsidy_decay_bps,
        access_threshold: TAPE(0),
        epoch_duration: TEST_EPOCH_DURATION,
        spool_size: StorageUnits::zero(),
        max_reservation_epochs: spec.max_reservation_epochs,
        challenge_cadence: spec.challenge_cadence,
        block_size: spec.block_size,
        upload_window: spec.upload_window,
        block_fee: spec.block_fee,
    }
}

fn total_assigned(groups: &[Group], profile: ErasureCode) -> StorageUnits {
    let total_spools = groups.len().saturating_mul(usize::from(profile.n())) as u64;
    StorageUnits(DEFAULT_GROUP_SIZE.0.saturating_mul(total_spools))
}

// The cap leaves room for every seeded committee, so each one is an active set.
fn committee_size(spec: &HarnessSpec) -> u64 {
    let max_committee = spec
        .current_committee_nodes
        .len()
        .max(spec.prev_committee_nodes.len())
        .max(spec.next_committee_nodes.len())
        .max(usize::from(spec.profile.n()));
    max_committee as u64
}

fn epoch_state(phase: EpochPhase) -> EpochState {
    EpochState {
        phase: phase as u64,
        ..EpochState::zeroed()
    }
}

fn seed(address: Address, data: Vec<u8>) -> SeedAccount {
    SeedAccount {
        address: address.into(),
        data,
    }
}

fn seed_mint() -> SeedAccount {
    let state = Mint {
        mint_authority: COption::Some(TREASURY_ADDRESS.into()),
        supply: MAX_SUPPLY,
        decimals: TOKEN_DECIMALS,
        is_initialized: true,
        freeze_authority: COption::None,
    };
    let mut data = vec![0u8; Mint::LEN];
    Mint::pack(state, &mut data).expect("pack mint");
    seed(MINT_ADDRESS, data)
}

fn seed_token_account(address: Address, owner: Address, amount: u64) -> SeedAccount {
    let state = TokenAccount {
        mint: MINT_ADDRESS.into(),
        owner: owner.into(),
        amount,
        delegate: COption::None,
        state: AccountState::Initialized,
        is_native: COption::None,
        delegated_amount: 0,
        close_authority: COption::None,
    };
    let mut data = vec![0u8; TokenAccount::LEN];
    TokenAccount::pack(state, &mut data).expect("pack token account");
    seed(address, data)
}

fn seed_groups(groups: &[Group]) -> Vec<SeedAccount> {
    groups
        .iter()
        .map(|group| seed(group_pda(group.epoch, group.id).0, group.pack()))
        .collect()
}
