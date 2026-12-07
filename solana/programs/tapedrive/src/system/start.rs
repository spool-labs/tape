use tape_solana::*;
use tape_api::program::prelude::*;

use crate::track::helpers::slot_hash_seed;

pub fn process_start_network(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = StartNetwork::try_from_bytes(data)?;
    let [
        fee_payer_info,
        subsidy_authority_info,
        subsidy_authority_ata_info,
        system_info,
        archive_info,
        epoch_info,
        candidate_epoch_info,
        group_info,
        subsidy_info,
        subsidy_ata_info,
        token_program_info,
        system_program_info,
        rent_sysvar_info,
        slot_hashes_info,
        node_infos @ ..,
    ] = accounts
    else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    subsidy_authority_info
        .is_signer()?;

    let system = system_info
        .is_writable()?
        .is_system()?
        .as_account_mut::<System>(&tapedrive::ID)?;

    if system.current_epoch != EpochNumber(0) {
        return Err(TapeError::BadEpochState.into());
    }

    system_program_info
        .is_program(&system_program::ID)?;
    rent_sysvar_info
        .is_sysvar(&sysvar::rent::ID)?;
    token_program_info
        .is_program(&spl_token::ID)?;

    // Genesis seats one node on each spool of the first group, so the
    // committee has to be exactly as wide as a group.
    let committee_size = system.committee_size;
    if committee_size != u64::from(system.code()?.n()) {
        return Err(TapeError::InsufficientCommittee.into());
    }

    let spool_groups = system.target_group_count;
    if spool_groups == 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    let subsidy_amount = args.subsidy_amount;

    let epoch_duration = args.epoch_duration;
    let challenge_cadence = args.challenge_cadence;

    archive_info
        .is_writable()?
        .is_archive()?;

    let target = EpochNumber(1);
    let candidate = EpochNumber(2);
    let group_id = GroupIndex(0);

    let archive = archive_info
        .as_account_mut::<Archive>(&tapedrive::ID)?;

    archive.schedule.reset(target);
    let genesis_preferences = NodePreferences {
        network_capacity: archive.storage_capacity,
        storage_price: archive.storage_price,
        committee_size,
        spool_groups,
        burn_fee_bps: archive.burn_fee_bps,
        subsidy_decay_bps: archive.subsidy_decay_bps,
        access_threshold: TAPE(0),
        epoch_duration,
        spool_size: StorageUnits::zero(),
        max_reservation_epochs: archive.max_reservation_epochs,
        challenge_cadence,
        block_size: args.block_size,
        upload_window: args.upload_window,
        block_fee: args.block_fee,
    };

    if !genesis_preferences.is_within(&system.get_preference_bounds()?) {
        return Err(ProgramError::InvalidArgument);
    }

    subsidy_info
        .is_subsidy()?;

    subsidy_authority_ata_info
        .is_writable()?
        .as_token_account()?
        .assert(|t| t.owner() == *subsidy_authority_info.key)?
        .assert(|t| t.mint() == MINT_ADDRESS.into())?;

    subsidy_ata_info
        .is_writable()?
        .is_subsidy_ata()?
        .as_token_account()?
        .assert(|t| t.owner() == *subsidy_info.key)?
        .assert(|t| t.mint() == MINT_ADDRESS.into())?;

    if !subsidy_amount.is_zero() {
        transfer(
            subsidy_authority_info,
            subsidy_authority_ata_info,
            subsidy_ata_info,
            token_program_info,
            subsidy_amount.as_u64(),
        )?;
    }

    let epoch = epoch_info
        .is_writable()?
        .is_epoch(target)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if epoch.state.phase != EpochPhase::Unknown as u64 {
        return Err(TapeError::BadEpochState.into());
    }
    if epoch.id != target {
        return Err(TapeError::BadEpochId.into());
    }

    if epoch.total_groups != 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    if epoch.joined_count != committee_size {
        return Err(TapeError::InsufficientCommittee.into());
    }

    if node_infos.len() as u64 != committee_size {
        return Err(ProgramError::NotEnoughAccountKeys);
    }

    let candidate_epoch = candidate_epoch_info
        .is_writable()?
        .is_epoch(candidate)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if candidate_epoch.id != candidate {
        return Err(TapeError::BadEpochId.into());
    }
    if candidate_epoch.state.phase != EpochPhase::Unknown as u64 {
        return Err(TapeError::BadEpochState.into());
    }
    if candidate_epoch.total_groups != 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    let (group_address, bump) = group_pda(target, group_id);
    group_info
        .is_empty()?
        .is_writable()?
        .has_address(&group_address.into())?;

    create_program_account_with_bump::<Group>(
        group_info,
        system_program_info,
        fee_payer_info,
        &tapedrive::ID,
        &[GROUP, &target.pack(), &group_id.pack()],
        bump,
    )?;

    let group = group_info.as_account_mut::<Group>(&tapedrive::ID)?;
    group.id = group_id;
    group.epoch = target;

    // The first group lists the staged nodes by stake descending, then by
    // address ascending. A strict order makes the Node accounts distinct, and
    // as many distinct accounts as joins are every staged node.
    let mut previous_address: Option<Address> = None;
    let mut previous_stake = TAPE::zero();

    for (i, node_info) in node_infos.iter().enumerate() {
        let node_address: Address = (*node_info.key).into();

        let node = node_info
            .is_writable()?
            .as_account_mut::<Node>(&tapedrive::ID)?;

        group.spools[i] = Spool::new(
            node_address,
            node.metadata.vote_authority,
            node.metadata.network_address,
            node.metadata.network_tls,
        );

        let seat = node
            .get_seat_mut(target)
            .ok_or(TapeError::NoSeat)?;

        if let Some(previous_address) = previous_address {
            let is_tie = seat.stake == previous_stake;
            let is_after = seat.stake < previous_stake
                || (is_tie && node_address.as_bytes() > previous_address.as_bytes());

            if !is_after {
                return Err(TapeError::BadMember.into());
            }
        }

        previous_address = Some(node_address);
        previous_stake = seat.stake;

        seat.spools = 1;
    }

    epoch.total_groups = 1;
    epoch.total_assigned = StorageUnits::zero();
    epoch.active_count = epoch.joined_count;
    epoch.preferences = genesis_preferences;

    let clock = Clock::get()?;
    epoch.start_slot = SlotNumber(clock.slot);
    epoch.start_time = clock.unix_timestamp;
    epoch.nonce = slot_hash_seed(slot_hashes_info)?;

    // Epoch 1 starts by finalizing the epoch-0 snapshot. Epoch 0 contains the
    // bootstrap control-plane events that late joiners need after RPC history
    // has been pruned.
    epoch.state.phase = EpochPhase::Snapshot as u64;

    system.live_group_count = 1;
    system.current_epoch = target;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::Account;
    use tape_core::encoding::RSParams;
    use tape_core::types::network::NetworkAddress;
    use tape_core::types::tls::NetworkTlsPubkey;
    use tape_test::*;

    const TARGET: EpochNumber = EpochNumber(1);
    const CANDIDATE: EpochNumber = EpochNumber(2);
    const GROUP_ID: GroupIndex = GroupIndex(0);
    const STAKE_STEP: u64 = 100;
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
    const SLOT_HASH: Hash = Hash([0x5A; 32]);

    // A network start. The defaults stage one node per spool of the first
    // group and send their accounts in group order, each with less stake than
    // the one before. Each knob isolates one rule.
    struct Fixture {
        config: GenesisConfig,
        fee_payer: Pubkey,
        subsidy_authority: Pubkey,
        addresses: Vec<Address>,
        nodes: Vec<Node>,
        joined_count: u64,
    }

    impl Fixture {
        fn new(config: GenesisConfig) -> Self {
            let width = usize::from(config.profile.n());

            let mut addresses = Vec::with_capacity(width);
            let mut nodes = Vec::with_capacity(width);
            for position in 0..width {
                let stake = TAPE((width - position) as u64 * STAKE_STEP);
                addresses.push(Address::new([position as u8 + 1; 32]));
                nodes.push(staged_node(position, stake));
            }

            Self {
                config,
                fee_payer: Pubkey::new_unique(),
                subsidy_authority: Pubkey::new_unique(),
                addresses,
                nodes,
                joined_count: width as u64,
            }
        }

        fn system(&self) -> System {
            System {
                current_epoch: EpochNumber(0),
                committee_size: self.config.committee_size,
                target_group_count: self.config.spool_groups,
                min_epoch_duration: self.config.min_epoch_duration,
                max_epoch_duration: self.config.max_epoch_duration,
                profile: self.config.profile.into(),
                trust_model: self.config.trust_model.into(),
                ..System::zeroed()
            }
        }

        fn archive(&self) -> Archive {
            Archive {
                storage_capacity: self.config.storage_capacity,
                storage_price: self.config.storage_price,
                burn_fee_bps: self.config.burn_fee_bps,
                subsidy_decay_bps: self.config.subsidy_decay_bps,
                max_reservation_epochs: self.config.max_reservation_epochs,
                ..Archive::zeroed()
            }
        }

        // Epoch 1 as the stages left it.
        fn epoch(&self) -> Epoch {
            let mut joined_stake = 0;
            for node in &self.nodes {
                joined_stake += node.pool.stake.0;
            }

            Epoch {
                id: TARGET,
                joined_count: self.joined_count,
                joined_stake: TAPE(joined_stake),
                ..Epoch::zeroed()
            }
        }

        // Sends the start over the fixture's Node accounts and runs the checks.
        fn run(&self, env: &TestEnv, checks: &[Check]) {
            let instruction = build_start_network_ix(
                self.fee_payer.into(),
                self.subsidy_authority.into(),
                &self.config,
                &self.addresses,
            );

            let (subsidy_address, _) = subsidy_pda();
            let candidate_epoch = Epoch { id: CANDIDATE, ..Epoch::zeroed() };
            let subsidy_amount = self.config.subsidy_amount.as_u64();

            let mut accounts = vec![
                sol(self.fee_payer, 1_000_000_000),
                sol(self.subsidy_authority, 0),
                tape_test::ata(self.subsidy_authority, subsidy_amount),
                pda(system_pda().0, self.system().pack(), tapedrive::ID),
                pda(archive_pda().0, self.archive().pack(), tapedrive::ID),
                pda(epoch_pda(TARGET).0, self.epoch().pack(), tapedrive::ID),
                pda(epoch_pda(CANDIDATE).0, candidate_epoch.pack(), tapedrive::ID),
                empty(group_pda(TARGET, GROUP_ID).0),
                empty(subsidy_address),
                token(subsidy_ata().0, Pubkey::from(subsidy_address), 0),
                token_program(),
                system_program(),
                rent_sysvar(),
                slot_hashes_account(),
            ];

            let mut sent = Vec::with_capacity(self.addresses.len());
            for position in 0..self.addresses.len() {
                let key = Pubkey::from(self.addresses[position]);
                if !sent.contains(&key) {
                    sent.push(key);
                    accounts.push(pda(key, self.nodes[position].pack(), tapedrive::ID));
                }
            }

            env.process_instruction(&instruction, &accounts, checks);
        }

        // Expects the start to land: the first group filled from the Node
        // accounts in the order sent, one spool on every seat, and epoch 1
        // running on the genesis settings with every staged node a holder.
        fn lands(&self) {
            let env = test_env();
            let width = self.nodes.len();

            let (subsidy_address, _) = subsidy_pda();
            let subsidy_ata_key = Pubkey::from(subsidy_ata().0);
            let system_key = Pubkey::from(system_pda().0);
            let archive_key = Pubkey::from(archive_pda().0);
            let epoch_key = Pubkey::from(epoch_pda(TARGET).0);
            let group_key = Pubkey::from(group_pda(TARGET, GROUP_ID).0);

            let expected_system = System {
                current_epoch: TARGET,
                live_group_count: 1,
                ..self.system()
            }
            .pack();

            let expected_epoch = Epoch {
                total_groups: 1,
                total_assigned: StorageUnits::zero(),
                active_count: width as u64,
                preferences: NodePreferences::from(&self.config),
                start_slot: SlotNumber(env.slot()),
                start_time: env.now(),
                nonce: SLOT_HASH,
                state: EpochState {
                    phase: EpochPhase::Snapshot as u64,
                    ..EpochState::zeroed()
                },
                ..self.epoch()
            }
            .pack();

            let expected_archive = Archive {
                schedule: EpochSchedule::new_at(TARGET),
                ..self.archive()
            }
            .pack();

            let subsidy_amount = self.config.subsidy_amount.as_u64();
            let subsidy_owner = Pubkey::from(subsidy_address);
            let expected_subsidy = token(subsidy_ata_key, subsidy_owner, subsidy_amount).1.data;

            let mut expected_group = Group {
                id: GROUP_ID,
                epoch: TARGET,
                ..Group::zeroed()
            };
            let mut node_keys = Vec::with_capacity(width);
            let mut expected_nodes = Vec::with_capacity(width);
            for position in 0..width {
                let mut node = self.nodes[position];
                expected_group.spools[position] = Spool::new(
                    self.addresses[position],
                    node.metadata.vote_authority,
                    node.metadata.network_address,
                    node.metadata.network_tls,
                );

                node.get_seat_mut(TARGET).expect("seat").spools = 1;
                node_keys.push(Pubkey::from(self.addresses[position]));
                expected_nodes.push(node.pack());
            }
            let expected_group = expected_group.pack();

            let mut checks = vec![
                Check::success(),
                Check::account(&system_key).data(&expected_system).build(),
                Check::account(&epoch_key).data(&expected_epoch).build(),
                Check::account(&archive_key).data(&expected_archive).build(),
                Check::account(&subsidy_ata_key).data(&expected_subsidy).build(),
                Check::account(&group_key).data(&expected_group).build(),
            ];
            for position in 0..width {
                checks.push(
                    Check::account(&node_keys[position])
                        .data(&expected_nodes[position])
                        .build(),
                );
            }

            self.run(&env, &checks);
        }

        fn fails(&self, error: ProgramError) {
            self.run(&test_env(), &[Check::err(error)]);
        }
    }

    // a node with its own keys and address, staged into epoch 1 at `stake`
    fn staged_node(position: usize, stake: Coin<TAPE>) -> Node {
        let vote_authority: Address = Pubkey::new_unique().into();
        let mut node = Node {
            metadata: NodeMetadata {
                vote_authority,
                network_address: NetworkAddress::new_ipv4([10, 0, 0, position as u8 + 1], 9_000),
                network_tls: NetworkTlsPubkey::new_unique(),
                ..NodeMetadata::zeroed()
            },
            pool: StakingPool {
                stake,
                ..StakingPool::zeroed()
            },
            ..Node::zeroed()
        };
        node.set_seat(Seat::new(TARGET, stake));

        node
    }

    // the slot hashes sysvar with one entry, whose hash is SLOT_HASH
    fn slot_hashes_account() -> (Pubkey, Account) {
        let mut data = vec![0u8; 48];
        data[0] = 1;
        data[16..48].copy_from_slice(&SLOT_HASH.to_bytes());
        (sysvar::slot_hashes::ID, Account {
            lamports: 1,
            data,
            owner: sysvar::ID,
            executable: false,
            rent_epoch: 0,
        })
    }

    fn simnet() -> GenesisConfig {
        GenesisConfig {
            spool_groups: 50,
            subsidy_amount: TAPE(50),
            ..GenesisConfig::simnet()
        }
    }

    // genesis ends with the first group in stake order, every staged node
    // holding one spool, and the counters at n
    #[test]
    fn start() {
        Fixture::new(simnet()).lands();
    }

    // a trusted 3-of-4 cluster starts on four staged nodes, one per live spool
    #[test]
    fn custom_start() {
        let config = GenesisConfig::try_custom(NARROW, TrustModel::Trusted).expect("3 of 4");

        Fixture::new(GenesisConfig { subsidy_amount: TAPE(50), ..config }).lands();
    }

    // a committee wider than a group can't start, since genesis seats one node per spool
    #[test]
    fn wide_committee() {
        let config = GenesisConfig::try_custom(NARROW, TrustModel::Trusted).expect("3 of 4");
        let fixture = Fixture::new(GenesisConfig { committee_size: 5, ..config });

        fixture.fails(TapeError::InsufficientCommittee.into());
    }

    // a challenge cadence of zero is under the floor of one slot
    #[test]
    fn zero_cadence() {
        let fixture = Fixture::new(GenesisConfig { challenge_cadence: 0, ..simnet() });

        fixture.fails(ProgramError::InvalidArgument);
    }

    // an epoch duration outside the network's range is refused
    #[test]
    fn epoch_duration_range() {
        let config = simnet();
        let short = EpochDuration(config.min_epoch_duration.0 - 1);
        let long = EpochDuration(config.max_epoch_duration.0 + 1);

        Fixture::new(GenesisConfig { epoch_duration: short, ..config })
            .fails(ProgramError::InvalidArgument);
        Fixture::new(GenesisConfig { epoch_duration: long, ..config })
            .fails(ProgramError::InvalidArgument);
    }

    // nodes with equal stake are listed by address ascending
    #[test]
    fn stake_ties() {
        let mut fixture = Fixture::new(simnet());
        for node in &mut fixture.nodes {
            node.pool.stake = TAPE(STAKE_STEP);
            node.set_seat(Seat::new(TARGET, TAPE(STAKE_STEP)));
        }

        fixture.lands();

        fixture.addresses.swap(3, 4);
        fixture.nodes.swap(3, 4);

        fixture.fails(TapeError::BadMember.into());
    }

    // Node accounts sent out of stake order are refused
    #[test]
    fn wrong_order() {
        let mut fixture = Fixture::new(simnet());
        fixture.addresses.swap(3, 4);
        fixture.nodes.swap(3, 4);

        fixture.fails(TapeError::BadMember.into());
    }

    // one staged node sent twice can't stand in for another
    #[test]
    fn duplicate_node() {
        let mut fixture = Fixture::new(simnet());
        fixture.addresses[4] = fixture.addresses[3];
        fixture.nodes[4] = fixture.nodes[3];

        fixture.fails(TapeError::BadMember.into());
    }

    // a Node account that was never staged is refused
    #[test]
    fn unstaged_node() {
        let mut fixture = Fixture::new(simnet());
        fixture.nodes[2].clear_seat(TARGET);

        fixture.fails(TapeError::NoSeat.into());
    }

    // the network can't start with fewer staged nodes than a group has spools
    #[test]
    fn too_few_staged() {
        let mut fixture = Fixture::new(simnet());
        fixture.joined_count -= 1;

        fixture.fails(TapeError::InsufficientCommittee.into());
    }

    // every staged node's account has to be sent
    #[test]
    fn missing_node() {
        let mut fixture = Fixture::new(simnet());
        fixture.addresses.pop();
        fixture.nodes.pop();

        fixture.fails(ProgramError::NotEnoughAccountKeys);
    }
}
