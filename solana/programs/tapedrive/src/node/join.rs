use tape_solana::*;
use tape_api::program::prelude::*;
use tape_api::event::NodeJoinedCommittee;

pub fn process_join_committee(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = JoinCommittee::try_from_bytes(data)?;
    let [
        fee_payer_info,
        authority_info,
        system_info,
        curr_epoch_info,
        next_epoch_info,
        node_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    authority_info
        .is_signer()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let curr = system.current_epoch;
    let next = curr.next();

    let curr_epoch = curr_epoch_info
        .is_epoch(curr)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    // Joins close at the commit, so the next epoch's nodes are fixed while its
    // assignment is built. Epoch 0 stays in Unknown: StageGenesisNode is the
    // only way into epoch 1.
    let phase = curr_epoch.state.phase;
    if phase == EpochPhase::Unknown as u64 || phase >= EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    let next_epoch = next_epoch_info
        .is_writable()?
        .is_epoch(next)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if next_epoch.id != next {
        return Err(TapeError::BadEpochId.into());
    }

    let node = node_info
        .is_writable()?
        .as_account_mut::<Node>(&tapedrive::ID)?;

    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    if node.kind() != Some(NodeKind::Storage) {
        return Err(TapeError::NotStorageNode.into());
    }

    let stake = node.pool.stake;
    if stake.is_zero() {
        return Err(TapeError::NotStaked.into());
    }

    let node_address: Address = (*node_info.key).into();

    // A node that joined the current epoch must have advanced its pool through
    // the previous epoch before it joins again. A join never marks the current
    // epoch as claimed, since its rewards are claimable only in the next epoch.
    if node.get_seat(curr).is_some() && node.latest_advance_epoch < curr.prev() {
        return Err(TapeError::NodeStale.into());
    }

    // A node evicted from (or suspended through) the target epoch cannot join it.
    if next <= node.suspended_until {
        return Err(TapeError::NodeSuspended.into());
    }

    // A second join for the same epoch is refused, so a node is counted once.
    if node.get_seat(next).is_some() {
        return Err(TapeError::AlreadyJoined.into());
    }

    node.set_seat(Seat::new(next, stake));

    next_epoch.joined_count = next_epoch
        .joined_count
        .checked_add(1)
        .ok_or(ProgramError::ArithmeticOverflow)?;

    next_epoch.joined_stake = next_epoch
        .joined_stake
        .checked_add(stake)
        .ok_or(ProgramError::ArithmeticOverflow)?;

    NodeJoinedCommittee {
        node: node_address,
        stake,
        vote_authority: node.metadata.vote_authority,
        preferences: node.preferences,
        activation_epoch: next,
    }.emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    const CURR: EpochNumber = EpochNumber(42);
    const NEXT: EpochNumber = EpochNumber(43);
    const STAKE: Coin<TAPE> = TAPE(1_000);
    const JOINED_COUNT: u64 = 2;
    const JOINED_STAKE: Coin<TAPE> = TAPE(5_600);

    fn epoch_in_phase(epoch: EpochNumber, phase: EpochPhase) -> Epoch {
        Epoch {
            id: epoch,
            state: EpochState {
                phase: phase as u64,
                ..EpochState::zeroed()
            },
            ..Epoch::zeroed()
        }
    }

    // a staked storage node that advanced its pool through the previous epoch
    fn staked_node(authority: Pubkey) -> Node {
        Node {
            authority: authority.into(),
            pool: StakingPool {
                stake: STAKE,
                shares: ShareAmount(STAKE.0),
                ..StakingPool::zeroed()
            },
            latest_advance_epoch: CURR.prev(),
            preferences: NodePreferences {
                storage_price: TAPE(10),
                network_capacity: StorageUnits::mb(1_000_000),
                burn_fee_bps: BasisPoints(1_000),
                subsidy_decay_bps: DEFAULT_SUBSIDY_DECAY_BPS,
                epoch_duration: TEST_EPOCH_DURATION,
                max_reservation_epochs: 520,
                challenge_cadence: TEST_CHALLENGE_CADENCE,
                ..NodePreferences::zeroed()
            },
            ..Node::zeroed()
        }
    }

    // the next epoch as two earlier joins left it
    fn next_epoch() -> Epoch {
        Epoch {
            id: NEXT,
            joined_count: JOINED_COUNT,
            joined_stake: JOINED_STAKE,
            ..Epoch::zeroed()
        }
    }

    // sends one join in the given phase, runs the checks on the outcome and
    // returns the join events it emitted
    fn join_case(
        authority: Pubkey,
        node: Node,
        phase: EpochPhase,
        checks: &[Check],
    ) -> Vec<Vec<u8>> {
        let fee_payer = Pubkey::new_unique();

        let (node_address, _) = node_pda(authority.into());
        let (system_address, _) = system_pda();
        let (curr_epoch_address, _) = epoch_pda(CURR);
        let (next_epoch_address, _) = epoch_pda(NEXT);

        let instruction =
            build_join_committee_ix(fee_payer.into(), authority.into(), node_address, CURR);

        let system = System {
            current_epoch: CURR,
            committee_size: 128,
            ..System::zeroed()
        };
        let curr_epoch = epoch_in_phase(CURR, phase);

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(curr_epoch_address, curr_epoch.pack(), tapedrive::ID),
            pda(next_epoch_address, next_epoch().pack(), tapedrive::ID),
            pda(node_address, node.pack(), tapedrive::ID),
        ];

        let env = test_env();
        env.process_instruction(&instruction, &accounts, checks);

        env.events_of(EventType::NodeJoinedCommittee)
    }

    // expects the join to land: one seat for the next epoch, one more join on
    // its counters and one event with the node's stake and preferences
    fn joined_case(authority: Pubkey, node: Node, phase: EpochPhase) {
        let (node_address, _) = node_pda(authority.into());
        let (next_epoch_address, _) = epoch_pda(NEXT);

        let mut expected_node = node;
        expected_node.set_seat(Seat::new(NEXT, STAKE));

        let expected_epoch = Epoch {
            joined_count: JOINED_COUNT + 1,
            joined_stake: TAPE(JOINED_STAKE.0 + STAKE.0),
            ..next_epoch()
        };

        let events = join_case(
            authority,
            node,
            phase,
            &[
                Check::success(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(next_epoch_address))
                    .data(expected_epoch.pack().as_ref())
                    .build(),
            ],
        );

        assert_eq!(events.len(), 1);
        let event = NodeJoinedCommittee::try_from_bytes(&events[0]).expect("event bytes");
        assert_eq!(event.node, node_address);
        assert_eq!(event.stake, STAKE);
        assert_eq!(event.preferences, node.preferences);
        assert_eq!(event.activation_epoch, NEXT);
    }

    // a join writes the seat for the next epoch and adds to its counters
    #[test]
    fn join() {
        let authority = Pubkey::new_unique();
        let mut node = staked_node(authority);
        node.set_seat(Seat::new(CURR, STAKE));

        joined_case(authority, node, EpochPhase::Active);
    }

    // a join is open in every phase from Sync until the commit
    #[test]
    fn open_phases() {
        for phase in [EpochPhase::Sync, EpochPhase::Snapshot, EpochPhase::Active] {
            let authority = Pubkey::new_unique();

            joined_case(authority, staked_node(authority), phase);
        }
    }

    // a second join for the same epoch is refused, and the seat and the
    // counters stay as they were
    #[test]
    fn second_join() {
        let authority = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());
        let (next_epoch_address, _) = epoch_pda(NEXT);

        let mut node = staked_node(authority);
        node.set_seat(Seat::new(NEXT, TAPE(400)));

        let events = join_case(
            authority,
            node,
            EpochPhase::Active,
            &[
                Check::err(TapeError::AlreadyJoined.into()),
                Check::account(&Pubkey::from(node_address))
                    .data(node.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(next_epoch_address))
                    .data(next_epoch().pack().as_ref())
                    .build(),
            ],
        );

        assert!(events.is_empty());
    }

    // the join for the next epoch takes the oldest seat's place and leaves the
    // previous and the current epoch's seats alone
    #[test]
    fn keeps_seats() {
        let authority = Pubkey::new_unique();
        let (node_address, _) = node_pda(authority.into());

        let previous = Seat {
            spools: 3,
            assigned: StorageUnits::mb(300),
            blacklisted: StorageUnits::mb(1),
            ..Seat::new(CURR.prev(), TAPE(700))
        };
        let current = Seat { spools: 2, ..Seat::new(CURR, TAPE(800)) };
        let oldest = Seat { spools: 1, ..Seat::new(CURR.prev().prev(), TAPE(600)) };

        let mut node = staked_node(authority);
        node.set_seat(oldest);
        node.set_seat(previous);
        node.set_seat(current);

        let mut expected_node = node;
        expected_node.set_seat(Seat::new(NEXT, STAKE));
        assert_eq!(expected_node.get_seat(CURR.prev()), Some(previous));
        assert_eq!(expected_node.get_seat(CURR), Some(current));
        assert_eq!(expected_node.get_seat(CURR.prev().prev()), None);

        join_case(
            authority,
            node,
            EpochPhase::Active,
            &[
                Check::success(),
                Check::account(&Pubkey::from(node_address))
                    .data(expected_node.pack().as_ref())
                    .build(),
            ],
        );
    }

    // a node with no stake can't join
    #[test]
    fn zero_stake() {
        let authority = Pubkey::new_unique();
        let node = Node {
            pool: StakingPool::zeroed(),
            ..staked_node(authority)
        };

        join_case(
            authority,
            node,
            EpochPhase::Active,
            &[Check::err(TapeError::NotStaked.into())],
        );
    }

    // a staked gateway can't take a seat
    #[test]
    fn gateway() {
        let authority = Pubkey::new_unique();
        let node = Node {
            kind: NodeKind::Gateway.into(),
            ..staked_node(authority)
        };

        join_case(
            authority,
            node,
            EpochPhase::Active,
            &[Check::err(TapeError::NotStorageNode.into())],
        );
    }

    // joins are refused from the commit on, so the next epoch's nodes stay fixed
    #[test]
    fn closing() {
        for phase in [EpochPhase::Closing, EpochPhase::Completed] {
            let authority = Pubkey::new_unique();

            join_case(
                authority,
                staked_node(authority),
                phase,
                &[Check::err(TapeError::BadEpochState.into())],
            );
        }
    }

    // a join is refused in the Unknown phase, which epoch 0 never leaves
    #[test]
    fn unknown_phase() {
        let authority = Pubkey::new_unique();

        join_case(
            authority,
            staked_node(authority),
            EpochPhase::Unknown,
            &[Check::err(TapeError::BadEpochState.into())],
        );
    }

    // a node with a seat for the current epoch and a stale pool must advance
    // before it joins again
    #[test]
    fn stale() {
        let authority = Pubkey::new_unique();
        let mut node = Node {
            latest_advance_epoch: CURR.prev().prev(),
            ..staked_node(authority)
        };
        node.set_seat(Seat::new(CURR, STAKE));

        join_case(
            authority,
            node,
            EpochPhase::Active,
            &[Check::err(TapeError::NodeStale.into())],
        );
    }

    // a stale pool doesn't hold back a node with no seat for the current epoch
    #[test]
    fn stale_unseated() {
        let authority = Pubkey::new_unique();
        let mut node = Node {
            latest_advance_epoch: EpochNumber(7),
            ..staked_node(authority)
        };
        node.set_seat(Seat::new(CURR.prev(), STAKE));

        joined_case(authority, node, EpochPhase::Active);
    }

    // a node suspended through the target epoch can't join it
    #[test]
    fn suspended() {
        let authority = Pubkey::new_unique();
        let node = Node {
            suspended_until: NEXT,
            ..staked_node(authority)
        };

        join_case(
            authority,
            node,
            EpochPhase::Active,
            &[Check::err(TapeError::NodeSuspended.into())],
        );
    }

    // a suspension that ends before the target epoch lets the node join again
    #[test]
    fn cooldown() {
        let authority = Pubkey::new_unique();
        let node = Node {
            suspended_until: CURR,
            ..staked_node(authority)
        };

        joined_case(authority, node, EpochPhase::Active);
    }
}
