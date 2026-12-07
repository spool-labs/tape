use tape_solana::*;
use tape_api::program::prelude::*;
use tape_api::event::EpochAdvanced;

pub fn process_advance_epoch(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = AdvanceEpoch::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        archive_info,
        archive_ata_info,

        curr_epoch_info,
        next_epoch_info,
        candidate_epoch_info,

        subsidy_info,
        subsidy_ata_info,
        mint_info,
        token_program_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_writable()?
        .is_system()?
        .as_account_mut::<System>(&tapedrive::ID)?;

    let curr = system.current_epoch;
    let next = curr.next();
    let candidate = curr.saturating_add(EpochNumber(2));

    archive_info
        .is_writable()?
        .is_archive()?;

    let archive = archive_info.as_account_mut::<Archive>(&tapedrive::ID)?;

    archive_ata_info
        .is_writable()?
        .is_archive_ata()?
        .as_token_account()?
        .assert(|t| t.owner() == *archive_info.key)?
        .assert(|t| t.mint() == MINT_ADDRESS.into())?;

    subsidy_info
        .is_subsidy()?;

    let subsidy_account = subsidy_ata_info
        .is_writable()?
        .is_subsidy_ata()?
        .as_token_account()?;
    subsidy_account
        .assert(|t| t.owner() == *subsidy_info.key)?
        .assert(|t| t.mint() == MINT_ADDRESS.into())?;

    mint_info
        .is_mint()?;
    token_program_info
        .is_program(&spl_token::ID)?;

    let curr_epoch = curr_epoch_info
        .is_writable()?
        .is_epoch(curr)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    let next_epoch = next_epoch_info
        .is_writable()?
        .is_epoch(next)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if curr_epoch.id != curr {
        return Err(TapeError::BadEpochId.into());
    }
    if curr_epoch.state.phase != EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    if next_epoch.id != next {
        return Err(TapeError::BadEpochId.into());
    }
    if !next_epoch.has_assignment_hash() {
        return Err(TapeError::AssignmentIncomplete.into());
    }
    if next_epoch.total_groups != system.target_group_count {
        return Err(TapeError::AssignmentIncomplete.into());
    }

    // A node holds at most one spool per group, so a group needs n nodes.
    if next_epoch.joined_count < u64::from(system.code()?.n()) {
        return Err(TapeError::InsufficientCommittee.into());
    }

    let preferences = next_epoch.preferences;
    if !preferences.is_within(&system.get_preference_bounds()?) {
        return Err(TapeError::BadSettings.into());
    }

    if archive.schedule.current_epoch() != curr {
        return Err(TapeError::BadSchedule.into());
    }

    let target_epoch = candidate_epoch_info
        .is_epoch(candidate)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if target_epoch.id != candidate {
        return Err(TapeError::BadEpochId.into());
    }
    if target_epoch.state.phase != EpochPhase::Unknown as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    // The next epoch's active set was cut at the committee size in force
    // while its assignment was built, which the update below replaces.
    let committee_count = next_epoch.joined_count.min(system.committee_size);
    let total_stake = next_epoch.joined_stake;

    // Archive schedule and rewards rollover. Unspent reward dust from the
    // closing epoch carries into next epoch's pool.
    let epoch_usage = archive
        .schedule
        .advance_epoch()
        .map_err(|_| TapeError::BadSchedule)?;
    let leftover = archive.rewards_pool.saturating_sub(archive.rewards_paid);
    let subsidy_release = subsidy_release(subsidy_account.amount(), archive.subsidy_decay_bps)?;

    if !subsidy_release.is_zero() {
        transfer_signed_with_bump(
            subsidy_info,
            subsidy_ata_info,
            archive_ata_info,
            token_program_info,
            subsidy_release.as_u64(),
            &[SUBSIDY],
            SUBSIDY_BUMP,
        )?;
    }

    archive.rewards_pool = epoch_usage
        .paid()
        .saturating_add(subsidy_release)
        .saturating_add(leftover);
    archive.rewards_paid = TAPE::zero();
    archive.recent_usage = epoch_usage.reserved();
    archive.storage_capacity = preferences.network_capacity;
    archive.storage_price = preferences.storage_price;
    archive.burn_fee_bps = preferences.burn_fee_bps;
    archive.subsidy_decay_bps = preferences.subsidy_decay_bps;
    archive.max_reservation_epochs = preferences.max_reservation_epochs;

    // Light up the next epoch.
    let clock = Clock::get()?;
    next_epoch.start_slot = SlotNumber(clock.slot);
    next_epoch.start_time = clock.unix_timestamp;
    next_epoch.state.phase = EpochPhase::Sync as u64;

    // Mark the closing epoch completed.
    curr_epoch.state.phase = EpochPhase::Completed as u64;

    // Update system with new epoch and preferences.
    system.current_epoch = next;
    system.committee_size = preferences.committee_size;
    system.target_group_count = preferences.spool_groups;
    system.previous_group_count = system.live_group_count;
    system.live_group_count = next_epoch.total_groups;

    EpochAdvanced {
        old_epoch: curr,
        new_epoch: next,
        timestamp: clock.unix_timestamp,
        total_stake,
        committee_count,
        preferences,
        nonce: next_epoch.nonce,
        subsidy: subsidy_release,
    }.emit(event_info, program_info)?;

    Ok(())
}

fn subsidy_release(balance: u64, decay: BasisPoints) -> Result<Coin<TAPE>, ProgramError> {
    let raw = (balance as u128)
        .checked_mul(decay.as_u128())
        .ok_or(ProgramError::ArithmeticOverflow)?
        / BasisPoints::MAX as u128;

    if raw > u64::MAX as u128 {
        return Err(ProgramError::ArithmeticOverflow);
    }

    Ok(TAPE(raw as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    const COMMITTEE_SIZE: u64 = 128;
    const JOINED_COUNT: u64 = 20;
    const JOINED_STAKE: Coin<TAPE> = TAPE(20_000);
    const CURR: EpochNumber = EpochNumber(10);
    const NEXT: EpochNumber = EpochNumber(11);
    const TARGET: EpochNumber = EpochNumber(12);

    fn pref(capacity_mb: u64, price: u64, committee: u64, spool_groups: u64) -> NodePreferences {
        NodePreferences {
            network_capacity: StorageUnits::mb(capacity_mb),
            storage_price: TAPE(price),
            committee_size: committee,
            spool_groups,
            burn_fee_bps: BasisPoints(1_000),
            subsidy_decay_bps: DEFAULT_SUBSIDY_DECAY_BPS,
            access_threshold: TAPE(0),
            epoch_duration: TEST_EPOCH_DURATION,
            spool_size: StorageUnits::zero(),
            max_reservation_epochs: 520,
            challenge_cadence: TEST_CHALLENGE_CADENCE,
            block_size: DEFAULT_BLOCK_SIZE,
            upload_window: DEFAULT_UPLOAD_WINDOW,
            block_fee: DEFAULT_BLOCK_FEE,
        }
    }

    // the next epoch after its assignment vote landed and every group was
    // finalized
    fn next_epoch(total_groups: u64, joined_count: u64, prefs: NodePreferences) -> Epoch {
        Epoch {
            id: NEXT,
            total_groups,
            nonce: Hash([0x77u8; 32]),
            assignment_hash: Hash::from([0x88; 32]),
            joined_count,
            joined_stake: JOINED_STAKE,
            active_count: joined_count.min(COMMITTEE_SIZE),
            preferences: prefs,
            ..Epoch::zeroed()
        }
    }

    // the accounts of an advance out of a Closing epoch
    fn advance_accounts(
        fee_payer: Pubkey,
        system: System,
        archive: Archive,
        next_epoch: Epoch,
    ) -> Vec<(Pubkey, solana_account::Account)> {
        let (archive_address, _) = archive_pda();
        let (subsidy_address, _) = subsidy_pda();

        let curr_epoch = Epoch {
            id: CURR,
            state: EpochState {
                phase: EpochPhase::Closing as u64,
                ..EpochState::zeroed()
            },
            ..Epoch::zeroed()
        };
        let target_epoch = Epoch { id: TARGET, ..Epoch::zeroed() };

        vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(archive_address, archive.pack(), tapedrive::ID),
            token(archive_ata().0, Pubkey::from(archive_address), 0),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(NEXT).0, next_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(TARGET).0, target_epoch.pack(), tapedrive::ID),
            empty(subsidy_address),
            token(subsidy_ata().0, Pubkey::from(subsidy_address), 0),
            mint(0),
            token_program(),
        ]
    }

    // an advance completes the closing epoch, starts the next one, rolls the
    // rewards over and puts the voted settings into effect
    #[test]
    fn advance() {
        let fee_payer = Pubkey::new_unique();

        let (system_address, _) = system_pda();
        let (archive_address, _) = archive_pda();
        let (curr_epoch_address, _) = epoch_pda(CURR);
        let (next_epoch_address, _) = epoch_pda(NEXT);

        let env = test_env();
        let now = env.now();
        let slot = env.slot();

        let prefs = pref(2_048, 950, 256, 75);

        let system = System {
            current_epoch: CURR,
            committee_size: COMMITTEE_SIZE,
            target_group_count: 50,
            live_group_count: 50,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..permissionless_system()
        };

        let mut archive = Archive::zeroed();
        archive.schedule = EpochSchedule::new_at(CURR);
        archive.rewards_pool = TAPE(500);
        archive.rewards_paid = TAPE(300);

        let next_epoch_data = next_epoch(50, JOINED_COUNT, prefs);

        let instruction = build_advance_epoch_ix(fee_payer.into(), CURR);
        let accounts = advance_accounts(fee_payer, system, archive, next_epoch_data);

        let expected_system = System {
            current_epoch: NEXT,
            committee_size: 256,
            target_group_count: 75,
            live_group_count: 50,
            previous_group_count: 50,
            ..system
        };

        let expected_curr_epoch = Epoch {
            id: CURR,
            state: EpochState {
                phase: EpochPhase::Completed as u64,
                ..EpochState::zeroed()
            },
            ..Epoch::zeroed()
        };

        let expected_next_epoch = Epoch {
            start_slot: SlotNumber(slot),
            start_time: now,
            state: EpochState {
                phase: EpochPhase::Sync as u64,
                ..EpochState::zeroed()
            },
            ..next_epoch_data
        };

        // Rewards rollover: (500 - 300) leftover + 0 from a fresh schedule = 200.
        let expected_archive = Archive {
            rewards_pool: TAPE(200),
            rewards_paid: TAPE::zero(),
            recent_usage: StorageUnits::zero(),
            storage_capacity: StorageUnits::mb(2_048),
            storage_price: TAPE(950),
            burn_fee_bps: prefs.burn_fee_bps,
            subsidy_decay_bps: prefs.subsidy_decay_bps,
            max_reservation_epochs: prefs.max_reservation_epochs,
            schedule: {
                let mut s = archive.schedule;
                let _ = s.advance_epoch();
                s
            },
            ..archive
        };

        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(system_address))
                    .data(expected_system.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(curr_epoch_address))
                    .data(expected_curr_epoch.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(next_epoch_address))
                    .data(expected_next_epoch.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(archive_address))
                    .data(expected_archive.pack().as_ref())
                    .build(),
            ],
        );
    }

    // the event reports the joined stake, and every joined node as a member
    // while the joins stay within the committee size
    #[test]
    fn event_within_cap() {
        let event = advance_event(JOINED_COUNT);

        assert_eq!(event.old_epoch, CURR);
        assert_eq!(event.new_epoch, NEXT);
        assert_eq!(event.total_stake, JOINED_STAKE);
        assert_eq!(event.committee_count, JOINED_COUNT);
        assert_eq!(event.nonce, Hash([0x77u8; 32]));
    }

    // with more joins than seats in the active set, the event reports the
    // committee size in force before the advance replaced it
    #[test]
    fn event_past_cap() {
        let event = advance_event(COMMITTEE_SIZE + 9);

        assert_eq!(event.total_stake, JOINED_STAKE);
        assert_eq!(event.committee_count, COMMITTEE_SIZE);
        assert_eq!(event.preferences.committee_size, 64);
    }

    // advances into an epoch with `joined_count` joins and returns the event
    fn advance_event(joined_count: u64) -> EpochAdvanced {
        let fee_payer = Pubkey::new_unique();
        let system = System {
            current_epoch: CURR,
            committee_size: COMMITTEE_SIZE,
            target_group_count: 5,
            live_group_count: 5,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..permissionless_system()
        };
        let archive = Archive {
            schedule: EpochSchedule::new_at(CURR),
            ..Archive::zeroed()
        };
        let next_epoch_data = next_epoch(5, joined_count, pref(2_048, 950, 64, 5));

        let instruction = build_advance_epoch_ix(fee_payer.into(), CURR);
        let accounts = advance_accounts(fee_payer, system, archive, next_epoch_data);

        let env = test_env();
        env.process_instruction(&instruction, &accounts, &[Check::success()]);

        let events = env.events_of(EventType::EpochAdvanced);
        assert_eq!(events.len(), 1);

        *EpochAdvanced::try_from_bytes(&events[0]).expect("event bytes")
    }

    // a committee vote below the current size takes effect
    #[test]
    fn committee_shrinks() {
        let system = System {
            committee_size: 256,
            target_group_count: 75,
            live_group_count: 75,
            ..permissionless_system()
        };
        let expected = System {
            committee_size: 64,
            previous_group_count: 75,
            ..system
        };

        advance_case(system, 75, pref(2_048, 950, 64, 75), Ok(expected));
    }

    // the live count drops to the target the last advance set
    #[test]
    fn fewer_groups() {
        let system = System {
            committee_size: 64,
            target_group_count: 5,
            live_group_count: 10,
            ..permissionless_system()
        };
        let expected = System {
            live_group_count: 5,
            previous_group_count: 10,
            ..system
        };

        advance_case(system, 5, pref(2_048, 950, 64, 5), Ok(expected));
    }

    // the live count rises to the target the last advance set
    #[test]
    fn more_groups() {
        let system = System {
            committee_size: 64,
            target_group_count: 20,
            live_group_count: 5,
            previous_group_count: 10,
            ..permissionless_system()
        };
        let expected = System {
            live_group_count: 20,
            previous_group_count: 5,
            ..system
        };

        advance_case(system, 20, pref(2_048, 950, 64, 20), Ok(expected));
    }

    // settings with no groups are outside the bounds
    #[test]
    fn zero_groups() {
        let system = System {
            committee_size: 64,
            target_group_count: 5,
            live_group_count: 5,
            ..permissionless_system()
        };

        advance_case(system, 5, pref(2_048, 950, 64, 0), Err(TapeError::BadSettings.into()));
    }

    // a voted count past half the virtual groups is refused
    #[test]
    fn groups_past_cap() {
        let system = System {
            committee_size: 64,
            target_group_count: 5,
            live_group_count: 5,
            ..permissionless_system()
        };
        let at_cap = System {
            target_group_count: MAX_LIVE_GROUPS,
            previous_group_count: 5,
            ..system
        };

        advance_case(system, 5, pref(2_048, 950, 64, MAX_LIVE_GROUPS), Ok(at_cap));
        advance_case(
            system,
            5,
            pref(2_048, 950, 64, MAX_LIVE_GROUPS + 1),
            Err(TapeError::BadSettings.into()),
        );
    }

    // an epoch with fewer than n joins can't be advanced into
    #[test]
    fn too_few_joins() {
        let fee_payer = Pubkey::new_unique();
        let system = System {
            current_epoch: CURR,
            committee_size: 64,
            target_group_count: 5,
            live_group_count: 5,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..permissionless_system()
        };
        let archive = Archive {
            schedule: EpochSchedule::new_at(CURR),
            ..Archive::zeroed()
        };
        let next_epoch_data = next_epoch(5, JOINED_COUNT - 1, pref(2_048, 950, 64, 5));

        let instruction = build_advance_epoch_ix(fee_payer.into(), CURR);
        let accounts = advance_accounts(fee_payer, system, archive, next_epoch_data);

        test_env().process_instruction(
            &instruction,
            &accounts,
            &[Check::err(TapeError::InsufficientCommittee.into())],
        );
    }

    // advances into an epoch with `total_groups` finalized groups and the
    // given voted preferences, expecting the System's counts and sizes after
    fn advance_case(
        base: System,
        total_groups: u64,
        prefs: NodePreferences,
        expected: Result<System, ProgramError>,
    ) {
        let fee_payer = Pubkey::new_unique();
        let (system_address, _) = system_pda();

        let system = System {
            current_epoch: CURR,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..base
        };

        let archive = Archive {
            schedule: EpochSchedule::new_at(CURR),
            ..Archive::zeroed()
        };
        let next_epoch_data = next_epoch(total_groups, JOINED_COUNT, prefs);

        let instruction = build_advance_epoch_ix(fee_payer.into(), CURR);
        let accounts = advance_accounts(fee_payer, system, archive, next_epoch_data);

        let env = test_env();
        let expected = match expected {
            Ok(expected) => expected,
            Err(error) => {
                env.process_instruction(&instruction, &accounts, &[Check::err(error)]);
                return;
            }
        };

        let expected_system = System {
            current_epoch: NEXT,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..expected
        };

        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(system_address))
                    .data(expected_system.pack().as_ref())
                    .build(),
            ],
        );
    }
}
