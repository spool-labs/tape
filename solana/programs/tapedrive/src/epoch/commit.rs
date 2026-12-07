use tape_solana::*;
use tape_api::program::prelude::*;
use tape_api::event::EpochCommitted;

pub fn process_commit_epoch(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = CommitEpoch::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        curr_epoch_info,
        next_epoch_info,
        snapshot_tape_info,
        slot_hashes_info,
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
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let curr = system.current_epoch;
    let next = curr.next();
    let prev = curr.prev();

    let curr_epoch = curr_epoch_info
        .is_writable()?
        .is_epoch(curr)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if curr_epoch.id != curr {
        return Err(TapeError::BadEpochId.into());
    }

    if curr_epoch.state.phase != EpochPhase::Active as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    let now = Clock::get()?.unix_timestamp;
    let elapsed = now.saturating_sub(curr_epoch.start_time);
    if elapsed < curr_epoch.preferences.epoch_duration.0 as i64 {
        return Err(TapeError::TooSoon.into());
    }

    let next_epoch = next_epoch_info
        .is_writable()?
        .is_epoch(next)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    if next_epoch.id != next {
        return Err(TapeError::BadEpochId.into());
    }
    if next_epoch.state.phase != EpochPhase::Unknown as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    // A node holds at most one spool per group, so a group needs n nodes.
    if next_epoch.joined_count < u64::from(system.code()?.n()) {
        return Err(TapeError::InsufficientCommittee.into());
    }

    snapshot_tape_info
        .is_snapshot_tape(prev)?;

    let next_nonce = slot_hash_seed(slot_hashes_info)?;

    next_epoch.nonce = next_nonce;

    curr_epoch.state.phase = EpochPhase::Closing as u64;

    EpochCommitted {
        epoch: curr,
        next_nonce,
    }.emit(event_info, program_info)?;

    Ok(())
}

fn slot_hash_seed(slot_hashes_info: &AccountInfo<'_>) -> Result<Hash, ProgramError> {
    slot_hashes_info.is_sysvar(&sysvar::slot_hashes::ID)?;
    let data = slot_hashes_info.try_borrow_data()?;
    let seed = Hash(
        data
            .get(16..48)
            .ok_or(TapeError::UnexpectedState)?
            .try_into()
            .map_err(|_| TapeError::UnexpectedState)?,
    );
    Ok(seed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::encoding::RSParams;
    use tape_test::*;

    const COMMITTEE_SIZE: u64 = MAX_GROUP_SIZE as u64;
    const SPOOL_GROUPS: u64 = 50;
    const CURR: EpochNumber = EpochNumber(10);
    const NEXT: EpochNumber = EpochNumber(11);
    const JOINED_STAKE: Coin<TAPE> = TAPE(20_000);

    fn slot_hashes_account() -> (Pubkey, solana_account::Account) {
        // 8-byte count = 1, then one entry: 8-byte slot + 32-byte hash.
        let mut data = vec![0u8; 48];
        data[0] = 1;
        data[16..48].copy_from_slice(&[0x42u8; 32]); // deterministic test hash
        (
            sysvar::slot_hashes::ID,
            solana_account::Account {
                lamports: 1,
                data,
                owner: sysvar::ID,
                executable: false,
                rent_epoch: 0,
            },
        )
    }

    fn test_preferences() -> NodePreferences {
        NodePreferences {
            network_capacity: StorageUnits::mb(2_048),
            storage_price: TAPE(950),
            committee_size: 256,
            spool_groups: 75,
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

    fn next_epoch(joined_count: u64) -> Epoch {
        Epoch {
            id: NEXT,
            joined_count,
            joined_stake: JOINED_STAKE,
            ..Epoch::zeroed()
        }
    }

    // commits an Active epoch whose duration has passed, with `joined_count`
    // joins on the next epoch and the given snapshot tape for the previous one
    fn commit_case(base: System, joined_count: u64, snapshot_tape: Tape, checks: &[Check]) {
        let fee_payer = Pubkey::new_unique();
        let prev = CURR.prev();

        let env = test_env();
        let now = env.now();

        let system = System {
            current_epoch: CURR,
            target_group_count: SPOOL_GROUPS,
            live_group_count: SPOOL_GROUPS,
            committee_size: COMMITTEE_SIZE,
            min_epoch_duration: TEST_MIN_EPOCH_DURATION,
            max_epoch_duration: TEST_MAX_EPOCH_DURATION,
            ..base
        };
        let curr_epoch = curr_epoch(now);

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(NEXT).0, next_epoch(joined_count).pack(), tapedrive::ID),
            pda(snapshot_tape_pda(prev).0, snapshot_tape.pack(), tapedrive::ID),
            slot_hashes_account(),
        ];

        let instruction = build_commit_epoch_ix(fee_payer.into(), CURR);
        env.process_instruction(&instruction, &accounts, checks);
    }

    fn curr_epoch(now: i64) -> Epoch {
        Epoch {
            id: CURR,
            start_time: now - TEST_EPOCH_DURATION.0 as i64,
            preferences: test_preferences(),
            state: EpochState {
                phase: EpochPhase::Active as u64,
                ..EpochState::zeroed()
            },
            ..Epoch::zeroed()
        }
    }

    // a commit writes the next nonce and moves the epoch to Closing, and it
    // leaves the next epoch's settings and counters alone
    #[test]
    fn commit() {
        let joined_count = MAX_GROUP_SIZE as u64;

        let mut expected_curr = curr_epoch(test_env().now());
        expected_curr.state.phase = EpochPhase::Closing as u64;

        let expected_next = Epoch {
            nonce: Hash([0x42u8; 32]),
            ..next_epoch(joined_count)
        };

        commit_case(
            permissionless_system(),
            joined_count,
            Tape::snapshot(CURR.prev()),
            &[
                Check::success(),
                Check::account(&Pubkey::from(epoch_pda(CURR).0))
                    .data(expected_curr.pack().as_ref())
                    .build(),
                Check::account(&Pubkey::from(epoch_pda(NEXT).0))
                    .data(expected_next.pack().as_ref())
                    .build(),
            ],
        );
    }

    // more joined nodes than the committee size don't hold back the commit
    #[test]
    fn past_cap() {
        commit_case(
            permissionless_system(),
            COMMITTEE_SIZE + 4,
            Tape::snapshot(CURR.prev()),
            &[Check::success()],
        );
    }

    // an epoch with fewer than n joins can't fill a group, so the commit waits
    #[test]
    fn too_few_joins() {
        commit_case(
            permissionless_system(),
            MAX_GROUP_SIZE as u64 - 1,
            Tape::snapshot(CURR.prev()),
            &[Check::err(TapeError::InsufficientCommittee.into())],
        );
    }

    // a 3-of-4 cluster commits on four joins and holds its epoch on three
    #[test]
    fn narrow_committee() {
        let narrow = trusted_system(ErasureCode::ReedSolomon(RSParams::new(3, 1)));
        let snapshot_tape = Tape::snapshot(CURR.prev());

        commit_case(narrow, 4, snapshot_tape, &[Check::success()]);
        commit_case(
            narrow,
            3,
            snapshot_tape,
            &[Check::err(TapeError::InsufficientCommittee.into())],
        );
    }

    // a previous epoch's snapshot tape with any field off is refused
    #[test]
    fn bad_snapshot_tape() {
        let mutators: &[fn(&mut Tape, EpochNumber)] = &[
            |t, prev| t.id = snapshot_tape_number(prev.next()),
            |t, _| t.flags = 0,
            |t, _| t.authority = Address::new([0xAA; 32]),
            |t, _| t.capacity = StorageUnits(1),
            |t, prev| t.active_epoch = prev.next(),
            |t, _| t.expiry_epoch = EpochNumber(0),
        ];

        for mutate in mutators {
            let mut snapshot_tape = Tape::snapshot(CURR.prev());
            mutate(&mut snapshot_tape, CURR.prev());

            commit_case(
                permissionless_system(),
                MAX_GROUP_SIZE as u64,
                snapshot_tape,
                &[Check::err(TapeError::UnexpectedState.into())],
            );
        }
    }
}
