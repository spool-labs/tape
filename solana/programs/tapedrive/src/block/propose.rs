use tape_api::event::BlockProposed;
use tape_api::program::prelude::*;
use tape_crypto::hash::hash;

use crate::vote::helpers::verify_spool_signer;

pub fn process_propose_block(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let (args, bitmap) = parse_propose_block(data)?;
    let [
        signer_info,
        system_info,
        curr_epoch_info,
        target_epoch_info,
        group_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    signer_info
        .is_signer()?
        .is_writable()?;
    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let curr_epoch_id = system.current_epoch;
    let curr_epoch = curr_epoch_info
        .is_epoch(curr_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if curr_epoch.state.phase == EpochPhase::Unknown as u64
        || curr_epoch.state.phase == EpochPhase::Completed as u64
    {
        return Err(TapeError::BadEpochState.into());
    }

    let target_epoch = if args.epoch == curr_epoch_id {
        target_epoch_info
            .is_epoch(args.epoch)?
            .as_account::<Epoch>(&tapedrive::ID)?
    } else if curr_epoch_id.0 > 1 && args.epoch == curr_epoch_id.prev() {
        let prev_epoch = target_epoch_info
            .is_epoch(args.epoch)?
            .as_account::<Epoch>(&tapedrive::ID)?;
        let cutoff = curr_epoch
            .start_slot
            .0
            .saturating_add(system.effective_close_grace_slots());
        if Clock::get()?.slot > cutoff {
            return Err(TapeError::TooLate.into());
        }
        prev_epoch
    } else {
        return Err(TapeError::BadEpochState.into());
    };

    if args.group.0 >= target_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    let group = group_info
        .is_group(args.epoch, args.group)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(signer_info, system, group, args.spool_index)?;

    let bit_count = args.bit_count as usize;
    if bit_count == 0 || bit_count > MAX_GROUP_BLOCK_TRACKS {
        return Err(ProgramError::InvalidInstructionData);
    }
    let expected_bytes = bit_count.div_ceil(8);
    if bitmap.len() != expected_bytes {
        return Err(ProgramError::InvalidInstructionData);
    }

    // Trailing unused bits in the final byte must be zero.
    let rem = bit_count % 8;
    if rem != 0 {
        let unused_mask = !((1u8 << rem) - 1);
        if (bitmap[bitmap.len() - 1] & unused_mask) != 0 {
            return Err(ProgramError::InvalidInstructionData);
        }
    }

    BlockProposed {
        epoch: args.epoch,
        group: args.group,
        block_number: args.block_number,
        spool_index: args.spool_index,
        node: group.spools[spool_idx].node,
        bitmap_hash: hash(bitmap),
        bit_count: args.bit_count,
        _padding: [0; 4],
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    const CURR: EpochNumber = EpochNumber(5);
    const PREV: EpochNumber = EpochNumber(4);
    const GROUP_ID: GroupIndex = GroupIndex(0);
    const START_SLOT: u64 = 1_000;
    const CLOSE_GRACE: u64 = 10;

    fn system_with_grace() -> System {
        System {
            current_epoch: CURR,
            live_group_count: 2,
            target_group_count: 2,
            close_grace_slots: CLOSE_GRACE,
            ..permissionless_system()
        }
    }

    fn epoch_account(epoch_id: EpochNumber, phase: EpochPhase, start_slot: u64) -> Epoch {
        Epoch {
            id: epoch_id,
            start_slot: SlotNumber(start_slot),
            total_groups: 2,
            state: EpochState {
                phase: phase as u64,
                ..EpochState::zeroed()
            },
            ..Epoch::zeroed()
        }
    }

    #[test]
    fn propose_block_current_epoch_and_read_only_group() {
        let (vote_auths, group) = make_group(CURR, GROUP_ID);
        let spool_idx = 3usize;
        let signer = vote_auths[spool_idx];
        let bitmap = vec![0b1101_0111, 0b0000_0011]; // 10 bits, upper 6 bits of byte 1 are 0
        let header = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 42,
            spool_index: spool_idx as u64,
            bit_count: 10,
            bitmap_len: bitmap.len() as u32,
        };

        let ix = build_propose_block_ix(signer.into(), CURR, header, &bitmap).expect("ix");
        assert!(!ix.accounts[4].is_writable, "Group account must stay read-only");

        let system = system_with_grace();
        let curr_epoch = epoch_account(CURR, EpochPhase::Active, START_SLOT);
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
        ];

        let mut env = test_env();
        env.set_slot(START_SLOT + 500);
        env.process_instruction(&ix, &accounts, &[Check::success()]);

        let events = env.events_of(EventType::BlockProposed);
        assert_eq!(events.len(), 1);
        let ev = BlockProposed::try_from_bytes(&events[0]).expect("event");
        assert_eq!(ev.epoch, CURR);
        assert_eq!(ev.group, GROUP_ID);
        assert_eq!(ev.block_number, 42);
        assert_eq!(ev.spool_index, spool_idx as u64);
        assert_eq!(ev.node, group.spools[spool_idx].node);
        assert_eq!(ev.bit_count, 10);
        assert_eq!(ev.bitmap_hash, hash(&bitmap));
        assert_eq!(ev._padding, [0; 4]);
    }

    #[test]
    fn propose_block_previous_epoch_within_and_past_close_grace() {
        let (vote_auths, prev_group) = make_group(PREV, GROUP_ID);
        let signer = vote_auths[0];
        let bitmap = vec![0b0000_0101];
        let header = ProposeBlockHeader {
            epoch: PREV,
            group: GROUP_ID,
            block_number: 11,
            spool_index: 0,
            bit_count: 3,
            bitmap_len: 1,
        };

        let ix = build_propose_block_ix(signer.into(), CURR, header, &bitmap).expect("ix");
        let system = system_with_grace();
        let curr_epoch = epoch_account(CURR, EpochPhase::Sync, START_SLOT);
        let prev_epoch = epoch_account(PREV, EpochPhase::Completed, START_SLOT - 200);
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(PREV).0, prev_epoch.pack(), tapedrive::ID),
            pda(group_pda(PREV, GROUP_ID).0, prev_group.pack(), tapedrive::ID),
        ];

        // Exactly at cutoff (`start_slot + close_grace`) succeeds.
        let mut env = test_env();
        env.set_slot(START_SLOT + CLOSE_GRACE);
        env.process_instruction(&ix, &accounts, &[Check::success()]);
        assert_eq!(env.events_of(EventType::BlockProposed).len(), 1);

        // One slot past cutoff is rejected with TooLate.
        let mut late_env = test_env();
        late_env.set_slot(START_SLOT + CLOSE_GRACE + 1);
        late_env.process_instruction(&ix, &accounts, &[Check::err(TapeError::TooLate.into())]);
    }

    #[test]
    fn propose_block_rejects_old_or_future_epoch() {
        for bad_epoch in [EpochNumber(CURR.0 - 2), CURR.next()] {
            let (vote_auths, bad_group) = make_group(bad_epoch, GROUP_ID);
            let signer = vote_auths[0];
            let bitmap = vec![0b0000_0001];
            let header = ProposeBlockHeader {
                epoch: bad_epoch,
                group: GROUP_ID,
                block_number: 1,
                spool_index: 0,
                bit_count: 1,
                bitmap_len: 1,
            };

            let ix = build_propose_block_ix(signer.into(), CURR, header, &bitmap).expect("ix");
            let system = system_with_grace();
            let curr_epoch = epoch_account(CURR, EpochPhase::Active, START_SLOT);
            let other_epoch = epoch_account(bad_epoch, EpochPhase::Completed, START_SLOT);
            let accounts = vec![
                sol(signer, 1_000_000_000),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
                pda(epoch_pda(bad_epoch).0, other_epoch.pack(), tapedrive::ID),
                pda(group_pda(bad_epoch, GROUP_ID).0, bad_group.pack(), tapedrive::ID),
            ];

            let mut env = test_env();
            env.set_slot(START_SLOT);
            env.process_instruction(&ix, &accounts, &[Check::err(TapeError::BadEpochState.into())]);
        }
    }

    #[test]
    fn propose_block_rejects_epoch_zero_prev_when_curr_is_one() {
        let curr = EpochNumber(1);
        let prev = EpochNumber(0);
        let (vote_auths, prev_group) = make_group(prev, GROUP_ID);
        let signer = vote_auths[0];
        let bitmap = vec![0b0000_0001];
        let header = ProposeBlockHeader {
            epoch: prev,
            group: GROUP_ID,
            block_number: 0,
            spool_index: 0,
            bit_count: 1,
            bitmap_len: 1,
        };

        let ix = build_propose_block_ix(signer.into(), curr, header, &bitmap).expect("ix");
        let system = System {
            current_epoch: curr,
            ..system_with_grace()
        };
        let curr_epoch = epoch_account(curr, EpochPhase::Snapshot, START_SLOT);
        let prev_epoch = epoch_account(prev, EpochPhase::Unknown, 0);
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(curr).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(prev).0, prev_epoch.pack(), tapedrive::ID),
            pda(group_pda(prev, GROUP_ID).0, prev_group.pack(), tapedrive::ID),
        ];

        let mut env = test_env();
        env.set_slot(START_SLOT);
        env.process_instruction(&ix, &accounts, &[Check::err(TapeError::BadEpochState.into())]);
    }

    #[test]
    fn propose_block_rejects_wrong_signer() {
        let (vote_auths, group) = make_group(CURR, GROUP_ID);
        let wrong_signer = vote_auths[1];
        let bitmap = vec![0b0000_0001];
        let header = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 5,
            spool_index: 0,
            bit_count: 1,
            bitmap_len: 1,
        };

        let ix = build_propose_block_ix(wrong_signer.into(), CURR, header, &bitmap).expect("ix");
        let system = system_with_grace();
        let curr_epoch = epoch_account(CURR, EpochPhase::Active, START_SLOT);
        let accounts = vec![
            sol(wrong_signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
        ];

        test_env().process_instruction(&ix, &accounts, &[Check::err(TapeError::BadMember.into())]);
    }

    #[test]
    fn propose_block_rejects_bad_bitmap_len_and_nonzero_trailing_bits() {
        let (vote_auths, group) = make_group(CURR, GROUP_ID);
        let signer = vote_auths[0];
        let system = system_with_grace();
        let curr_epoch = epoch_account(CURR, EpochPhase::Active, START_SLOT);
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
        ];

        // bit_count == 0
        let zero_bits = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 1,
            spool_index: 0,
            bit_count: 0,
            bitmap_len: 0,
        };
        let ix = build_propose_block_ix(signer.into(), CURR, zero_bits, &[]).expect("ix");
        test_env().process_instruction(
            &ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        // bitmap.len() != bit_count.div_ceil(8) (1 byte for 9 bits)
        let wrong_len = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 1,
            spool_index: 0,
            bit_count: 9,
            bitmap_len: 1,
        };
        let ix = build_propose_block_ix(signer.into(), CURR, wrong_len, &[0xFF]).expect("ix");
        test_env().process_instruction(
            &ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        // Non-zero trailing bit (bit 3 set when bit_count == 3)
        let dirty_tail = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 1,
            spool_index: 0,
            bit_count: 3,
            bitmap_len: 1,
        };
        let ix =
            build_propose_block_ix(signer.into(), CURR, dirty_tail, &[0b0000_1001]).expect("ix");
        test_env().process_instruction(
            &ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        // bit_count > MAX_GROUP_BLOCK_TRACKS
        let too_many_bits = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            block_number: 1,
            spool_index: 0,
            bit_count: (MAX_GROUP_BLOCK_TRACKS + 1) as u32,
            bitmap_len: MAX_BLOCK_BITMAP_BYTES as u32,
        };
        let full_bitmap = vec![0u8; MAX_BLOCK_BITMAP_BYTES];
        let ix = build_propose_block_ix(signer.into(), CURR, too_many_bits, &full_bitmap)
            .expect("ix");
        test_env().process_instruction(
            &ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );
    }
}
