use tape_api::event::{encode_block_proposed_event, BlockProposed, EventType};
use tape_api::program::prelude::*;
use tape_core::block::{
    compute_block_id, scheduled_leader, MAX_BLOCK_PARENTS, MAX_TRACKS_PER_BLOCK,
};

pub fn process_propose_block(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let (args, parents, tracks) = parse_propose_block(data)?;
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
        .is_signer()?;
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

    let curr_slot = Clock::get()?.slot;
    let is_closeout = curr_epoch_id.0 > 1 && args.epoch == curr_epoch_id.prev();

    let target_epoch = if args.epoch == curr_epoch_id {
        if curr_epoch_id.0 > 1 {
            let cutoff = curr_epoch
                .start_slot
                .0
                .saturating_add(system.effective_close_grace_slots());
            if curr_slot <= cutoff {
                return Err(TapeError::TooSoon.into());
            }
        }
        target_epoch_info
            .is_epoch(args.epoch)?
            .as_account::<Epoch>(&tapedrive::ID)?
    } else if is_closeout {
        let prev_epoch = target_epoch_info
            .is_epoch(args.epoch)?
            .as_account::<Epoch>(&tapedrive::ID)?;
        let cutoff = curr_epoch
            .start_slot
            .0
            .saturating_add(system.effective_close_grace_slots());
        if curr_slot > cutoff {
            return Err(TapeError::TooLate.into());
        }
        prev_epoch
    } else {
        return Err(TapeError::BadEpochState.into());
    };

    if args.group.0 >= target_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    if parents.len() > MAX_BLOCK_PARENTS || tracks.len() > MAX_TRACKS_PER_BLOCK {
        return Err(ProgramError::InvalidInstructionData);
    }

    // Verify turn matches the current slot's leader window.
    let window = target_epoch.preferences.leader_window_slots.max(1);
    let expected_turn = curr_slot / window;
    if args.turn != expected_turn {
        return Err(TapeError::BadSchedule.into());
    }

    let group = group_info
        .is_group(args.epoch, args.group)?
        .as_account::<Group>(&tapedrive::ID)?;

    let width = system.code()?.n();
    let leader_spool = scheduled_leader(&target_epoch.nonce, args.group, args.turn, width);
    let spool = &group.spools[usize::from(leader_spool)];
    if spool.vote_authority == Address::zeroed()
        || spool.vote_authority != (*signer_info.key).into()
    {
        return Err(TapeError::BadMember.into());
    }

    // Reject duplicate parents.
    for i in 0..parents.len() {
        if parents[i] == Hash::zeroed() {
            return Err(ProgramError::InvalidInstructionData);
        }
        for j in (i + 1)..parents.len() {
            if parents[i] == parents[j] {
                return Err(ProgramError::InvalidInstructionData);
            }
        }
    }

    // Validate receipts_root and track entries.
    if tracks.is_empty() {
        if args.receipts_root != Hash::zeroed() {
            return Err(ProgramError::InvalidInstructionData);
        }
    } else {
        if args.receipts_root == Hash::zeroed() {
            return Err(ProgramError::InvalidInstructionData);
        }
        let min_signers = system.thresholds()?.certify;
        for i in 0..tracks.len() {
            if tracks[i].track == Address::zeroed()
                || !tracks[i].signer_mask.has_quorum(width, min_signers)
            {
                return Err(ProgramError::InvalidInstructionData);
            }
            for j in (i + 1)..tracks.len() {
                if tracks[i].track == tracks[j].track {
                    return Err(ProgramError::InvalidInstructionData);
                }
            }
        }
    }

    let block_id = compute_block_id(
        args.epoch,
        args.group,
        args.turn,
        leader_spool,
        &spool.node,
        &args.receipts_root,
        &parents,
        &tracks,
    );

    let event_header = BlockProposed {
        block_id,
        epoch: args.epoch,
        group: args.group,
        turn: args.turn,
        node: spool.node,
        receipts_root: args.receipts_root,
        leader_spool: u64::from(leader_spool),
        parent_count: args.parent_count,
        track_count: args.track_count,
    };
    let event_bytes = encode_block_proposed_event(&event_header, &parents, &tracks);
    EventType::emit(&event_bytes, event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::types::SpoolMask;
    use solana_account::Account;
    use tape_test::*;

    const CURR: EpochNumber = EpochNumber(5);
    const PREV: EpochNumber = EpochNumber(4);
    const GROUP_ID: GroupIndex = GroupIndex(0);
    const START_SLOT: u64 = 1_000;
    const LEADER_WINDOW: u64 = 10;
    const CLOSE_GRACE: u64 = 120;

    fn system_with_grace() -> System {
        System {
            current_epoch: CURR,
            live_group_count: 2,
            target_group_count: 2,
            close_grace_slots: CLOSE_GRACE,
            ..permissionless_system()
        }
    }

    fn epoch_with(epoch_id: EpochNumber, phase: EpochPhase, start_slot: u64) -> Epoch {
        let mut prefs = NodePreferences::from(&GenesisConfig::devnet());
        prefs.leader_window_slots = LEADER_WINDOW;
        Epoch {
            id: epoch_id,
            start_slot: SlotNumber(start_slot),
            state: EpochState { phase: phase as u64, synced_count: 0 },
            preferences: prefs,
            nonce: Hash::from([epoch_id.0 as u8; 32]),
            total_groups: 2,
            ..Epoch::zeroed()
        }
    }

    fn group_with_signers(epoch: EpochNumber) -> (Group, [Pubkey; MAX_GROUP_SIZE]) {
        let mut group = Group::zeroed();
        group.id = GROUP_ID;
        group.epoch = epoch;
        let signers = core::array::from_fn(|_| Pubkey::new_unique());
        for (i, &signer) in signers.iter().enumerate() {
            group.spools[i] = Spool::new(
                Address::new_unique(),
                signer.into(),
                NetworkAddress::zeroed(),
                NetworkTlsPubkey::zeroed(),
            );
        }
        (group, signers)
    }

    fn valid_mask_14() -> SpoolMask {
        SpoolMask::first_n(14)
    }

    fn run_at_slot(
        slot: u64,
        ix: &Instruction,
        accounts: &[(Pubkey, Account)],
        checks: &[Check<'_>],
    ) {
        let mut env = test_env();
        env.set_slot(slot);
        env.process_instruction(ix, accounts, checks);
    }

    #[test]
    fn current_epoch_scheduled_leader_succeeds() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT + CLOSE_GRACE + 25;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = signers[leader];

        let parents = vec![Hash::from([0x11; 32])];
        let tracks = vec![BlockTrackEntry::new(Address::new_unique(), valid_mask_14())];
        let header = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::from([0xAA; 32]),
            parent_count: parents.len() as u64,
            track_count: tracks.len() as u64,
        };

        let ix = build_propose_block_ix(signer.into(), CURR, header, &parents, &tracks).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::success()]);
    }

    #[test]
    fn off_turn_leader_rejected() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT + CLOSE_GRACE + 25;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let wrong_signer = signers[(leader + 1) % 20];

        let header = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };

        let ix = build_propose_block_ix(wrong_signer.into(), CURR, header, &[], &[]).expect("ix");
        let accounts = vec![
            sol(wrong_signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::err(TapeError::BadMember.into())]);
    }

    #[test]
    fn wrong_turn_rejected() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT + CLOSE_GRACE + 25;
        let wrong_turn = (slot / LEADER_WINDOW) + 1;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, wrong_turn, 20) as usize;
        let signer = signers[leader];

        let header = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn: wrong_turn,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };

        let ix = build_propose_block_ix(signer.into(), CURR, header, &[], &[]).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::err(TapeError::BadSchedule.into())]);
    }

    // Closeout accepts blocks within the grace window and rejects late ones.
    #[test]
    fn closeout_grace_window() {
        let (group, signers) = group_with_signers(PREV);
        let curr_epoch = epoch_with(CURR, EpochPhase::Sync, START_SLOT);
        let prev_epoch = epoch_with(PREV, EpochPhase::Completed, START_SLOT - 500);

        let slot_ok = START_SLOT + CLOSE_GRACE;
        let turn_ok = slot_ok / LEADER_WINDOW;
        let leader = scheduled_leader(&prev_epoch.nonce, GROUP_ID, turn_ok, 20) as usize;
        let signer = signers[leader];

        let parents = vec![Hash::from([0x22; 32])];
        let empty_hdr = ProposeBlockHeader {
            epoch: PREV,
            group: GROUP_ID,
            turn: turn_ok,
            receipts_root: Hash::zeroed(),
            parent_count: 1,
            track_count: 0,
        };
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(PREV).0, prev_epoch.pack(), tapedrive::ID),
            pda(group_pda(PREV, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        let ix_ok = build_propose_block_ix(signer.into(), CURR, empty_hdr, &parents, &[]).expect("ix");
        run_at_slot(slot_ok, &ix_ok, &accounts, &[Check::success()]);

        // Late-arriving previous-epoch tracks may also be packed during close-out grace.
        let tracks = vec![BlockTrackEntry::new(Address::new_unique(), valid_mask_14())];
        let non_empty_hdr = ProposeBlockHeader {
            epoch: PREV,
            group: GROUP_ID,
            turn: turn_ok,
            receipts_root: Hash::from([0xBB; 32]),
            parent_count: 1,
            track_count: 1,
        };
        let ix_non_empty =
            build_propose_block_ix(signer.into(), CURR, non_empty_hdr, &parents, &tracks).expect("ix");
        run_at_slot(slot_ok, &ix_non_empty, &accounts, &[Check::success()]);

        // One slot past close_grace must be rejected with TooLate.
        let slot_late = START_SLOT + CLOSE_GRACE + 1;
        let turn_late = slot_late / LEADER_WINDOW;
        let leader_late = scheduled_leader(&prev_epoch.nonce, GROUP_ID, turn_late, 20) as usize;
        let signer_late = signers[leader_late];
        let late_hdr = ProposeBlockHeader {
            turn: turn_late,
            ..empty_hdr
        };
        let late_accounts = vec![
            sol(signer_late, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(PREV).0, prev_epoch.pack(), tapedrive::ID),
            pda(group_pda(PREV, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix_late =
            build_propose_block_ix(signer_late.into(), CURR, late_hdr, &parents, &[]).expect("ix");
        run_at_slot(slot_late, &ix_late, &late_accounts, &[Check::err(TapeError::TooLate.into())]);
    }

    // Rejects an invalid spool mask and a zero receipts root.
    #[test]
    fn rejects_invalid_block_fields() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT + CLOSE_GRACE + 25;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = signers[leader];

        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        // 13 signers < 14 quorum.
        let low_mask = SpoolMask::first_n(13);
        let bad_tracks = vec![BlockTrackEntry::new(Address::new_unique(), low_mask)];
        let hdr = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::from([0xCC; 32]),
            parent_count: 0,
            track_count: 1,
        };
        let ix = build_propose_block_ix(signer.into(), CURR, hdr, &[], &bad_tracks).expect("ix");
        run_at_slot(slot, &ix, &accounts, &[Check::err(ProgramError::InvalidInstructionData)]);

        // Non-empty tracks with zero receipts_root.
        let good_tracks = vec![BlockTrackEntry::new(Address::new_unique(), valid_mask_14())];
        let zero_root = ProposeBlockHeader { receipts_root: Hash::zeroed(), ..hdr };
        let ix2 = build_propose_block_ix(signer.into(), CURR, zero_root, &[], &good_tracks).expect("ix");
        run_at_slot(slot, &ix2, &accounts, &[Check::err(ProgramError::InvalidInstructionData)]);
    }

    #[test]
    fn grace_blocks_current() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);

        let slot_blocked = START_SLOT + CLOSE_GRACE;
        let turn_blocked = slot_blocked / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn_blocked, 20) as usize;
        let signer = signers[leader];
        let hdr = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn: turn_blocked,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix = build_propose_block_ix(signer.into(), CURR, hdr, &[], &[]).expect("ix");
        run_at_slot(slot_blocked, &ix, &accounts, &[Check::err(TapeError::TooSoon.into())]);

        let slot_open = START_SLOT + CLOSE_GRACE + 1;
        let turn_open = slot_open / LEADER_WINDOW;
        let leader_open = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn_open, 20) as usize;
        let signer_open = signers[leader_open];
        let open_hdr = ProposeBlockHeader { turn: turn_open, ..hdr };
        let open_accounts = vec![
            sol(signer_open, 1_000_000_000),
            pda(system_pda().0, system_with_grace().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix_open =
            build_propose_block_ix(signer_open.into(), CURR, open_hdr, &[], &[]).expect("ix");
        run_at_slot(slot_open, &ix_open, &open_accounts, &[Check::success()]);
    }

    #[test]
    fn epoch_one_ungated() {
        let epoch1 = EpochNumber(1);
        let system = System { current_epoch: epoch1, ..system_with_grace() };
        let (group, signers) = group_with_signers(epoch1);
        let curr_epoch = epoch_with(epoch1, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = signers[leader];

        let hdr = ProposeBlockHeader {
            epoch: epoch1,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };
        let ix = build_propose_block_ix(signer.into(), epoch1, hdr, &[], &[]).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(epoch1).0, curr_epoch.pack(), tapedrive::ID),
            pda(epoch_pda(epoch1).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(epoch1, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::success()]);
    }
}
