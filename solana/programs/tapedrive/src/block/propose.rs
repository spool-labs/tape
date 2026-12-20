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
        epoch_info,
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
    if args.epoch < curr_epoch_id {
        return Err(TapeError::TooLate.into());
    }
    if args.epoch > curr_epoch_id {
        return Err(TapeError::BadEpochId.into());
    }

    let epoch = epoch_info
        .is_epoch(curr_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if epoch.state.phase == EpochPhase::Unknown as u64
        || epoch.state.phase == EpochPhase::Completed as u64
    {
        return Err(TapeError::BadEpochState.into());
    }

    let curr_slot = Clock::get()?.slot;

    if args.group.0 >= epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    if parents.len() > MAX_BLOCK_PARENTS || tracks.len() > MAX_TRACKS_PER_BLOCK {
        return Err(ProgramError::InvalidInstructionData);
    }

    // Verify turn matches the current slot's leader window.
    let window = epoch.preferences.leader_window_slots.max(1);
    let expected_turn = curr_slot / window;
    if args.turn != expected_turn {
        return Err(TapeError::BadSchedule.into());
    }

    let group = group_info
        .is_group(args.epoch, args.group)?
        .as_account::<Group>(&tapedrive::ID)?;

    let width = system.code()?.n();
    let leader_spool = scheduled_leader(&epoch.nonce, args.group, args.turn, width);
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

    fn test_system() -> System {
        System {
            current_epoch: CURR,
            live_group_count: 2,
            target_group_count: 2,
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
        let slot = START_SLOT + 25;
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

        let ix = build_propose_block_ix(signer.into(), header, &parents, &tracks).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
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
        let slot = START_SLOT + 25;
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

        let ix = build_propose_block_ix(wrong_signer.into(), header, &[], &[]).expect("ix");
        let accounts = vec![
            sol(wrong_signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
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
        let slot = START_SLOT + 25;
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

        let ix = build_propose_block_ix(signer.into(), header, &[], &[]).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::err(TapeError::BadSchedule.into())]);
    }

    // Past and future epochs are rejected immediately.
    #[test]
    fn non_current_epoch_rejected() {
        let (prev_group, prev_signers) = group_with_signers(PREV);
        let prev_epoch = epoch_with(PREV, EpochPhase::Completed, START_SLOT - 500);

        let slot = START_SLOT;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&prev_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = prev_signers[leader];

        let parents = vec![Hash::from([0x22; 32])];
        let prev_hdr = ProposeBlockHeader {
            epoch: PREV,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::zeroed(),
            parent_count: 1,
            track_count: 0,
        };
        let prev_accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
            pda(epoch_pda(PREV).0, prev_epoch.pack(), tapedrive::ID),
            pda(group_pda(PREV, GROUP_ID).0, prev_group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix_prev =
            build_propose_block_ix(signer.into(), prev_hdr, &parents, &[]).expect("ix");
        run_at_slot(slot, &ix_prev, &prev_accounts, &[Check::err(TapeError::TooLate.into())]);

        let next = CURR.next();
        let (next_group, next_signers) = group_with_signers(next);
        let next_epoch = epoch_with(next, EpochPhase::Sync, START_SLOT + 500);
        let next_signer = next_signers[0];
        let next_hdr = ProposeBlockHeader {
            epoch: next,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };
        let next_accounts = vec![
            sol(next_signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
            pda(epoch_pda(next).0, next_epoch.pack(), tapedrive::ID),
            pda(group_pda(next, GROUP_ID).0, next_group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix_next =
            build_propose_block_ix(next_signer.into(), next_hdr, &[], &[]).expect("ix");
        run_at_slot(slot, &ix_next, &next_accounts, &[Check::err(TapeError::BadEpochId.into())]);
    }

    // Rejects an invalid spool mask and a zero receipts root.
    #[test]
    fn rejects_invalid_block_fields() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Active, START_SLOT);
        let slot = START_SLOT + 25;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = signers[leader];

        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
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
        let ix = build_propose_block_ix(signer.into(), hdr, &[], &bad_tracks).expect("ix");
        run_at_slot(slot, &ix, &accounts, &[Check::err(ProgramError::InvalidInstructionData)]);

        // Non-empty tracks with zero receipts_root.
        let good_tracks = vec![BlockTrackEntry::new(Address::new_unique(), valid_mask_14())];
        let zero_root = ProposeBlockHeader { receipts_root: Hash::zeroed(), ..hdr };
        let ix2 = build_propose_block_ix(signer.into(), zero_root, &[], &good_tracks).expect("ix");
        run_at_slot(slot, &ix2, &accounts, &[Check::err(ProgramError::InvalidInstructionData)]);
    }

    // Current epoch blocks are allowed immediately at start_slot during Sync.
    #[test]
    fn current_epoch_allowed_at_start_slot_during_sync() {
        let (group, signers) = group_with_signers(CURR);
        let curr_epoch = epoch_with(CURR, EpochPhase::Sync, START_SLOT);

        let slot = START_SLOT;
        let turn = slot / LEADER_WINDOW;
        let leader = scheduled_leader(&curr_epoch.nonce, GROUP_ID, turn, 20) as usize;
        let signer = signers[leader];
        let hdr = ProposeBlockHeader {
            epoch: CURR,
            group: GROUP_ID,
            turn,
            receipts_root: Hash::zeroed(),
            parent_count: 0,
            track_count: 0,
        };
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, test_system().pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];
        let ix = build_propose_block_ix(signer.into(), hdr, &[], &[]).expect("ix");
        run_at_slot(slot, &ix, &accounts, &[Check::success()]);
    }

    #[test]
    fn epoch_one_ungated() {
        let epoch1 = EpochNumber(1);
        let system = System { current_epoch: epoch1, ..test_system() };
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
        let ix = build_propose_block_ix(signer.into(), hdr, &[], &[]).expect("ix");
        let accounts = vec![
            sol(signer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(epoch1).0, curr_epoch.pack(), tapedrive::ID),
            pda(group_pda(epoch1, GROUP_ID).0, group.pack(), tapedrive::ID),
            pda(event_pda().0, vec![], tapedrive::ID),
            tapedrive_program(),
        ];

        run_at_slot(slot, &ix, &accounts, &[Check::success()]);
    }
}
