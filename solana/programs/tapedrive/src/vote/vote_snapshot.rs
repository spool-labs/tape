use tape_api::program::prelude::*;

use crate::vote::helpers::{record_vote, verify_spool_signer};

pub fn process_vote_snapshot(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteSnapshot::try_from_bytes(data)?;
    let [
        fee_payer_info,
        vote_authority_info,
        system_info,
        voting_epoch_info,
        target_epoch_info,
        curr_group_info,
        proposal_info,
        vote_info,
        system_program_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    system_program_info
        .is_program(&system_program::ID)?;
    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    if args.hash == Hash::zeroed() {
        return Err(TapeError::BadVoteHash.into());
    }

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let voting_epoch_id = system.current_epoch;
    let target_epoch_id = voting_epoch_id.prev();

    let voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if voting_epoch.state.phase != EpochPhase::Snapshot as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    if voting_epoch_id.0 > 1 {
        let cutoff = voting_epoch
            .start_slot
            .0
            .saturating_add(system.effective_close_grace_slots());
        if Clock::get()?.slot <= cutoff {
            return Err(TapeError::TooSoon.into());
        }
    }

    let target_epoch = target_epoch_info
        .is_writable()?
        .is_epoch(target_epoch_id)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    let group_id = args.group;
    if group_id.0 >= voting_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    let group = curr_group_info
        .is_group(voting_epoch_id, group_id)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(vote_authority_info, system, group, args.spool_index)?;

    let (proposal_address, _) = snapshot_proposal_pda(voting_epoch_id, target_epoch_id, args.hash);
    let group_index =
        usize::try_from(group_id.0).map_err(|_| ProgramError::InvalidInstructionData)?;

    let outcome = record_vote(
        fee_payer_info,
        system_program_info,
        proposal_info,
        vote_info,
        proposal_address,
        VoteKind::Snapshot,
        args.hash,
        voting_epoch_id,
        target_epoch_id,
        group_id,
        spool_idx,
        system.thresholds()?.snapshot,
        group_index,
        voting_epoch.total_groups,
    )?;

    if outcome.group_crossed && outcome.signed_groups == voting_epoch.total_groups {
        if target_epoch.has_snapshot_hash() && target_epoch.snapshot_hash != args.hash {
            return Err(TapeError::UnexpectedState.into());
        }

        if !target_epoch.has_snapshot_hash() {
            target_epoch.snapshot_hash = args.hash;
        }
    }

    outcome.emit_if_crossed(
        VoteKind::Snapshot,
        proposal_address,
        voting_epoch_id,
        target_epoch_id,
        args.hash,
        group_id,
        voting_epoch.total_groups,
        event_info,
        program_info,
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::encoding::RSParams;
    use tape_test::*;

    #[test]
    fn vote_snapshot_permissionless() {
        let tapenet = permissionless_system();
        assert_eq!(tapenet.thresholds().unwrap().snapshot, 7);
        snapshot_case(tapenet);
    }

    #[test]
    fn vote_snapshot_trusted() {
        let narrow = trusted_system(ErasureCode::ReedSolomon(RSParams::new(3, 1)));
        assert_eq!(narrow.thresholds().unwrap().snapshot, 3);
        snapshot_case(narrow);
    }

    fn snapshot_case(base: System) {
        let profile = base.code().unwrap();
        let threshold = base.thresholds().unwrap().snapshot as usize;
        let fee_payer = Pubkey::new_unique();
        let voting_epoch_id = EpochNumber(12);
        let target_epoch_id = EpochNumber(11);
        let snapshot_hash = Hash::new_unique();
        let group_id = GroupIndex(0);
        let total_groups = 1;
        let bitmap_len = bytes_for_members(total_groups as usize);

        let (system_address, _) = system_pda();
        let (voting_epoch_address, _) = epoch_pda(voting_epoch_id);
        let (target_epoch_address, _) = epoch_pda(target_epoch_id);
        let (group_address, _) = group_pda(voting_epoch_id, group_id);
        let (proposal_address, _) =
            snapshot_proposal_pda(voting_epoch_id, target_epoch_id, snapshot_hash);
        let (vote_address, _) = vote_pda(proposal_address, group_id);

        let (vote_auths, group) = make_group_of(voting_epoch_id, group_id, profile);

        let system = System {
            current_epoch: voting_epoch_id,
            ..base
        };
        let voting_epoch = Epoch {
            id: voting_epoch_id,
            state: EpochState {
                phase: EpochPhase::Snapshot as u64,
                ..EpochState::zeroed()
            },
            total_groups,
            ..Epoch::zeroed()
        };
        let target_epoch = Epoch {
            id: target_epoch_id,
            ..Epoch::zeroed()
        };
        let proposal = Proposal {
            kind: VoteKind::Snapshot as u64,
            hash: snapshot_hash,
            voting_epoch: voting_epoch_id,
            target_epoch: target_epoch_id,
            registered_by: fee_payer,
            bitmap: Tail::new(bitmap_len as u64, bitmap_len as u64),
        };

        let mut accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(voting_epoch_address, voting_epoch.pack(), tapedrive::ID),
            pda(target_epoch_address, target_epoch.pack(), tapedrive::ID),
            pda(group_address, group.pack(), tapedrive::ID),
            pda(proposal_address, proposal.pack_with(&vec![0u8; bitmap_len]), tapedrive::ID),
            empty(vote_address),
            system_program(),
        ];
        for auth in &vote_auths {
            accounts.push(sol(*auth, 0));
        }

        // Zero snapshot hash is rejected immediately.
        let (zero_proposal, _) =
            snapshot_proposal_pda(voting_epoch_id, target_epoch_id, Hash::zeroed());
        let (zero_vote, _) = vote_pda(zero_proposal, group_id);
        let mut bad_accounts = accounts.clone();
        bad_accounts.push(empty(zero_proposal));
        bad_accounts.push(empty(zero_vote));
        let bad_ix = build_vote_snapshot_ix(
            fee_payer.into(),
            vote_auths[0].into(),
            voting_epoch_id,
            Hash::zeroed(),
            group_id,
            0,
        );
        let mut env = test_env();
        env.set_slot(system.effective_close_grace_slots() + 1);
        env.process_instruction(
            &bad_ix,
            &bad_accounts,
            &[Check::err(TapeError::BadVoteHash.into())],
        );

        // Wrong signer for spool 0 is rejected.
        let wrong_signer_ix = build_vote_snapshot_ix(
            fee_payer.into(),
            vote_auths[1].into(),
            voting_epoch_id,
            snapshot_hash,
            group_id,
            0,
        );
        env.process_instruction(
            &wrong_signer_ix,
            &accounts,
            &[Check::err(TapeError::BadMember.into())],
        );

        // Chain `threshold` distinct members: only the last crosses and lands.
        let ixs: Vec<Instruction> = (0..threshold)
            .map(|i| {
                build_vote_snapshot_ix(
                    fee_payer.into(),
                    vote_auths[i].into(),
                    voting_epoch_id,
                    snapshot_hash,
                    group_id,
                    i as u64,
                )
            })
            .collect();

        let expected_target_epoch = Epoch {
            snapshot_hash,
            ..target_epoch
        };
        let expected_proposal = proposal.pack_with(&[1u8]);
        let expected_target_bytes = expected_target_epoch.pack();
        let initial_target_bytes = target_epoch.pack();

        let target_epoch_key = Pubkey::from(target_epoch_address);
        let proposal_key = Pubkey::from(proposal_address);
        let mut steps: Vec<(&Instruction, Vec<Check>)> = Vec::new();
        for (i, ix) in ixs.iter().enumerate() {
            if i + 1 < threshold {
                steps.push((
                    ix,
                    vec![
                        Check::success(),
                        Check::account(&target_epoch_key)
                            .data(&initial_target_bytes)
                            .build(),
                    ],
                ));
            } else {
                steps.push((
                    ix,
                    vec![
                        Check::success(),
                        Check::account(&target_epoch_key)
                            .data(&expected_target_bytes)
                            .build(),
                        Check::account(&proposal_key)
                            .data(&expected_proposal)
                            .build(),
                    ],
                ));
            }
        }
        let step_refs: Vec<(&Instruction, &[Check])> =
            steps.iter().map(|(ix, c)| (*ix, c.as_slice())).collect();

        let mut env = test_env();
        env.set_slot(system.effective_close_grace_slots() + 1);
        env.process_chain(&step_refs, &accounts);
        assert_eq!(env.events_of(EventType::VoteRecorded).len(), 1);
    }
}
