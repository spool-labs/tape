use core::mem::size_of;

use tape_api::event::VoteProposed;
use tape_api::program::prelude::*;

pub fn process_propose_invalidation(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = ProposeInvalidation::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        voting_epoch_info,
        proposal_info,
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

    if args.track_hash == Hash::zeroed() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let voting_epoch_id = system.current_epoch;
    let voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if voting_epoch.total_groups == 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    let vote_hash = invalidation_vote_hash(args.track_hash);
    let (proposal_address, bump) = invalidation_proposal_pda(voting_epoch_id, vote_hash);
    proposal_info
        .is_empty()?
        .is_writable()?
        .has_address(&proposal_address.into())?;

    // Track invalidation is a single-group vote for the live group carrying the track.
    let bitmap_len = bytes_for_members(1);
    let size = 8 + size_of::<Proposal>() + bitmap_len;

    create_account_with_size::<Proposal>(
        proposal_info,
        system_program_info,
        fee_payer_info,
        size,
        &tapedrive::ID,
        &[
            PROPOSAL,
            PROPOSAL_INVALIDATE,
            &voting_epoch_id.pack(),
            vote_hash.as_ref(),
        ],
        bump,
    )?;

    let proposal = Proposal::header_mut(proposal_info, &tapedrive::ID)?;
    proposal.kind = VoteKind::Invalidate as u64;
    proposal.hash = vote_hash;
    proposal.voting_epoch = voting_epoch_id;
    proposal.target_epoch = voting_epoch_id;
    proposal.registered_by = *fee_payer_info.key;
    proposal.bitmap = Tail::new(bitmap_len as u64, bitmap_len as u64);

    let (_, bitmap) = Proposal::read_mut(proposal_info, &tapedrive::ID)?;
    bitmap.fill(0);

    VoteProposed {
        kind: VoteKind::Invalidate as u64,
        vote: proposal_address,
        voting_epoch: voting_epoch_id,
        target_epoch: voting_epoch_id,
        hash: vote_hash,
        total_groups: 1,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    #[test]
    fn propose_invalidation() {
        let fee_payer = Pubkey::new_unique();
        let voting_epoch_id = EpochNumber(12);
        let track_hash = Hash::new_unique();
        let vote_hash = invalidation_vote_hash(track_hash);
        let (proposal_address, _) = invalidation_proposal_pda(voting_epoch_id, vote_hash);

        let system = System {
            current_epoch: voting_epoch_id,
            ..permissionless_system()
        };
        let voting_epoch = Epoch {
            id: voting_epoch_id,
            total_groups: 4,
            ..Epoch::zeroed()
        };

        let ix = build_propose_invalidation_ix(fee_payer.into(), voting_epoch_id, track_hash);
        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_pda().0, system.pack(), tapedrive::ID),
            pda(epoch_pda(voting_epoch_id).0, voting_epoch.pack(), tapedrive::ID),
            empty(proposal_address),
            system_program(),
        ];

        let expected_proposal = Proposal {
            kind: VoteKind::Invalidate as u64,
            hash: vote_hash,
            voting_epoch: voting_epoch_id,
            target_epoch: voting_epoch_id,
            registered_by: fee_payer,
            bitmap: Tail::new(1, 1),
        };

        let env = test_env();
        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(proposal_address))
                    .owner(&tapedrive::ID)
                    .data(expected_proposal.pack_with(&[0u8]).as_ref())
                    .build(),
            ],
        );

        let events = env.events_of(EventType::VoteProposed);
        assert_eq!(events.len(), 1);
        let proposed = VoteProposed::try_from_bytes(&events[0]).expect("event");
        assert_eq!(proposed.kind, VoteKind::Invalidate as u64);
        assert_eq!(proposed.total_groups, 1);
        assert_eq!(proposed.hash, vote_hash);
    }
}
