use core::mem::size_of;

use tape_api::event::VoteProposed;
use tape_api::program::prelude::*;
use tape_crypto::Address;

pub fn process_propose_eviction(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = ProposeEviction::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        voting_epoch_info,
        target_epoch_info,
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

    if args.node == Address::zeroed() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let voting_epoch_id = system.current_epoch;
    let target_epoch_id = voting_epoch_id.next();

    let voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    // Same window as join: an eviction takes a node out of the next epoch's
    // joined set, which the commit fixes, so proposals close at Closing.
    if voting_epoch.state.phase >= EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    target_epoch_info
        .is_epoch(target_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    let node_hash = eviction_vote_hash(args.node);
    let (proposal_address, bump) =
        eviction_proposal_pda(voting_epoch_id, target_epoch_id, args.node);
    proposal_info
        .is_empty()?
        .is_writable()?
        .has_address(&proposal_address.into())?;

    let total_groups = usize::try_from(voting_epoch.total_groups)
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    if total_groups == 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    let bitmap_len = bytes_for_members(total_groups);
    let size = 8 + size_of::<Proposal>() + bitmap_len;

    create_account_with_size::<Proposal>(
        proposal_info,
        system_program_info,
        fee_payer_info,
        size,
        &tapedrive::ID,
        &[
            PROPOSAL,
            PROPOSAL_EVICTION,
            &voting_epoch_id.pack(),
            &target_epoch_id.pack(),
            args.node.as_ref(),
        ],
        bump,
    )?;

    let proposal = Proposal::header_mut(proposal_info, &tapedrive::ID)?;
    proposal.kind = VoteKind::Eviction as u64;
    proposal.hash = node_hash;
    proposal.voting_epoch = voting_epoch_id;
    proposal.target_epoch = target_epoch_id;
    proposal.registered_by = *fee_payer_info.key;
    proposal.bitmap = Tail::new(bitmap_len as u64, bitmap_len as u64);

    let (_, bitmap) = Proposal::read_mut(proposal_info, &tapedrive::ID)?;
    bitmap.fill(0);

    VoteProposed {
        kind: VoteKind::Eviction as u64,
        vote: proposal_address,
        voting_epoch: voting_epoch_id,
        target_epoch: target_epoch_id,
        hash: node_hash,
        total_groups: voting_epoch.total_groups,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    #[test]
    fn propose_eviction() {
        let fee_payer = Pubkey::new_unique();
        let voting_epoch_id = EpochNumber(12);
        let target_epoch_id = EpochNumber(13);
        let node: Address = Pubkey::new_unique().into();
        let node_hash = eviction_vote_hash(node);
        let total_groups = 9;
        let bitmap_len = bytes_for_members(total_groups as usize);

        let (system_address, _) = system_pda();
        let (voting_epoch_address, _) = epoch_pda(voting_epoch_id);
        let (target_epoch_address, _) = epoch_pda(target_epoch_id);
        let (proposal_address, _) = eviction_proposal_pda(voting_epoch_id, target_epoch_id, node);

        let system = System {
            current_epoch: voting_epoch_id,
            ..System::zeroed()
        };

        let voting_epoch = Epoch {
            id: voting_epoch_id,
            total_groups,
            ..Epoch::zeroed()
        };

        let target_epoch = Epoch {
            id: target_epoch_id,
            ..Epoch::zeroed()
        };

        let instruction = build_propose_eviction_ix(fee_payer.into(), voting_epoch_id, node);

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_address, system.pack(), tapedrive::ID),
            pda(voting_epoch_address, voting_epoch.pack(), tapedrive::ID),
            pda(target_epoch_address, target_epoch.pack(), tapedrive::ID),
            empty(proposal_address),
            system_program(),
        ];

        let proposal = Proposal {
            kind: VoteKind::Eviction as u64,
            hash: node_hash,
            voting_epoch: voting_epoch_id,
            target_epoch: target_epoch_id,
            registered_by: fee_payer,
            bitmap: Tail::new(bitmap_len as u64, bitmap_len as u64),
        };

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(proposal_address))
                    .owner(&tapedrive::ID)
                    .data(proposal.pack_with(&vec![0u8; bitmap_len]).as_ref())
                    .build(),
            ],
        );
    }
}
