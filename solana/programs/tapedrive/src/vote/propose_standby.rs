//! Open a Proposal account for a standby node on one live spool

use core::mem::size_of;

use tape_api::event::VoteProposed;
use tape_api::program::prelude::*;
use tape_crypto::Address;

/// Create the Proposal account for one (standby, spool) pair in the current epoch
pub fn process_propose_standby(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = ProposeStandby::try_from_bytes(data)?;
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

    if args.standby == Address::zeroed() {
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

    // Standby votes close at Closing, matching joins and evictions so every
    // node builds the next epoch's assignment from the same standby pool.
    if voting_epoch.state.phase >= EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    let total_groups = usize::try_from(voting_epoch.total_groups)
        .map_err(|_| ProgramError::InvalidInstructionData)?;
    if total_groups == 0 {
        return Err(TapeError::UnexpectedState.into());
    }

    let spool_group = GroupIndex::containing(args.spool);
    let width = usize::from(system.code()?.n());
    let position = spool_group
        .position_of(args.spool)
        .ok_or(ProgramError::InvalidInstructionData)?;
    if spool_group.0 >= voting_epoch.total_groups || position >= width {
        return Err(ProgramError::InvalidInstructionData);
    }

    let vote_hash = standby_vote_hash(args.standby, args.spool);
    let (proposal_address, bump) =
        standby_proposal_pda(voting_epoch_id, target_epoch_id, vote_hash);
    proposal_info
        .is_empty()?
        .is_writable()?
        .has_address(&proposal_address.into())?;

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
            PROPOSAL_STANDBY,
            &voting_epoch_id.pack(),
            &target_epoch_id.pack(),
            vote_hash.as_ref(),
        ],
        bump,
    )?;

    let proposal = Proposal::header_mut(proposal_info, &tapedrive::ID)?;
    proposal.kind = VoteKind::Standby as u64;
    proposal.hash = vote_hash;
    proposal.voting_epoch = voting_epoch_id;
    proposal.target_epoch = target_epoch_id;
    proposal.registered_by = *fee_payer_info.key;
    proposal.bitmap = Tail::new(bitmap_len as u64, bitmap_len as u64);

    let (_, bitmap) = Proposal::read_mut(proposal_info, &tapedrive::ID)?;
    bitmap.fill(0);

    VoteProposed {
        kind: VoteKind::Standby as u64,
        vote: proposal_address,
        voting_epoch: voting_epoch_id,
        target_epoch: target_epoch_id,
        hash: vote_hash,
        total_groups: voting_epoch.total_groups,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use tape_core::encoding::RSParams;
    use tape_test::*;

    use super::*;

    const VOTING_EPOCH: EpochNumber = EpochNumber(12);
    const TARGET_EPOCH: EpochNumber = EpochNumber(13);
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        voting_epoch: EpochNumber,
        standby: Address,
        spool: SpoolIndex,
        total_groups: u64,
        phase: u64,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                base: permissionless_system(),
                fee_payer: Pubkey::new_unique(),
                voting_epoch: VOTING_EPOCH,
                standby: Pubkey::new_unique().into(),
                spool: GroupIndex(2).spool_at(5),
                total_groups: 9,
                phase: EpochPhase::Active as u64,
            }
        }

        fn vote_hash(&self) -> Hash {
            standby_vote_hash(self.standby, self.spool)
        }

        fn proposal_address(&self) -> Address {
            standby_proposal_pda(
                self.voting_epoch,
                self.voting_epoch.next(),
                self.vote_hash(),
            )
            .0
        }

        fn run(&self, checks: &[Check]) -> TestEnv {
            let system = System {
                current_epoch: self.voting_epoch,
                ..self.base
            };
            let voting_epoch = Epoch {
                id: self.voting_epoch,
                total_groups: self.total_groups,
                state: EpochState {
                    phase: self.phase,
                    ..EpochState::zeroed()
                },
                ..Epoch::zeroed()
            };

            let instruction = build_propose_standby_ix(
                self.fee_payer.into(),
                self.voting_epoch,
                self.standby,
                self.spool,
            );

            let accounts = vec![
                sol(self.fee_payer, 1_000_000_000),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(
                    epoch_pda(self.voting_epoch).0,
                    voting_epoch.pack(),
                    tapedrive::ID,
                ),
                empty(self.proposal_address()),
                system_program(),
            ];

            let env = test_env();
            env.process_instruction(&instruction, &accounts, checks);
            env
        }
    }

    // proposing a standby creates its Proposal account and emits VoteProposed
    #[test]
    fn propose_standby() {
        let fixture = Fixture::new();
        let bitmap_len = bytes_for_members(fixture.total_groups as usize);
        let proposal_address = fixture.proposal_address();
        let proposal = Proposal {
            kind: VoteKind::Standby as u64,
            hash: fixture.vote_hash(),
            voting_epoch: VOTING_EPOCH,
            target_epoch: TARGET_EPOCH,
            registered_by: fixture.fee_payer,
            bitmap: Tail::new(bitmap_len as u64, bitmap_len as u64),
        };

        let env = fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(proposal_address))
                .owner(&tapedrive::ID)
                .data(proposal.pack_with(&vec![0u8; bitmap_len]).as_ref())
                .build(),
        ]);

        let events = env.events_of(EventType::VoteProposed);
        assert_eq!(events.len(), 1);
        let proposed = VoteProposed::try_from_bytes(&events[0]).expect("VoteProposed bytes");
        assert_eq!(proposed.kind, VoteKind::Standby as u64);
        assert_eq!(proposed.vote, proposal_address);
        assert_eq!(proposed.voting_epoch, VOTING_EPOCH);
        assert_eq!(proposed.target_epoch, TARGET_EPOCH);
        assert_eq!(proposed.hash, fixture.vote_hash());
        assert_eq!(proposed.total_groups, fixture.total_groups);
    }

    // a zero standby address is refused
    #[test]
    fn zero_standby() {
        let mut fixture = Fixture::new();
        fixture.standby = Address::zeroed();

        fixture.run(&[Check::err(ProgramError::InvalidInstructionData)]);
    }

    // a spool in a group at or past total_groups is refused
    #[test]
    fn group_out_of_range() {
        let mut fixture = Fixture::new();
        fixture.spool = GroupIndex(fixture.total_groups).spool_at(0);

        fixture.run(&[Check::err(ProgramError::InvalidInstructionData)]);
    }

    // a spool at a position at or past the erasure code width n is refused
    #[test]
    fn position_out_of_range() {
        let mut fixture = Fixture::new();
        fixture.base = trusted_system(NARROW);
        fixture.spool = GroupIndex(0).spool_at(usize::from(NARROW.n()));

        fixture.run(&[Check::err(ProgramError::InvalidInstructionData)]);
    }

    // standby proposals close once the voting epoch enters Closing
    #[test]
    fn closing() {
        let mut fixture = Fixture::new();
        fixture.phase = EpochPhase::Closing as u64;

        fixture.run(&[Check::err(TapeError::BadEpochState.into())]);
    }

    // proposing during genesis when no live groups exist fails with UnexpectedState
    #[test]
    fn genesis_epoch() {
        let mut fixture = Fixture::new();
        fixture.voting_epoch = EpochNumber(0);
        fixture.total_groups = 0;
        fixture.spool = SpoolIndex(0);

        fixture.run(&[Check::err(TapeError::UnexpectedState.into())]);
    }

    // one standby proposed for two spools creates two distinct Proposal accounts
    #[test]
    fn two_spools() {
        let first = Fixture::new();
        let mut second = Fixture::new();
        second.standby = first.standby;
        second.spool = GroupIndex(3).spool_at(1);

        assert_ne!(first.proposal_address(), second.proposal_address());

        first.run(&[Check::success()]);
        second.run(&[Check::success()]);
    }
}
