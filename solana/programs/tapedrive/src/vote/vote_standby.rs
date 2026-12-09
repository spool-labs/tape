//! Record one member's vote on a standby vote

use tape_api::event::StandbyVoted;
use tape_api::program::prelude::*;

use crate::vote::helpers::{record_vote, verify_spool_signer};

pub fn process_vote_standby(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteStandby::try_from_bytes(data)?;
    let [
        fee_payer_info,
        vote_authority_info,
        system_info,
        voting_epoch_info,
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

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let voting_epoch_id = system.current_epoch;
    let target_epoch_id = voting_epoch_id.next();

    let voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if voting_epoch.state.phase >= EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    let group_id = args.group;
    if group_id.0 >= voting_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    let curr_group = curr_group_info
        .is_group(voting_epoch_id, group_id)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(vote_authority_info, system, curr_group, args.spool_index)?;

    let vote_hash = standby_vote_hash(args.standby, args.spool);
    let (proposal_address, _) =
        standby_proposal_pda(voting_epoch_id, target_epoch_id, vote_hash);
    let group_index =
        usize::try_from(group_id.0).map_err(|_| ProgramError::InvalidInstructionData)?;

    let outcome = record_vote(
        fee_payer_info,
        system_program_info,
        proposal_info,
        vote_info,
        proposal_address,
        VoteKind::Standby,
        vote_hash,
        voting_epoch_id,
        target_epoch_id,
        group_id,
        spool_idx,
        system.thresholds()?.evict,
        group_index,
        voting_epoch.total_groups,
    )?;

    if outcome.group_crossed {
        let is_landing = is_supermajority(outcome.signed_groups, voting_epoch.total_groups)
            && !is_supermajority(outcome.signed_groups - 1, voting_epoch.total_groups);

        if is_landing {
            StandbyVoted {
                standby: args.standby,
                spool: args.spool,
                epoch: voting_epoch_id,
            }
            .emit(event_info, program_info)?;
        }

        outcome.emit_if_crossed(
            VoteKind::Standby,
            proposal_address,
            voting_epoch_id,
            target_epoch_id,
            vote_hash,
            group_id,
            voting_epoch.total_groups,
            event_info,
            program_info,
        )?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use solana_account::Account;
    use tape_test::*;

    use super::*;

    const VOTING_EPOCH: EpochNumber = EpochNumber(12);
    const TARGET_EPOCH: EpochNumber = EpochNumber(13);
    const SUPERMAJORITY: usize = 14;

    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        standby: Address,
        spool: SpoolIndex,
        vote_auths: Vec<Pubkey>,
        group: Group,
        group_id: GroupIndex,
        total_groups: u64,
        phase: u64,
        pre_members: Vec<usize>,
        signer_idx: usize,
        vote_bitmap: Vec<u8>,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_groups(GroupIndex(0), 1)
        }

        fn with_groups(group_id: GroupIndex, total_groups: u64) -> Self {
            let standby = Address::new([0xDD; 32]);
            let spool = GroupIndex(0).spool_at(3);
            let (vote_auths, group) = make_group(VOTING_EPOCH, group_id);

            Self {
                base: permissionless_system(),
                fee_payer: Pubkey::new_unique(),
                standby,
                spool,
                vote_auths,
                group,
                group_id,
                total_groups,
                phase: EpochPhase::Active as u64,
                pre_members: (0..SUPERMAJORITY - 1).collect(),
                signer_idx: SUPERMAJORITY - 1,
                vote_bitmap: vec![0u8; bytes_for_members(total_groups as usize)],
            }
        }

        fn vote_hash(&self) -> Hash {
            standby_vote_hash(self.standby, self.spool)
        }

        fn proposal_address(&self) -> Address {
            standby_proposal_pda(VOTING_EPOCH, TARGET_EPOCH, self.vote_hash()).0
        }

        fn vote_address(&self) -> Address {
            vote_pda(self.proposal_address(), self.group_id).0
        }

        fn proposal(&self) -> Proposal {
            Proposal {
                kind: VoteKind::Standby as u64,
                hash: self.vote_hash(),
                voting_epoch: VOTING_EPOCH,
                target_epoch: TARGET_EPOCH,
                registered_by: self.fee_payer,
                bitmap: Tail::new(self.vote_bitmap.len() as u64, self.vote_bitmap.len() as u64),
            }
        }

        fn accounts(&self) -> Vec<(Pubkey, Account)> {
            let system = System {
                current_epoch: VOTING_EPOCH,
                ..self.base
            };
            let voting_epoch = Epoch {
                id: VOTING_EPOCH,
                total_groups: self.total_groups,
                state: EpochState {
                    phase: self.phase,
                    ..EpochState::zeroed()
                },
                ..Epoch::zeroed()
            };
            let vote_account = if self.pre_members.is_empty() {
                empty(self.vote_address())
            } else {
                let vote = Vote {
                    proposal: self.proposal_address(),
                    group: self.group_id,
                    members: SpoolBitmap::from_indices(&self.pre_members),
                };
                pda(self.vote_address(), vote.pack(), tapedrive::ID)
            };

            vec![
                sol(self.fee_payer, 1_000_000_000),
                sol(self.vote_auths[self.signer_idx], 0),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(epoch_pda(VOTING_EPOCH).0, voting_epoch.pack(), tapedrive::ID),
                pda(group_pda(VOTING_EPOCH, self.group_id).0, self.group.pack(), tapedrive::ID),
                pda(
                    self.proposal_address(),
                    self.proposal().pack_with(&self.vote_bitmap),
                    tapedrive::ID,
                ),
                vote_account,
                system_program(),
            ]
        }

        fn run(&self, checks: &[Check]) -> TestEnv {
            let instruction = build_vote_standby_ix(
                self.fee_payer.into(),
                self.vote_auths[self.signer_idx].into(),
                VOTING_EPOCH,
                self.standby,
                self.spool,
                self.group_id,
                self.signer_idx as u64,
            );

            let env = test_env();
            env.process_instruction(&instruction, &self.accounts(), checks);
            env
        }
    }

    #[test]
    fn standby_lands() {
        let mut fixture = Fixture::with_groups(GroupIndex(2), 4);
        fixture.vote_bitmap = vec![0b0000_0011];
        let expected_proposal = fixture.proposal().pack_with(&[0b0000_0111]);

        let env = fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(expected_proposal.as_ref())
                .build(),
        ]);

        assert_eq!(env.events_of(EventType::StandbyVoted).len(), 1);
        assert_eq!(env.events_of(EventType::VoteRecorded).len(), 1);
    }

    // Rejects standby votes after landing, during closing, and on replay.
    #[test]
    fn rejects_late_and_replay() {
        let mut after = Fixture::with_groups(GroupIndex(3), 4);
        after.vote_bitmap = vec![0b0000_0111];
        let env = after.run(&[Check::success()]);
        assert!(env.events_of(EventType::StandbyVoted).is_empty());
        assert_eq!(env.events_of(EventType::VoteRecorded).len(), 1);

        let mut closing = Fixture::new();
        closing.phase = EpochPhase::Closing as u64;
        closing.run(&[Check::err(TapeError::BadEpochState.into())]);

        let mut replay = Fixture::new();
        replay.signer_idx = 0;
        replay.run(&[Check::err(TapeError::AlreadySigned.into())]);
    }
}
