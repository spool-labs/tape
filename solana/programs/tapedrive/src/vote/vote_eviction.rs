use tape_api::event::NodeEvicted;
use tape_api::program::prelude::*;

use crate::vote::helpers::{record_vote, verify_spool_signer};

pub fn process_vote_eviction(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteEviction::try_from_bytes(data)?;
    let [
        fee_payer_info,
        vote_authority_info,
        system_info,
        voting_epoch_info,
        target_epoch_info,
        curr_group_info,
        proposal_info,
        vote_info,
        node_info,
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

    let target_epoch = target_epoch_info
        .is_writable()?
        .is_epoch(target_epoch_id)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    let group_id = args.group;
    if group_id.0 >= voting_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    let curr_group = curr_group_info
        .is_group(voting_epoch_id, group_id)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(vote_authority_info, system, curr_group, args.spool_index)?;

    let node_hash = eviction_vote_hash(args.node);
    let (proposal_address, _) =
        eviction_proposal_pda(voting_epoch_id, target_epoch_id, args.node);
    let group_index =
        usize::try_from(group_id.0).map_err(|_| ProgramError::InvalidInstructionData)?;

    let outcome = record_vote(
        fee_payer_info,
        system_program_info,
        proposal_info,
        vote_info,
        proposal_address,
        VoteKind::Eviction,
        node_hash,
        voting_epoch_id,
        target_epoch_id,
        group_id,
        spool_idx,
        system.thresholds()?.evict,
        group_index,
        voting_epoch.total_groups,
    )?;

    if outcome.group_crossed {
        let landed = is_supermajority(outcome.signed_groups, voting_epoch.total_groups)
            && !is_supermajority(outcome.signed_groups - 1, voting_epoch.total_groups);

        if landed {
            let node = node_info
                .is_writable()?
                .has_address(&args.node.into())?
                .as_account_mut::<Node>(&tapedrive::ID)?;
            node.suspended_until = target_epoch_id;

            if let Some(seat) = node.clear_seat(target_epoch_id) {
                target_epoch.joined_count = target_epoch
                    .joined_count
                    .checked_sub(1)
                    .ok_or(TapeError::UnexpectedState)?;

                target_epoch.joined_stake = target_epoch
                    .joined_stake
                    .checked_sub(seat.stake)
                    .ok_or(TapeError::UnexpectedState)?;
            }

            NodeEvicted {
                node: args.node,
                target_epoch: target_epoch_id,
            }
            .emit(event_info, program_info)?;
        }

        outcome.emit_if_crossed(
            VoteKind::Eviction,
            proposal_address,
            voting_epoch_id,
            target_epoch_id,
            node_hash,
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
    use super::*;
    use tape_core::encoding::RSParams;
    use tape_test::*;

    const VOTING_EPOCH: EpochNumber = EpochNumber(12);
    const TARGET_EPOCH: EpochNumber = EpochNumber(13);
    const SUPERMAJORITY: usize = 14;
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
    const SEAT_STAKE: Coin<TAPE> = TAPE(700);
    const JOINED_COUNT: u64 = 25;
    const JOINED_STAKE: Coin<TAPE> = TAPE(30_000);

    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        node: Address,
        vote_auths: Vec<Pubkey>,
        group: Group,
        group_id: GroupIndex,
        total_groups: u64,
        phase: u64,
        pre_members: Vec<usize>,
        signer_idx: usize,
        vote_bitmap: Vec<u8>,
        has_seat: bool,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_groups(GroupIndex(0), 1)
        }

        fn with_groups(group_id: GroupIndex, total_groups: u64) -> Self {
            let node = Address::new([0xEE; 32]);
            let (vote_auths, group) = make_group(VOTING_EPOCH, group_id);

            Self {
                base: permissionless_system(),
                fee_payer: Pubkey::new_unique(),
                node,
                vote_auths,
                group,
                group_id,
                total_groups,
                phase: 0,
                pre_members: (0..SUPERMAJORITY - 1).collect(),
                signer_idx: SUPERMAJORITY - 1,
                vote_bitmap: vec![0u8; bytes_for_members(total_groups as usize)],
                has_seat: true,
            }
        }

        fn narrow() -> Self {
            let (vote_auths, group) = make_group_of(VOTING_EPOCH, GroupIndex(0), NARROW);
            Self {
                base: trusted_system(NARROW),
                vote_auths,
                group,
                pre_members: vec![0, 1],
                signer_idx: 2,
                ..Self::new()
            }
        }

        fn proposal_address(&self) -> Address {
            eviction_proposal_pda(VOTING_EPOCH, TARGET_EPOCH, self.node).0
        }

        fn vote_address(&self) -> Address {
            vote_pda(self.proposal_address(), self.group_id).0
        }

        fn proposal(&self) -> Proposal {
            Proposal {
                kind: VoteKind::Eviction as u64,
                hash: eviction_vote_hash(self.node),
                voting_epoch: VOTING_EPOCH,
                target_epoch: TARGET_EPOCH,
                registered_by: self.fee_payer,
                bitmap: Tail::new(self.vote_bitmap.len() as u64, self.vote_bitmap.len() as u64),
            }
        }

        fn node_account(&self) -> Node {
            let mut node = Node {
                authority: self.node,
                ..Node::zeroed()
            };
            node.set_seat(Seat::new(VOTING_EPOCH, SEAT_STAKE));
            if self.has_seat {
                node.set_seat(Seat::new(TARGET_EPOCH, SEAT_STAKE));
            }
            node
        }

        fn evicted_node(&self) -> Node {
            let mut node = self.node_account();
            node.suspended_until = TARGET_EPOCH;
            node.clear_seat(TARGET_EPOCH);
            node
        }

        fn target_epoch(&self) -> Epoch {
            Epoch {
                id: TARGET_EPOCH,
                joined_count: JOINED_COUNT,
                joined_stake: JOINED_STAKE,
                ..Epoch::zeroed()
            }
        }

        fn reduced_epoch(&self) -> Epoch {
            Epoch {
                joined_count: JOINED_COUNT - 1,
                joined_stake: TAPE(JOINED_STAKE.0 - SEAT_STAKE.0),
                ..self.target_epoch()
            }
        }

        fn run(&self, checks: &[Check]) {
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

            let signer = self.vote_auths[self.signer_idx];
            let instruction = build_vote_eviction_ix(
                self.fee_payer.into(),
                signer.into(),
                VOTING_EPOCH,
                self.node,
                self.group_id,
                self.signer_idx as u64,
            );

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

            let accounts = vec![
                sol(self.fee_payer, 1_000_000_000),
                sol(signer, 0),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(epoch_pda(VOTING_EPOCH).0, voting_epoch.pack(), tapedrive::ID),
                pda(epoch_pda(TARGET_EPOCH).0, self.target_epoch().pack(), tapedrive::ID),
                pda(group_pda(VOTING_EPOCH, self.group_id).0, self.group.pack(), tapedrive::ID),
                pda(
                    self.proposal_address(),
                    self.proposal().pack_with(&self.vote_bitmap),
                    tapedrive::ID,
                ),
                vote_account,
                pda(self.node, self.node_account().pack(), tapedrive::ID),
                system_program(),
            ];

            test_env().process_instruction(&instruction, &accounts, checks);
        }
    }

    #[test]
    fn vote_eviction_lands() {
        let fixture = Fixture::new();
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.node))
                .data(fixture.evicted_node().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(fixture.proposal().pack_with(&[1u8]).as_ref())
                .build(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.reduced_epoch().pack().as_ref())
                .build(),
        ]);
    }

    #[test]
    fn vote_eviction_preemptive() {
        let mut fixture = Fixture::new();
        fixture.has_seat = false;
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.node))
                .data(fixture.evicted_node().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.target_epoch().pack().as_ref())
                .build(),
        ]);
    }

    // Rejects eviction votes in the wrong phase or replayed by the same signer.
    #[test]
    fn eviction_wrong_phase_replay() {
        let mut closing = Fixture::new();
        closing.phase = EpochPhase::Closing as u64;
        closing.run(&[Check::err(TapeError::BadEpochState.into())]);

        let mut replay = Fixture::new();
        replay.signer_idx = 0;
        replay.run(&[Check::err(TapeError::AlreadySigned.into())]);
    }

    // Eviction lands under trusted and group supermajority thresholds.
    #[test]
    fn eviction_supermajority() {
        let narrow = Fixture::narrow();
        narrow.run(&[
            Check::success(),
            Check::account(&Pubkey::from(narrow.node))
                .data(narrow.evicted_node().pack().as_ref())
                .build(),
        ]);

        let mut fixture = Fixture::with_groups(GroupIndex(2), 4);
        fixture.vote_bitmap = vec![0b0000_0011];
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.node))
                .data(fixture.evicted_node().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(fixture.proposal().pack_with(&[0b0000_0111]).as_ref())
                .build(),
        ]);

        let mut after = Fixture::with_groups(GroupIndex(3), 4);
        after.vote_bitmap = vec![0b0000_0111];
        after.run(&[
            Check::success(),
            Check::account(&Pubkey::from(after.node))
                .data(after.node_account().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(after.proposal_address()))
                .data(after.proposal().pack_with(&[0b0000_1111]).as_ref())
                .build(),
        ]);
    }
}
