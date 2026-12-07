use tape_api::program::prelude::*;

use crate::vote::helpers::{record_vote, verify_spool_signer};

pub fn process_vote_assignment(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteAssignment::try_from_bytes(data)?;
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

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let voting_epoch_id = system.current_epoch;
    let target_epoch_id = voting_epoch_id.next();

    let voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    if voting_epoch.state.phase != EpochPhase::Closing as u64 {
        return Err(TapeError::BadEpochState.into());
    }

    let target_epoch = target_epoch_info
        .is_writable()?
        .is_epoch(target_epoch_id)?
        .as_account_mut::<Epoch>(&tapedrive::ID)?;

    // Every vote carries the root and the settings its group signed for, so a
    // proposal that can never land is refused at its first vote.
    if hash_assignment_vote(&args.root, &args.settings) != args.hash {
        return Err(TapeError::BadVoteHash.into());
    }
    if args.root == Hash::zeroed() {
        return Err(TapeError::BadVoteHash.into());
    }
    if !args.settings.is_within(&system.get_preference_bounds()?) {
        return Err(TapeError::BadSettings.into());
    }

    let group_id = args.group;
    if group_id.0 >= voting_epoch.total_groups {
        return Err(TapeError::BadMember.into());
    }

    let curr_group = curr_group_info
        .is_group(voting_epoch_id, group_id)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(vote_authority_info, system, curr_group, args.spool_index)?;

    let (proposal_address, _) =
        assignment_proposal_pda(voting_epoch_id, target_epoch_id, args.hash);
    let group_index =
        usize::try_from(group_id.0).map_err(|_| ProgramError::InvalidInstructionData)?;

    let outcome = record_vote(
        fee_payer_info,
        system_program_info,
        proposal_info,
        vote_info,
        proposal_address,
        VoteKind::Assignment,
        args.hash,
        voting_epoch_id,
        target_epoch_id,
        group_id,
        spool_idx,
        system.thresholds()?.assignment,
        group_index,
        voting_epoch.total_groups,
    )?;

    if outcome.group_crossed && outcome.signed_groups == voting_epoch.total_groups {
        if target_epoch.has_assignment_hash() {
            return Err(TapeError::UnexpectedState.into());
        }

        target_epoch.assignment_hash = args.root;
        target_epoch.preferences = args.settings;
    }

    outcome.emit_if_crossed(
        VoteKind::Assignment,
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

    const VOTING_EPOCH: EpochNumber = EpochNumber(12);
    const TARGET_EPOCH: EpochNumber = EpochNumber(13);
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        nonce: Hash,
        vote_auths: Vec<Pubkey>,
        group: Group,
        group_id: GroupIndex,
        total_groups: u64,
        phase: u64,
        vote_hash: Hash,
        root: Hash,
        settings: NodePreferences,
        pre_members: Vec<usize>,
        signer_idx: usize,
        signer_key_override: Option<Pubkey>,
        vote_bitmap: Vec<u8>,
        landed_root: Hash,
    }

    impl Fixture {
        fn new(base: System) -> Self {
            Self::with_groups(base, GroupIndex(0), 1)
        }

        fn with_groups(base: System, group_id: GroupIndex, total_groups: u64) -> Self {
            Self::with_settings(base, group_id, total_groups, settings())
        }

        fn with_settings(
            base: System,
            group_id: GroupIndex,
            total_groups: u64,
            settings: NodePreferences,
        ) -> Self {
            let profile = base.code().expect("profile");
            let threshold = base.thresholds().expect("thresholds").assignment as usize;
            let (vote_auths, group) = make_group_of(VOTING_EPOCH, group_id, profile);
            let root = Hash::new_unique();
            let pre_members: Vec<usize> = (0..threshold - 1).collect();

            Self {
                base,
                fee_payer: Pubkey::new_unique(),
                nonce: Hash::new_unique(),
                vote_auths,
                group,
                group_id,
                total_groups,
                phase: EpochPhase::Closing as u64,
                vote_hash: hash_assignment_vote(&root, &settings),
                root,
                settings,
                pre_members,
                signer_idx: threshold - 1,
                signer_key_override: None,
                vote_bitmap: vec![0u8; bytes_for_members(total_groups as usize)],
                landed_root: Hash::zeroed(),
            }
        }

        fn proposal_address(&self) -> Address {
            assignment_proposal_pda(VOTING_EPOCH, TARGET_EPOCH, self.vote_hash).0
        }

        fn vote_address(&self) -> Address {
            vote_pda(self.proposal_address(), self.group_id).0
        }

        fn proposal(&self) -> Proposal {
            Proposal {
                kind: VoteKind::Assignment as u64,
                hash: self.vote_hash,
                voting_epoch: VOTING_EPOCH,
                target_epoch: TARGET_EPOCH,
                registered_by: self.fee_payer,
                bitmap: Tail::new(self.vote_bitmap.len() as u64, self.vote_bitmap.len() as u64),
            }
        }

        fn target_epoch(&self) -> Epoch {
            Epoch {
                id: TARGET_EPOCH,
                nonce: self.nonce,
                assignment_hash: self.landed_root,
                joined_count: MAX_GROUP_SIZE as u64,
                ..Epoch::zeroed()
            }
        }

        fn landed_epoch(&self) -> Epoch {
            Epoch {
                assignment_hash: self.root,
                preferences: self.settings,
                ..self.target_epoch()
            }
        }

        fn run(&self, checks: &[Check]) {
            let system = System {
                current_epoch: VOTING_EPOCH,
                min_epoch_duration: TEST_MIN_EPOCH_DURATION,
                max_epoch_duration: TEST_MAX_EPOCH_DURATION,
                ..self.base
            };
            let voting_epoch = Epoch {
                id: VOTING_EPOCH,
                state: EpochState {
                    phase: self.phase,
                    ..EpochState::zeroed()
                },
                total_groups: self.total_groups,
                ..Epoch::zeroed()
            };

            let signer = self
                .signer_key_override
                .unwrap_or(self.vote_auths[self.signer_idx.min(self.vote_auths.len() - 1)]);

            let instruction = build_vote_assignment_ix(
                self.fee_payer.into(),
                signer.into(),
                VOTING_EPOCH,
                self.vote_hash,
                self.group_id,
                self.signer_idx as u64,
                self.root,
                self.settings,
            );

            let (group_address, _) = group_pda(VOTING_EPOCH, self.group_id);
            let proposal_data = self.proposal().pack_with(&self.vote_bitmap);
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
                pda(group_address, self.group.pack(), tapedrive::ID),
                pda(self.proposal_address(), proposal_data, tapedrive::ID),
                vote_account,
                system_program(),
            ];

            test_env().process_instruction(&instruction, &accounts, checks);
        }
    }

    fn settings() -> NodePreferences {
        NodePreferences {
            committee_size: 64,
            spool_groups: 4,
            burn_fee_bps: BasisPoints(1_000),
            subsidy_decay_bps: DEFAULT_SUBSIDY_DECAY_BPS,
            network_capacity: StorageUnits::mb(2_048),
            storage_price: TAPE(950),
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

    #[test]
    fn vote_assignment() {
        let fixture = Fixture::new(permissionless_system());
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.landed_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(fixture.proposal().pack_with(&[1u8]).as_ref())
                .build(),
        ]);
    }

    #[test]
    fn trusted_vote() {
        let fixture = Fixture::new(trusted_system(NARROW));
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.landed_epoch().pack().as_ref())
                .build(),
        ]);

        let mut oob = Fixture::new(trusted_system(NARROW));
        oob.signer_idx = 4;
        oob.run(&[Check::err(TapeError::BadMember.into())]);
    }

    #[test]
    fn bad_root_and_zero_root_and_bad_settings() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.root = Hash::new_unique();
        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);

        let mut fixture = Fixture::with_groups(permissionless_system(), GroupIndex(0), 2);
        fixture.root = Hash::zeroed();
        fixture.vote_hash = hash_assignment_vote(&fixture.root, &fixture.settings);
        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);

        let mut fixture = Fixture::new(permissionless_system());
        fixture.settings.storage_price = TAPE(951);
        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);
    }

    #[test]
    fn out_of_bounds_settings() {
        let base = permissionless_system();
        let outside = [
            NodePreferences { spool_groups: MAX_LIVE_GROUPS + 1, ..settings() },
            NodePreferences { spool_groups: 0, ..settings() },
            NodePreferences { committee_size: MAX_GROUP_SIZE as u64 - 1, ..settings() },
            NodePreferences { block_size: 0, ..settings() },
            NodePreferences { block_size: MAX_BLOCK_SIZE + 1, ..settings() },
            NodePreferences { upload_window: 0, ..settings() },
            NodePreferences { upload_window: MAX_UPLOAD_WINDOW + 1, ..settings() },
            NodePreferences { block_fee: SOL(MAX_BLOCK_FEE.0 + 1), ..settings() },
        ];
        for s in outside {
            let fixture = Fixture::with_settings(base, GroupIndex(0), 2, s);
            fixture.run(&[Check::err(TapeError::BadSettings.into())]);
        }
    }

    #[test]
    fn first_and_last_group() {
        let fixture = Fixture::with_groups(permissionless_system(), GroupIndex(0), 2);
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.target_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(fixture.proposal().pack_with(&[0b0000_0001]).as_ref())
                .build(),
        ]);

        let mut fixture = Fixture::with_groups(permissionless_system(), GroupIndex(1), 2);
        fixture.vote_bitmap = vec![0b0000_0001];
        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.landed_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.proposal_address()))
                .data(fixture.proposal().pack_with(&[0b0000_0011]).as_ref())
                .build(),
        ]);
    }

    #[test]
    fn duplicate_member_and_wrong_signer_and_wrong_phase() {
        let mut replay = Fixture::new(permissionless_system());
        replay.signer_idx = 0; // already in pre_members
        replay.run(&[Check::err(TapeError::AlreadySigned.into())]);

        let mut bad_signer = Fixture::new(permissionless_system());
        bad_signer.signer_key_override = Some(Pubkey::new_unique());
        bad_signer.run(&[Check::err(TapeError::BadMember.into())]);

        let mut wrong_phase = Fixture::new(permissionless_system());
        wrong_phase.phase = EpochPhase::Active as u64;
        wrong_phase.run(&[Check::err(TapeError::BadEpochState.into())]);
    }
}
