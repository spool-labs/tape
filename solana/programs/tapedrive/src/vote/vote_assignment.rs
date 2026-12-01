use tape_api::event::VoteRecorded;
use tape_api::program::prelude::*;
use tape_core::cert::{hash_assignment_vote, AssignmentVoteMessage};
use tape_crypto::bls12254::min_sig::*;

pub fn process_vote_assignment(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteAssignment::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        voting_epoch_info,
        target_epoch_info,
        curr_group_info,
        vote_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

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
    // A zero root on the epoch reads as no root, so a second proposal could
    // land over it.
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

    let indices = system.signers(&args.bitmap)?;
    let weight = indices.len() as u64;
    if weight < system.thresholds()?.assignment {
        return Err(TapeError::NoQuorum.into());
    }

    if indices.is_empty() {
        return Err(TapeError::NoSigners.into());
    }

    let mut pubkeys = Vec::with_capacity(indices.len());
    for spool_index in &indices {
        let spool = curr_group.spools.get(*spool_index).ok_or(TapeError::BadMember)?;
        pubkeys.push(spool.bls_pubkey.0);
    }

    let decompressed_sig = G1Point::try_from(&args.signature.0)
        .map_err(|_| TapeError::BadSignature)?;

    let message = AssignmentVoteMessage::new(target_epoch_id, target_epoch.nonce, args.hash)
        .to_bytes();

    verify_aggregate(message, &pubkeys, &decompressed_sig)
        .map_err(|_| TapeError::BadSignature)?;

    let (vote_address, _) = assignment_vote_pda(voting_epoch_id, target_epoch_id, args.hash);
    vote_info
        .is_writable()?
        .has_address(&vote_address.into())?
        .is_type::<Vote>(&tapedrive::ID)?;

    let (vote, bitmap) = Vote::read_mut(vote_info, &tapedrive::ID)?;
    if vote.kind != VoteKind::Assignment as u64
        || vote.hash != args.hash
        || vote.voting_epoch != voting_epoch_id
        || vote.target_epoch != target_epoch_id
    {
        return Err(TapeError::UnexpectedState.into());
    }

    let bits = usize::try_from(voting_epoch.total_groups)
        .map_err(|_| ProgramError::InvalidInstructionData)?;

    if bitmap.len() < bytes_for_members(bits) {
        return Err(TapeError::UnexpectedState.into());
    }

    let group_index = usize::try_from(group_id.0)
        .map_err(|_| ProgramError::InvalidInstructionData)?;

    let mut bitmap = BitmapMut::new(bitmap, bits);
    if bitmap.is_set(group_index) {
        return Err(TapeError::AlreadySigned.into());
    }

    bitmap.set(group_index);
    let signed_groups = bitmap.count_ones() as u64;
    let landed = signed_groups == voting_epoch.total_groups;

    if landed {
        // Each proposal lands once, so a root already in place is another
        // proposal's.
        if target_epoch.has_assignment_hash() {
            return Err(TapeError::UnexpectedState.into());
        }

        target_epoch.assignment_hash = args.root;
        target_epoch.preferences = args.settings;
    }

    VoteRecorded {
        kind: VoteKind::Assignment as u64,
        vote: vote_address,
        voting_epoch: voting_epoch_id,
        target_epoch: target_epoch_id,
        hash: args.hash,
        group: group_id,
        signer_count: weight,
        signed_groups,
        total_groups: voting_epoch.total_groups,
        bitmap: args.bitmap,
    }
    .emit(event_info, program_info)?;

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

    // One group's vote on a proposal. The defaults sign at the threshold and
    // send the root and the settings the vote hash was made from. Each knob
    // isolates one refusal.
    struct Fixture {
        base: System,
        fee_payer: Pubkey,
        nonce: Hash,
        sks: Vec<BlsPrivateKey>,
        group: Group,
        group_id: GroupIndex,
        total_groups: u64,
        phase: u64,
        vote_hash: Hash,
        root: Hash,
        settings: NodePreferences,
        signers: Vec<usize>,
        bits: Vec<usize>,
        vote_bitmap: Vec<u8>,
        landed_root: Hash,
    }

    impl Fixture {
        fn new(base: System) -> Self {
            Self::with_groups(base, GroupIndex(0), 1)
        }

        // The signing group casts its vote among total_groups groups.
        fn with_groups(base: System, group_id: GroupIndex, total_groups: u64) -> Self {
            Self::with_settings(base, group_id, total_groups, settings())
        }

        // The proposal's vote hash covers a fresh root and the given settings.
        fn with_settings(
            base: System,
            group_id: GroupIndex,
            total_groups: u64,
            settings: NodePreferences,
        ) -> Self {
            let profile = base.code().expect("profile");
            let threshold = base.thresholds().expect("thresholds").assignment as usize;
            let (sks, group) = make_group_of(VOTING_EPOCH, group_id, profile);
            let root = Hash::new_unique();
            let signers: Vec<usize> = (0..threshold).collect();

            Self {
                base,
                fee_payer: Pubkey::new_unique(),
                nonce: Hash::new_unique(),
                sks,
                group,
                group_id,
                total_groups,
                phase: EpochPhase::Closing as u64,
                vote_hash: hash_assignment_vote(&root, &settings),
                root,
                settings,
                bits: signers.clone(),
                signers,
                vote_bitmap: vec![0u8; bytes_for_members(total_groups as usize)],
                landed_root: Hash::zeroed(),
            }
        }

        fn vote_address(&self) -> Address {
            assignment_vote_pda(VOTING_EPOCH, TARGET_EPOCH, self.vote_hash).0
        }

        fn vote(&self) -> Vote {
            Vote {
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

        // The target epoch after this proposal landed.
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

            let message =
                AssignmentVoteMessage::new(TARGET_EPOCH, self.nonce, self.vote_hash).to_bytes();
            let mut partials = Vec::with_capacity(self.signers.len());
            for signer in &self.signers {
                partials.push(self.sks[*signer].sign(message).expect("partial"));
            }
            let signature = BlsSignature::aggregate(&partials).expect("aggregate");

            let instruction = build_vote_assignment_ix(
                self.fee_payer.into(),
                VOTING_EPOCH,
                self.vote_hash,
                self.group_id,
                SpoolBitmap::from_indices(&self.bits),
                signature,
                self.root,
                self.settings,
            );

            let (group_address, _) = group_pda(VOTING_EPOCH, self.group_id);
            let vote_data = self.vote().pack_with(&self.vote_bitmap);

            let accounts = vec![
                sol(self.fee_payer, 1_000_000_000),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(epoch_pda(VOTING_EPOCH).0, voting_epoch.pack(), tapedrive::ID),
                pda(epoch_pda(TARGET_EPOCH).0, self.target_epoch().pack(), tapedrive::ID),
                pda(group_address, self.group.pack(), tapedrive::ID),
                pda(self.vote_address(), vote_data, tapedrive::ID),
            ];

            test_env().process_instruction(&instruction, &accounts, checks);
        }
    }

    // a settings result inside the bounds of the test System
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
        }
    }

    // tapenet lands a group's assignment vote on f + 1 signers and refuses f
    #[test]
    fn vote_assignment() {
        let tapenet = permissionless_system();
        assert_eq!(tapenet.thresholds().expect("thresholds").assignment, 7);

        threshold_case(tapenet);
    }

    // a 3-of-4 cluster lands a group's assignment vote on three signers and refuses two
    #[test]
    fn trusted_vote() {
        let narrow = trusted_system(NARROW);
        assert_eq!(narrow.thresholds().expect("thresholds").assignment, 3);

        threshold_case(narrow);

        // One live signer short, topped up with a bit past the profile's n.
        let mut padded = Fixture::new(narrow);
        padded.signers.pop();
        padded.bits.pop();
        padded.bits.push(MAX_GROUP_SIZE - 1);

        padded.run(&[Check::err(TapeError::BadMember.into())]);
    }

    // A vote lands at the System's assignment threshold and is refused one
    // below it. The landing writes the root and the settings to the target
    // epoch.
    fn threshold_case(base: System) {
        let mut low = Fixture::new(base);
        low.signers.pop();
        low.bits.pop();

        low.run(&[Check::err(TapeError::NoQuorum.into())]);

        let fixture = Fixture::new(base);

        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.landed_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.vote_address()))
                .data(fixture.vote().pack_with(&[1u8]).as_ref())
                .build(),
        ]);
    }

    // a root other than the one in the vote hash is refused
    #[test]
    fn bad_root() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.root = Hash::new_unique();

        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);
    }

    // a zero root is refused at the first vote, with the vote hash made from
    // it and other groups still to sign
    #[test]
    fn zero_root() {
        let mut fixture = Fixture::with_groups(permissionless_system(), GroupIndex(0), 2);
        fixture.root = Hash::zeroed();
        fixture.vote_hash = hash_assignment_vote(&fixture.root, &fixture.settings);

        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);
    }

    // settings other than the ones in the vote hash are refused
    #[test]
    fn bad_settings() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.settings.storage_price = TAPE(951);

        fixture.run(&[Check::err(TapeError::BadVoteHash.into())]);
    }

    // settings outside the bounds are refused at the first vote, with the
    // vote hash made from them and other groups still to sign
    #[test]
    fn out_of_bounds() {
        let base = permissionless_system();
        let long_epoch = EpochDuration(TEST_MAX_EPOCH_DURATION.0 + 1);
        let fast_decay = BasisPoints(MAX_SUBSIDY_DECAY_BPS.0 + 1);
        let outside = [
            NodePreferences { spool_groups: MAX_LIVE_GROUPS + 1, ..settings() },
            NodePreferences { spool_groups: 0, ..settings() },
            NodePreferences { committee_size: MAX_GROUP_SIZE as u64 - 1, ..settings() },
            NodePreferences { epoch_duration: long_epoch, ..settings() },
            NodePreferences { subsidy_decay_bps: fast_decay, ..settings() },
        ];

        for settings in outside {
            let fixture = Fixture::with_settings(base, GroupIndex(0), 2, settings);

            fixture.run(&[Check::err(TapeError::BadSettings.into())]);
        }
    }

    // a vote with other groups still to sign records the group and leaves the
    // target epoch alone
    #[test]
    fn first_group() {
        let fixture = Fixture::with_groups(permissionless_system(), GroupIndex(0), 2);

        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.target_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.vote_address()))
                .data(fixture.vote().pack_with(&[0b0000_0001]).as_ref())
                .build(),
        ]);
    }

    // the last group's vote writes the root and the settings to the target epoch
    #[test]
    fn last_group() {
        let mut fixture = Fixture::with_groups(permissionless_system(), GroupIndex(1), 2);
        fixture.vote_bitmap = vec![0b0000_0001];

        fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(epoch_pda(TARGET_EPOCH).0))
                .data(fixture.landed_epoch().pack().as_ref())
                .build(),
            Check::account(&Pubkey::from(fixture.vote_address()))
                .data(fixture.vote().pack_with(&[0b0000_0011]).as_ref())
                .build(),
        ]);
    }

    // a second proposal can't land over the root an earlier one wrote
    #[test]
    fn second_landing() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.landed_root = Hash::new_unique();

        fixture.run(&[Check::err(TapeError::UnexpectedState.into())]);
    }

    // a group that already signed can't sign the same proposal again
    #[test]
    fn replay() {
        let mut fixture = Fixture::with_groups(permissionless_system(), GroupIndex(0), 2);
        fixture.vote_bitmap = vec![0b0000_0001];

        fixture.run(&[Check::err(TapeError::AlreadySigned.into())]);
    }

    // a vote is refused until the commit moves the epoch to Closing
    #[test]
    fn wrong_phase() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.phase = EpochPhase::Active as u64;

        fixture.run(&[Check::err(TapeError::BadEpochState.into())]);
    }

    // an aggregate signed with a key outside the bitmap is refused
    #[test]
    fn bad_signature() {
        let mut fixture = Fixture::new(permissionless_system());
        fixture.signers[0] = fixture.sks.len() - 1;

        fixture.run(&[Check::err(TapeError::BadSignature.into())]);
    }
}
