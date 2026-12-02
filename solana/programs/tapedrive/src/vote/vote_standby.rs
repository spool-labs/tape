//! Record one group's aggregate signature on a standby vote

use tape_api::event::{StandbyVoted, VoteRecorded};
use tape_api::program::prelude::*;
use tape_core::cert::{standby_vote_hash, StandbyVoteMessage};
use tape_crypto::bls12254::min_sig::*;

/// Verify a group's aggregate BLS signature and record its vote for a standby
pub fn process_vote_standby(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteStandby::try_from_bytes(data)?;
    let [
        fee_payer_info,
        system_info,
        voting_epoch_info,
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

    // Standby votes close at Closing, matching joins and evictions so every
    // node builds the next epoch's assignment from the same standby pool.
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

    let indices = system.signers(&args.bitmap)?;
    let weight = indices.len() as u64;
    if weight < system.thresholds()?.evict {
        return Err(TapeError::NoQuorum.into());
    }

    let mut pubkeys = Vec::with_capacity(indices.len());
    for spool_index in &indices {
        let spool = curr_group
            .spools
            .get(*spool_index)
            .ok_or(TapeError::BadMember)?;
        pubkeys.push(spool.bls_pubkey.0);
    }

    let decompressed_sig = G1Point::try_from(&args.signature.0)
        .map_err(|_| TapeError::BadSignature)?;

    let message = StandbyVoteMessage::new(
        voting_epoch_id,
        voting_epoch.nonce,
        args.standby,
        args.spool,
    )
    .to_bytes();

    verify_aggregate(message, &pubkeys, &decompressed_sig)
        .map_err(|_| TapeError::BadSignature)?;

    let vote_hash = standby_vote_hash(args.standby, args.spool);
    let (vote_address, _) = standby_vote_pda(voting_epoch_id, target_epoch_id, vote_hash);
    vote_info
        .is_writable()?
        .has_address(&vote_address.into())?
        .is_type::<Vote>(&tapedrive::ID)?;

    let (vote, bitmap) = Vote::read_mut(vote_info, &tapedrive::ID)?;
    if vote.kind != VoteKind::Standby as u64
        || vote.hash != vote_hash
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

    // Land at a 2/3 supermajority of groups, running the landing event only
    // when this vote crosses the threshold.
    let is_landing = is_supermajority(signed_groups, voting_epoch.total_groups)
        && !is_supermajority(signed_groups - 1, voting_epoch.total_groups);

    if is_landing {
        StandbyVoted {
            standby: args.standby,
            spool: args.spool,
            epoch: voting_epoch_id,
        }
        .emit(event_info, program_info)?;
    }

    VoteRecorded {
        kind: VoteKind::Standby as u64,
        vote: vote_address,
        voting_epoch: voting_epoch_id,
        target_epoch: target_epoch_id,
        hash: vote_hash,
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
    use solana_account::Account;
    use tape_crypto::Hash;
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
        nonce: Hash,
        sks: Vec<BlsPrivateKey>,
        group: Group,
        group_id: GroupIndex,
        total_groups: u64,
        phase: u64,
        signers: usize,
        sign_epoch: EpochNumber,
        sign_nonce: Hash,
        vote_bitmap: Vec<u8>,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_groups(GroupIndex(0), 1)
        }

        fn with_groups(group_id: GroupIndex, total_groups: u64) -> Self {
            let nonce = Hash::new_unique();
            let standby = Address::new([0xDD; 32]);
            let spool = GroupIndex(0).spool_at(3);
            let (sks, group) = make_group(VOTING_EPOCH, group_id);

            Self {
                base: permissionless_system(),
                fee_payer: Pubkey::new_unique(),
                standby,
                spool,
                nonce,
                sks,
                group,
                group_id,
                total_groups,
                phase: EpochPhase::Active as u64,
                signers: SUPERMAJORITY,
                sign_epoch: VOTING_EPOCH,
                sign_nonce: nonce,
                vote_bitmap: vec![0u8; bytes_for_members(total_groups as usize)],
            }
        }

        fn vote_hash(&self) -> Hash {
            standby_vote_hash(self.standby, self.spool)
        }

        fn vote_address(&self) -> Address {
            standby_vote_pda(VOTING_EPOCH, TARGET_EPOCH, self.vote_hash()).0
        }

        fn vote(&self) -> Vote {
            Vote {
                kind: VoteKind::Standby as u64,
                hash: self.vote_hash(),
                voting_epoch: VOTING_EPOCH,
                target_epoch: TARGET_EPOCH,
                registered_by: self.fee_payer,
                bitmap: Tail::new(
                    self.vote_bitmap.len() as u64,
                    self.vote_bitmap.len() as u64,
                ),
            }
        }

        fn sign(&self, spool: SpoolIndex) -> (SpoolBitmap, BlsSignature) {
            let signed_indices: Vec<usize> = (0..self.signers).collect();
            let bitmap = SpoolBitmap::from_indices(&signed_indices);
            let message = StandbyVoteMessage::new(
                self.sign_epoch,
                self.sign_nonce,
                self.standby,
                spool,
            )
            .to_bytes();

            let mut partials = Vec::with_capacity(signed_indices.len());
            for index in &signed_indices {
                partials.push(self.sks[*index].sign(message).expect("partial signature"));
            }
            let aggregate = BlsSignature::aggregate(&partials).expect("aggregate signature");

            (bitmap, aggregate)
        }

        fn accounts(&self) -> Vec<(Pubkey, Account)> {
            let system = System {
                current_epoch: VOTING_EPOCH,
                ..self.base
            };
            let voting_epoch = Epoch {
                id: VOTING_EPOCH,
                nonce: self.nonce,
                total_groups: self.total_groups,
                state: EpochState {
                    phase: self.phase,
                    ..EpochState::zeroed()
                },
                ..Epoch::zeroed()
            };

            vec![
                sol(self.fee_payer, 1_000_000_000),
                pda(system_pda().0, system.pack(), tapedrive::ID),
                pda(epoch_pda(VOTING_EPOCH).0, voting_epoch.pack(), tapedrive::ID),
                pda(
                    group_pda(VOTING_EPOCH, self.group_id).0,
                    self.group.pack(),
                    tapedrive::ID,
                ),
                pda(
                    self.vote_address(),
                    self.vote().pack_with(&self.vote_bitmap),
                    tapedrive::ID,
                ),
            ]
        }

        fn run(&self, checks: &[Check]) -> TestEnv {
            let (bitmap, aggregate) = self.sign(self.spool);
            let instruction = build_vote_standby_ix(
                self.fee_payer.into(),
                VOTING_EPOCH,
                self.standby,
                self.spool,
                self.group_id,
                bitmap,
                aggregate,
            );

            let env = test_env();
            env.process_instruction(&instruction, &self.accounts(), checks);
            env
        }
    }

    // the crossing vote updates the bitmap and emits StandbyVoted then VoteRecorded
    #[test]
    fn standby_lands() {
        let mut fixture = Fixture::with_groups(GroupIndex(2), 4);
        fixture.vote_bitmap = vec![0b0000_0011];
        let expected_vote = fixture.vote().pack_with(&[0b0000_0111]);

        let env = fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.vote_address()))
                .data(expected_vote.as_ref())
                .build(),
        ]);

        let landed = env.events_of(EventType::StandbyVoted);
        assert_eq!(landed.len(), 1);
        let voted = StandbyVoted::try_from_bytes(&landed[0]).expect("StandbyVoted bytes");
        assert_eq!(voted.standby, fixture.standby);
        assert_eq!(voted.spool, fixture.spool);
        assert_eq!(voted.epoch, VOTING_EPOCH);

        let recorded = env.events_of(EventType::VoteRecorded);
        assert_eq!(recorded.len(), 1);
        let vote_event = VoteRecorded::try_from_bytes(&recorded[0]).expect("VoteRecorded bytes");
        assert_eq!(vote_event.kind, VoteKind::Standby as u64);
        assert_eq!(vote_event.vote, fixture.vote_address());
        assert_eq!(vote_event.voting_epoch, VOTING_EPOCH);
        assert_eq!(vote_event.target_epoch, TARGET_EPOCH);
        assert_eq!(vote_event.hash, fixture.vote_hash());
        assert_eq!(vote_event.signed_groups, 3);
        assert_eq!(vote_event.total_groups, 4);
    }

    // a group signing after landing records its bit without emitting a second StandbyVoted
    #[test]
    fn after_landing() {
        let mut fixture = Fixture::with_groups(GroupIndex(3), 4);
        fixture.vote_bitmap = vec![0b0000_0111];
        let expected_vote = fixture.vote().pack_with(&[0b0000_1111]);

        let env = fixture.run(&[
            Check::success(),
            Check::account(&Pubkey::from(fixture.vote_address()))
                .data(expected_vote.as_ref())
                .build(),
        ]);

        assert!(env.events_of(EventType::StandbyVoted).is_empty());
        assert_eq!(env.events_of(EventType::VoteRecorded).len(), 1);
    }

    // a vote signed for another spool is refused against this Vote account
    #[test]
    fn other_spool() {
        let fixture = Fixture::new();
        let other = GroupIndex(0).spool_at(4);
        let (bitmap, aggregate) = fixture.sign(other);
        let mut instruction = build_vote_standby_ix(
            fixture.fee_payer.into(),
            VOTING_EPOCH,
            fixture.standby,
            other,
            fixture.group_id,
            bitmap,
            aggregate,
        );
        instruction.accounts[4].pubkey = Pubkey::from(fixture.vote_address());

        test_env().process_instruction(
            &instruction,
            &fixture.accounts(),
            &[Check::err(ProgramError::InvalidAccountData)],
        );
    }

    // an aggregate signed over the target epoch fails signature verification
    #[test]
    fn target_epoch_signed() {
        let mut fixture = Fixture::new();
        fixture.sign_epoch = TARGET_EPOCH;

        fixture.run(&[Check::err(TapeError::BadSignature.into())]);
    }

    // an aggregate signed over a different nonce fails signature verification
    #[test]
    fn wrong_nonce() {
        let mut fixture = Fixture::new();
        fixture.sign_nonce = Hash::new_unique();

        fixture.run(&[Check::err(TapeError::BadSignature.into())]);
    }

    // thirteen signers in a twenty-member group fall below quorum
    #[test]
    fn below_threshold() {
        let mut fixture = Fixture::new();
        fixture.signers = SUPERMAJORITY - 1;

        fixture.run(&[Check::err(TapeError::NoQuorum.into())]);
    }

    // a group that already voted cannot record a second vote on the same account
    #[test]
    fn already_signed() {
        let mut fixture = Fixture::new();
        fixture.vote_bitmap = vec![1u8];

        fixture.run(&[Check::err(TapeError::AlreadySigned.into())]);
    }

    // standby votes are refused once the voting epoch enters Closing
    #[test]
    fn vote_closing() {
        let mut fixture = Fixture::new();
        fixture.phase = EpochPhase::Closing as u64;

        fixture.run(&[Check::err(TapeError::BadEpochState.into())]);
    }
}
