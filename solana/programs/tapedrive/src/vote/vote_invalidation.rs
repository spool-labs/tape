use tape_api::event::TrackInvalidated;
use tape_api::program::prelude::*;

use crate::tape::helpers::verified_tape_address;
use crate::vote::helpers::{record_vote, verify_spool_signer};

pub fn process_vote_invalidation(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = VoteInvalidation::try_from_bytes(data)?;
    let [
        fee_payer_info,
        vote_authority_info,
        system_info,
        voting_epoch_info,
        curr_group_info,
        tape_info,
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
    let _voting_epoch = voting_epoch_info
        .is_epoch(voting_epoch_id)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    let proof = args.proof;
    let track = proof.state;

    let live_group = system.live_group(track.group)?;
    if args.group != live_group {
        return Err(TapeError::BadMember.into());
    }

    let (expected_group_address, _) = group_pda(voting_epoch_id, live_group);
    if expected_group_address != (*curr_group_info.key).into() {
        return Err(TapeError::EpochChanged.into());
    }

    let curr_group = curr_group_info
        .is_group(voting_epoch_id, live_group)?
        .as_account::<Group>(&tapedrive::ID)?;

    let spool_idx = verify_spool_signer(vote_authority_info, system, curr_group, args.spool_index)?;

    let tape = tape_info
        .is_writable()?
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if tape.is_system() {
        return Err(TapeError::UnexpectedState.into());
    }

    verified_tape_address(tape_info, tape)?;
    if track.tape != (*tape_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    let old_track_hash = tape
        .tracks
        .verify(&proof)
        .map_err(|_| TapeError::BadProof)?;

    if args.hash != invalidation_vote_hash(old_track_hash) {
        return Err(TapeError::BadVoteHash.into());
    }

    if track.is_invalidated() {
        return Err(TapeError::AlreadyInvalidated.into());
    }

    if !track.is_registered() && !track.is_certified() {
        return Err(TapeError::UnexpectedState.into());
    }

    let (proposal_address, _) = invalidation_proposal_pda(voting_epoch_id, args.hash);
    let outcome = record_vote(
        fee_payer_info,
        system_program_info,
        proposal_info,
        vote_info,
        proposal_address,
        VoteKind::Invalidate,
        args.hash,
        voting_epoch_id,
        voting_epoch_id,
        live_group,
        spool_idx,
        system.thresholds()?.invalidate,
        0,
        1,
    )?;

    if outcome.group_crossed {
        tape.invalidate_track(&proof)
            .map_err(|_| TapeError::BadProof)?;

        TrackInvalidated {
            track: track.address(),
            epoch: voting_epoch_id,
        }
        .emit(event_info, program_info)?;

        outcome.emit_if_crossed(
            VoteKind::Invalidate,
            proposal_address,
            voting_epoch_id,
            voting_epoch_id,
            args.hash,
            live_group,
            1,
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
    use tape_core::track::archive::TrackArchive;
    use tape_core::track::types::{
        CompressedTrack, CompressedTrackProof, KeyKind, TrackFlags, TrackState, ValueKind,
    };
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_crypto::merkle::{create_proof_from_leaf_hashes, MerkleTree};
    use tape_test::*;

    const CURR: EpochNumber = EpochNumber(42);
    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));

    fn seed_track(
        tape_address: Address,
        virtual_group: VirtualGroup,
        state: TrackState,
    ) -> (Tape, CompressedTrackProof, TrackArchive) {
        let track = CompressedTrack {
            tape: tape_address,
            tape_number: TapeNumber(0),
            track_number: TrackNumber(0),
            size: StorageUnits::mb(250),
            group: virtual_group,
            key_hash: Hash::new_unique(),
            value_hash: Hash::new_unique(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: state as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        };
        let old_hash = track.get_hash();
        let mut tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        tree.add_leaf_hash(old_hash).unwrap();
        let proof: [Hash; TRACK_TREE_HEIGHT] =
            create_proof_from_leaf_hashes::<TRACK_TREE_HEIGHT>(&[old_hash], 0)
                .unwrap()
                .try_into()
                .unwrap();

        let mut expected_tree = tree;
        let mut invalidated = track;
        invalidated.state = TrackState::Invalidated as u8;
        expected_tree
            .update_leaf_hash(0, &proof, old_hash, invalidated.get_hash())
            .unwrap();

        let tape = Tape {
            capacity: StorageUnits::mb(1000),
            used: track.size,
            tracks: TrackArchive {
                tree,
                next_number: TrackNumber(1),
                num_tracks: 1,
            },
            ..Tape::zeroed()
        };
        let expected_archive = TrackArchive {
            tree: expected_tree,
            next_number: TrackNumber(1),
            num_tracks: 1,
        };

        (tape, CompressedTrackProof { state: track, proof }, expected_archive)
    }

    // Crossing the invalidation vote threshold invalidates the track.
    #[test]
    fn vote_invalidation_lands() {
        let base = System {
            current_epoch: CURR,
            live_group_count: 1,
            ..trusted_system(NARROW)
        };
        let threshold = base.thresholds().unwrap().invalidate as usize;
        assert_eq!(threshold, 3);

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let group_id = GroupIndex(0);
        let (vote_auths, group) = make_group_of(CURR, group_id, NARROW);

        let (mut tape, proof, expected_archive) =
            seed_track(tape_address, VirtualGroup(0), TrackState::Certified);
        tape.authority = authority.into();

        let vote_hash = invalidation_vote_hash(proof.state.get_hash());
        let (proposal_address, _) = invalidation_proposal_pda(CURR, vote_hash);
        let (vote_address, _) = vote_pda(proposal_address, group_id);

        let voting_epoch = Epoch {
            id: CURR,
            total_groups: 1,
            ..Epoch::zeroed()
        };
        let proposal = Proposal {
            kind: VoteKind::Invalidate as u64,
            hash: vote_hash,
            voting_epoch: CURR,
            target_epoch: CURR,
            registered_by: fee_payer,
            bitmap: Tail::new(1, 1),
        };

        let ix0 = build_vote_invalidation_ix(
            fee_payer.into(),
            vote_auths[0].into(),
            CURR,
            group_id,
            0,
            proof,
        );
        let ix1 = build_vote_invalidation_ix(
            fee_payer.into(),
            vote_auths[1].into(),
            CURR,
            group_id,
            1,
            proof,
        );
        let ix2 = build_vote_invalidation_ix(
            fee_payer.into(),
            vote_auths[2].into(),
            CURR,
            group_id,
            2,
            proof,
        );

        let mut accounts = vec![
            sol(fee_payer, 1_000_000_000),
            pda(system_pda().0, base.pack(), tapedrive::ID),
            pda(epoch_pda(CURR).0, voting_epoch.pack(), tapedrive::ID),
            pda(group_pda(CURR, group_id).0, group.pack(), tapedrive::ID),
            pda(tape_address, tape.pack(), tapedrive::ID),
            pda(proposal_address, proposal.pack_with(&[0u8]), tapedrive::ID),
            empty(vote_address),
            system_program(),
        ];
        for auth in &vote_auths {
            accounts.push(sol(*auth, 0));
        }

        let expected_tape = Tape {
            used: StorageUnits(0),
            tracks: expected_archive,
            ..tape
        };

        let env = test_env();
        env.process_chain(
            &[
                // Vote 1: creates Vote, does not yet invalidate.
                (
                    &ix0,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(tape_address))
                            .data(tape.pack().as_ref())
                            .build(),
                    ],
                ),
                // Duplicate vote from spool 0 rejected.
                (&ix0, &[Check::err(TapeError::AlreadySigned.into())]),
            ],
            &accounts,
        );

        // Full chain 0 -> 1 -> 2 crosses threshold 3 and invalidates tape track.
        let env2 = test_env();
        env2.process_chain(
            &[
                (&ix0, &[Check::success()]),
                (&ix1, &[Check::success()]),
                (
                    &ix2,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(tape_address))
                            .data(expected_tape.pack().as_ref())
                            .build(),
                        Check::account(&Pubkey::from(proposal_address))
                            .data(proposal.pack_with(&[1u8]).as_ref())
                            .build(),
                    ],
                ),
            ],
            &accounts,
        );
        assert_eq!(env2.events_of(EventType::TrackInvalidated).len(), 1);
        assert_eq!(env2.events_of(EventType::VoteRecorded).len(), 1);
    }
}
