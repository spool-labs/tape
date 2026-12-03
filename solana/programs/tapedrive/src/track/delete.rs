use tape_api::program::prelude::*;

use crate::tape::helpers::{authorize_tape_operator, verified_tape_address};
use crate::track::helpers::delete_track;

pub fn process_delete_track(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = DeleteTrack::try_from_bytes(data)?;
    let [
        fee_payer_info,
        authority_info,
        tape_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    authority_info
        .is_signer()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let tape = tape_info
        .is_writable()?
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if tape.is_system() {
        return Err(TapeError::UnexpectedState.into());
    }

    let tape_address = verified_tape_address(tape_info, tape)?;

    let proof = args.track;

    authorize_tape_operator(tape, (*authority_info.key).into())?;

    if proof.state.tape != (*tape_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    // The leaf hash covers the flags, so a leaf with the flag cleared fails its proof below.
    if proof.state.is_immutable() {
        return Err(TapeError::TrackImmutable.into());
    }

    delete_track(
        tape,
        event_info,
        program_info,
        tape_address,
        proof
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_core::track::archive::TrackArchive;
    use tape_core::track::types::{
        CompressedTrack,
        CompressedTrackProof,
        KeyKind,
        TrackFlags,
        TrackState,
        ValueKind,
    };
    use tape_crypto::merkle::{create_proof_from_leaf_hashes, MerkleTree};
    use tape_crypto::Hash;
    use tape_test::*;

    const JUNK: [u8; 4] = [0, 0, 0, 1];

    #[test]
    fn test_delete_track() {
        delete_case([0; 4], None);
    }

    // a leaf with a byte set in `reserved` is refused, though its hash matches,
    // and the tape is left as it was
    #[test]
    fn junk_reserved() {
        delete_case(JUNK, Some(TapeError::BadProof.into()));
    }

    // The delegate deletes the one track of a tape. The proof's leaf carries
    // these `reserved` bytes.
    fn delete_case(reserved: [u8; 4], error: Option<ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let bucket_hash = Hash::new_unique();

        let (tape_address, _) = tape_pda(authority.into());
        let track_number = TrackNumber(0);
        let size = StorageUnits::mb(250);
        let track = CompressedTrack {
            tape: tape_address,
            tape_number: TapeNumber(0),
            track_number,
            size,
            group: VirtualGroup(7),
            key_hash: bucket_hash,
            value_hash: Hash::new_unique(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved,
        };
        let track_hash = track.get_hash();
        let mut track_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        track_tree.add_leaf_hash(track_hash).unwrap();
        let proof: [Hash; TRACK_TREE_HEIGHT] = create_proof_from_leaf_hashes::<TRACK_TREE_HEIGHT>(
                &[track_hash],
                track_number.0 as usize,
            )
            .expect("track proof is valid")
            .try_into()
            .expect("proof has correct length");
        let mut expected_tree = track_tree;
        expected_tree.remove_leaf_hash(track_number.0, &proof, track_hash).unwrap();

        let tape = Tape {
            authority: authority.into(),
            delegate: delegate.into(),
            capacity: StorageUnits::mb(1000),
            used: size,
            active_epoch: EpochNumber(15),
            expiry_epoch: EpochNumber(100),
            tracks: TrackArchive {
                tree: track_tree,
                next_number: TrackNumber(1),
                num_tracks: 1,
            },
            ..Tape::zeroed()
        };

        let instruction = build_delete_track_ix(
            fee_payer.into(),
            delegate.into(),
            CompressedTrackProof { state: track, proof },
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(delegate, 0),

            pda(tape_address, tape.pack(), tapedrive::ID),
        ];

        let env = test_env();
        if let Some(error) = error {
            env.process_instruction(
                &instruction,
                &accounts,
                &[
                    Check::err(error),
                    Check::account(&Pubkey::from(tape_address))
                        .data(tape.pack().as_ref())
                        .build(),
                ],
            );
            return;
        }

        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(tape_address)).data(
                    Tape {
                        used: StorageUnits(0),
                        tracks: TrackArchive {
                            tree: expected_tree,
                            next_number: TrackNumber(1),
                            num_tracks: 0,
                        },
                        ..tape
                    }.pack().as_ref()
                ).build(),
            ],
        );
    }

    // an immutable track can't be deleted in any state or key kind (including KeyKind::Share), and the tape is left as it was
    #[test]
    fn immutable_refused() {
        for key_kind in [KeyKind::Name, KeyKind::Share] {
            for state in [TrackState::Registered, TrackState::Certified, TrackState::Invalidated] {
                let fee_payer = Pubkey::new_unique();
                let authority = Pubkey::new_unique();

                let (tape_address, _) = tape_pda(authority.into());
                let track_number = TrackNumber(0);
                let track = CompressedTrack {
                    tape: tape_address,
                    tape_number: TapeNumber(0),
                    track_number,
                    size: StorageUnits::mb(250),
                    group: VirtualGroup(7),
                    key_hash: Hash::new_unique(),
                    value_hash: Hash::new_unique(),
                    key_kind: key_kind as u8,
                    value_kind: ValueKind::Coded as u8,
                    state: state as u8,
                    flags: (TrackFlags::PRIVATE | TrackFlags::IMMUTABLE) as u8,
                    reserved: [0; 4],
                };
                let track_hash = track.get_hash();
                let mut track_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
                track_tree.add_leaf_hash(track_hash).unwrap();
                let proof: [Hash; TRACK_TREE_HEIGHT] = create_proof_from_leaf_hashes::<TRACK_TREE_HEIGHT>(
                        &[track_hash],
                        track_number.0 as usize,
                    )
                    .expect("track proof is valid")
                    .try_into()
                    .expect("proof has correct length");

                let tape = Tape {
                    authority: authority.into(),
                    capacity: StorageUnits::mb(1000),
                    used: track.size,
                    active_epoch: EpochNumber(15),
                    expiry_epoch: EpochNumber(100),
                    tracks: TrackArchive {
                        tree: track_tree,
                        next_number: TrackNumber(1),
                        num_tracks: 1,
                    },
                    ..Tape::zeroed()
                };

                let instruction = build_delete_track_ix(
                    fee_payer.into(),
                    authority.into(),
                    CompressedTrackProof { state: track, proof },
                );

                let accounts = vec![
                    sol(fee_payer, 1_000_000_000),
                    sol(authority, 0),

                    pda(tape_address, tape.pack(), tapedrive::ID),
                ];

                let env = test_env();
                env.process_instruction(
                    &instruction,
                    &accounts,
                    &[
                        Check::err(TapeError::TrackImmutable.into()),
                        Check::account(&Pubkey::from(tape_address))
                            .data(tape.pack().as_ref())
                            .build(),
                    ],
                );
            }
        }
    }

    // deleting an invalidated track does not refund capacity a second time
    #[test]
    fn delete_invalidated_track() {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let bucket_hash = Hash::new_unique();

        let (tape_address, _) = tape_pda(authority.into());
        let track_number = TrackNumber(0);
        let live_size = StorageUnits::mb(100);
        let track = CompressedTrack {
            tape: tape_address,
            tape_number: TapeNumber(0),
            track_number,
            size: StorageUnits::mb(250),
            group: VirtualGroup(7),
            key_hash: bucket_hash,
            value_hash: Hash::new_unique(),
            key_kind: KeyKind::Name as u8,
            value_kind: ValueKind::Coded as u8,
            state: TrackState::Invalidated as u8,
            flags: TrackFlags::NONE as u8,
            reserved: [0; 4],
        };
        let track_hash = track.get_hash();
        let mut track_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        track_tree.add_leaf_hash(track_hash).unwrap();
        let proof: [Hash; TRACK_TREE_HEIGHT] = create_proof_from_leaf_hashes::<TRACK_TREE_HEIGHT>(
                &[track_hash],
                track_number.0 as usize,
            )
            .expect("track proof is valid")
            .try_into()
            .expect("proof has correct length");
        let mut expected_tree = track_tree;
        expected_tree.remove_leaf_hash(track_number.0, &proof, track_hash).unwrap();

        // Used covers other live tracks only; this track was refunded at invalidation.
        let tape = Tape {
            authority: authority.into(),
            capacity: StorageUnits::mb(1000),
            used: live_size,
            active_epoch: EpochNumber(15),
            expiry_epoch: EpochNumber(100),
            tracks: TrackArchive {
                tree: track_tree,
                next_number: TrackNumber(1),
                num_tracks: 1,
            },
            ..Tape::zeroed()
        };

        let instruction = build_delete_track_ix(
            fee_payer.into(),
            authority.into(),
            CompressedTrackProof { state: track, proof },
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),

            pda(tape_address, tape.pack(), tapedrive::ID),
        ];

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(tape_address)).data(
                    Tape {
                        used: live_size,
                        tracks: TrackArchive {
                            tree: expected_tree,
                            next_number: TrackNumber(1),
                            num_tracks: 0,
                        },
                        ..tape
                    }.pack().as_ref()
                ).build(),
            ],
        );
    }
}
