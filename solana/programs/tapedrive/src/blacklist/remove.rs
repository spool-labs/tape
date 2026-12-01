use tape_api::program::prelude::*;

use crate::track::helpers::delete_track;

pub fn process_remove_from_blacklist(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = RemoveFromBlacklist::try_from_bytes(data)?;
    let [
        fee_payer_info,
        authority_info,
        node_info,
        blacklist_info,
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

    let node = node_info.as_account::<Node>(&tapedrive::ID)?;
    if node.authority != (*authority_info.key).into() {
        return Err(ProgramError::InvalidAccountData);
    }

    let node_address = (*node_info.key).into();
    let (blacklist_address, _) = blacklist_pda(node_address);

    let tape = blacklist_info
        .is_writable()?
        .has_address(&blacklist_address.into())?
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if !tape.is_blacklist_tape(node.id) {
        return Err(ProgramError::InvalidAccountData);
    }

    let proof = args.track;
    if proof.state.tape != blacklist_address || !proof.state.is_inline() {
        return Err(ProgramError::InvalidInstructionData);
    }

    delete_track(tape, event_info, program_info, blacklist_address, proof)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::size_of;
    use tape_core::system::BlacklistEntry;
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
    use tape_crypto::hash::hash;
    use tape_crypto::merkle::{MerkleTree, create_proof_from_leaf_hashes};
    use tape_test::*;

    const JUNK: [u8; 4] = [0, 0, 0, 1];

    #[test]
    fn remove_from_blacklist() {
        remove_case([0; 4], None);
    }

    // a leaf with a byte set in `reserved` is refused, though its hash matches,
    // and the tape is left as it was
    #[test]
    fn junk_reserved() {
        remove_case(JUNK, Some(TapeError::BadProof.into()));
    }

    // A node removes the one entry of its blacklist tape. The proof's leaf
    // carries these `reserved` bytes.
    fn remove_case(reserved: [u8; 4], error: Option<ProgramError>) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let node_address = Pubkey::new_unique();
        let (blacklist_address, _) = blacklist_pda(node_address.into());

        let entry = BlacklistEntry::tape(Address::new_unique());
        let entry_size = size_of::<BlacklistEntry>() as u64;
        let track_number = TrackNumber(0);
        let track = CompressedTrack {
            tape: blacklist_address,
            tape_number: blacklist_tape_number(NodeId(9)),
            track_number,
            size: StorageUnits::from_bytes(entry_size),
            group: VirtualGroup(7),
            key_hash: entry.key(),
            value_hash: hash(bytemuck::bytes_of(&entry)),
            key_kind: KeyKind::System as u8,
            value_kind: ValueKind::Inline as u8,
            state: TrackState::Certified as u8,
            flags: TrackFlags::NONE as u8,
            reserved,
        };
        let track_hash = track.get_hash();
        let mut track_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        track_tree.add_leaf_hash(track_hash).unwrap();
        let proof: [Hash; TRACK_TREE_HEIGHT] =
            create_proof_from_leaf_hashes::<TRACK_TREE_HEIGHT>(
                &[track_hash],
                track_number.0 as usize,
            )
            .expect("track proof is valid")
            .try_into()
            .expect("proof has correct length");
        let mut expected_tree = track_tree;
        expected_tree
            .remove_leaf_hash(track_number.0, &proof, track_hash)
            .unwrap();

        let node = Node {
            id: NodeId(9),
            authority: authority.into(),
            ..Node::zeroed()
        };
        let mut tape = Tape::blacklist(node.id, EpochNumber(0));
        tape.used = StorageUnits::from_bytes(entry_size);
        tape.tracks = TrackArchive {
            num_tracks: 1,
            next_number: TrackNumber(1),
            tree: track_tree,
        };

        let instruction = build_remove_from_blacklist_ix(
            fee_payer.into(),
            authority.into(),
            node_address.into(),
            CompressedTrackProof { state: track, proof },
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(node_address, node.pack(), tapedrive::ID),
            pda(blacklist_address, tape.pack(), tapedrive::ID),
        ];

        let env = test_env();
        if let Some(error) = error {
            env.process_instruction(
                &instruction,
                &accounts,
                &[
                    Check::err(error),
                    Check::account(&Pubkey::from(blacklist_address))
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
                Check::account(&Pubkey::from(blacklist_address))
                    .data(
                        Tape {
                            used: StorageUnits::zero(),
                            tracks: TrackArchive {
                                num_tracks: 0,
                                next_number: TrackNumber(1),
                                tree: expected_tree,
                            },
                            ..tape
                        }
                        .pack()
                        .as_ref(),
                    )
                    .build(),
            ],
        );
    }
}
