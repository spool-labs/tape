use tape_api::program::prelude::*;
use tape_core::track::data::get_key_hash;
use tape_core::track::types::TrackFlags;

use crate::error::TapeError;
use crate::tape::helpers::{authorize_tape_operator, verified_tape_address};
use crate::track::helpers::append_track;

pub fn process_track_write(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let (header, blob) = parse_track_write(data)?;
    let flags = header.flags();
    if !TrackFlags::is_known(flags) {
        return Err(ProgramError::InvalidInstructionData);
    }

    let [
        fee_payer_info,
        authority_info,
        system_info,
        epoch_info,
        tape_info,
        fee_vault_info,
        slot_hashes_info,
        system_program_info,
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

    system_program_info
        .is_program(&system_program::ID)?;
    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let epoch = epoch_info
        .is_epoch(system.current_epoch)?
        .as_account::<Epoch>(&tapedrive::ID)?;

    // A coded blob commits to one leaf per slice, so the root covers the
    // network's n leaves and every leaf past them has to be zero.
    let meta = blob
        .data
        .meta(system.code()?)
        .ok_or(TapeError::InvalidCommitment)?;

    let (key_kind, key_hash) = get_key_hash(blob.key_input, meta.value_hash);

    let tape = tape_info
        .is_writable()?
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if tape.is_system() {
        return Err(TapeError::UnexpectedState.into());
    }

    let tape_address = verified_tape_address(tape_info, tape)?;
    authorize_tape_operator(tape, (*authority_info.key).into())?;

    let vault_index = (tape.id.0 % u64::from(FEE_VAULT_COUNT)) as u8;
    fee_vault_info
        .is_writable()?
        .is_fee_vault(vault_index)?;

    if key_hash == Hash::default() {
        return Err(ProgramError::InvalidInstructionData);
    }

    if key_kind == KeyKind::Share {
        let effective_flags = flags | TapeFlags::track_flags(tape.flags);
        if !TrackFlags::is_private(effective_flags) {
            return Err(ProgramError::InvalidInstructionData);
        }
    }

    if meta.value_kind == ValueKind::Coded {
        let fee = epoch.preferences.block_fee.0;
        if fee > 0 {
            fee_vault_info.collect(fee, fee_payer_info)?;
        }
    }

    append_track(
        system,
        tape,
        slot_hashes_info,
        event_info,
        program_info,
        tape_address,
        key_kind,
        key_hash,
        meta,
        flags,
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::{offset_of, size_of};
    use solana_account::Account;
    use tape_core::encoding::RSParams;
    use tape_core::erasure::{MAX_GROUP_SIZE, SLICE_TREE_HEIGHT};
    use tape_core::tape::TapeFlags;
    use tape_core::track::archive::TrackArchive;
    use tape_core::track::blob::BlobEncoding;
    use tape_core::track::data::{BlobData, BlobInfo, KeyInput, TrackObjectInfo};
    use tape_core::track::types::{CompressedTrack, KeyKind, TrackState, ValueKind};
    use tape_core::track::TRACK_TREE_HEIGHT;
    use tape_core::types::ContentType;
    use tape_crypto::hash::hash;
    use tape_crypto::merkle::{root_from_leaf_hashes, MerkleTree};
    use tape_test::*;

    use crate::track::helpers::select_group;

    fn slot_hashes_account() -> (Pubkey, Account) {
        let mut data = vec![0u8; 48];
        data[0] = 1; // count = 1
        (sysvar::slot_hashes::ID, Account {
            lamports: 1,
            data,
            owner: sysvar::ID,
            executable: false,
            rent_epoch: 0,
        })
    }

    const NARROW: ErasureCode = ErasureCode::ReedSolomon(RSParams::new(3, 1));
    const PAYLOAD: &[u8] = b"chunk-data";
    const GIVEN: Hash = Hash([0x55; 32]);

    /// A transaction holds this many instructions, counting inner ones.
    const TRACE_LENGTH: usize = 64;

    // A blob whose first `set` leaves are filled, committed over the profile's n leaves.
    fn blob_of(set: usize, profile: ErasureCode) -> BlobEncoding {
        let mut leaves = [Hash::default(); MAX_GROUP_SIZE];
        leaves[..set].fill(Hash::from([0x11; 32]));

        BlobEncoding {
            size: StorageUnits::mb(100),
            commitment: root_from_leaf_hashes::<SLICE_TREE_HEIGHT>(&leaves[..usize::from(profile.n())]),
            stripe_size: StorageUnits::from_bytes(1024),
            stripe_count: StripeCount(1),
            leaves,
        }
    }

    #[test]
    fn register_track() {
        write_case(permissionless_system(), blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE), TrackFlags::NONE, None);
    }

    // a private write lands with the private flag on its leaf
    #[test]
    fn private_track() {
        write_case(permissionless_system(), blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE), TrackFlags::PRIVATE, None);
    }

    // an immutable write lands with the immutable flag on its leaf
    #[test]
    fn immutable_track() {
        write_case(permissionless_system(), blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE), TrackFlags::IMMUTABLE, None);
    }

    // a plain write to a private, immutable tape lands with both flags on its leaf
    #[test]
    fn tape_flags() {
        let tape_flags = TapeFlags::PRIVATE | TapeFlags::IMMUTABLE;

        tape_write_case(
            fifty_groups(permissionless_system()),
            blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE),
            tape_flags,
            TrackFlags::NONE,
            None,
        );
    }

    // a write lands in a group that stays live after the count drops
    #[test]
    fn shrinking_target() {
        let shrinking = System {
            live_group_count: 50,
            target_group_count: 2,
            ..permissionless_system()
        };

        tape_write_case(
            shrinking,
            blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE),
            TapeFlags::NONE,
            TrackFlags::NONE,
            None,
        );
    }

    fn fifty_groups(base: System) -> System {
        System {
            live_group_count: 50,
            target_group_count: 50,
            ..base
        }
    }

    // a flag the program does not define is refused
    #[test]
    fn unknown_flag() {
        let refused = Some(ProgramError::InvalidInstructionData);

        write_case(permissionless_system(), blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE), 1 << 40, refused);
    }

    // a 3-of-4 cluster registers a blob committed over its four live leaves
    #[test]
    fn narrow_commitment() {
        write_case(trusted_system(NARROW), blob_of(4, NARROW), TrackFlags::NONE, None);
    }

    // a leaf set past the profile's n, or a root over the full array, is no commitment
    #[test]
    fn padded_commitment() {
        let refused = Some(TapeError::InvalidCommitment.into());

        write_case(trusted_system(NARROW), blob_of(5, NARROW), TrackFlags::NONE, refused.clone());
        write_case(trusted_system(NARROW), blob_of(4, TAPENET_PROFILE), TrackFlags::NONE, refused);
    }

    // a named write lands `Name` with the hash of its name
    #[test]
    fn name_key() {
        let name = b"notes/todo.txt".to_vec();
        let key_hash = hash(&name);
        let key_input = KeyInput::Name(TrackObjectInfo {
            name,
            content_type: ContentType::TextPlain,
            logical_size: StorageUnits::from_bytes(PAYLOAD.len() as u64),
        });

        key_case(key_input, BlobData::Inline(PAYLOAD.to_vec()), KeyKind::Name, key_hash);
    }

    // an inline write with no name lands `Value`, and its `key_hash` is its `value_hash`
    #[test]
    fn inline_value_key() {
        let data = BlobData::Inline(PAYLOAD.to_vec());

        key_case(KeyInput::Value(None), data, KeyKind::Value, hash(PAYLOAD));
    }

    // a coded write with no name lands `Value`, and its `key_hash` is its `value_hash`
    #[test]
    fn coded_value_key() {
        let blob = blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE);

        key_case(KeyInput::Value(None), BlobData::Coded(blob), KeyKind::Value, blob.get_hash());
    }

    // a large file's file track lands `Value` with the hash its writer gives
    #[test]
    fn given_key() {
        let blob = blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE);

        key_case(KeyInput::Value(Some(GIVEN)), BlobData::Coded(blob), KeyKind::Value, GIVEN);
    }

    // a chunk track lands `Chunk` with the key hash of its file
    #[test]
    fn chunk_key() {
        let blob = blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE);

        key_case(KeyInput::Chunk(GIVEN), BlobData::Coded(blob), KeyKind::Chunk, GIVEN);
    }

    // a keyring track (`KeyKind::Share`) succeeds when marked private via track flags or tape flags
    #[test]
    fn share_key_requires_private_and_nonzero_hash() {
        let inline = BlobData::Inline(PAYLOAD.to_vec());
        let coded = BlobData::Coded(blob_of(MAX_GROUP_SIZE, TAPENET_PROFILE));

        // Explicit TrackFlags::PRIVATE on public tape (inline and coded)
        blob_write_case(
            fifty_groups(permissionless_system()),
            BlobInfo { key_input: KeyInput::Share(GIVEN), data: inline.clone() },
            KeyKind::Share,
            GIVEN,
            TapeFlags::NONE,
            TrackFlags::PRIVATE,
            None,
        );
        blob_write_case(
            fifty_groups(permissionless_system()),
            BlobInfo { key_input: KeyInput::Share(GIVEN), data: coded },
            KeyKind::Share,
            GIVEN,
            TapeFlags::NONE,
            TrackFlags::PRIVATE,
            None,
        );

        // Inherited TapeFlags::PRIVATE with TrackFlags::NONE succeeds
        blob_write_case(
            fifty_groups(permissionless_system()),
            BlobInfo { key_input: KeyInput::Share(GIVEN), data: inline.clone() },
            KeyKind::Share,
            GIVEN,
            TapeFlags::PRIVATE,
            TrackFlags::NONE,
            None,
        );

        // Missing PRIVATE flag on public tape is refused
        blob_write_case(
            fifty_groups(permissionless_system()),
            BlobInfo { key_input: KeyInput::Share(GIVEN), data: inline.clone() },
            KeyKind::Share,
            GIVEN,
            TapeFlags::NONE,
            TrackFlags::NONE,
            Some(ProgramError::InvalidInstructionData),
        );

        // Zero key_hash is refused for any KeyKind (Share, Value, Chunk)
        for (key_input, key_kind) in [
            (KeyInput::Share(Hash::default()), KeyKind::Share),
            (KeyInput::Value(Some(Hash::default())), KeyKind::Value),
            (KeyInput::Chunk(Hash::default()), KeyKind::Chunk),
        ] {
            blob_write_case(
                fifty_groups(permissionless_system()),
                BlobInfo { key_input, data: inline.clone() },
                key_kind,
                Hash::default(),
                TapeFlags::PRIVATE,
                TrackFlags::PRIVATE,
                Some(ProgramError::InvalidInstructionData),
            );
        }
    }

    // a `key_kind` of 0, `System` or an unknown byte is refused, with a trailer or with none
    #[test]
    fn refused_key_kinds() {
        let unknown = KeyKind::Share as u8 + 1;

        for key_kind in [0, KeyKind::System as u8, unknown, u8::MAX] {
            refused_case(key_kind, &[]);
            refused_case(key_kind, &GIVEN.to_bytes());
        }
    }

    // a trailer whose length does not fit its `key_kind` is refused
    #[test]
    fn misfit_trailers() {
        let bytes = [0x55; size_of::<Hash>() + 1];
        let short = size_of::<Hash>() - 1;
        let cases = [
            (KeyKind::Name, &bytes[..0]),
            (KeyKind::Name, &bytes[..]),
            (KeyKind::Value, &bytes[..short]),
            (KeyKind::Value, &bytes[..]),
            (KeyKind::Chunk, &bytes[..0]),
            (KeyKind::Chunk, &bytes[..short]),
            (KeyKind::Chunk, &bytes[..]),
            (KeyKind::Share, &bytes[..0]),
            (KeyKind::Share, &bytes[..short]),
            (KeyKind::Share, &bytes[..]),
        ];

        for (key_kind, trailer) in cases {
            refused_case(key_kind as u8, trailer);
        }
    }

    // every write takes two places in the instruction trace, its own and its
    // event's. A client's transaction also carries a compute budget
    // instruction, which takes one place, so it holds one write fewer than
    // the transaction of writes alone that this test sends. The most writes
    // the compute budget allows fit in a client's transaction
    #[test]
    fn batch_trace() {
        let by_budget = (MAX_COMPUTE_UNIT_LIMIT / TRACK_WRITE_CU) as usize;
        let alone = TRACE_LENGTH / 2;
        let by_client = (TRACE_LENGTH - 1) / 2;

        assert!(by_budget <= by_client);
        assert_eq!(write_batch(by_budget), Some(by_budget));
        assert_eq!(write_batch(alone), Some(alone));
        assert_eq!(write_batch(alone + 1), None);
    }

    fn write_case(base: System, blob: BlobEncoding, flags: u64, error: Option<ProgramError>) {
        tape_write_case(fifty_groups(base), blob, TapeFlags::NONE, flags, error);
    }

    fn tape_write_case(
        base: System,
        blob: BlobEncoding,
        tape_flags: u64,
        flags: u64,
        error: Option<ProgramError>,
    ) {
        let name = b"photos/cat.jpg".to_vec();
        let key_hash = hash(&name);
        let key_input = KeyInput::Name(TrackObjectInfo {
            name,
            content_type: ContentType::ImageJpeg,
            logical_size: blob.size,
        });
        let blob = BlobInfo { key_input, data: BlobData::Coded(blob) };

        blob_write_case(base, blob, KeyKind::Name, key_hash, tape_flags, flags, error);
    }

    fn key_case(key_input: KeyInput, data: BlobData, key_kind: KeyKind, key_hash: Hash) {
        blob_write_case(
            fifty_groups(permissionless_system()),
            BlobInfo { key_input, data },
            key_kind,
            key_hash,
            TapeFlags::NONE,
            TrackFlags::NONE,
            None,
        );
    }

    // One write to an empty tape, signed by the tape's delegate. Its leaf must
    // land with `key_kind` and `key_hash`.
    fn blob_write_case(
        base: System,
        blob: BlobInfo,
        key_kind: KeyKind,
        key_hash: Hash,
        tape_flags: u64,
        flags: u64,
        error: Option<ProgramError>,
    ) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let storage_units = blob.data.as_slice().size();
        let value_hash = blob.data.get_hash();
        let (value_kind, state) = match blob.data {
            BlobData::Inline(_) => (ValueKind::Inline, TrackState::Certified),
            BlobData::Coded(_) => (ValueKind::Coded, TrackState::Registered),
        };

        let (system_address, _) = system_pda();
        let (tape_address, _) = tape_pda(authority.into());
        let curr_epoch = EpochNumber(0);
        let tape = empty_tape(authority, delegate, tape_flags);
        let vault_index = (tape.id.0 % u64::from(FEE_VAULT_COUNT)) as u8;

        let instruction = build_track_write_ix(
            fee_payer.into(),
            delegate.into(),
            tape_address,
            tape.id,
            curr_epoch,
            blob,
            flags,
        )
        .expect("valid blob write instruction");

        let system = System {
            current_epoch: curr_epoch,
            ..base
        };
        let block_fee = DEFAULT_BLOCK_FEE;
        let epoch = Epoch {
            id: curr_epoch,
            preferences: NodePreferences {
                block_fee,
                ..NodePreferences::zeroed()
            },
            ..Epoch::zeroed()
        };

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(delegate, 0),

            pda(system_address, system.pack(), tapedrive::ID),
            pda(epoch_pda(curr_epoch).0, epoch.pack(), tapedrive::ID),
            pda(tape_address, tape.pack(), tapedrive::ID),
            fee_vault(vault_index, 0),
            slot_hashes_account(),
            system_program(),
        ];

        let mut expected_tree = MerkleTree::<TRACK_TREE_HEIGHT>::new();
        let track_number = TrackNumber(0);
        let group = select_group(&system, tape_address, tape.id, track_number, Hash::default())
            .expect("a virtual group");

        // The stamp belongs to a live group that stays live next epoch.
        assert!(system.live_group(group).unwrap().0 < system.writable_group_count());

        let track = CompressedTrack {
            tape: tape_address,
            tape_number: tape.id,
            track_number,
            size: storage_units,
            group,
            key_hash,
            value_hash,
            key_kind: key_kind as u8,
            value_kind: value_kind as u8,
            state: state as u8,
            flags: (flags | TapeFlags::track_flags(tape_flags)) as u8,
            reserved: [0; 4],
        };
        let track_hash = track.get_hash();
        expected_tree.add_leaf_hash(track_hash).unwrap();

        let env = test_env();
        if let Some(error) = error {
            env.process_instruction(&instruction, &accounts, &[Check::err(error)]);
            return;
        }

        let expected_fee = if value_kind == ValueKind::Coded { block_fee.0 } else { 0 };
        let expected_vault_lamports = rent(FeeVault::get_size()) + expected_fee;

        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(fee_vault_pda(vault_index).0))
                    .lamports(expected_vault_lamports)
                    .build(),
                Check::account(&Pubkey::from(tape_address)).data(
                    Tape {
                        used: storage_units,
                        tracks: TrackArchive {
                            tree: expected_tree,
                            next_number: TrackNumber(1),
                            num_tracks: 1,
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

    // An inline write whose header carries this `key_kind` byte, followed by
    // this trailer. It is refused and the tape stays as it was.
    fn refused_case(key_kind: u8, trailer: &[u8]) {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();

        let (system_address, _) = system_pda();
        let (tape_address, _) = tape_pda(authority.into());
        let curr_epoch = EpochNumber(0);
        let tape = empty_tape(authority, delegate, TapeFlags::NONE);
        let vault_index = (tape.id.0 % u64::from(FEE_VAULT_COUNT)) as u8;

        let mut instruction = build_track_write_ix(
            fee_payer.into(),
            delegate.into(),
            tape_address,
            tape.id,
            curr_epoch,
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(PAYLOAD.to_vec()),
            },
            TrackFlags::NONE,
        )
        .expect("valid blob write instruction");

        // The header sits behind the discriminator byte.
        instruction.data[1 + offset_of!(TrackWrite, key_kind)] = key_kind;
        instruction.data.extend_from_slice(trailer);

        let system = fifty_groups(permissionless_system());
        let epoch = Epoch {
            id: curr_epoch,
            ..Epoch::zeroed()
        };

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(delegate, 0),

            pda(system_address, system.pack(), tapedrive::ID),
            pda(epoch_pda(curr_epoch).0, epoch.pack(), tapedrive::ID),
            pda(tape_address, tape.pack(), tapedrive::ID),
            fee_vault(vault_index, 0),
            slot_hashes_account(),
            system_program(),
        ];

        let env = test_env();
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::err(ProgramError::InvalidInstructionData),
                Check::account(&Pubkey::from(tape_address))
                    .data(tape.pack().as_ref())
                    .build(),
            ],
        );
    }

    // Sends this many unnamed inline writes to one tape as one transaction.
    // Gives the write events it emitted, or nothing if it failed.
    fn write_batch(count: usize) -> Option<usize> {
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();

        let (system_address, _) = system_pda();
        let (tape_address, _) = tape_pda(authority.into());
        let curr_epoch = EpochNumber(0);
        let tape = empty_tape(authority, delegate, TapeFlags::NONE);
        let vault_index = (tape.id.0 % u64::from(FEE_VAULT_COUNT)) as u8;

        let instruction = build_track_write_ix(
            fee_payer.into(),
            delegate.into(),
            tape_address,
            tape.id,
            curr_epoch,
            BlobInfo {
                key_input: KeyInput::Value(None),
                data: BlobData::Inline(PAYLOAD.to_vec()),
            },
            TrackFlags::NONE,
        )
        .expect("valid blob write instruction");

        let system = fifty_groups(permissionless_system());
        let epoch = Epoch {
            id: curr_epoch,
            ..Epoch::zeroed()
        };

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(delegate, 0),

            pda(system_address, system.pack(), tapedrive::ID),
            pda(epoch_pda(curr_epoch).0, epoch.pack(), tapedrive::ID),
            pda(tape_address, tape.pack(), tapedrive::ID),
            fee_vault(vault_index, 0),
            slot_hashes_account(),
            system_program(),
        ];

        let env = test_env();
        if !env.process_transaction(&vec![instruction; count], &accounts) {
            return None;
        }

        Some(env.events_of(EventType::TrackWritten).len())
    }

    fn empty_tape(authority: Pubkey, delegate: Pubkey, tape_flags: u64) -> Tape {
        Tape {
            id: TapeNumber(1),
            flags: tape_flags,
            authority: authority.into(),
            delegate: delegate.into(),
            capacity: StorageUnits::mb(1000),
            active_epoch: EpochNumber(0),
            expiry_epoch: EpochNumber(100),
            tracks: TrackArchive {
                tree: MerkleTree::<TRACK_TREE_HEIGHT>::new(),
                next_number: TrackNumber(0),
                num_tracks: 0,
            },
            ..Tape::zeroed()
        }
    }
}
