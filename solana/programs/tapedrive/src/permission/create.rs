use tape_api::event::PermissionCreated;
use tape_api::program::prelude::*;

use crate::tape::helpers::{
    authorize_tape_operator,
    verified_tape_address,
};

pub fn process_create_permission(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = CreatePermission::try_from_bytes(data)?;
    if args.reader == Address::default() || args.key_hash == Hash::default() {
        return Err(ProgramError::InvalidArgument);
    }

    let [
        fee_payer_info,
        signer_info,
        tape_info,
        permission_info,
        system_info,
        system_program_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    signer_info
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

    let tape = tape_info
        .as_account::<Tape>(&tapedrive::ID)?;

    if tape.is_system() {
        return Err(TapeError::UnexpectedState.into());
    }

    let tape_address = verified_tape_address(tape_info, tape)?;
    let signer_address: Address = (*signer_info.key).into();
    authorize_tape_operator(tape, signer_address)?;

    let epoch = current_epoch(system);
    if tape.is_expired(epoch) {
        return Err(TapeError::TapeExpired.into());
    }

    let now = Clock::get()?.unix_timestamp;
    if args.expiry <= now {
        return Err(ProgramError::InvalidArgument);
    }

    let (permission_address, bump) = permission_pda(tape_address, args.reader, args.key_hash);
    permission_info
        .is_empty()?
        .is_writable()?
        .has_address(&permission_address.into())?;

    let seeds = [
        PERMISSION,
        tape_address.as_ref(),
        args.reader.as_ref(),
        args.key_hash.as_ref(),
    ];

    create_program_account_with_bump::<Permission>(
        permission_info,
        system_program_info,
        fee_payer_info,
        &tapedrive::ID,
        &seeds,
        bump,
    )?;

    let permission = permission_info.as_account_mut::<Permission>(&tapedrive::ID)?;
    permission.tape = tape_address;
    permission.tape_number = tape.id;
    permission.tape_rewind_count = tape.rewind_count;
    permission.reader = args.reader;
    permission.key_hash = args.key_hash;
    permission.signer = signer_address;
    permission.rent_payer = (*fee_payer_info.key).into();
    permission.expiry = args.expiry;

    PermissionCreated {
        tape: permission.tape,
        tape_number: permission.tape_number,
        tape_rewind_count: permission.tape_rewind_count,
        reader: permission.reader,
        key_hash: permission.key_hash,
        signer: permission.signer,
        rent_payer: permission.rent_payer,
        expiry: permission.expiry,
    }
    .emit(event_info, program_info)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_core::tape::TapeFlags;
    use tape_test::*;

    const CURRENT_EPOCH: EpochNumber = EpochNumber(10);
    const KEY_HASH: Hash = Hash([0x42; 32]);

    fn system() -> System {
        System {
            current_epoch: CURRENT_EPOCH,
            ..System::zeroed()
        }
    }

    fn live_tape(authority: Pubkey, delegate: Pubkey) -> Tape {
        Tape {
            id: TapeNumber(7),
            authority: authority.into(),
            delegate: delegate.into(),
            capacity: StorageUnits::mb(1000),
            active_epoch: EpochNumber(5),
            expiry_epoch: EpochNumber(20),
            rewind_count: 2,
            encryption_index: 1,
            ..Tape::zeroed()
        }
    }

    #[test]
    fn authority_creates_permission() {
        let env = test_env();
        let now = env.now();
        let expiry = now + 3600;

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (permission_address, _) = permission_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let ix = build_create_permission_ix(
            fee_payer.into(),
            authority.into(),
            tape_address,
            reader.into(),
            KEY_HASH,
            expiry,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            pda(tape_address, tape.pack(), tapedrive::ID),
            empty(permission_address),
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Permission {
            tape: tape_address,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: authority.into(),
            rent_payer: fee_payer.into(),
            expiry,
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(permission_address))
                    .owner(&tapedrive::ID)
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );

        let events = env.events_of(EventType::PermissionCreated);
        assert_eq!(events.len(), 1);
        let emitted = PermissionCreated::try_from_bytes(&events[0]).expect("PermissionCreated");
        assert_eq!(emitted.tape, expected.tape);
        assert_eq!(emitted.tape_number, expected.tape_number);
        assert_eq!(emitted.tape_rewind_count, expected.tape_rewind_count);
        assert_eq!(emitted.reader, expected.reader);
        assert_eq!(emitted.key_hash, expected.key_hash);
        assert_eq!(emitted.signer, expected.signer);
        assert_eq!(emitted.rent_payer, expected.rent_payer);
        assert_eq!(emitted.expiry, expected.expiry);
    }

    #[test]
    fn delegate_creates_permission() {
        let env = test_env();
        let expiry = env.now() + 3600;

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (permission_address, _) = permission_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, delegate);
        let ix = build_create_permission_ix(
            fee_payer.into(),
            delegate.into(),
            tape_address,
            reader.into(),
            KEY_HASH,
            expiry,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(delegate, 0),
            pda(tape_address, tape.pack(), tapedrive::ID),
            empty(permission_address),
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Permission {
            tape: tape_address,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: delegate.into(),
            rent_payer: fee_payer.into(),
            expiry,
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(permission_address))
                    .owner(&tapedrive::ID)
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn rejects_invalid_inputs_and_unauthorized() {
        let env = test_env();
        let now = env.now();

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (system_address, _) = system_pda();

        let run = |tape: Tape, signer: Pubkey, r: Address, kh: Hash, exp: i64, err: ProgramError| {
            let (permission_address, _) = permission_pda(tape_address, r, kh);
            let ix = build_create_permission_ix(fee_payer.into(), signer.into(), tape_address, r, kh, exp);
            let accounts = vec![
                sol(fee_payer, 1_000_000_000),
                sol(signer, 0),
                pda(tape_address, tape.pack(), tapedrive::ID),
                empty(permission_address),
                pda(system_address, system().pack(), tapedrive::ID),
                system_program(),
            ];
            test_env().process_instruction(&ix, &accounts, &[Check::err(err)]);
        };

        let tape = live_tape(authority, Pubkey::default());

        // Zero key_hash
        run(tape, authority, reader.into(), Hash::default(), now + 100, ProgramError::InvalidArgument);
        // Zero reader
        run(tape, authority, Address::default(), KEY_HASH, now + 100, ProgramError::InvalidArgument);
        // Expiry == now
        run(tape, authority, reader.into(), KEY_HASH, now, ProgramError::InvalidArgument);
        // Expiry < now
        run(tape, authority, reader.into(), KEY_HASH, now - 1, ProgramError::InvalidArgument);
        // Stranger signer
        run(tape, stranger, reader.into(), KEY_HASH, now + 100, ProgramError::InvalidAccountData);
        // System tape
        run(
            Tape { flags: TapeFlags::SYSTEM, ..tape },
            authority,
            reader.into(),
            KEY_HASH,
            now + 100,
            TapeError::UnexpectedState.into(),
        );
        // Expired tape
        run(
            Tape { expiry_epoch: CURRENT_EPOCH, ..tape },
            authority,
            reader.into(),
            KEY_HASH,
            now + 100,
            TapeError::TapeExpired.into(),
        );
    }

    // Creating a permission when the PDA is already initialized (active, stale, or expired) is rejected.
    #[test]
    fn rejects_already_initialized_permission() {
        let env = test_env();
        let now = env.now();

        let original_payer = Pubkey::new_unique();
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (permission_address, _) = permission_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let base = Permission {
            tape: tape_address,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: authority.into(),
            rent_payer: original_payer.into(),
            expiry: now + 100,
        };

        let existing_cases = [
            base,
            Permission { tape_number: TapeNumber(tape.id.0 - 1), ..base },
            Permission { tape_rewind_count: tape.rewind_count - 1, ..base },
            Permission { expiry: now - 10, ..base },
        ];

        for existing in existing_cases {
            let ix = build_create_permission_ix(
                fee_payer.into(),
                authority.into(),
                tape_address,
                reader.into(),
                KEY_HASH,
                now + 3600,
            );
            let accounts = vec![
                sol(fee_payer, 1_000_000_000),
                sol(authority, 0),
                pda(tape_address, tape.pack(), tapedrive::ID),
                pda(permission_address, existing.pack(), tapedrive::ID),
                pda(system_address, system().pack(), tapedrive::ID),
                system_program(),
            ];

            test_env().process_instruction(
                &ix,
                &accounts,
                &[
                    Check::err(ProgramError::AccountAlreadyInitialized),
                    Check::account(&Pubkey::from(permission_address))
                        .data(existing.pack().as_ref())
                        .build(),
                ],
            );
        }
    }

    // Closing a stale/expired Permission PDA first refunds the original rent_payer and allows re-creating it.
    #[test]
    fn close_stale_then_create_succeeds() {
        let env = test_env();
        let now = env.now();

        let original_payer = Pubkey::new_unique();
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (permission_address, _) = permission_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let expired_permission = Permission {
            tape: tape_address,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: authority.into(),
            rent_payer: original_payer.into(),
            expiry: now - 1,
        };
        let permission_account = pda(permission_address, expired_permission.pack(), tapedrive::ID);
        let permission_rent = permission_account.1.lamports;

        let new_expiry = now + 3600;
        let close_ix = build_close_permission_ix(
            fee_payer.into(),
            fee_payer.into(),
            tape_address,
            permission_address,
            original_payer.into(),
        );
        let create_ix = build_create_permission_ix(
            fee_payer.into(),
            authority.into(),
            tape_address,
            reader.into(),
            KEY_HASH,
            new_expiry,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(authority, 0),
            sol(original_payer, 0),
            pda(tape_address, tape.pack(), tapedrive::ID),
            permission_account,
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Permission {
            rent_payer: fee_payer.into(),
            expiry: new_expiry,
            ..expired_permission
        };

        env.process_chain(
            &[
                (
                    &close_ix,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(permission_address)).closed().build(),
                        Check::account(&original_payer).lamports(permission_rent).build(),
                    ],
                ),
                (
                    &create_ix,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(permission_address))
                            .owner(&tapedrive::ID)
                            .data(expected.pack().as_ref())
                            .build(),
                    ],
                ),
            ],
            &accounts,
        );
    }
}
