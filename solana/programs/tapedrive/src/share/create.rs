use tape_api::event::ShareCreated;
use tape_api::program::prelude::*;

use crate::tape::helpers::{
    authorize_tape_operator,
    verified_tape_address,
};

pub fn process_create_share(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = CreateShare::try_from_bytes(data)?;
    if args.reader == Address::default() || args.key_hash == Hash::default() {
        return Err(ProgramError::InvalidArgument);
    }

    let [
        fee_payer_info,
        signer_info,
        tape_info,
        share_info,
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

    let (share_address, bump) = share_pda(tape_address, args.reader, args.key_hash);
    share_info
        .is_empty()?
        .is_writable()?
        .has_address(&share_address.into())?;

    let seeds = [
        SHARE,
        tape_address.as_ref(),
        args.reader.as_ref(),
        args.key_hash.as_ref(),
    ];

    create_program_account_with_bump::<Share>(
        share_info,
        system_program_info,
        fee_payer_info,
        &tapedrive::ID,
        &seeds,
        bump,
    )?;

    let share = share_info.as_account_mut::<Share>(&tapedrive::ID)?;
    share.tape = tape_address;
    share.tape_number = tape.id;
    share.tape_rewind_count = tape.rewind_count;
    share.reader = args.reader;
    share.key_hash = args.key_hash;
    share.signer = signer_address;
    share.rent_payer = (*fee_payer_info.key).into();
    share.expiry = args.expiry;

    ShareCreated {
        tape: share.tape,
        tape_number: share.tape_number,
        tape_rewind_count: share.tape_rewind_count,
        reader: share.reader,
        key_hash: share.key_hash,
        signer: share.signer,
        rent_payer: share.rent_payer,
        expiry: share.expiry,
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
    fn authority_creates_share() {
        let env = test_env();
        let now = env.now();
        let expiry = now + 3600;

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (share_address, _) = share_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let ix = build_create_share_ix(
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
            empty(share_address),
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Share {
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
                Check::account(&Pubkey::from(share_address))
                    .owner(&tapedrive::ID)
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );

        let events = env.events_of(EventType::ShareCreated);
        assert_eq!(events.len(), 1);
        let emitted = ShareCreated::try_from_bytes(&events[0]).expect("ShareCreated");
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
    fn delegate_creates_share() {
        let env = test_env();
        let expiry = env.now() + 3600;

        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (share_address, _) = share_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, delegate);
        let ix = build_create_share_ix(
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
            empty(share_address),
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Share {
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
                Check::account(&Pubkey::from(share_address))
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
            let (share_address, _) = share_pda(tape_address, r, kh);
            let ix = build_create_share_ix(fee_payer.into(), signer.into(), tape_address, r, kh, exp);
            let accounts = vec![
                sol(fee_payer, 1_000_000_000),
                sol(signer, 0),
                pda(tape_address, tape.pack(), tapedrive::ID),
                empty(share_address),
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

    // Creating a share when the PDA is already initialized (active, stale, or expired) is rejected.
    #[test]
    fn rejects_already_initialized_share() {
        let env = test_env();
        let now = env.now();

        let original_payer = Pubkey::new_unique();
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (share_address, _) = share_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let base = Share {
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
            Share { tape_number: TapeNumber(tape.id.0 - 1), ..base },
            Share { tape_rewind_count: tape.rewind_count - 1, ..base },
            Share { expiry: now - 10, ..base },
        ];

        for existing in existing_cases {
            let ix = build_create_share_ix(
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
                pda(share_address, existing.pack(), tapedrive::ID),
                pda(system_address, system().pack(), tapedrive::ID),
                system_program(),
            ];

            test_env().process_instruction(
                &ix,
                &accounts,
                &[
                    Check::err(ProgramError::AccountAlreadyInitialized),
                    Check::account(&Pubkey::from(share_address))
                        .data(existing.pack().as_ref())
                        .build(),
                ],
            );
        }
    }

    // Closing a stale/expired Share PDA first refunds the original rent_payer and allows re-creating it.
    #[test]
    fn close_stale_then_create_succeeds() {
        let env = test_env();
        let now = env.now();

        let original_payer = Pubkey::new_unique();
        let fee_payer = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let (share_address, _) = share_pda(tape_address, reader.into(), KEY_HASH);
        let (system_address, _) = system_pda();

        let tape = live_tape(authority, Pubkey::default());
        let expired_share = Share {
            tape: tape_address,
            tape_number: tape.id,
            tape_rewind_count: tape.rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: authority.into(),
            rent_payer: original_payer.into(),
            expiry: now - 1,
        };
        let share_account = pda(share_address, expired_share.pack(), tapedrive::ID);
        let share_rent = share_account.1.lamports;

        let new_expiry = now + 3600;
        let close_ix = build_close_share_ix(
            fee_payer.into(),
            fee_payer.into(),
            tape_address,
            share_address,
            original_payer.into(),
        );
        let create_ix = build_create_share_ix(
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
            share_account,
            pda(system_address, system().pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = Share {
            rent_payer: fee_payer.into(),
            expiry: new_expiry,
            ..expired_share
        };

        env.process_chain(
            &[
                (
                    &close_ix,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(share_address)).closed().build(),
                        Check::account(&original_payer).lamports(share_rent).build(),
                    ],
                ),
                (
                    &create_ix,
                    &[
                        Check::success(),
                        Check::account(&Pubkey::from(share_address))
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
