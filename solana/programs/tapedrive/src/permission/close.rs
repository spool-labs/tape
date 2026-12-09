use tape_api::event::PermissionClosed;
use tape_api::program::prelude::*;

use crate::tape::helpers::authorize_tape_operator;

pub fn process_close_permission(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let _args = ClosePermission::try_from_bytes(data)?;
    let [
        fee_payer_info,
        signer_info,
        tape_info,
        permission_info,
        rent_payer_info,
        event_info,
        program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;

    permission_info
        .is_writable()?;

    rent_payer_info
        .is_writable()?;

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let permission = *permission_info.as_account::<Permission>(&tapedrive::ID)?;

    // Validate tape_info matches permission.tape before inspecting tape state.
    if *tape_info.key != Pubkey::from(permission.tape) {
        return Err(ProgramError::InvalidAccountData);
    }

    if *rent_payer_info.key != Pubkey::from(permission.rent_payer) {
        return Err(ProgramError::InvalidAccountData);
    }

    if permission_info.key == rent_payer_info.key {
        return Err(ProgramError::InvalidAccountData);
    }

    let (expected_permission, _) =
        permission_pda(permission.tape, permission.reader, permission.key_hash);
    if *permission_info.key != Pubkey::from(expected_permission) {
        return Err(ProgramError::InvalidAccountData);
    }

    let tape_closed = tape_info.data_is_empty() && tape_info.owner == &system_program::ID;
    if !tape_closed {
        let tape = tape_info.as_account::<Tape>(&tapedrive::ID)?;
        let now = Clock::get()?.unix_timestamp;
        if permission.is_active(tape.id, tape.rewind_count, now)
            && permission.is_signer_active(tape.authority, tape.delegate)
        {
            signer_info.is_signer()?;
            authorize_tape_operator(tape, (*signer_info.key).into())?;
        }
    }

    PermissionClosed {
        tape: permission.tape,
        reader: permission.reader,
        key_hash: permission.key_hash,
    }
    .emit(event_info, program_info)?;

    permission_info.try_borrow_mut_data()?.fill(0);
    close_account(permission_info, rent_payer_info)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::Account;
    use tape_test::*;

    const KEY_HASH: Hash = Hash([0x42; 32]);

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

    fn make_permission(
        tape_address: Address,
        tape_number: TapeNumber,
        tape_rewind_count: u64,
        reader: Pubkey,
        signer: Pubkey,
        rent_payer: Pubkey,
        expiry: i64,
    ) -> Permission {
        Permission {
            tape: tape_address,
            tape_number,
            tape_rewind_count,
            reader: reader.into(),
            key_hash: KEY_HASH,
            signer: signer.into(),
            rent_payer: rent_payer.into(),
            expiry,
        }
    }

    fn run_close(
        tape_account: (Pubkey, Account),
        permission: Permission,
        signer: Pubkey,
        rent_payer_passed: Pubkey,
        outcome: Result<(), ProgramError>,
    ) {
        let fee_payer = Pubkey::new_unique();
        let (permission_address, _) =
            permission_pda(permission.tape, permission.reader, permission.key_hash);
        let permission_account = pda(permission_address, permission.pack(), tapedrive::ID);
        let permission_rent = permission_account.1.lamports;

        let ix = build_close_permission_ix(
            fee_payer.into(),
            signer.into(),
            tape_account.0.into(),
            permission_address,
            rent_payer_passed.into(),
        );

        let mut accounts = vec![
            sol(fee_payer, 1_000_000_000),
            tape_account,
            permission_account,
        ];
        if signer != fee_payer {
            accounts.push(sol(signer, 0));
        }
        if rent_payer_passed != fee_payer && rent_payer_passed != signer {
            accounts.push(sol(rent_payer_passed, 0));
        }

        let env = test_env();
        if let Err(err) = outcome {
            env.process_instruction(
                &ix,
                &accounts,
                &[
                    Check::err(err),
                    Check::account(&Pubkey::from(permission_address))
                        .owner(&tapedrive::ID)
                        .data(permission.pack().as_ref())
                        .build(),
                ],
            );
            return;
        }

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(permission_address)).closed().build(),
                Check::account(&rent_payer_passed).lamports(permission_rent).build(),
            ],
        );

        let events = env.events_of(EventType::PermissionClosed);
        assert_eq!(events.len(), 1);
        let emitted = PermissionClosed::try_from_bytes(&events[0]).expect("PermissionClosed");
        assert_eq!(emitted.tape, permission.tape);
        assert_eq!(emitted.reader, permission.reader);
        assert_eq!(emitted.key_hash, permission.key_hash);
    }

    #[test]
    fn active_closed_by_authority() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, tape.id, tape.rewind_count, reader, authority, rent_payer, now + 3600);

        run_close(pda(tape_address, tape.pack(), tapedrive::ID), permission, authority, rent_payer, Ok(()));
    }

    #[test]
    fn active_closed_by_delegate() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, delegate);
        let permission = make_permission(tape_address, tape.id, tape.rewind_count, reader, authority, rent_payer, now + 3600);

        run_close(pda(tape_address, tape.pack(), tapedrive::ID), permission, delegate, rent_payer, Ok(()));
    }

    #[test]
    fn active_rejects_stranger() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, tape.id, tape.rewind_count, reader, authority, rent_payer, now + 3600);

        run_close(
            pda(tape_address, tape.pack(), tapedrive::ID),
            permission,
            stranger,
            rent_payer,
            Err(ProgramError::InvalidAccountData),
        );
    }

    #[test]
    fn expired_closed_permissionlessly() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, tape.id, tape.rewind_count, reader, authority, rent_payer, now);

        run_close(pda(tape_address, tape.pack(), tapedrive::ID), permission, stranger, rent_payer, Ok(()));
    }

    // A permission created by a delegate can be closed permissionlessly once the delegate is revoked.
    #[test]
    fn revoked_delegate_permissionless() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let old_delegate = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(
            tape_address,
            tape.id,
            tape.rewind_count,
            reader,
            old_delegate,
            rent_payer,
            now + 3600,
        );

        run_close(
            pda(tape_address, tape.pack(), tapedrive::ID),
            permission,
            stranger,
            rent_payer,
            Ok(()),
        );
    }

    // A permission with a stale rewind count can be closed permissionlessly.
    #[test]
    fn stale_rewind_permissionless() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, tape.id, tape.rewind_count - 1, reader, authority, rent_payer, now + 3600);

        run_close(pda(tape_address, tape.pack(), tapedrive::ID), permission, stranger, rent_payer, Ok(()));
    }

    // A permission with a stale tape number can be closed permissionlessly.
    #[test]
    fn stale_tape_number_permissionless() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, TapeNumber(tape.id.0 - 1), tape.rewind_count, reader, authority, rent_payer, now + 3600);

        run_close(pda(tape_address, tape.pack(), tapedrive::ID), permission, stranger, rent_payer, Ok(()));
    }

    #[test]
    fn closed_tape_dust_permissionless() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let permission = make_permission(tape_address, TapeNumber(7), 2, reader, authority, rent_payer, now + 3600);

        // Closed tape with dust lamports (owner = system_program, data = empty).
        let closed_tape = sol(tape_address, 5_000);
        run_close(closed_tape, permission, stranger, rent_payer, Ok(()));
    }

    // Rejects closing against a wrong tape account even when it is empty.
    #[test]
    fn rejects_wrong_empty_tape() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let permission = make_permission(tape_address, TapeNumber(7), 2, reader, authority, rent_payer, now + 3600);

        // Passing a DIFFERENT empty account as tape_info must be rejected!
        let bogus_tape = empty(Pubkey::new_unique());
        run_close(bogus_tape, permission, stranger, rent_payer, Err(ProgramError::InvalidAccountData));
    }

    #[test]
    fn rejects_wrong_rent_payer() {
        let now = test_env().now();
        let authority = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let thief = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(authority.into());
        let tape = live_tape(authority, Pubkey::default());
        let permission = make_permission(tape_address, tape.id, tape.rewind_count, reader, authority, rent_payer, now + 3600);

        run_close(
            pda(tape_address, tape.pack(), tapedrive::ID),
            permission,
            authority,
            thief,
            Err(ProgramError::InvalidAccountData),
        );
    }
}
