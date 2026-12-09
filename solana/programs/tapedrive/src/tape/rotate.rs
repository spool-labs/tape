use tape_api::event::TapeKeyRotated;
use tape_api::program::prelude::*;

use crate::tape::helpers::{
    authorize_tape_operator,
    verified_tape_address,
};

pub fn process_rotate_tape_key(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    let args = RotateTapeKey::try_from_bytes(data)?;
    let [
        fee_payer_info,
        signer_info,
        tape_info,
        system_info,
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

    event_info
        .is_event()?;
    program_info
        .is_program(&tapedrive::ID)?;

    let system = system_info
        .is_system()?
        .as_account::<System>(&tapedrive::ID)?;

    let tape = tape_info
        .is_writable()?
        .as_account_mut::<Tape>(&tapedrive::ID)?;

    if tape.is_system() {
        return Err(TapeError::UnexpectedState.into());
    }

    let tape_address = verified_tape_address(tape_info, tape)?;
    authorize_tape_operator(tape, (*signer_info.key).into())?;

    let epoch = current_epoch(system);
    if tape.is_expired(epoch) {
        return Err(TapeError::TapeExpired.into());
    }

    if tape.encryption_index != args.expected_encryption_index {
        return Err(TapeError::UnexpectedState.into());
    }

    tape.advance_encryption_index()?;

    TapeKeyRotated {
        tape: tape_address,
        encryption_index: tape.encryption_index,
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
            encryption_index: 3,
            ..Tape::zeroed()
        }
    }

    fn rotate_case_with_expected(
        tape: Tape,
        signer: Pubkey,
        expected_encryption_index: u64,
        outcome: Result<(), ProgramError>,
    ) {
        let fee_payer = Pubkey::new_unique();
        let (tape_address, _) = tape_pda(tape.authority);
        let (system_address, _) = system_pda();

        let instruction = build_rotate_tape_key_ix(
            fee_payer.into(),
            signer.into(),
            tape_address,
            expected_encryption_index,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(signer, 0),
            pda(tape_address, tape.pack(), tapedrive::ID),
            pda(system_address, system().pack(), tapedrive::ID),
        ];

        let env = test_env();
        if let Err(err) = outcome {
            env.process_instruction(
                &instruction,
                &accounts,
                &[
                    Check::err(err),
                    Check::account(&Pubkey::from(tape_address))
                        .data(tape.pack().as_ref())
                        .build(),
                ],
            );
            return;
        }

        let expected = Tape {
            encryption_index: tape.encryption_index + 1,
            ..tape
        };
        env.process_instruction(
            &instruction,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(tape_address))
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );

        let events = env.events_of(EventType::TapeKeyRotated);
        assert_eq!(events.len(), 1);
        let emitted = TapeKeyRotated::try_from_bytes(&events[0]).expect("TapeKeyRotated");
        assert_eq!(emitted.tape, tape_address);
        assert_eq!(emitted.encryption_index, expected.encryption_index);
    }

    fn rotate_case(tape: Tape, signer: Pubkey, outcome: Result<(), ProgramError>) {
        let expected = tape.encryption_index;
        rotate_case_with_expected(tape, signer, expected, outcome);
    }

    #[test]
    fn authority_rotates_key() {
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        rotate_case(live_tape(authority, delegate), authority, Ok(()));
    }

    #[test]
    fn delegate_rotates_key() {
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        rotate_case(live_tape(authority, delegate), delegate, Ok(()));
    }

    #[test]
    fn rejects_stranger() {
        let authority = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        rotate_case(
            live_tape(authority, delegate),
            stranger,
            Err(ProgramError::InvalidAccountData),
        );
    }

    #[test]
    fn rejects_system_tape() {
        let authority = Pubkey::new_unique();
        let tape = Tape {
            flags: TapeFlags::SYSTEM,
            ..live_tape(authority, Pubkey::default())
        };
        rotate_case(tape, authority, Err(TapeError::UnexpectedState.into()));
    }

    #[test]
    fn rejects_expired_tape() {
        let authority = Pubkey::new_unique();
        let tape = Tape {
            expiry_epoch: CURRENT_EPOCH,
            ..live_tape(authority, Pubkey::default())
        };
        rotate_case(tape, authority, Err(TapeError::TapeExpired.into()));
    }

    #[test]
    fn rejects_encryption_index_overflow() {
        let authority = Pubkey::new_unique();
        let tape = Tape {
            encryption_index: u16::MAX as u64,
            ..live_tape(authority, Pubkey::default())
        };
        rotate_case(tape, authority, Err(TapeError::EncryptionIndexOverflow.into()));
    }

    #[test]
    fn rejects_stale_expected_index() {
        let authority = Pubkey::new_unique();
        let tape = live_tape(authority, Pubkey::default());
        rotate_case_with_expected(
            tape,
            authority,
            tape.encryption_index - 1,
            Err(TapeError::UnexpectedState.into()),
        );
        rotate_case_with_expected(
            tape,
            authority,
            tape.encryption_index + 1,
            Err(TapeError::UnexpectedState.into()),
        );
    }
}
