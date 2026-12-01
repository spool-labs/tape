use tape_api::program::prelude::*;

// The event's bytes are this call's data, and a block reader takes them from
// the inner instruction. Only the program signs for the event address, so the
// call comes from the program itself.
pub fn process_event(accounts: &[AccountInfo<'_>], _data: &[u8]) -> ProgramResult {
    let [
        event_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    event_info
        .is_event()?
        .is_signer()?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::Account;
    use tape_api::event::EpochCreated;
    use tape_test::*;

    const TARGET: EpochNumber = EpochNumber(7);

    // a transaction can carry the event address only unsigned, so this is
    // every call from the top level
    #[test]
    fn unsigned_address() {
        let event = EpochCreated { epoch: TARGET }.to_bytes();

        let mut instruction = build_event_ix(&event);
        instruction.accounts[0].is_signer = false;

        let env = test_env();
        env.process_instruction(
            &instruction,
            &[],
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );
    }

    // a signer at any other address is refused
    #[test]
    fn wrong_address() {
        let event = EpochCreated { epoch: TARGET }.to_bytes();
        let signer = Pubkey::new_unique();

        let mut instruction = build_event_ix(&event);
        instruction.accounts[0].pubkey = signer;

        let env = test_env();
        env.process_instruction(
            &instruction,
            &[(signer, Account::default())],
            &[Check::err(ProgramError::InvalidAccountData)],
        );
    }

    // an instruction's event is one inner call that carries the event's bytes
    #[test]
    fn inner_instruction() {
        let fee_payer = Pubkey::new_unique();
        let (epoch_address, _) = epoch_pda(TARGET);

        let instruction = build_create_epoch_ix(fee_payer.into(), TARGET);
        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            empty(epoch_address),
            system_program(),
            rent_sysvar(),
        ];

        let env = test_env();
        env.process_instruction(&instruction, &accounts, &[Check::success()]);

        let events = env.events_of(EventType::EpochCreated);
        let expected = EpochCreated { epoch: TARGET }.to_bytes();

        assert_eq!(events, vec![expected]);
    }
}
