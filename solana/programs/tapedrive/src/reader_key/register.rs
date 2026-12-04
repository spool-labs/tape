use tape_api::program::prelude::*;

pub fn process_register_reader_key(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    // Parse zero-copy so the 1,184 B encapsulation key never sits on the 4 KB SBF stack.
    if data.len() != 8 + MLKEM768_EK_BYTES {
        return Err(ProgramError::InvalidInstructionData);
    }

    let alg = u64::from_le_bytes(
        data[0..8]
            .try_into()
            .map_err(|_| ProgramError::InvalidInstructionData)?,
    );
    let ek = &data[8..8 + MLKEM768_EK_BYTES];

    if alg != READER_KEY_ALG_MLKEM768 || ek.iter().all(|&b| b == 0) {
        return Err(TapeError::InvalidReaderKey.into());
    }

    let [
        fee_payer_info,
        reader_info,
        reader_key_info,
        system_program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    reader_info
        .is_signer()?;
    reader_key_info
        .is_writable()?;
    system_program_info
        .is_program(&system_program::ID)?;

    let reader: Address = (*reader_info.key).into();
    let (expected_pda, bump) = reader_key_pda(reader);
    reader_key_info.has_address(&expected_pda.into())?;

    let now = Clock::get()?.unix_timestamp;

    if reader_key_info.data_is_empty() {
        let seeds = [READER_KEY, reader.as_ref()];
        create_program_account_with_bump::<ReaderKey>(
            reader_key_info,
            system_program_info,
            fee_payer_info,
            &tapedrive::ID,
            &seeds,
            bump,
        )?;

        let rk = reader_key_info.as_account_mut::<ReaderKey>(&tapedrive::ID)?;
        rk.reader = reader;
        rk.rent_payer = (*fee_payer_info.key).into();
        rk.alg = alg;
        rk.updated_at = now;
        rk.ml_kem_ek.copy_from_slice(ek);
    } else {
        let rk = reader_key_info.as_account_mut::<ReaderKey>(&tapedrive::ID)?;
        if rk.reader != reader {
            return Err(ProgramError::InvalidAccountData);
        }
        // Preserve original rk.rent_payer so a different fee_payer on update cannot hijack rent.
        rk.alg = alg;
        rk.updated_at = now;
        rk.ml_kem_ek.copy_from_slice(ek);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    #[test]
    fn creates_reader_key() {
        let env = test_env();
        let now = env.now();

        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());
        let ek = [0x42u8; MLKEM768_EK_BYTES];

        let ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &ek,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(reader, 0),
            empty(pda_addr),
            system_program(),
        ];

        let expected = ReaderKey {
            reader: reader.into(),
            rent_payer: fee_payer.into(),
            alg: READER_KEY_ALG_MLKEM768,
            updated_at: now,
            ml_kem_ek: ek,
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn updates_reader_key_preserving_rent_payer() {
        let env = test_env();
        let now = env.now();

        let original_rent_payer = Pubkey::new_unique();
        let new_fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());

        let old_ek = [0x11u8; MLKEM768_EK_BYTES];
        let new_ek = [0x22u8; MLKEM768_EK_BYTES];

        let existing = ReaderKey {
            reader: reader.into(),
            rent_payer: original_rent_payer.into(),
            alg: READER_KEY_ALG_MLKEM768,
            updated_at: now - 100,
            ml_kem_ek: old_ek,
        };

        let ix = build_register_reader_key_ix(
            new_fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &new_ek,
        );

        let accounts = vec![
            sol(new_fee_payer, 1_000_000_000),
            sol(reader, 0),
            pda(pda_addr, existing.pack(), tapedrive::ID),
            system_program(),
        ];

        let expected = ReaderKey {
            reader: reader.into(),
            rent_payer: original_rent_payer.into(),
            alg: READER_KEY_ALG_MLKEM768,
            updated_at: now,
            ml_kem_ek: new_ek,
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(expected.pack().as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn rejects_invalid_inputs_and_unauthorized() {
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());
        let (other_pda, _) = reader_key_pda(other.into());
        let valid_ek = [0x33u8; MLKEM768_EK_BYTES];

        // Invalid alg (0 and 2)
        for bad_alg in [0u64, 2u64] {
            let ix = build_register_reader_key_ix(fee_payer.into(), reader.into(), bad_alg, &valid_ek);
            let accounts = vec![
                sol(fee_payer, 1_000_000_000),
                sol(reader, 0),
                empty(pda_addr),
                system_program(),
            ];
            test_env().process_instruction(
                &ix,
                &accounts,
                &[Check::err(TapeError::InvalidReaderKey.into())],
            );
        }

        // All-zero encapsulation key
        let zero_ek = [0u8; MLKEM768_EK_BYTES];
        let ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &zero_ek,
        );
        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(reader, 0),
            empty(pda_addr),
            system_program(),
        ];
        test_env().process_instruction(
            &ix,
            &accounts,
            &[Check::err(TapeError::InvalidReaderKey.into())],
        );

        // Bad data length (short and long)
        let mut short_ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &valid_ek,
        );
        short_ix.data.pop();
        test_env().process_instruction(
            &short_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        let mut long_ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &valid_ek,
        );
        long_ix.data.push(0xFF);
        test_env().process_instruction(
            &long_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        // Wrong PDA (derived for a different reader)
        let mut wrong_pda_ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &valid_ek,
        );
        wrong_pda_ix.accounts[2] = AccountMeta::new(other_pda.into(), false);
        let wrong_pda_accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(reader, 0),
            empty(other_pda),
            system_program(),
        ];
        test_env().process_instruction(
            &wrong_pda_ix,
            &wrong_pda_accounts,
            &[Check::err(ProgramError::InvalidAccountData)],
        );

        // Missing reader signature
        let mut unsigned_ix = build_register_reader_key_ix(
            fee_payer.into(),
            reader.into(),
            READER_KEY_ALG_MLKEM768,
            &valid_ek,
        );
        unsigned_ix.accounts[1].is_signer = false;
        test_env().process_instruction(
            &unsigned_ix,
            &accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );
    }
}
