use tape_api::program::prelude::*;

pub fn process_register_reader(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    // Parse zero-copy so the encapsulation key never sits on the 4 KB SBF stack.
    if data.len() < 8 {
        return Err(ProgramError::InvalidInstructionData);
    }

    let alg = u64::from_le_bytes(
        data[0..8]
            .try_into()
            .map_err(|_| ProgramError::InvalidInstructionData)?,
    );
    let Some(expected_key_len) = reader_key_len_for_alg(alg) else {
        return Err(TapeError::InvalidReader.into());
    };
    if data.len() != 8 + expected_key_len {
        return Err(ProgramError::InvalidInstructionData);
    }

    let ek = &data[8..];
    if ek.iter().all(|&b| b == 0) {
        return Err(TapeError::InvalidReader.into());
    }

    let [
        fee_payer_info,
        reader_info,
        reader_pda_info,
        system_program_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    reader_info
        .is_signer()?;
    reader_pda_info
        .is_writable()?;
    system_program_info
        .is_program(&system_program::ID)?;

    let reader: Address = (*reader_info.key).into();
    let alg_bytes = alg.to_le_bytes();
    let (expected_pda, bump) = reader_pda(reader, alg);
    reader_pda_info.has_address(&expected_pda.into())?;

    let now = Clock::get()?.unix_timestamp;
    let space = Reader::size_for_capacity(expected_key_len as u64);

    if reader_pda_info.data_is_empty() {
        let seeds = [READER, reader.as_ref(), &alg_bytes];
        create_account_with_size::<Reader>(
            reader_pda_info,
            system_program_info,
            fee_payer_info,
            space,
            &tapedrive::ID,
            &seeds,
            bump,
        )?;

        let header = Reader::header_mut(reader_pda_info, &tapedrive::ID)?;
        header.reader = reader;
        header.alg = alg;
        header.updated_at = now;
        header.key = Tail::new(expected_key_len as u64, expected_key_len as u64);

        let (_, key_slot) = Reader::read_mut(reader_pda_info, &tapedrive::ID)?;
        key_slot.copy_from_slice(ek);
    } else {
        let (header, key_slot) = Reader::read_mut(reader_pda_info, &tapedrive::ID)?;
        if header.reader != reader || header.alg != alg || key_slot.len() != expected_key_len {
            return Err(ProgramError::InvalidAccountData);
        }
        header.updated_at = now;
        key_slot.copy_from_slice(ek);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    #[test]
    fn creates_reader() {
        let env = test_env();
        let now = env.now();

        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);
        let ek = [0x42u8; MLKEM768_EK_BYTES];

        let ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
            &ek,
        );

        let accounts = vec![
            sol(fee_payer, 1_000_000_000),
            sol(reader, 0),
            empty(pda_addr),
            system_program(),
        ];

        let expected = Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768,
            updated_at: now,
            key: Tail::new(ek.len() as u64, ek.len() as u64),
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(expected.pack_with(&ek).as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn updates_reader_in_place() {
        let env = test_env();
        let now = env.now();

        let new_fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);

        let old_ek = [0x11u8; MLKEM768_EK_BYTES];
        let new_ek = [0x22u8; MLKEM768_EK_BYTES];

        let existing = Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768,
            updated_at: now - 100,
            key: Tail::new(old_ek.len() as u64, old_ek.len() as u64),
        };

        let ix = build_register_reader_ix(
            new_fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
            &new_ek,
        );

        let accounts = vec![
            sol(new_fee_payer, 1_000_000_000),
            sol(reader, 0),
            pda(pda_addr, existing.pack_with(&old_ek), tapedrive::ID),
            system_program(),
        ];

        let expected = Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768,
            updated_at: now,
            key: Tail::new(new_ek.len() as u64, new_ek.len() as u64),
        };

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(expected.pack_with(&new_ek).as_ref())
                    .build(),
            ],
        );
    }

    #[test]
    fn rejects_invalid_inputs_and_unauthorized() {
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);
        let (other_pda, _) = reader_pda(other.into(), READER_ALG_MLKEM768);
        let valid_ek = [0x33u8; MLKEM768_EK_BYTES];

        // Unsupported alg (0 and 2)
        for bad_alg in [0u64, 2u64] {
            let (bad_pda, _) = reader_pda(reader.into(), bad_alg);
            let ix = build_register_reader_ix(fee_payer.into(), reader.into(), bad_alg, &valid_ek);
            let accounts = vec![
                sol(fee_payer, 1_000_000_000),
                sol(reader, 0),
                empty(bad_pda),
                system_program(),
            ];
            test_env().process_instruction(
                &ix,
                &accounts,
                &[Check::err(TapeError::InvalidReader.into())],
            );
        }

        // All-zero encapsulation key
        let zero_ek = [0u8; MLKEM768_EK_BYTES];
        let ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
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
            &[Check::err(TapeError::InvalidReader.into())],
        );

        // Bad data length (short and long)
        let mut short_ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
            &valid_ek,
        );
        short_ix.data.pop();
        test_env().process_instruction(
            &short_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        let mut long_ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
            &valid_ek,
        );
        long_ix.data.push(0xFF);
        test_env().process_instruction(
            &long_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );

        // Wrong PDA (derived for a different reader)
        let mut wrong_pda_ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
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
        let mut unsigned_ix = build_register_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768,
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
