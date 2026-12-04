use tape_api::program::prelude::*;

pub fn process_close_reader_key(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    if !data.is_empty() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let [
        reader_info,
        reader_key_info,
        rent_payer_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    reader_info.is_signer()?;
    reader_key_info.is_writable()?;
    rent_payer_info.is_writable()?;

    let reader: Address = (*reader_info.key).into();
    let (expected_pda, _) = reader_key_pda(reader);
    reader_key_info.has_address(&expected_pda.into())?;

    if reader_key_info.key == rent_payer_info.key {
        return Err(ProgramError::InvalidAccountData);
    }

    // Borrow zero-copy without copying the 1,264 B struct onto the 4 KB SBF stack.
    {
        let rk = reader_key_info.as_account::<ReaderKey>(&tapedrive::ID)?;
        if rk.reader != reader {
            return Err(ProgramError::InvalidAccountData);
        }
        if *rent_payer_info.key != Pubkey::from(rk.rent_payer) {
            return Err(ProgramError::InvalidAccountData);
        }
    }

    reader_key_info.try_borrow_mut_data()?.fill(0);
    close_account(reader_key_info, rent_payer_info)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn make_reader_key(reader: Pubkey, rent_payer: Pubkey, updated_at: i64) -> ReaderKey {
        ReaderKey {
            reader: reader.into(),
            rent_payer: rent_payer.into(),
            alg: READER_KEY_ALG_MLKEM768,
            updated_at,
            ml_kem_ek: [0x77u8; MLKEM768_EK_BYTES],
        }
    }

    #[test]
    fn closes_reader_key_and_refunds_rent_payer() {
        let env = test_env();
        let reader = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());

        let rk = make_reader_key(reader, rent_payer, env.now());
        let pda_account = pda(pda_addr, rk.pack(), tapedrive::ID);
        let rent = pda_account.1.lamports;

        let ix = build_close_reader_key_ix(reader.into(), rent_payer.into());
        let accounts = vec![
            sol(reader, 1_000_000),
            pda_account,
            sol(rent_payer, 0),
        ];

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr)).closed().build(),
                Check::account(&rent_payer).lamports(rent).build(),
            ],
        );
    }

    #[test]
    fn closes_reader_key_when_reader_is_rent_payer() {
        let env = test_env();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());

        let rk = make_reader_key(reader, reader, env.now());
        let pda_account = pda(pda_addr, rk.pack(), tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_key_ix(reader.into(), reader.into());
        let accounts = vec![
            sol(reader, initial),
            pda_account,
        ];

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr)).closed().build(),
                Check::account(&reader).lamports(initial + rent).build(),
            ],
        );
    }

    #[test]
    fn rejects_wrong_signer_and_wrong_rent_payer() {
        let now = test_env().now();
        let reader = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let rent_payer = Pubkey::new_unique();
        let thief = Pubkey::new_unique();
        let (pda_addr, _) = reader_key_pda(reader.into());
        let rk = make_reader_key(reader, rent_payer, now);

        // Wrong rent_payer
        let wrong_payer_ix = build_close_reader_key_ix(reader.into(), thief.into());
        let accounts = vec![
            sol(reader, 1_000_000),
            pda(pda_addr, rk.pack(), tapedrive::ID),
            sol(thief, 0),
        ];
        test_env().process_instruction(
            &wrong_payer_ix,
            &accounts,
            &[
                Check::err(ProgramError::InvalidAccountData),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(rk.pack().as_ref())
                    .build(),
            ],
        );

        // Stranger tries to close reader's PDA
        let mut stranger_ix = build_close_reader_key_ix(stranger.into(), rent_payer.into());
        stranger_ix.accounts[1] = AccountMeta::new(pda_addr.into(), false);
        let stranger_accounts = vec![
            sol(stranger, 1_000_000),
            pda(pda_addr, rk.pack(), tapedrive::ID),
            sol(rent_payer, 0),
        ];
        test_env().process_instruction(
            &stranger_ix,
            &stranger_accounts,
            &[Check::err(ProgramError::InvalidAccountData)],
        );

        // Missing reader signature
        let mut unsigned_ix = build_close_reader_key_ix(reader.into(), rent_payer.into());
        unsigned_ix.accounts[0].is_signer = false;
        let unsigned_accounts = vec![
            sol(reader, 1_000_000),
            pda(pda_addr, rk.pack(), tapedrive::ID),
            sol(rent_payer, 0),
        ];
        test_env().process_instruction(
            &unsigned_ix,
            &unsigned_accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );

        // Trailing instruction data
        let mut bad_data_ix = build_close_reader_key_ix(reader.into(), rent_payer.into());
        bad_data_ix.data.push(0x01);
        test_env().process_instruction(
            &bad_data_ix,
            &unsigned_accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );
    }
}
