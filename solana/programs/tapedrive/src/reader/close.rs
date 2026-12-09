use tape_api::program::prelude::*;

pub fn process_close_reader(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    if !data.is_empty() {
        return Err(ProgramError::InvalidInstructionData);
    }

    let [
        fee_payer_info,
        reader_info,
        reader_pda_info,
    ] = accounts else {
        return Err(ProgramError::NotEnoughAccountKeys);
    };

    fee_payer_info
        .is_signer()?
        .is_writable()?;
    reader_info.is_signer()?;
    reader_pda_info.is_writable()?;

    let reader: Address = (*reader_info.key).into();
    let (expected_pda, _) = reader_pda(reader);
    reader_pda_info.has_address(&expected_pda.into())?;

    if reader_pda_info.key == fee_payer_info.key {
        return Err(ProgramError::InvalidAccountData);
    }

    // Borrow zero-copy without copying the 1,232 B struct onto the 4 KB SBF stack.
    {
        let r = reader_pda_info.as_account::<Reader>(&tapedrive::ID)?;
        if r.reader != reader {
            return Err(ProgramError::InvalidAccountData);
        }
    }

    reader_pda_info.try_borrow_mut_data()?.fill(0);
    // A reader PDA does not record who paid its rent, so rent goes to the fee payer.
    close_account(reader_pda_info, fee_payer_info)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tape_test::*;

    fn make_reader(reader: Pubkey, updated_at: i64) -> Reader {
        Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768,
            updated_at,
            ml_kem_ek: [0x77u8; MLKEM768_EK_BYTES],
        }
    }

    // Closing a reader account refunds rent to the fee payer.
    #[test]
    fn closes_and_refunds_payer() {
        let env = test_env();
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into());

        let r = make_reader(reader, env.now());
        let pda_account = pda(pda_addr, r.pack(), tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_ix(fee_payer.into(), reader.into());
        let accounts = vec![
            sol(fee_payer, initial),
            sol(reader, 0),
            pda_account,
        ];

        env.process_instruction(
            &ix,
            &accounts,
            &[
                Check::success(),
                Check::account(&Pubkey::from(pda_addr)).closed().build(),
                Check::account(&fee_payer).lamports(initial + rent).build(),
                Check::account(&reader).lamports(0).build(),
            ],
        );
    }

    // Closing a reader succeeds when the reader is also the fee payer.
    #[test]
    fn closes_when_reader_is_payer() {
        let env = test_env();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into());

        let r = make_reader(reader, env.now());
        let pda_account = pda(pda_addr, r.pack(), tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_ix(reader.into(), reader.into());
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

    // Rejects wrong signers and invalid close-reader accounts.
    #[test]
    fn rejects_bad_signer_inputs() {
        let now = test_env().now();
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let stranger = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into());
        let r = make_reader(reader, now);

        // Stranger tries to close reader's PDA
        let mut stranger_ix = build_close_reader_ix(fee_payer.into(), stranger.into());
        stranger_ix.accounts[2] = AccountMeta::new(pda_addr.into(), false);
        let stranger_accounts = vec![
            sol(fee_payer, 1_000_000),
            sol(stranger, 0),
            pda(pda_addr, r.pack(), tapedrive::ID),
        ];
        test_env().process_instruction(
            &stranger_ix,
            &stranger_accounts,
            &[
                Check::err(ProgramError::InvalidAccountData),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(r.pack().as_ref())
                    .build(),
            ],
        );

        // Missing reader signature
        let mut unsigned_reader_ix = build_close_reader_ix(fee_payer.into(), reader.into());
        unsigned_reader_ix.accounts[1].is_signer = false;
        let accounts = vec![
            sol(fee_payer, 1_000_000),
            sol(reader, 0),
            pda(pda_addr, r.pack(), tapedrive::ID),
        ];
        test_env().process_instruction(
            &unsigned_reader_ix,
            &accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );

        // Missing fee_payer signature
        let mut unsigned_payer_ix = build_close_reader_ix(fee_payer.into(), reader.into());
        unsigned_payer_ix.accounts[0].is_signer = false;
        test_env().process_instruction(
            &unsigned_payer_ix,
            &accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );

        // Trailing instruction data
        let mut bad_data_ix = build_close_reader_ix(fee_payer.into(), reader.into());
        bad_data_ix.data.push(0x01);
        test_env().process_instruction(
            &bad_data_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );
    }
}
