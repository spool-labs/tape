use tape_api::program::prelude::*;

pub fn process_close_reader(accounts: &[AccountInfo<'_>], data: &[u8]) -> ProgramResult {
    if data.len() != 8 {
        return Err(ProgramError::InvalidInstructionData);
    }
    let alg = u64::from_le_bytes(
        data[0..8]
            .try_into()
            .map_err(|_| ProgramError::InvalidInstructionData)?,
    );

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
    let (expected_pda, _) = reader_pda(reader, alg);
    reader_pda_info.has_address(&expected_pda.into())?;

    if reader_pda_info.key == fee_payer_info.key {
        return Err(ProgramError::InvalidAccountData);
    }

    // Borrow zero-copy without copying the variable-length key onto the 4 KB SBF stack.
    {
        let header = Reader::header(reader_pda_info, &tapedrive::ID)?;
        if header.reader != reader || header.alg != alg {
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

    fn make_reader_data(reader: Pubkey, updated_at: i64) -> Vec<u8> {
        let ek = [0x77u8; MLKEM768_EK_BYTES];
        Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768,
            updated_at,
            key: Tail::new(ek.len() as u64, ek.len() as u64),
        }
        .pack_with(&ek)
    }

    // Closing a reader account refunds rent to the fee payer.
    #[test]
    fn closes_and_refunds_payer() {
        let env = test_env();
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);

        let r_data = make_reader_data(reader, env.now());
        let pda_account = pda(pda_addr, r_data, tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_ix(fee_payer.into(), reader.into(), READER_ALG_MLKEM768);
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
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);

        let r_data = make_reader_data(reader, env.now());
        let pda_account = pda(pda_addr, r_data, tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_ix(reader.into(), reader.into(), READER_ALG_MLKEM768);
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
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768);
        let r_data = make_reader_data(reader, now);

        // Stranger tries to close reader's PDA
        let mut stranger_ix =
            build_close_reader_ix(fee_payer.into(), stranger.into(), READER_ALG_MLKEM768);
        stranger_ix.accounts[2] = AccountMeta::new(pda_addr.into(), false);
        let stranger_accounts = vec![
            sol(fee_payer, 1_000_000),
            sol(stranger, 0),
            pda(pda_addr, r_data.clone(), tapedrive::ID),
        ];
        test_env().process_instruction(
            &stranger_ix,
            &stranger_accounts,
            &[
                Check::err(ProgramError::InvalidAccountData),
                Check::account(&Pubkey::from(pda_addr))
                    .owner(&tapedrive::ID)
                    .data(r_data.as_ref())
                    .build(),
            ],
        );

        // Missing reader signature
        let mut unsigned_reader_ix =
            build_close_reader_ix(fee_payer.into(), reader.into(), READER_ALG_MLKEM768);
        unsigned_reader_ix.accounts[1].is_signer = false;
        let accounts = vec![
            sol(fee_payer, 1_000_000),
            sol(reader, 0),
            pda(pda_addr, r_data, tapedrive::ID),
        ];
        test_env().process_instruction(
            &unsigned_reader_ix,
            &accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );

        // Missing fee_payer signature
        let mut unsigned_payer_ix =
            build_close_reader_ix(fee_payer.into(), reader.into(), READER_ALG_MLKEM768);
        unsigned_payer_ix.accounts[0].is_signer = false;
        test_env().process_instruction(
            &unsigned_payer_ix,
            &accounts,
            &[Check::err(ProgramError::MissingRequiredSignature)],
        );

        // Trailing instruction data
        let mut bad_data_ix =
            build_close_reader_ix(fee_payer.into(), reader.into(), READER_ALG_MLKEM768);
        bad_data_ix.data.push(0x01);
        test_env().process_instruction(
            &bad_data_ix,
            &accounts,
            &[Check::err(ProgramError::InvalidInstructionData)],
        );
    }

    // Closing a hybrid reader account refunds rent to the fee payer.
    #[test]
    fn closes_hybrid_reader_and_refunds_payer() {
        let env = test_env();
        let fee_payer = Pubkey::new_unique();
        let reader = Pubkey::new_unique();
        let (pda_addr, _) = reader_pda(reader.into(), READER_ALG_MLKEM768_X25519);

        let ek = [0x88u8; MLKEM768_X25519_EK_BYTES];
        let r_data = Reader {
            reader: reader.into(),
            alg: READER_ALG_MLKEM768_X25519,
            updated_at: env.now(),
            key: Tail::new(ek.len() as u64, ek.len() as u64),
        }
        .pack_with(&ek);
        let pda_account = pda(pda_addr, r_data, tapedrive::ID);
        let rent = pda_account.1.lamports;
        let initial = 1_000_000;

        let ix = build_close_reader_ix(
            fee_payer.into(),
            reader.into(),
            READER_ALG_MLKEM768_X25519,
        );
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
}
