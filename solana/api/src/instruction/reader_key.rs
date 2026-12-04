use tape_solana::*;
use tape_crypto::address::Address;

use crate::instruction::TapeInstruction;
use crate::program::tapedrive::{self, reader_key_pda};
use crate::state::MLKEM768_EK_BYTES;

/// Wire length of a `RegisterReaderKey` instruction payload including discriminator:
/// `[disc: 1B] || [alg: 8B LE] || [ml_kem_ek: 1184B]` = `1193` bytes.
pub const REGISTER_READER_KEY_DATA_LEN: usize = 1 + 8 + MLKEM768_EK_BYTES;

/// Build a `RegisterReaderKey` instruction without materializing a large struct on the stack.
///
/// Accounts:
/// 0. `[signer, writable]` `fee_payer` — pays rent when creating a new PDA.
/// 1. `[signer]` `reader` — owns the `ReaderKey` PDA.
/// 2. `[writable]` `reader_key_pda` — `[b"reader_key", reader]`.
/// 3. `[]` `system_program`
pub fn build_register_reader_key_ix(
    fee_payer: Address,
    reader: Address,
    alg: u64,
    ml_kem_ek: &[u8; MLKEM768_EK_BYTES],
) -> Instruction {
    let (reader_key_address, _) = reader_key_pda(reader);

    let mut data = Vec::with_capacity(REGISTER_READER_KEY_DATA_LEN);
    data.push(TapeInstruction::RegisterReaderKey as u8);
    data.extend_from_slice(&alg.to_le_bytes());
    data.extend_from_slice(ml_kem_ek);

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(reader.into(), true),
            AccountMeta::new(reader_key_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
        ],
        data,
    }
}

/// Build a `CloseReaderKey` instruction to close a reader's `ReaderKey` PDA
/// and refund rent to `rent_payer`.
///
/// Accounts:
/// 0. `[signer]` `reader` — owns the `ReaderKey` PDA.
/// 1. `[writable]` `reader_key_pda` — `[b"reader_key", reader]`.
/// 2. `[writable]` `rent_payer` — original rent payer recorded on the PDA.
pub fn build_close_reader_key_ix(
    reader: Address,
    rent_payer: Address,
) -> Instruction {
    let (reader_key_address, _) = reader_key_pda(reader);

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new_readonly(reader.into(), true),
            AccountMeta::new(reader_key_address.into(), false),
            AccountMeta::new(rent_payer.into(), false),
        ],
        data: vec![TapeInstruction::CloseReaderKey as u8],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::READER_KEY_ALG_MLKEM768;

    #[test]
    fn reader_key_instructions_wire_layout() {
        let fee_payer = Address::new_unique();
        let reader = Address::new_unique();
        let rent_payer = Address::new_unique();
        let ek = [0x5Au8; MLKEM768_EK_BYTES];

        let reg_ix = build_register_reader_key_ix(fee_payer, reader, READER_KEY_ALG_MLKEM768, &ek);
        assert_eq!(reg_ix.program_id, tapedrive::ID);
        assert_eq!(reg_ix.data.len(), 1193);
        assert_eq!(reg_ix.data[0], TapeInstruction::RegisterReaderKey as u8);
        assert_eq!(reg_ix.data[0], 0xE2);
        assert_eq!(
            u64::from_le_bytes(reg_ix.data[1..9].try_into().unwrap()),
            READER_KEY_ALG_MLKEM768
        );
        assert_eq!(&reg_ix.data[9..], &ek[..]);

        let (pda, _) = reader_key_pda(reader);
        assert_eq!(reg_ix.accounts.len(), 4);
        assert_eq!(reg_ix.accounts[0], AccountMeta::new(fee_payer.into(), true));
        assert_eq!(reg_ix.accounts[1], AccountMeta::new_readonly(reader.into(), true));
        assert_eq!(reg_ix.accounts[2], AccountMeta::new(pda.into(), false));
        assert_eq!(reg_ix.accounts[3], AccountMeta::new_readonly(system_program::ID, false));

        let close_ix = build_close_reader_key_ix(reader, rent_payer);
        assert_eq!(close_ix.program_id, tapedrive::ID);
        assert_eq!(close_ix.data, vec![0xE3]);
        assert_eq!(close_ix.data[0], TapeInstruction::CloseReaderKey as u8);
        assert_eq!(close_ix.accounts.len(), 3);
        assert_eq!(close_ix.accounts[0], AccountMeta::new_readonly(reader.into(), true));
        assert_eq!(close_ix.accounts[1], AccountMeta::new(pda.into(), false));
        assert_eq!(close_ix.accounts[2], AccountMeta::new(rent_payer.into(), false));
    }
}
