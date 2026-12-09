use tape_solana::*;
use tape_crypto::address::Address;

use crate::instruction::TapeInstruction;
use crate::program::tapedrive::{self, reader_pda};

/// Build a `RegisterReader` instruction without materializing a large struct on the stack.
///
/// Wire layout: `[disc: 1B] || [alg: 8B LE] || [key_bytes]`.
///
/// Accounts:
/// 0. `[signer, writable]` `fee_payer` — pays rent when creating a new PDA.
/// 1. `[signer]` `reader` — owns the `Reader` PDA.
/// 2. `[writable]` `reader_pda` — `[b"reader", reader, alg_le]`.
/// 3. `[]` `system_program`
pub fn build_register_reader_ix(
    fee_payer: Address,
    reader: Address,
    alg: u64,
    key: &[u8],
) -> Instruction {
    let (reader_address, _) = reader_pda(reader, alg);

    let mut data = Vec::with_capacity(1 + 8 + key.len());
    data.push(TapeInstruction::RegisterReader as u8);
    data.extend_from_slice(&alg.to_le_bytes());
    data.extend_from_slice(key);

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(reader.into(), true),
            AccountMeta::new(reader_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
        ],
        data,
    }
}

/// Build a `CloseReader` instruction to close a reader's `Reader` PDA for `alg`
/// and refund rent to `fee_payer`.
///
/// Wire layout: `[disc: 1B] || [alg: 8B LE]`.
///
/// Accounts:
/// 0. `[signer, writable]` `fee_payer` — pays tx fee and receives refunded rent.
/// 1. `[signer]` `reader` — owns the `Reader` PDA.
/// 2. `[writable]` `reader_pda` — `[b"reader", reader, alg_le]`.
pub fn build_close_reader_ix(
    fee_payer: Address,
    reader: Address,
    alg: u64,
) -> Instruction {
    let (reader_address, _) = reader_pda(reader, alg);

    let mut data = Vec::with_capacity(1 + 8);
    data.push(TapeInstruction::CloseReader as u8);
    data.extend_from_slice(&alg.to_le_bytes());

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(reader.into(), true),
            AccountMeta::new(reader_address.into(), false),
        ],
        data,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{MLKEM768_EK_BYTES, READER_ALG_MLKEM768};

    #[test]
    fn reader_instructions_wire_layout() {
        let fee_payer = Address::new_unique();
        let reader = Address::new_unique();
        let ek = [0x5Au8; MLKEM768_EK_BYTES];

        let reg_ix = build_register_reader_ix(fee_payer, reader, READER_ALG_MLKEM768, &ek);
        assert_eq!(reg_ix.program_id, tapedrive::ID);
        assert_eq!(reg_ix.data.len(), 1 + 8 + MLKEM768_EK_BYTES);
        assert_eq!(reg_ix.data[0], TapeInstruction::RegisterReader as u8);
        assert_eq!(reg_ix.data[0], 0xE2);
        assert_eq!(
            u64::from_le_bytes(reg_ix.data[1..9].try_into().unwrap()),
            READER_ALG_MLKEM768
        );
        assert_eq!(&reg_ix.data[9..], &ek[..]);

        let (pda, _) = reader_pda(reader, READER_ALG_MLKEM768);
        assert_eq!(reg_ix.accounts.len(), 4);
        assert_eq!(reg_ix.accounts[0], AccountMeta::new(fee_payer.into(), true));
        assert_eq!(reg_ix.accounts[1], AccountMeta::new_readonly(reader.into(), true));
        assert_eq!(reg_ix.accounts[2], AccountMeta::new(pda.into(), false));
        assert_eq!(reg_ix.accounts[3], AccountMeta::new_readonly(system_program::ID, false));

        let close_ix = build_close_reader_ix(fee_payer, reader, READER_ALG_MLKEM768);
        assert_eq!(close_ix.program_id, tapedrive::ID);
        assert_eq!(close_ix.data.len(), 9);
        assert_eq!(close_ix.data[0], TapeInstruction::CloseReader as u8);
        assert_eq!(
            u64::from_le_bytes(close_ix.data[1..9].try_into().unwrap()),
            READER_ALG_MLKEM768
        );
        assert_eq!(close_ix.accounts.len(), 3);
        assert_eq!(close_ix.accounts[0], AccountMeta::new(fee_payer.into(), true));
        assert_eq!(close_ix.accounts[1], AccountMeta::new_readonly(reader.into(), true));
        assert_eq!(close_ix.accounts[2], AccountMeta::new(pda.into(), false));
    }
}
