use tape_solana::*;
use tape_crypto::address::Address;
use tape_crypto::hash::Hash;

use crate::program::tapedrive::{self, event_pda, share_pda, system_pda};

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CreateShare {
    pub reader: Address,
    pub key_hash: Hash,
    pub expiry: i64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CloseShare {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RotateTapeKey {}

pub fn build_create_share_ix(
    fee_payer: Address,
    signer: Address,
    tape: Address,
    reader: Address,
    key_hash: Hash,
    expiry: i64,
) -> Instruction {
    let (share_address, _) = share_pda(tape, reader, key_hash);
    let (system_address, _) = system_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(signer.into(), true),
            AccountMeta::new_readonly(tape.into(), false),
            AccountMeta::new(share_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CreateShare {
            reader,
            key_hash,
            expiry,
        }
        .to_bytes(),
    }
}

pub fn build_close_share_ix(
    fee_payer: Address,
    signer: Address,
    tape: Address,
    share: Address,
    rent_payer: Address,
) -> Instruction {
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(signer.into(), true),
            AccountMeta::new_readonly(tape.into(), false),
            AccountMeta::new(share.into(), false),
            AccountMeta::new(rent_payer.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CloseShare {}.to_bytes(),
    }
}

pub fn build_rotate_tape_key_ix(
    fee_payer: Address,
    signer: Address,
    tape: Address,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(signer.into(), true),
            AccountMeta::new(tape.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: RotateTapeKey {}.to_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instruction::TapeInstruction;

    #[test]
    fn share_instruction_roundtrips() {
        let fee_payer = Address::new_unique();
        let signer = Address::new_unique();
        let tape = Address::new_unique();
        let reader = Address::new_unique();
        let key_hash = Hash([0x42; 32]);
        let expiry = 1_900_000_000;

        let create_ix = build_create_share_ix(fee_payer, signer, tape, reader, key_hash, expiry);
        assert_eq!(create_ix.data[0], TapeInstruction::CreateShare as u8);
        let decoded = CreateShare::try_from_bytes(&create_ix.data[1..]).expect("decode CreateShare");
        assert_eq!(decoded.reader, reader);
        assert_eq!(decoded.key_hash, key_hash);
        assert_eq!(decoded.expiry, expiry);

        let (share, _) = share_pda(tape, reader, key_hash);
        assert_eq!(create_ix.accounts[3].pubkey, Pubkey::from(share));

        let close_ix = build_close_share_ix(fee_payer, signer, tape, share, fee_payer);
        assert_eq!(close_ix.data[0], TapeInstruction::CloseShare as u8);
        CloseShare::try_from_bytes(&close_ix.data[1..]).expect("decode CloseShare");

        let rotate_ix = build_rotate_tape_key_ix(fee_payer, signer, tape);
        assert_eq!(rotate_ix.data[0], TapeInstruction::RotateTapeKey as u8);
        RotateTapeKey::try_from_bytes(&rotate_ix.data[1..]).expect("decode RotateTapeKey");
    }
}
