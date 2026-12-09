use tape_solana::*;
use tape_crypto::address::Address;
use tape_core::prelude::*;
use crate::utils::ata;
use crate::program::tapedrive;
use crate::program::tapedrive::*;
use crate::program::token::mint_pda;

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ReserveTape {
    pub storage_units: StorageUnits,
    pub expiry_epoch: EpochNumber,
    pub flags: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ExtendTapeCapacity {
    pub units: StorageUnits,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct ExtendTapeExpiry {
    pub new_expiry_epoch: EpochNumber,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct SetTapeDelegate {
    pub delegate: Address,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RevokeTapeDelegate {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CloseTape {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RewindTape {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RenewTape {
    pub storage_units: StorageUnits,
    pub expiry_epoch: EpochNumber,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct RotateTapeKey {
    /// Compare-and-swap guard: must equal the tape's current `encryption_index`.
    pub expected_encryption_index: u64,
}

pub fn build_reserve_tape_ix(
    fee_payer: Address,
    authority: Address,
    storage_units: StorageUnits,
    expiry_epoch: EpochNumber,
    flags: u64,
) -> Instruction {

    let authority_ata = ata(&authority);
    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (archive_ata, _) = archive_ata();
    let (mint_address, _) = mint_pda();

    let (tape_address, _) = tape_pda(authority);
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(authority_ata.into(), false),

            AccountMeta::new(tape_address.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(archive_address.into(), false),
            AccountMeta::new(archive_ata.into(), false),
            AccountMeta::new(mint_address.into(), false),

            AccountMeta::new_readonly(spl_token::ID, false),
            AccountMeta::new_readonly(system_program::ID, false),
            AccountMeta::new_readonly(sysvar::rent::ID, false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: ReserveTape {
            storage_units,
            expiry_epoch,
            flags,
        }.to_bytes(),
    }
}

pub fn build_extend_tape_capacity_ix(
    fee_payer: Address,
    payer: Address,
    tape: Address,
    units: StorageUnits,
) -> Instruction {
    Instruction {
        program_id: tapedrive::ID,
        accounts: extend_tape_accounts(fee_payer, payer, tape),
        data: ExtendTapeCapacity { units }.to_bytes(),
    }
}

pub fn build_extend_tape_expiry_ix(
    fee_payer: Address,
    payer: Address,
    tape: Address,
    new_expiry_epoch: EpochNumber,
) -> Instruction {
    Instruction {
        program_id: tapedrive::ID,
        accounts: extend_tape_accounts(fee_payer, payer, tape),
        data: ExtendTapeExpiry { new_expiry_epoch }.to_bytes(),
    }
}

fn extend_tape_accounts(
    fee_payer: Address,
    payer: Address,
    tape: Address,
) -> Vec<AccountMeta> {
    let payer_ata = ata(&payer);
    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (archive_ata, _) = archive_ata();
    let (mint_address, _) = mint_pda();
    let (event_address, _) = event_pda();

    vec![
        AccountMeta::new(fee_payer.into(), true),
        AccountMeta::new_readonly(payer.into(), true),
        AccountMeta::new(payer_ata.into(), false),

        AccountMeta::new(tape.into(), false),
        AccountMeta::new_readonly(system_address.into(), false),
        AccountMeta::new(archive_address.into(), false),
        AccountMeta::new(archive_ata.into(), false),
        AccountMeta::new(mint_address.into(), false),

        AccountMeta::new_readonly(spl_token::ID, false),

        AccountMeta::new_readonly(event_address.into(), false),
        AccountMeta::new_readonly(tapedrive::ID, false),
    ]
}

pub fn build_set_tape_delegate_ix(
    fee_payer: Address,
    authority: Address,
    tape: Address,
    delegate: Address,
) -> Instruction {
    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(tape.into(), false),
        ],
        data: SetTapeDelegate { delegate }.to_bytes(),
    }
}

pub fn build_revoke_tape_delegate_ix(
    fee_payer: Address,
    authority: Address,
    tape: Address,
) -> Instruction {
    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(tape.into(), false),
        ],
        data: RevokeTapeDelegate {}.to_bytes(),
    }
}

pub fn build_close_tape_ix(
    fee_payer: Address,
    authority: Address,
    tape: Address,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(tape.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: CloseTape {}.to_bytes(),
    }
}

pub fn build_rewind_tape_ix(
    fee_payer: Address,
    authority: Address,
    tape: Address,
) -> Instruction {
    let (system_address, _) = system_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(tape.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: RewindTape {}.to_bytes(),
    }
}

pub fn build_renew_tape_ix(
    fee_payer: Address,
    authority: Address,
    tape: Address,
    storage_units: StorageUnits,
    expiry_epoch: EpochNumber,
) -> Instruction {
    let authority_ata = ata(&authority);
    let (system_address, _) = system_pda();
    let (archive_address, _) = archive_pda();
    let (archive_ata, _) = archive_ata();
    let (mint_address, _) = mint_pda();
    let (event_address, _) = event_pda();

    Instruction {
        program_id: tapedrive::ID,
        accounts: vec![
            AccountMeta::new(fee_payer.into(), true),
            AccountMeta::new_readonly(authority.into(), true),
            AccountMeta::new(authority_ata.into(), false),

            AccountMeta::new(tape.into(), false),
            AccountMeta::new_readonly(system_address.into(), false),
            AccountMeta::new(archive_address.into(), false),
            AccountMeta::new(archive_ata.into(), false),
            AccountMeta::new(mint_address.into(), false),

            AccountMeta::new_readonly(spl_token::ID, false),

            AccountMeta::new_readonly(event_address.into(), false),
            AccountMeta::new_readonly(tapedrive::ID, false),
        ],
        data: RenewTape {
            storage_units,
            expiry_epoch,
        }.to_bytes(),
    }
}

pub fn build_rotate_tape_key_ix(
    fee_payer: Address,
    signer: Address,
    tape: Address,
    expected_encryption_index: u64,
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
        data: RotateTapeKey {
            expected_encryption_index,
        }
        .to_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::instruction::TapeInstruction;

    #[test]
    fn rotate_tape_key_instruction_roundtrips() {
        let fee_payer = Address::new_unique();
        let signer = Address::new_unique();
        let tape = Address::new_unique();

        let rotate_ix = build_rotate_tape_key_ix(fee_payer, signer, tape, 7);
        assert_eq!(rotate_ix.data[0], TapeInstruction::RotateTapeKey as u8);
        let decoded =
            RotateTapeKey::try_from_bytes(&rotate_ix.data[1..]).expect("decode RotateTapeKey");
        assert_eq!(decoded.expected_encryption_index, 7);
    }
}
