use tape_solana::*;
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::Address;

use crate::program::{
    metaplex, tapedrive, ARCHIVE_ADDRESS, ARCHIVE_ATA, EVENT_ADDRESS, METADATA_ADDRESS,
    MINT_ADDRESS, SUBSIDY_ADDRESS, SUBSIDY_ATA, SYSTEM_ADDRESS, TREASURY_ADDRESS,
};
use crate::errors::TapeError;
use crate::program::tapedrive::{
    epoch_pda, fee_vault_pda, group_pda, snapshot_tape_pda, vote_pda,
};
use crate::state::{Archive, Epoch, FeeVault, Group, System, Tape, Treasury, Vote};

pub trait AccountInfoLoader {
    fn is_system(&self) -> Result<&Self, ProgramError>;
    fn is_epoch(&self, epoch: EpochNumber) -> Result<&Self, ProgramError>;
    fn is_group(&self, epoch: EpochNumber, group: GroupIndex) -> Result<&Self, ProgramError>;
    fn is_vote(&self, proposal: Address, group: GroupIndex) -> Result<&Self, ProgramError>;
    fn is_fee_vault(&self, vault_index: u8) -> Result<&Self, ProgramError>;
    fn is_snapshot_tape(&self, epoch: EpochNumber) -> Result<&Self, ProgramError>;
    fn is_archive(&self) -> Result<&Self, ProgramError>;
    fn is_archive_ata(&self) -> Result<&Self, ProgramError>;
    fn is_subsidy(&self) -> Result<&Self, ProgramError>;
    fn is_subsidy_ata(&self) -> Result<&Self, ProgramError>;
    fn is_mint(&self) -> Result<&Self, ProgramError>;
    fn is_metadata(&self) -> Result<&Self, ProgramError>;
    fn is_treasury(&self) -> Result<&Self, ProgramError>;
    fn is_event(&self) -> Result<&Self, ProgramError>;
}

impl AccountInfoLoader for AccountInfo<'_> {
    fn is_system(&self) -> Result<&Self, ProgramError> {
        let system_address: Pubkey = SYSTEM_ADDRESS.into();

        self.has_address(&system_address)?
            .is_type::<System>(&tapedrive::ID)
    }

    fn is_epoch(&self, epoch: EpochNumber) -> Result<&Self, ProgramError> {
        let (epoch_address, _) = epoch_pda(epoch);
        let epoch_address: Pubkey = epoch_address.into();

        self.has_address(&epoch_address)?
            .is_type::<Epoch>(&tapedrive::ID)
    }

    fn is_group(&self, epoch: EpochNumber, group: GroupIndex) -> Result<&Self, ProgramError> {
        let (group_address, _) = group_pda(epoch, group);
        let group_address: Pubkey = group_address.into();

        self.has_address(&group_address)?
            .is_type::<Group>(&tapedrive::ID)
    }

    fn is_vote(&self, proposal: Address, group: GroupIndex) -> Result<&Self, ProgramError> {
        let (vote_address, _) = vote_pda(proposal, group);
        let vote_address: Pubkey = vote_address.into();

        self.has_address(&vote_address)?
            .is_type::<Vote>(&tapedrive::ID)
    }

    fn is_fee_vault(&self, vault_index: u8) -> Result<&Self, ProgramError> {
        let (vault_address, _) = fee_vault_pda(vault_index);
        let vault_address: Pubkey = vault_address.into();

        self.has_address(&vault_address)?
            .is_type::<FeeVault>(&tapedrive::ID)
    }

    fn is_snapshot_tape(&self, epoch: EpochNumber) -> Result<&Self, ProgramError> {
        let (snapshot_tape_address, _) = snapshot_tape_pda(epoch);
        let snapshot_tape_address: Pubkey = snapshot_tape_address.into();

        let tape = self
            .has_address(&snapshot_tape_address)?
            .is_type::<Tape>(&tapedrive::ID)?
            .as_account::<Tape>(&tapedrive::ID)?;

        if !tape.is_snapshot_tape(epoch) {
            return Err(TapeError::UnexpectedState.into());
        }

        Ok(self)
    }

    fn is_archive(&self) -> Result<&Self, ProgramError> {
        let archive_address: Pubkey = ARCHIVE_ADDRESS.into();

        self.has_address(&archive_address)?
            .is_type::<Archive>(&tapedrive::ID)
    }

    fn is_archive_ata(&self) -> Result<&Self, ProgramError> {
        let archive_ata: Pubkey = ARCHIVE_ATA.into();

        self.has_address(&archive_ata)?
            .has_owner(&spl_token::ID)
    }

    fn is_subsidy(&self) -> Result<&Self, ProgramError> {
        let subsidy_address: Pubkey = SUBSIDY_ADDRESS.into();

        self.has_address(&subsidy_address)
    }

    fn is_subsidy_ata(&self) -> Result<&Self, ProgramError> {
        let subsidy_ata: Pubkey = SUBSIDY_ATA.into();

        self.has_address(&subsidy_ata)?
            .has_owner(&spl_token::ID)
    }

    fn is_mint(&self) -> Result<&Self, ProgramError> {
        let mint_address: Pubkey = MINT_ADDRESS.into();

        self.has_address(&mint_address)?
            .has_owner(&spl_token::ID)
    }

    fn is_metadata(&self) -> Result<&Self, ProgramError> {
        let metadata_address: Pubkey = METADATA_ADDRESS.into();

        self.has_address(&metadata_address)?
            .has_owner(&metaplex::ID)
    }

    fn is_treasury(&self) -> Result<&Self, ProgramError> {
        let treasury_address: Pubkey = TREASURY_ADDRESS.into();

        self.has_address(&treasury_address)?
            .is_type::<Treasury>(&tapedrive::ID)
    }

    fn is_event(&self) -> Result<&Self, ProgramError> {
        let event_address: Pubkey = EVENT_ADDRESS.into();

        self.has_address(&event_address)
    }
}

pub trait AccountInfoHelper {
    fn not_empty(&self) -> Result<&Self, ProgramError>;
}

impl AccountInfoHelper for AccountInfo<'_> {
    fn not_empty(&self) -> Result<&Self, ProgramError> {
        if self.data_is_empty() {
            return Err(ProgramError::UninitializedAccount);
        }
        Ok(self)
    }
}

pub trait FromAccountSlice {
    fn from_slice<T>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        len: usize,
    ) -> Result<&T, ProgramError>
    where
        T: Discriminator + Pod;

    /// Account infos are shared, so mutable data is handed out from a shared
    /// reference on purpose; programs run single threaded.
    #[allow(clippy::mut_from_ref)]
    fn from_slice_mut<T>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        len: usize,
    ) -> Result<&mut T, ProgramError>
    where
        T: Discriminator + Pod;

    fn from_slice_array<B>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        capacity: usize,
    ) -> Result<&[B], ProgramError>
    where
        B: Pod;

    /// Account infos are shared, so mutable data is handed out from a shared
    /// reference on purpose; programs run single threaded.
    #[allow(clippy::mut_from_ref)]
    fn from_slice_array_mut<B>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        capacity: usize,
    ) -> Result<&mut [B], ProgramError>
    where
        B: Pod;
}

impl FromAccountSlice for AccountInfo<'_> {
    #[track_caller]
    fn from_slice<T>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        len: usize,
    ) -> Result<&T, ProgramError>
    where
        T: Discriminator + Pod,
    {
        unsafe {
            // Validate account owner.
            self.has_owner(program_id)?;

            // Get account data
            let data = self.try_borrow_data()?;

            // Validate discriminator
            if data.first() != Some(&T::discriminator()) {
                return Err(ProgramError::InvalidAccountData);
            }

            // Skip discriminator
            let offset = offset + 8;

            let slice = core::slice::from_raw_parts(
                data.as_ptr().add(offset), len);

            // Try into desired type
            bytemuck::try_from_bytes::<T>(slice).or(Err(
                ProgramError::InvalidAccountData
            ))
        }
    }

    #[track_caller]
    #[allow(clippy::mut_from_ref)]
    fn from_slice_mut<T>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        len: usize,
    ) -> Result<&mut T, ProgramError>
    where
        T: Discriminator + Pod,
    {
        unsafe {
            // Validate account owner.
            self.has_owner(program_id)?;

            // Get account data
            let mut data = self.try_borrow_mut_data()?;

            // Validate discriminator
            if data.first() != Some(&T::discriminator()) {
                return Err(ProgramError::InvalidAccountData);
            }

            // Skip discriminator
            let offset = offset + 8;

            let slice = core::slice::from_raw_parts_mut(
                data.as_mut_ptr().add(offset), len);

            // Try into desired type
            bytemuck::try_from_bytes_mut::<T>(slice).or(Err(
                ProgramError::InvalidAccountData
            ))
        }
    }

    #[track_caller]
    fn from_slice_array<B>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        capacity: usize,
    ) -> Result<&[B], ProgramError>
    where
        B: Pod,
    {
        unsafe {
            self.has_owner(program_id)?;

            // Skip discriminator
            let offset = offset + 8;

            let data = self.try_borrow_data()?;
            let bytes = capacity.checked_mul(core::mem::size_of::<B>())
                .ok_or(ProgramError::InvalidAccountData)?;
            if data.len() < offset + bytes {
                return Err(ProgramError::AccountDataTooSmall);
            }

            Ok(core::slice::from_raw_parts(
                data.as_ptr().add(offset) as *const B,
                capacity,
            ))
        }
    }

    #[track_caller]
    #[allow(clippy::mut_from_ref)]
    fn from_slice_array_mut<B>(
        &self,
        program_id: &Pubkey,
        offset: usize,
        capacity: usize,
    ) -> Result<&mut [B], ProgramError>
    where
        B: Pod,
    {
        unsafe {
            self.has_owner(program_id)?;

            // Skip discriminator
            let offset = offset + 8;

            let mut data = self.try_borrow_mut_data()?;
            let bytes = capacity.checked_mul(core::mem::size_of::<B>())
                .ok_or(ProgramError::InvalidAccountData)?;
            if data.len() < offset + bytes {
                return Err(ProgramError::AccountDataTooSmall);
            }

            Ok(core::slice::from_raw_parts_mut(
                data.as_mut_ptr().add(offset) as *mut B,
                capacity,
            ))
        }
    }
}
