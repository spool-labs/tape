//! `DynamicState` trait — Pod accounts with dynamic size tail region.
//!
//! Each impl points `tail()` at the [`Tail`] metadata that sizes the
//! trailing slice. The default methods below are the canonical loaders;
//! per-struct wrapper functions are not needed.

use core::mem::size_of;
use tape_solana::*;
use tape_core::types::Tail;
use crate::loaders::FromAccountSlice;

pub trait DynamicState: Pod + Discriminator {
    type Entry: Pod;

    fn tail(&self) -> &Tail<Self::Entry>;
    fn tail_mut(&mut self) -> &mut Tail<Self::Entry>;

    fn size_for_capacity(capacity: u64) -> usize
    where Self: Sized
    {
        let header_size = 8 + size_of::<Self>();
        header_size.saturating_add((capacity as usize)
            .saturating_mul(size_of::<Self::Entry>()))
    }

    fn pack_with(&self, entries: &[Self::Entry]) -> Vec<u8>
    where Self: Sized,
    {
        let header_size = Self::size_for_capacity(0);
        let mut out = vec![0u8; header_size + self.tail().trailing_size()];
        out[0] = Self::discriminator();
        out[8..header_size].copy_from_slice(bytemuck::bytes_of(self));
        let body = bytemuck::cast_slice(entries);
        out[header_size..header_size + body.len()].copy_from_slice(body);
        out
    }

    fn read_bytes(data: &[u8]) -> Result<(&Self, &[Self::Entry]), ProgramError>
    where Self: Sized,
    {
        let header_size = Self::size_for_capacity(0);
        if data.len() < header_size || data[0] != Self::discriminator() {
            return Err(ProgramError::InvalidAccountData);
        }
        let header: &Self = bytemuck::try_from_bytes(&data[8..header_size])
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let cap = usize::try_from(header.tail().capacity)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let count = usize::try_from(header.tail().count)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        if count > cap {
            return Err(ProgramError::InvalidAccountData);
        }
        let cap_bytes = cap
            .checked_mul(size_of::<Self::Entry>())
            .ok_or(ProgramError::InvalidAccountData)?;
        let total = header_size
            .checked_add(cap_bytes)
            .ok_or(ProgramError::InvalidAccountData)?;
        if data.len() < total {
            return Err(ProgramError::InvalidAccountData);
        }
        let body: &[Self::Entry] = bytemuck::try_cast_slice(&data[header_size..total])
            .map_err(|_| ProgramError::InvalidAccountData)?;
        Ok((header, &body[..count]))
    }

    fn read_full<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<(&'a Self, &'a [Self::Entry]), ProgramError>
    where Self: Sized,
    {
        let header: &Self = info.from_slice(program_id, 0, size_of::<Self>())?;
        let cap = usize::try_from(header.tail().capacity)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let body: &[Self::Entry] = info.from_slice_array(program_id, size_of::<Self>(), cap)?;

        Ok((header, body))
    }

    fn read<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<(&'a Self, &'a [Self::Entry]), ProgramError>
    where Self: Sized,
    {
        let (header, body) = Self::read_full(info, program_id)?;
        let count = usize::try_from(header.tail().count)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let body = body
            .get(..count)
            .ok_or(ProgramError::InvalidAccountData)?;

        Ok((header, body))
    }

    fn read_full_mut<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<(&'a mut Self, &'a mut [Self::Entry]), ProgramError>
    where Self: Sized,
    {
        let header: &mut Self = info.from_slice_mut(program_id, 0, size_of::<Self>())?;
        let cap = usize::try_from(header.tail().capacity)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let body: &mut [Self::Entry] = info.from_slice_array_mut(program_id, size_of::<Self>(), cap)?;

        Ok((header, body))
    }

    fn read_mut<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<(&'a mut Self, &'a mut [Self::Entry]), ProgramError>
    where Self: Sized,
    {
        let (header, body) = Self::read_full_mut(info, program_id)?;
        let count = usize::try_from(header.tail().count)
            .map_err(|_| ProgramError::InvalidAccountData)?;
        let body = body
            .get_mut(..count)
            .ok_or(ProgramError::InvalidAccountData)?;

        Ok((header, body))
    }

    fn header<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<&'a Self, ProgramError>
    where Self: Sized,
    {
        info.from_slice(program_id, 0, size_of::<Self>())
    }

    fn header_mut<'a>(
        info: &'a AccountInfo<'_>,
        program_id: &Pubkey,
    ) -> Result<&'a mut Self, ProgramError>
    where Self: Sized,
    {
        info.from_slice_mut(program_id, 0, size_of::<Self>())
    }
}
