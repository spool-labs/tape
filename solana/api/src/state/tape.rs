use tape_solana::*;
use tape_core::prelude::*;
use tape_core::tape::{
    blacklist_tape_number, history_tape_number, snapshot_tape_number, TapeFlags,
};
use tape_core::track::archive::TrackArchive;
use tape_core::track::types::{CompressedTrack, CompressedTrackProof, TrackState};
use tape_crypto::address::Address;

use crate::errors::TapeError;
use crate::program::tapedrive::SYSTEM_ADDRESS;
use super::AccountType;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct Tape {
    /// The unique identifier for this tape.
    pub id: TapeNumber,

    /// Tape behavior flags.
    pub flags: u64,

    /// The authority that owns this tape.
    pub authority: Address,

    /// Optional delegate allowed to operate on tracks for this tape.
    pub delegate: Address,

    /// The amount of storage reserved.
    pub capacity: StorageUnits,

    /// The amount of storage used, summed over tracks that are not invalidated.
    pub used: StorageUnits,

    /// The epoch when this cassette is active.
    pub active_epoch: EpochNumber,

    /// The epoch when this cassette expires.
    pub expiry_epoch: EpochNumber,

    /// Number of times this tape has been rewound.
    pub rewind_count: u64,

    /// Current encryption index for object encryption keys.
    pub encryption_index: u64,

    /// A merkle tree of compressed tracks that store the tape data
    pub tracks: TrackArchive,
}

impl Tape {
    pub fn snapshot(epoch: EpochNumber) -> Self {
        Self {
            id: snapshot_tape_number(epoch),
            flags: TapeFlags::SYSTEM,
            authority: SYSTEM_ADDRESS,
            capacity: StorageUnits(u64::MAX),
            active_epoch: epoch,
            expiry_epoch: EpochNumber(u64::MAX),
            ..Self::zeroed()
        }
    }

    pub fn history(node: NodeId, active_epoch: EpochNumber) -> Self {
        Self {
            id: history_tape_number(node),
            flags: TapeFlags::SYSTEM,
            authority: SYSTEM_ADDRESS,
            capacity: StorageUnits(u64::MAX),
            active_epoch,
            expiry_epoch: EpochNumber(u64::MAX),
            ..Self::zeroed()
        }
    }

    pub fn blacklist(node: NodeId, active_epoch: EpochNumber) -> Self {
        Self {
            id: blacklist_tape_number(node),
            flags: TapeFlags::SYSTEM,
            authority: SYSTEM_ADDRESS,
            capacity: StorageUnits(u64::MAX),
            active_epoch,
            expiry_epoch: EpochNumber(u64::MAX),
            ..Self::zeroed()
        }
    }

    pub fn is_snapshot_tape(&self, epoch: EpochNumber) -> bool {
        self.id == snapshot_tape_number(epoch)
            && self.is_system()
            && self.authority == SYSTEM_ADDRESS
            && self.capacity == StorageUnits(u64::MAX)
            && self.active_epoch == epoch
            && self.expiry_epoch == EpochNumber(u64::MAX)
    }

    pub fn is_history_tape(&self, node: NodeId) -> bool {
        self.id == history_tape_number(node)
            && self.is_system()
            && self.authority == SYSTEM_ADDRESS
            && self.capacity == StorageUnits(u64::MAX)
            && self.expiry_epoch == EpochNumber(u64::MAX)
    }

    pub fn is_blacklist_tape(&self, node: NodeId) -> bool {
        self.id == blacklist_tape_number(node)
            && self.is_system()
            && self.authority == SYSTEM_ADDRESS
            && self.capacity == StorageUnits(u64::MAX)
            && self.expiry_epoch == EpochNumber(u64::MAX)
    }

    #[inline(always)]
    pub fn is_system(&self) -> bool {
        TapeFlags::is_system(self.flags)
    }

    #[inline(always)]
    pub fn is_operator(&self, signer: Address) -> bool {
        signer == self.authority
            || (self.delegate != Address::default() && signer == self.delegate)
    }

    pub fn write_track(&mut self, track: &CompressedTrack) -> ProgramResult {
        let new_used = self
            .used
            .checked_add(track.size)
            .ok_or(ProgramError::ArithmeticOverflow)?;

        if new_used > self.capacity {
            return Err(TapeError::NoSpace.into());
        }

        self.tracks
            .append(track)
            .map_err(|_| ProgramError::InvalidInstructionData)?;

        self.used = new_used;
        Ok(())
    }

    pub fn delete_track(&mut self, proof: &CompressedTrackProof) -> ProgramResult {
        self.tracks
            .remove(proof)
            .map_err(|_| ProgramError::InvalidInstructionData)?;

        // Invalidation already returned this track's capacity.
        if !proof.state.is_invalidated() {
            self.used = self
                .used
                .checked_sub(proof.state.size)
                .ok_or(ProgramError::ArithmeticOverflow)?;
        }

        Ok(())
    }

    /// Remove every track, increment rewind_count, and reset encryption_index to 0.
    /// The reservation stays as it is.
    pub fn rewind(&mut self) -> ProgramResult {
        let next_rewind_count = self
            .rewind_count
            .checked_add(1)
            .ok_or(ProgramError::ArithmeticOverflow)?;
        self.tracks.clear();
        self.used = StorageUnits::zero();
        self.rewind_count = next_rewind_count;
        self.encryption_index = 0;
        Ok(())
    }

    /// Increment the tape's encryption index, capped at `u16::MAX` to fit `ObjectHeader`.
    pub fn advance_encryption_index(&mut self) -> ProgramResult {
        if self.encryption_index >= u16::MAX as u64 {
            return Err(TapeError::EncryptionIndexOverflow.into());
        }
        self.encryption_index += 1;
        Ok(())
    }

    #[inline(always)]
    pub fn is_immutable(&self) -> bool {
        TapeFlags::is_immutable(self.flags)
    }

    /// Expired means the current epoch is at or past the expiry.
    #[inline(always)]
    pub fn is_expired(&self, current: EpochNumber) -> bool {
        current >= self.expiry_epoch
    }

    pub fn invalidate_track(&mut self, proof: &CompressedTrackProof) -> ProgramResult {
        let mut updated_track = proof.state;
        updated_track.state = TrackState::Invalidated as u8;

        self.update_track(proof, &updated_track)?;

        self.used = self
            .used
            .checked_sub(proof.state.size)
            .ok_or(ProgramError::ArithmeticOverflow)?;

        Ok(())
    }

    pub fn update_track(
        &mut self,
        proof: &CompressedTrackProof,
        updated_track: &CompressedTrack,
    ) -> ProgramResult {
        self.tracks
            .update(proof, updated_track)
            .map_err(|_| ProgramError::InvalidInstructionData)?;
        Ok(())
    }
}

tape_solana::state!(AccountType, Tape);

#[cfg(test)]
mod tests {
    use super::*;

    // an account shorter than a tape unpacks as an error, not a panic
    #[test]
    fn short_account() {
        assert!(Tape::unpack_with_discriminator(&[0u8; 14]).is_err());
    }

    #[test]
    fn rewind_and_advance_encryption_index() {
        let mut tape = Tape::zeroed();
        assert_eq!(tape.rewind_count, 0);
        assert_eq!(tape.encryption_index, 0);

        tape.advance_encryption_index().unwrap();
        tape.advance_encryption_index().unwrap();
        assert_eq!(tape.encryption_index, 2);

        tape.rewind().unwrap();
        assert_eq!(tape.rewind_count, 1);
        assert_eq!(tape.encryption_index, 0);

        tape.encryption_index = u16::MAX as u64;
        assert_eq!(
            tape.advance_encryption_index(),
            Err(TapeError::EncryptionIndexOverflow.into())
        );
    }
}
