use bytemuck::{Pod, Zeroable};
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::address::Address;

use super::EventType;

/// Emitted when storage capacity is reserved.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeReserved {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier.
    pub id: TapeNumber,

    /// Tape behavior flags.
    pub flags: u64,

    /// Owner who reserved
    pub authority: Address,

    /// Reserved capacity in bytes
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately.
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards.
    pub scheduled: Coin<TAPE>,
}

tape_solana::event!(EventType, TapeReserved);

/// Emitted when a tape's capacity or expiry is extended.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeExtended {
    /// Tape account address
    pub tape: Address,

    /// Token source owner who paid
    pub payer: Address,

    /// Reserved capacity after the extend
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch after the extend
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards
    pub scheduled: Coin<TAPE>,
}

tape_solana::event!(EventType, TapeExtended);

/// Emitted when a tape account is closed. Every track on it is gone.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeClosed {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier, which is never given out again
    pub id: TapeNumber,

    /// Epoch of the close
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, TapeClosed);

/// Emitted when a tape is rewound: its tracks are removed and its reservation stays.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeRewound {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier
    pub id: TapeNumber,

    /// Epoch of the rewind
    pub epoch: EpochNumber,

    /// The next track written gets this number, and every track numbered below it is gone
    pub tree_start: TrackNumber,

    /// The tape's rewind count after the rewind
    pub rewind_count: u64,
}

tape_solana::event!(EventType, TapeRewound);

/// Emitted when an expired tape is reserved again under its tape number.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeRenewed {
    /// Tape account address
    pub tape: Address,

    /// Unique tape identifier
    pub id: TapeNumber,

    /// Reserved capacity in bytes
    pub capacity: StorageUnits,

    /// First active epoch
    pub active_epoch: EpochNumber,

    /// Expiration epoch
    pub expiry_epoch: EpochNumber,

    /// TAPE flux units paid
    pub cost: Coin<TAPE>,

    /// TAPE flux units burned immediately
    pub burned: Coin<TAPE>,

    /// TAPE flux units scheduled into epoch rewards
    pub scheduled: Coin<TAPE>,

    /// The next track written gets this number, and every track numbered below it is gone
    pub tree_start: TrackNumber,

    /// The tape's rewind count after the renew
    pub rewind_count: u64,
}

tape_solana::event!(EventType, TapeRenewed);

/// Emitted when a tape's encryption index is incremented.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TapeKeyRotated {
    /// Tape account address
    pub tape: Address,

    /// New encryption index after rotation
    pub encryption_index: u64,
}

tape_solana::event!(EventType, TapeKeyRotated);
