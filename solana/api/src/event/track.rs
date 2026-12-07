use bytemuck::{Pod, Zeroable};
use tape_core::spooler::VirtualGroup;
use tape_core::types::{EpochNumber, StorageUnits, TapeNumber, TrackNumber};
use tape_crypto::address::Address;
use tape_crypto::Hash;

use super::EventType;

/// Emitted when a track is deleted from its tape.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackDeleted {
    /// Track account address
    pub track: Address,

    /// Parent tape address
    pub tape: Address,

    /// The deleted leaf's `key_hash`, for reference
    pub key_hash: Hash,

    /// Storage being freed
    pub size: StorageUnits,
}

tape_solana::event!(EventType, TrackDeleted);

/// Emitted when a track is soft-deleted (marked invalid, account preserved).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackInvalidated {
    /// Track account address
    pub track: Address,

    /// Invalidation epoch
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, TrackInvalidated);

/// Emitted when a new track write is committed into the tape tree.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct TrackWritten {
    /// The epoch when the track was written
    pub epoch: EpochNumber,

    /// Parent tape address
    pub tape: Address,

    /// The tape's number, which is part of the track's address
    pub tape_number: TapeNumber,

    /// Track account address
    pub track: Address,

    /// Track index within the tape
    pub track_number: TrackNumber,

    /// The virtual group this track was stamped with
    pub group: VirtualGroup,

    /// The track's flags: the ones the write asked for plus the tape's
    pub flags: u64,

    /// The compressed track hash that was added to the tape's merkle tree
    pub track_hash: Hash,
}

tape_solana::event!(EventType, TrackWritten);
