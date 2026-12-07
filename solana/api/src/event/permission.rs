use bytemuck::{Pod, Zeroable};
use tape_core::types::TapeNumber;
use tape_crypto::address::Address;
use tape_crypto::Hash;

use super::EventType;

/// Emitted when an on-chain permission grant is created or its expiry is updated.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct PermissionCreated {
    /// Tape account address
    pub tape: Address,

    /// Tape's monotonic `Tape.id`
    pub tape_number: TapeNumber,

    /// Tape's `Tape.rewind_count`
    pub tape_rewind_count: u64,

    /// Reader identity
    pub reader: Address,

    /// Hash of the shared file or folder scope
    pub key_hash: Hash,

    /// Operator who created/updated the permission
    pub signer: Address,

    /// Account that paid rent for the Permission PDA
    pub rent_payer: Address,

    /// Unix timestamp (seconds) when this grant expires
    pub expiry: i64,
}

tape_solana::event!(EventType, PermissionCreated);

/// Emitted when an on-chain permission grant is closed.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct PermissionClosed {
    /// Tape account address
    pub tape: Address,

    /// Reader identity
    pub reader: Address,

    /// Hash of the shared file or folder scope
    pub key_hash: Hash,
}

tape_solana::event!(EventType, PermissionClosed);
