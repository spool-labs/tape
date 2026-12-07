use bytemuck::{Pod, Zeroable};
use tape_core::spooler::GroupIndex;
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;
use tape_crypto::Hash;

use super::EventType;

/// Emitted when a group member submits a certification bitmap for a frozen block.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct BlockProposed {
    /// Epoch the block belongs to.
    pub epoch: EpochNumber,

    /// Spool group within `epoch`.
    pub group: GroupIndex,

    /// Global monotonically increasing block number.
    pub block_number: u64,

    /// Group-local spool index of the submitting member.
    pub spool_index: u64,

    /// Node account address of the submitting member.
    pub node: Address,

    /// `sha256(bitmap)` committing to the raw bitmap bytes in the instruction.
    pub bitmap_hash: Hash,

    /// Number of group tracks covered by the bitmap.
    pub bit_count: u32,

    /// Explicit alignment padding (always zero).
    pub _padding: [u8; 4],
}

tape_solana::event!(EventType, BlockProposed);
