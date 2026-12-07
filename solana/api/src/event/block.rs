use bytemuck::{Pod, Zeroable};
use tape_core::spooler::GroupIndex;
use tape_core::types::{BlockNumber, EpochNumber};
use tape_crypto::address::Address;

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
    pub block_number: BlockNumber,

    /// Group-local spool index of the submitting member.
    pub spool_index: u64,

    /// Node account address of the submitting member.
    pub node: Address,

    /// Number of group tracks covered by the bitmap.
    pub bit_count: u64,
}

tape_solana::event!(EventType, BlockProposed);
