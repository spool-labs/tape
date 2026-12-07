use bytemuck::{Pod, Zeroable};
use tape_core::system::NodePreferences;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::{EpochNumber, NodeId, SpoolIndex};
use tape_crypto::address::Address;

use super::EventType;

/// Emitted when a storage node registers.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeRegistered {
    /// Node account address
    pub node: Address,

    /// Assigned unique node ID
    pub id: NodeId,

    /// Node operator pubkey
    pub authority: Address,

    /// Registration epoch
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeRegistered);

/// Emitted when a join puts a node in the next epoch's joined set.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeJoinedCommittee {
    /// Node account address
    pub node: Address,

    /// Stake in TAPE flux units
    pub stake: Coin<TAPE>,

    /// The node's hot voting and block-proposal authority at the join
    pub vote_authority: Address,

    /// The node's preferences at the join, which the settings tally reads
    pub preferences: NodePreferences,

    /// When node becomes active
    pub activation_epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeJoinedCommittee);

/// Emitted when a committee quorum evicts a node from an epoch's committee.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct NodeEvicted {
    /// Node account address being evicted
    pub node: Address,

    /// Epoch the node is evicted from (and suspended through)
    pub target_epoch: EpochNumber,
}

tape_solana::event!(EventType, NodeEvicted);

/// Emitted when a standby vote lands for a live spool in the voting epoch
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StandbyVoted {
    /// Standby node address
    pub standby: Address,

    /// Live spool the standby stands by for
    pub spool: SpoolIndex,

    /// Epoch the vote landed in
    pub epoch: EpochNumber,
}

tape_solana::event!(EventType, StandbyVoted);

/// Emitted when a node operator claims commission.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct CommissionClaimed {
    /// Node account address
    pub node: Address,

    /// Node operator
    pub authority: Address,

    /// TAPE flux units claimed
    pub amount: Coin<TAPE>,
}

tape_solana::event!(EventType, CommissionClaimed);
