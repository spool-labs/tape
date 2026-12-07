use bytemuck::{Pod, Zeroable};
use tape_core::staking::RateSpan;
use tape_core::types::coin::{Coin, TAPE};
use tape_core::types::EpochNumber;
use tape_crypto::address::Address;

use super::EventType;

/// Emitted when a pool applies its previous-epoch reward claim via `AdvancePool`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct PoolAdvanced {
    /// Node account address (the pool being advanced)
    pub node: Address,

    /// Previous epoch absorbed by this advance
    pub epoch: EpochNumber,

    /// Closed rate span written to the node history tape.
    pub span: RateSpan,

    /// Pool stake after this advance applied scheduled changes and rewards.
    pub stake: Coin<TAPE>,
}

tape_solana::event!(EventType, PoolAdvanced);

/// Emitted when a user stakes TAPE.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeDeposited {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Target pool
    pub pool: Address,

    /// TAPE flux units
    pub amount: Coin<TAPE>,

    /// When stake activates
    pub activation_epoch: EpochNumber,
}

tape_solana::event!(EventType, StakeDeposited);

/// Emitted when unstake is initiated (starts cooldown).
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeUnlockRequested {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Pool
    pub pool: Address,

    /// Amount being unlocked
    pub amount: Coin<TAPE>,

    /// When withdrawal available
    pub withdraw_epoch: EpochNumber,
}

tape_solana::event!(EventType, StakeUnlockRequested);

/// Emitted when stake is fully withdrawn.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
pub struct StakeWithdrawn {
    /// Stake account address
    pub stake: Address,

    /// Staker
    pub authority: Address,

    /// Pool
    pub pool: Address,

    /// Principal returned
    pub principal: Coin<TAPE>,

    /// Rewards earned
    pub rewards: Coin<TAPE>,
}

tape_solana::event!(EventType, StakeWithdrawn);
