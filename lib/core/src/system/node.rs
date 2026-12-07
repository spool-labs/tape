use bytemuck::{Pod, Zeroable};
use num_enum::{IntoPrimitive, TryFromPrimitive};
use serde::{Deserialize, Serialize};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_crypto::Address;

use crate::types::*;

#[repr(u64)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoPrimitive, TryFromPrimitive)]
pub enum NodeKind {
    /// Holds spools and can join a committee.
    Storage = 0,

    /// Serves reads to the public and never joins a committee.
    Gateway,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
pub struct NodeMetadata {
    /// The name of this node storage node.
    pub name: [u8; 32],

    /// The advertised network address of the node.
    pub network_address: NetworkAddress,

    /// The TLS public key of this node.
    pub network_tls: NetworkTlsPubkey,

    /// The hot vote authority signing key of this node.
    pub vote_authority: Address,
}

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Zeroable, Pod, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct NodePreferences {
    /// The preferred capacity of new committees.
    pub committee_size: u64,

    /// The preferred number of spool groups per epoch.
    pub spool_groups: u64,

    /// The preferred storage payment burn rate in basis points.
    pub burn_fee_bps: BasisPoints,

    /// The preferred subsidy decay rate in basis points per epoch.
    pub subsidy_decay_bps: BasisPoints,

    /// The preferred total archive size.
    pub network_capacity: StorageUnits,

    /// The preferred price per storage unit.
    pub storage_price: Coin<TAPE>,

    /// Minimum staked Node balance required for read access.
    pub access_threshold: Coin<TAPE>,

    /// The preferred epoch duration in seconds.
    /// Reference targets: ~20s simnet, ~100s localnet, ~3_600s devnet, ~604_800s mainnet.
    pub epoch_duration: EpochDuration,

    /// The largest spool this node wants to hold; zero means no preference.
    /// Operators compare the voted value with the real spool sizes to see
    /// when the group count should go up. No instruction reads it.
    pub spool_size: StorageUnits,

    /// The longest reservation this node accepts, in epochs from the current one.
    pub max_reservation_epochs: u64,

    /// The preferred number of slots between challenge rounds, at least one.
    /// A value longer than the epoch gives the epoch no rounds.
    pub challenge_cadence: u64,

    /// The preferred target number of coded tracks per group in a certification block.
    pub block_size: u64,

    /// The preferred upload window in slots before a block freezes.
    pub upload_window: u64,

    /// The preferred SOL fee per coded non-system track paid into `FeeVault`.
    pub block_fee: Coin<SOL>,
}

impl NodePreferences {
    /// True when every setting is at or above its floor and at or below its ceiling.
    pub fn is_within(&self, bounds: &PreferenceBounds) -> bool {
        let floor = &bounds.floor;
        let ceiling = &bounds.ceiling;

        is_between(self.committee_size, floor.committee_size, ceiling.committee_size)
            && is_between(self.spool_groups, floor.spool_groups, ceiling.spool_groups)
            && is_between(self.burn_fee_bps, floor.burn_fee_bps, ceiling.burn_fee_bps)
            && is_between(
                self.subsidy_decay_bps,
                floor.subsidy_decay_bps,
                ceiling.subsidy_decay_bps,
            )
            && is_between(self.network_capacity, floor.network_capacity, ceiling.network_capacity)
            && is_between(self.storage_price, floor.storage_price, ceiling.storage_price)
            && is_between(self.access_threshold, floor.access_threshold, ceiling.access_threshold)
            && is_between(self.epoch_duration, floor.epoch_duration, ceiling.epoch_duration)
            && is_between(self.spool_size, floor.spool_size, ceiling.spool_size)
            && is_between(
                self.max_reservation_epochs,
                floor.max_reservation_epochs,
                ceiling.max_reservation_epochs,
            )
            && is_between(
                self.challenge_cadence,
                floor.challenge_cadence,
                ceiling.challenge_cadence,
            )
            && is_between(self.block_size, floor.block_size, ceiling.block_size)
            && is_between(self.upload_window, floor.upload_window, ceiling.upload_window)
            && is_between(self.block_fee, floor.block_fee, ceiling.block_fee)
    }
}

/// Every setting has a lowest and a highest value.
///
/// The settings tally raises its result to the floor. The program refuses a
/// settings result with any value outside the two.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PreferenceBounds {
    /// The lowest value of each setting.
    pub floor: NodePreferences,

    /// The highest value of each setting.
    pub ceiling: NodePreferences,
}

fn is_between<Value: PartialOrd>(value: Value, floor: Value, ceiling: Value) -> bool {
    value >= floor && value <= ceiling
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::block::{MAX_BLOCK_FEE, MAX_BLOCK_SIZE, MAX_UPLOAD_WINDOW};

    const HIGHEST: NodePreferences = NodePreferences {
        committee_size: u64::MAX,
        spool_groups: 1_024,
        burn_fee_bps: BasisPoints(BasisPoints::MAX),
        subsidy_decay_bps: BasisPoints(500),
        network_capacity: StorageUnits(u64::MAX),
        storage_price: TAPE(u64::MAX),
        access_threshold: TAPE(u64::MAX),
        epoch_duration: EpochDuration(1_209_600),
        spool_size: StorageUnits(u64::MAX),
        max_reservation_epochs: u64::MAX,
        challenge_cadence: u64::MAX,
        block_size: MAX_BLOCK_SIZE,
        upload_window: MAX_UPLOAD_WINDOW,
        block_fee: MAX_BLOCK_FEE,
    };

    const LOWEST: NodePreferences = NodePreferences {
        committee_size: 20,
        spool_groups: 1,
        burn_fee_bps: BasisPoints(0),
        subsidy_decay_bps: BasisPoints(0),
        network_capacity: StorageUnits(StorageUnits::GB),
        storage_price: TAPE(1),
        access_threshold: TAPE(0),
        epoch_duration: EpochDuration(3_600),
        spool_size: StorageUnits(0),
        max_reservation_epochs: 1,
        challenge_cadence: 1,
        block_size: 1,
        upload_window: 1,
        block_fee: SOL(0),
    };

    const BOUNDS: PreferenceBounds = PreferenceBounds { floor: LOWEST, ceiling: HIGHEST };

    // the floor and the ceiling are themselves inside the bounds
    #[test]
    fn bounds_inclusive() {
        assert!(LOWEST.is_within(&BOUNDS));
        assert!(HIGHEST.is_within(&BOUNDS));
    }

    // one setting under its floor puts the result outside
    #[test]
    fn under_floor() {
        let results = [
            NodePreferences { committee_size: 19, ..LOWEST },
            NodePreferences { spool_groups: 0, ..LOWEST },
            NodePreferences { network_capacity: StorageUnits(StorageUnits::GB - 1), ..LOWEST },
            NodePreferences { storage_price: TAPE(0), ..LOWEST },
            NodePreferences { epoch_duration: EpochDuration(3_599), ..LOWEST },
            NodePreferences { max_reservation_epochs: 0, ..LOWEST },
            NodePreferences { challenge_cadence: 0, ..LOWEST },
            NodePreferences { block_size: 0, ..LOWEST },
            NodePreferences { upload_window: 0, ..LOWEST },
        ];

        for result in results {
            assert!(!result.is_within(&BOUNDS));
        }
    }

    // one setting over its ceiling puts the result outside
    #[test]
    fn over_ceiling() {
        let results = [
            NodePreferences { spool_groups: 1_025, ..HIGHEST },
            NodePreferences { burn_fee_bps: BasisPoints(BasisPoints::MAX + 1), ..HIGHEST },
            NodePreferences { subsidy_decay_bps: BasisPoints(501), ..HIGHEST },
            NodePreferences { epoch_duration: EpochDuration(1_209_601), ..HIGHEST },
            NodePreferences { block_size: MAX_BLOCK_SIZE + 1, ..HIGHEST },
            NodePreferences { upload_window: MAX_UPLOAD_WINDOW + 1, ..HIGHEST },
            NodePreferences { block_fee: SOL(MAX_BLOCK_FEE.0 + 1), ..HIGHEST },
        ];

        for result in results {
            assert!(!result.is_within(&BOUNDS));
        }
    }

    // a zeroed result sits under the floors
    #[test]
    fn zeroed_refused() {
        assert!(!NodePreferences::zeroed().is_within(&BOUNDS));
    }
}
