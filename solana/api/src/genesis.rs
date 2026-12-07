use tape_core::block::{
    DEFAULT_BLOCK_FEE, DEFAULT_BLOCK_SIZE, DEFAULT_CLOSE_GRACE_SLOTS, DEFAULT_UPLOAD_WINDOW,
    LOCALNET_CLOSE_GRACE_SLOTS, SIMNET_CLOSE_GRACE_SLOTS,
};
use tape_core::encoding::{ErasureCode, TAPENET_PROFILE};
use tape_core::system::NodePreferences;
use tape_core::thresholds::{validate_profile, ThresholdError, TrustModel};
use tape_core::types::{BasisPoints, EpochDuration, StorageUnits};
use tape_core::types::coin::{Coin, SOL, TAPE};

use crate::program::token::ONE_TAPE;
use crate::program::tapedrive::{
    DEFAULT_BURN_FEE_BPS, DEFAULT_STORAGE_CAPACITY, DEFAULT_STORAGE_PRICE,
    DEFAULT_SUBSIDY_DECAY_BPS,
};

/// Genesis params for bringing up a fresh network.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GenesisConfig {
    pub profile: ErasureCode,
    pub trust_model: TrustModel,
    pub committee_size: u64,
    pub spool_groups: u64,
    pub min_epoch_duration: EpochDuration,
    pub max_epoch_duration: EpochDuration,
    pub epoch_duration: EpochDuration,
    pub storage_capacity: StorageUnits,
    pub storage_price: Coin<TAPE>,
    pub burn_fee_bps: BasisPoints,
    pub subsidy_decay_bps: BasisPoints,
    pub subsidy_amount: Coin<TAPE>,
    pub max_reservation_epochs: u64,
    pub challenge_cadence: u64,
    pub block_size: u64,
    pub upload_window: u64,
    pub block_fee: Coin<SOL>,
    pub close_grace_slots: u64,
}

impl GenesisConfig {
    /// Production profile: 1-week epochs.
    #[inline(always)]
    pub const fn mainnet() -> Self {
        MAINNET
    }

    /// Deployed fleet on Solana devnet: 1-hour epochs.
    #[inline(always)]
    pub const fn devnet() -> Self {
        DEVNET
    }

    /// Local-validator e2e harness: 100-second epochs.
    #[inline(always)]
    pub const fn localnet() -> Self {
        LOCALNET
    }

    /// In-memory simnet harness: 20-second epochs.
    #[inline(always)]
    pub const fn simnet() -> Self {
        SIMNET
    }

    /// A private cluster: the operator's profile and trust model, devnet's
    /// values for everything else.
    pub fn try_custom(profile: ErasureCode, trust_model: TrustModel) -> Result<Self, ThresholdError> {
        let profile = validate_profile(trust_model, profile.into())?;

        Ok(Self {
            profile,
            trust_model,
            committee_size: profile.n() as u64,
            ..DEVNET
        })
    }
}

const MAINNET: GenesisConfig = GenesisConfig {
    profile: TAPENET_PROFILE,
    trust_model: TrustModel::Permissionless,
    committee_size: TAPENET_PROFILE.n() as u64,
    spool_groups: 1,
    min_epoch_duration: EpochDuration(86_400),     // 1 day
    max_epoch_duration: EpochDuration(1_209_600),  // 2 weeks
    epoch_duration: EpochDuration(604_800),        // 1 week
    storage_capacity: DEFAULT_STORAGE_CAPACITY,
    storage_price: DEFAULT_STORAGE_PRICE,
    burn_fee_bps: DEFAULT_BURN_FEE_BPS,
    subsidy_decay_bps: DEFAULT_SUBSIDY_DECAY_BPS,
    subsidy_amount: TAPE(0),
    max_reservation_epochs: 520,                   // 10 years
    challenge_cadence: 5,                          // 5 slots
    block_size: DEFAULT_BLOCK_SIZE,
    upload_window: DEFAULT_UPLOAD_WINDOW,
    block_fee: DEFAULT_BLOCK_FEE,
    close_grace_slots: DEFAULT_CLOSE_GRACE_SLOTS,
};

const DEVNET: GenesisConfig = GenesisConfig {
    epoch_duration: EpochDuration(3_600),          // 1 hour
    max_reservation_epochs: 87_600,                // 10 years
    upload_window: DEFAULT_UPLOAD_WINDOW,
    close_grace_slots: DEFAULT_CLOSE_GRACE_SLOTS,
    ..LOCALNET
};

const LOCALNET: GenesisConfig = GenesisConfig {
    min_epoch_duration: EpochDuration(60),         // 60 seconds
    max_epoch_duration: EpochDuration(1_209_600),  // 2 weeks
    epoch_duration: EpochDuration(100),            // 100 seconds
    spool_groups: 4,
    subsidy_amount: TAPE(50_000 * ONE_TAPE),       // 50000 TAPE
    max_reservation_epochs: 3_153_600,             // 10 years
    upload_window: 60,
    close_grace_slots: LOCALNET_CLOSE_GRACE_SLOTS,
    ..MAINNET
};

const SIMNET: GenesisConfig = GenesisConfig {
    min_epoch_duration: EpochDuration(10),         // 10 seconds
    max_epoch_duration: EpochDuration(200),        // 200 seconds
    epoch_duration: EpochDuration(20),             // 20 seconds
    max_reservation_epochs: 15_768_000,            // 10 years
    upload_window: 8,
    close_grace_slots: SIMNET_CLOSE_GRACE_SLOTS,
    ..MAINNET
};

impl From<&GenesisConfig> for NodePreferences {
    fn from(config: &GenesisConfig) -> Self {
        NodePreferences {
            network_capacity: config.storage_capacity,
            storage_price: config.storage_price,
            committee_size: config.committee_size,
            spool_groups: config.spool_groups,
            burn_fee_bps: config.burn_fee_bps,
            subsidy_decay_bps: config.subsidy_decay_bps,
            epoch_duration: config.epoch_duration,
            access_threshold: TAPE(0),
            spool_size: StorageUnits::zero(),
            max_reservation_epochs: config.max_reservation_epochs,
            challenge_cadence: config.challenge_cadence,
            block_size: config.block_size,
            upload_window: config.upload_window,
            block_fee: config.block_fee,
        }
    }
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;

    use super::*;
    use crate::state::System;
    use tape_core::encoding::{RSParams, RepParams};
    use tape_core::thresholds::Thresholds;

    const PRESETS: [GenesisConfig; 4] = [MAINNET, DEVNET, LOCALNET, SIMNET];
    const TEN_YEARS: u64 = 10 * 365 * 86_400;

    // every preset's longest reservation is ten years of its own epochs
    #[test]
    fn ten_year_reservations() {
        for preset in PRESETS {
            let seconds = preset.max_reservation_epochs * preset.epoch_duration.0;

            assert!(seconds <= TEN_YEARS);
            assert!(TEN_YEARS - seconds < 2 * preset.epoch_duration.0);
        }
    }

    // every tapenet preset is a permissionless network on tapenet's profile
    #[test]
    fn tapenet_presets() {
        for preset in PRESETS {
            assert_eq!(preset.profile, TAPENET_PROFILE);
            assert_eq!(preset.trust_model, TrustModel::Permissionless);
            assert_eq!(preset.committee_size, 20);
            assert_eq!(
                validate_profile(preset.trust_model, preset.profile.into()),
                Ok(preset.profile),
            );
        }
    }

    // every tapenet preset has tapenet's thresholds
    #[test]
    fn tapenet_thresholds() {
        for preset in PRESETS {
            let thresholds = Thresholds::try_new(
                preset.trust_model,
                u64::from(preset.profile.n()),
                u64::from(preset.profile.k()),
            )
            .expect("tapenet");

            assert_eq!((thresholds.certify, thresholds.snapshot, thresholds.synced), (14, 7, 7));
        }
    }

    // a node that registers with a preset's own values is inside its bounds
    #[test]
    fn presets_within_bounds() {
        for preset in PRESETS {
            let system = System {
                profile: preset.profile.into(),
                trust_model: preset.trust_model.into(),
                min_epoch_duration: preset.min_epoch_duration,
                max_epoch_duration: preset.max_epoch_duration,
                ..System::zeroed()
            };
            let bounds = system.get_preference_bounds().expect("bounds");

            assert!(NodePreferences::from(&preset).is_within(&bounds));
        }
    }

    // a custom cluster takes devnet's values and sizes its committee to n
    #[test]
    fn custom_values() {
        let profile = ErasureCode::ReedSolomon(RSParams::new(3, 1));

        let custom = GenesisConfig::try_custom(profile, TrustModel::Trusted).expect("3 of 4");

        assert_eq!(
            custom,
            GenesisConfig {
                profile,
                trust_model: TrustModel::Trusted,
                committee_size: 4,
                ..DEVNET
            },
        );
    }

    // a custom cluster refuses a profile its code or trust model refuses
    #[test]
    fn custom_refused() {
        let no_parity = ErasureCode::ReedSolomon(RSParams::new(4, 0));
        let three_of_four = ErasureCode::ReedSolomon(RSParams::new(3, 1));
        let too_wide = ErasureCode::Replication(RepParams::new(21));

        assert!(GenesisConfig::try_custom(no_parity, TrustModel::Trusted).is_err());
        assert!(GenesisConfig::try_custom(too_wide, TrustModel::Trusted).is_err());
        assert!(GenesisConfig::try_custom(three_of_four, TrustModel::Permissionless).is_err());
    }
}
