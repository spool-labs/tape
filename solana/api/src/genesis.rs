use tape_core::block::{
    default_close_grace_slots, min_close_grace_slots, DEFAULT_CLOSE_GRACE_SLOTS,
    DEFAULT_LEADER_WINDOW_SLOTS, LOCALNET_CLOSE_GRACE_SLOTS, LOCALNET_LEADER_WINDOW_SLOTS,
    MAX_LEADER_WINDOW_SLOTS, SIMNET_CLOSE_GRACE_SLOTS, SIMNET_LEADER_WINDOW_SLOTS,
};
use tape_core::encoding::{ErasureCode, TAPENET_PROFILE};
use tape_core::system::NodePreferences;
use tape_core::thresholds::{validate_profile, ThresholdError, TrustModel};
use tape_core::types::{BasisPoints, EpochDuration, StorageUnits};
use tape_core::types::coin::{Coin, TAPE};

use crate::program::token::ONE_TAPE;
use crate::program::tapedrive::{
    DEFAULT_BURN_FEE_BPS, DEFAULT_STORAGE_CAPACITY, DEFAULT_STORAGE_PRICE,
    DEFAULT_SUBSIDY_DECAY_BPS,
};

/// Validation errors for block timing parameters in [`GenesisConfig`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GenesisConfigError {
    #[error("leader_window_slots ({slots}) must be within 1..={max}")]
    InvalidLeaderWindow { slots: u64, max: u64 },
    #[error(
        "close_grace_slots ({close_grace_slots}) is below minimum {min_close_grace_slots} \
         for leader_window_slots ({leader_window_slots})"
    )]
    CloseGraceTooShort {
        close_grace_slots: u64,
        min_close_grace_slots: u64,
        leader_window_slots: u64,
    },
}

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
    pub leader_window_slots: u64,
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

    /// Override `leader_window_slots` and scale `close_grace_slots` to match.
    #[inline]
    pub const fn with_leader_window_slots(mut self, leader_window_slots: u64) -> Self {
        self.leader_window_slots = leader_window_slots;
        self.close_grace_slots = default_close_grace_slots(leader_window_slots);
        self
    }

    /// Apply optional leader window and close-out grace overrides, scaling
    /// `close_grace_slots` when only `leader_window_slots` is set, then validate.
    pub fn apply_block_timing_overrides(
        &mut self,
        leader_window_slots: Option<u64>,
        close_grace_slots: Option<u64>,
    ) -> Result<(), GenesisConfigError> {
        if let Some(window) = leader_window_slots {
            self.leader_window_slots = window;
            if close_grace_slots.is_none() {
                self.close_grace_slots = default_close_grace_slots(window);
            }
        }
        if let Some(grace) = close_grace_slots {
            self.close_grace_slots = grace;
        }
        self.validate_block_timing()
    }

    /// Check that `leader_window_slots` and `close_grace_slots` are valid together.
    pub fn validate_block_timing(&self) -> Result<(), GenesisConfigError> {
        if self.leader_window_slots == 0 || self.leader_window_slots > MAX_LEADER_WINDOW_SLOTS {
            return Err(GenesisConfigError::InvalidLeaderWindow {
                slots: self.leader_window_slots,
                max: MAX_LEADER_WINDOW_SLOTS,
            });
        }
        let min = min_close_grace_slots(self.leader_window_slots);
        if self.close_grace_slots < min {
            return Err(GenesisConfigError::CloseGraceTooShort {
                close_grace_slots: self.close_grace_slots,
                min_close_grace_slots: min,
                leader_window_slots: self.leader_window_slots,
            });
        }
        Ok(())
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
    leader_window_slots: DEFAULT_LEADER_WINDOW_SLOTS,
    close_grace_slots: DEFAULT_CLOSE_GRACE_SLOTS,
};

const DEVNET: GenesisConfig = GenesisConfig {
    epoch_duration: EpochDuration(3_600),          // 1 hour
    max_reservation_epochs: 87_600,                // 10 years
    leader_window_slots: DEFAULT_LEADER_WINDOW_SLOTS,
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
    leader_window_slots: LOCALNET_LEADER_WINDOW_SLOTS,
    close_grace_slots: LOCALNET_CLOSE_GRACE_SLOTS,
    ..MAINNET
};

const SIMNET: GenesisConfig = GenesisConfig {
    min_epoch_duration: EpochDuration(10),         // 10 seconds
    max_epoch_duration: EpochDuration(200),        // 200 seconds
    epoch_duration: EpochDuration(20),             // 20 seconds
    max_reservation_epochs: 15_768_000,            // 10 years
    leader_window_slots: SIMNET_LEADER_WINDOW_SLOTS,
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
            leader_window_slots: config.leader_window_slots,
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

    // every preset passes block timing validation and scales close_grace_slots with leader_window_slots
    #[test]
    fn block_timing_scaling_and_validation() {
        for preset in PRESETS {
            assert_eq!(preset.validate_block_timing(), Ok(()));
        }

        let default_window = GenesisConfig::devnet().with_leader_window_slots(10);
        assert_eq!(default_window.leader_window_slots, 10);
        assert_eq!(default_window.close_grace_slots, 140);

        let scaled = GenesisConfig::devnet().with_leader_window_slots(50);
        assert_eq!(scaled.leader_window_slots, 50);
        assert_eq!(scaled.close_grace_slots, 700);
        assert_eq!(scaled.validate_block_timing(), Ok(()));

        // Explicit leader window without grace override scales close_grace_slots.
        let mut auto_scaled = GenesisConfig::devnet();
        auto_scaled
            .apply_block_timing_overrides(Some(50), None)
            .expect("auto-scaled grace");
        assert_eq!(auto_scaled.leader_window_slots, 50);
        assert_eq!(auto_scaled.close_grace_slots, 700);

        // Explicit grace at the exact minimum is allowed; below is rejected.
        let mut min_ok = GenesisConfig::devnet();
        min_ok
            .apply_block_timing_overrides(Some(50), Some(350))
            .expect("exact minimum grace");
        assert_eq!(min_ok.close_grace_slots, 350);

        let mut too_short = GenesisConfig::devnet();
        assert_eq!(
            too_short.apply_block_timing_overrides(Some(50), Some(140)),
            Err(GenesisConfigError::CloseGraceTooShort {
                close_grace_slots: 140,
                min_close_grace_slots: 350,
                leader_window_slots: 50,
            }),
        );

        let mut grace_only_short = GenesisConfig::devnet();
        assert_eq!(
            grace_only_short.apply_block_timing_overrides(None, Some(69)),
            Err(GenesisConfigError::CloseGraceTooShort {
                close_grace_slots: 69,
                min_close_grace_slots: 70,
                leader_window_slots: 10,
            }),
        );

        let mut zero_window = GenesisConfig::devnet();
        assert_eq!(
            zero_window.apply_block_timing_overrides(Some(0), None),
            Err(GenesisConfigError::InvalidLeaderWindow {
                slots: 0,
                max: MAX_LEADER_WINDOW_SLOTS,
            }),
        );

        let mut over_max_window = GenesisConfig::devnet();
        assert_eq!(
            over_max_window.apply_block_timing_overrides(Some(MAX_LEADER_WINDOW_SLOTS + 1), None),
            Err(GenesisConfigError::InvalidLeaderWindow {
                slots: MAX_LEADER_WINDOW_SLOTS + 1,
                max: MAX_LEADER_WINDOW_SLOTS,
            }),
        );
    }
}
