use std::time::Duration;

use serde::Deserialize;
use tape_core::types::StorageUnits;
use tape_peer::limits::PeerLimits;
use tape_recover::limits::SpoolLimits;

/// The spool manager's limits and waits, as node.yaml sets them. A field
/// left out keeps the value of `SpoolLimits::default()` or
/// `PeerLimits::default()`
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct RecoveryConfig {
    /// Most fetches running at once
    pub max_fetches: usize,
    /// Most bytes being fetched at once
    pub max_fetch_bytes: StorageUnits,
    /// Most of the running fetches that may be recoveries
    pub max_recoveries: usize,
    /// Most of our fetches one peer serves at once
    pub max_peer_fetches: usize,
    /// Most tracks one fetch asks for
    pub fetch_tracks: usize,
    /// Most bytes one fetch asks for
    pub fetch_bytes: StorageUnits,
    /// Seconds every fetch gets before it gives up
    pub fetch_timeout_secs: u64,
    /// Seconds a fetch gets on top for each MiB it asked for
    pub fetch_secs_per_mib: u64,
    /// Most missing tracks one turn looks at
    pub turn_tracks: usize,
    /// Tracks the scan adds each time the cursor goes round
    pub scan_page: usize,
    /// Most turns one wake takes
    pub turns_per_wake: usize,
    /// Seconds the loop sleeps at most between wakes
    pub wake_secs: u64,
    /// Seconds a peer rests after its first failure in a row
    pub peer_rest_secs: u64,
    /// Longest rest a peer gets for failing
    pub peer_rest_max_secs: u64,
    /// Seconds a peer rests after it sent wrong data
    pub wrong_data_rest_secs: u64,
    /// Seconds of failing in a row after which a peer is gone
    pub peer_gone_secs: u64,
    /// Seconds of failing repairs after which a track may go to recovery
    pub repair_failing_secs: u64,
    /// Seconds a track waits after its first failure of its own
    pub track_wait_secs: u64,
    /// Longest wait a track gets for failing on its own
    pub track_wait_max_secs: u64,
    /// Epochs a node keeps a spool's slices after it loses the spool
    pub keep_epochs: u64,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        let spool = SpoolLimits::default();
        let peer = PeerLimits::default();
        Self {
            max_fetches: spool.max_fetches,
            max_fetch_bytes: spool.max_fetch_bytes,
            max_recoveries: spool.max_recoveries,
            max_peer_fetches: peer.max_fetches,
            fetch_tracks: spool.fetch_tracks,
            fetch_bytes: spool.fetch_bytes,
            fetch_timeout_secs: spool.fetch_timeout.as_secs(),
            fetch_secs_per_mib: spool.fetch_time_per_mib.as_secs(),
            turn_tracks: spool.turn_tracks,
            scan_page: spool.scan_page,
            turns_per_wake: spool.turns_per_wake,
            wake_secs: spool.wake.as_secs(),
            peer_rest_secs: peer.rest.as_secs(),
            peer_rest_max_secs: peer.rest_max.as_secs(),
            wrong_data_rest_secs: peer.wrong_data_rest.as_secs(),
            peer_gone_secs: peer.gone_after.as_secs(),
            repair_failing_secs: spool.repair_failing.as_secs(),
            track_wait_secs: spool.track_wait.as_secs(),
            track_wait_max_secs: spool.track_wait_max.as_secs(),
            keep_epochs: spool.keep_epochs,
        }
    }
}

impl From<&RecoveryConfig> for SpoolLimits {
    fn from(config: &RecoveryConfig) -> Self {
        let secs = Duration::from_secs;
        Self {
            max_fetches: config.max_fetches,
            max_fetch_bytes: config.max_fetch_bytes,
            max_recoveries: config.max_recoveries,
            fetch_tracks: config.fetch_tracks,
            fetch_bytes: config.fetch_bytes,
            fetch_timeout: secs(config.fetch_timeout_secs),
            fetch_time_per_mib: secs(config.fetch_secs_per_mib),
            turn_tracks: config.turn_tracks,
            scan_page: config.scan_page,
            turns_per_wake: config.turns_per_wake,
            wake: secs(config.wake_secs),
            repair_failing: secs(config.repair_failing_secs),
            track_wait: secs(config.track_wait_secs),
            track_wait_max: secs(config.track_wait_max_secs),
            keep_epochs: config.keep_epochs,
        }
    }
}

impl From<&RecoveryConfig> for PeerLimits {
    fn from(config: &RecoveryConfig) -> Self {
        let secs = Duration::from_secs;
        Self {
            max_fetches: config.max_peer_fetches,
            rest: secs(config.peer_rest_secs),
            rest_max: secs(config.peer_rest_max_secs),
            wrong_data_rest: secs(config.wrong_data_rest_secs),
            gone_after: secs(config.peer_gone_secs),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // an empty section takes the preset's values, and each one can be set
    #[test]
    fn spool_limits() {
        let config: RecoveryConfig = serde_yaml::from_str("{}").expect("empty section");
        assert_eq!(config, RecoveryConfig::default());
        assert_eq!(SpoolLimits::from(&config), SpoolLimits::default());
        assert_eq!(PeerLimits::from(&config), PeerLimits::default());
        assert_eq!(config.max_fetch_bytes, StorageUnits::mb(128));
        assert_eq!(config.repair_failing_secs, 300);

        let yaml = "max_fetches: 4\nfetch_bytes: 2048\nkeep_epochs: 6";
        let config: RecoveryConfig = serde_yaml::from_str(yaml).expect("section");
        assert_eq!(config.max_fetches, 4);
        assert_eq!(config.fetch_bytes, StorageUnits::from_bytes(2048));
        assert_eq!(config.keep_epochs, 6);
        assert_eq!(config.scan_page, SpoolLimits::default().scan_page);
    }
}
