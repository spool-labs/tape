use std::time::Duration;

/// The rules a peer_scores table follows
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PeerLimits {
    /// Most of our fetches running against one peer
    pub max_fetches: usize,
    /// A peer's rest after its first failure in a row, doubled per failure
    pub rest: Duration,
    /// Longest rest a peer gets for failing
    pub rest_max: Duration,
    /// A peer's rest after it sent wrong data
    pub wrong_data_rest: Duration,
    /// Failing this long in a row makes a peer gone
    pub gone_after: Duration,
}

impl PeerLimits {
    /// A peer's rest after `failures` failures in a row
    pub fn get_rest(&self, failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(u32::BITS - 1);
        self.rest.saturating_mul(1 << doublings).min(self.rest_max)
    }
}

impl Default for PeerLimits {
    /// The limits every table starts from
    fn default() -> Self {
        Self {
            max_fetches: 32,
            rest: Duration::from_secs(2),
            rest_max: Duration::from_secs(60),
            wrong_data_rest: Duration::from_secs(300),
            gone_after: Duration::from_secs(120),
        }
    }
}
