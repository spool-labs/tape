use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use tape_core::types::{BasisPoints, StorageUnits, WallTime};
use tape_crypto::address::Address;

use crate::limits::PeerLimits;

/// Share of a peer's old speed a new measurement keeps
const SPEED_KEPT: BasisPoints = BasisPoints(8_000);

/// Share of a peer's speed a new measurement brings
const SPEED_NEW: BasisPoints = BasisPoints(2_000);

/// Milliseconds in a second, for a rate in bytes per second
const MILLIS_PER_SECOND: u64 = 1_000;

/// What one caller knows about each peer it calls
#[derive(Debug, Default)]
pub struct PeerScores {
    limits: PeerLimits,
    scores: HashMap<Address, PeerScore>,
}

/// Anything a caller can call, by the peer behind it
pub trait Candidate: Copy {
    /// The peer this candidate calls
    fn get_peer(&self) -> Address;
}

/// A peer as the caller sees it right now
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerStatus {
    /// Not resting, and serving fewer of our fetches than it may.
    Free { speed: Option<u64> },
    /// Serving as many of our fetches as it may
    Busy,
    /// Resting after a failure
    Resting,
    /// Failing long enough to count as gone; a probe may go once rested
    Gone { can_probe: bool },
}

/// How a peer did in one fetch
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerOutcome {
    /// It answered, with these bytes in this time
    Worked { bytes: StorageUnits, elapsed: Duration },
    /// It couldn't be reached
    Down,
    /// It ran past the fetch's time limit
    TooSlow,
    /// It refused, and may have asked for a longer wait than its rest
    Refused { wait: Option<Duration> },
    /// It sent bytes that failed their check
    WrongData,
}

impl PeerScores {
    /// An empty table that follows `limits`
    pub fn new(limits: PeerLimits) -> Self {
        Self {
            limits,
            scores: HashMap::new(),
        }
    }

    /// The limits the table follows
    pub fn get_limits(&self) -> PeerLimits {
        self.limits
    }

    /// A peer's status now; a peer we know nothing of is free
    pub fn get_peer_status(&self, peer: Address, now: WallTime) -> PeerStatus {
        match self.scores.get(&peer) {
            Some(score) => score.get_status(now, &self.limits),
            None => PeerStatus::Free { speed: None },
        }
    }

    /// The candidates worth calling now, best first: free ones only, unseen
    /// ones first so they get a try, then the fastest measured, then peers
    /// that answered empty. Candidates of equal rank keep the order given.
    pub fn rank_peers<C: Candidate>(&self, candidates: &[C], now: WallTime) -> Vec<C> {
        let mut free = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let status = self.get_peer_status(candidate.get_peer(), now);
            if status.is_free() {
                free.push(*candidate);
            }
        }
        let get_rank = |candidate: &C| {
            let status = self.get_peer_status(candidate.get_peer(), now);
            Reverse(status.get_speed_rank())
        };
        free.sort_by_key(get_rank);
        free
    }

    /// One of our fetches to the peer started
    pub fn start_fetch(&mut self, peer: Address) {
        let score = self.scores.entry(peer).or_insert_with(PeerScore::new);
        score.fetches_running += 1;
    }

    /// One of our fetches to the peer ended
    pub fn finish_fetch(&mut self, peer: Address) {
        if let Some(score) = self.scores.get_mut(&peer) {
            score.fetches_running = score.fetches_running.saturating_sub(1);
        }
    }

    /// Update the peer's score with how it did in a fetch
    pub fn record_peer_outcome(
        &mut self,
        peer: Address,
        outcome: PeerOutcome,
        now: WallTime,
    ) {
        let limits = self.limits;
        let score = self.scores.entry(peer).or_insert_with(PeerScore::new);
        match outcome {
            PeerOutcome::Worked { bytes, elapsed } => {
                score.record_worked(bytes, elapsed, now);
            }
            PeerOutcome::Down | PeerOutcome::TooSlow => {
                score.record_failed(None, now, &limits);
            }
            PeerOutcome::Refused { wait } => {
                score.record_failed(wait, now, &limits);
            }
            PeerOutcome::WrongData => score.record_wrong_data(now, &limits),
        }
    }

    /// Forget every peer outside `kept`
    pub fn forget_peers_except(&mut self, kept: &HashSet<Address>) {
        let is_kept = |peer: &Address, _: &mut PeerScore| kept.contains(peer);
        self.scores.retain(is_kept);
    }
}

impl Candidate for Address {
    fn get_peer(&self) -> Address {
        *self
    }
}

impl PeerStatus {
    /// Whether a fetch may go to the peer now
    pub fn is_free(self) -> bool {
        matches!(self, Self::Free { .. })
    }

    /// Whether the peer rests now
    pub fn is_resting(self) -> bool {
        matches!(self, Self::Resting | Self::Gone { can_probe: false })
    }

    /// Whether the peer has been failing long enough to count as gone
    pub fn is_gone(self) -> bool {
        matches!(self, Self::Gone { .. })
    }

    /// Whether a probe may go to the gone peer now
    pub fn can_probe(self) -> bool {
        matches!(self, Self::Gone { can_probe: true })
    }

    /// The speed a free peer ranks by: unseen counts as fastest so it gets a
    /// try, measured peers rank by speed, and empty peers rank behind them at 0
    pub fn get_speed_rank(self) -> u64 {
        match self {
            Self::Free { speed: Some(speed) } => speed,
            Self::Free { speed: None } => u64::MAX,
            Self::Busy | Self::Resting | Self::Gone { .. } => 0,
        }
    }
}

/// What we have measured of a peer's speed
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerSpeed {
    /// Never tried yet
    Unseen,
    /// Answered with zero bytes while unseen
    Empty,
    /// Measured at least one non-zero answer, in bytes per second
    Measured(u64),
}

/// What we know about one peer
#[derive(Clone, Copy, Debug)]
struct PeerScore {
    speed: PeerSpeed,
    resting_until: WallTime,
    failing_since: Option<WallTime>,
    failures_in_a_row: u32,
    fetches_running: usize,
}

impl PeerScore {
    /// A peer that hasn't served us yet
    fn new() -> Self {
        Self {
            speed: PeerSpeed::Unseen,
            resting_until: WallTime(0),
            failing_since: None,
            failures_in_a_row: 0,
            fetches_running: 0,
        }
    }

    fn get_status(&self, now: WallTime, limits: &PeerLimits) -> PeerStatus {
        let is_resting = now < self.resting_until;
        if self.is_gone(now, limits) {
            let can_probe = !is_resting && self.fetches_running == 0;
            return PeerStatus::Gone { can_probe };
        }
        if is_resting {
            return PeerStatus::Resting;
        }
        if self.fetches_running >= limits.max_fetches {
            return PeerStatus::Busy;
        }
        let speed = match self.speed {
            PeerSpeed::Unseen => None,
            PeerSpeed::Empty => Some(0),
            PeerSpeed::Measured(rate) => Some(rate),
        };
        PeerStatus::Free { speed }
    }

    fn is_gone(&self, now: WallTime, limits: &PeerLimits) -> bool {
        let Some(since) = self.failing_since else {
            return false;
        };
        now.get_time_since(since) >= limits.gone_after
    }

    fn record_worked(
        &mut self,
        bytes: StorageUnits,
        elapsed: Duration,
        now: WallTime,
    ) {
        if bytes.is_zero() {
            if self.speed == PeerSpeed::Unseen {
                self.speed = PeerSpeed::Empty;
            }
        } else {
            self.record_speed(bytes, elapsed);
        }
        self.failures_in_a_row = 0;
        self.failing_since = None;
        self.resting_until = now;
    }

    fn record_speed(&mut self, bytes: StorageUnits, elapsed: Duration) {
        let millis = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let rate = bytes.as_u64().saturating_mul(MILLIS_PER_SECOND);
        let rate = (rate / millis.max(1)).clamp(1, u64::MAX - 1);
        let speed = match self.speed {
            PeerSpeed::Measured(old) => get_speed_average(old, rate),
            PeerSpeed::Unseen | PeerSpeed::Empty => rate,
        };
        self.speed = PeerSpeed::Measured(speed);
    }

    fn record_failed(
        &mut self,
        wait: Option<Duration>,
        now: WallTime,
        limits: &PeerLimits,
    ) {
        self.failures_in_a_row = self.failures_in_a_row.saturating_add(1);
        self.failing_since.get_or_insert(now);
        let rest = limits.get_rest(self.failures_in_a_row);
        self.resting_until = now + rest.max(wait.unwrap_or_default());
    }

    fn record_wrong_data(&mut self, now: WallTime, limits: &PeerLimits) {
        self.failing_since.get_or_insert(now);
        self.resting_until = now + limits.wrong_data_rest;
    }
}

/// The old speed's kept share plus the new measurement's share
fn get_speed_average(old: u64, new: u64) -> u64 {
    let kept = old.saturating_mul(SPEED_KEPT.0);
    let added = new.saturating_mul(SPEED_NEW.0);
    kept.saturating_add(added) / BasisPoints::MAX
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(byte: u8) -> Address {
        Address::new([byte; 32])
    }

    fn secs(count: u64) -> WallTime {
        WallTime(count * 1_000)
    }

    fn worked(bytes: u64) -> PeerOutcome {
        let elapsed = Duration::from_secs(1);
        PeerOutcome::Worked { bytes: StorageUnits(bytes), elapsed }
    }

    // a failing peer rests 2 s, doubled per failure, and a success clears it
    #[test]
    fn rest_doubles() {
        let mut scores = PeerScores::default();
        let peer = address(1);

        for _ in 0..3 {
            scores.record_peer_outcome(peer, PeerOutcome::Down, secs(0));
        }
        let resting = scores.get_peer_status(peer, secs(7));
        let rested = scores.get_peer_status(peer, secs(8));
        scores.record_peer_outcome(peer, worked(1_000), secs(8));

        assert_eq!(resting, PeerStatus::Resting);
        assert!(rested.is_free());
        let free = PeerStatus::Free { speed: Some(1_000) };
        assert_eq!(scores.get_peer_status(peer, secs(8)), free);
    }

    // a peer failing 2 min straight is gone, and takes a probe once rested
    #[test]
    fn gone_peer() {
        let mut scores = PeerScores::default();
        let peer = address(1);
        scores.record_peer_outcome(peer, PeerOutcome::TooSlow, secs(0));

        let probe = scores.get_peer_status(peer, secs(120));
        scores.start_fetch(peer);
        let serving = scores.get_peer_status(peer, secs(120));

        assert_eq!(probe, PeerStatus::Gone { can_probe: true });
        assert_eq!(serving, PeerStatus::Gone { can_probe: false });
    }

    // wrong data rests a peer 5 min, and a refusal waits as long as it asks
    #[test]
    fn long_rests() {
        let mut scores = PeerScores::default();
        let (wrong, refused) = (address(1), address(2));
        let wait = Some(Duration::from_secs(60));

        scores.record_peer_outcome(wrong, PeerOutcome::WrongData, secs(0));
        let refusal = PeerOutcome::Refused { wait };
        scores.record_peer_outcome(refused, refusal, secs(0));

        let status = |peer, at| scores.get_peer_status(peer, secs(at));
        assert_eq!(status(wrong, 299), PeerStatus::Gone { can_probe: false });
        assert_eq!(status(wrong, 300), PeerStatus::Gone { can_probe: true });
        assert_eq!(status(refused, 59), PeerStatus::Resting);
        assert!(status(refused, 60).is_free());
    }

    // speed keeps 80% of the old and takes 20% of the new
    #[test]
    fn speed_average() {
        let mut scores = PeerScores::default();
        let peer = address(1);

        scores.record_peer_outcome(peer, worked(1_000), secs(0));
        scores.record_peer_outcome(peer, worked(6_000), secs(0));

        let status = scores.get_peer_status(peer, secs(0));
        assert_eq!(status, PeerStatus::Free { speed: Some(2_000) });
    }

    // an answer with nothing in it ends the peer's rest and keeps its speed
    #[test]
    fn empty_answer() {
        let mut scores = PeerScores::default();
        let peer = address(1);

        scores.record_peer_outcome(peer, worked(1_000), secs(0));
        scores.record_peer_outcome(peer, PeerOutcome::Down, secs(0));
        scores.record_peer_outcome(peer, worked(0), secs(1));

        let status = scores.get_peer_status(peer, secs(1));
        assert_eq!(status, PeerStatus::Free { speed: Some(1_000) });
    }

    // a peer serving as many fetches as it may is busy, one never seen is free
    #[test]
    fn busy_peer() {
        let mut scores = PeerScores::default();
        let peer = address(1);

        let unseen = scores.get_peer_status(peer, secs(0));
        for _ in 0..PeerLimits::default().max_fetches {
            scores.start_fetch(peer);
        }

        assert_eq!(unseen, PeerStatus::Free { speed: None });
        assert_eq!(scores.get_peer_status(peer, secs(0)), PeerStatus::Busy);
    }

    // never measured peers come first, then the fastest, and resting or
    // busy peers are left out
    #[test]
    fn rank_order() {
        let mut scores = PeerScores::new(PeerLimits { max_fetches: 1, ..PeerLimits::default() });
        let (slow, fast, unseen, resting, busy) =
            (address(1), address(2), address(3), address(4), address(5));
        scores.record_peer_outcome(slow, worked(1_000), secs(0));
        scores.record_peer_outcome(fast, worked(9_000), secs(0));
        scores.record_peer_outcome(resting, PeerOutcome::Down, secs(0));
        scores.start_fetch(busy);

        let ranked = scores.rank_peers(&[slow, resting, fast, busy, unseen], secs(0));

        assert_eq!(ranked, vec![unseen, fast, slow]);
    }

    // peers of equal rank keep the order given
    #[test]
    fn rank_ties() {
        let scores = PeerScores::default();
        let peers = [address(3), address(1), address(2)];

        assert_eq!(scores.rank_peers(&peers, secs(0)), peers.to_vec());
    }

    // unseen ranks first, then measured fastest to slowest, then empty last,
    // and all of them remain free
    #[test]
    fn empty_peer_ranks_after_measured() {
        let mut scores = PeerScores::default();
        let (unseen, fast, slow, empty) =
            (address(1), address(2), address(3), address(4));
        scores.record_peer_outcome(fast, worked(9_000), secs(0));
        scores.record_peer_outcome(slow, worked(1_000), secs(0));
        scores.record_peer_outcome(empty, worked(0), secs(0));

        let ranked = scores.rank_peers(&[empty, slow, fast, unseen], secs(0));

        assert_eq!(ranked, vec![unseen, fast, slow, empty]);
        for peer in [unseen, fast, slow, empty] {
            let status = scores.get_peer_status(peer, secs(0));
            assert!(status.is_free());
            assert!(!status.is_resting());
            assert!(!status.is_gone());
        }
        assert_eq!(scores.get_peer_status(empty, secs(0)), PeerStatus::Free { speed: Some(0) });
    }

    // an empty peer that later serves data gets its full rate without blending with zero
    #[test]
    fn empty_peer_recovers_full_rate() {
        let mut scores = PeerScores::default();
        let peer = address(1);
        scores.record_peer_outcome(peer, worked(0), secs(0));

        scores.record_peer_outcome(peer, worked(5_000), secs(1));

        let status = scores.get_peer_status(peer, secs(1));
        assert_eq!(status, PeerStatus::Free { speed: Some(5_000) });
    }
}
