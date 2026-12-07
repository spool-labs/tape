//! The settings tally.
//!
//! Turns the preferences of the current holders into the settings the network
//! adopts for the next epoch. Every member runs it on the same votes, and the
//! result rides in the assignment vote.
//!
//! It must give the same result on every node: no `HashMap` iteration, no
//! float ops and no local clock.

use tape_core::bft::is_supermajority;
use tape_core::block::{MAX_BLOCK_FEE, MAX_BLOCK_SIZE, MAX_UPLOAD_WINDOW};
use tape_core::system::NodePreferences;
use tape_core::types::{BasisPoints, EpochDuration, SpoolCount, StorageUnits, SOL, TAPE};
use tape_protocol::ProtocolState;

/// One node's preferences and the weight they count with.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PreferenceVote {
    /// The preferences in the node's join for the next epoch.
    pub preferences: NodePreferences,

    /// The node holds this many spools in the current epoch.
    pub weight: SpoolCount,
}

/// Errors from the settings tally.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TallyError {
    /// The votes carry no weight, so no value can reach a supermajority.
    ZeroWeight,
}

/// Collect the votes of the current epoch's holders.
///
/// A holder votes with the preferences in its join for the next epoch, and
/// its weight is the number of spools it holds. A holder with no join has no
/// vote, so its spools stay out of the total weight. The votes come out in
/// address order on every node.
pub fn collect_votes(state: &ProtocolState) -> Vec<PreferenceVote> {
    let mut votes = Vec::with_capacity(state.current.holder_count());

    for holder in state.current.holders() {
        let Some(joined) = state.next_joined.get(holder.node) else {
            continue;
        };

        votes.push(PreferenceVote {
            preferences: joined.preferences,
            weight: holder.spools,
        });
    }

    votes
}

/// Work out the next epoch's settings from the holders' votes.
///
/// `current` is the current epoch's settings. Each setting is raised to its
/// value in `bounds`.
pub fn tally_preferences(
    votes: &[PreferenceVote],
    current: NodePreferences,
    bounds: NodePreferences,
) -> Result<NodePreferences, TallyError> {
    let mut total_weight: u64 = 0;
    let mut committee_sizes: Vec<ValueAndWeight> = Vec::new();
    let mut spool_group_counts: Vec<ValueAndWeight> = Vec::new();
    let mut burn_fee_bps: Vec<ValueAndWeight> = Vec::new();
    let mut subsidy_decay_bps: Vec<ValueAndWeight> = Vec::new();
    let mut network_capacities: Vec<ValueAndWeight> = Vec::new();
    let mut storage_prices: Vec<ValueAndWeight> = Vec::new();
    let mut access_thresholds: Vec<ValueAndWeight> = Vec::new();
    let mut epoch_durations: Vec<ValueAndWeight> = Vec::new();
    let mut spool_sizes: Vec<ValueAndWeight> = Vec::new();
    let mut max_reservation_epochs: Vec<ValueAndWeight> = Vec::new();
    let mut challenge_cadences: Vec<ValueAndWeight> = Vec::new();
    let mut block_sizes: Vec<ValueAndWeight> = Vec::new();
    let mut upload_windows: Vec<ValueAndWeight> = Vec::new();
    let mut block_fees: Vec<ValueAndWeight> = Vec::new();

    for vote in votes {
        let preferences = vote.preferences;
        let weight = vote.weight.0;

        committee_sizes.push((preferences.committee_size, weight));
        spool_group_counts.push((preferences.spool_groups, weight));
        burn_fee_bps.push((preferences.burn_fee_bps.0, weight));
        subsidy_decay_bps.push((preferences.subsidy_decay_bps.0, weight));
        network_capacities.push((preferences.network_capacity.0, weight));
        storage_prices.push((preferences.storage_price.0, weight));
        access_thresholds.push((preferences.access_threshold.0, weight));
        epoch_durations.push((preferences.epoch_duration.0, weight));
        spool_sizes.push((preferences.spool_size.0, weight));
        max_reservation_epochs.push((preferences.max_reservation_epochs, weight));
        challenge_cadences.push((preferences.challenge_cadence, weight));
        block_sizes.push((preferences.block_size, weight));
        upload_windows.push((preferences.upload_window, weight));
        block_fees.push((preferences.block_fee.0, weight));

        total_weight = total_weight.saturating_add(weight);
    }

    if total_weight == 0 {
        return Err(TallyError::ZeroWeight);
    }

    Ok(NodePreferences {
        committee_size: quorum_above(&committee_sizes, total_weight)
            .max(bounds.committee_size),
        // The group count moves only when two thirds voted past the current
        // one: up to the highest count they all reach, down to the lowest.
        spool_groups: current
            .spool_groups
            .max(quorum_above(&spool_group_counts, total_weight))
            .min(quorum_below(&spool_group_counts, total_weight))
            .max(bounds.spool_groups),
        burn_fee_bps: BasisPoints(
            quorum_below(&burn_fee_bps, total_weight)
                .min(BasisPoints::MAX)
                .max(bounds.burn_fee_bps.0),
        ),
        subsidy_decay_bps: BasisPoints(
            quorum_below(&subsidy_decay_bps, total_weight)
                .min(BasisPoints::MAX)
                .max(bounds.subsidy_decay_bps.0),
        ),
        network_capacity: StorageUnits(
            quorum_above(&network_capacities, total_weight)
                .max(bounds.network_capacity.0),
        ),
        storage_price: TAPE(
            quorum_below(&storage_prices, total_weight)
                .max(bounds.storage_price.0),
        ),
        access_threshold: TAPE(
            quorum_above(&access_thresholds, total_weight)
                .max(bounds.access_threshold.0),
        ),
        epoch_duration: EpochDuration(
            quorum_above(&epoch_durations, total_weight)
                .max(bounds.epoch_duration.0),
        ),
        // The largest spool two thirds of the weight are willing to hold.
        spool_size: StorageUnits(quorum_above(&spool_sizes, total_weight)),
        // The longest reservation two thirds of the weight accept.
        max_reservation_epochs: quorum_above(&max_reservation_epochs, total_weight)
            .max(bounds.max_reservation_epochs),
        // The longest interval two thirds of the weight voted at or above.
        challenge_cadence: quorum_above(&challenge_cadences, total_weight)
            .max(bounds.challenge_cadence),
        // Weighted medians for async block certification parameters, bounded by protocol caps.
        block_size: weighted_median(&block_sizes, total_weight)
            .min(MAX_BLOCK_SIZE)
            .max(bounds.block_size),
        upload_window: weighted_median(&upload_windows, total_weight)
            .min(MAX_UPLOAD_WINDOW)
            .max(bounds.upload_window),
        block_fee: SOL(
            weighted_median(&block_fees, total_weight)
                .min(MAX_BLOCK_FEE.0)
                .max(bounds.block_fee.0),
        ),
    })
}

/// Weighted median: sort ascending by value and return the first value whose
/// cumulative weight exceeds `total / 2`. Deterministic, integer-only, and
/// independent of input order.
fn weighted_median(pairs: &[ValueAndWeight], total: u64) -> u64 {
    debug_assert!(total > 0);

    let mut items: Vec<(u64, u64)> = pairs.to_vec();
    items.sort_by_key(|&(value, _)| value);

    let half = total / 2;
    let mut sum: u64 = 0;
    for (value, weight) in items {
        sum = sum.saturating_add(weight);
        if sum > half {
            return value;
        }
    }
    0
}

/// A type alias for a (value, weight) pair.
type ValueAndWeight = (u64, u64);

/// Finds the highest value where the cumulative weight of all votes for that value and higher
/// achieves a supermajority. If no such value exists, it returns 0.
///
/// Input is (value, weight).
/// Returns highest value such that a quorum voted >= this.
fn quorum_above(pairs: &[ValueAndWeight], total: u64) -> u64 {
    debug_assert!(total > 0);

    let mut items: Vec<(u64, u64)> = pairs.to_vec();
    items.sort_by(|a, b| b.0.cmp(&a.0)); // descending by value

    let mut sum: u64 = 0;
    for (value, weight) in items {
        sum = sum.saturating_add(weight);
        if is_supermajority(sum, total) {
            return value;
        }
    }
    0
}

/// Returns the smallest value below which the remaining weight loses the supermajority,
/// or 0 if it never fails.
///
/// Input is (value, weight).
/// Returns lowest value such that a quorum voted < this.
fn quorum_below(pairs: &[ValueAndWeight], total: u64) -> u64 {
    debug_assert!(total > 0);

    let mut items: Vec<(u64, u64)> = pairs.to_vec();
    items.sort_by(|a, b| b.0.cmp(&a.0)); // descending by value

    let mut sum: u64 = total;
    for (value, weight) in items {
        sum = sum.saturating_sub(weight);
        if !is_supermajority(sum, total) {
            return value;
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::state::{Epoch, Group, System};
    use tape_core::spooler::GroupIndex;
    use tape_crypto::Address;
    use tape_protocol::{EpochBundle, Joined};

    use super::*;

    fn tally(votes: &[PreferenceVote], bounds: NodePreferences, groups: u64) -> NodePreferences {
        let current = NodePreferences { spool_groups: groups, ..NodePreferences::zeroed() };

        tally_preferences(votes, current, bounds).expect("tally")
    }

    fn node(byte: u8) -> Address {
        Address::from([byte; 32])
    }

    // a state whose current groups put the listed holders on their spools
    fn state_of(groups: &[&[Address]]) -> ProtocolState {
        let mut accounts = Vec::new();

        for (id, holders) in groups.iter().enumerate() {
            let mut group = Group { id: GroupIndex(id as u64), ..Group::zeroed() };
            for (position, holder) in holders.iter().enumerate() {
                group.spools[position].node = *holder;
            }
            accounts.push(group);
        }

        let epoch = Epoch { total_groups: groups.len() as u64, ..Epoch::zeroed() };

        ProtocolState::new(System::zeroed(), EpochBundle::new(epoch, accounts))
    }

    // join a node to the next epoch with a vote for a spool size, in bytes
    fn join(state: &ProtocolState, node: Address, spool_size: u64) {
        let joined = Joined {
            node,
            stake: TAPE(1),
            preferences: NodePreferences {
                spool_size: StorageUnits(spool_size),
                ..NodePreferences::zeroed()
            },
        };
        state.apply_join(state.epoch().next(), joined);
    }

    // each holder votes once with the preferences in its join, its spool count
    // is the weight, and a joined node that holds no spool has no vote
    #[test]
    fn holder_votes() {
        let (first, second, outsider) = (node(1), node(2), node(3));
        let state = state_of(&[&[first, second], &[first]]);
        join(&state, second, 500);
        join(&state, first, 1_000);
        join(&state, outsider, 9_000);

        let votes = collect_votes(&state);

        assert_eq!(votes.len(), 2);
        assert_eq!(votes[0].preferences.spool_size, StorageUnits(1_000));
        assert_eq!(votes[0].weight, SpoolCount(2));
        assert_eq!(votes[1].preferences.spool_size, StorageUnits(500));
        assert_eq!(votes[1].weight, SpoolCount(1));
    }

    // a holder with no join for the next epoch has no vote, and its spool
    // stays out of the total the others are measured against
    #[test]
    fn unjoined_holder() {
        let (joined, quiet) = (node(1), node(2));
        let state = state_of(&[&[joined, quiet], &[joined]]);
        join(&state, joined, 1_000);

        let votes = collect_votes(&state);
        let bounds = NodePreferences { spool_groups: 1, ..NodePreferences::zeroed() };
        let result = tally(&votes, bounds, 1);

        assert_eq!(votes.len(), 1);
        assert_eq!(votes[0].weight, SpoolCount(2));
        // Two spools of three would fall short of a supermajority.
        assert_eq!(result.spool_size, StorageUnits(1_000));
    }

    // the votes come out in address order whatever order the joins landed in
    #[test]
    fn vote_order() {
        let (first, second, third) = (node(1), node(2), node(3));
        let forward = state_of(&[&[first, second, third]]);
        let backward = state_of(&[&[third, second, first]]);
        for (position, holder) in [first, second, third].into_iter().enumerate() {
            join(&forward, holder, 100 * (position as u64 + 1));
        }
        for (position, holder) in [third, second, first].into_iter().enumerate() {
            join(&backward, holder, 100 * (3 - position as u64));
        }

        assert_eq!(collect_votes(&forward), collect_votes(&backward));
    }

    // spool weight per voted group count, against a current count of 10
    fn spool_groups(pairs: &[(u64, u64)]) -> u64 {
        let mut votes = Vec::new();

        for (count, weight) in pairs {
            votes.push(PreferenceVote {
                preferences: NodePreferences { spool_groups: *count, ..NodePreferences::zeroed() },
                weight: SpoolCount(*weight),
            });
        }

        let bounds = NodePreferences { spool_groups: 1, ..NodePreferences::zeroed() };

        tally(&votes, bounds, 10).spool_groups
    }

    // just over a third can't move the count either way
    #[test]
    fn minority_keeps_count() {
        assert_eq!(spool_groups(&[(10, 66), (5, 34)]), 10);
        assert_eq!(spool_groups(&[(10, 66), (20, 34)]), 10);
    }

    // two thirds voting lower take the count down
    #[test]
    fn two_thirds_lower() {
        assert_eq!(spool_groups(&[(10, 30), (5, 70)]), 5);
    }

    // the count stops at the lowest value two thirds reach
    #[test]
    fn split_lower() {
        assert_eq!(spool_groups(&[(10, 30), (7, 30), (5, 40)]), 7);
    }

    // two thirds voting higher take the count up
    #[test]
    fn two_thirds_higher() {
        assert_eq!(spool_groups(&[(20, 70), (10, 30)]), 20);
    }

    // a vote for no groups lands on the floor
    #[test]
    fn never_zero() {
        assert_eq!(spool_groups(&[(0, 100)]), 1);
    }

    // spool weight per voted spool size, in bytes
    fn spool_size(pairs: &[(u64, u64)]) -> StorageUnits {
        let mut votes = Vec::new();

        for (size, weight) in pairs {
            votes.push(PreferenceVote {
                preferences: NodePreferences {
                    spool_size: StorageUnits(*size),
                    ..NodePreferences::zeroed()
                },
                weight: SpoolCount(*weight),
            });
        }

        let bounds = NodePreferences { spool_groups: 1, ..NodePreferences::zeroed() };

        tally(&votes, bounds, 1).spool_size
    }

    // the voted size is the largest one two thirds of the weight reach
    #[test]
    fn spool_size_two_thirds() {
        assert_eq!(spool_size(&[(500, 100)]), StorageUnits(500));
        assert_eq!(spool_size(&[(1_000, 67), (500, 33)]), StorageUnits(1_000));
        assert_eq!(spool_size(&[(1_000, 66), (500, 34)]), StorageUnits(500));
        assert_eq!(spool_size(&[(1_000, 40), (700, 30), (500, 30)]), StorageUnits(700));
    }

    // more than a third with no preference leaves the network with none
    #[test]
    fn spool_size_unset() {
        assert_eq!(spool_size(&[(0, 100)]), StorageUnits(0));
        assert_eq!(spool_size(&[(1_000, 66), (0, 34)]), StorageUnits(0));
        assert_eq!(spool_size(&[(1_000, 67), (0, 33)]), StorageUnits(1_000));
    }

    // spool weight per voted longest reservation, in epochs
    fn max_reservation(pairs: &[(u64, u64)]) -> u64 {
        let mut votes = Vec::new();

        for (epochs, weight) in pairs {
            votes.push(PreferenceVote {
                preferences: NodePreferences {
                    max_reservation_epochs: *epochs,
                    ..NodePreferences::zeroed()
                },
                weight: SpoolCount(*weight),
            });
        }

        let bounds = NodePreferences {
            spool_groups: 1,
            max_reservation_epochs: 1,
            ..NodePreferences::zeroed()
        };

        tally(&votes, bounds, 1).max_reservation_epochs
    }

    // the voted length is the longest one two thirds of the weight accept
    #[test]
    fn max_reservation_two_thirds() {
        assert_eq!(max_reservation(&[(520, 100)]), 520);
        assert_eq!(max_reservation(&[(520, 67), (52, 33)]), 520);
        assert_eq!(max_reservation(&[(520, 66), (52, 34)]), 52);
        assert_eq!(max_reservation(&[(520, 40), (260, 30), (52, 30)]), 260);
    }

    // a network that never voted still takes one-epoch reservations
    #[test]
    fn max_reservation_unset() {
        assert_eq!(max_reservation(&[(0, 100)]), 1);
        assert_eq!(max_reservation(&[(520, 66), (0, 34)]), 1);
    }

    // spool weight per voted challenge cadence, in slots
    fn challenge_cadence(pairs: &[(u64, u64)]) -> u64 {
        let mut votes = Vec::new();

        for (slots, weight) in pairs {
            votes.push(PreferenceVote {
                preferences: NodePreferences {
                    challenge_cadence: *slots,
                    ..NodePreferences::zeroed()
                },
                weight: SpoolCount(*weight),
            });
        }

        let bounds = NodePreferences {
            spool_groups: 1,
            challenge_cadence: 1,
            ..NodePreferences::zeroed()
        };

        tally(&votes, bounds, 1).challenge_cadence
    }

    // the voted cadence is the longest one two thirds of the weight voted at or above
    #[test]
    fn cadence_two_thirds() {
        assert_eq!(challenge_cadence(&[(5, 100)]), 5);
        assert_eq!(challenge_cadence(&[(10, 67), (5, 33)]), 10);
        assert_eq!(challenge_cadence(&[(10, 66), (5, 34)]), 5);
        assert_eq!(challenge_cadence(&[(20, 40), (10, 30), (5, 30)]), 10);
    }

    // a result under the floor is raised to the floor
    #[test]
    fn cadence_floor() {
        assert_eq!(challenge_cadence(&[(0, 100)]), 1);
        assert_eq!(challenge_cadence(&[(5, 66), (0, 34)]), 1);
    }

    // the highest value a supermajority voted at or above, and 0 with none
    #[test]
    fn high_pass() {
        let ps = vec![(10, 2), (20, 3), (15, 1), (8, 4)];
        assert_eq!(quorum_above(&ps, 10), 8);

        let ps2 = vec![(30, 5), (20, 2), (10, 2)];
        assert_eq!(quorum_above(&ps2, 9), 20);

        let ps3 = vec![(100, 2), (50, 2), (25, 2)];
        assert_eq!(quorum_above(&ps3, 10), 0);

        let empty: Vec<(u64, u64)> = vec![];
        assert_eq!(quorum_above(&empty, 10), 0);
    }

    // the first value, from the top, that leaves the rest short of a supermajority
    #[test]
    fn low_fail() {
        let ps = vec![(10, 2), (20, 3), (15, 1), (8, 4)];
        assert_eq!(quorum_below(&ps, 10), 15);

        let ps2 = vec![(100, 4), (50, 3), (25, 3)];
        assert_eq!(quorum_below(&ps2, 10), 100);

        let ps3 = vec![(100, 1), (50, 1)];
        assert_eq!(quorum_below(&ps3, 10), 0);

        let empty: Vec<(u64, u64)> = vec![];
        assert_eq!(quorum_below(&empty, 7), 0);
    }

    // a weight above the total takes the remaining weight to zero
    #[test]
    fn sat_sub() {
        let ps = vec![(999, 12)];
        assert_eq!(quorum_below(&ps, 10), 999);
    }

    // the input order of the votes plays no part
    #[test]
    fn sort_order() {
        let ps = vec![(5, 1), (8, 2), (7, 1), (9, 2), (7, 1)];
        assert_eq!(quorum_above(&ps, 7), 7);
        assert_eq!(quorum_below(&ps, 7), 8);
    }

    // on the same votes the below rule lands at or over the above rule
    #[test]
    fn hp_lf_rel() {
        let ps = vec![(10, 2), (20, 3), (15, 1), (8, 4)];
        let hp = quorum_above(&ps, 10);
        let lf = quorum_below(&ps, 10);
        assert!(hp > 0);
        assert!(lf > 0);
        assert!(lf >= hp);
    }

    // Pinned results of the settings tally. Every expected value was recorded
    // by running the case through the tally the program ran on chain before
    // the tally moved to the node. The network adopts what the tally returns,
    // so a changed result here is a changed rule.
    mod pinned {
        use super::*;

        const SETTING_COUNT: usize = 11;
        const GROUPS: usize = 1;

        const GIB: u64 = 1 << 30;
        const TIB: u64 = 1 << 40;
        const MOST: u64 = u64::MAX;

        // Each row lists the settings in field order: committee size, spool groups,
        // burn fee, subsidy decay, network capacity, storage price, access threshold,
        // epoch duration, spool size, longest reservation, challenge cadence.
        type Row = [u64; SETTING_COUNT];

        const FLOOR: Row = [20, 1, 0, 0, GIB, 1, 0, 3_600, 0, 1, 1];
        const CURRENT: Row = [44, 4, 1_000, 100, 100 * TIB, 954, 0, 21_600, 0, 52, 150];

        const WANTED: Row = [64, 8, 500, 200, 200 * TIB, 2_000, 5_000, 7_200, TIB, 104, 300];
        const LOW: Row = [30, 2, 100, 50, 50 * TIB, 500, 1_000, 3_600, GIB, 26, 75];
        const MIDDLE: Row = [50, 4, 1_000, 100, 100 * TIB, 954, 2_000, 21_600, 10 * GIB, 52, 150];
        const HIGH: Row = [90, 16, 5_000, 400, 400 * TIB, 4_000, 9_000, 86_400, TIB, 520, 600];
        const ZERO: Row = [0; SETTING_COUNT];
        const CEILING: Row = [MOST; SETTING_COUNT];

        // A generated vote takes each setting from this many steps of this unit.
        const STEPS: Row = [80, 12, 120, 60, 300, 3_000, 8_000, 90, 2_048, 600, 700];
        const UNITS: Row = [1, 1, 100, 10, TIB, 1, 1, 1_000, GIB, 1, 1];

        const ALL_EQUAL: Row = WANTED;
        const SPLIT_THREE: Row = [30, 4, 1_000, 100, 50 * TIB, 954, 1_000, 3_600, GIB, 26, 75];
        const EXACT_TWO_THIRDS: Row = [30, 4, 5_000, 400, 50 * TIB, 4_000, 1_000, 3_600, GIB, 26, 75];
        const OVER_TWO_THIRDS_HIGH: Row = HIGH;
        const OVER_TWO_THIRDS_LOW: Row = LOW;
        const HEAVY_HIGH: Row = HIGH;
        const HEAVY_LOW: Row = LOW;
        const HEAVY_SHORT: Row = [30, 4, 5_000, 400, 50 * TIB, 4_000, 1_000, 3_600, GIB, 26, 75];
        const AT_FLOOR: Row = FLOOR;
        const BELOW_FLOOR: Row = FLOOR;
        const AT_CEILING: Row = [MOST, MOST, 10_000, 10_000, MOST, MOST, MOST, MOST, MOST, MOST, MOST];
        const CEILING_OVER_ZERO: Row = AT_CEILING;
        const ZERO_OVER_CEILING: Row = FLOOR;
        const ZERO_WEIGHT_VOTERS: Row = WANTED;
        const MANY_VOTERS: Row = [27, 4, 8_000, 390, 99 * TIB, 1_997, 2_572, 29_000, 696 * GIB, 199, 226];
        const MANY_UNEVEN: Row = [25, 4, 8_000, 390, 99 * TIB, 1_971, 2_684, 30_000, 691 * GIB, 191, 244];

        /// Repeatable pseudo-random numbers, so a failing case can be run again.
        struct Sequence(u64);

        impl Sequence {
            fn next(&mut self) -> u64 {
                self.0 = self
                    .0
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                self.0 >> 33
            }

            fn below(&mut self, bound: u64) -> u64 {
                self.next() % bound
            }
        }

        const fn build_settings(row: Row) -> NodePreferences {
            NodePreferences {
                committee_size: row[0],
                spool_groups: row[1],
                burn_fee_bps: BasisPoints(row[2]),
                subsidy_decay_bps: BasisPoints(row[3]),
                network_capacity: StorageUnits(row[4]),
                storage_price: TAPE(row[5]),
                access_threshold: TAPE(row[6]),
                epoch_duration: EpochDuration(row[7]),
                spool_size: StorageUnits(row[8]),
                max_reservation_epochs: row[9],
                challenge_cadence: row[10],
                block_size: 1,
                upload_window: 1,
                block_fee: SOL(0),
            }
        }

        fn build_camp(count: usize, weight: u64, row: Row) -> Vec<PreferenceVote> {
            let weight = SpoolCount(weight);
            vec![PreferenceVote { preferences: build_settings(row), weight }; count]
        }

        fn build_camps(low: usize, high: usize) -> Vec<PreferenceVote> {
            let mut votes = build_camp(low, 1, LOW);
            votes.extend(build_camp(high, 1, HIGH));
            votes
        }

        fn build_many(seed: u64, voters: usize, weights: u64) -> Vec<PreferenceVote> {
            let mut sequence = Sequence(seed);
            let mut votes = Vec::with_capacity(voters);

            for _ in 0..voters {
                let mut row = ZERO;
                for index in 0..SETTING_COUNT {
                    row[index] = sequence.below(STEPS[index]) * UNITS[index];
                }
                let weight = SpoolCount(sequence.below(weights));
                votes.push(PreferenceVote { preferences: build_settings(row), weight });
            }

            votes
        }

        fn tally(votes: &[PreferenceVote]) -> NodePreferences {
            let current = build_settings(CURRENT);
            let bounds = build_settings(FLOOR);
            tally_preferences(votes, current, bounds).expect("votes carry weight")
        }

        /// The group count adopted from a current count and (voters, count) camps of
        /// weight one, with every other setting left at its current value.
        fn tally_groups(current: u64, camps: &[(usize, u64)]) -> u64 {
            let mut row = CURRENT;
            let mut votes = Vec::new();
            for (count, groups) in camps {
                row[GROUPS] = *groups;
                votes.extend(build_camp(*count, 1, row));
            }
            row[GROUPS] = current;

            let bounds = build_settings(FLOOR);
            let result = tally_preferences(&votes, build_settings(row), bounds).expect("tally");

            row[GROUPS] = result.spool_groups;
            assert_eq!(result, build_settings(row));
            result.spool_groups
        }

        // every vote the same adopts that vote
        #[test]
        fn all_equal() {
            let votes = build_camp(20, 4, WANTED);

            assert_eq!(tally(&votes), build_settings(ALL_EQUAL));
        }

        // three camps of a third each, in either order, give one result
        #[test]
        fn split_three() {
            let mut votes = build_camp(27, 1, LOW);
            votes.extend(build_camp(27, 1, MIDDLE));
            votes.extend(build_camp(26, 1, HIGH));

            assert_eq!(tally(&votes), build_settings(SPLIT_THREE));

            votes.reverse();
            assert_eq!(tally(&votes), build_settings(SPLIT_THREE));
        }

        // two thirds of the weight exactly is one short of a supermajority
        #[test]
        fn exact_two_thirds() {
            assert_eq!(tally(&build_camps(10, 20)), build_settings(EXACT_TWO_THIRDS));
            assert_eq!(tally(&build_camps(20, 10)), build_settings(EXACT_TWO_THIRDS));
        }

        // one vote past two thirds carries every setting
        #[test]
        fn over_two_thirds() {
            assert_eq!(tally(&build_camps(9, 21)), build_settings(OVER_TWO_THIRDS_HIGH));
            assert_eq!(tally(&build_camps(21, 9)), build_settings(OVER_TWO_THIRDS_LOW));
        }

        // one voter with nearly all the weight decides alone
        #[test]
        fn heavy_voter() {
            let mut votes = build_camp(1, 1_000, HIGH);
            votes.extend(build_camp(19, 1, LOW));
            assert_eq!(tally(&votes), build_settings(HEAVY_HIGH));

            let mut votes = build_camp(1, 1_000, LOW);
            votes.extend(build_camp(19, 1, HIGH));
            assert_eq!(tally(&votes), build_settings(HEAVY_LOW));
        }

        // a voter with 66 of 100 is short of a supermajority
        #[test]
        fn heavy_short() {
            let mut votes = build_camp(1, 66, HIGH);
            votes.extend(build_camp(34, 1, LOW));

            assert_eq!(tally(&votes), build_settings(HEAVY_SHORT));
        }

        // votes at or under the floors land on the floors
        #[test]
        fn floors() {
            assert_eq!(tally(&build_camp(20, 1, FLOOR)), build_settings(AT_FLOOR));
            assert_eq!(tally(&build_camp(20, 1, ZERO)), build_settings(BELOW_FLOOR));
        }

        // the largest votes stand, and the two rates stop at 10,000 basis points
        #[test]
        fn ceilings() {
            assert_eq!(tally(&build_camp(20, 1, CEILING)), build_settings(AT_CEILING));
        }

        // a supermajority at one end of the range beats a minority at the other
        #[test]
        fn range_ends() {
            let mut votes = build_camp(14, 1, CEILING);
            votes.extend(build_camp(6, 1, ZERO));
            assert_eq!(tally(&votes), build_settings(CEILING_OVER_ZERO));

            let mut votes = build_camp(14, 1, ZERO);
            votes.extend(build_camp(6, 1, CEILING));
            assert_eq!(tally(&votes), build_settings(ZERO_OVER_CEILING));
        }

        // the group count goes up only when a supermajority votes above it
        #[test]
        fn groups_up() {
            assert_eq!(tally_groups(4, &[(14, 8), (6, 4)]), 8);
            assert_eq!(tally_groups(4, &[(13, 8), (7, 4)]), 4);
            assert_eq!(tally_groups(4, &[(7, 16), (7, 8), (6, 2)]), 8);
            assert_eq!(tally_groups(1, &[(14, 1_024), (6, 1)]), 1_024);
            assert_eq!(tally_groups(4, &[(20, MOST)]), MOST);
        }

        // the group count goes down only when a supermajority votes below it
        #[test]
        fn groups_down() {
            assert_eq!(tally_groups(4, &[(14, 2), (6, 4)]), 2);
            assert_eq!(tally_groups(4, &[(13, 2), (7, 4)]), 4);
            assert_eq!(tally_groups(4, &[(6, 8), (7, 2), (7, 1)]), 2);
            assert_eq!(tally_groups(1_024, &[(14, 1), (6, 1_024)]), 1);
            assert_eq!(tally_groups(4, &[(20, 0)]), 1);
        }

        // camps on both sides of the current count leave it where it is
        #[test]
        fn groups_apart() {
            assert_eq!(tally_groups(4, &[(7, 8), (13, 2)]), 4);
        }

        // voters with no weight change nothing, whatever they vote
        #[test]
        fn zero_weight() {
            let mut votes = build_camp(10, 0, CEILING);
            votes.extend(build_camp(10, 2, WANTED));
            votes.extend(build_camp(10, 0, ZERO));

            assert_eq!(tally(&votes), build_settings(ZERO_WEIGHT_VOTERS));
        }

        // votes with no weight between them give no result
        #[test]
        fn no_weight() {
            let current = build_settings(CURRENT);
            let bounds = build_settings(FLOOR);
            let votes = build_camp(20, 0, WANTED);

            assert_eq!(tally_preferences(&votes, current, bounds), Err(TallyError::ZeroWeight));
            assert_eq!(tally_preferences(&[], current, bounds), Err(TallyError::ZeroWeight));
        }

        // thousands of voters with varied votes and weights, some of them zero
        #[test]
        fn many_voters() {
            let votes = build_many(0x7461_6c6c_79, 5_000, 9);

            assert_eq!(tally(&votes), build_settings(MANY_VOTERS));
        }

        // thousands of voters holding up to 1,024 spools each
        #[test]
        fn many_uneven() {
            let votes = build_many(0x7365_6174_73, 3_000, 1_025);

            assert_eq!(tally(&votes), build_settings(MANY_UNEVEN));
        }

        #[test]
        fn block_preferences_weighted_medians_and_bounds() {
            let bounds = NodePreferences {
                spool_groups: 1,
                block_size: 1,
                upload_window: 1,
                block_fee: SOL(0),
                ..NodePreferences::zeroed()
            };
            let current = NodePreferences {
                spool_groups: 1,
                ..NodePreferences::zeroed()
            };
            let votes = vec![
                PreferenceVote {
                    preferences: NodePreferences {
                        block_size: 50,
                        upload_window: 100,
                        block_fee: SOL(500),
                        ..NodePreferences::zeroed()
                    },
                    weight: SpoolCount(2),
                },
                PreferenceVote {
                    preferences: NodePreferences {
                        block_size: 200,
                        upload_window: 600,
                        block_fee: SOL(1_000),
                        ..NodePreferences::zeroed()
                    },
                    weight: SpoolCount(3),
                },
                PreferenceVote {
                    preferences: NodePreferences {
                        block_size: 9_999,
                        upload_window: 9_999,
                        block_fee: SOL(9_999_999),
                        ..NodePreferences::zeroed()
                    },
                    weight: SpoolCount(2),
                },
            ];
            let res = tally_preferences(&votes, current, bounds).expect("tally");
            assert_eq!(res.block_size, 200);
            assert_eq!(res.upload_window, 600);
            assert_eq!(res.block_fee, SOL(1_000));

            // Order independence.
            let mut rev = votes.clone();
            rev.reverse();
            assert_eq!(tally_preferences(&rev, current, bounds).expect("rev"), res);

            // Clamping to ceiling and floor.
            let over = vec![PreferenceVote {
                preferences: NodePreferences {
                    block_size: MAX_BLOCK_SIZE + 50,
                    upload_window: MAX_UPLOAD_WINDOW + 50,
                    block_fee: SOL(MAX_BLOCK_FEE.0 + 50),
                    ..NodePreferences::zeroed()
                },
                weight: SpoolCount(1),
            }];
            let clamped_hi = tally_preferences(&over, current, bounds).expect("hi");
            assert_eq!(clamped_hi.block_size, MAX_BLOCK_SIZE);
            assert_eq!(clamped_hi.upload_window, MAX_UPLOAD_WINDOW);
            assert_eq!(clamped_hi.block_fee, MAX_BLOCK_FEE);

            let under = vec![PreferenceVote {
                preferences: NodePreferences::zeroed(),
                weight: SpoolCount(1),
            }];
            let clamped_lo = tally_preferences(&under, current, bounds).expect("lo");
            assert_eq!(clamped_lo.block_size, 1);
            assert_eq!(clamped_lo.upload_window, 1);
            assert_eq!(clamped_lo.block_fee, SOL(0));
        }
    }
}
