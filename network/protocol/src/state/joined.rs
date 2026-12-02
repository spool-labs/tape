//! The joined set of one epoch, with its active set kept in the order

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tape_core::system::NodePreferences;
use tape_core::types::coin::{Coin, TAPE};
use tape_crypto::Address;

/// One node's join for an epoch, as its join event recorded it
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Joined {
    /// The Node account's address
    pub node: Address,

    /// The node's pool stake, counted at the join
    pub stake: Coin<TAPE>,

    /// The node's vote in the settings tally
    pub preferences: NodePreferences,
}

/// The nodes that joined one epoch and were not evicted from it
///
/// The active set is the first `cap` nodes in the order: stake descending,
/// then a node that holds a spool in the epoch before this one ahead of a
/// node that holds none, then address ascending. At equal stake a holder
/// keeps its place when more nodes join than the cap admits. Each join and
/// eviction moves at most one node across the cap, so no call sorts the
/// nodes or copies them all.
///
/// The set is shared: it changes behind `&self`, and every holder of the same
/// `Arc` reads the change.
#[derive(Debug)]
pub struct JoinedSet {
    cap: u64,
    nodes: Mutex<Nodes>,
}

impl JoinedSet {
    /// Build an empty set whose active set holds at most `cap` nodes
    ///
    /// The cap of an epoch is `System.committee_size` while that epoch's
    /// assignment is built.
    pub fn new(cap: u64) -> Self {
        Self {
            cap,
            nodes: Mutex::new(Nodes::default()),
        }
    }

    /// The active set holds at most this many nodes
    pub fn cap(&self) -> u64 {
        self.cap
    }

    /// Record a node's join. A later join by the same node takes the earlier
    /// one's place.
    ///
    /// `is_holder` is true when the node holds a spool in the epoch before
    /// this one, which is the current epoch while the set is filled. Genesis
    /// has no epoch before it, so every genesis node passes false.
    pub fn insert(&self, joined: Joined, is_holder: bool) {
        self.lock().insert(JoinedNode { joined, is_holder }, self.cap);
    }

    /// Record a node's eviction and take it out of the joined set. True when
    /// the eviction is new.
    pub fn remove(&self, node: Address) -> bool {
        self.lock().remove(node)
    }

    /// True when the node was evicted from this epoch
    pub fn is_evicted(&self, node: Address) -> bool {
        self.lock().evicted.contains(&node)
    }

    /// Find a node's join
    pub fn get(&self, node: Address) -> Option<Joined> {
        let nodes = self.lock();
        let found = nodes.by_address.get(&node)?;
        Some(found.joined)
    }

    /// True when the node is in the active set
    pub fn is_active(&self, node: Address) -> bool {
        let nodes = self.lock();
        match nodes.by_address.get(&node) {
            Some(found) => nodes.active.contains(&found.get_place()),
            None => false,
        }
    }

    /// Count the nodes that joined
    pub fn len(&self) -> usize {
        self.lock().by_address.len()
    }

    /// True when no node joined
    pub fn is_empty(&self) -> bool {
        self.lock().by_address.is_empty()
    }

    /// Count the nodes in the active set
    pub fn count_active(&self) -> usize {
        self.lock().active.len()
    }

    /// List the active set in the order
    pub fn get_active(&self) -> Vec<Joined> {
        let nodes = self.lock();
        let mut active = Vec::with_capacity(nodes.active.len());
        for place in &nodes.active {
            if let Some(found) = nodes.by_address.get(&place.node) {
                active.push(found.joined);
            }
        }
        active
    }

    // No call panics while it holds the lock, so a poisoned lock still guards
    // whole nodes.
    fn lock(&self) -> MutexGuard<'_, Nodes> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Clone for JoinedSet {
    /// Copy the set as it stands. A later change to either one leaves the
    /// other as it was.
    fn clone(&self) -> Self {
        Self {
            cap: self.cap,
            nodes: Mutex::new(self.lock().clone()),
        }
    }
}

/// The joined nodes, split at the cap, and every node evicted from the epoch
#[derive(Clone, Debug, Default)]
struct Nodes {
    /// Every joined node, by its address
    by_address: HashMap<Address, JoinedNode>,
    /// The active set: the first `cap` joined nodes in the order
    active: BTreeSet<Place>,
    /// Every joined node past the cap, in the order
    past_cap: BTreeSet<Place>,
    /// Every node evicted from this epoch, whether or not it had joined
    evicted: HashSet<Address>,
}

impl Nodes {
    fn insert(&mut self, node: JoinedNode, cap: u64) {
        if let Some(earlier) = self.by_address.insert(node.joined.node, node) {
            self.remove_place(earlier.get_place());
        }

        self.active.insert(node.get_place());
        if self.active.len() as u64 > cap {
            if let Some(last) = self.active.pop_last() {
                self.past_cap.insert(last);
            }
        }
    }

    fn remove(&mut self, node: Address) -> bool {
        if let Some(removed) = self.by_address.remove(&node) {
            self.remove_place(removed.get_place());
        }
        self.evicted.insert(node)
    }

    // A node that leaves the active set makes room for the first one past
    // the cap.
    fn remove_place(&mut self, place: Place) {
        if !self.active.remove(&place) {
            self.past_cap.remove(&place);
            return;
        }
        if let Some(first) = self.past_cap.pop_first() {
            self.active.insert(first);
        }
    }
}

/// A node's join, and whether the node holds a spool in the epoch before
#[derive(Clone, Copy, Debug)]
struct JoinedNode {
    joined: Joined,
    is_holder: bool,
}

impl JoinedNode {
    fn get_place(&self) -> Place {
        Place {
            stake: self.joined.stake,
            is_holder: self.is_holder,
            node: self.joined.node,
        }
    }
}

/// A node's place in the order
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Place {
    stake: Coin<TAPE>,
    is_holder: bool,
    node: Address,
}

impl Ord for Place {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .stake
            .cmp(&self.stake)
            .then(other.is_holder.cmp(&self.is_holder))
            .then(self.node.as_bytes().cmp(other.node.as_bytes()))
    }
}

impl PartialOrd for Place {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;

    const NODES: u64 = 40;
    const STEPS: u64 = 2_000;

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    fn joined(byte: u8, stake: u64) -> Joined {
        Joined {
            node: address(byte),
            stake: TAPE(stake),
            preferences: NodePreferences::zeroed(),
        }
    }

    fn nodes_of(active: &[Joined]) -> Vec<Address> {
        let mut nodes = Vec::with_capacity(active.len());
        for joined in active {
            nodes.push(joined.node);
        }
        nodes
    }

    /// In `matches_sort` the nodes with an even first byte hold a spool
    fn is_even(node: Address) -> bool {
        node.as_bytes()[0] % 2 == 0
    }

    /// Work out the active set the plain way: sort every node, cut at the cap
    fn sort_and_cut(mut all: Vec<Joined>, cap: usize) -> Vec<Address> {
        all.sort_by(|a, b| {
            b.stake
                .cmp(&a.stake)
                .then(is_even(b.node).cmp(&is_even(a.node)))
                .then(a.node.as_bytes().cmp(b.node.as_bytes()))
        });
        all.truncate(cap);
        nodes_of(&all)
    }

    // with no holder, as at genesis, the order is stake descending, then address ascending
    #[test]
    fn order() {
        let set = JoinedSet::new(10);
        set.insert(joined(2, 10), false);
        set.insert(joined(1, 10), false);
        set.insert(joined(3, 20), false);

        let active = nodes_of(&set.get_active());

        assert_eq!(active, vec![address(3), address(1), address(2)]);
    }

    // at equal stake a holder comes before a node that holds no spool, whatever their addresses
    #[test]
    fn holder_tie() {
        let set = JoinedSet::new(2);
        set.insert(joined(1, 10), false);
        set.insert(joined(2, 10), false);
        set.insert(joined(8, 10), true);
        set.insert(joined(9, 10), true);

        assert_eq!(nodes_of(&set.get_active()), vec![address(8), address(9)]);
        assert!(set.is_active(address(9)));
        assert!(!set.is_active(address(1)));
        assert_eq!(set.count_active(), 2);

        // The first node past the cap is the lowest address that holds no spool.
        assert!(set.remove(address(8)));
        assert_eq!(nodes_of(&set.get_active()), vec![address(9), address(1)]);
    }

    // a higher stake comes before a holder
    #[test]
    fn stake_over_holder() {
        let set = JoinedSet::new(1);
        set.insert(joined(1, 10), true);
        set.insert(joined(2, 11), false);

        assert_eq!(nodes_of(&set.get_active()), vec![address(2)]);
        assert!(!set.is_active(address(1)));
    }

    // two holders at equal stake go by address, and so do two nodes that hold no spool
    #[test]
    fn tie_by_address() {
        let set = JoinedSet::new(10);
        set.insert(joined(4, 10), false);
        set.insert(joined(6, 10), true);
        set.insert(joined(3, 10), false);
        set.insert(joined(5, 10), true);

        let active = nodes_of(&set.get_active());

        assert_eq!(active, vec![address(5), address(6), address(3), address(4)]);
    }

    // the joins give one order whichever arrives first
    #[test]
    fn arrival_order() {
        let joins = [(joined(1, 10), false), (joined(7, 10), true), (joined(3, 20), false)];
        let forward = JoinedSet::new(2);
        let backward = JoinedSet::new(2);

        for (join, is_holder) in joins {
            forward.insert(join, is_holder);
        }
        for (join, is_holder) in joins.into_iter().rev() {
            backward.insert(join, is_holder);
        }

        assert_eq!(nodes_of(&forward.get_active()), vec![address(3), address(7)]);
        assert_eq!(forward.get_active(), backward.get_active());
    }

    // a node past the cap has joined and is outside the active set
    #[test]
    fn cap_cut() {
        let set = JoinedSet::new(2);
        set.insert(joined(1, 10), false);
        set.insert(joined(2, 30), false);
        set.insert(joined(3, 20), false);

        assert_eq!(nodes_of(&set.get_active()), vec![address(2), address(3)]);
        assert_eq!(set.len(), 3);
        assert_eq!(set.count_active(), 2);
        assert!(set.is_active(address(3)));
        assert!(!set.is_active(address(1)));
        assert!(set.get(address(1)).is_some());
        assert!(!set.is_active(address(9)));
        assert!(set.get(address(9)).is_none());
    }

    // an eviction lets the first node past the cap in
    #[test]
    fn eviction() {
        let set = JoinedSet::new(2);
        set.insert(joined(1, 10), false);
        set.insert(joined(2, 30), false);
        set.insert(joined(3, 20), false);
        set.insert(joined(4, 5), false);

        assert!(set.remove(address(2)));

        assert_eq!(nodes_of(&set.get_active()), vec![address(3), address(1)]);
        assert!(set.get(address(2)).is_none());
        assert!(!set.remove(address(2)));
        assert!(set.remove(address(4)));
        assert_eq!(set.len(), 2);
    }

    // a second join event for a node replaces its stake and its place
    #[test]
    fn rejoin() {
        let set = JoinedSet::new(1);
        set.insert(joined(1, 10), false);
        set.insert(joined(2, 20), false);

        set.insert(joined(1, 30), false);

        assert_eq!(set.len(), 2);
        assert_eq!(nodes_of(&set.get_active()), vec![address(1)]);
        assert_eq!(set.get(address(1)).map(|join| join.stake), Some(TAPE(30)));
        assert!(!set.is_active(address(2)));
    }

    // a copy of the set takes no later join or eviction
    #[test]
    fn copy() {
        let set = JoinedSet::new(2);
        set.insert(joined(1, 10), false);
        assert!(set.remove(address(9)));

        let copy = set.clone();
        set.insert(joined(2, 20), false);
        set.remove(address(1));

        assert_eq!(nodes_of(&copy.get_active()), vec![address(1)]);
        assert_eq!(copy.cap(), 2);
        assert!(copy.is_evicted(address(9)));
        assert!(!copy.is_evicted(address(1)));
        assert_eq!(nodes_of(&set.get_active()), vec![address(2)]);
        assert!(set.is_evicted(address(1)));
    }

    // evicting a node that never joined records it and returns true
    #[test]
    fn evict_unjoined() {
        let set = JoinedSet::new(2);

        assert!(set.remove(address(5)));

        assert!(set.is_evicted(address(5)));
        assert!(set.is_empty());
        assert!(!set.is_evicted(address(6)));
    }

    // evicting a node a second time returns false
    #[test]
    fn evict_twice() {
        let set = JoinedSet::new(2);

        assert!(set.remove(address(5)));
        assert!(!set.remove(address(5)));

        assert!(set.is_evicted(address(5)));
    }

    // evicting a joined node removes it and marks it evicted
    #[test]
    fn removed_is_evicted() {
        let set = JoinedSet::new(2);
        set.insert(joined(1, 10), false);

        assert!(set.remove(address(1)));

        assert!(set.get(address(1)).is_none());
        assert!(!set.is_active(address(1)));
        assert!(set.is_evicted(address(1)));
    }

    // a set with no room has no active node
    #[test]
    fn no_room() {
        let set = JoinedSet::new(0);
        assert!(set.is_empty());

        set.insert(joined(1, 10), false);

        assert!(!set.is_empty());
        assert!(set.get_active().is_empty());
        assert!(!set.is_active(address(1)));
    }

    // joins and evictions in any sequence leave the same active set as a sort and a cut
    #[test]
    fn matches_sort() {
        let cap = 7;
        let set = JoinedSet::new(cap);
        let mut all: HashMap<Address, Joined> = HashMap::new();
        let mut evicted: HashSet<Address> = HashSet::new();
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;

        for _ in 0..STEPS {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let node = ((seed >> 33) % NODES) as u8;
            let stake = (seed >> 20) % 5;
            let is_join = (seed >> 60) % 3 != 0;

            match is_join {
                true => {
                    let join = joined(node, stake);
                    set.insert(join, is_even(join.node));
                    all.insert(join.node, join);
                }
                false => {
                    all.remove(&address(node));
                    let is_new = evicted.insert(address(node));
                    assert_eq!(set.remove(address(node)), is_new);
                }
            }

            let expected = sort_and_cut(all.values().copied().collect(), cap as usize);
            assert_eq!(nodes_of(&set.get_active()), expected);
            assert_eq!(set.len(), all.len());
        }
    }
}
