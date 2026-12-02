//! The standby pool of one epoch, indexed by live spool and by standby node

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tape_core::types::SpoolIndex;
use tape_crypto::Address;

/// The standby votes that landed in one epoch, keyed by its live spools
///
/// The pool is shared: it changes behind `&self`, and every holder of the same
/// `Arc` reads the change.
#[derive(Debug, Default)]
pub struct StandbyPool {
    entries: Mutex<PoolEntries>,
}

impl StandbyPool {
    /// Build an empty standby pool
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a landed standby vote for one live spool. True when the pair is new.
    pub fn insert(&self, standby: Address, spool: SpoolIndex) -> bool {
        self.lock().insert(standby, spool)
    }

    /// List the standbys voted for `spool`, in address order
    pub fn standbys_for_spool(&self, spool: SpoolIndex) -> Vec<Address> {
        let entries = self.lock();
        match entries.by_spool.get(&spool) {
            Some(standbys) => standbys.iter().copied().collect(),
            None => Vec::new(),
        }
    }

    /// List the live spools voted for `standby`, in spool order
    pub fn spools_for_standby(&self, standby: Address) -> Vec<SpoolIndex> {
        let entries = self.lock();
        match entries.by_standby.get(&standby) {
            Some(spools) => spools.iter().copied().collect(),
            None => Vec::new(),
        }
    }

    /// True when no standby vote has landed
    pub fn is_empty(&self) -> bool {
        self.lock().by_spool.is_empty()
    }

    // No call panics while it holds the lock, so a poisoned lock still guards
    // a consistent pair of maps.
    fn lock(&self) -> MutexGuard<'_, PoolEntries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Clone for StandbyPool {
    /// Copy the pool as it stands. A later change to either one leaves the
    /// other as it was.
    fn clone(&self) -> Self {
        Self {
            entries: Mutex::new(self.lock().clone()),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct PoolEntries {
    by_spool: HashMap<SpoolIndex, BTreeSet<Address>>,
    by_standby: HashMap<Address, BTreeSet<SpoolIndex>>,
}

impl PoolEntries {
    fn insert(&mut self, standby: Address, spool: SpoolIndex) -> bool {
        let is_new = self.by_spool.entry(spool).or_default().insert(standby);
        if is_new {
            self.by_standby.entry(standby).or_default().insert(spool);
        }
        is_new
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(byte: u8) -> Address {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        Address::new(bytes)
    }

    // inserting the same standby and spool pair twice reports new only once
    #[test]
    fn repeat_adds_nothing() {
        let pool = StandbyPool::new();
        let standby = address(1);
        let spool = SpoolIndex(3);

        assert!(pool.is_empty());
        assert!(pool.insert(standby, spool));
        assert!(!pool.insert(standby, spool));

        assert!(!pool.is_empty());
        assert_eq!(pool.standbys_for_spool(spool), vec![standby]);
        assert_eq!(pool.spools_for_standby(standby), vec![spool]);
    }

    // one standby voted for two spools and two standbys voted for one spool both read sorted
    #[test]
    fn two_spools() {
        let pool = StandbyPool::new();
        let first = address(1);
        let second = address(2);

        assert!(pool.insert(second, SpoolIndex(7)));
        assert!(pool.insert(first, SpoolIndex(7)));
        assert!(pool.insert(first, SpoolIndex(2)));

        assert_eq!(pool.standbys_for_spool(SpoolIndex(7)), vec![first, second]);
        assert_eq!(pool.standbys_for_spool(SpoolIndex(2)), vec![first]);
        assert!(pool.standbys_for_spool(SpoolIndex(9)).is_empty());
        assert_eq!(pool.spools_for_standby(first), vec![SpoolIndex(2), SpoolIndex(7)]);
        assert_eq!(pool.spools_for_standby(second), vec![SpoolIndex(7)]);
        assert!(pool.spools_for_standby(address(9)).is_empty());
    }
}
