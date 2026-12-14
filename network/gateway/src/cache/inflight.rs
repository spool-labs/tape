use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;

use super::error::GatewayCacheError;
use super::state::SliceCacheKey;

type EntryMap = HashMap<SliceCacheKey, Arc<watch::Sender<()>>>;

#[derive(Debug, Default)]
pub struct InflightFetches {
    entries: Mutex<EntryMap>,
}

pub enum InflightSlot<'a> {
    Leader(InflightGuard<'a>),
    Waiter(watch::Receiver<()>),
}

/// Removes an in-flight entry and wakes all waiters when dropped,
/// ensuring cancellation or panic never leaves a key poisoned.
pub struct InflightGuard<'a> {
    inflight: &'a InflightFetches,
    key: SliceCacheKey,
    done: Option<Arc<watch::Sender<()>>>,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        let Some(done) = self.done.take() else {
            return;
        };
        // Remove the map entry before releasing the mutex and dropping `done`,
        // so any woken waiter sees the slot cleared immediately.
        let removed = self.inflight.entries.lock().ok().and_then(|mut entries| {
            let is_same = entries
                .get(&self.key)
                .is_some_and(|current| Arc::ptr_eq(current, &done));
            is_same.then(|| entries.remove(&self.key)).flatten()
        });
        drop(removed);
        drop(done);
    }
}

impl InflightFetches {
    pub fn len(&self) -> Result<usize, GatewayCacheError> {
        Ok(self.lock()?.len())
    }

    pub fn join_or_start_fetch(
        &self,
        key: SliceCacheKey,
    ) -> Result<InflightSlot<'_>, GatewayCacheError> {
        let mut entries = self.lock()?;
        if let Some(done) = entries.get(&key) {
            return Ok(InflightSlot::Waiter(done.subscribe()));
        }

        let (done, _) = watch::channel(());
        let done = Arc::new(done);
        entries.insert(key, done.clone());
        Ok(InflightSlot::Leader(InflightGuard {
            inflight: self,
            key,
            done: Some(done),
        }))
    }

    fn lock(&self) -> Result<MutexGuard<'_, EntryMap>, GatewayCacheError> {
        self.entries
            .lock()
            .map_err(|_| GatewayCacheError::State("in-flight cache lock poisoned".into()))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tape_core::types::SpoolIndex;
    use tape_crypto::address::Address;

    use super::*;

    fn test_key() -> SliceCacheKey {
        SliceCacheKey::new(SpoolIndex(3), Address::new([1u8; 32]))
    }

    #[tokio::test]
    async fn dropping_leader_clears_entry_and_wakes_waiter() {
        let inflight = InflightFetches::default();
        let key = test_key();

        let leader = match inflight.join_or_start_fetch(key).unwrap() {
            InflightSlot::Leader(guard) => guard,
            InflightSlot::Waiter(_) => panic!("first caller must be leader"),
        };
        let mut waiter = match inflight.join_or_start_fetch(key).unwrap() {
            InflightSlot::Waiter(rx) => rx,
            InflightSlot::Leader(_) => panic!("second caller must be waiter"),
        };
        assert_eq!(inflight.len().unwrap(), 1);

        let waited = tokio::spawn(async move {
            let _ = waiter.changed().await;
        });
        tokio::task::yield_now().await;

        drop(leader);
        assert_eq!(inflight.len().unwrap(), 0);
        tokio::time::timeout(Duration::from_millis(500), waited)
            .await
            .expect("waiter should wake immediately on leader drop")
            .expect("waiter task");

        let next_leader = inflight.join_or_start_fetch(key).unwrap();
        assert!(matches!(next_leader, InflightSlot::Leader(_)));
    }

    #[tokio::test]
    async fn leader_finishing_before_waiter_polls_does_not_lose_wakeup() {
        let inflight = InflightFetches::default();
        let key = test_key();

        let leader = match inflight.join_or_start_fetch(key).unwrap() {
            InflightSlot::Leader(guard) => guard,
            InflightSlot::Waiter(_) => panic!("first caller must be leader"),
        };
        let mut waiter = match inflight.join_or_start_fetch(key).unwrap() {
            InflightSlot::Waiter(rx) => rx,
            InflightSlot::Leader(_) => panic!("second caller must be waiter"),
        };

        // Leader finishes before the waiter ever calls `changed().await`.
        drop(leader);
        assert_eq!(inflight.len().unwrap(), 0);

        tokio::time::timeout(Duration::from_millis(500), waiter.changed())
            .await
            .expect("waiter must not miss wakeup when leader finished before poll")
            .expect_err("watch channel closes when leader drops");
    }
}
