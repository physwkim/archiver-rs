//! The locks on PVs' stored files.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::OwnedMutexGuard;

use crate::storage::plainpb::pv_name_to_key;

type PvLock = Arc<tokio::sync::Mutex<()>>;

/// One lock per PV, by its storage key, taken by every ETL move and reap
/// and every mgmt change to the PV's stored files: one of them works on a
/// PV's files at a time anywhere in the ETL chain, and a PV that is busy,
/// or stuck on a dead mount, holds up no other PV. A key leaves the map
/// once nobody holds or waits on its lock.
#[derive(Clone, Default)]
pub struct PvFileLocks(Arc<Mutex<Locks>>);

#[derive(Default)]
struct Locks {
    by_key: HashMap<String, PvLock>,
    /// Keys whose holder was left running, its work hung.
    left_running: HashSet<String>,
}

/// A PV's files, held until this drops.
pub struct PvFilesHeld {
    locks: PvFileLocks,
    key: String,
    lock: PvLock,
    guard: Option<OwnedMutexGuard<()>>,
}

impl PvFileLocks {
    /// Waits until nothing else works on `pv`'s files.
    pub async fn lock(&self, pv: &str) -> PvFilesHeld {
        let (key, lock, _) = self.entry(pv);
        let guard = lock.clone().lock_owned().await;
        self.held(key, lock, guard)
    }

    /// `pv`'s files, waiting up to `wait` for whatever works on them now;
    /// `None` once that passes, or at once when that work was left
    /// running.
    pub async fn lock_within(&self, pv: &str, wait: Duration) -> Option<PvFilesHeld> {
        let (key, lock, left_running) = self.entry(pv);
        let guard = match lock.clone().try_lock_owned() {
            Ok(guard) => Some(guard),
            Err(_) if left_running => None,
            Err(_) => tokio::time::timeout(wait, lock.clone().lock_owned())
                .await
                .ok(),
        };
        match guard {
            Some(guard) => Some(self.held(key, lock, guard)),
            None => {
                self.forget_unused(&key, lock);
                None
            }
        }
    }

    /// Records that the work now holding `pv`'s files was left running,
    /// until that hold ends. A free lock records nothing: the work ended.
    pub fn mark_left_running(&self, pv: &str) {
        let key = pv_name_to_key(pv);
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if locks
            .by_key
            .get(&key)
            .is_some_and(|lock| lock.try_lock().is_err())
        {
            locks.left_running.insert(key);
        }
    }

    /// Every one of `pvs`' files, taken in key order so that two callers
    /// never each wait on what the other holds.
    pub async fn lock_all(&self, pvs: &[&str]) -> Vec<PvFilesHeld> {
        let mut keyed: Vec<(String, &str)> =
            pvs.iter().map(|pv| (pv_name_to_key(pv), *pv)).collect();
        keyed.sort();
        keyed.dedup_by(|a, b| a.0 == b.0);
        let mut held = Vec::with_capacity(keyed.len());
        for (_, pv) in keyed {
            held.push(self.lock(pv).await);
        }
        held
    }

    /// Whether `other` is this same set of locks.
    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn entry(&self, pv: &str) -> (String, PvLock, bool) {
        let key = pv_name_to_key(pv);
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let lock = locks.by_key.entry(key.clone()).or_default().clone();
        let left_running = locks.left_running.contains(&key);
        (key, lock, left_running)
    }

    /// Drops a caller's share of a lock it did not get, and the key with
    /// it when nobody else holds or waits on it.
    fn forget_unused(&self, key: &str, lock: PvLock) {
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        drop(lock);
        if locks
            .by_key
            .get(key)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            locks.by_key.remove(key);
        }
    }

    fn held(&self, key: String, lock: PvLock, guard: OwnedMutexGuard<()>) -> PvFilesHeld {
        PvFilesHeld {
            locks: self.clone(),
            key,
            lock,
            guard: Some(guard),
        }
    }

    #[cfg(test)]
    fn keys(&self) -> usize {
        self.0.lock().unwrap().by_key.len()
    }
}

impl Drop for PvFilesHeld {
    fn drop(&mut self) {
        let mut locks = self.locks.0.lock().unwrap_or_else(|e| e.into_inner());
        drop(self.guard.take());
        locks.left_running.remove(&self.key);
        // Only the map's and this one: nobody holds or waits on it. A new
        // caller clones from the map under the map's lock, held here.
        if Arc::strong_count(&self.lock) == 2 {
            locks.by_key.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_held_pv_holds_up_no_other_pv() {
        let locks = PvFileLocks::default();
        let _a = locks.lock("SIM:A").await;
        assert!(locks.lock_within("SIM:A", Duration::ZERO).await.is_none());
        assert!(locks.lock_within("SIM:B", Duration::ZERO).await.is_some());
        tokio::time::timeout(Duration::from_secs(1), locks.lock("SIM:B"))
            .await
            .expect("another PV's lock is free");
    }

    #[tokio::test]
    async fn a_pv_is_forgotten_once_nobody_holds_or_waits_on_it() {
        let locks = PvFileLocks::default();
        let held = locks.lock("SIM:A").await;
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move { locks.lock("SIM:A").await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(held);
        let next = waiter.await.unwrap();
        assert_eq!(locks.keys(), 1, "kept while the waiter holds it");
        assert!(locks.lock_within("SIM:A", Duration::ZERO).await.is_none());
        drop(next);
        assert_eq!(locks.keys(), 0);
        assert!(locks.lock_within("SIM:A", Duration::ZERO).await.is_some());
    }

    /// A wait for a PV's files ends when they are freed, gives up after
    /// its bound, and does not start when their holder was left running;
    /// a key nobody holds or waits on is forgotten either way.
    #[tokio::test]
    async fn a_bounded_wait_gives_up_on_a_pv_left_running() {
        let locks = PvFileLocks::default();
        let held = locks.lock("SIM:A").await;
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move { locks.lock_within("SIM:A", Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(held);
        let held = waiter.await.unwrap().expect("freed within the wait");

        let gave_up = locks.lock_within("SIM:A", Duration::from_millis(50)).await;
        assert!(gave_up.is_none());
        locks.mark_left_running("SIM:A");
        let at_once = tokio::time::timeout(
            Duration::from_secs(1),
            locks.lock_within("SIM:A", Duration::from_secs(3600)),
        )
        .await
        .expect("no wait on work left running");
        assert!(at_once.is_none());

        drop(held);
        assert_eq!(locks.keys(), 0);
        // The mark ends with the hold: a wait on the next holder waits.
        let next = locks.lock("SIM:A").await;
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move { locks.lock_within("SIM:A", Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(next);
        let again = waiter.await.unwrap();
        assert!(again.is_some(), "waited for the next holder");
        drop(again);
        locks.mark_left_running("SIM:A");
        assert!(
            locks.lock_within("SIM:A", Duration::ZERO).await.is_some(),
            "a free PV is never marked"
        );
    }

    #[tokio::test]
    async fn names_of_one_key_share_its_lock() {
        let locks = PvFileLocks::default();
        assert_eq!(pv_name_to_key("SIM:A-B"), pv_name_to_key("SIM:A:B"));
        let _held = locks.lock("SIM:A-B").await;
        assert!(locks.lock_within("SIM:A:B", Duration::ZERO).await.is_none());
    }
}
