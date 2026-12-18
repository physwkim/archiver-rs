//! The locks on PVs' stored files.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::OwnedMutexGuard;

use crate::storage::plainpb::pv_name_to_key;

type PvLock = Arc<tokio::sync::Mutex<()>>;

/// One lock per PV, by its storage key, taken by every ETL move and reap
/// and every mgmt change to the PV's stored files: one of them works on a
/// PV's files at a time anywhere in the ETL chain, and a PV that is busy,
/// or stuck on a dead mount, holds up no other PV. A key leaves the map
/// once nobody holds or waits on its lock.
#[derive(Clone, Default)]
pub struct PvFileLocks(Arc<Mutex<HashMap<String, PvLock>>>);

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
        let (key, lock) = self.entry(pv);
        let guard = lock.clone().lock_owned().await;
        self.held(key, lock, guard)
    }

    /// `pv`'s files, unless something else works on them now.
    pub fn try_lock(&self, pv: &str) -> Option<PvFilesHeld> {
        let (key, lock) = self.entry(pv);
        let guard = lock.clone().try_lock_owned().ok()?;
        Some(self.held(key, lock, guard))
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

    fn entry(&self, pv: &str) -> (String, PvLock) {
        let key = pv_name_to_key(pv);
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let lock = map.entry(key.clone()).or_default().clone();
        (key, lock)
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
        self.0.lock().unwrap().len()
    }
}

impl Drop for PvFilesHeld {
    fn drop(&mut self) {
        let mut map = self.locks.0.lock().unwrap_or_else(|e| e.into_inner());
        drop(self.guard.take());
        // Only the map's and this one: nobody holds or waits on it. A new
        // caller clones from the map under the map's lock, held here.
        if Arc::strong_count(&self.lock) == 2 {
            map.remove(&self.key);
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
        assert!(locks.try_lock("SIM:A").is_none());
        assert!(locks.try_lock("SIM:B").is_some());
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
        assert!(locks.try_lock("SIM:A").is_none());
        drop(next);
        assert_eq!(locks.keys(), 0);
        assert!(locks.try_lock("SIM:A").is_some());
    }

    #[tokio::test]
    async fn names_of_one_key_share_its_lock() {
        let locks = PvFileLocks::default();
        assert_eq!(pv_name_to_key("SIM:A-B"), pv_name_to_key("SIM:A:B"));
        let _held = locks.lock("SIM:A-B").await;
        assert!(locks.try_lock("SIM:A:B").is_none());
    }
}
