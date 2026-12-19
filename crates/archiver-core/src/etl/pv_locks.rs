//! The locks on PVs' stored files.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, OwnedMutexGuard};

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
    by_key: HashMap<String, Key>,
    holds: u64,
}

#[derive(Default)]
struct Key {
    lock: PvLock,
    /// Wakes the bounded waits on the key when its holder is left running.
    left: Arc<Notify>,
    holder: Option<Holder>,
}

struct Holder {
    hold: u64,
    left_running: bool,
}

/// A PV's files, held until this drops.
pub struct PvFilesHeld {
    locks: PvFileLocks,
    key: String,
    lock: PvLock,
    hold: u64,
    guard: Option<OwnedMutexGuard<()>>,
}

/// Names one hold of a PV's files, to record that its work was left
/// running.
pub struct HoldMark {
    locks: PvFileLocks,
    key: String,
    hold: u64,
}

impl PvFileLocks {
    /// Waits until nothing else works on `pv`'s files.
    pub async fn lock(&self, pv: &str) -> PvFilesHeld {
        let (key, lock, _) = self.entry(pv);
        let guard = lock.clone().lock_owned().await;
        self.held(key, lock, guard)
    }

    /// `pv`'s files, waiting up to `wait` for whatever works on them now;
    /// `None` once that passes, or as soon as that work is left running.
    pub async fn lock_within(&self, pv: &str, wait: Duration) -> Option<PvFilesHeld> {
        let (key, lock, left) = self.entry(pv);
        let left_marked = left.notified();
        tokio::pin!(left_marked);
        // Before the holder is read, so a mark after it wakes this wait.
        left_marked.as_mut().enable();
        let guard = match lock.clone().try_lock_owned() {
            Ok(guard) => Some(guard),
            Err(_) if self.left_running(&key) => None,
            Err(_) => tokio::select! {
                got = tokio::time::timeout(wait, lock.clone().lock_owned()) => got.ok(),
                () = &mut left_marked => None,
            },
        };
        match guard {
            Some(guard) => Some(self.held(key, lock, guard)),
            None => {
                self.forget_unused(&key, lock);
                None
            }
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

    fn entry(&self, pv: &str) -> (String, PvLock, Arc<Notify>) {
        let key = pv_name_to_key(pv);
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entry = locks.by_key.entry(key.clone()).or_default();
        let (lock, left) = (entry.lock.clone(), entry.left.clone());
        (key, lock, left)
    }

    fn left_running(&self, key: &str) -> bool {
        let locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        locks
            .by_key
            .get(key)
            .and_then(|entry| entry.holder.as_ref())
            .is_some_and(|holder| holder.left_running)
    }

    /// Drops a caller's share of a lock it did not get, and the key with
    /// it when nobody else holds or waits on it.
    fn forget_unused(&self, key: &str, lock: PvLock) {
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        drop(lock);
        if locks
            .by_key
            .get(key)
            .is_some_and(|entry| Arc::strong_count(&entry.lock) == 1)
        {
            locks.by_key.remove(key);
        }
    }

    fn held(&self, key: String, lock: PvLock, guard: OwnedMutexGuard<()>) -> PvFilesHeld {
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        locks.holds += 1;
        let hold = locks.holds;
        // The caller's share of the lock keeps the key in the map.
        if let Some(entry) = locks.by_key.get_mut(&key) {
            entry.holder = Some(Holder {
                hold,
                left_running: false,
            });
        }
        PvFilesHeld {
            locks: self.clone(),
            key,
            lock,
            hold,
            guard: Some(guard),
        }
    }

    #[cfg(test)]
    fn keys(&self) -> usize {
        self.0.lock().unwrap().by_key.len()
    }
}

impl PvFilesHeld {
    /// A name for this hold, which outlives it.
    pub fn mark(&self) -> HoldMark {
        HoldMark {
            locks: self.locks.clone(),
            key: self.key.clone(),
            hold: self.hold,
        }
    }
}

impl HoldMark {
    /// Records that this hold's work was left running, until the hold
    /// ends: the bounded waits on its files give up, now and until then.
    /// A hold that has ended records nothing.
    pub fn left_running(&self) {
        let mut locks = self.locks.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = locks.by_key.get_mut(&self.key) else {
            return;
        };
        if let Some(holder) = entry.holder.as_mut()
            && holder.hold == self.hold
        {
            holder.left_running = true;
            entry.left.notify_waiters();
        }
    }
}

impl Drop for PvFilesHeld {
    fn drop(&mut self) {
        let mut locks = self.locks.0.lock().unwrap_or_else(|e| e.into_inner());
        drop(self.guard.take());
        if let Some(entry) = locks.by_key.get_mut(&self.key) {
            if entry
                .holder
                .as_ref()
                .is_some_and(|holder| holder.hold == self.hold)
            {
                entry.holder = None;
            }
            // Only the map's and this one: nobody holds or waits on it. A
            // new caller clones from the map under the map's lock, held
            // here.
            if Arc::strong_count(&self.lock) == 2 {
                locks.by_key.remove(&self.key);
            }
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
        held.mark().left_running();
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
    }

    /// A wait already on a PV's files gives up once their holder is left
    /// running, not at the end of its bound.
    #[tokio::test]
    async fn a_wait_gives_up_when_the_holder_is_left_running() {
        let locks = PvFileLocks::default();
        let held = locks.lock("SIM:A").await;
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move { locks.lock_within("SIM:A", Duration::from_secs(3600)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        held.mark().left_running();
        let gave_up = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("woken by the mark")
            .unwrap();
        assert!(gave_up.is_none());
    }

    /// A mark of a hold that has ended records nothing on the next one.
    #[tokio::test]
    async fn a_mark_names_its_own_hold() {
        let locks = PvFileLocks::default();
        let held = locks.lock("SIM:A").await;
        let mark = held.mark();
        drop(held);
        let next = locks.lock("SIM:A").await;
        mark.left_running();
        let waiter = tokio::spawn({
            let locks = locks.clone();
            async move { locks.lock_within("SIM:A", Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(next);
        assert!(
            waiter.await.unwrap().is_some(),
            "waited for the next holder"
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
