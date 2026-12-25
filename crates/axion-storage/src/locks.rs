//! Deterministic row/key lock manager for multi-writer coordination.
//!
//! Shared locks allow concurrent readers; exclusive locks conflict with any
//! other holder or waiter. Lock requests are granted through a FIFO wait queue
//! so retry order is deterministic across simulation seeds.

use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    Shared,
    Exclusive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockWaiter {
    pub session: u64,
    pub key: Vec<u8>,
    pub mode: LockMode,
}

#[derive(Debug, Default)]
pub struct KeyLockTable {
    holders: BTreeMap<Vec<u8>, BTreeMap<u64, LockMode>>,
    waiters: VecDeque<LockWaiter>,
}

impl KeyLockTable {
    pub fn new() -> Self {
        Self::default()
    }

    fn compatible(&self, session: u64, key: &[u8], mode: LockMode) -> bool {
        let Some(holders) = self.holders.get(key) else {
            return true;
        };
        match mode {
            LockMode::Shared => holders
                .iter()
                .all(|(holder, held)| *holder == session || *held == LockMode::Shared),
            LockMode::Exclusive => holders
                .iter()
                .all(|(holder, _)| *holder == session),
        }
    }

    /// True when `session` could acquire `mode` on `key` right now (ignoring queue).
    pub fn can_acquire(&self, session: u64, key: &[u8], mode: LockMode) -> bool {
        self.compatible(session, key, mode)
    }

    /// Attempts a non-blocking acquire. Shared-to-exclusive upgrade succeeds only
    /// when no other session holds the key.
    pub fn try_acquire(&mut self, session: u64, key: &[u8], mode: LockMode) -> bool {
        if !self.compatible(session, key, mode) {
            return false;
        }
        let entry = self.holders.entry(key.to_vec()).or_default();
        match entry.get(&session).copied() {
            Some(LockMode::Exclusive) => true,
            Some(LockMode::Shared) if mode == LockMode::Exclusive => {
                entry.insert(session, LockMode::Exclusive);
                true
            }
            Some(LockMode::Shared) => true,
            None => {
                entry.insert(session, mode);
                true
            }
        }
    }

    /// Enqueues a lock request if it cannot be granted immediately. A queued
    /// request is only promoted by `grant_ready` in FIFO order.
    pub fn acquire_or_wait(&mut self, session: u64, key: &[u8], mode: LockMode) -> bool {
        if self.waiters.is_empty() && self.try_acquire(session, key, mode) {
            return true;
        }
        self.waiters.push_back(LockWaiter {
            session,
            key: key.to_vec(),
            mode,
        });
        false
    }

    /// Grants queued requests that are unblocked, in FIFO order.
    pub fn grant_ready(&mut self) -> Vec<LockWaiter> {
        let mut granted = Vec::new();
        while let Some(waiter) = self.waiters.pop_front() {
            if self.try_acquire(waiter.session, &waiter.key, waiter.mode) {
                granted.push(waiter);
            } else {
                self.waiters.push_front(waiter);
                break;
            }
        }
        granted
    }

    pub fn release(&mut self, session: u64, key: &[u8]) -> bool {
        let Some(holders) = self.holders.get_mut(key) else {
            return false;
        };
        let removed = holders.remove(&session).is_some();
        if holders.is_empty() {
            self.holders.remove(key);
        }
        removed
    }

    pub fn release_session(&mut self, session: u64) -> usize {
        let mut released = 0;
        self.holders.retain(|_, holders| {
            if holders.remove(&session).is_some() {
                released += 1;
            }
            !holders.is_empty()
        });
        self.waiters.retain(|waiter| waiter.session != session);
        released
    }

    pub fn holder_count(&self, key: &[u8]) -> usize {
        self.holders.get(key).map_or(0, |h| h.len())
    }

    pub fn waiter_count(&self) -> usize {
        self.waiters.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_exclusive_conflicts_upgrades_and_fifo_queue() {
        let mut table = KeyLockTable::new();
        assert!(table.try_acquire(1, b"k", LockMode::Shared));
        assert!(table.try_acquire(2, b"k", LockMode::Shared));
        assert!(table.can_acquire(3, b"k", LockMode::Shared));
        assert!(!table.try_acquire(2, b"k", LockMode::Exclusive));
        assert!(!table.try_acquire(3, b"k", LockMode::Exclusive));

        // Exclusive waiter queues; second waiter stays behind it even if shared-compatible.
        assert!(!table.acquire_or_wait(3, b"k", LockMode::Exclusive));
        assert!(!table.acquire_or_wait(4, b"k", LockMode::Shared));
        assert_eq!(table.waiter_count(), 2);
        table.release(1, b"k");
        assert!(table.grant_ready().is_empty());
        table.release(2, b"k");
        let granted = table.grant_ready();
        assert_eq!(granted.len(), 1);
        assert_eq!(granted[0].session, 3);
        table.release(3, b"k");
        let granted = table.grant_ready();
        assert_eq!(granted.len(), 1);
        assert_eq!(granted[0].session, 4);
        assert!(table.release(4, b"k"));
        assert_eq!(table.holder_count(b"k"), 0);
    }

    #[test]
    fn release_session_cleans_holders_and_waiters() {
        let mut table = KeyLockTable::new();
        assert!(table.try_acquire(7, b"a", LockMode::Exclusive));
        assert!(table.try_acquire(8, b"b", LockMode::Shared));
        assert!(!table.acquire_or_wait(7, b"b", LockMode::Exclusive));
        assert_eq!(table.release_session(7), 1);
        assert_eq!(table.waiter_count(), 0);
        assert_eq!(table.holder_count(b"a"), 0);
        assert_eq!(table.holder_count(b"b"), 1);
    }
}
