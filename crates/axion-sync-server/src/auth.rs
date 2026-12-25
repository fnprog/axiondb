//! Bounded failed-authentication rate limiter for the sync listener.

use std::collections::BTreeMap;
use std::sync::Mutex;

const MAX_TRACKED: usize = 4096;

#[derive(Debug, Clone, Copy, Default)]
struct FailureState {
    window_start: u64,
    failures: u32,
    locked_until: u64,
}

#[derive(Debug)]
pub(crate) struct SyncAuthLimiter {
    max_failures: usize,
    window_secs: u64,
    lockout_secs: u64,
    state: Mutex<BTreeMap<String, FailureState>>,
}

impl SyncAuthLimiter {
    pub(crate) fn new(max_failures: usize, window_secs: u64, lockout_secs: u64) -> Self {
        Self {
            max_failures,
            window_secs: window_secs.max(1),
            lockout_secs: lockout_secs.max(1),
            state: Mutex::new(BTreeMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, FailureState>> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn retry_after(&self, key: &str, now: u64) -> Option<u64> {
        if self.max_failures == 0 {
            return None;
        }
        let mut state = self.lock();
        let entry = state.get(key).copied()?;
        if entry.locked_until > now {
            return Some(entry.locked_until.saturating_sub(now));
        }
        if now.saturating_sub(entry.window_start) >= self.window_secs {
            state.remove(key);
        }
        None
    }

    pub(crate) fn record_failure(&self, key: &str, now: u64) -> Option<u64> {
        if self.max_failures == 0 {
            return None;
        }
        let mut state = self.lock();
        if state.len() >= MAX_TRACKED && !state.contains_key(key) {
            state.retain(|_, entry| {
                entry.locked_until > now
                    || now.saturating_sub(entry.window_start) < self.window_secs
            });
            if state.len() >= MAX_TRACKED {
                state.clear();
            }
        }
        let entry = state.entry(key.to_string()).or_default();
        if entry.locked_until > now {
            return Some(entry.locked_until.saturating_sub(now));
        }
        if entry.failures == 0 || now.saturating_sub(entry.window_start) >= self.window_secs {
            entry.window_start = now;
            entry.failures = 0;
        }
        entry.failures = entry.failures.saturating_add(1);
        if entry.failures as usize >= self.max_failures {
            entry.failures = 0;
            entry.window_start = now;
            entry.locked_until = now.saturating_add(self.lockout_secs);
            Some(self.lockout_secs)
        } else {
            None
        }
    }

    pub(crate) fn record_success(&self, key: &str) {
        if self.max_failures == 0 {
            return;
        }
        self.lock().remove(key);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limiter_locks_resets_and_bounds_state() {
        let limiter = SyncAuthLimiter::new(3, 60, 20);
        assert_eq!(limiter.retry_after("peer", 100), None);
        assert_eq!(limiter.record_failure("peer", 100), None);
        assert_eq!(limiter.record_failure("peer", 101), None);
        assert_eq!(limiter.record_failure("peer", 102), Some(20));
        assert_eq!(limiter.retry_after("peer", 110), Some(12));
        assert_eq!(limiter.record_failure("peer", 110), Some(12));
        assert_eq!(limiter.retry_after("peer", 123), None);
        assert_eq!(limiter.record_failure("peer", 123), None);
        limiter.record_success("peer");
        assert_eq!(limiter.retry_after("peer", 123), None);
        assert_eq!(limiter.record_failure("peer", 200), None);

        let disabled = SyncAuthLimiter::new(0, 60, 20);
        for i in 0..100 {
            assert_eq!(disabled.record_failure("peer", i), None);
        }
        assert_eq!(disabled.retry_after("peer", 1), None);

        let bounded = SyncAuthLimiter::new(2, 60, 20);
        for i in 0..(MAX_TRACKED + 100) {
            bounded.record_failure(&format!("peer-{i}"), 1000);
        }
        assert!(bounded.len() <= MAX_TRACKED);
    }
}
