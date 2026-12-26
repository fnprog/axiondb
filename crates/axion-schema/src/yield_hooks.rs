//! Cooperative yield and mid-operation failure injection hooks.
//!
//! Operators call [`check_point`] at deterministic safe boundaries. Tests and
//! adaptive schedulers can install injectors scoped to the current thread to
//! cancel long-running work or reproduce failures between two durable steps.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use axion_hal::{IoError, IoResult};

use crate::types::SchemaError;

/// Descriptor for a deterministic safe boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct YieldPoint {
    pub family: &'static str,
    pub ordinal: u32,
}

/// Decides whether work should yield/cancel at a safe point.
pub trait YieldInjector: Send + Sync {
    fn should_yield(&self, instance_id: u64, selection_key: u64, point: YieldPoint) -> bool;
}

/// Produces a synthetic error at a safe point for deterministic failure tests.
pub trait FailureInjector: Send + Sync {
    fn inject_failure(
        &self,
        instance_id: u64,
        selection_key: u64,
        point: YieldPoint,
    ) -> Option<IoError>;
}

/// Scoped execution hooks installed on the current thread.
#[derive(Clone, Default)]
pub struct ExecutionHooks {
    pub yield_injector: Option<Arc<dyn YieldInjector>>,
    pub failure_injector: Option<Arc<dyn FailureInjector>>,
}

impl std::fmt::Debug for ExecutionHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionHooks")
            .field("has_yield_injector", &self.yield_injector.is_some())
            .field("has_failure_injector", &self.failure_injector.is_some())
            .finish()
    }
}

thread_local! {
    static ACTIVE_HOOKS: RefCell<Option<Rc<ExecutionHooks>>> = const { RefCell::new(None) };
}

/// Runs `f` with `hooks` active on the current thread, restoring previous hooks.
pub fn with_execution_hooks<R>(hooks: Rc<ExecutionHooks>, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<Rc<ExecutionHooks>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            ACTIVE_HOOKS.with(|cell| *cell.borrow_mut() = previous);
        }
    }
    let previous = ACTIVE_HOOKS.with(|cell| cell.borrow_mut().replace(hooks));
    let _restore = Restore(previous);
    f()
}

/// Checks a safe point against active hooks.
///
/// A yield injector cancellation and an injected failure both surface as
/// `IoError::Interrupted`, preserving the existing error/SQLSTATE path.
pub fn check_point(
    instance_id: u64,
    selection_key: u64,
    family: &'static str,
    ordinal: u32,
) -> Result<(), SchemaError> {
    let hooks = ACTIVE_HOOKS.with(|cell| cell.borrow().clone());
    let Some(hooks) = hooks else {
        return Ok(());
    };
    let point = YieldPoint { family, ordinal };
    if let Some(fail) = &hooks.failure_injector {
        if let Some(err) = fail.inject_failure(instance_id, selection_key, point) {
            return Err(SchemaError::Io(err));
        }
    }
    if let Some(y) = &hooks.yield_injector {
        if y.should_yield(instance_id, selection_key, point) {
            return Err(SchemaError::Io(IoError::Interrupted));
        }
    }
    Ok(())
}

/// Convenience helper for row loops: checks every `stride` rows.
#[inline]
pub fn check_rows(
    instance_id: u64,
    selection_key: u64,
    family: &'static str,
    ordinal: u32,
    row_index: usize,
) -> Result<(), SchemaError> {
    if row_index % 64 == 0 {
        check_point(instance_id, selection_key, family, ordinal)?;
    }
    Ok(())
}

/// Collects yield/failure observations for tests.
#[derive(Debug, Default)]
pub struct RecordingInjector {
    pub yield_every: std::sync::atomic::AtomicU64,
    pub counter: std::sync::atomic::AtomicU64,
    pub yield_calls: std::sync::atomic::AtomicU64,
    pub failure_after: std::sync::atomic::AtomicU64,
}

impl RecordingInjector {
    pub fn new(yield_every: u64, failure_after: u64) -> Self {
        Self {
            yield_every: std::sync::atomic::AtomicU64::new(yield_every),
            failure_after: std::sync::atomic::AtomicU64::new(failure_after),
            ..Self::default()
        }
    }

    fn next(&self) -> u64 {
        self.counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }
}

impl YieldInjector for RecordingInjector {
    fn should_yield(&self, _: u64, _: u64, _: YieldPoint) -> bool {
        self.yield_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let every = self.yield_every.load(std::sync::atomic::Ordering::SeqCst);
        every != 0 && self.next() % every == every - 1
    }
}

impl FailureInjector for RecordingInjector {
    fn inject_failure(&self, _: u64, _: u64, _: YieldPoint) -> Option<IoError> {
        let after = self.failure_after.load(std::sync::atomic::Ordering::SeqCst);
        if after == 0 {
            return None;
        }
        if self.next() + 1 == after {
            Some(IoError::Interrupted)
        } else {
            None
        }
    }
}

/// Wrapper allowing one recording injector to serve both roles in tests.
#[derive(Debug, Clone)]
pub struct RecordingHooks {
    pub inner: Arc<RecordingInjector>,
}

impl RecordingHooks {
    pub fn new(yield_every: u64, failure_after: u64) -> Rc<Self> {
        Rc::new(Self {
            inner: Arc::new(RecordingInjector::new(yield_every, failure_after)),
        })
    }

    pub fn as_hooks(self: &Rc<Self>) -> Rc<ExecutionHooks> {
        let shared = Arc::new((**self).clone());
        Rc::new(ExecutionHooks {
            yield_injector: Some(shared.clone()),
            failure_injector: Some(shared),
        })
    }
}

impl YieldInjector for RecordingHooks {
    fn should_yield(&self, i: u64, s: u64, p: YieldPoint) -> bool {
        self.inner.should_yield(i, s, p)
    }
}

impl FailureInjector for RecordingHooks {
    fn inject_failure(&self, i: u64, s: u64, p: YieldPoint) -> Option<IoError> {
        self.inner.inject_failure(i, s, p)
    }
}

/// Convenience for callers that only need an `IoResult` check.
pub fn check_point_io(
    instance_id: u64,
    selection_key: u64,
    family: &'static str,
    ordinal: u32,
) -> IoResult<()> {
    match check_point(instance_id, selection_key, family, ordinal) {
        Ok(()) => Ok(()),
        Err(SchemaError::Io(err)) => Err(err),
        Err(other) => Err(IoError::Other(other.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yield_and_failure_injectors_are_scoped() {
        let hooks = RecordingHooks::new(2, 0);
        let scoped = hooks.as_hooks();
        with_execution_hooks(scoped, || {
            assert!(check_point(1, 2, "scan", 0).is_ok());
            assert!(matches!(
                check_point(1, 2, "scan", 0),
                Err(SchemaError::Io(IoError::Interrupted))
            ));
        });
        assert!(check_point(1, 2, "scan", 0).is_ok());
    }

    #[test]
    fn failure_injector_fires_at_exact_count() {
        let hooks = RecordingHooks::new(0, 3);
        let scoped = hooks.as_hooks();
        with_execution_hooks(scoped, || {
            assert!(check_point(1, 1, "write", 0).is_ok());
            assert!(check_point(1, 1, "write", 0).is_ok());
            assert!(matches!(
                check_point(1, 1, "write", 0),
                Err(SchemaError::Io(IoError::Interrupted))
            ));
        });
    }
}
