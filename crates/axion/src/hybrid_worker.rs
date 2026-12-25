//! Optional bounded background/ticker materializer for `HybridTable` (edge/facade layer).
//!
//! The kernel `axion-hybrid` APIs remain synchronous and deterministic. This facade worker
//! is opt-in, owns no unbounded queue, runs at most one tick at a time, backs off
//! exponentially on errors, records metrics, and supports `start`/`stop`/`drain` with a
//! restartable target. Tick scheduling is wall-clock based, so it lives only in the edge
//! facade, never in deterministic kernel crates.

use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_hal::Environment;
use axion_hybrid::{HybridTable, ProjectionStatus};

/// One materializer tick result reported by a target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MaterializeOutcome {
    /// The target observed a stale/missing projection state.
    pub stale: bool,
    /// The tick performed a refresh/repair.
    pub refreshed: bool,
}

/// A background-materializable target. Implementations must be single-threaded relative to
/// their own state; the worker invokes one tick at a time.
pub trait MaterializeTarget: Send + 'static {
    fn tick(&mut self) -> Result<MaterializeOutcome, String>;
}

impl<E: Environment + Send + 'static> MaterializeTarget for Arc<Mutex<HybridTable<E>>>
where
    <E as Environment>::File: Send,
{
    fn tick(&mut self) -> Result<MaterializeOutcome, String> {
        let mut table = self
            .lock()
            .map_err(|_| "hybrid table mutex poisoned".to_string())?;
        let status = table.projection_status().map_err(|err| err.to_string())?;
        match status {
            ProjectionStatus::Fresh { .. } | ProjectionStatus::Missing => {
                Ok(MaterializeOutcome::default())
            }
            ProjectionStatus::Stale(_) => {
                let refreshed = table.refresh_if_due().map_err(|err| err.to_string())?;
                Ok(MaterializeOutcome {
                    stale: true,
                    refreshed,
                })
            }
        }
    }
}

/// Worker scheduling configuration. `interval` is clamped to at least 1ms and error backoff
/// is bounded by `max_backoff`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HybridWorkerConfig {
    pub interval: Duration,
    pub max_backoff: Duration,
}

impl Default for HybridWorkerConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_millis(50),
            max_backoff: Duration::from_secs(1),
        }
    }
}

impl HybridWorkerConfig {
    pub fn new(interval: Duration, max_backoff: Duration) -> Self {
        Self {
            interval,
            max_backoff,
        }
    }

    pub fn interval(&self) -> Duration {
        self.interval.max(Duration::from_millis(1))
    }

    pub fn max_backoff(&self) -> Duration {
        self.max_backoff.max(self.interval())
    }

    fn delay_for(&self, consecutive_errors: u32) -> Duration {
        if consecutive_errors == 0 {
            return self.interval();
        }
        let exponent = consecutive_errors.min(16);
        let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
        self.interval()
            .saturating_mul(factor)
            .min(self.max_backoff())
    }
}

/// Cumulative worker metrics (bounded; `last_error` is truncated).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HybridWorkerMetrics {
    pub ticks: u64,
    pub refreshes: u64,
    pub stale_detections: u64,
    pub errors: u64,
    pub consecutive_errors: u32,
    pub last_error: Option<String>,
    pub running: bool,
}

#[derive(Debug, Default)]
struct WorkerState {
    stop: bool,
    running: bool,
    in_flight: bool,
}

struct WorkerShared {
    state: Mutex<WorkerState>,
    cv: Condvar,
    metrics: Mutex<HybridWorkerMetrics>,
}

/// Restartable, bounded background materializer with stop/drain lifecycle.
pub struct HybridMaterializer {
    config: HybridWorkerConfig,
    target: Option<Box<dyn MaterializeTarget>>,
    shared: Arc<WorkerShared>,
    handle: Option<JoinHandle<Box<dyn MaterializeTarget>>>,
}

impl HybridMaterializer {
    /// Creates a materializer around any `MaterializeTarget`. The worker is not started.
    pub fn new<T: MaterializeTarget>(target: T, config: HybridWorkerConfig) -> Self {
        Self {
            config,
            target: Some(Box::new(target)),
            shared: Arc::new(WorkerShared {
                state: Mutex::new(WorkerState::default()),
                cv: Condvar::new(),
                metrics: Mutex::new(HybridWorkerMetrics::default()),
            }),
            handle: None,
        }
    }

    /// Convenience constructor for a shared `HybridTable` target.
    pub fn for_table<E: Environment + Send + 'static>(
        table: Arc<Mutex<HybridTable<E>>>,
        config: HybridWorkerConfig,
    ) -> Self
    where
        <E as Environment>::File: Send,
    {
        Self::new(table, config)
    }

    pub fn config(&self) -> &HybridWorkerConfig {
        &self.config
    }

    pub fn is_running(&self) -> bool {
        self.handle.is_some()
    }

    pub fn metrics(&self) -> HybridWorkerMetrics {
        self.shared
            .metrics
            .lock()
            .map(|m| m.clone())
            .unwrap_or(HybridWorkerMetrics {
                errors: 1,
                last_error: Some("worker metrics mutex poisoned".to_string()),
                running: self.handle.is_some(),
                ..HybridWorkerMetrics::default()
            })
    }

    /// Starts the background ticker. Returns `false` if already running; fails if stopped
    /// state/target is unavailable or the OS refuses to spawn the bounded worker thread.
    pub fn start(&mut self) -> Result<bool, String> {
        if self.handle.is_some() {
            return Ok(false);
        }
        let Some(target) = self.target.take() else {
            return Err("hybrid materializer has no target".to_string());
        };
        {
            let mut state = self
                .shared
                .state
                .lock()
                .map_err(|_| "materializer state mutex poisoned".to_string())?;
            state.stop = false;
            state.in_flight = false;
            state.running = true;
            if let Ok(mut metrics) = self.shared.metrics.lock() {
                metrics.running = true;
                metrics.consecutive_errors = 0;
                metrics.last_error = None;
            }
        }
        let shared = Arc::clone(&self.shared);
        let config = self.config.clone();
        let spawned = thread::Builder::new()
            .name("axion-hybrid-materializer".to_string())
            .spawn(move || run_worker(target, shared, config));
        match spawned {
            Ok(handle) => {
                self.handle = Some(handle);
                Ok(true)
            }
            Err(err) => {
                if let Ok(mut state) = self.shared.state.lock() {
                    state.running = false;
                }
                if let Ok(mut metrics) = self.shared.metrics.lock() {
                    metrics.running = false;
                }
                Err(format!("failed to spawn materializer thread: {err}"))
            }
        }
    }

    /// Requests stop and waits for the in-flight tick to finish (bounded by one tick),
    /// joining the worker thread and recovering the target for a future restart.
    pub fn stop(&mut self) -> Result<(), String> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        if let Ok(mut state) = self.shared.state.lock() {
            state.stop = true;
            self.shared.cv.notify_all();
        }
        match handle.join() {
            Ok(target) => {
                self.target = Some(target);
                if let Ok(mut state) = self.shared.state.lock() {
                    state.running = false;
                    state.in_flight = false;
                    state.stop = false;
                }
                if let Ok(mut metrics) = self.shared.metrics.lock() {
                    metrics.running = false;
                }
                Ok(())
            }
            Err(_) => {
                if let Ok(mut state) = self.shared.state.lock() {
                    state.running = false;
                    state.in_flight = false;
                }
                if let Ok(mut metrics) = self.shared.metrics.lock() {
                    metrics.running = false;
                }
                Err("materializer worker thread panicked".to_string())
            }
        }
    }

    /// Waits up to `timeout` for any in-flight tick to finish without stopping the worker.
    /// Returns `true` when no tick is in flight.
    pub fn drain(&self, timeout: Duration) -> bool {
        let mut state = match self.shared.state.lock() {
            Ok(state) => state,
            Err(_) => return false,
        };
        if !state.in_flight {
            return true;
        }
        let deadline = std::time::Instant::now() + timeout;
        while state.in_flight {
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, _) = match self.shared.cv.wait_timeout(state, remaining) {
                Ok(pair) => pair,
                Err(_) => return false,
            };
            state = guard;
        }
        true
    }
}

impl Drop for HybridMaterializer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn run_worker(
    mut target: Box<dyn MaterializeTarget>,
    shared: Arc<WorkerShared>,
    config: HybridWorkerConfig,
) -> Box<dyn MaterializeTarget> {
    let mut consecutive_errors = 0u32;
    loop {
        {
            let state = match shared.state.lock() {
                Ok(state) => state,
                Err(_) => break,
            };
            if state.stop {
                break;
            }
        }
        {
            let mut state = match shared.state.lock() {
                Ok(state) => state,
                Err(_) => break,
            };
            if state.stop {
                break;
            }
            state.in_flight = true;
        }
        let outcome = target.tick();
        {
            if let Ok(mut state) = shared.state.lock() {
                state.in_flight = false;
                shared.cv.notify_all();
            }
            if let Ok(mut metrics) = shared.metrics.lock() {
                metrics.ticks = metrics.ticks.saturating_add(1);
                match outcome {
                    Ok(outcome) => {
                        if outcome.stale {
                            metrics.stale_detections = metrics.stale_detections.saturating_add(1);
                        }
                        if outcome.refreshed {
                            metrics.refreshes = metrics.refreshes.saturating_add(1);
                        }
                        consecutive_errors = 0;
                        metrics.consecutive_errors = 0;
                    }
                    Err(err) => {
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        metrics.errors = metrics.errors.saturating_add(1);
                        metrics.consecutive_errors = consecutive_errors;
                        let bounded: String = err.chars().take(256).collect();
                        metrics.last_error = Some(bounded);
                    }
                }
            }
        }
        // Wait for the next interval/backoff or wakeup on stop.
        let delay = config.delay_for(consecutive_errors);
        let mut state = match shared.state.lock() {
            Ok(state) => state,
            Err(_) => break,
        };
        if state.stop {
            break;
        }
        let (guard, _) = match shared.cv.wait_timeout(state, delay) {
            Ok(pair) => pair,
            Err(_) => break,
        };
        state = guard;
        if state.stop {
            break;
        }
        drop(state);
    }
    {
        if let Ok(mut state) = shared.state.lock() {
            state.running = false;
            state.in_flight = false;
        }
        if let Ok(mut metrics) = shared.metrics.lock() {
            metrics.running = false;
        }
    }
    target
}
