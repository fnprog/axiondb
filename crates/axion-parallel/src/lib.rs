//! Deterministic bounded parallel query execution helpers (`axion-parallel`).
//!
//! This is an optional, `std`-only edge crate for read-only scans, filters, projections,
//! aggregates, join probes, and top-K over in-memory or `Environment`-backed data.
//! It uses `std::thread::scope` for bounded worker fan-out and never requires external
//! dependencies. Kernel crates remain single-threaded and unchanged.
//!
//! Determinism model:
//! - Input length is split into stable, `chunk_size`-aligned `WorkChunk`s independent of
//!   the worker count.
//! - Each chunk is evaluated left-to-right; chunk results are merged in chunk index order.
//! - Task errors therefore surface from the lowest chunk/row index regardless of thread
//!   scheduling, and the first error in input order is returned.
//! - Floating-point aggregate reductions are ordered by chunk index, so a fixed
//!   `ParallelConfig` (including `chunk_size`) always yields bit-identical output for any
//!   `max_threads` and any schedule.

mod agg;
pub mod columnar;
pub mod envdata;
pub mod exec;
pub mod join;
pub mod row;
pub mod topk;
pub mod work;

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axion_hal::IoError;

pub use columnar::{
    par_columnar_aggregate, par_columnar_filter, par_columnar_filter_limit, par_columnar_map,
};
pub use envdata::{read_env_rows, write_env_rows};
pub use exec::{
    par_chunks, par_filter, par_filter_indices, par_filter_indices_limit, par_filter_limit,
    par_filter_map, par_filter_map_limit, par_fold, par_map, par_try_filter_map, par_try_fold,
    par_try_map, par_work,
};
pub use join::{par_hash_join_probe, par_index_join_probe, HashIndex, RowIndex};
pub use row::{
    par_row_aggregate, par_row_filter, par_row_filter_limit, par_row_map, par_row_try_map, Row,
};
pub use topk::par_top_k;
pub use work::{split_work, WorkChunk, WorkPlan};

/// Cooperative cancellation token shared by all workers of one parallel execution.
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    flag: Arc<AtomicBool>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation. Workers stop claiming new chunks at the next boundary.
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

/// Bounded worker configuration.
///
/// `chunk_size` controls the stable work split and is part of the deterministic
/// reduction contract; `max_threads` only bounds parallelism and never changes results.
#[derive(Debug, Clone)]
pub struct ParallelConfig {
    pub max_threads: usize,
    pub chunk_size: usize,
    cancel: Option<CancelToken>,
}

impl Default for ParallelConfig {
    fn default() -> Self {
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(8);
        Self {
            max_threads: threads,
            chunk_size: 1024,
            cancel: None,
        }
    }
}

impl ParallelConfig {
    pub fn new(max_threads: usize, chunk_size: usize) -> Self {
        Self {
            max_threads,
            chunk_size,
            cancel: None,
        }
    }

    pub fn with_max_threads(mut self, max_threads: usize) -> Self {
        self.max_threads = max_threads;
        self
    }

    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    pub fn with_cancel(mut self, token: CancelToken) -> Self {
        self.cancel = Some(token);
        self
    }

    /// Zero threads is treated as one; worker count is also capped by chunk count.
    pub fn effective_max_threads(&self) -> usize {
        self.max_threads.max(1)
    }

    /// Zero chunk size is treated as one.
    pub fn effective_chunk_size(&self) -> usize {
        self.chunk_size.max(1)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
    }
}

/// Error produced by a parallel operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParallelError<E> {
    /// Cancellation was requested before or during execution.
    Cancelled,
    /// A worker panicked; the original panic payload is not propagated.
    WorkerPanicked,
    /// First task error in deterministic input/chunk order.
    Task(E),
    /// Environment I/O error (for example while loading an Environment-backed row table).
    Io(IoError),
}

impl<E> From<IoError> for ParallelError<E> {
    fn from(err: IoError) -> Self {
        Self::Io(err)
    }
}

impl<E: fmt::Display> fmt::Display for ParallelError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParallelError::Cancelled => write!(f, "parallel execution cancelled"),
            ParallelError::WorkerPanicked => write!(f, "parallel worker panicked"),
            ParallelError::Task(err) => write!(f, "parallel task error: {err}"),
            ParallelError::Io(err) => write!(f, "parallel io error: {err}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for ParallelError<E> {}

/// Result alias for parallel execution.
pub type ParallelResult<T, E = std::convert::Infallible> = Result<T, ParallelError<E>>;
