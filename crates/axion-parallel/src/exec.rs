//! Bounded scoped-thread executor and ordered generic parallel collection helpers.

use std::convert::Infallible;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{ParallelConfig, ParallelError, ParallelResult, WorkChunk, WorkPlan};

/// Executes `f` over stable work chunks covering `0..total` on at most
/// `cfg.max_threads` scoped workers, returning chunk results in chunk index order.
///
/// Chunks are claimed in increasing index order with an atomic counter. Workers never
/// mutate shared accumulators; each returns its own chunk results and the caller merges
/// them in index order. If `f` returns an error in multiple chunks, the error from the
/// lowest chunk index wins, independent of thread scheduling.
pub fn par_work<R, E, F>(total: usize, cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<R>, E>
where
    R: Send,
    E: Send,
    F: Fn(WorkChunk) -> Result<R, E> + Sync,
{
    let plan = WorkPlan::new(total, cfg.effective_chunk_size());
    if cfg.is_cancelled() {
        return Err(ParallelError::Cancelled);
    }
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    let chunks = plan.chunks();
    let workers = cfg.effective_max_threads().min(chunks.len());

    if workers <= 1 {
        let mut out = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            if cfg.is_cancelled() {
                return Err(ParallelError::Cancelled);
            }
            match catch_unwind(AssertUnwindSafe(|| f(*chunk))) {
                Ok(Ok(value)) => out.push(value),
                Ok(Err(err)) => {
                    return if cfg.is_cancelled() {
                        Err(ParallelError::Cancelled)
                    } else {
                        Err(ParallelError::Task(err))
                    };
                }
                Err(_) => {
                    return if cfg.is_cancelled() {
                        Err(ParallelError::Cancelled)
                    } else {
                        Err(ParallelError::WorkerPanicked)
                    };
                }
            }
        }
        if cfg.is_cancelled() {
            return Err(ParallelError::Cancelled);
        }
        return Ok(out);
    }

    let next = AtomicUsize::new(0);
    let worker_outputs = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let next = &next;
            let chunks = chunks;
            let f = &f;
            let cfg = cfg;
            handles.push(scope.spawn(move || {
                let mut local: Vec<(usize, Result<R, E>)> = Vec::new();
                loop {
                    if cfg.is_cancelled() {
                        break;
                    }
                    let idx = next.fetch_add(1, Ordering::Relaxed);
                    let Some(chunk) = chunks.get(idx) else {
                        break;
                    };
                    match catch_unwind(AssertUnwindSafe(|| f(*chunk))) {
                        Ok(result) => local.push((idx, result)),
                        Err(_) => return (local, true),
                    }
                }
                (local, false)
            }));
        }
        handles
            .into_iter()
            .map(|handle| handle.join())
            .collect::<Vec<_>>()
    });

    if cfg.is_cancelled() {
        return Err(ParallelError::Cancelled);
    }
    let mut per_chunk: Vec<Option<Result<R, E>>> = (0..chunks.len()).map(|_| None).collect();
    let mut any_panicked = false;
    for joined in worker_outputs {
        match joined {
            Ok((local, panicked)) => {
                any_panicked |= panicked;
                for (idx, result) in local {
                    per_chunk[idx] = Some(result);
                }
            }
            Err(_) => any_panicked = true,
        }
    }
    if any_panicked {
        return Err(ParallelError::WorkerPanicked);
    }
    let mut out = Vec::with_capacity(chunks.len());
    for slot in per_chunk {
        match slot {
            Some(Ok(value)) => out.push(value),
            Some(Err(err)) => return Err(ParallelError::Task(err)),
            None => return Err(ParallelError::Cancelled),
        }
    }
    Ok(out)
}

/// Evaluates `f(chunk_slice, chunk)` over stable chunks of `data` and returns results in
/// chunk order. See [`par_work`] for the determinism and error-ordering contract.
pub fn par_chunks<T, R, E, F>(data: &[T], cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<R>, E>
where
    T: Sync,
    R: Send,
    E: Send,
    F: Fn(&[T], WorkChunk) -> Result<R, E> + Sync,
{
    par_work(data.len(), cfg, |chunk| f(chunk.slice(data), chunk))
}

/// Ordered parallel map. Output element `i` always corresponds to input element `i`.
pub fn par_map<T, U, F>(data: &[T], cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<U>>
where
    T: Sync,
    U: Send,
    F: Fn(&T) -> U + Sync,
{
    let parts: Vec<Vec<U>> = par_chunks(data, cfg, |slice, _| {
        Ok::<Vec<U>, Infallible>(slice.iter().map(|item| f(item)).collect())
    })?;
    Ok(parts.into_iter().flatten().collect())
}

/// Ordered fallible parallel map. The error from the lowest input index is returned.
pub fn par_try_map<T, U, E, F>(data: &[T], cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<U>, E>
where
    T: Sync,
    U: Send,
    E: Send,
    F: Fn(&T) -> Result<U, E> + Sync,
{
    let parts: Vec<Vec<U>> = par_chunks(data, cfg, |slice, _| {
        let mut out = Vec::with_capacity(slice.len());
        for item in slice {
            out.push(f(item)?);
        }
        Ok(out)
    })?;
    Ok(parts.into_iter().flatten().collect())
}

/// Returns matching input indices in ascending source order.
pub fn par_filter_indices<T, F>(
    data: &[T],
    cfg: &ParallelConfig,
    pred: F,
) -> ParallelResult<Vec<usize>>
where
    T: Sync,
    F: Fn(&T) -> bool + Sync,
{
    par_filter_indices_limit(data, cfg, pred, None)
}

/// Returns at most `limit` matching input indices in ascending source order.
pub fn par_filter_indices_limit<T, F>(
    data: &[T],
    cfg: &ParallelConfig,
    pred: F,
    limit: Option<usize>,
) -> ParallelResult<Vec<usize>>
where
    T: Sync,
    F: Fn(&T) -> bool + Sync,
{
    if limit == Some(0) {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let parts: Vec<Vec<usize>> = par_chunks(data, cfg, |slice, chunk| {
        let mut out = Vec::new();
        for (offset, item) in slice.iter().enumerate() {
            if pred(item) {
                out.push(chunk.start + offset);
                if limit.is_some_and(|l| out.len() >= l) {
                    break;
                }
            }
        }
        Ok::<Vec<usize>, Infallible>(out)
    })?;
    let mut out: Vec<usize> = parts.into_iter().flatten().collect();
    if let Some(limit) = limit {
        out.truncate(limit);
    }
    Ok(out)
}

/// Ordered parallel filter, cloning matching elements.
pub fn par_filter<T, F>(data: &[T], cfg: &ParallelConfig, pred: F) -> ParallelResult<Vec<T>>
where
    T: Clone + Sync,
    F: Fn(&T) -> bool + Sync,
{
    let indices = par_filter_indices(data, cfg, pred)?;
    Ok(indices.into_iter().map(|i| data[i].clone()).collect())
}

/// Ordered parallel filter with an optional output limit.
pub fn par_filter_limit<T, F>(
    data: &[T],
    cfg: &ParallelConfig,
    pred: F,
    limit: Option<usize>,
) -> ParallelResult<Vec<T>>
where
    T: Clone + Sync,
    F: Fn(&T) -> bool + Sync,
{
    let indices = par_filter_indices_limit(data, cfg, pred, limit)?;
    Ok(indices.into_iter().map(|i| data[i].clone()).collect())
}

/// Ordered parallel filter-map without an output limit.
pub fn par_filter_map<T, U, F>(data: &[T], cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<U>>
where
    T: Sync,
    U: Send,
    F: Fn(&T) -> Option<U> + Sync,
{
    par_filter_map_limit(data, cfg, f, None)
}

/// Ordered parallel filter-map with at most `limit` output elements.
pub fn par_filter_map_limit<T, U, F>(
    data: &[T],
    cfg: &ParallelConfig,
    f: F,
    limit: Option<usize>,
) -> ParallelResult<Vec<U>>
where
    T: Sync,
    U: Send,
    F: Fn(&T) -> Option<U> + Sync,
{
    if limit == Some(0) {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let parts: Vec<Vec<U>> = par_chunks(data, cfg, |slice, _| {
        let mut out = Vec::new();
        for item in slice {
            if let Some(value) = f(item) {
                out.push(value);
                if limit.is_some_and(|l| out.len() >= l) {
                    break;
                }
            }
        }
        Ok::<Vec<U>, Infallible>(out)
    })?;
    let mut out: Vec<U> = parts.into_iter().flatten().collect();
    if let Some(limit) = limit {
        out.truncate(limit);
    }
    Ok(out)
}

/// Ordered fallible filter-map. The error from the lowest input index is returned.
pub fn par_try_filter_map<T, U, E, F>(
    data: &[T],
    cfg: &ParallelConfig,
    f: F,
) -> ParallelResult<Vec<U>, E>
where
    T: Sync,
    U: Send,
    E: Send,
    F: Fn(&T) -> Result<Option<U>, E> + Sync,
{
    let parts: Vec<Vec<U>> = par_chunks(data, cfg, |slice, _| {
        let mut out = Vec::new();
        for item in slice {
            if let Some(value) = f(item)? {
                out.push(value);
            }
        }
        Ok(out)
    })?;
    Ok(parts.into_iter().flatten().collect())
}

/// Deterministic parallel fold: each chunk folds left-to-right from `init()`, then chunk
/// accumulators are combined in chunk order with `combine`.
pub fn par_try_fold<T, A, E, Init, Fold, Combine>(
    data: &[T],
    cfg: &ParallelConfig,
    init: Init,
    fold: Fold,
    combine: Combine,
) -> ParallelResult<A, E>
where
    T: Sync,
    A: Send,
    E: Send,
    Init: Fn() -> A + Sync,
    Fold: Fn(A, &T) -> Result<A, E> + Sync,
    Combine: Fn(A, A) -> A + Sync,
{
    let parts: Vec<A> = par_chunks(data, cfg, |slice, _| {
        let mut acc = init();
        for item in slice {
            acc = fold(acc, item)?;
        }
        Ok(acc)
    })?;
    let mut iter = parts.into_iter();
    let Some(mut acc) = iter.next() else {
        return Ok(init());
    };
    for part in iter {
        acc = combine(acc, part);
    }
    Ok(acc)
}

/// Infallible deterministic parallel fold. See [`par_try_fold`].
pub fn par_fold<T, A, Init, Fold, Combine>(
    data: &[T],
    cfg: &ParallelConfig,
    init: Init,
    fold: Fold,
    combine: Combine,
) -> ParallelResult<A>
where
    T: Sync,
    A: Send,
    Init: Fn() -> A + Sync,
    Fold: Fn(A, &T) -> A + Sync,
    Combine: Fn(A, A) -> A + Sync,
{
    par_try_fold(
        data,
        cfg,
        init,
        |acc, item| Ok::<A, Infallible>(fold(acc, item)),
        combine,
    )
}
