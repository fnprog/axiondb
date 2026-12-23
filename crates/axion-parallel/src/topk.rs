//! Deterministic parallel top-K selection with stable input-order tie-breaking.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::convert::Infallible;

use crate::{par_chunks, ParallelConfig, ParallelError, ParallelResult};

struct HeapEntry<'a, T, F> {
    idx: usize,
    value: T,
    ord: &'a F,
}

fn compare<T, F>(ord: &F, a_idx: usize, a: &T, b_idx: usize, b: &T) -> Ordering
where
    F: Fn(&T, &T) -> Ordering,
{
    ord(a, b).then_with(|| a_idx.cmp(&b_idx))
}

impl<T, F> HeapEntry<'_, T, F>
where
    F: Fn(&T, &T) -> Ordering,
{
    fn compare(&self, other: &Self) -> Ordering {
        compare(self.ord, self.idx, &self.value, other.idx, &other.value)
    }
}

impl<T, F> PartialEq for HeapEntry<'_, T, F>
where
    F: Fn(&T, &T) -> Ordering,
{
    fn eq(&self, other: &Self) -> bool {
        self.compare(other) == Ordering::Equal
    }
}

impl<T, F> Eq for HeapEntry<'_, T, F> where F: Fn(&T, &T) -> Ordering {}

impl<T, F> PartialOrd for HeapEntry<'_, T, F>
where
    F: Fn(&T, &T) -> Ordering,
{
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T, F> Ord for HeapEntry<'_, T, F>
where
    F: Fn(&T, &T) -> Ordering,
{
    fn cmp(&self, other: &Self) -> Ordering {
        self.compare(other)
    }
}

fn chunk_top_k<T, F>(slice: &[T], start: usize, k: usize, ord: &F) -> Vec<(usize, T)>
where
    T: Clone,
    F: Fn(&T, &T) -> Ordering,
{
    if k == 0 || slice.is_empty() {
        return Vec::new();
    }
    let mut heap: BinaryHeap<HeapEntry<'_, T, F>> = BinaryHeap::with_capacity(k.min(slice.len()));
    for (offset, item) in slice.iter().enumerate() {
        let idx = start + offset;
        if heap.len() < k {
            heap.push(HeapEntry {
                idx,
                value: item.clone(),
                ord,
            });
        } else if let Some(worst) = heap.peek() {
            let candidate = ord(item, &worst.value).then_with(|| idx.cmp(&worst.idx));
            if candidate == Ordering::Less {
                heap.pop();
                heap.push(HeapEntry {
                    idx,
                    value: item.clone(),
                    ord,
                });
            }
        }
    }
    let mut entries = heap.into_vec();
    entries.sort();
    entries
        .into_iter()
        .map(|entry| (entry.idx, entry.value))
        .collect()
}

/// Returns the `k` smallest elements of `data` according to `cmp`, in ascending order.
///
/// Ties are resolved by original input index, so equal elements keep input order and
/// results are identical across thread counts, schedules, and chunk sizes. Pass a
/// reversed comparator for largest-K. `k == 0` or empty input yields an empty vector.
pub fn par_top_k<T, F>(data: &[T], cfg: &ParallelConfig, k: usize, cmp: F) -> ParallelResult<Vec<T>>
where
    T: Clone + Send + Sync,
    F: Fn(&T, &T) -> Ordering + Sync,
{
    if k == 0 {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let ord = &cmp;
    let parts: Vec<Vec<(usize, T)>> = par_chunks(data, cfg, |slice, chunk| {
        Ok::<Vec<(usize, T)>, Infallible>(chunk_top_k(slice, chunk.start, k, ord))
    })?;
    let mut all: Vec<(usize, T)> = parts.into_iter().flatten().collect();
    all.sort_by(|a, b| cmp(&a.1, &b.1).then_with(|| a.0.cmp(&b.0)));
    all.truncate(k);
    Ok(all.into_iter().map(|(_, value)| value).collect())
}
