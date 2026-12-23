//! Deterministic parallel hash/index join probes with stable output ordering.
//!
//! Indexes are built deterministically in row order. Probing never depends on hash-map
//! iteration order: lookup buckets store build row indices in ascending build order, and
//! probes are emitted in ascending probe index order followed by ascending build index.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::hash::Hash;

use axion_schema::Value;

use crate::row::Row;
use crate::{par_work, ParallelConfig, ParallelResult};

/// Multi-map hash index from keys to build row indices, preserving build order per key.
#[derive(Debug, Clone)]
pub struct HashIndex<K> {
    buckets: HashMap<K, Vec<usize>>,
    entries: usize,
}

impl<K: Eq + Hash> Default for HashIndex<K> {
    fn default() -> Self {
        Self {
            buckets: HashMap::new(),
            entries: 0,
        }
    }
}

impl<K: Eq + Hash> HashIndex<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds an index from keys in build-row order.
    pub fn build<I: IntoIterator<Item = K>>(keys: I) -> Self {
        let mut index = Self::new();
        for (row_idx, key) in keys.into_iter().enumerate() {
            index.insert(key, row_idx);
        }
        index
    }

    /// Builds an index from a key slice in build-row order.
    pub fn from_slice(keys: &[K]) -> Self
    where
        K: Clone,
    {
        Self::build(keys.iter().cloned())
    }

    pub fn insert(&mut self, key: K, build_row: usize) {
        self.buckets.entry(key).or_default().push(build_row);
        self.entries += 1;
    }

    /// Returns matching build row indices in ascending build order.
    pub fn probe(&self, key: &K) -> &[usize] {
        self.buckets.get(key).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn key_count(&self) -> usize {
        self.buckets.len()
    }

    /// Total number of indexed build rows (including duplicate keys).
    pub fn len(&self) -> usize {
        self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }
}

/// Parallel hash join probe returning `(probe_idx, build_idx)` pairs ordered by probe
/// index and then by build index.
pub fn par_hash_join_probe<K>(
    index: &HashIndex<K>,
    probe_keys: &[K],
    cfg: &ParallelConfig,
) -> ParallelResult<Vec<(usize, usize)>>
where
    K: Eq + Hash + Sync,
{
    let parts: Vec<Vec<(usize, usize)>> = par_work(probe_keys.len(), cfg, |chunk| {
        let mut out = Vec::new();
        for probe_idx in chunk.range() {
            for &build_idx in index.probe(&probe_keys[probe_idx]) {
                out.push((probe_idx, build_idx));
            }
        }
        Ok::<Vec<(usize, usize)>, Infallible>(out)
    })?;
    Ok(parts.into_iter().flatten().collect())
}

/// Ordered multi-map index over a row column. NULL keys are not indexed (SQL equijoin
/// semantics: NULL never matches NULL). Non-NULL keys use `Value`'s deterministic total
/// order.
#[derive(Debug, Clone, Default)]
pub struct RowIndex {
    by_key: BTreeMap<Value, Vec<usize>>,
    entries: usize,
}

impl RowIndex {
    /// Builds an index on `key_col` in row order. Rows without that column or with a
    /// NULL key are skipped.
    pub fn build(rows: &[Row], key_col: usize) -> Self {
        let mut index = Self::default();
        for (row_idx, row) in rows.iter().enumerate() {
            if let Some(key) = row.get(key_col) {
                if !key.is_null() {
                    index.by_key.entry(key.clone()).or_default().push(row_idx);
                    index.entries += 1;
                }
            }
        }
        index
    }

    /// Returns matching build row indices in ascending build order.
    pub fn probe(&self, key: &Value) -> &[usize] {
        if key.is_null() {
            &[]
        } else {
            self.by_key.get(key).map(Vec::as_slice).unwrap_or(&[])
        }
    }

    pub fn key_count(&self) -> usize {
        self.by_key.len()
    }

    /// Total number of indexed non-NULL rows (including duplicate keys).
    pub fn len(&self) -> usize {
        self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }
}

/// Parallel index join probe over `probe_rows[key_col]`, returning `(probe_idx, build_idx)`
/// pairs ordered by probe index and then by build index. NULL or missing probe keys
/// produce no matches.
pub fn par_index_join_probe(
    index: &RowIndex,
    probe_rows: &[Row],
    key_col: usize,
    cfg: &ParallelConfig,
) -> ParallelResult<Vec<(usize, usize)>> {
    let parts: Vec<Vec<(usize, usize)>> = par_work(probe_rows.len(), cfg, |chunk| {
        let mut out = Vec::new();
        for probe_idx in chunk.range() {
            if let Some(key) = probe_rows[probe_idx].get(key_col) {
                for &build_idx in index.probe(key) {
                    out.push((probe_idx, build_idx));
                }
            }
        }
        Ok::<Vec<(usize, usize)>, Infallible>(out)
    })?;
    Ok(parts.into_iter().flatten().collect())
}
