//! Precomputed value->docs bitset index for attribute filters.

use std::collections::BTreeMap;
use std::ops::Bound;

use axion_schema::Value;

use crate::types::{geo_value_matches, Document, Filter};

/// Fixed-length deterministic bitset over document slots.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Bitset {
    words: Vec<u64>,
    len: usize,
}

impl Bitset {
    pub fn new(len: usize) -> Self {
        Self {
            words: vec![0u64; len.div_ceil(64)],
            len,
        }
    }

    pub fn all(len: usize) -> Self {
        let mut bits = Self::new(len);
        for word in &mut bits.words {
            *word = u64::MAX;
        }
        bits.mask_tail();
        bits
    }

    fn mask_tail(&mut self) {
        let rem = self.len % 64;
        if rem != 0 {
            if let Some(last) = self.words.last_mut() {
                *last &= (1u64 << rem) - 1;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    pub fn set(&mut self, idx: usize) {
        if idx < self.len {
            self.words[idx / 64] |= 1u64 << (idx % 64);
        }
    }

    pub fn clear(&mut self, idx: usize) {
        if idx < self.len {
            self.words[idx / 64] &= !(1u64 << (idx % 64));
        }
    }

    pub fn contains(&self, idx: usize) -> bool {
        idx < self.len && (self.words[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    pub fn count(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    pub fn union(&self, other: &Self) -> Self {
        let len = self.len.max(other.len);
        let mut out = Self::new(len);
        for i in 0..out.words.len() {
            let a = self.words.get(i).copied().unwrap_or(0);
            let b = other.words.get(i).copied().unwrap_or(0);
            out.words[i] = a | b;
        }
        out.mask_tail();
        out
    }

    pub fn intersect(&self, other: &Self) -> Self {
        let len = self.len.min(other.len);
        let mut out = Self::new(len);
        for i in 0..out.words.len() {
            out.words[i] = self.words[i] & other.words[i];
        }
        out.mask_tail();
        out
    }

    pub fn difference(&self, other: &Self) -> Self {
        let mut out = Self::new(self.len);
        for i in 0..out.words.len() {
            let b = other.words.get(i).copied().unwrap_or(0);
            out.words[i] = self.words[i] & !b;
        }
        out.mask_tail();
        out
    }

    pub fn complement(&self) -> Self {
        let mut out = Self::all(self.len);
        out = out.difference(self);
        out
    }

    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.words.iter().enumerate().flat_map(|(word_idx, word)| {
            let mut bits = *word;
            let base = word_idx * 64;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let tz = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(base + tz)
            })
        })
    }

    pub fn is_subset_of(&self, other: &Self) -> bool {
        self.words.iter().enumerate().all(|(i, w)| {
            let o = other.words.get(i).copied().unwrap_or(0);
            (*w & !o) == 0
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct ColumnIndex {
    values: BTreeMap<Value, Bitset>,
    present: Bitset,
}

/// Immutable per-rebuild filter index mapping attribute predicates to doc bitsets.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BitmapFilterIndex {
    ids: Vec<String>,
    columns: BTreeMap<String, ColumnIndex>,
}

impl BitmapFilterIndex {
    pub fn build(docs: &BTreeMap<String, Document>) -> Self {
        let ids: Vec<String> = docs.keys().cloned().collect();
        let len = ids.len();
        let mut columns: BTreeMap<String, ColumnIndex> = BTreeMap::new();
        for (pos, (_, doc)) in docs.iter().enumerate() {
            for (column, value) in &doc.attributes {
                let col = columns.entry(column.clone()).or_insert_with(|| {
                    ColumnIndex {
                        values: BTreeMap::new(),
                        present: Bitset::new(len),
                    }
                });
                col.present.set(pos);
                col.values
                    .entry(value.clone())
                    .or_insert_with(|| Bitset::new(len))
                    .set(pos);
            }
        }
        Self { ids, columns }
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn doc_ids(&self) -> &[String] {
        &self.ids
    }

    pub fn id_position(&self, id: &str) -> Option<usize> {
        self.ids.binary_search_by(|probe| probe.as_str().cmp(id)).ok()
    }

    pub fn evaluate(&self, filter: &Filter) -> Bitset {
        let len = self.ids.len();
        match filter {
            Filter::Eq(column, value) => self
                .columns
                .get(column)
                .and_then(|col| col.values.get(value))
                .cloned()
                .unwrap_or_else(|| Bitset::new(len)),
            Filter::Ne(column, value) => {
                let Some(col) = self.columns.get(column) else {
                    return Bitset::new(len);
                };
                let equal = col
                    .values
                    .get(value)
                    .cloned()
                    .unwrap_or_else(|| Bitset::new(len));
                col.present.difference(&equal)
            }
            Filter::Lt(column, value) => self.range_bitset(column, Bound::Unbounded, Bound::Excluded(value.clone())),
            Filter::Le(column, value) => self.range_bitset(column, Bound::Unbounded, Bound::Included(value.clone())),
            Filter::Gt(column, value) => self.range_bitset(column, Bound::Excluded(value.clone()), Bound::Unbounded),
            Filter::Ge(column, value) => self.range_bitset(column, Bound::Included(value.clone()), Bound::Unbounded),
            Filter::In(column, values) => {
                let mut out = Bitset::new(len);
                if let Some(col) = self.columns.get(column) {
                    for value in values {
                        if let Some(bits) = col.values.get(value) {
                            out = out.union(bits);
                        }
                    }
                }
                out
            }
            Filter::GeoRadius { column, .. } | Filter::GeoBoundingBox { column, .. } => {
                let mut out = Bitset::new(len);
                if let Some(col) = self.columns.get(column) {
                    for (value, bits) in &col.values {
                        if geo_value_matches(filter, value) {
                            out = out.union(bits);
                        }
                    }
                }
                out
            }
            Filter::And(filters) => {
                let mut out = Bitset::all(len);
                for f in filters {
                    out = out.intersect(&self.evaluate(f));
                }
                out
            }
            Filter::Or(filters) => {
                let mut out = Bitset::new(len);
                for f in filters {
                    out = out.union(&self.evaluate(f));
                }
                out
            }
            Filter::Not(filter) => self.evaluate(filter).complement(),
        }
    }

    fn range_bitset(&self, column: &str, start: Bound<Value>, end: Bound<Value>) -> Bitset {
        let len = self.ids.len();
        let mut out = Bitset::new(len);
        let Some(col) = self.columns.get(column) else {
            return out;
        };
        for (_, bits) in col.values.range((start, end)) {
            out = out.union(bits);
        }
        out
    }

    pub fn matching_ids(&self, filter: &Filter) -> Vec<String> {
        let bits = self.evaluate(filter);
        bits.iter()
            .filter_map(|pos| self.ids.get(pos).cloned())
            .collect()
    }
}
