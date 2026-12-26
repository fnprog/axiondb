//! Z-set delta primitives for incremental materialized-view maintenance.
//!
//! Rows are keyed by canonical encoded bytes; weights are signed multiplicities
//! (insertions positive, retractions negative). `diff` produces the minimal
//! consolidated delta between two view states, which maintenance operators
//! consume instead of rebuilding a second SQL evaluator.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::codec::encode_row;
use crate::types::{SchemaError, Value};

/// One compiled delta operator in a materialized-view maintenance pipeline.
pub type DeltaFilterFn =
    Arc<dyn Fn(&[Value]) -> Result<bool, SchemaError> + Send + Sync>;
pub type DeltaProjectFn =
    Arc<dyn Fn(&[Value]) -> Result<Vec<Value>, SchemaError> + Send + Sync>;

#[derive(Clone)]
enum DeltaOperator {
    Filter(DeltaFilterFn),
    Project(DeltaProjectFn),
}

/// Compiled delta/z-set maintenance pipeline for a view shape.
///
/// The SQL planner compiles supported view shapes into these closures once per
/// DML statement; incremental updates then transform only base-table deltas
/// instead of invoking the full SQL evaluator for the whole view.
#[derive(Clone, Default)]
pub struct CompiledDeltaPlan {
    operators: Vec<DeltaOperator>,
}

impl std::fmt::Debug for CompiledDeltaPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledDeltaPlan")
            .field("operators", &self.operators.len())
            .finish()
    }
}

impl CompiledDeltaPlan {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.operators.is_empty()
    }

    pub fn filter(
        mut self,
        predicate: impl Fn(&[Value]) -> Result<bool, SchemaError> + Send + Sync + 'static,
    ) -> Self {
        self.operators.push(DeltaOperator::Filter(Arc::new(predicate)));
        self
    }

    pub fn project(
        mut self,
        projection: impl Fn(&[Value]) -> Result<Vec<Value>, SchemaError> + Send + Sync + 'static,
    ) -> Self {
        self.operators.push(DeltaOperator::Project(Arc::new(projection)));
        self
    }

    /// Applies the compiled operators to a consolidated z-set delta.
    /// Filtering preserves positive/negative weights; projection consolidates
    /// duplicate projected rows into a single z-set entry.
    pub fn apply(&self, delta: &[(Vec<Value>, i64)]) -> Result<Vec<(Vec<Value>, i64)>, SchemaError> {
        let mut current: Vec<(Vec<Value>, i64)> = delta.to_vec();
        for op in &self.operators {
            match op {
                DeltaOperator::Filter(predicate) => {
                    let mut kept = Vec::with_capacity(current.len());
                    for (row, weight) in current {
                        if predicate(&row)? {
                            kept.push((row, weight));
                        }
                    }
                    current = kept;
                }
                DeltaOperator::Project(projection) => {
                    let mut consolidated = ZSet::new();
                    for (row, weight) in current {
                        let projected = projection(&row)?;
                        consolidated.add(projected, weight);
                    }
                    current = consolidated.entries();
                }
            }
        }
        Ok(current)
    }
}

/// Consolidated weighted multiset of rows.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ZSet {
    entries: BTreeMap<Vec<u8>, (Vec<Value>, i64)>,
}

impl ZSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_rows(rows: &[Vec<Value>]) -> Self {
        let mut out = Self::new();
        for row in rows {
            out.add(row.clone(), 1);
        }
        out
    }

    /// Adds `weight` to a row, removing entries whose consolidated weight is zero.
    pub fn add(&mut self, row: Vec<Value>, weight: i64) {
        if weight == 0 {
            return;
        }
        let key = encode_row(&row);
        let entry = self.entries.entry(key).or_insert_with(|| (row, 0));
        entry.1 += weight;
        if entry.1 == 0 {
            let key = encode_row(&entry.0);
            self.entries.remove(&key);
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn weight_of(&self, row: &[Value]) -> i64 {
        self.entries
            .get(&encode_row(row))
            .map_or(0, |(_, weight)| *weight)
    }

    /// Returns consolidated `(row, signed_weight)` entries.
    pub fn entries(&self) -> Vec<(Vec<Value>, i64)> {
        self.entries
            .values()
            .map(|(row, weight)| (row.clone(), *weight))
            .collect()
    }

    /// Expands weights into a deterministic row vector ordered by encoded key.
    pub fn rows(&self) -> Vec<Vec<Value>> {
        let mut out = Vec::new();
        for (row, weight) in self.entries.values() {
            if *weight > 0 {
                for _ in 0..*weight {
                    out.push(row.clone());
                }
            }
        }
        out
    }

    /// Returns the consolidated delta `new - self` as `(row, signed_weight)`.
    pub fn diff(&self, new: &ZSet) -> Vec<(Vec<Value>, i64)> {
        let mut delta = ZSet::new();
        for (key, (row, weight)) in &self.entries {
            delta.entries.insert(key.clone(), (row.clone(), -*weight));
        }
        for (key, (row, weight)) in &new.entries {
            let entry = delta
                .entries
                .entry(key.clone())
                .or_insert_with(|| (row.clone(), 0));
            entry.1 += *weight;
        }
        delta
            .entries
            .into_values()
            .filter(|(_, weight)| *weight != 0)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;

    #[test]
    fn zset_consolidates_and_diffs() {
        let old = ZSet::from_rows(&[
            vec![Value::Int(1)],
            vec![Value::Int(1)],
            vec![Value::Int(2)],
        ]);
        let new = ZSet::from_rows(&[vec![Value::Int(1)], vec![Value::Int(3)]]);
        let mut delta = old.diff(&new);
        delta.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            delta,
            vec![
                (vec![Value::Int(1)], -1),
                (vec![Value::Int(2)], -1),
                (vec![Value::Int(3)], 1),
            ]
        );
        assert_eq!(old.weight_of(&[Value::Int(1)]), 2);
        assert_eq!(old.weight_of(&[Value::Int(9)]), 0);
    }

    #[test]
    fn compiled_delta_pipeline_filters_projects_and_consolidates() {
        let plan = CompiledDeltaPlan::new()
            .filter(|row| Ok(row[1].as_i64().is_some_and(|v| v >= 10)))
            .project(|row| Ok(vec![row[0].clone()]));
        let delta = vec![
            (vec![Value::Int(1), Value::Int(10)], 1),
            (vec![Value::Int(2), Value::Int(20)], 1),
            (vec![Value::Int(3), Value::Int(5)], 1),
            (vec![Value::Int(1), Value::Int(10)], -1),
        ];
        let out = plan.apply(&delta).unwrap();
        assert_eq!(out, vec![(vec![Value::Int(2)], 1)]);
    }
}
