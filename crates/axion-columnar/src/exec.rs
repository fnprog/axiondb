//! Vectorized filter and aggregation kernels over `ColumnBatch`.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use axion_schema::{cmp_value, Value};

use crate::array::{ColumnArray, ColumnBatch};

#[derive(Debug, Clone)]
pub enum ColumnPredicate {
    Eq(usize, Value),
    Neq(usize, Value),
    Lt(usize, Value),
    Le(usize, Value),
    Gt(usize, Value),
    Ge(usize, Value),
    IsNotNull(usize),
}

fn eval_cmp(ord: Ordering, pred: &ColumnPredicate) -> bool {
    match pred {
        ColumnPredicate::Eq(_, _) => ord == Ordering::Equal,
        ColumnPredicate::Neq(_, _) => ord != Ordering::Equal,
        ColumnPredicate::Lt(_, _) => ord == Ordering::Less,
        ColumnPredicate::Le(_, _) => ord != Ordering::Greater,
        ColumnPredicate::Gt(_, _) => ord == Ordering::Greater,
        ColumnPredicate::Ge(_, _) => ord != Ordering::Less,
        ColumnPredicate::IsNotNull(_) => true,
    }
}

fn eval_predicate_on_col(arr: &ColumnArray, pred: &ColumnPredicate, mask: &mut [bool]) {
    match (arr, pred) {
        (_, ColumnPredicate::IsNotNull(_)) => {
            let validity = arr.validity();
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep && !validity.is_valid(row) {
                    *keep = false;
                }
            }
        }
        (ColumnArray::Int64 { values, validity }, p) => {
            let rhs = match p {
                ColumnPredicate::Eq(_, v)
                | ColumnPredicate::Neq(_, v)
                | ColumnPredicate::Lt(_, v)
                | ColumnPredicate::Le(_, v)
                | ColumnPredicate::Gt(_, v)
                | ColumnPredicate::Ge(_, v) => match v {
                    Value::Int(x) => *x,
                    _ => {
                        mask.fill(false);
                        return;
                    }
                },
                ColumnPredicate::IsNotNull(_) => unreachable!(),
            };
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep && (!validity.is_valid(row) || !eval_cmp(values[row].cmp(&rhs), p)) {
                    *keep = false;
                }
            }
        }
        (ColumnArray::Float64 { values, validity }, p) => {
            let rhs = match p {
                ColumnPredicate::Eq(_, v)
                | ColumnPredicate::Neq(_, v)
                | ColumnPredicate::Lt(_, v)
                | ColumnPredicate::Le(_, v)
                | ColumnPredicate::Gt(_, v)
                | ColumnPredicate::Ge(_, v) => match v {
                    Value::Float(x) => *x,
                    Value::Int(x) => *x as f64,
                    _ => {
                        mask.fill(false);
                        return;
                    }
                },
                ColumnPredicate::IsNotNull(_) => unreachable!(),
            };
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep
                    && (!validity.is_valid(row) || !eval_cmp(values[row].total_cmp(&rhs), p))
                {
                    *keep = false;
                }
            }
        }
        (_, p) => {
            let rhs = match p {
                ColumnPredicate::Eq(_, v)
                | ColumnPredicate::Neq(_, v)
                | ColumnPredicate::Lt(_, v)
                | ColumnPredicate::Le(_, v)
                | ColumnPredicate::Gt(_, v)
                | ColumnPredicate::Ge(_, v) => v,
                ColumnPredicate::IsNotNull(_) => unreachable!(),
            };
            if rhs.is_null() {
                mask.fill(false);
                return;
            }
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep {
                    let v = arr.get_value(row);
                    if v.is_null() || !eval_cmp(cmp_value(&v, rhs), p) {
                        *keep = false;
                    }
                }
            }
        }
    }
}

/// Evaluates column predicates across `batch` and returns matching row indices.
pub fn filter_batch(batch: &ColumnBatch, preds: &[ColumnPredicate]) -> Vec<usize> {
    let mut mask = vec![true; batch.num_rows];
    for p in preds {
        let col_idx = match p {
            ColumnPredicate::Eq(c, _)
            | ColumnPredicate::Neq(c, _)
            | ColumnPredicate::Lt(c, _)
            | ColumnPredicate::Le(c, _)
            | ColumnPredicate::Gt(c, _)
            | ColumnPredicate::Ge(c, _)
            | ColumnPredicate::IsNotNull(c) => *c,
        };
        eval_predicate_on_col(&batch.columns[col_idx], p, &mut mask);
    }

    let mut out = Vec::new();
    for (row, keep) in mask.into_iter().enumerate() {
        if keep {
            out.push(row);
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum(usize),
    Min(usize),
    Max(usize),
    Avg(usize),
}

enum AggAccum {
    Count(i64),
    Sum { int_sum: i64, float_sum: f64, is_float: bool, count: usize },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg { sum: f64, count: usize },
}

impl AggAccum {
    fn new(func: AggFunc) -> Self {
        match func {
            AggFunc::Count => AggAccum::Count(0),
            AggFunc::Sum(_) => AggAccum::Sum {
                int_sum: 0,
                float_sum: 0.0,
                is_float: false,
                count: 0,
            },
            AggFunc::Min(_) => AggAccum::Min(None),
            AggFunc::Max(_) => AggAccum::Max(None),
            AggFunc::Avg(_) => AggAccum::Avg { sum: 0.0, count: 0 },
        }
    }

    fn feed(&mut self, batch: &ColumnBatch, func: AggFunc, row: usize) {
        match (self, func) {
            (AggAccum::Count(c), AggFunc::Count) => {
                let _ = (batch, row);
                *c += 1;
            }
            (
                AggAccum::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggFunc::Sum(col),
            ) => match batch.get_value(col, row) {
                Value::Int(i) => {
                    *int_sum += i;
                    *count += 1;
                }
                Value::Float(f) => {
                    *is_float = true;
                    *float_sum += f;
                    *count += 1;
                }
                _ => {}
            },
            (AggAccum::Min(cur), AggFunc::Min(col)) => {
                let v = batch.get_value(col, row);
                if !v.is_null() {
                    match cur {
                        None => *cur = Some(v),
                        Some(existing) => {
                            if cmp_value(&v, existing) == Ordering::Less {
                                *existing = v;
                            }
                        }
                    }
                }
            }
            (AggAccum::Max(cur), AggFunc::Max(col)) => {
                let v = batch.get_value(col, row);
                if !v.is_null() {
                    match cur {
                        None => *cur = Some(v),
                        Some(existing) => {
                            if cmp_value(&v, existing) == Ordering::Greater {
                                *existing = v;
                            }
                        }
                    }
                }
            }
            (AggAccum::Avg { sum, count }, AggFunc::Avg(col)) => match batch.get_value(col, row) {
                Value::Int(i) => {
                    *sum += i as f64;
                    *count += 1;
                }
                Value::Float(f) => {
                    *sum += f;
                    *count += 1;
                }
                _ => {}
            },
            _ => unreachable!(),
        }
    }

    fn finish(self) -> Value {
        match self {
            AggAccum::Count(c) => Value::Int(c),
            AggAccum::Sum {
                int_sum,
                float_sum,
                is_float,
                count,
            } => {
                if count == 0 {
                    Value::Null
                } else if is_float {
                    Value::Float(float_sum + int_sum as f64)
                } else {
                    Value::Int(int_sum)
                }
            }
            AggAccum::Min(v) | AggAccum::Max(v) => v.unwrap_or(Value::Null),
            AggAccum::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / count as f64)
                }
            }
        }
    }
}

/// Computes global aggregations over `batch` (optionally restricted to `selection` row indices).
pub fn aggregate(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    aggs: &[AggFunc],
) -> Vec<Value> {
    let mut accums: Vec<AggAccum> = aggs.iter().copied().map(AggAccum::new).collect();
    match selection {
        Some(rows) => {
            for &row in rows {
                for (acc, &func) in accums.iter_mut().zip(aggs) {
                    acc.feed(batch, func, row);
                }
            }
        }
        None => {
            for row in 0..batch.num_rows {
                for (acc, &func) in accums.iter_mut().zip(aggs) {
                    acc.feed(batch, func, row);
                }
            }
        }
    }
    accums.into_iter().map(AggAccum::finish).collect()
}

/// Computes grouped aggregations keyed by `group_col` values in deterministic `BTreeMap` order.
pub fn group_by_aggregate(
    batch: &ColumnBatch,
    group_col: usize,
    selection: Option<&[usize]>,
    aggs: &[AggFunc],
) -> BTreeMap<Value, Vec<Value>> {
    let mut groups: BTreeMap<Value, Vec<AggAccum>> = BTreeMap::new();
    let mut feed_row = |row: usize| {
        let key = batch.get_value(group_col, row);
        let accums = groups
            .entry(key)
            .or_insert_with(|| aggs.iter().copied().map(AggAccum::new).collect());
        for (acc, &func) in accums.iter_mut().zip(aggs) {
            acc.feed(batch, func, row);
        }
    };

    match selection {
        Some(rows) => {
            for &row in rows {
                feed_row(row);
            }
        }
        None => {
            for row in 0..batch.num_rows {
                feed_row(row);
            }
        }
    }

    groups
        .into_iter()
        .map(|(k, accs)| (k, accs.into_iter().map(AggAccum::finish).collect()))
        .collect()
}
