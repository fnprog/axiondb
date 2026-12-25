//! Columnar deterministic parallel filter, projection, and aggregate helpers over
//! `axion_columnar::ColumnBatch`.
//!
//! Filtering matches `axion_columnar::filter_batch` row semantics (including NULLs and
//! mixed Int/Float predicates) but evaluates chunks in parallel and returns ascending
//! row indices.

use std::cmp::Ordering;
use std::convert::Infallible;

use axion_columnar::{like_match, AggFunc, ColumnArray, ColumnBatch, ColumnPredicate};
use axion_schema::{cmp_value, Value};

use crate::agg::{merge_partials, new_accums, AggAccum};
use crate::{par_chunks, par_work, ParallelConfig, ParallelError, ParallelResult};

fn eval_cmp(ord: Ordering, pred: &ColumnPredicate) -> bool {
    match pred {
        ColumnPredicate::Eq(_, _) => ord == Ordering::Equal,
        ColumnPredicate::Neq(_, _) => ord != Ordering::Equal,
        ColumnPredicate::Lt(_, _) => ord == Ordering::Less,
        ColumnPredicate::Le(_, _) => ord != Ordering::Greater,
        ColumnPredicate::Gt(_, _) => ord == Ordering::Greater,
        ColumnPredicate::Ge(_, _) => ord != Ordering::Less,
        _ => true,
    }
}

fn predicate_col(pred: &ColumnPredicate) -> usize {
    match pred {
        ColumnPredicate::Eq(col, _)
        | ColumnPredicate::Neq(col, _)
        | ColumnPredicate::Lt(col, _)
        | ColumnPredicate::Le(col, _)
        | ColumnPredicate::Gt(col, _)
        | ColumnPredicate::Ge(col, _)
        | ColumnPredicate::IsNotNull(col)
        | ColumnPredicate::IsNull(col)
        | ColumnPredicate::In { col, .. }
        | ColumnPredicate::Between { col, .. }
        | ColumnPredicate::Like { col, .. }
        | ColumnPredicate::IsBool { col, .. } => *col,
    }
}

fn eval_predicate_row(batch: &ColumnBatch, row: usize, pred: &ColumnPredicate) -> bool {
    let Some(arr) = batch.columns.get(predicate_col(pred)) else {
        return false;
    };
    match pred {
        ColumnPredicate::IsNotNull(_) => !arr.is_null(row),
        ColumnPredicate::IsNull(_) => arr.is_null(row),
        ColumnPredicate::IsBool {
            value, negated, ..
        } => {
            let matched = matches!(arr.get_value(row), Value::Bool(b) if b == *value);
            matched ^ *negated
        }
        ColumnPredicate::Like {
            pattern,
            case_insensitive,
            negated,
            ..
        } => match arr.get_value(row) {
            Value::Text(text) => like_match(&text, pattern, *case_insensitive) ^ *negated,
            _ => false,
        },
        ColumnPredicate::In {
            values, negated, ..
        } => {
            let value = arr.get_value(row);
            if value.is_null() {
                return false;
            }
            let mut has_null = false;
            let mut found = false;
            for item in values {
                if item.is_null() {
                    has_null = true;
                } else if cmp_value(&value, item) == Ordering::Equal {
                    found = true;
                    break;
                }
            }
            if found {
                !*negated
            } else if has_null {
                false
            } else {
                *negated
            }
        }
        ColumnPredicate::Between {
            low,
            high,
            negated,
            ..
        } => {
            let value = arr.get_value(row);
            if value.is_null() {
                return false;
            }
            let ge = if low.is_null() {
                None
            } else {
                Some(cmp_value(&value, low) != Ordering::Less)
            };
            let le = if high.is_null() {
                None
            } else {
                Some(cmp_value(&value, high) != Ordering::Greater)
            };
            let tri = match (ge, le) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            match tri {
                Some(v) => v ^ *negated,
                None => false,
            }
        }
        ColumnPredicate::Eq(_, rhs)
        | ColumnPredicate::Neq(_, rhs)
        | ColumnPredicate::Lt(_, rhs)
        | ColumnPredicate::Le(_, rhs)
        | ColumnPredicate::Gt(_, rhs)
        | ColumnPredicate::Ge(_, rhs) => match arr {
            ColumnArray::Int64 { values, validity } => {
                if !validity.is_valid(row) {
                    return false;
                }
                let rhs = match rhs {
                    Value::Int(x) => *x,
                    _ => return false,
                };
                eval_cmp(values[row].cmp(&rhs), pred)
            }
            ColumnArray::Float64 { values, validity } => {
                if !validity.is_valid(row) {
                    return false;
                }
                let rhs = match rhs {
                    Value::Float(x) => *x,
                    Value::Int(x) => *x as f64,
                    _ => return false,
                };
                eval_cmp(values[row].total_cmp(&rhs), pred)
            }
            _ => {
                if rhs.is_null() {
                    return false;
                }
                let value = arr.get_value(row);
                if value.is_null() {
                    return false;
                }
                eval_cmp(cmp_value(&value, rhs), pred)
            }
        },
    }
}

/// Parallel columnar filter returning matching row indices in ascending order.
pub fn par_columnar_filter(
    batch: &ColumnBatch,
    preds: &[ColumnPredicate],
    cfg: &ParallelConfig,
) -> ParallelResult<Vec<usize>> {
    par_columnar_filter_limit(batch, preds, cfg, None)
}

/// Parallel columnar filter returning at most `limit` matching row indices in
/// ascending order.
pub fn par_columnar_filter_limit(
    batch: &ColumnBatch,
    preds: &[ColumnPredicate],
    cfg: &ParallelConfig,
    limit: Option<usize>,
) -> ParallelResult<Vec<usize>> {
    if limit == Some(0) {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let parts: Vec<Vec<usize>> = par_work(batch.num_rows, cfg, |chunk| {
        let mut out = Vec::new();
        for row in chunk.range() {
            if preds
                .iter()
                .all(|pred| eval_predicate_row(batch, row, pred))
            {
                out.push(row);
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

/// Ordered parallel row projection over a columnar batch. The closure receives the
/// global row index and the batch, and is invoked in row order.
pub fn par_columnar_map<U, F>(
    batch: &ColumnBatch,
    cfg: &ParallelConfig,
    f: F,
) -> ParallelResult<Vec<U>>
where
    U: Send,
    F: Fn(usize, &ColumnBatch) -> U + Sync,
{
    let parts: Vec<Vec<U>> = par_work(batch.num_rows, cfg, |chunk| {
        let mut out = Vec::with_capacity(chunk.len());
        for row in chunk.range() {
            out.push(f(row, batch));
        }
        Ok::<Vec<U>, Infallible>(out)
    })?;
    Ok(parts.into_iter().flatten().collect())
}

fn feed_batch_row(accums: &mut [AggAccum], aggs: &[AggFunc], batch: &ColumnBatch, row: usize) {
    let null = Value::Null;
    for (acc, &func) in accums.iter_mut().zip(aggs) {
        match func {
            AggFunc::Count => acc.feed_value(func, &null),
            AggFunc::CountCol(col)
            | AggFunc::CountDistinct(col)
            | AggFunc::Sum(col)
            | AggFunc::Min(col)
            | AggFunc::Max(col)
            | AggFunc::Avg(col) => {
                let value = batch.get_value(col, row);
                acc.feed_value(func, &value);
            }
        }
    }
}

/// Deterministic parallel global aggregate over a columnar batch, optionally restricted
/// to `selection` row indices. Results match the reduction order rules of `axion-columnar`
/// within each chunk and merge chunks in chunk order.
pub fn par_columnar_aggregate(
    batch: &ColumnBatch,
    selection: Option<&[usize]>,
    aggs: &[AggFunc],
    cfg: &ParallelConfig,
) -> ParallelResult<Vec<Value>> {
    if aggs.is_empty() {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let parts: Vec<Vec<AggAccum>> = match selection {
        Some(selection) => par_chunks(selection, cfg, |slice, _| {
            let mut accums = new_accums(aggs);
            for &row in slice {
                feed_batch_row(&mut accums, aggs, batch, row);
            }
            Ok::<Vec<AggAccum>, Infallible>(accums)
        })?,
        None => par_work(batch.num_rows, cfg, |chunk| {
            let mut accums = new_accums(aggs);
            for row in chunk.range() {
                feed_batch_row(&mut accums, aggs, batch, row);
            }
            Ok::<Vec<AggAccum>, Infallible>(accums)
        })?,
    };
    let combined = merge_partials(parts);
    let final_accums = if combined.is_empty() {
        new_accums(aggs)
    } else {
        combined
    };
    Ok(final_accums.into_iter().map(AggAccum::finish).collect())
}
