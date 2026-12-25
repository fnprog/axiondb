//! Row-oriented deterministic parallel scan/filter/map/aggregate helpers.
//!
//! Rows are `Vec<Value>` (matching `axion-schema` row images). Scan is expressed by
//! `par_row_map`/`par_row_try_map`, filtering preserves source order (including NULL
//! semantics supplied by the caller's predicate), and aggregation reduces chunks in
//! ordered chunk index order.

use axion_columnar::AggFunc;
use axion_schema::Value;

use crate::agg::{new_accums, AggAccum};
use crate::exec::{par_fold, par_map, par_try_map};
use crate::{ParallelConfig, ParallelError, ParallelResult};

/// A row image as stored by `axion-schema` / `RowStore` helpers.
pub type Row = Vec<Value>;

/// Ordered parallel row filter; matching rows are cloned in input order.
pub fn par_row_filter<P>(rows: &[Row], cfg: &ParallelConfig, pred: P) -> ParallelResult<Vec<Row>>
where
    P: Fn(&[Value]) -> bool + Sync,
{
    crate::exec::par_filter(rows, cfg, |row: &Row| pred(row.as_slice()))
}

/// Ordered parallel row filter with an optional output limit.
pub fn par_row_filter_limit<P>(
    rows: &[Row],
    cfg: &ParallelConfig,
    pred: P,
    limit: Option<usize>,
) -> ParallelResult<Vec<Row>>
where
    P: Fn(&[Value]) -> bool + Sync,
{
    crate::exec::par_filter_limit(rows, cfg, |row: &Row| pred(row.as_slice()), limit)
}

/// Ordered parallel row projection (full scan + map).
pub fn par_row_map<R, F>(rows: &[Row], cfg: &ParallelConfig, f: F) -> ParallelResult<Vec<R>>
where
    R: Send,
    F: Fn(&[Value]) -> R + Sync,
{
    par_map(rows, cfg, |row: &Row| f(row.as_slice()))
}

/// Ordered fallible parallel row projection. The error from the lowest row index wins.
pub fn par_row_try_map<R, E, F>(
    rows: &[Row],
    cfg: &ParallelConfig,
    f: F,
) -> ParallelResult<Vec<R>, E>
where
    R: Send,
    E: Send,
    F: Fn(&[Value]) -> Result<R, E> + Sync,
{
    par_try_map(rows, cfg, |row: &Row| f(row.as_slice()))
}

fn feed_row(accums: &mut [AggAccum], aggs: &[AggFunc], row: &[Value]) {
    let null = Value::Null;
    for (acc, &func) in accums.iter_mut().zip(aggs) {
        let value = match func {
            AggFunc::Count => &null,
            AggFunc::CountCol(col)
            | AggFunc::CountDistinct(col)
            | AggFunc::Sum(col)
            | AggFunc::Min(col)
            | AggFunc::Max(col)
            | AggFunc::Avg(col) => row.get(col).unwrap_or(&null),
        };
        acc.feed_value(func, value);
    }
}

/// Deterministic parallel aggregate over rows.
///
/// Each chunk reduces its rows left-to-right; chunk accumulators are merged in chunk
/// order, so results are bit-identical for any thread count and schedule with a fixed
/// `ParallelConfig`. Missing columns and NULL values follow the same ignore rules as
/// `axion-columnar` aggregation.
pub fn par_row_aggregate(
    rows: &[Row],
    cfg: &ParallelConfig,
    aggs: &[AggFunc],
) -> ParallelResult<Vec<Value>> {
    if aggs.is_empty() {
        return if cfg.is_cancelled() {
            Err(ParallelError::Cancelled)
        } else {
            Ok(Vec::new())
        };
    }
    let accums = par_fold(
        rows,
        cfg,
        || new_accums(aggs),
        |mut accums, row| {
            feed_row(&mut accums, aggs, row);
            accums
        },
        |mut left, right| {
            for (dst, src) in left.iter_mut().zip(right) {
                dst.merge(src);
            }
            left
        },
    )?;
    Ok(accums.into_iter().map(AggAccum::finish).collect())
}
