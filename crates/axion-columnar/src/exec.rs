//! Vectorized filter, projection glue, aggregation, and hash grouping kernels.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use axion_schema::{cmp_value, codec, Value};

use crate::array::{ColumnArray, ColumnBatch};
use crate::expr::{eval_expr, like_match, ScalarExpr};
use crate::selection::SelectionBitmap;

#[derive(Debug, Clone)]
pub enum ColumnPredicate {
    Eq(usize, Value),
    Neq(usize, Value),
    Lt(usize, Value),
    Le(usize, Value),
    Gt(usize, Value),
    Ge(usize, Value),
    IsNotNull(usize),
    IsNull(usize),
    /// Column `IN (values...)` with SQL NULL / three-valued list semantics.
    In {
        col: usize,
        values: Vec<Value>,
        negated: bool,
    },
    /// Column `BETWEEN low AND high` (or `NOT BETWEEN`).
    Between {
        col: usize,
        low: Value,
        high: Value,
        negated: bool,
    },
    /// Text column `LIKE pattern` / `ILIKE pattern` (escapes with `\\`).
    Like {
        col: usize,
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
    /// Column `IS [NOT] TRUE/FALSE` (never UNKNOWN).
    IsBool {
        col: usize,
        value: bool,
        negated: bool,
    },
}

/// Comparison operator for scalar-expression predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

/// Boolean predicate tree with SQL three-valued NULL semantics (`AND`/`OR`/`NOT`).
#[derive(Debug, Clone)]
pub enum FilterExpr {
    Pred(ColumnPredicate),
    /// General scalar expression comparison (`left op right`) with three-valued NULLs.
    ScalarCompare {
        left: ScalarExpr,
        op: CompareOp,
        right: ScalarExpr,
    },
    /// Scalar expression `IS [NOT] NULL` (never UNKNOWN).
    ScalarIsNull {
        expr: ScalarExpr,
        negated: bool,
    },
    /// Scalar expression `IS [NOT] TRUE/FALSE` (never UNKNOWN).
    ScalarIsBool {
        expr: ScalarExpr,
        value: bool,
        negated: bool,
    },
    /// Scalar expression `LIKE/ILIKE pattern expression`.
    ScalarLike {
        expr: ScalarExpr,
        pattern: ScalarExpr,
        case_insensitive: bool,
        negated: bool,
    },
    And(Vec<FilterExpr>),
    Or(Vec<FilterExpr>),
    Not(Box<FilterExpr>),
}

impl FilterExpr {
    pub fn pred(pred: ColumnPredicate) -> Self {
        FilterExpr::Pred(pred)
    }

    pub fn scalar_compare(left: ScalarExpr, op: CompareOp, right: ScalarExpr) -> Self {
        FilterExpr::ScalarCompare { left, op, right }
    }

    pub fn scalar_is_null(expr: ScalarExpr, negated: bool) -> Self {
        FilterExpr::ScalarIsNull { expr, negated }
    }

    pub fn scalar_is_bool(expr: ScalarExpr, value: bool, negated: bool) -> Self {
        FilterExpr::ScalarIsBool {
            expr,
            value,
            negated,
        }
    }

    pub fn scalar_like(
        expr: ScalarExpr,
        pattern: ScalarExpr,
        case_insensitive: bool,
        negated: bool,
    ) -> Self {
        FilterExpr::ScalarLike {
            expr,
            pattern,
            case_insensitive,
            negated,
        }
    }

    pub fn and(exprs: Vec<FilterExpr>) -> Self {
        FilterExpr::And(exprs)
    }

    pub fn or(exprs: Vec<FilterExpr>) -> Self {
        FilterExpr::Or(exprs)
    }

    pub fn not(expr: FilterExpr) -> Self {
        FilterExpr::Not(Box::new(expr))
    }
}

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

fn norm_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

fn cell_bytes<'a>(offsets: &'a [u32], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let end_idx = row.checked_add(1)?;
    if end_idx >= offsets.len() {
        return None;
    }
    let start = offsets[row] as usize;
    let end = offsets[end_idx] as usize;
    if start > end || end > data.len() {
        None
    } else {
        Some(&data[start..end])
    }
}

struct TruthMask {
    t: SelectionBitmap,
    f: SelectionBitmap,
}

impl TruthMask {
    fn new(len: usize) -> Self {
        Self {
            t: SelectionBitmap::new_none(len),
            f: SelectionBitmap::new_none(len),
        }
    }

    fn mark_true(&mut self, row: usize) {
        self.t.set(row, true);
    }

    fn mark_false(&mut self, row: usize) {
        self.f.set(row, true);
    }

    fn mark_cmp(&mut self, row: usize, ord: Option<Ordering>, pred: &ColumnPredicate) {
        if let Some(ord) = ord {
            if eval_cmp(ord, pred) {
                self.t.set(row, true);
            } else {
                self.f.set(row, true);
            }
        }
    }
}

fn for_each_row<F: FnMut(usize)>(len: usize, universe: Option<&[usize]>, mut f: F) {
    match universe {
        Some(rows) => {
            for &row in rows {
                if row < len {
                    f(row);
                }
            }
        }
        None => {
            for row in 0..len {
                f(row);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tri {
    True,
    False,
    Unknown,
}

impl Tri {
    fn and(self, other: Tri) -> Tri {
        match (self, other) {
            (Tri::False, _) | (_, Tri::False) => Tri::False,
            (Tri::True, Tri::True) => Tri::True,
            _ => Tri::Unknown,
        }
    }

    fn not(self) -> Tri {
        match self {
            Tri::True => Tri::False,
            Tri::False => Tri::True,
            Tri::Unknown => Tri::Unknown,
        }
    }
}

fn mark_tri(mask: &mut TruthMask, row: usize, tri: Tri) {
    match tri {
        Tri::True => mask.mark_true(row),
        Tri::False => mask.mark_false(row),
        Tri::Unknown => {}
    }
}

fn tri_cmp(op: CompareOp, left: &Value, right: &Value) -> Tri {
    if left.is_null() || right.is_null() {
        return Tri::Unknown;
    }
    let ord = cmp_value(left, right);
    let matched = match op {
        CompareOp::Eq => ord == Ordering::Equal,
        CompareOp::Neq => ord != Ordering::Equal,
        CompareOp::Lt => ord == Ordering::Less,
        CompareOp::Le => ord != Ordering::Greater,
        CompareOp::Gt => ord == Ordering::Greater,
        CompareOp::Ge => ord != Ordering::Less,
    };
    if matched {
        Tri::True
    } else {
        Tri::False
    }
}

fn eval_predicate_mask(
    batch: &ColumnBatch,
    pred: &ColumnPredicate,
    universe: Option<&[usize]>,
) -> TruthMask {
    let len = batch.num_rows;
    let mut out = TruthMask::new(len);
    let col_idx = match pred {
        ColumnPredicate::Eq(c, _)
        | ColumnPredicate::Neq(c, _)
        | ColumnPredicate::Lt(c, _)
        | ColumnPredicate::Le(c, _)
        | ColumnPredicate::Gt(c, _)
        | ColumnPredicate::Ge(c, _)
        | ColumnPredicate::IsNotNull(c)
        | ColumnPredicate::IsNull(c)
        | ColumnPredicate::In { col: c, .. }
        | ColumnPredicate::Between { col: c, .. }
        | ColumnPredicate::Like { col: c, .. }
        | ColumnPredicate::IsBool { col: c, .. } => *c,
    };
    let arr = &batch.columns[col_idx];
    let validity = arr.validity();

    match pred {
        ColumnPredicate::IsNotNull(_) => {
            for_each_row(len, universe, |row| {
                if validity.is_valid(row) {
                    out.mark_true(row);
                } else {
                    out.mark_false(row);
                }
            });
            return out;
        }
        ColumnPredicate::IsNull(_) => {
            for_each_row(len, universe, |row| {
                if validity.is_valid(row) {
                    out.mark_false(row);
                } else {
                    out.mark_true(row);
                }
            });
            return out;
        }
        ColumnPredicate::IsBool {
            value, negated, ..
        } => {
            for_each_row(len, universe, |row| {
                let matched = match arr.get_value(row) {
                    Value::Bool(b) => b == *value,
                    Value::Null => false,
                    _ => false,
                };
                mark_tri(
                    &mut out,
                    row,
                    if matched ^ *negated {
                        Tri::True
                    } else {
                        Tri::False
                    },
                );
            });
            return out;
        }
        ColumnPredicate::Like {
            pattern,
            case_insensitive,
            negated,
            ..
        } => {
            for_each_row(len, universe, |row| {
                if !validity.is_valid(row) {
                    return;
                }
                let tri = match arr.get_value(row) {
                    Value::Text(text) => {
                        let matched = like_match(&text, pattern, *case_insensitive);
                        if matched ^ *negated {
                            Tri::True
                        } else {
                            Tri::False
                        }
                    }
                    _ => Tri::False,
                };
                mark_tri(&mut out, row, tri);
            });
            return out;
        }
        ColumnPredicate::In {
            values, negated, ..
        } => {
            for_each_row(len, universe, |row| {
                if !validity.is_valid(row) {
                    return;
                }
                let value = arr.get_value(row);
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
                let tri = if found {
                    if *negated {
                        Tri::False
                    } else {
                        Tri::True
                    }
                } else if has_null {
                    Tri::Unknown
                } else if *negated {
                    Tri::True
                } else {
                    Tri::False
                };
                mark_tri(&mut out, row, tri);
            });
            return out;
        }
        ColumnPredicate::Between {
            low,
            high,
            negated,
            ..
        } => {
            for_each_row(len, universe, |row| {
                if !validity.is_valid(row) {
                    return;
                }
                let value = arr.get_value(row);
                let ge = if low.is_null() {
                    Tri::Unknown
                } else if cmp_value(&value, low) != Ordering::Less {
                    Tri::True
                } else {
                    Tri::False
                };
                let le = if high.is_null() {
                    Tri::Unknown
                } else if cmp_value(&value, high) != Ordering::Greater {
                    Tri::True
                } else {
                    Tri::False
                };
                let mut tri = ge.and(le);
                if *negated {
                    tri = tri.not();
                }
                mark_tri(&mut out, row, tri);
            });
            return out;
        }
        _ => {}
    }

    let rhs = match pred {
        ColumnPredicate::Eq(_, v)
        | ColumnPredicate::Neq(_, v)
        | ColumnPredicate::Lt(_, v)
        | ColumnPredicate::Le(_, v)
        | ColumnPredicate::Gt(_, v)
        | ColumnPredicate::Ge(_, v) => v,
        _ => unreachable!(),
    };

    if rhs.is_null() {
        // Comparisons with NULL are UNKNOWN for every row.
        return out;
    }

    match arr {
        ColumnArray::Int64 {
            values,
            validity: valid,
        } => match rhs {
            Value::Int(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        out.mark_cmp(row, Some(values[row].cmp(rhs)), pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
        ColumnArray::Float64 {
            values,
            validity: valid,
        } => {
            let rhs_opt = match rhs {
                Value::Float(v) => Some(*v),
                Value::Int(v) => Some(*v as f64),
                _ => None,
            };
            match rhs_opt {
                Some(rhs) => {
                    let rhs = norm_f64(rhs);
                    for_each_row(len, universe, |row| {
                        if valid.is_valid(row) {
                            let ord = norm_f64(values[row]).total_cmp(&rhs);
                            out.mark_cmp(row, Some(ord), pred);
                        }
                    });
                }
                None => for_each_row(len, universe, |row| out.mark_false(row)),
            }
        }
        ColumnArray::Bool {
            values,
            validity: valid,
        } => match rhs {
            Value::Bool(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        out.mark_cmp(row, Some(values[row].cmp(rhs)), pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
        ColumnArray::Utf8 {
            offsets,
            data,
            validity: valid,
        } => match rhs {
            Value::Text(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        let ord =
                            cell_bytes(offsets, data, row).map(|bytes| bytes.cmp(rhs.as_bytes()));
                        out.mark_cmp(row, ord, pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
        ColumnArray::Binary {
            offsets,
            data,
            validity: valid,
        } => match rhs {
            Value::Blob(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        let ord =
                            cell_bytes(offsets, data, row).map(|bytes| bytes.cmp(rhs.as_slice()));
                        out.mark_cmp(row, ord, pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
        ColumnArray::Date32 {
            values,
            validity: valid,
        } => match rhs {
            Value::Date(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        out.mark_cmp(row, Some(values[row].cmp(rhs)), pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
        ColumnArray::Timestamp64 {
            values,
            validity: valid,
        } => match rhs {
            Value::Timestamp(rhs) => {
                for_each_row(len, universe, |row| {
                    if valid.is_valid(row) {
                        out.mark_cmp(row, Some(values[row].cmp(rhs)), pred);
                    }
                });
            }
            _ => for_each_row(len, universe, |row| out.mark_false(row)),
        },
    }
    out
}

fn eval_scalar_filter(
    batch: &ColumnBatch,
    expr: &FilterExpr,
    universe: Option<&[usize]>,
) -> Result<TruthMask, axion_hal::IoError> {
    let len = batch.num_rows;
    let mut out = TruthMask::new(len);
    match expr {
        FilterExpr::ScalarCompare { left, op, right } => {
            let left_arr = eval_expr(batch, None, left)?;
            let right_arr = eval_expr(batch, None, right)?;
            for_each_row(len, universe, |row| {
                let tri = tri_cmp(
                    *op,
                    &left_arr.get_value(row),
                    &right_arr.get_value(row),
                );
                mark_tri(&mut out, row, tri);
            });
        }
        FilterExpr::ScalarIsNull { expr, negated } => {
            let arr = eval_expr(batch, None, expr)?;
            for_each_row(len, universe, |row| {
                let is_null = arr.get_value(row).is_null();
                mark_tri(
                    &mut out,
                    row,
                    if is_null ^ *negated {
                        Tri::True
                    } else {
                        Tri::False
                    },
                );
            });
        }
        FilterExpr::ScalarIsBool {
            expr,
            value,
            negated,
        } => {
            let arr = eval_expr(batch, None, expr)?;
            for_each_row(len, universe, |row| {
                let matched = matches!(arr.get_value(row), Value::Bool(b) if b == *value);
                mark_tri(
                    &mut out,
                    row,
                    if matched ^ *negated {
                        Tri::True
                    } else {
                        Tri::False
                    },
                );
            });
        }
        FilterExpr::ScalarLike {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => {
            let arr = eval_expr(batch, None, expr)?;
            let pat_arr = eval_expr(batch, None, pattern)?;
            for_each_row(len, universe, |row| {
                let value = arr.get_value(row);
                let pat = pat_arr.get_value(row);
                let (Value::Text(text), Value::Text(pat)) = (value, pat) else {
                    return;
                };
                let matched = like_match(&text, &pat, *case_insensitive);
                mark_tri(
                    &mut out,
                    row,
                    if matched ^ *negated {
                        Tri::True
                    } else {
                        Tri::False
                    },
                );
            });
        }
        _ => unreachable!(),
    }
    Ok(out)
}

fn eval_filter_expr_checked(
    batch: &ColumnBatch,
    expr: &FilterExpr,
    universe: Option<&[usize]>,
) -> Result<TruthMask, axion_hal::IoError> {
    let len = batch.num_rows;
    Ok(match expr {
        FilterExpr::Pred(pred) => eval_predicate_mask(batch, pred, universe),
        FilterExpr::ScalarCompare { .. }
        | FilterExpr::ScalarIsNull { .. }
        | FilterExpr::ScalarIsBool { .. }
        | FilterExpr::ScalarLike { .. } => eval_scalar_filter(batch, expr, universe)?,
        FilterExpr::Not(inner) => {
            let mut mask = eval_filter_expr_checked(batch, inner, universe)?;
            std::mem::swap(&mut mask.t, &mut mask.f);
            mask
        }
        FilterExpr::And(children) => {
            if children.is_empty() {
                return Ok(universe_truth(len, universe, true));
            }
            let mut iter = children.iter();
            let first = iter.next().unwrap();
            let mut acc = eval_filter_expr_checked(batch, first, universe)?;
            for child in iter {
                let rhs = eval_filter_expr_checked(batch, child, universe)?;
                acc = combine_and(acc, rhs);
            }
            acc
        }
        FilterExpr::Or(children) => {
            if children.is_empty() {
                return Ok(universe_truth(len, universe, false));
            }
            let mut iter = children.iter();
            let first = iter.next().unwrap();
            let mut acc = eval_filter_expr_checked(batch, first, universe)?;
            for child in iter {
                let rhs = eval_filter_expr_checked(batch, child, universe)?;
                acc = combine_or(acc, rhs);
            }
            acc
        }
    })
}

fn eval_filter_expr(
    batch: &ColumnBatch,
    expr: &FilterExpr,
    universe: Option<&[usize]>,
) -> TruthMask {
    eval_filter_expr_checked(batch, expr, universe).unwrap_or_else(|_| TruthMask::new(batch.num_rows))
}

fn combine_and(mut left: TruthMask, right: TruthMask) -> TruthMask {
    left.t.and_assign(&right.t);
    left.f.or_assign(&right.f);
    left
}

fn combine_or(mut left: TruthMask, right: TruthMask) -> TruthMask {
    left.t.or_assign(&right.t);
    left.f.and_assign(&right.f);
    left
}

fn universe_truth(len: usize, universe: Option<&[usize]>, true_value: bool) -> TruthMask {
    let mut out = TruthMask::new(len);
    for_each_row(len, universe, |row| {
        if true_value {
            out.t.set(row, true);
        } else {
            out.f.set(row, true);
        }
    });
    out
}

/// Evaluates predicates as a conjunction and returns the matching-row bitmap.
pub fn filter_bitmap(batch: &ColumnBatch, preds: &[ColumnPredicate]) -> SelectionBitmap {
    if preds.is_empty() {
        return SelectionBitmap::new_all(batch.num_rows);
    }
    let expr = FilterExpr::And(preds.iter().cloned().map(FilterExpr::Pred).collect());
    eval_filter_expr(batch, &expr, None).t
}

/// Evaluates a three-valued predicate tree over `batch`, restricted to `selection`.
pub fn filter_bitmap_expr(
    batch: &ColumnBatch,
    expr: &FilterExpr,
    selection: Option<&SelectionBitmap>,
) -> SelectionBitmap {
    let indices = selection.map(|s| s.indices());
    let universe = indices.as_deref();
    eval_filter_expr(batch, expr, universe).t
}

/// Evaluates a three-valued predicate tree and returns matching row indices in ascending order.
pub fn filter_batch_expr(batch: &ColumnBatch, expr: &FilterExpr) -> Vec<usize> {
    eval_filter_expr(batch, expr, None).t.indices()
}

/// Fallible variant of [`filter_batch_expr`] that surfaces scalar expression errors.
pub fn try_filter_batch_expr(
    batch: &ColumnBatch,
    expr: &FilterExpr,
) -> axion_hal::IoResult<Vec<usize>> {
    Ok(eval_filter_expr_checked(batch, expr, None)?.t.indices())
}

/// Fallible variant of [`filter_bitmap_expr`] that surfaces scalar expression errors.
pub fn try_filter_bitmap_expr(
    batch: &ColumnBatch,
    expr: &FilterExpr,
    selection: Option<&SelectionBitmap>,
) -> axion_hal::IoResult<SelectionBitmap> {
    let indices = selection.map(|s| s.indices());
    Ok(eval_filter_expr_checked(batch, expr, indices.as_deref())?.t)
}

/// Evaluates column predicates across `batch` and returns matching row indices.
pub fn filter_batch(batch: &ColumnBatch, preds: &[ColumnPredicate]) -> Vec<usize> {
    filter_bitmap(batch, preds).indices()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    /// `COUNT(column)` counting non-NULL values.
    CountCol(usize),
    /// `COUNT(DISTINCT column)` counting distinct non-NULL values.
    CountDistinct(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
    Avg(usize),
}

enum AggAccum {
    Count(i64),
    CountDistinct(std::collections::BTreeSet<Vec<u8>>),
    Sum {
        int_sum: i64,
        float_sum: f64,
        is_float: bool,
        count: usize,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        sum: f64,
        count: usize,
    },
}

fn cmp_cell_to_value(col: &ColumnArray, row: usize, other: &Value) -> Ordering {
    match (col, other) {
        (ColumnArray::Int64 { values, .. }, Value::Int(v)) => values[row].cmp(v),
        (ColumnArray::Float64 { values, .. }, Value::Float(v)) => {
            norm_f64(values[row]).total_cmp(&norm_f64(*v))
        }
        (ColumnArray::Bool { values, .. }, Value::Bool(v)) => values[row].cmp(v),
        (ColumnArray::Utf8 { offsets, data, .. }, Value::Text(s)) => {
            match cell_bytes(offsets, data, row) {
                Some(bytes) => bytes.cmp(s.as_bytes()),
                None => Ordering::Less,
            }
        }
        (ColumnArray::Binary { offsets, data, .. }, Value::Blob(b)) => {
            match cell_bytes(offsets, data, row) {
                Some(bytes) => bytes.cmp(b.as_slice()),
                None => Ordering::Less,
            }
        }
        (ColumnArray::Date32 { values, .. }, Value::Date(v)) => values[row].cmp(v),
        (ColumnArray::Timestamp64 { values, .. }, Value::Timestamp(v)) => values[row].cmp(v),
        _ => cmp_value(&col.get_value(row), other),
    }
}

fn update_value_from_cell(col: &ColumnArray, row: usize, dst: &mut Value) {
    match (col, dst) {
        (ColumnArray::Int64 { values, .. }, Value::Int(v)) => *v = values[row],
        (ColumnArray::Float64 { values, .. }, Value::Float(v)) => *v = values[row],
        (ColumnArray::Bool { values, .. }, Value::Bool(v)) => *v = values[row],
        (ColumnArray::Utf8 { offsets, data, .. }, Value::Text(s)) => {
            s.clear();
            if let Some(bytes) = cell_bytes(offsets, data, row) {
                s.push_str(&String::from_utf8_lossy(bytes));
            }
        }
        (ColumnArray::Binary { offsets, data, .. }, Value::Blob(b)) => {
            b.clear();
            if let Some(bytes) = cell_bytes(offsets, data, row) {
                b.extend_from_slice(bytes);
            }
        }
        (ColumnArray::Date32 { values, .. }, Value::Date(v)) => *v = values[row],
        (ColumnArray::Timestamp64 { values, .. }, Value::Timestamp(v)) => *v = values[row],
        (_, dst) => *dst = col.get_value(row),
    }
}

impl AggAccum {
    fn new(func: AggFunc) -> Self {
        match func {
            AggFunc::Count => AggAccum::Count(0),
            AggFunc::CountCol(_) => AggAccum::Count(0),
            AggFunc::CountDistinct(_) => AggAccum::CountDistinct(Default::default()),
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
                *c += 1;
            }
            (AggAccum::Count(c), AggFunc::CountCol(col)) => {
                if !batch.columns[col].is_null(row) {
                    *c += 1;
                }
            }
            (AggAccum::CountDistinct(seen), AggFunc::CountDistinct(col)) => {
                if !batch.columns[col].is_null(row) {
                    let value = batch.columns[col].get_value(row);
                    let key = codec::encode_key_value(&value);
                    seen.insert(key);
                }
            }
            (
                AggAccum::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggFunc::Sum(col),
            ) => {
                let arr = &batch.columns[col];
                if arr.is_null(row) {
                    return;
                }
                match arr {
                    ColumnArray::Int64 { values, .. } => {
                        *int_sum += values[row];
                        *count += 1;
                    }
                    ColumnArray::Float64 { values, .. } => {
                        *is_float = true;
                        *float_sum += values[row];
                        *count += 1;
                    }
                    _ => {}
                }
            }
            (AggAccum::Avg { sum, count }, AggFunc::Avg(col)) => {
                let arr = &batch.columns[col];
                if arr.is_null(row) {
                    return;
                }
                match arr {
                    ColumnArray::Int64 { values, .. } => {
                        *sum += values[row] as f64;
                        *count += 1;
                    }
                    ColumnArray::Float64 { values, .. } => {
                        *sum += values[row];
                        *count += 1;
                    }
                    _ => {}
                }
            }
            (AggAccum::Min(cur), AggFunc::Min(col)) => {
                let arr = &batch.columns[col];
                if arr.is_null(row) {
                    return;
                }
                let replace = match cur {
                    None => true,
                    Some(existing) => cmp_cell_to_value(arr, row, existing) == Ordering::Less,
                };
                if replace {
                    match cur {
                        None => *cur = Some(arr.get_value(row)),
                        Some(existing) => update_value_from_cell(arr, row, existing),
                    }
                }
            }
            (AggAccum::Max(cur), AggFunc::Max(col)) => {
                let arr = &batch.columns[col];
                if arr.is_null(row) {
                    return;
                }
                let replace = match cur {
                    None => true,
                    Some(existing) => cmp_cell_to_value(arr, row, existing) == Ordering::Greater,
                };
                if replace {
                    match cur {
                        None => *cur = Some(arr.get_value(row)),
                        Some(existing) => update_value_from_cell(arr, row, existing),
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    fn finish(self) -> Value {
        match self {
            AggAccum::Count(c) => Value::Int(c),
            AggAccum::CountDistinct(seen) => Value::Int(seen.len() as i64),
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
pub fn aggregate(batch: &ColumnBatch, selection: Option<&[usize]>, aggs: &[AggFunc]) -> Vec<Value> {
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

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const NO_ENTRY: u32 = u32::MAX;

#[inline]
fn hash_mix(hash: u64, value: u64) -> u64 {
    (hash ^ value).wrapping_mul(FNV_PRIME)
}

#[inline]
fn hash_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    hash = hash_mix(hash, bytes.len() as u64);
    for &b in bytes {
        hash = (hash ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    hash
}

fn hash_cell(col: &ColumnArray, row: usize, hash: u64) -> u64 {
    match col {
        ColumnArray::Int64 { values, .. } => hash_mix(hash, values[row] as u64),
        ColumnArray::Float64 { values, .. } => hash_mix(hash, norm_f64(values[row]).to_bits()),
        ColumnArray::Bool { values, .. } => hash_mix(hash, u64::from(values[row])),
        ColumnArray::Utf8 { offsets, data, .. } => match cell_bytes(offsets, data, row) {
            Some(bytes) => hash_bytes(hash, bytes),
            None => hash_mix(hash, 0xdead_beef),
        },
        ColumnArray::Binary { offsets, data, .. } => match cell_bytes(offsets, data, row) {
            Some(bytes) => hash_bytes(hash, bytes),
            None => hash_mix(hash, 0xdead_beef),
        },
        ColumnArray::Date32 { values, .. } => hash_mix(hash, values[row] as u32 as u64),
        ColumnArray::Timestamp64 { values, .. } => hash_mix(hash, values[row] as u64),
    }
}

fn hash_row_cols(batch: &ColumnBatch, row: usize, cols: &[usize]) -> u64 {
    let mut hash = FNV_OFFSET;
    for &col_idx in cols {
        let col = &batch.columns[col_idx];
        if col.is_null(row) {
            hash = hash_mix(hash, 0x9e37_79b9_7f4a_7c15);
        } else {
            hash = hash_cell(col, row, hash);
        }
    }
    hash
}

fn cells_equal(col: &ColumnArray, a: usize, b: usize) -> bool {
    match col {
        ColumnArray::Int64 { values, .. } => values[a] == values[b],
        ColumnArray::Float64 { values, .. } => {
            norm_f64(values[a]).to_bits() == norm_f64(values[b]).to_bits()
        }
        ColumnArray::Bool { values, .. } => values[a] == values[b],
        ColumnArray::Utf8 { offsets, data, .. } => {
            cell_bytes(offsets, data, a) == cell_bytes(offsets, data, b)
        }
        ColumnArray::Binary { offsets, data, .. } => {
            cell_bytes(offsets, data, a) == cell_bytes(offsets, data, b)
        }
        ColumnArray::Date32 { values, .. } => values[a] == values[b],
        ColumnArray::Timestamp64 { values, .. } => values[a] == values[b],
    }
}

fn rows_equal_on_cols(batch: &ColumnBatch, a: usize, b: usize, cols: &[usize]) -> bool {
    for &col_idx in cols {
        let col = &batch.columns[col_idx];
        let a_valid = !col.is_null(a);
        let b_valid = !col.is_null(b);
        if a_valid != b_valid {
            return false;
        }
        if a_valid && !cells_equal(col, a, b) {
            return false;
        }
    }
    true
}

struct GroupEntry {
    rep_row: usize,
    hash: u64,
    next: u32,
    accums: Vec<AggAccum>,
}

struct HashGroupTable {
    buckets: Vec<u32>,
    entries: Vec<GroupEntry>,
}

impl HashGroupTable {
    fn new() -> Self {
        Self {
            buckets: vec![NO_ENTRY; 16],
            entries: Vec::new(),
        }
    }

    fn grow(&mut self) {
        let new_len = self.buckets.len() * 2;
        let mask = new_len - 1;
        let mut buckets = vec![NO_ENTRY; new_len];
        for (idx, entry) in self.entries.iter_mut().enumerate() {
            let b = (entry.hash as usize) & mask;
            entry.next = buckets[b];
            buckets[b] = idx as u32;
        }
        self.buckets = buckets;
    }

    fn find_or_insert<F: Fn(usize) -> bool>(
        &mut self,
        hash: u64,
        rep_row: usize,
        aggs: &[AggFunc],
        eq: F,
    ) -> usize {
        let mask = self.buckets.len() - 1;
        let b = (hash as usize) & mask;
        let mut idx = self.buckets[b];
        while idx != NO_ENTRY {
            let entry = &self.entries[idx as usize];
            if entry.hash == hash && eq(entry.rep_row) {
                return idx as usize;
            }
            idx = entry.next;
        }
        let new_idx = self.entries.len();
        let next = self.buckets[b];
        self.entries.push(GroupEntry {
            rep_row,
            hash,
            next,
            accums: aggs.iter().copied().map(AggAccum::new).collect(),
        });
        self.buckets[b] = new_idx as u32;
        if self.entries.len() * 4 >= self.buckets.len() * 3 {
            self.grow();
        }
        new_idx
    }
}

/// Vectorized hash grouping with deterministic lexicographic key output order.
///
/// Supports multi-column keys (including NULL keys), duplicate keys, and selection vectors.
/// Aggregates skip NULLs (COUNT counts rows, matching `aggregate`/`group_by_aggregate`).
pub fn hash_group_by_aggregate(
    batch: &ColumnBatch,
    group_cols: &[usize],
    selection: Option<&[usize]>,
    aggs: &[AggFunc],
) -> Vec<(Vec<Value>, Vec<Value>)> {
    assert!(
        !group_cols.is_empty(),
        "hash grouping requires at least one key column"
    );
    for &col in group_cols {
        assert!(
            col < batch.columns.len(),
            "group column index out of bounds"
        );
    }
    let mut table = HashGroupTable::new();
    let mut feed_row = |row: usize| {
        let hash = hash_row_cols(batch, row, group_cols);
        let entry_idx = table.find_or_insert(hash, row, aggs, |rep| {
            rows_equal_on_cols(batch, rep, row, group_cols)
        });
        for (acc, &func) in table.entries[entry_idx].accums.iter_mut().zip(aggs) {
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

    let mut out: Vec<(Vec<Value>, Vec<Value>)> = table
        .entries
        .into_iter()
        .map(|entry| {
            let key = group_cols
                .iter()
                .map(|&col| batch.get_value(col, entry.rep_row))
                .collect();
            let values = entry.accums.into_iter().map(AggAccum::finish).collect();
            (key, values)
        })
        .collect();
    out.sort_by(|a, b| {
        for (x, y) in a.0.iter().zip(&b.0) {
            let ord = cmp_value(x, y);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.0.len().cmp(&b.0.len())
    });
    out
}

/// Computes grouped aggregations keyed by `group_col` values in deterministic `BTreeMap` order.
pub fn group_by_aggregate(
    batch: &ColumnBatch,
    group_col: usize,
    selection: Option<&[usize]>,
    aggs: &[AggFunc],
) -> BTreeMap<Value, Vec<Value>> {
    let rows = hash_group_by_aggregate(batch, &[group_col], selection, aggs);
    let mut groups = BTreeMap::new();
    for (mut key, values) in rows {
        let key = key.pop().expect("single group key");
        groups.insert(key, values);
    }
    groups
}
