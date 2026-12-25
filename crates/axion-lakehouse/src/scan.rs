//! Filter/projection/limit/top-K/aggregate pushdown over lakehouse segments.
//!
//! Row-group persisted statistics prune pages and columns are decoded lazily (stage
//! filter+PK columns first, projection columns only for matching rows). Conservative
//! semantics: later mutations shadow earlier rows; a segment/group may only be pruned when
//! its key range cannot shadow an earlier kept segment.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_columnar::{
    aggregate as columnar_aggregate, sort_batch, try_filter_batch_expr, AggFunc, ColumnArray,
    ColumnBatch, ColumnPredicate, FilterExpr, NullBitmap, ScalarExpr, SortKey,
};
use axion_schema::codec::encode_key_value;
use axion_schema::{cmp_value, ColumnType, Value};

use crate::error::LakehouseError;
use crate::manifest::{ColumnSpec, Manifest, MutationKind, SegmentRef};
use crate::segment::{batch_from_rows, SegmentReader, SegmentStats};
use crate::{Lakehouse, ObjectStore, TableRef};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanStats {
    pub segments_total: usize,
    pub segments_scanned: usize,
    pub segments_pruned: usize,
    pub row_groups_scanned: u64,
    pub row_groups_pruned: u64,
    pub columns_decoded: u64,
    pub bytes_read: u64,
    pub rows_scanned: u64,
}

#[derive(Debug, Clone)]
struct Zone {
    min: Option<Value>,
    max: Option<Value>,
    null_count: u64,
}

fn default_zone(spec: &ColumnSpec, row_count: u64) -> Zone {
    match &spec.default {
        Some(v) if !v.is_null() => Zone {
            min: Some(v.clone()),
            max: Some(v.clone()),
            null_count: 0,
        },
        _ => Zone {
            min: None,
            max: None,
            null_count: row_count,
        },
    }
}

fn segment_may_match(seg: &SegmentRef, manifest: &Manifest, filter: &FilterExpr) -> bool {
    let Some(summary) = &seg.stats else {
        return true;
    };
    let Some(groups) = &summary.row_groups else {
        return true;
    };
    if groups.is_empty() {
        return false;
    }
    groups.iter().any(|group| {
        let mut zones = Vec::with_capacity(manifest.schema.len());
        for (idx, spec) in manifest.schema.iter().enumerate() {
            if idx < group.columns.len() {
                let c = &group.columns[idx];
                zones.push(Zone {
                    min: c.min.clone(),
                    max: c.max.clone(),
                    null_count: c.null_count,
                });
            } else {
                zones.push(default_zone(spec, group.row_count as u64));
            }
        }
        expr_may_match(filter, &zones, group.row_count as u64)
    })
}

fn group_zones(reader: &SegmentReader<'_>, manifest: &Manifest, group_idx: usize, rows: u64) -> Option<Vec<Zone>> {
    let stats_groups = reader.row_group_stats()?;
    let group = stats_groups.get(group_idx)?;
    let mut zones = Vec::with_capacity(manifest.schema.len());
    for spec in &manifest.schema {
        if let Some(seg_idx) = reader.schema().iter().position(|(n, _)| n == &spec.name) {
            if let Some(c) = group.columns.get(seg_idx) {
                zones.push(Zone {
                    min: c.min.clone(),
                    max: c.max.clone(),
                    null_count: c.null_count,
                });
            } else {
                return None;
            }
        } else {
            zones.push(default_zone(spec, rows));
        }
    }
    Some(zones)
}

fn like_literal_prefix(pattern: &str) -> (String, bool) {
    let mut out = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    out.push(next);
                } else {
                    out.push('\\');
                }
            }
            '%' | '_' => return (out, true),
            other => out.push(other),
        }
    }
    (out, false)
}

fn prefix_successor(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = char::from_u32(last as u32 + 1) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn expr_may_match(expr: &FilterExpr, zones: &[Zone], row_count: u64) -> bool {
    match expr {
        FilterExpr::Pred(pred) => pred_may_match(pred, zones, row_count),
        FilterExpr::ScalarCompare { .. }
        | FilterExpr::ScalarIsNull { .. }
        | FilterExpr::ScalarIsBool { .. }
        | FilterExpr::ScalarLike { .. } => true,
        FilterExpr::And(children) => children.iter().all(|c| expr_may_match(c, zones, row_count)),
        FilterExpr::Or(children) => children.iter().any(|c| expr_may_match(c, zones, row_count)),
        FilterExpr::Not(_) => true,
    }
}

fn pred_may_match(pred: &ColumnPredicate, zones: &[Zone], row_count: u64) -> bool {
    let col = match pred {
        ColumnPredicate::Eq(c, _)
        | ColumnPredicate::Neq(c, _)
        | ColumnPredicate::Lt(c, _)
        | ColumnPredicate::Le(c, _)
        | ColumnPredicate::Gt(c, _)
        | ColumnPredicate::Ge(c, _)
        | ColumnPredicate::IsNull(c)
        | ColumnPredicate::IsNotNull(c)
        | ColumnPredicate::In { col: c, .. }
        | ColumnPredicate::Between { col: c, .. }
        | ColumnPredicate::Like { col: c, .. }
        | ColumnPredicate::IsBool { col: c, .. } => *c,
    };
    let Some(zone) = zones.get(col) else {
        return true;
    };
    if row_count == 0 {
        return false;
    }
    match pred {
        ColumnPredicate::IsNull(_) => zone.null_count > 0,
        ColumnPredicate::IsNotNull(_) => zone.null_count < row_count,
        ColumnPredicate::IsBool {
            value, negated, ..
        } => {
            if zone.null_count == row_count {
                return *negated;
            }
            let has_true = matches!(zone.max, Some(Value::Bool(true)))
                && matches!(zone.min, Some(Value::Bool(_)));
            let has_false = matches!(zone.min, Some(Value::Bool(false)))
                && matches!(zone.max, Some(Value::Bool(_)));
            if *negated {
                zone.null_count > 0 || if *value { has_false } else { has_true }
            } else if *value {
                has_true
            } else {
                has_false
            }
        }
        ColumnPredicate::In {
            values, negated, ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            if *negated {
                if cmp_value(min, max) == Ordering::Equal
                    && values
                        .iter()
                        .any(|v| !v.is_null() && cmp_value(v, min) == Ordering::Equal)
                {
                    return false;
                }
                return true;
            }
            values.iter().any(|v| {
                !v.is_null()
                    && cmp_value(v, min) != Ordering::Less
                    && cmp_value(v, max) != Ordering::Greater
            })
        }
        ColumnPredicate::Between {
            low,
            high,
            negated,
            ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            if low.is_null() && high.is_null() {
                return false;
            }
            if low.is_null() {
                return *negated
                    && zone
                        .max
                        .as_ref()
                        .is_some_and(|max| cmp_value(max, high) == Ordering::Greater);
            }
            if high.is_null() {
                return *negated
                    && zone
                        .min
                        .as_ref()
                        .is_some_and(|min| cmp_value(min, low) == Ordering::Less);
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            if *negated {
                cmp_value(min, low) == Ordering::Less
                    || cmp_value(max, high) == Ordering::Greater
            } else {
                cmp_value(max, low) != Ordering::Less
                    && cmp_value(min, high) != Ordering::Greater
            }
        }
        ColumnPredicate::Like {
            pattern, negated, ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            if *negated {
                return true;
            }
            let (prefix, has_wildcard) = like_literal_prefix(pattern);
            if prefix.is_empty() {
                return true;
            }
            let (Some(Value::Text(min)), Some(Value::Text(max))) = (&zone.min, &zone.max) else {
                return true;
            };
            if has_wildcard {
                if max.as_str() < prefix.as_str() {
                    return false;
                }
                if let Some(succ) = prefix_successor(&prefix) {
                    if min.as_str() >= succ.as_str() {
                        return false;
                    }
                }
                true
            } else {
                !(max.as_str() < prefix.as_str() || min.as_str() > prefix.as_str())
            }
        }
        ColumnPredicate::Eq(_, rhs)
        | ColumnPredicate::Neq(_, rhs)
        | ColumnPredicate::Lt(_, rhs)
        | ColumnPredicate::Le(_, rhs)
        | ColumnPredicate::Gt(_, rhs)
        | ColumnPredicate::Ge(_, rhs) => {
            if rhs.is_null() || zone.null_count == row_count {
                return false;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            match pred {
                ColumnPredicate::Eq(_, _) => {
                    cmp_value(rhs, min) != Ordering::Less && cmp_value(rhs, max) != Ordering::Greater
                }
                ColumnPredicate::Neq(_, _) => {
                    !(zone.null_count == 0
                        && cmp_value(min, max) == Ordering::Equal
                        && cmp_value(min, rhs) == Ordering::Equal)
                }
                ColumnPredicate::Lt(_, _) => cmp_value(min, rhs) == Ordering::Less,
                ColumnPredicate::Le(_, _) => cmp_value(min, rhs) != Ordering::Greater,
                ColumnPredicate::Gt(_, _) => cmp_value(max, rhs) == Ordering::Greater,
                ColumnPredicate::Ge(_, _) => cmp_value(max, rhs) != Ordering::Less,
                _ => true,
            }
        }
    }
}

fn scalar_columns(expr: &ScalarExpr, out: &mut BTreeSet<usize>) {
    match expr {
        ScalarExpr::Column(c) => {
            out.insert(*c);
        }
        ScalarExpr::Literal(_) => {}
        ScalarExpr::Neg(inner)
        | ScalarExpr::Cast { expr: inner, .. }
        | ScalarExpr::IsNull { expr: inner, .. }
        | ScalarExpr::IsBool { expr: inner, .. }
        | ScalarExpr::LogicalNot(inner) => scalar_columns(inner, out),
        ScalarExpr::Binary { left, right, .. }
        | ScalarExpr::Compare { left, right, .. }
        | ScalarExpr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | ScalarExpr::LogicalAnd(left, right)
        | ScalarExpr::LogicalOr(left, right) => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
        ScalarExpr::Func { args, .. } => {
            for arg in args {
                scalar_columns(arg, out);
            }
        }
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand {
                scalar_columns(o, out);
            }
            for (c, r) in whens {
                scalar_columns(c, out);
                scalar_columns(r, out);
            }
            if let Some(e) = else_expr {
                scalar_columns(e, out);
            }
        }
    }
}

fn collect_filter_columns(expr: &FilterExpr, out: &mut BTreeSet<usize>) {
    match expr {
        FilterExpr::Pred(p) => {
            let col = match p {
                ColumnPredicate::Eq(c, _)
                | ColumnPredicate::Neq(c, _)
                | ColumnPredicate::Lt(c, _)
                | ColumnPredicate::Le(c, _)
                | ColumnPredicate::Gt(c, _)
                | ColumnPredicate::Ge(c, _)
                | ColumnPredicate::IsNull(c)
                | ColumnPredicate::IsNotNull(c)
                | ColumnPredicate::In { col: c, .. }
                | ColumnPredicate::Between { col: c, .. }
                | ColumnPredicate::Like { col: c, .. }
                | ColumnPredicate::IsBool { col: c, .. } => *c,
            };
            out.insert(col);
        }
        FilterExpr::ScalarCompare { left, right, .. } | FilterExpr::ScalarLike { expr: left, pattern: right, .. } => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
        FilterExpr::ScalarIsNull { expr, .. } | FilterExpr::ScalarIsBool { expr, .. } => {
            scalar_columns(expr, out)
        }
        FilterExpr::And(items) | FilterExpr::Or(items) => {
            for item in items {
                collect_filter_columns(item, out);
            }
        }
        FilterExpr::Not(inner) => collect_filter_columns(inner, out),
    }
}

fn remap_scalar(expr: &ScalarExpr, map: &[usize]) -> ScalarExpr {
    match expr {
        ScalarExpr::Column(c) => ScalarExpr::Column(map[*c]),
        ScalarExpr::Literal(v) => ScalarExpr::Literal(v.clone()),
        ScalarExpr::Neg(inner) => ScalarExpr::Neg(Box::new(remap_scalar(inner, map))),
        ScalarExpr::Binary { op, left, right } => ScalarExpr::Binary {
            op: *op,
            left: Box::new(remap_scalar(left, map)),
            right: Box::new(remap_scalar(right, map)),
        },
        ScalarExpr::Func { func, args } => ScalarExpr::Func {
            func: *func,
            args: args.iter().map(|a| remap_scalar(a, map)).collect(),
        },
        ScalarExpr::Cast { expr, target } => ScalarExpr::Cast {
            expr: Box::new(remap_scalar(expr, map)),
            target: *target,
        },
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => ScalarExpr::Case {
            operand: operand.as_ref().map(|o| Box::new(remap_scalar(o, map))),
            whens: whens
                .iter()
                .map(|(c, r)| (remap_scalar(c, map), remap_scalar(r, map)))
                .collect(),
            else_expr: else_expr.as_ref().map(|e| Box::new(remap_scalar(e, map))),
        },
        ScalarExpr::Compare { left, op, right } => ScalarExpr::Compare {
            left: Box::new(remap_scalar(left, map)),
            op: *op,
            right: Box::new(remap_scalar(right, map)),
        },
        ScalarExpr::IsNull { expr, negated } => ScalarExpr::IsNull {
            expr: Box::new(remap_scalar(expr, map)),
            negated: *negated,
        },
        ScalarExpr::IsBool { expr, value, negated } => ScalarExpr::IsBool {
            expr: Box::new(remap_scalar(expr, map)),
            value: *value,
            negated: *negated,
        },
        ScalarExpr::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => ScalarExpr::Like {
            expr: Box::new(remap_scalar(expr, map)),
            pattern: Box::new(remap_scalar(pattern, map)),
            case_insensitive: *case_insensitive,
            negated: *negated,
        },
        ScalarExpr::LogicalAnd(l, r) => ScalarExpr::LogicalAnd(
            Box::new(remap_scalar(l, map)),
            Box::new(remap_scalar(r, map)),
        ),
        ScalarExpr::LogicalOr(l, r) => ScalarExpr::LogicalOr(
            Box::new(remap_scalar(l, map)),
            Box::new(remap_scalar(r, map)),
        ),
        ScalarExpr::LogicalNot(e) => ScalarExpr::LogicalNot(Box::new(remap_scalar(e, map))),
    }
}

fn remap_filter(expr: &FilterExpr, map: &[usize]) -> FilterExpr {
    match expr {
        FilterExpr::Pred(p) => FilterExpr::Pred(match p {
            ColumnPredicate::Eq(c, v) => ColumnPredicate::Eq(map[*c], v.clone()),
            ColumnPredicate::Neq(c, v) => ColumnPredicate::Neq(map[*c], v.clone()),
            ColumnPredicate::Lt(c, v) => ColumnPredicate::Lt(map[*c], v.clone()),
            ColumnPredicate::Le(c, v) => ColumnPredicate::Le(map[*c], v.clone()),
            ColumnPredicate::Gt(c, v) => ColumnPredicate::Gt(map[*c], v.clone()),
            ColumnPredicate::Ge(c, v) => ColumnPredicate::Ge(map[*c], v.clone()),
            ColumnPredicate::IsNull(c) => ColumnPredicate::IsNull(map[*c]),
            ColumnPredicate::IsNotNull(c) => ColumnPredicate::IsNotNull(map[*c]),
            ColumnPredicate::In {
                col,
                values,
                negated,
            } => ColumnPredicate::In {
                col: map[*col],
                values: values.clone(),
                negated: *negated,
            },
            ColumnPredicate::Between {
                col,
                low,
                high,
                negated,
            } => ColumnPredicate::Between {
                col: map[*col],
                low: low.clone(),
                high: high.clone(),
                negated: *negated,
            },
            ColumnPredicate::Like {
                col,
                pattern,
                case_insensitive,
                negated,
            } => ColumnPredicate::Like {
                col: map[*col],
                pattern: pattern.clone(),
                case_insensitive: *case_insensitive,
                negated: *negated,
            },
            ColumnPredicate::IsBool {
                col,
                value,
                negated,
            } => ColumnPredicate::IsBool {
                col: map[*col],
                value: *value,
                negated: *negated,
            },
        }),
        FilterExpr::ScalarCompare { left, op, right } => FilterExpr::ScalarCompare {
            left: remap_scalar(left, map),
            op: *op,
            right: remap_scalar(right, map),
        },
        FilterExpr::ScalarIsNull { expr, negated } => FilterExpr::ScalarIsNull {
            expr: remap_scalar(expr, map),
            negated: *negated,
        },
        FilterExpr::ScalarIsBool {
            expr,
            value,
            negated,
        } => FilterExpr::ScalarIsBool {
            expr: remap_scalar(expr, map),
            value: *value,
            negated: *negated,
        },
        FilterExpr::ScalarLike {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => FilterExpr::ScalarLike {
            expr: remap_scalar(expr, map),
            pattern: remap_scalar(pattern, map),
            case_insensitive: *case_insensitive,
            negated: *negated,
        },
        FilterExpr::And(items) => {
            FilterExpr::And(items.iter().map(|i| remap_filter(i, map)).collect())
        }
        FilterExpr::Or(items) => {
            FilterExpr::Or(items.iter().map(|i| remap_filter(i, map)).collect())
        }
        FilterExpr::Not(inner) => FilterExpr::Not(Box::new(remap_filter(inner, map))),
    }
}

fn constant_column(spec: &ColumnSpec, rows: usize) -> ColumnArray {
    let value = spec.default.clone().unwrap_or(Value::Null);
    let mut validity = NullBitmap::new_empty();
    match spec.col_type {
        ColumnType::Int => {
            let mut values = Vec::with_capacity(rows);
            for _ in 0..rows {
                if let Value::Int(v) = &value {
                    validity.push(true);
                    values.push(*v);
                } else {
                    validity.push(false);
                    values.push(0);
                }
            }
            ColumnArray::Int64 { values, validity }
        }
        ColumnType::Float => {
            let mut values = Vec::with_capacity(rows);
            for _ in 0..rows {
                if let Value::Float(v) = &value {
                    validity.push(true);
                    values.push(*v);
                } else {
                    validity.push(false);
                    values.push(0.0);
                }
            }
            ColumnArray::Float64 { values, validity }
        }
        ColumnType::Bool => {
            let mut values = Vec::with_capacity(rows);
            for _ in 0..rows {
                if let Value::Bool(v) = &value {
                    validity.push(true);
                    values.push(*v);
                } else {
                    validity.push(false);
                    values.push(false);
                }
            }
            ColumnArray::Bool { values, validity }
        }
        ColumnType::Text
        | ColumnType::Jsonb
        | ColumnType::Uuid
        | ColumnType::Array
        | ColumnType::Inet => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            for _ in 0..rows {
                if value.is_null() {
                    validity.push(false);
                } else {
                    validity.push(true);
                    let text = match &value {
                        Value::Text(s) => s.clone(),
                        Value::Jsonb(j) => j.to_json_string(),
                        Value::Uuid(b) => axion_schema::format_uuid(b),
                        Value::Array(items) => axion_schema::format_array(items),
                        Value::Inet(addr) => axion_schema::format_inet(addr),
                        _ => String::new(),
                    };
                    data.extend_from_slice(text.as_bytes());
                }
                offsets.push(data.len() as u32);
            }
            ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            }
        }
        ColumnType::Blob => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            for _ in 0..rows {
                if let Value::Blob(bytes) = &value {
                    validity.push(true);
                    data.extend_from_slice(bytes);
                } else {
                    validity.push(false);
                }
                offsets.push(data.len() as u32);
            }
            ColumnArray::Binary {
                offsets,
                data,
                validity,
            }
        }
        ColumnType::Date => {
            let mut values = Vec::with_capacity(rows);
            for _ in 0..rows {
                if let Value::Date(v) = &value {
                    validity.push(true);
                    values.push(*v);
                } else {
                    validity.push(false);
                    values.push(0);
                }
            }
            ColumnArray::Date32 { values, validity }
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut values = Vec::with_capacity(rows);
            for _ in 0..rows {
                let raw = match &value {
                    Value::Timestamp(v) | Value::TimestampTz(v) => Some(*v),
                    _ => None,
                };
                if let Some(v) = raw {
                    validity.push(true);
                    values.push(v);
                } else {
                    validity.push(false);
                    values.push(0);
                }
            }
            ColumnArray::Timestamp64 { values, validity }
        }
    }
}

fn decode_group_cols(
    reader: &SegmentReader<'_>,
    manifest: &Manifest,
    group_idx: usize,
    wanted: &[usize],
    stats: &mut ScanStats,
) -> Result<Vec<ColumnArray>, LakehouseError> {
    let present_names: Vec<String> = wanted
        .iter()
        .filter_map(|&idx| {
            let spec = &manifest.schema[idx];
            reader
                .schema()
                .iter()
                .any(|(n, _)| n == &spec.name)
                .then(|| spec.name.clone())
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let decoded = if present_names.is_empty() {
        None
    } else {
        Some(reader.decode_row_group_projected_checked(group_idx, &present_names)?)
    };
    let mut out = Vec::with_capacity(wanted.len());
    for &idx in wanted {
        let spec = &manifest.schema[idx];
        if let Some(seg_idx) = reader.schema().iter().position(|(n, _)| n == &spec.name) {
            if reader.schema()[seg_idx].1 != spec.col_type {
                return Err(LakehouseError::Corrupt(format!(
                    "segment column {} type {:?} != manifest {:?}",
                    spec.name, reader.schema()[seg_idx].1, spec.col_type
                )));
            }
            let batch = decoded.as_ref().ok_or_else(|| {
                LakehouseError::Corrupt("decoded batch missing".to_string())
            })?;
            let pos = batch
                .schema
                .iter()
                .position(|(n, _)| n == &spec.name)
                .ok_or_else(|| {
                    LakehouseError::Corrupt(format!("decoded column {} missing", spec.name))
                })?;
            out.push(batch.columns[pos].clone());
        } else {
            out.push(constant_column(spec, 0));
        }
    }
    // Fill missing columns with the actual group row count.
    let rows = reader.row_group_row_count(group_idx)?;
    for (pos, &idx) in wanted.iter().enumerate() {
        let spec = &manifest.schema[idx];
        if reader.schema().iter().all(|(n, _)| n != &spec.name) {
            out[pos] = constant_column(spec, rows);
        }
    }
    stats.columns_decoded += wanted.len() as u64;
    Ok(out)
}

fn key_ranges_overlap(a: &SegmentRef, b: &SegmentRef) -> bool {
    match (&a.min_key, &a.max_key, &b.min_key, &b.max_key) {
        (Some(a_min), Some(a_max), Some(b_min), Some(b_max)) => a_min <= b_max && b_min <= a_max,
        _ => true,
    }
}

impl<S: ObjectStore> Lakehouse<S> {
    /// Scans with projection/filter/limit pushdown and reports pruning/decoding counters.
    pub fn scan_batch_with_stats(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[String]>,
        limit: Option<usize>,
    ) -> Result<(ColumnBatch, ScanStats), LakehouseError> {
        let manifest = self.resolve_manifest(table, r)?;
        let mut stats = ScanStats {
            segments_total: manifest.segments.len(),
            ..ScanStats::default()
        };
        let pk_idx = manifest.primary_key_index()?;
        let projection_indices: Vec<usize> = match projection {
            None => (0..manifest.schema.len()).collect(),
            Some(names) => {
                if names.is_empty() {
                    return Err(LakehouseError::InvalidInput(
                        "projection must contain at least one column".to_string(),
                    ));
                }
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    let idx = manifest
                        .schema
                        .iter()
                        .position(|s| &s.name == name)
                        .ok_or_else(|| {
                            LakehouseError::Schema(format!("projection column {name} not found"))
                        })?;
                    out.push(idx);
                }
                out
            }
        };
        let filter_cols: Vec<usize> = if let Some(expr) = filter {
            let mut set = BTreeSet::new();
            collect_filter_columns(expr, &mut set);
            for &c in &set {
                if c >= manifest.schema.len() {
                    return Err(LakehouseError::InvalidInput(format!(
                        "filter column {c} out of bounds for {} columns",
                        manifest.schema.len()
                    )));
                }
            }
            set.into_iter().collect()
        } else {
            Vec::new()
        };
        let mut full_set = BTreeSet::new();
        full_set.extend(projection_indices.iter().copied());
        full_set.insert(pk_idx);
        let full_indices: Vec<usize> = full_set.into_iter().collect();
        let out_pairs: Vec<(String, ColumnType)> = projection_indices
            .iter()
            .map(|&i| (manifest.schema[i].name.clone(), manifest.schema[i].col_type))
            .collect();

        // Single Insert segment fast path (late materialization + limit pushdown when sorted).
        if manifest.segments.len() == 1 && manifest.segments[0].kind == MutationKind::Insert {
            if let Some((batch, stats)) = self.scan_single_insert(
                &manifest,
                &manifest.segments[0],
                filter,
                &filter_cols,
                &projection_indices,
                &full_indices,
                &out_pairs,
                limit,
                &mut stats,
            )? {
                return Ok((batch, stats));
            }
            stats = ScanStats {
                segments_total: manifest.segments.len(),
                ..ScanStats::default()
            };
        }
        let batch = self.scan_general_merge(
            &manifest,
            filter,
            &filter_cols,
            &full_indices,
            &projection_indices,
            &out_pairs,
            limit,
            &mut stats,
        )?;
        Ok((batch, stats))
    }

    /// Existing API: projection + filter pushdown, no explicit limit.
    pub fn scan_batch_pushdown(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[String]>,
    ) -> Result<ColumnBatch, LakehouseError> {
        self.scan_batch_with_stats(table, r, filter, projection, None)
            .map(|(batch, _)| batch)
    }

    /// Scans with filter/projection pushdown plus an early limit on the single-Insert fast path.
    pub fn scan_batch_limit(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[String]>,
        limit: Option<usize>,
    ) -> Result<ColumnBatch, LakehouseError> {
        self.scan_batch_with_stats(table, r, filter, projection, limit)
            .map(|(batch, _)| batch)
    }

    /// Scans + sorts/top-K over the filtered/projected batch with pushdown counters.
    /// `order_by` indices refer to the projected output schema.
    pub fn scan_top_k_with_stats(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[String]>,
        order_by: &[SortKey],
        limit: usize,
        offset: usize,
    ) -> Result<(ColumnBatch, ScanStats), LakehouseError> {
        let (batch, stats) = self.scan_batch_with_stats(table, r, filter, projection, None)?;
        let sorted = if order_by.is_empty() {
            batch
        } else {
            sort_batch(&batch, order_by)?
        };
        let mut rows = Vec::with_capacity(sorted.num_rows.saturating_sub(offset).min(limit));
        let end = offset.saturating_add(limit).min(sorted.num_rows);
        for row in offset.min(sorted.num_rows)..end {
            rows.push(
                sorted
                    .schema
                    .iter()
                    .enumerate()
                    .map(|(c, _)| sorted.columns[c].get_value(row))
                    .collect::<Vec<_>>(),
            );
        }
        let out = batch_from_rows(&sorted.schema, &rows)?;
        Ok((out, stats))
    }

    /// Aggregate pushdown: no-filter all-Insert COUNT/MIN/MAX use persisted row-group stats
    /// (zero columns decoded, header cross-checked). Other shapes decode only needed columns.
    pub fn aggregate_with_stats(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        aggs: &[AggFunc],
    ) -> Result<(Vec<Value>, ScanStats), LakehouseError> {
        let manifest = self.resolve_manifest(table, r)?;
        let mut stats = ScanStats {
            segments_total: manifest.segments.len(),
            ..ScanStats::default()
        };
        let stats_only = filter.is_none()
            && manifest
                .segments
                .iter()
                .all(|s| s.kind == MutationKind::Insert)
            && aggs.iter().all(|a| {
                matches!(
                    a,
                    AggFunc::Count | AggFunc::Min(_) | AggFunc::Max(_)
                )
            })
            && manifest.segments.iter().all(|seg| {
                seg.row_count == 0
                    || seg
                        .stats
                        .as_ref()
                        .and_then(|s| s.row_groups.as_ref())
                        .is_some()
            });
        if stats_only {
            let mut states = Vec::with_capacity(aggs.len());
            for agg in aggs {
                states.push(StatsAgg::new(*agg));
            }
            for seg in &manifest.segments {
                if seg.row_count == 0 {
                    continue;
                }
                let bytes = self.store.get(&seg.key)?;
                stats.bytes_read += bytes.len() as u64;
                stats.segments_scanned += 1;
                let actual = crate::segment_stats(&bytes)?;
                if let Some(summary) = &seg.stats {
                    summary.validate_against(&actual)?;
                }
                let groups = actual.row_groups.as_ref().ok_or_else(|| {
                    LakehouseError::Corrupt(
                        "stats-only aggregate requires v2 row-group stats".to_string(),
                    )
                })?;
                for group in groups {
                    stats.row_groups_scanned += 1;
                    for state in &mut states {
                        state.feed_group(
                            group,
                            &actual.schema,
                            &manifest.schema,
                        );
                    }
                }
            }
            let row: Vec<Value> = states.into_iter().map(StatsAgg::finish).collect();
            return Ok((row, stats));
        }
        // Decoded fallback: project only aggregate operand columns.
        let mut needed = BTreeSet::new();
        for agg in aggs {
            match agg {
                AggFunc::Count => {}
                AggFunc::CountCol(c)
                | AggFunc::CountDistinct(c)
                | AggFunc::Sum(c)
                | AggFunc::Min(c)
                | AggFunc::Max(c)
                | AggFunc::Avg(c) => {
                    needed.insert(*c);
                }
            }
        }
        let needed: Vec<usize> = needed.into_iter().collect();
        let filter_cols = if let Some(expr) = filter {
            let mut set = BTreeSet::new();
            collect_filter_columns(expr, &mut set);
            set.into_iter().collect()
        } else {
            Vec::new()
        };
        let mut full_set = BTreeSet::new();
        full_set.extend(needed.iter().copied());
        full_set.insert(manifest.primary_key_index()?);
        let full_indices: Vec<usize> = full_set.into_iter().collect();
        let out_pairs: Vec<(String, ColumnType)> = needed
            .iter()
            .map(|&i| (manifest.schema[i].name.clone(), manifest.schema[i].col_type))
            .collect();
        let batch = self.scan_general_merge(
            &manifest,
            filter,
            &filter_cols,
            &full_indices,
            &needed,
            &out_pairs,
            None,
            &mut stats,
        )?;
        // Remap aggregate column indices to projected output positions.
        let pos_of = |c: usize| needed.iter().position(|&x| x == c).unwrap_or(0);
        let remapped: Vec<AggFunc> = aggs
            .iter()
            .map(|agg| match agg {
                AggFunc::Count => AggFunc::Count,
                AggFunc::CountCol(c) => AggFunc::CountCol(pos_of(*c)),
                AggFunc::CountDistinct(c) => AggFunc::CountDistinct(pos_of(*c)),
                AggFunc::Sum(c) => AggFunc::Sum(pos_of(*c)),
                AggFunc::Min(c) => AggFunc::Min(pos_of(*c)),
                AggFunc::Max(c) => AggFunc::Max(pos_of(*c)),
                AggFunc::Avg(c) => AggFunc::Avg(pos_of(*c)),
            })
            .collect();
        let values = columnar_aggregate(&batch, None, &remapped);
        Ok((values, stats))
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_single_insert(
        &mut self,
        manifest: &Manifest,
        seg: &SegmentRef,
        filter: Option<&FilterExpr>,
        filter_cols: &[usize],
        projection_indices: &[usize],
        full_indices: &[usize],
        out_pairs: &[(String, ColumnType)],
        limit: Option<usize>,
        stats: &mut ScanStats,
    ) -> Result<Option<(ColumnBatch, ScanStats)>, LakehouseError> {
        let pk_idx = manifest.primary_key_index()?;
        if seg.row_count == 0 || limit == Some(0) {
            let cols: Vec<ColumnArray> = out_pairs
                .iter()
                .map(|(_, ty)| constant_column(&ColumnSpec::new("", *ty, true), 0))
                .collect();
            return Ok(Some((ColumnBatch::new(out_pairs.to_vec(), cols, 0), stats.clone())));
        }
        if let Some(expr) = filter {
            if !segment_may_match(seg, manifest, expr) {
                stats.segments_pruned += 1;
                let cols: Vec<ColumnArray> = out_pairs
                    .iter()
                    .map(|(_, ty)| constant_column(&ColumnSpec::new("", *ty, true), 0))
                    .collect();
                return Ok(Some((ColumnBatch::new(out_pairs.to_vec(), cols, 0), stats.clone())));
            }
        }
        let bytes = self.store.get(&seg.key)?;
        stats.bytes_read += bytes.len() as u64;
        stats.segments_scanned += 1;
        let reader = SegmentReader::open(&bytes)?;
        if reader.num_rows() as u64 != seg.row_count {
            return Err(LakehouseError::Corrupt(format!(
                "segment {} row count {} != manifest {}",
                seg.key,
                reader.num_rows(),
                seg.row_count
            )));
        }
        if let Some(summary) = &seg.stats {
            let actual = SegmentStats {
                version: reader.version(),
                num_rows: reader.num_rows(),
                schema: reader.schema().to_vec(),
                row_groups: reader.row_group_stats().map(|g| g.to_vec()),
            };
            summary.validate_against(&actual)?;
        }
        let mut stage_cols: Vec<usize> = if filter.is_some() {
            let mut set = BTreeSet::new();
            set.insert(pk_idx);
            set.extend(filter_cols.iter().copied());
            set.into_iter().collect()
        } else {
            full_indices.to_vec()
        };
        if stage_cols.is_empty() {
            stage_cols.push(pk_idx);
        }
        let missing_full: Vec<usize> = full_indices
            .iter()
            .copied()
            .filter(|c| !stage_cols.contains(c))
            .collect();
        let stage_pos: Vec<usize> = stage_cols
            .iter()
            .map(|c| full_indices.iter().position(|f| f == c).unwrap_or(usize::MAX))
            .collect();
        let filter_map: Vec<usize> = (0..manifest.schema.len())
            .map(|src| {
                filter_cols
                    .iter()
                    .position(|&c| c == src)
                    .map(|p| stage_cols.iter().position(|&s| s == filter_cols[p]).unwrap())
                    .unwrap_or(usize::MAX)
            })
            .collect();
        let mut full_rows: Vec<Vec<Value>> = Vec::new();
        let mut prev_pk: Option<Vec<u8>> = None;
        let mut sorted = true;
        'groups: for group_idx in 0..reader.row_group_count() {
            let rows = reader.row_group_row_count(group_idx)? as u64;
            if rows == 0 {
                continue;
            }
            if let Some(expr) = filter {
                if let Some(zones) = group_zones(&reader, manifest, group_idx, rows) {
                    if !expr_may_match(expr, &zones, rows) {
                        stats.row_groups_pruned += 1;
                        continue;
                    }
                }
            }
            stats.row_groups_scanned += 1;
            let stages = decode_group_cols(&reader, manifest, group_idx, &stage_cols, stats)?;
            stats.rows_scanned += rows;
            let selection: Vec<usize> = match filter {
                Some(expr) => {
                    let pairs: Vec<(String, ColumnType)> = stage_cols
                        .iter()
                        .map(|&c| {
                            (
                                manifest.schema[c].name.clone(),
                                manifest.schema[c].col_type,
                            )
                        })
                        .collect();
                    let stage_batch = ColumnBatch::new(pairs, stages.clone(), rows as usize);
                    let remapped = remap_filter(expr, &filter_map);
                    try_filter_batch_expr(&stage_batch, &remapped)?
                }
                None => (0..rows as usize).collect(),
            };
            if selection.is_empty() {
                continue;
            }
            let mut row_cols: Vec<ColumnArray> = stages;
            let stage_idx_map: BTreeMap<usize, usize> = stage_cols
                .iter()
                .enumerate()
                .map(|(i, &c)| (c, i))
                .collect();
            if !missing_full.is_empty() {
                let extras = decode_group_cols(&reader, manifest, group_idx, &missing_full, stats)?;
                let extra_pos: BTreeMap<usize, usize> = missing_full
                    .iter()
                    .enumerate()
                    .map(|(i, &c)| (c, i))
                    .collect();
                let mut reordered = Vec::with_capacity(full_indices.len());
                for &fi in full_indices {
                    if let Some(&p) = stage_idx_map.get(&fi) {
                        reordered.push(row_cols[p].clone());
                    } else {
                        reordered.push(extras[extra_pos[&fi]].clone());
                    }
                }
                row_cols = reordered;
            } else {
                let mut reordered = Vec::with_capacity(full_indices.len());
                for &fi in full_indices {
                    reordered.push(row_cols[stage_idx_map[&fi]].clone());
                }
                row_cols = reordered;
            }
            let pk_pos = full_indices
                .iter()
                .position(|&c| c == pk_idx)
                .ok_or_else(|| LakehouseError::Corrupt("pk missing from scan".to_string()))?;
            for row in selection {
                let pk = row_cols[pk_pos].get_value(row);
                if pk.is_null() {
                    return Err(LakehouseError::Corrupt(format!(
                        "segment {} contains null primary key",
                        seg.key
                    )));
                }
                let key = encode_key_value(&pk);
                if let Some(prev) = &prev_pk {
                    if key < *prev {
                        sorted = false;
                    }
                }
                prev_pk = Some(key);
                let values: Vec<Value> = row_cols.iter().map(|c| c.get_value(row)).collect();
                full_rows.push(values);
                if !sorted {
                    break 'groups;
                }
                if let Some(k) = limit {
                    if full_rows.len() >= k {
                        break 'groups;
                    }
                }
            }
            let _ = stage_pos;
        }
        if !sorted {
            return Ok(None);
        }
        let out_positions: Vec<usize> = projection_indices
            .iter()
            .map(|c| full_indices.iter().position(|f| f == c).unwrap_or(0))
            .collect();
        let out_rows: Vec<Vec<Value>> = full_rows
            .into_iter()
            .map(|row| out_positions.iter().map(|&p| row[p].clone()).collect())
            .collect();
        let out = batch_from_rows(out_pairs, &out_rows)?;
        Ok(Some((out, stats.clone())))
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_general_merge(
        &mut self,
        manifest: &Manifest,
        filter: Option<&FilterExpr>,
        filter_cols: &[usize],
        full_indices: &[usize],
        projection_indices: &[usize],
        out_pairs: &[(String, ColumnType)],
        limit: Option<usize>,
        stats: &mut ScanStats,
    ) -> Result<ColumnBatch, LakehouseError> {
        let pk_idx = manifest.primary_key_index()?;
        let mut merged: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
        let mut kept: Vec<&SegmentRef> = Vec::new();
        for seg in &manifest.segments {
            if seg.row_count == 0 {
                continue;
            }
            let overlaps = kept.iter().any(|earlier| key_ranges_overlap(earlier, seg));
            if !overlaps {
                if seg.kind == MutationKind::Delete {
                    stats.segments_pruned += 1;
                    continue;
                }
                if let Some(expr) = filter {
                    if !segment_may_match(seg, manifest, expr) {
                        stats.segments_pruned += 1;
                        continue;
                    }
                }
            }
            let bytes = self.store.get(&seg.key)?;
            stats.bytes_read += bytes.len() as u64;
            stats.segments_scanned += 1;
            let reader = SegmentReader::open(&bytes)?;
            if reader.num_rows() as u64 != seg.row_count {
                return Err(LakehouseError::Corrupt(format!(
                    "segment {} row count {} != manifest {}",
                    seg.key,
                    reader.num_rows(),
                    seg.row_count
                )));
            }
            if let Some(summary) = &seg.stats {
                let actual = SegmentStats {
                    version: reader.version(),
                    num_rows: reader.num_rows(),
                    schema: reader.schema().to_vec(),
                    row_groups: reader.row_group_stats().map(|g| g.to_vec()),
                };
                summary.validate_against(&actual)?;
            }
            kept.push(seg);
            let unique_keys_in_segment = seg.kind == MutationKind::Insert;
            let shadow_mode = overlaps || !unique_keys_in_segment;
            if seg.kind == MutationKind::Delete {
                let wanted = vec![pk_idx];
                for group_idx in 0..reader.row_group_count() {
                    let rows = reader.row_group_row_count(group_idx)?;
                    if rows == 0 {
                        continue;
                    }
                    stats.row_groups_scanned += 1;
                    let cols = decode_group_cols(&reader, manifest, group_idx, &wanted, stats)?;
                    for row in 0..rows {
                        let pk = cols[0].get_value(row);
                        if pk.is_null() {
                            return Err(LakehouseError::Corrupt(format!(
                                "segment {} contains null primary key",
                                seg.key
                            )));
                        }
                        merged.remove(&encode_key_value(&pk));
                    }
                    stats.rows_scanned += rows as u64;
                }
                continue;
            }
            // Stage columns include PK and filter columns (when filtering).
            let mut stage_cols: Vec<usize> = if filter.is_some() {
                let mut set = BTreeSet::new();
                set.insert(pk_idx);
                set.extend(filter_cols.iter().copied());
                set.into_iter().collect()
            } else {
                full_indices.to_vec()
            };
            if stage_cols.is_empty() {
                stage_cols.push(pk_idx);
            }
            let missing_full: Vec<usize> = full_indices
                .iter()
                .copied()
                .filter(|c| !stage_cols.contains(c))
                .collect();
            let filter_map: Vec<usize> = (0..manifest.schema.len())
                .map(|src| {
                    filter_cols
                        .iter()
                        .position(|&c| c == src)
                        .map(|p| stage_cols.iter().position(|&s| s == filter_cols[p]).unwrap())
                        .unwrap_or(usize::MAX)
                })
                .collect();
            let pk_full_pos = full_indices
                .iter()
                .position(|c| *c == pk_idx)
                .ok_or_else(|| LakehouseError::Corrupt("pk missing from scan".to_string()))?;
            for group_idx in 0..reader.row_group_count() {
                let rows = reader.row_group_row_count(group_idx)?;
                if rows == 0 {
                    continue;
                }
                let can_prune = filter.is_some() && !overlaps && unique_keys_in_segment;
                if can_prune {
                    if let (Some(expr), Some(zones)) =
                        (filter, group_zones(&reader, manifest, group_idx, rows as u64))
                    {
                        if !expr_may_match(expr, &zones, rows as u64) {
                            stats.row_groups_pruned += 1;
                            continue;
                        }
                    }
                }
                stats.row_groups_scanned += 1;
                let stages = decode_group_cols(&reader, manifest, group_idx, &stage_cols, stats)?;
                stats.rows_scanned += rows as u64;
                let selection: Vec<usize> = if let Some(expr) = filter {
                    let pairs: Vec<(String, ColumnType)> = stage_cols
                        .iter()
                        .map(|&c| {
                            (
                                manifest.schema[c].name.clone(),
                                manifest.schema[c].col_type,
                            )
                        })
                        .collect();
                    let stage_batch = ColumnBatch::new(pairs, stages.clone(), rows);
                    let remapped = remap_filter(expr, &filter_map);
                    try_filter_batch_expr(&stage_batch, &remapped)?
                } else {
                    (0..rows).collect()
                };
                let stage_map: BTreeMap<usize, usize> = stage_cols
                    .iter()
                    .enumerate()
                    .map(|(i, &c)| (c, i))
                    .collect();
                // For overlapping segments with a filter, non-matching rows still shadow
                // earlier rows and must remove those keys.
                if shadow_mode && filter.is_some() {
                    let mut matched = vec![false; rows];
                    for &r in &selection {
                        matched[r] = true;
                    }
                    let need_projection = selection.is_empty() == false;
                    let full_cols = if need_projection && !missing_full.is_empty() {
                        let extras =
                            decode_group_cols(&reader, manifest, group_idx, &missing_full, stats)?;
                        let extra_pos: BTreeMap<usize, usize> = missing_full
                            .iter()
                            .enumerate()
                            .map(|(i, &c)| (c, i))
                            .collect();
                        let mut out = Vec::with_capacity(full_indices.len());
                        for &fi in full_indices {
                            if let Some(&p) = stage_map.get(&fi) {
                                out.push(stages[p].clone());
                            } else {
                                out.push(extras[extra_pos[&fi]].clone());
                            }
                        }
                        Some(out)
                    } else if need_projection {
                        let mut out = Vec::with_capacity(full_indices.len());
                        for &fi in full_indices {
                            out.push(stages[stage_map[&fi]].clone());
                        }
                        Some(out)
                    } else {
                        None
                    };
                    let pk_stage_pos = stage_map[&pk_idx];
                    for row in 0..rows {
                        let pk = stages[pk_stage_pos].get_value(row);
                        if pk.is_null() {
                            return Err(LakehouseError::Corrupt(format!(
                                "segment {} contains null primary key",
                                seg.key
                            )));
                        }
                        let key = encode_key_value(&pk);
                        if matched[row] {
                            let cols = full_cols.as_ref().unwrap();
                            let values: Vec<Value> =
                                cols.iter().map(|c| c.get_value(row)).collect();
                            merged.insert(key, values);
                        } else {
                            merged.remove(&key);
                        }
                    }
                    continue;
                }
                if selection.is_empty() {
                    continue;
                }
                let full_cols = if !missing_full.is_empty() {
                    let extras =
                        decode_group_cols(&reader, manifest, group_idx, &missing_full, stats)?;
                    let extra_pos: BTreeMap<usize, usize> = missing_full
                        .iter()
                        .enumerate()
                        .map(|(i, &c)| (c, i))
                        .collect();
                    let mut out = Vec::with_capacity(full_indices.len());
                    for &fi in full_indices {
                        if let Some(&p) = stage_map.get(&fi) {
                            out.push(stages[p].clone());
                        } else {
                            out.push(extras[extra_pos[&fi]].clone());
                        }
                    }
                    out
                } else {
                    let mut out = Vec::with_capacity(full_indices.len());
                    for &fi in full_indices {
                        out.push(stages[stage_map[&fi]].clone());
                    }
                    out
                };
                for row in selection {
                    let pk = full_cols[pk_full_pos].get_value(row);
                    if pk.is_null() {
                        return Err(LakehouseError::Corrupt(format!(
                            "segment {} contains null primary key",
                            seg.key
                        )));
                    }
                    let values: Vec<Value> =
                        full_cols.iter().map(|c| c.get_value(row)).collect();
                    merged.insert(encode_key_value(&pk), values);
                }
            }
        }
        let out_positions: Vec<usize> = projection_indices
            .iter()
            .map(|c| full_indices.iter().position(|f| f == c).unwrap_or(0))
            .collect();
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        for values in merged.into_values() {
            if let Some(k) = limit {
                if out_rows.len() >= k {
                    break;
                }
            }
            out_rows.push(out_positions.iter().map(|&p| values[p].clone()).collect());
        }
        stats.rows_scanned += out_rows.len() as u64;
        batch_from_rows(out_pairs, &out_rows).map_err(Into::into)
    }
}

enum StatsAgg {
    Count(i64),
    Min {
        col: usize,
        cur: Option<Value>,
    },
    Max {
        col: usize,
        cur: Option<Value>,
    },
}

impl StatsAgg {
    fn new(agg: AggFunc) -> Self {
        match agg {
            AggFunc::Count => Self::Count(0),
            AggFunc::Min(col) => Self::Min { col, cur: None },
            AggFunc::Max(col) => Self::Max { col, cur: None },
            _ => Self::Count(0),
        }
    }

    fn feed_group(
        &mut self,
        group: &crate::RowGroupStats,
        seg_schema: &[(String, ColumnType)],
        manifest_schema: &[ColumnSpec],
    ) {
        let rows = group.row_count as u64;
        match self {
            Self::Count(c) => *c += rows as i64,
            Self::Min { col, cur } => {
                Self::feed_extreme(true, *col, cur, group, seg_schema, manifest_schema);
            }
            Self::Max { col, cur } => {
                Self::feed_extreme(false, *col, cur, group, seg_schema, manifest_schema);
            }
        }
    }

    fn feed_extreme(
        is_min: bool,
        col: usize,
        cur: &mut Option<Value>,
        group: &crate::RowGroupStats,
        seg_schema: &[(String, ColumnType)],
        manifest_schema: &[ColumnSpec],
    ) {
        let rows = group.row_count as u64;
        {
            {
                let spec = &manifest_schema[col];
                let zone = match seg_schema
                    .iter()
                    .position(|(n, _)| n == &spec.name)
                    .and_then(|idx| group.columns.get(idx))
                {
                    Some(stat) => Zone {
                        min: stat.min.clone(),
                        max: stat.max.clone(),
                        null_count: stat.null_count,
                    },
                    None => default_zone(spec, rows),
                };
                if zone.row_count_all_null(rows) {
                    return;
                }
                let candidate = if is_min { zone.min.as_ref() } else { zone.max.as_ref() };
                let Some(value) = candidate else {
                    return;
                };
                let better = match &*cur {
                    None => true,
                    Some(existing) => {
                        let ord = cmp_value(value, existing);
                        if is_min {
                            ord == Ordering::Less
                        } else {
                            ord == Ordering::Greater
                        }
                    }
                };
                if better {
                    *cur = Some(value.clone());
                }
            }
        }
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(c) => Value::Int(c),
            Self::Min { cur, .. } | Self::Max { cur, .. } => cur.unwrap_or(Value::Null),
        }
    }
}

impl Zone {
    fn row_count_all_null(&self, rows: u64) -> bool {
        self.null_count >= rows
    }
}
