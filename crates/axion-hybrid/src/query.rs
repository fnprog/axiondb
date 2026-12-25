//! Analytical query specification, validation, and the independent row oracle.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_schema::{TextCollation, cmp_value, ColumnDef, ColumnType, TableSchema, Value};

pub use axion_columnar::{AggFunc, ColumnBatch, ColumnPredicate, FilterExpr, SortKey};

use crate::error::{HybridError, HybridResult};

/// Read-path selection policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Use the fresh warm columnar projection, else a fresh cold lakehouse snapshot, else scan rows.
    Auto,
    /// Always scan the hot row store through `TableEngine`.
    Row,
    /// Require a fresh warm columnar projection; return an error instead of falling back.
    Columnar,
    /// Require a fresh cold lakehouse snapshot (feature `lakehouse`); never falls back.
    Cold,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadPath {
    Row,
    Columnar,
    /// Feature-gated versioned lakehouse cold tier (`lakehouse` feature).
    Cold,
}

/// Deterministic analytical query over a table.
///
/// Column indices in `filter`, `group_by`, and `aggregates` refer to the table schema order.
/// For aggregate queries (non-empty `group_by` or `aggregates`), `order_by` indices refer to
/// `[group_by columns..., aggregate outputs...]`; for row queries they refer to `projection`.
#[derive(Debug, Clone, Default)]
pub struct AnalyticalQuery {
    /// Output columns for non-aggregate queries; `None` selects all schema columns.
    pub projection: Option<Vec<String>>,
    pub filter: Option<FilterExpr>,
    pub group_by: Vec<usize>,
    pub aggregates: Vec<AggFunc>,
    pub order_by: Vec<SortKey>,
    pub limit: Option<usize>,
    /// SQL `OFFSET n` applied after ordering/dedup and before `LIMIT`.
    pub offset: usize,
    /// SQL `SELECT DISTINCT` over output rows (applied after ordering and before offset/limit).
    pub distinct: bool,
    /// SQL `HAVING` over aggregate output columns `[group_by..., aggregates...]`.
    pub having: Option<FilterExpr>,
}

impl AnalyticalQuery {
    pub fn all() -> Self {
        Self::default()
    }

    pub fn select_all() -> Self {
        Self::default()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticalResult {
    pub columns: Vec<(String, ColumnType)>,
    pub rows: Vec<Vec<Value>>,
    pub path: ReadPath,
    pub snapshot_seq: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchScanResult {
    pub batch: ColumnBatch,
    pub path: ReadPath,
    pub snapshot_seq: u64,
}

/// Result of `HybridTable::query_sql`, including which physical path served it.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlQueryResult {
    pub columns: Vec<(String, ColumnType)>,
    pub rows: Vec<Vec<Value>>,
    pub path: ReadPath,
    pub reason: RouteReason,
    pub snapshot_seq: u64,
    /// Present when the conservative SQL planner chose row execution.
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteReason {
    ProjectionFresh,
    ForcedRow,
    ForcedColumnar,
    ProjectionStale,
    ProjectionMissing,
    ProjectionCorrupt,
    TransactionActive,
    /// SQL shape is outside the conservative analytical eligibility subset.
    SqlIneligible,
    /// Row-level security / row filters require authoritative row execution.
    RowFilters,
    /// A fresh cold lakehouse snapshot served the read.
    ColdFresh,
    /// The cold lakehouse snapshot failed verification/read and Auto fell back.
    ColdCorrupt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectRoute {
    pub path: ReadPath,
    pub reason: RouteReason,
    pub snapshot_seq: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QueryMeta {
    pub aggregation: bool,
    pub projection: Vec<usize>,
    pub output_columns: Vec<(String, ColumnType)>,
    pub filter_cols: Vec<usize>,
    pub order_by: Vec<SortKey>,
}

pub(crate) fn filter_columns(expr: &FilterExpr, out: &mut BTreeSet<usize>) -> HybridResult<()> {
    match expr {
        FilterExpr::Pred(pred) => {
            let col = match pred {
                ColumnPredicate::Eq(c, _)
                | ColumnPredicate::Neq(c, _)
                | ColumnPredicate::Lt(c, _)
                | ColumnPredicate::Le(c, _)
                | ColumnPredicate::Gt(c, _)
                | ColumnPredicate::Ge(c, _)
                | ColumnPredicate::IsNotNull(c)
                | ColumnPredicate::IsNull(c) => *c,
            };
            out.insert(col);
        }
        FilterExpr::And(children) | FilterExpr::Or(children) => {
            for child in children {
                filter_columns(child, out)?;
            }
        }
        FilterExpr::Not(inner) => filter_columns(inner, out)?,
    }
    Ok(())
}

pub(crate) fn validate_filter_indices(
    expr: &FilterExpr,
    schema: &TableSchema,
) -> HybridResult<Vec<usize>> {
    let mut cols = BTreeSet::new();
    filter_columns(expr, &mut cols)?;
    for col in &cols {
        if *col >= schema.columns.len() {
            return Err(HybridError::InvalidQuery(format!(
                "filter column index {col} out of bounds for table \"{}\" with {} columns",
                schema.name,
                schema.columns.len()
            )));
        }
    }
    Ok(cols.into_iter().collect())
}

pub(crate) fn remap_filter(expr: &FilterExpr, map: &[usize]) -> FilterExpr {
    match expr {
        FilterExpr::Pred(pred) => {
            let remapped = match pred {
                ColumnPredicate::Eq(c, v) => ColumnPredicate::Eq(map[*c], v.clone()),
                ColumnPredicate::Neq(c, v) => ColumnPredicate::Neq(map[*c], v.clone()),
                ColumnPredicate::Lt(c, v) => ColumnPredicate::Lt(map[*c], v.clone()),
                ColumnPredicate::Le(c, v) => ColumnPredicate::Le(map[*c], v.clone()),
                ColumnPredicate::Gt(c, v) => ColumnPredicate::Gt(map[*c], v.clone()),
                ColumnPredicate::Ge(c, v) => ColumnPredicate::Ge(map[*c], v.clone()),
                ColumnPredicate::IsNotNull(c) => ColumnPredicate::IsNotNull(map[*c]),
                ColumnPredicate::IsNull(c) => ColumnPredicate::IsNull(map[*c]),
            };
            FilterExpr::Pred(remapped)
        }
        FilterExpr::And(children) => {
            FilterExpr::And(children.iter().map(|c| remap_filter(c, map)).collect())
        }
        FilterExpr::Or(children) => {
            FilterExpr::Or(children.iter().map(|c| remap_filter(c, map)).collect())
        }
        FilterExpr::Not(inner) => FilterExpr::Not(Box::new(remap_filter(inner, map))),
    }
}

pub(crate) fn remap_agg(agg: AggFunc, map: &[usize]) -> AggFunc {
    match agg {
        AggFunc::Count => AggFunc::Count,
        AggFunc::Sum(c) => AggFunc::Sum(map[c]),
        AggFunc::Min(c) => AggFunc::Min(map[c]),
        AggFunc::Max(c) => AggFunc::Max(map[c]),
        AggFunc::Avg(c) => AggFunc::Avg(map[c]),
    }
}

fn agg_output_column(schema: &TableSchema, agg: AggFunc) -> HybridResult<(String, ColumnType)> {
    Ok(match agg {
        AggFunc::Count => ("count".to_string(), ColumnType::Int),
        AggFunc::Sum(c) => {
            let col = schema.columns.get(c).ok_or_else(|| {
                HybridError::InvalidQuery(format!("aggregate column index {c} out of bounds"))
            })?;
            if !matches!(col.col_type, ColumnType::Int | ColumnType::Float) {
                return Err(HybridError::Unsupported(format!(
                    "SUM over column \"{}\" of type {:?} is not supported",
                    col.name, col.col_type
                )));
            }
            (format!("sum({})", col.name), col.col_type)
        }
        AggFunc::Min(c) | AggFunc::Max(c) => {
            let col = schema.columns.get(c).ok_or_else(|| {
                HybridError::InvalidQuery(format!("aggregate column index {c} out of bounds"))
            })?;
            let prefix = if matches!(agg, AggFunc::Min(_)) {
                "min"
            } else {
                "max"
            };
            (format!("{prefix}({})", col.name), col.col_type)
        }
        AggFunc::Avg(c) => {
            let col = schema.columns.get(c).ok_or_else(|| {
                HybridError::InvalidQuery(format!("aggregate column index {c} out of bounds"))
            })?;
            if !matches!(col.col_type, ColumnType::Int | ColumnType::Float) {
                return Err(HybridError::Unsupported(format!(
                    "AVG over column \"{}\" of type {:?} is not supported",
                    col.name, col.col_type
                )));
            }
            (format!("avg({})", col.name), ColumnType::Float)
        }
    })
}

pub(crate) fn validate_query(
    schema: &TableSchema,
    query: &AnalyticalQuery,
) -> HybridResult<QueryMeta> {
    if schema
        .columns
        .iter()
        .any(|col| col.collation != TextCollation::Binary)
    {
        return Err(HybridError::Unsupported(
            "tables with non-binary column collations require row SQL execution".to_string(),
        ));
    }
    let filter_cols = match &query.filter {
        Some(expr) => validate_filter_indices(expr, schema)?,
        None => Vec::new(),
    };
    let aggregation = !query.group_by.is_empty() || !query.aggregates.is_empty();
    let mut output_columns = Vec::new();
    let mut projection = Vec::new();

    if aggregation {
        if query.projection.is_some() {
            return Err(HybridError::InvalidQuery(
                "projection is only valid for non-aggregate queries".to_string(),
            ));
        }
        let mut seen = BTreeSet::new();
        for &col in &query.group_by {
            if col >= schema.columns.len() {
                return Err(HybridError::InvalidQuery(format!(
                    "group_by column index {col} out of bounds"
                )));
            }
            if !seen.insert(col) {
                return Err(HybridError::InvalidQuery(format!(
                    "duplicate group_by column index {col}"
                )));
            }
            let def = &schema.columns[col];
            output_columns.push((def.name.clone(), def.col_type));
        }
        for &agg in &query.aggregates {
            output_columns.push(agg_output_column(schema, agg)?);
        }
    } else {
        let selected: Vec<usize> = match &query.projection {
            None => (0..schema.columns.len()).collect(),
            Some(names) => {
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    let idx = schema.column_index(name).ok_or_else(|| {
                        HybridError::Schema(axion_schema::SchemaError::ColumnNotFound(name.clone()))
                    })?;
                    out.push(idx);
                }
                out
            }
        };
        if selected.is_empty() {
            return Err(HybridError::InvalidQuery(
                "projection must contain at least one column".to_string(),
            ));
        }
        for &idx in &selected {
            let def = &schema.columns[idx];
            output_columns.push((def.name.clone(), def.col_type));
        }
        projection = selected;
    }

    if let Some(having) = &query.having {
        if !aggregation {
            return Err(HybridError::InvalidQuery(
                "having is only valid for aggregate queries".to_string(),
            ));
        }
        let mut cols = BTreeSet::new();
        filter_columns(having, &mut cols)?;
        for col in cols {
            if col >= output_columns.len() {
                return Err(HybridError::InvalidQuery(format!(
                    "having column index {col} out of bounds for {} output columns",
                    output_columns.len()
                )));
            }
        }
    }
    for key in &query.order_by {
        if key.col >= output_columns.len() {
            return Err(HybridError::InvalidQuery(format!(
                "order_by column index {} out of bounds for {} output columns",
                key.col,
                output_columns.len()
            )));
        }
    }

    Ok(QueryMeta {
        aggregation,
        projection,
        output_columns,
        filter_cols,
        order_by: query.order_by.clone(),
    })
}

// ---------------------------------------------------------------------------
// Row-side oracle (independent of axion-columnar execution kernels)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tri {
    True,
    False,
    Unknown,
}

fn cmp_float(a: f64, b: f64) -> Ordering {
    let norm = |v: f64| if v == 0.0 { 0.0 } else { v };
    norm(a).total_cmp(&norm(b))
}

fn eval_predicate(schema: &TableSchema, row: &[Value], pred: &ColumnPredicate) -> Tri {
    match pred {
        ColumnPredicate::IsNotNull(c) => {
            return if row[*c].is_null() {
                Tri::False
            } else {
                Tri::True
            };
        }
        ColumnPredicate::IsNull(c) => {
            return if row[*c].is_null() {
                Tri::True
            } else {
                Tri::False
            };
        }
        _ => {}
    }
    let (col, rhs, cmp_kind) = match pred {
        ColumnPredicate::Eq(c, v) => (*c, v, 0u8),
        ColumnPredicate::Neq(c, v) => (*c, v, 1),
        ColumnPredicate::Lt(c, v) => (*c, v, 2),
        ColumnPredicate::Le(c, v) => (*c, v, 3),
        ColumnPredicate::Gt(c, v) => (*c, v, 4),
        ColumnPredicate::Ge(c, v) => (*c, v, 5),
        ColumnPredicate::IsNotNull(_) | ColumnPredicate::IsNull(_) => unreachable!(),
    };
    if rhs.is_null() {
        return Tri::Unknown;
    }
    let col_type = schema.columns[col].col_type;
    let compatible = matches!(
        (col_type, rhs),
        (ColumnType::Int, Value::Int(_))
            | (ColumnType::Float, Value::Float(_))
            | (ColumnType::Float, Value::Int(_))
            | (ColumnType::Bool, Value::Bool(_))
            | (ColumnType::Text, Value::Text(_))
            | (ColumnType::Blob, Value::Blob(_))
            | (ColumnType::Date, Value::Date(_))
            | (ColumnType::Timestamp, Value::Timestamp(_))
    );
    if !compatible {
        return Tri::False;
    }
    let value = &row[col];
    if value.is_null() {
        return Tri::Unknown;
    }
    let ord = match (col_type, value, rhs) {
        (ColumnType::Int, Value::Int(v), Value::Int(r)) => v.cmp(r),
        (ColumnType::Float, Value::Float(v), Value::Float(r)) => cmp_float(*v, *r),
        (ColumnType::Float, Value::Float(v), Value::Int(r)) => cmp_float(*v, *r as f64),
        (ColumnType::Float, Value::Int(v), Value::Float(r)) => cmp_float(*v as f64, *r),
        (ColumnType::Float, Value::Int(v), Value::Int(r)) => cmp_float(*v as f64, *r as f64),
        (ColumnType::Bool, Value::Bool(v), Value::Bool(r)) => v.cmp(r),
        (ColumnType::Text, Value::Text(v), Value::Text(r)) => v.as_bytes().cmp(r.as_bytes()),
        (ColumnType::Blob, Value::Blob(v), Value::Blob(r)) => v.as_slice().cmp(r.as_slice()),
        (ColumnType::Date, Value::Date(v), Value::Date(r)) => v.cmp(r),
        (ColumnType::Timestamp, Value::Timestamp(v), Value::Timestamp(r)) => v.cmp(r),
        _ => return Tri::False,
    };
    let matched = match cmp_kind {
        0 => ord == Ordering::Equal,
        1 => ord != Ordering::Equal,
        2 => ord == Ordering::Less,
        3 => ord != Ordering::Greater,
        4 => ord == Ordering::Greater,
        5 => ord != Ordering::Less,
        _ => unreachable!(),
    };
    if matched {
        Tri::True
    } else {
        Tri::False
    }
}

fn eval_filter_row(schema: &TableSchema, row: &[Value], expr: &FilterExpr) -> Tri {
    match expr {
        FilterExpr::Pred(pred) => eval_predicate(schema, row, pred),
        FilterExpr::Not(inner) => match eval_filter_row(schema, row, inner) {
            Tri::True => Tri::False,
            Tri::False => Tri::True,
            Tri::Unknown => Tri::Unknown,
        },
        FilterExpr::And(children) => {
            if children.is_empty() {
                return Tri::True;
            }
            let mut saw_unknown = false;
            for child in children {
                match eval_filter_row(schema, row, child) {
                    Tri::False => return Tri::False,
                    Tri::Unknown => saw_unknown = true,
                    Tri::True => {}
                }
            }
            if saw_unknown {
                Tri::Unknown
            } else {
                Tri::True
            }
        }
        FilterExpr::Or(children) => {
            if children.is_empty() {
                return Tri::False;
            }
            let mut saw_unknown = false;
            for child in children {
                match eval_filter_row(schema, row, child) {
                    Tri::True => return Tri::True,
                    Tri::Unknown => saw_unknown = true,
                    Tri::False => {}
                }
            }
            if saw_unknown {
                Tri::Unknown
            } else {
                Tri::False
            }
        }
    }
}

pub(crate) fn row_matches_filter(schema: &TableSchema, row: &[Value], expr: &FilterExpr) -> bool {
    eval_filter_row(schema, row, expr) == Tri::True
}

pub(crate) fn cmp_rows_values(a: &[Value], b: &[Value], keys: &[SortKey]) -> Ordering {
    for key in keys {
        let av = &a[key.col];
        let bv = &b[key.col];
        let ord = match (av.is_null(), bv.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if key.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if key.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let ord = cmp_value(av, bv);
                if key.ascending {
                    ord
                } else {
                    ord.reverse()
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub(crate) fn sort_rows(rows: &mut [Vec<Value>], keys: &[SortKey]) {
    if !keys.is_empty() {
        rows.sort_by(|a, b| cmp_rows_values(a, b, keys));
    }
}

pub(crate) fn dedup_rows_preserve(rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    let mut seen: BTreeSet<Vec<Value>> = BTreeSet::new();
    rows.into_iter()
        .filter(|row| seen.insert(row.clone()))
        .collect()
}

pub(crate) fn apply_offset_limit(
    rows: &mut Vec<Vec<Value>>,
    offset: usize,
    limit: Option<usize>,
) {
    if offset >= rows.len() {
        rows.clear();
    } else if offset > 0 {
        rows.drain(..offset);
    }
    if let Some(k) = limit {
        rows.truncate(k);
    }
}

/// Synthetic schema for evaluating `HAVING` filters over output columns.
pub(crate) fn output_table_schema(columns: &[(String, ColumnType)]) -> TableSchema {
    TableSchema {
        id: 0,
        name: "having".to_string(),
        columns: columns
            .iter()
            .map(|(name, col_type)| ColumnDef {
                name: name.clone(),
                col_type: *col_type,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,

                collation: TextCollation::Binary,
})
            .collect(),
        pk_idx: 0,
        indexes: Vec::new(),
        next_index_id: 0,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        valid_time: None,
    }
}

pub(crate) fn filter_output_row(
    schema: &TableSchema,
    row: &[Value],
    expr: &FilterExpr,
) -> bool {
    row_matches_filter(schema, row, expr)
}

#[derive(Debug, Clone)]
enum AggState {
    Count(i64),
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

impl AggState {
    fn new(func: AggFunc) -> Self {
        match func {
            AggFunc::Count => AggState::Count(0),
            AggFunc::Sum(_) => AggState::Sum {
                int_sum: 0,
                float_sum: 0.0,
                is_float: false,
                count: 0,
            },
            AggFunc::Min(_) => AggState::Min(None),
            AggFunc::Max(_) => AggState::Max(None),
            AggFunc::Avg(_) => AggState::Avg { sum: 0.0, count: 0 },
        }
    }

    fn feed(&mut self, func: AggFunc, row: &[Value]) {
        match (self, func) {
            (AggState::Count(c), AggFunc::Count) => *c += 1,
            (
                AggState::Sum {
                    int_sum,
                    float_sum,
                    is_float,
                    count,
                },
                AggFunc::Sum(col),
            ) => {
                let value = &row[col];
                if value.is_null() {
                    return;
                }
                match value {
                    Value::Int(v) => {
                        *int_sum += *v;
                        *count += 1;
                    }
                    Value::Float(v) => {
                        *is_float = true;
                        *float_sum += *v;
                        *count += 1;
                    }
                    _ => {}
                }
            }
            (AggState::Avg { sum, count }, AggFunc::Avg(col)) => {
                let value = &row[col];
                match value {
                    Value::Int(v) => {
                        *sum += *v as f64;
                        *count += 1;
                    }
                    Value::Float(v) => {
                        *sum += *v;
                        *count += 1;
                    }
                    _ => {}
                }
            }
            (AggState::Min(cur), AggFunc::Min(col)) => {
                let value = &row[col];
                if value.is_null() {
                    return;
                }
                let replace = match cur {
                    None => true,
                    Some(existing) => cmp_value(value, existing) == Ordering::Less,
                };
                if replace {
                    *cur = Some(value.clone());
                }
            }
            (AggState::Max(cur), AggFunc::Max(col)) => {
                let value = &row[col];
                if value.is_null() {
                    return;
                }
                let replace = match cur {
                    None => true,
                    Some(existing) => cmp_value(value, existing) == Ordering::Greater,
                };
                if replace {
                    *cur = Some(value.clone());
                }
            }
            _ => unreachable!(),
        }
    }

    fn finish(self) -> Value {
        match self {
            AggState::Count(c) => Value::Int(c),
            AggState::Sum {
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
            AggState::Min(v) | AggState::Max(v) => v.unwrap_or(Value::Null),
            AggState::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / count as f64)
                }
            }
        }
    }
}

pub(crate) fn row_eval_aggregate(
    schema: &TableSchema,
    rows: &[Vec<Value>],
    query: &AnalyticalQuery,
    meta: &QueryMeta,
) -> Vec<Vec<Value>> {
    let selected: Vec<&Vec<Value>> = rows
        .iter()
        .filter(|row| match &query.filter {
            Some(expr) => row_matches_filter(schema, row, expr),
            None => true,
        })
        .collect();

    let mut out_rows = Vec::new();
    if query.group_by.is_empty() {
        let mut states: Vec<AggState> = query
            .aggregates
            .iter()
            .copied()
            .map(AggState::new)
            .collect();
        for row in selected {
            for (state, &func) in states.iter_mut().zip(&query.aggregates) {
                state.feed(func, row);
            }
        }
        out_rows.push(states.into_iter().map(AggState::finish).collect());
    } else {
        let mut groups: BTreeMap<Vec<Value>, Vec<AggState>> = BTreeMap::new();
        for row in selected {
            let key: Vec<Value> = query.group_by.iter().map(|&c| row[c].clone()).collect();
            let states = groups.entry(key).or_insert_with(|| {
                query
                    .aggregates
                    .iter()
                    .copied()
                    .map(AggState::new)
                    .collect()
            });
            for (state, &func) in states.iter_mut().zip(&query.aggregates) {
                state.feed(func, row);
            }
        }
        for (key, states) in groups {
            let mut row = key;
            row.extend(states.into_iter().map(AggState::finish));
            out_rows.push(row);
        }
    }
    if let Some(having) = &query.having {
        let output_schema = output_table_schema(&meta.output_columns);
        out_rows.retain(|row| filter_output_row(&output_schema, row, having));
    }
    if query.distinct {
        out_rows = dedup_rows_preserve(out_rows);
    }
    sort_rows(&mut out_rows, &meta.order_by);
    apply_offset_limit(&mut out_rows, query.offset, query.limit);
    out_rows
}

pub(crate) fn row_eval_rows(
    schema: &TableSchema,
    rows: &[Vec<Value>],
    query: &AnalyticalQuery,
    meta: &QueryMeta,
) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = Vec::new();
    for row in rows {
        if let Some(expr) = &query.filter {
            if !row_matches_filter(schema, row, expr) {
                continue;
            }
        }
        out.push(
            meta.projection
                .iter()
                .map(|&idx| row[idx].clone())
                .collect(),
        );
    }
    sort_rows(&mut out, &meta.order_by);
    if query.distinct {
        out = dedup_rows_preserve(out);
    }
    apply_offset_limit(&mut out, query.offset, query.limit);
    out
}

pub(crate) fn batch_to_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    let mut rows = Vec::with_capacity(batch.num_rows);
    for r in 0..batch.num_rows {
        let mut row = Vec::with_capacity(batch.columns.len());
        for c in 0..batch.columns.len() {
            let ty = batch.schema[c].1;
            let raw = batch.get_value(c, r);
            row.push(match (ty, raw) {
                (ColumnType::TimestampTz, Value::Timestamp(v)) => Value::TimestampTz(v),
                (
                    ColumnType::Uuid | ColumnType::Jsonb | ColumnType::Array | ColumnType::Inet,
                    Value::Text(s),
                ) => Value::Text(s).coerce_for_column(ty).unwrap_or(Value::Null),
                (_, value) => value,
            });
        }
        rows.push(row);
    }
    rows
}
