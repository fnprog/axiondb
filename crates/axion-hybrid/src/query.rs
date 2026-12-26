//! Analytical query specification, validation, and the independent row oracle.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_schema::{
    cmp_value, format_array, format_date, format_inet, format_timestamp, format_timestamptz,
    format_uuid, parse_array_text, parse_date, parse_inet, parse_timestamp, parse_timestamptz,
    parse_uuid, ColumnDef, ColumnType, TableSchema, TextCollation, Value,
};

pub use axion_columnar::{
    AggFunc, BinaryOp, ColumnBatch, ColumnPredicate, CompareOp, FilterExpr, ScalarExpr,
    ScalarFunc, SortKey,
};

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
    /// Non-aggregate expression projections with explicit output names. When non-empty this
    /// replaces `projection`.
    pub select_exprs: Vec<(String, ScalarExpr)>,
    /// Aggregate expression group keys (replaces `group_by` when non-empty).
    pub group_by_exprs: Vec<(String, ScalarExpr)>,
    /// Non-aggregate ORDER BY expressions over source rows (replaces `order_by` when non-empty).
    pub order_by_exprs: Vec<(ScalarExpr, bool)>,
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
    /// A historical cold snapshot matched the requested system-time sequence.
    ColdHistory,
    /// No cold snapshot matched the requested historical system-time sequence.
    ColdHistoryMissing,
    /// A warm columnar projection at the requested historical sequence served the read.
    ColumnarHistory,
    /// No warm columnar projection matched the requested historical sequence.
    ColumnarHistoryMissing,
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
    pub select_exprs: Vec<(String, ScalarExpr)>,
    pub group_by_exprs: Vec<(String, ScalarExpr)>,
    pub order_by_exprs: Vec<(ScalarExpr, bool)>,
}

pub(crate) fn scalar_columns(expr: &ScalarExpr, out: &mut BTreeSet<usize>) {
    match expr {
        ScalarExpr::Column(c) => {
            out.insert(*c);
        }
        ScalarExpr::Literal(_) => {}
        ScalarExpr::Neg(inner) => scalar_columns(inner, out),
        ScalarExpr::Binary { left, right, .. } => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
        ScalarExpr::Func { args, .. } => {
            for arg in args {
                scalar_columns(arg, out);
            }
        }
        ScalarExpr::Cast { expr, .. } => scalar_columns(expr, out),
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(operand) = operand {
                scalar_columns(operand, out);
            }
            for (cond, result) in whens {
                scalar_columns(cond, out);
                scalar_columns(result, out);
            }
            if let Some(else_expr) = else_expr {
                scalar_columns(else_expr, out);
            }
        }
        ScalarExpr::Compare { left, right, .. } | ScalarExpr::Like { expr: left, pattern: right, .. } => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
        ScalarExpr::IsNull { expr, .. }
        | ScalarExpr::IsBool { expr, .. }
        | ScalarExpr::LogicalNot(expr) => scalar_columns(expr, out),
        ScalarExpr::LogicalAnd(left, right) | ScalarExpr::LogicalOr(left, right) => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
    }
}

pub(crate) fn remap_scalar_expr(expr: &ScalarExpr, map: &[usize]) -> ScalarExpr {
    match expr {
        ScalarExpr::Column(c) => ScalarExpr::Column(map[*c]),
        ScalarExpr::Literal(v) => ScalarExpr::Literal(v.clone()),
        ScalarExpr::Neg(inner) => ScalarExpr::Neg(Box::new(remap_scalar_expr(inner, map))),
        ScalarExpr::Binary { op, left, right } => ScalarExpr::Binary {
            op: *op,
            left: Box::new(remap_scalar_expr(left, map)),
            right: Box::new(remap_scalar_expr(right, map)),
        },
        ScalarExpr::Func { func, args } => ScalarExpr::Func {
            func: *func,
            args: args.iter().map(|a| remap_scalar_expr(a, map)).collect(),
        },
        ScalarExpr::Cast { expr, target } => ScalarExpr::Cast {
            expr: Box::new(remap_scalar_expr(expr, map)),
            target: *target,
        },
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => ScalarExpr::Case {
            operand: operand.as_ref().map(|o| Box::new(remap_scalar_expr(o, map))),
            whens: whens
                .iter()
                .map(|(c, r)| (remap_scalar_expr(c, map), remap_scalar_expr(r, map)))
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|e| Box::new(remap_scalar_expr(e, map))),
        },
        ScalarExpr::Compare { left, op, right } => ScalarExpr::Compare {
            left: Box::new(remap_scalar_expr(left, map)),
            op: *op,
            right: Box::new(remap_scalar_expr(right, map)),
        },
        ScalarExpr::IsNull { expr, negated } => ScalarExpr::IsNull {
            expr: Box::new(remap_scalar_expr(expr, map)),
            negated: *negated,
        },
        ScalarExpr::IsBool {
            expr,
            value,
            negated,
        } => ScalarExpr::IsBool {
            expr: Box::new(remap_scalar_expr(expr, map)),
            value: *value,
            negated: *negated,
        },
        ScalarExpr::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => ScalarExpr::Like {
            expr: Box::new(remap_scalar_expr(expr, map)),
            pattern: Box::new(remap_scalar_expr(pattern, map)),
            case_insensitive: *case_insensitive,
            negated: *negated,
        },
        ScalarExpr::LogicalAnd(left, right) => ScalarExpr::LogicalAnd(
            Box::new(remap_scalar_expr(left, map)),
            Box::new(remap_scalar_expr(right, map)),
        ),
        ScalarExpr::LogicalOr(left, right) => ScalarExpr::LogicalOr(
            Box::new(remap_scalar_expr(left, map)),
            Box::new(remap_scalar_expr(right, map)),
        ),
        ScalarExpr::LogicalNot(expr) => {
            ScalarExpr::LogicalNot(Box::new(remap_scalar_expr(expr, map)))
        }
    }
}

pub(crate) fn filter_columns(expr: &FilterExpr, out: &mut BTreeSet<usize>) -> HybridResult<()> {
    match expr {
        FilterExpr::Pred(pred) => {
            let cols: Vec<usize> = match pred {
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
                | ColumnPredicate::IsBool { col: c, .. } => vec![*c],
            };
            out.extend(cols);
        }
        FilterExpr::ScalarCompare { left, right, .. } => {
            scalar_columns(left, out);
            scalar_columns(right, out);
        }
        FilterExpr::ScalarIsNull { expr, .. }
        | FilterExpr::ScalarIsBool { expr, .. } => scalar_columns(expr, out),
        FilterExpr::ScalarLike { expr, pattern, .. } => {
            scalar_columns(expr, out);
            scalar_columns(pattern, out);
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
            };
            FilterExpr::Pred(remapped)
        }
        FilterExpr::ScalarCompare { left, op, right } => FilterExpr::ScalarCompare {
            left: remap_scalar_expr(left, map),
            op: *op,
            right: remap_scalar_expr(right, map),
        },
        FilterExpr::ScalarIsNull { expr, negated } => FilterExpr::ScalarIsNull {
            expr: remap_scalar_expr(expr, map),
            negated: *negated,
        },
        FilterExpr::ScalarIsBool {
            expr,
            value,
            negated,
        } => FilterExpr::ScalarIsBool {
            expr: remap_scalar_expr(expr, map),
            value: *value,
            negated: *negated,
        },
        FilterExpr::ScalarLike {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => FilterExpr::ScalarLike {
            expr: remap_scalar_expr(expr, map),
            pattern: remap_scalar_expr(pattern, map),
            case_insensitive: *case_insensitive,
            negated: *negated,
        },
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
        AggFunc::CountCol(c) => AggFunc::CountCol(map[c]),
        AggFunc::CountDistinct(c) => AggFunc::CountDistinct(map[c]),
        AggFunc::Sum(c) => AggFunc::Sum(map[c]),
        AggFunc::Min(c) => AggFunc::Min(map[c]),
        AggFunc::Max(c) => AggFunc::Max(map[c]),
        AggFunc::Avg(c) => AggFunc::Avg(map[c]),
    }
}

fn agg_output_column(schema: &TableSchema, agg: AggFunc) -> HybridResult<(String, ColumnType)> {
    Ok(match agg {
        AggFunc::Count | AggFunc::CountCol(_) | AggFunc::CountDistinct(_) => {
            ("count".to_string(), ColumnType::Int)
        }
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

fn schema_type_pairs(schema: &TableSchema) -> Vec<(String, ColumnType)> {
    schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect()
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
    if !query.group_by.is_empty() && !query.group_by_exprs.is_empty() {
        return Err(HybridError::InvalidQuery(
            "group_by and group_by_exprs are mutually exclusive".to_string(),
        ));
    }
    if !query.order_by.is_empty() && !query.order_by_exprs.is_empty() {
        return Err(HybridError::InvalidQuery(
            "order_by and order_by_exprs are mutually exclusive".to_string(),
        ));
    }
    let aggregation = !query.group_by.is_empty()
        || !query.group_by_exprs.is_empty()
        || !query.aggregates.is_empty();
    let pairs = schema_type_pairs(schema);
    let mut output_columns = Vec::new();
    let mut projection = Vec::new();

    if aggregation {
        if query.projection.is_some() || !query.select_exprs.is_empty() {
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
        for (name, expr) in &query.group_by_exprs {
            let mut cols = BTreeSet::new();
            scalar_columns(expr, &mut cols);
            for col in cols {
                if col >= schema.columns.len() {
                    return Err(HybridError::InvalidQuery(format!(
                        "group_by expression column {col} out of bounds"
                    )));
                }
            }
            let ty = axion_columnar::infer_expr_type(&pairs, expr)
                .map_err(|e| HybridError::Unsupported(format!("group_by expression: {e}")))?;
            output_columns.push((name.clone(), ty));
        }
        for &agg in &query.aggregates {
            output_columns.push(agg_output_column(schema, agg)?);
        }
    } else {
        if !query.group_by_exprs.is_empty() {
            return Err(HybridError::InvalidQuery(
                "group_by_exprs requires aggregation".to_string(),
            ));
        }
        if !query.select_exprs.is_empty() {
            if query.projection.is_some() {
                return Err(HybridError::InvalidQuery(
                    "projection and select_exprs are mutually exclusive".to_string(),
                ));
            }
            for (name, expr) in &query.select_exprs {
                let mut cols = BTreeSet::new();
                scalar_columns(expr, &mut cols);
                for col in cols {
                    if col >= schema.columns.len() {
                        return Err(HybridError::InvalidQuery(format!(
                            "select expression column {col} out of bounds"
                        )));
                    }
                }
                let ty = axion_columnar::infer_expr_type(&pairs, expr)
                    .map_err(|e| HybridError::Unsupported(format!("select expression: {e}")))?;
                output_columns.push((name.clone(), ty));
            }
            if output_columns.is_empty() {
                return Err(HybridError::InvalidQuery(
                    "select expressions must not be empty".to_string(),
                ));
            }
        } else {
            let selected: Vec<usize> = match &query.projection {
                None => (0..schema.columns.len()).collect(),
                Some(names) => {
                    let mut out = Vec::with_capacity(names.len());
                    for name in names {
                        let idx = schema.column_index(name).ok_or_else(|| {
                            HybridError::Schema(axion_schema::SchemaError::ColumnNotFound(
                                name.clone(),
                            ))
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
    if !query.order_by_exprs.is_empty() && aggregation {
        return Err(HybridError::InvalidQuery(
            "order_by_exprs is only valid for non-aggregate queries".to_string(),
        ));
    }
    for (expr, _) in &query.order_by_exprs {
        let mut cols = BTreeSet::new();
        scalar_columns(expr, &mut cols);
        for col in cols {
            if col >= schema.columns.len() {
                return Err(HybridError::InvalidQuery(format!(
                    "order_by expression column {col} out of bounds"
                )));
            }
        }
        axion_columnar::infer_expr_type(&pairs, expr)
            .map_err(|e| HybridError::Unsupported(format!("order_by expression: {e}")))?;
    }

    Ok(QueryMeta {
        aggregation,
        projection,
        output_columns,
        filter_cols,
        order_by: query.order_by.clone(),
        select_exprs: query.select_exprs.clone(),
        group_by_exprs: query.group_by_exprs.clone(),
        order_by_exprs: query.order_by_exprs.clone(),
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
            return if row[*c].is_null() { Tri::False } else { Tri::True };
        }
        ColumnPredicate::IsNull(c) => {
            return if row[*c].is_null() { Tri::True } else { Tri::False };
        }
        ColumnPredicate::IsBool {
            col,
            value,
            negated,
        } => {
            let matched = matches!(&row[*col], Value::Bool(b) if b == value);
            return if matched ^ *negated { Tri::True } else { Tri::False };
        }
        ColumnPredicate::Like {
            col,
            pattern,
            case_insensitive,
            negated,
        } => {
            return match &row[*col] {
                Value::Null => Tri::Unknown,
                Value::Text(text) => {
                    let matched = row_like_match(text, pattern, *case_insensitive);
                    if matched ^ *negated { Tri::True } else { Tri::False }
                }
                _ => Tri::False,
            };
        }
        ColumnPredicate::In {
            col,
            values,
            negated,
        } => {
            let value = &row[*col];
            if value.is_null() {
                return Tri::Unknown;
            }
            let mut has_null = false;
            let mut found = false;
            for item in values {
                if item.is_null() {
                    has_null = true;
                } else if cmp_value(value, item) == Ordering::Equal {
                    found = true;
                    break;
                }
            }
            return if found {
                if *negated { Tri::False } else { Tri::True }
            } else if has_null {
                Tri::Unknown
            } else if *negated {
                Tri::True
            } else {
                Tri::False
            };
        }
        ColumnPredicate::Between {
            col,
            low,
            high,
            negated,
        } => {
            let value = &row[*col];
            if value.is_null() {
                return Tri::Unknown;
            }
            let ge = if low.is_null() {
                Tri::Unknown
            } else if cmp_value(value, low) != Ordering::Less {
                Tri::True
            } else {
                Tri::False
            };
            let le = if high.is_null() {
                Tri::Unknown
            } else if cmp_value(value, high) != Ordering::Greater {
                Tri::True
            } else {
                Tri::False
            };
            let mut tri = match (ge, le) {
                (Tri::False, _) | (_, Tri::False) => Tri::False,
                (Tri::True, Tri::True) => Tri::True,
                _ => Tri::Unknown,
            };
            if *negated {
                tri = match tri {
                    Tri::True => Tri::False,
                    Tri::False => Tri::True,
                    Tri::Unknown => Tri::Unknown,
                };
            }
            return tri;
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
        _ => unreachable!(),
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
            | (ColumnType::TimestampTz, Value::TimestampTz(_))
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
        (ColumnType::TimestampTz, Value::TimestampTz(v), Value::TimestampTz(r)) => v.cmp(r),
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

fn row_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    #[derive(Clone, Copy)]
    enum Tok {
        AnySeq,
        AnyChar,
        Lit(char),
    }
    let mut it = pattern.chars();
    let mut tokens = Vec::new();
    while let Some(ch) = it.next() {
        match ch {
            '\\' => tokens.push(Tok::Lit(it.next().unwrap_or('\\'))),
            '%' => tokens.push(Tok::AnySeq),
            '_' => tokens.push(Tok::AnyChar),
            other => tokens.push(Tok::Lit(other)),
        }
    }
    let eq = |a: char, b: char| {
        if case_insensitive {
            a.to_lowercase().eq(b.to_lowercase())
        } else {
            a == b
        }
    };
    let chars: Vec<char> = text.chars().collect();
    let mut ti = 0usize;
    let mut pi = 0usize;
    let mut star: Option<(usize, usize)> = None;
    while ti < chars.len() {
        if pi < tokens.len() {
            match tokens[pi] {
                Tok::AnySeq => {
                    star = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                Tok::AnyChar => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                Tok::Lit(expected) if eq(chars[ti], expected) => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some((star_pi, star_ti)) = star {
            let next_ti = star_ti + 1;
            star = Some((star_pi, next_ti));
            ti = next_ti;
            pi = star_pi + 1;
        } else {
            return false;
        }
    }
    while pi < tokens.len() && matches!(tokens[pi], Tok::AnySeq) {
        pi += 1;
    }
    pi == tokens.len()
}

fn row_cast_value(value: &Value, target: ColumnType) -> Result<Value, String> {
    let mismatch = || format!("cannot cast {value:?} to {target:?}");
    if value.is_null() {
        return Ok(Value::Null);
    }
    match target {
        ColumnType::Int => match value {
            Value::Int(v) => Ok(Value::Int(*v)),
            Value::Float(v) => {
                if !v.is_finite() || *v < i64::MIN as f64 || *v >= i64::MAX as f64 {
                    return Err(mismatch());
                }
                Ok(Value::Int(v.trunc() as i64))
            }
            Value::Bool(v) => Ok(Value::Int(i64::from(*v))),
            Value::Text(s) => s.trim().parse::<i64>().map(Value::Int).map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
        ColumnType::Float => match value {
            Value::Int(v) => Ok(Value::Float(*v as f64)),
            Value::Float(v) => Ok(Value::Float(*v)),
            Value::Bool(v) => Ok(Value::Float(if *v { 1.0 } else { 0.0 })),
            Value::Text(s) => s.trim().parse::<f64>().map(Value::Float).map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
        ColumnType::Bool => match value {
            Value::Bool(v) => Ok(Value::Bool(*v)),
            Value::Int(v) => Ok(Value::Bool(*v != 0)),
            Value::Float(v) => Ok(Value::Bool(*v != 0.0)),
            Value::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "1" => Ok(Value::Bool(true)),
                "false" | "f" | "0" => Ok(Value::Bool(false)),
                _ => Err(mismatch()),
            },
            _ => Err(mismatch()),
        },
        ColumnType::Text => match value {
            Value::Text(s) => Ok(Value::Text(s.clone())),
            Value::Int(v) => Ok(Value::Text(v.to_string())),
            Value::Float(v) => {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                Ok(Value::Text(norm.to_string()))
            }
            Value::Bool(v) => Ok(Value::Text(if *v { "true" } else { "false" }.to_string())),
            Value::Date(days) => Ok(Value::Text(format_date(*days))),
            Value::Timestamp(micros) => Ok(Value::Text(format_timestamp(*micros))),
            Value::TimestampTz(micros) => Ok(Value::Text(format_timestamptz(*micros))),
            Value::Uuid(bytes) => Ok(Value::Text(format_uuid(bytes))),
            Value::Jsonb(v) => Ok(Value::Text(v.to_json_string())),
            Value::Array(items) => Ok(Value::Text(format_array(items))),
            Value::Inet(addr) => Ok(Value::Text(format_inet(addr))),
            Value::Blob(_) | Value::Null => Err(mismatch()),
        },
        ColumnType::Date => match value {
            Value::Date(days) => Ok(Value::Date(*days)),
            Value::Timestamp(micros) => Ok(Value::Date(micros.div_euclid(86_400_000_000) as i32)),
            Value::Text(s) => parse_date(s).map(Value::Date).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Timestamp => match value {
            Value::Timestamp(micros) | Value::TimestampTz(micros) => Ok(Value::Timestamp(*micros)),
            Value::Date(days) => Ok(Value::Timestamp((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamp(s).map(Value::Timestamp).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::TimestampTz => match value {
            Value::TimestampTz(micros) | Value::Timestamp(micros) => {
                Ok(Value::TimestampTz(*micros))
            }
            Value::Date(days) => Ok(Value::TimestampTz((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamptz(s).map(Value::TimestampTz).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Uuid => match value {
            Value::Uuid(bytes) => Ok(Value::Uuid(*bytes)),
            Value::Text(s) => parse_uuid(s).map(Value::Uuid).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Inet => match value {
            Value::Inet(addr) => Ok(Value::Inet(*addr)),
            Value::Text(s) => parse_inet(s).map(Value::Inet).ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Array => match value {
            Value::Array(items) => Ok(Value::Array(items.clone())),
            Value::Text(s) => parse_array_text(s)
                .map(|items| {
                    Value::Array(
                        items
                            .into_iter()
                            .map(|item| {
                                if item.eq_ignore_ascii_case("null") {
                                    Value::Null
                                } else {
                                    Value::Text(item)
                                }
                            })
                            .collect(),
                    )
                })
                .ok_or_else(mismatch),
            _ => Err(mismatch()),
        },
        ColumnType::Blob => match value {
            Value::Blob(bytes) => Ok(Value::Blob(bytes.clone())),
            Value::Text(s) => Ok(Value::Blob(s.as_bytes().to_vec())),
            _ => Err(mismatch()),
        },
        ColumnType::Jsonb => match value {
            Value::Jsonb(v) => Ok(Value::Jsonb(v.clone())),
            Value::Text(_) => value
                .coerce_for_column(ColumnType::Jsonb)
                .map_err(|_| mismatch()),
            _ => Err(mismatch()),
        },
    }
}

fn row_eval_scalar(schema: &TableSchema, row: &[Value], expr: &ScalarExpr) -> Result<Value, String> {
    match expr {
        ScalarExpr::Column(idx) => row
            .get(*idx)
            .cloned()
            .ok_or_else(|| format!("column index {idx} out of bounds")),
        ScalarExpr::Literal(v) => Ok(v.clone()),
        ScalarExpr::Neg(inner) => match row_eval_scalar(schema, row, inner)? {
            Value::Null => Ok(Value::Null),
            Value::Int(v) => v
                .checked_neg()
                .map(Value::Int)
                .ok_or_else(|| "integer overflow in unary '-'".to_string()),
            Value::Float(v) => Ok(Value::Float(-v)),
            other => Err(format!("unary '-' requires numeric operand, got {other:?}")),
        },
        ScalarExpr::Binary { op, left, right } => {
            let l = row_eval_scalar(schema, row, left)?;
            let r = row_eval_scalar(schema, row, right)?;
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            match (l, r) {
                (Value::Int(a), Value::Int(b)) => match op {
                    BinaryOp::Add => a
                        .checked_add(b)
                        .map(Value::Int)
                        .ok_or_else(|| "integer overflow in addition".to_string()),
                    BinaryOp::Sub => a
                        .checked_sub(b)
                        .map(Value::Int)
                        .ok_or_else(|| "integer overflow in subtraction".to_string()),
                    BinaryOp::Mul => a
                        .checked_mul(b)
                        .map(Value::Int)
                        .ok_or_else(|| "integer overflow in multiplication".to_string()),
                    BinaryOp::Div => {
                        if b == 0 {
                            return Err("division by zero".to_string());
                        }
                        a.checked_div(b)
                            .map(Value::Int)
                            .ok_or_else(|| "integer overflow in division".to_string())
                    }
                    BinaryOp::Mod => {
                        if b == 0 {
                            return Err("division by zero".to_string());
                        }
                        a.checked_rem(b)
                            .map(Value::Int)
                            .ok_or_else(|| "integer overflow in modulo".to_string())
                    }
                },
                (a, b) => {
                    let (a, b) = match (a, b) {
                        (Value::Int(x), Value::Float(y)) => (x as f64, y),
                        (Value::Float(x), Value::Int(y)) => (x, y as f64),
                        (Value::Float(x), Value::Float(y)) => (x, y),
                        (x, y) => {
                            return Err(format!(
                                "arithmetic operands {x:?} and {y:?} are not numeric"
                            ))
                        }
                    };
                    let value = match op {
                        BinaryOp::Add => a + b,
                        BinaryOp::Sub => a - b,
                        BinaryOp::Mul => a * b,
                        BinaryOp::Div => {
                            if b == 0.0 {
                                return Err("division by zero".to_string());
                            }
                            a / b
                        }
                        BinaryOp::Mod => a % b,
                    };
                    Ok(Value::Float(value))
                }
            }
        }
        ScalarExpr::Cast { expr, target } => {
            let value = row_eval_scalar(schema, row, expr)?;
            row_cast_value(&value, *target)
        }
        ScalarExpr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let operand_value = match operand {
                Some(operand) => Some(row_eval_scalar(schema, row, operand)?),
                None => None,
            };
            for (cond, result) in whens {
                let matched = if let Some(operand_value) = &operand_value {
                    let cond_value = row_eval_scalar(schema, row, cond)?;
                    !operand_value.is_null()
                        && !cond_value.is_null()
                        && cmp_value(operand_value, &cond_value) == Ordering::Equal
                } else {
                    match row_eval_scalar(schema, row, cond)? {
                        Value::Null | Value::Bool(false) => false,
                        Value::Bool(true) => true,
                        other => {
                            return Err(format!(
                                "CASE WHEN condition must be Bool, got {other:?}"
                            ))
                        }
                    }
                };
                if matched {
                    return row_eval_scalar(schema, row, result);
                }
            }
            match else_expr {
                Some(expr) => row_eval_scalar(schema, row, expr),
                None => Ok(Value::Null),
            }
        }
        ScalarExpr::Func { func, args } => {
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(row_eval_scalar(schema, row, arg)?);
            }
            let non_null = |v: Option<&Value>| v.is_none_or(|x| x.is_null());
            match func {
                ScalarFunc::Lower | ScalarFunc::Upper => match values.first() {
                    Some(Value::Null) => Ok(Value::Null),
                    Some(Value::Text(text)) => Ok(Value::Text(
                        if matches!(func, ScalarFunc::Lower) {
                            text.to_lowercase()
                        } else {
                            text.to_uppercase()
                        },
                    )),
                    other => Err(format!("lower/upper requires Text, got {other:?}")),
                },
                ScalarFunc::Length => match values.first() {
                    Some(Value::Null) => Ok(Value::Null),
                    Some(Value::Text(text)) => Ok(Value::Int(text.chars().count() as i64)),
                    Some(Value::Blob(bytes)) => Ok(Value::Int(bytes.len() as i64)),
                    other => Err(format!("length requires Text/Blob, got {other:?}")),
                },
                ScalarFunc::Abs => match values.first() {
                    Some(Value::Null) => Ok(Value::Null),
                    Some(Value::Int(v)) => v
                        .checked_abs()
                        .map(Value::Int)
                        .ok_or_else(|| "abs() integer overflow".to_string()),
                    Some(Value::Float(v)) => Ok(Value::Float(v.abs())),
                    other => Err(format!("abs requires numeric operand, got {other:?}")),
                },
                ScalarFunc::Round => {
                    let digits = if values.len() == 2 {
                        match values[1] {
                            Value::Null => return Ok(Value::Null),
                            Value::Int(v) => v as i32,
                            ref other => return Err(format!("round digits must be Int, got {other:?}")),
                        }
                    } else {
                        0
                    };
                    match values.first() {
                        Some(Value::Null) => Ok(Value::Null),
                        Some(Value::Int(v)) => {
                            if digits >= 0 {
                                Ok(Value::Int(*v))
                            } else {
                                let factor = 10f64.powi(-digits);
                                Ok(Value::Int(((*v as f64 / factor).round() * factor) as i64))
                            }
                        }
                        Some(Value::Float(v)) => {
                            let factor = 10f64.powi(digits);
                            Ok(Value::Float((v * factor).round() / factor))
                        }
                        other => Err(format!("round requires numeric operand, got {other:?}")),
                    }
                }
                ScalarFunc::Coalesce => Ok(values
                    .into_iter()
                    .find(|v| !v.is_null())
                    .unwrap_or(Value::Null)),
                ScalarFunc::Concat => {
                    let mut out = String::new();
                    for value in values {
                        match value {
                            Value::Null => {}
                            Value::Text(text) => out.push_str(&text),
                            other => {
                                return Err(format!(
                                    "concat requires Text arguments, got {other:?}"
                                ))
                            }
                        }
                    }
                    Ok(Value::Text(out))
                }
                ScalarFunc::Substr => {
                    if values.len() < 2 || values[0].is_null() || values[1].is_null() {
                        return Ok(Value::Null);
                    }
                    let Value::Text(text) = &values[0] else {
                        return Err("substr requires Text first argument".to_string());
                    };
                    let Value::Int(start) = values[1] else {
                        return Err("substr requires Int start".to_string());
                    };
                    let length = if values.len() == 3 {
                        if values[2].is_null() {
                            return Ok(Value::Null);
                        }
                        match values[2] {
                            Value::Int(n) if n >= 0 => Some(n as usize),
                            Value::Int(_) => {
                                return Err("substr length must be non-negative".to_string())
                            }
                            ref other => {
                                return Err(format!("substr length must be Int, got {other:?}"))
                            }
                        }
                    } else {
                        None
                    };
                    let start = if start <= 1 { 0 } else { (start - 1) as usize };
                    let chars: Vec<char> = text.chars().collect();
                    let slice: String = if start >= chars.len() {
                        String::new()
                    } else {
                        let end = length
                            .map(|len| start.saturating_add(len).min(chars.len()))
                            .unwrap_or(chars.len());
                        chars[start..end].iter().collect()
                    };
                    Ok(Value::Text(slice))
                }
                ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
                    if non_null(values.first()) || (values.len() == 2 && values[1].is_null()) {
                        return Ok(Value::Null);
                    }
                    let Value::Text(text) = &values[0] else {
                        return Err("trim requires Text first argument".to_string());
                    };
                    let char_set: Option<Vec<char>> = if values.len() == 2 {
                        let Value::Text(chars) = &values[1] else {
                            return Err("trim chars must be Text".to_string());
                        };
                        Some(chars.chars().collect())
                    } else {
                        None
                    };
                    let mut chars: Vec<char> = text.chars().collect();
                    let should_trim = |ch: char| match &char_set {
                        Some(set) => set.contains(&ch),
                        None => ch.is_whitespace(),
                    };
                    if matches!(func, ScalarFunc::Trim | ScalarFunc::Ltrim) {
                        let start = chars
                            .iter()
                            .position(|c| !should_trim(*c))
                            .unwrap_or(chars.len());
                        chars.drain(..start);
                    }
                    if matches!(func, ScalarFunc::Trim | ScalarFunc::Rtrim) {
                        while chars.last().is_some_and(|c| should_trim(*c)) {
                            chars.pop();
                        }
                    }
                    Ok(Value::Text(chars.into_iter().collect()))
                }
            }
        }
        ScalarExpr::Compare { left, op, right } => {
            let l = row_eval_scalar(schema, row, left)?;
            let r = row_eval_scalar(schema, row, right)?;
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            let ord = cmp_value(&l, &r);
            let matched = match op {
                CompareOp::Eq => ord == Ordering::Equal,
                CompareOp::Neq => ord != Ordering::Equal,
                CompareOp::Lt => ord == Ordering::Less,
                CompareOp::Le => ord != Ordering::Greater,
                CompareOp::Gt => ord == Ordering::Greater,
                CompareOp::Ge => ord != Ordering::Less,
            };
            Ok(Value::Bool(matched))
        }
        ScalarExpr::IsNull { expr, negated } => {
            let v = row_eval_scalar(schema, row, expr)?;
            Ok(Value::Bool(v.is_null() ^ *negated))
        }
        ScalarExpr::IsBool {
            expr,
            value,
            negated,
        } => {
            let v = row_eval_scalar(schema, row, expr)?;
            let matched = matches!(v, Value::Bool(b) if b == *value);
            Ok(Value::Bool(matched ^ *negated))
        }
        ScalarExpr::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => {
            let v = row_eval_scalar(schema, row, expr)?;
            let p = row_eval_scalar(schema, row, pattern)?;
            if v.is_null() || p.is_null() {
                return Ok(Value::Null);
            }
            let (Value::Text(text), Value::Text(pattern)) = (v, p) else {
                return Err("LIKE requires Text operands".to_string());
            };
            Ok(Value::Bool(
                row_like_match(&text, &pattern, *case_insensitive) ^ *negated,
            ))
        }
        ScalarExpr::LogicalAnd(left, right) => {
            let to_tri = |v: Value| -> Result<Option<bool>, String> {
                match v {
                    Value::Null => Ok(None),
                    Value::Bool(b) => Ok(Some(b)),
                    other => Err(format!("boolean operator requires Bool, got {other:?}")),
                }
            };
            let l = to_tri(row_eval_scalar(schema, row, left)?)?;
            let r = to_tri(row_eval_scalar(schema, row, right)?)?;
            let result = match (l, r) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            };
            Ok(result.map(Value::Bool).unwrap_or(Value::Null))
        }
        ScalarExpr::LogicalOr(left, right) => {
            let to_tri = |v: Value| -> Result<Option<bool>, String> {
                match v {
                    Value::Null => Ok(None),
                    Value::Bool(b) => Ok(Some(b)),
                    other => Err(format!("boolean operator requires Bool, got {other:?}")),
                }
            };
            let l = to_tri(row_eval_scalar(schema, row, left)?)?;
            let r = to_tri(row_eval_scalar(schema, row, right)?)?;
            let result = match (l, r) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            };
            Ok(result.map(Value::Bool).unwrap_or(Value::Null))
        }
        ScalarExpr::LogicalNot(inner) => match row_eval_scalar(schema, row, inner)? {
            Value::Null => Ok(Value::Null),
            Value::Bool(b) => Ok(Value::Bool(!b)),
            other => Err(format!("NOT requires Bool, got {other:?}")),
        },
    }
}

fn eval_filter_row(schema: &TableSchema, row: &[Value], expr: &FilterExpr) -> Tri {
    match expr {
        FilterExpr::Pred(pred) => eval_predicate(schema, row, pred),
        FilterExpr::ScalarCompare { left, op, right } => {
            let Ok(l) = row_eval_scalar(schema, row, left) else {
                return Tri::False;
            };
            let Ok(r) = row_eval_scalar(schema, row, right) else {
                return Tri::False;
            };
            if l.is_null() || r.is_null() {
                return Tri::Unknown;
            }
            let ord = cmp_value(&l, &r);
            let matched = match op {
                CompareOp::Eq => ord == Ordering::Equal,
                CompareOp::Neq => ord != Ordering::Equal,
                CompareOp::Lt => ord == Ordering::Less,
                CompareOp::Le => ord != Ordering::Greater,
                CompareOp::Gt => ord == Ordering::Greater,
                CompareOp::Ge => ord != Ordering::Less,
            };
            if matched { Tri::True } else { Tri::False }
        }
        FilterExpr::ScalarIsNull { expr, negated } => {
            let Ok(value) = row_eval_scalar(schema, row, expr) else {
                return Tri::False;
            };
            if value.is_null() ^ *negated {
                Tri::True
            } else {
                Tri::False
            }
        }
        FilterExpr::ScalarIsBool {
            expr,
            value,
            negated,
        } => {
            let Ok(actual) = row_eval_scalar(schema, row, expr) else {
                return Tri::False;
            };
            let matched = matches!(actual, Value::Bool(b) if b == *value);
            if matched ^ *negated {
                Tri::True
            } else {
                Tri::False
            }
        }
        FilterExpr::ScalarLike {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => {
            let Ok(value) = row_eval_scalar(schema, row, expr) else {
                return Tri::False;
            };
            let Ok(pat) = row_eval_scalar(schema, row, pattern) else {
                return Tri::False;
            };
            if value.is_null() || pat.is_null() {
                return Tri::Unknown;
            }
            let (Value::Text(text), Value::Text(pattern)) = (value, pat) else {
                return Tri::False;
            };
            let matched = row_like_match(&text, &pattern, *case_insensitive);
            if matched ^ *negated {
                Tri::True
            } else {
                Tri::False
            }
        }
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
        system_time: None,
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
    CountDistinct(BTreeSet<Vec<u8>>),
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
            AggFunc::Count | AggFunc::CountCol(_) => AggState::Count(0),
            AggFunc::CountDistinct(_) => AggState::CountDistinct(BTreeSet::new()),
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
            (AggState::Count(c), AggFunc::CountCol(col)) => {
                if !row[col].is_null() {
                    *c += 1;
                }
            }
            (AggState::CountDistinct(seen), AggFunc::CountDistinct(col)) => {
                if !row[col].is_null() {
                    seen.insert(axion_schema::codec::encode_key_value(&row[col]));
                }
            }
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
            AggState::CountDistinct(seen) => Value::Int(seen.len() as i64),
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
    if query.group_by.is_empty() && query.group_by_exprs.is_empty() {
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
            let key: Vec<Value> = if !query.group_by_exprs.is_empty() {
                query
                    .group_by_exprs
                    .iter()
                    .map(|(_, expr)| row_eval_scalar(schema, row, expr).unwrap_or(Value::Null))
                    .collect()
            } else {
                query.group_by.iter().map(|&c| row[c].clone()).collect()
            };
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

fn cmp_order_values(a: &Value, b: &Value, asc: bool) -> Ordering {
    let ord = match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if asc {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if asc {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_value(a, b);
            if asc {
                ord
            } else {
                ord.reverse()
            }
        }
    };
    ord
}

pub(crate) fn row_eval_rows(
    schema: &TableSchema,
    rows: &[Vec<Value>],
    query: &AnalyticalQuery,
    meta: &QueryMeta,
) -> Vec<Vec<Value>> {
    let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
    for row in rows {
        if let Some(expr) = &query.filter {
            if !row_matches_filter(schema, row, expr) {
                continue;
            }
        }
        let out_row: Vec<Value> = if !meta.select_exprs.is_empty() {
            meta.select_exprs
                .iter()
                .map(|(_, expr)| row_eval_scalar(schema, row, expr).unwrap_or(Value::Null))
                .collect()
        } else {
            meta.projection
                .iter()
                .map(|&idx| row[idx].clone())
                .collect()
        };
        let keys: Vec<Value> = if !query.order_by_exprs.is_empty() {
            query
                .order_by_exprs
                .iter()
                .map(|(expr, _)| row_eval_scalar(schema, row, expr).unwrap_or(Value::Null))
                .collect()
        } else {
            Vec::new()
        };
        keyed.push((out_row, keys));
    }
    let mut out: Vec<Vec<Value>> = if !query.order_by_exprs.is_empty() {
        keyed.sort_by(|(_, a), (_, b)| {
            for (idx, (_, asc)) in query.order_by_exprs.iter().enumerate() {
                let ord = cmp_order_values(&a[idx], &b[idx], *asc);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
        keyed.into_iter().map(|(row, _)| row).collect()
    } else {
        let mut out: Vec<Vec<Value>> = keyed.into_iter().map(|(row, _)| row).collect();
        sort_rows(&mut out, &meta.order_by);
        out
    };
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
