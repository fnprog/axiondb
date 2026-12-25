//! DataFusion `SessionContext` registration helpers for AxionDB tables and `ColumnarExport`.

use std::sync::Arc;

use axion_columnar::TableColumnarExport;
use axion_hal::Environment;
use axion_schema::TableEngine;
use axion_storage::ColumnarExport;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::prelude::SessionContext;

use crate::{column_batch_to_record_batch, kv_columns_to_record_batch};

fn to_df_error(err: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

/// Snapshots an Axion `ColumnBatch` into a DataFusion `MemTable` named `name`.
pub fn register_column_batch(
    ctx: &SessionContext,
    name: &str,
    batch: &axion_columnar::ColumnBatch,
) -> DfResult<()> {
    let record_batch = column_batch_to_record_batch(batch).map_err(to_df_error)?;
    let schema = record_batch.schema();
    let table = MemTable::try_new(schema, vec![vec![record_batch]])?;
    ctx.register_table(name, Arc::new(table))?;
    Ok(())
}

/// Exports an Axion table through `TableColumnarExport` and registers it with DataFusion.
pub fn register_table_engine<E: Environment>(
    ctx: &SessionContext,
    name: &str,
    engine: &TableEngine<E>,
    table: &str,
    projected: Option<&[&str]>,
) -> DfResult<()> {
    let batch = engine
        .export_table_batch(table, projected)
        .map_err(to_df_error)?;
    register_column_batch(ctx, name, &batch)
}

/// Exports a `ColumnarExport` source (e.g. `RowStore`) and registers it with DataFusion.
pub fn register_columnar_export<T: ColumnarExport>(
    ctx: &SessionContext,
    name: &str,
    source: &T,
) -> DfResult<()> {
    let (keys, values) = source.export_kv_columns();
    let record_batch = kv_columns_to_record_batch(&keys, &values).map_err(to_df_error)?;
    let schema = record_batch.schema();
    let table = MemTable::try_new(schema, vec![vec![record_batch]])?;
    ctx.register_table(name, Arc::new(table))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Lakehouse `TableProvider` integration (projection/filter/limit pushdown)
// ---------------------------------------------------------------------------

use std::fmt;
use std::sync::{Arc as StdArc, Mutex};

use arrow_array::RecordBatch as LakeRecordBatch;
use arrow_schema::{Field as LakeField, Schema as LakeSchema, SchemaRef as LakeSchemaRef};
use axion_columnar::{ColumnPredicate, FilterExpr as AxionFilterExpr};
use axion_lakehouse::{ColumnSpec as LakeColumnSpec, Lakehouse, ObjectStore, ScanStats, TableRef};
use axion_schema::{ColumnType, Value};
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::{
    Expr as LakeExpr, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::scalar::ScalarValue;

use crate::arrow_bridge::{arrow_datatype, column_to_arrow};

fn lake_arrow_schema(specs: &[LakeColumnSpec]) -> LakeSchemaRef {
    let fields: Vec<LakeField> = specs
        .iter()
        .map(|spec| {
            LakeField::new(
                &spec.name,
                arrow_datatype(spec.col_type),
                spec.nullable,
            )
        })
        .collect();
    StdArc::new(LakeSchema::new(fields))
}

fn scalar_to_value(scalar: &ScalarValue, col_type: ColumnType) -> Option<Value> {
    use axion_schema::Value as V;
    match (col_type, scalar) {
        (ColumnType::Int, ScalarValue::Int64(Some(v))) => Some(V::Int(*v)),
        (ColumnType::Int, ScalarValue::Int32(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::Int16(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::Int8(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::UInt8(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::UInt16(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::UInt32(Some(v))) => Some(V::Int(*v as i64)),
        (ColumnType::Int, ScalarValue::UInt64(Some(v))) => i64::try_from(*v).ok().map(V::Int),
        (ColumnType::Float, ScalarValue::Float16(Some(v))) => Some(V::Float(v.to_f64())),
        (ColumnType::Float, ScalarValue::Float32(Some(v))) => Some(V::Float(*v as f64)),
        (ColumnType::Float, ScalarValue::Int32(Some(v))) => Some(V::Float(*v as f64)),
        (ColumnType::Float, ScalarValue::Int16(Some(v))) => Some(V::Float(*v as f64)),
        (ColumnType::Float, ScalarValue::Int8(Some(v))) => Some(V::Float(*v as f64)),
        (ColumnType::Float, ScalarValue::Float64(Some(v))) => Some(V::Float(*v)),
        (ColumnType::Float, ScalarValue::Int64(Some(v))) => Some(V::Float(*v as f64)),
        (ColumnType::Bool, ScalarValue::Boolean(Some(v))) => Some(V::Bool(*v)),
        (ColumnType::Text, ScalarValue::Utf8(Some(v)))
        | (ColumnType::Text, ScalarValue::Utf8View(Some(v)))
        | (ColumnType::Text, ScalarValue::LargeUtf8(Some(v))) => Some(V::Text(v.clone())),
        (ColumnType::Blob, ScalarValue::Binary(Some(v)))
        | (ColumnType::Blob, ScalarValue::LargeBinary(Some(v)))
        | (ColumnType::Blob, ScalarValue::BinaryView(Some(v))) => Some(V::Blob(v.clone())),
        (ColumnType::Date, ScalarValue::Date32(Some(v))) => Some(V::Date(*v)),
        (ColumnType::Timestamp, ScalarValue::TimestampMicrosecond(Some(v), _)) => {
            Some(V::Timestamp(*v))
        }
        _ => None,
    }
}

fn column_info(expr: &LakeExpr, schema: &LakeSchema) -> Option<(usize, ColumnType)> {
    match expr {
        LakeExpr::Column(col) => {
            let idx = schema.index_of(&col.name).ok()?;
            let ty = crate::arrow_bridge::column_type_from_arrow(schema.field(idx).data_type()).ok()?;
            Some((idx, ty))
        }
        _ => None,
    }
}

fn flipped(op: &Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::NotEq => Some(Operator::NotEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

fn binary_to_filter(
    left: &LakeExpr,
    op: &Operator,
    right: &LakeExpr,
    schema: &LakeSchema,
) -> Option<AxionFilterExpr> {
    match op {
        Operator::And => {
            let l = lake_expr_to_filter(left, schema)?;
            let r = lake_expr_to_filter(right, schema)?;
            return Some(AxionFilterExpr::and(vec![l, r]));
        }
        Operator::Or => {
            let l = lake_expr_to_filter(left, schema)?;
            let r = lake_expr_to_filter(right, schema)?;
            return Some(AxionFilterExpr::or(vec![l, r]));
        }
        _ => {}
    }
    let (idx, col_type, value, op) = if let Some((idx, col_type)) = column_info(left, schema) {
        let LakeExpr::Literal(scalar, _) = right else {
            return None;
        };
        let value = scalar_to_value(scalar, col_type)?;
        (idx, col_type, value, op.clone())
    } else if let Some((idx, col_type)) = column_info(right, schema) {
        let LakeExpr::Literal(scalar, _) = left else {
            return None;
        };
        let value = scalar_to_value(scalar, col_type)?;
        (idx, col_type, value, flipped(op)?)
    } else {
        return None;
    };
    let _ = col_type;
    let pred = match op {
        Operator::Eq => ColumnPredicate::Eq(idx, value),
        Operator::NotEq => ColumnPredicate::Neq(idx, value),
        Operator::Lt => ColumnPredicate::Lt(idx, value),
        Operator::LtEq => ColumnPredicate::Le(idx, value),
        Operator::Gt => ColumnPredicate::Gt(idx, value),
        Operator::GtEq => ColumnPredicate::Ge(idx, value),
        _ => return None,
    };
    Some(AxionFilterExpr::pred(pred))
}

fn lake_expr_to_filter(expr: &LakeExpr, schema: &LakeSchema) -> Option<AxionFilterExpr> {
    match expr {
        LakeExpr::BinaryExpr(binary) => {
            binary_to_filter(&binary.left, &binary.op, &binary.right, schema)
        }
        LakeExpr::Not(inner) => Some(AxionFilterExpr::not(lake_expr_to_filter(inner, schema)?)),
        LakeExpr::IsNull(inner) => {
            let (idx, _) = column_info(inner, schema)?;
            Some(AxionFilterExpr::pred(ColumnPredicate::IsNull(idx)))
        }
        LakeExpr::IsNotNull(inner) => {
            let (idx, _) = column_info(inner, schema)?;
            Some(AxionFilterExpr::pred(ColumnPredicate::IsNotNull(idx)))
        }
        other => lake_expr_to_filter_more(other, schema),
    }
}

fn literal_value_for_column(expr: &LakeExpr, col_type: ColumnType) -> Option<Value> {
    let LakeExpr::Literal(scalar, _) = expr else {
        return None;
    };
    let value = scalar_to_value(scalar, col_type)?;
    value.coerce_for_column(col_type).ok()
}

fn float_literal_for_col(expr: &LakeExpr, col_type: ColumnType) -> Option<Value> {
    literal_value_for_column(expr, col_type)
}

fn lake_expr_to_filter_more(expr: &LakeExpr, schema: &LakeSchema) -> Option<AxionFilterExpr> {
    match expr {
        LakeExpr::Like(like) => {
            let (idx, col_type) = column_info(&like.expr, schema)?;
            if col_type != ColumnType::Text
                || !matches!(like.escape_char, None | Some('\\'))
            {
                return None;
            }
            let LakeExpr::Literal(ScalarValue::Utf8(Some(pattern)), _) = like.pattern.as_ref()
            else {
                return None;
            };
            Some(AxionFilterExpr::pred(ColumnPredicate::Like {
                col: idx,
                pattern: pattern.clone(),
                case_insensitive: like.case_insensitive,
                negated: like.negated,
            }))
        }
        LakeExpr::InList(in_list) => {
            let (idx, col_type) = column_info(&in_list.expr, schema)?;
            let mut values = Vec::with_capacity(in_list.list.len());
            for item in &in_list.list {
                values.push(float_literal_for_col(item, col_type)?);
            }
            Some(AxionFilterExpr::pred(ColumnPredicate::In {
                col: idx,
                values,
                negated: in_list.negated,
            }))
        }
        LakeExpr::Between(between) => {
            let (idx, col_type) = column_info(&between.expr, schema)?;
            let low = float_literal_for_col(&between.low, col_type)?;
            let high = float_literal_for_col(&between.high, col_type)?;
            Some(AxionFilterExpr::pred(ColumnPredicate::Between {
                col: idx,
                low,
                high,
                negated: between.negated,
            }))
        }
        LakeExpr::IsTrue(inner) => {
            let (idx, col_type) = column_info(inner, schema)?;
            if col_type != ColumnType::Bool {
                return None;
            }
            Some(AxionFilterExpr::pred(ColumnPredicate::IsBool {
                col: idx,
                value: true,
                negated: false,
            }))
        }
        LakeExpr::IsFalse(inner) => {
            let (idx, col_type) = column_info(inner, schema)?;
            if col_type != ColumnType::Bool {
                return None;
            }
            Some(AxionFilterExpr::pred(ColumnPredicate::IsBool {
                col: idx,
                value: false,
                negated: false,
            }))
        }
        LakeExpr::IsNotTrue(inner) => {
            let (idx, col_type) = column_info(inner, schema)?;
            if col_type != ColumnType::Bool {
                return None;
            }
            Some(AxionFilterExpr::pred(ColumnPredicate::IsBool {
                col: idx,
                value: true,
                negated: true,
            }))
        }
        LakeExpr::IsNotFalse(inner) => {
            let (idx, col_type) = column_info(inner, schema)?;
            if col_type != ColumnType::Bool {
                return None;
            }
            Some(AxionFilterExpr::pred(ColumnPredicate::IsBool {
                col: idx,
                value: false,
                negated: true,
            }))
        }
        LakeExpr::IsUnknown(inner) | LakeExpr::IsNotUnknown(inner) => {
            let (idx, col_type) = column_info(inner, schema)?;
            if col_type != ColumnType::Bool {
                return None;
            }
            let negated = matches!(expr, LakeExpr::IsNotUnknown(_));
            Some(AxionFilterExpr::pred(if negated {
                ColumnPredicate::IsNotNull(idx)
            } else {
                ColumnPredicate::IsNull(idx)
            }))
        }
        _ => None,
    }
}

/// DataFusion `TableProvider` querying a lakehouse table snapshot/branch/tag with pushdown.
pub struct LakehouseTableProvider<S: ObjectStore + Send + 'static> {
    lakehouse: Mutex<Lakehouse<S>>,
    table: String,
    table_ref: TableRef,
    schema: LakeSchemaRef,
    last_scan_stats: Mutex<ScanStats>,
}

impl<S: ObjectStore + Send + 'static> fmt::Debug for LakehouseTableProvider<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LakehouseTableProvider")
            .field("table", &self.table)
            .field("table_ref", &self.table_ref)
            .field("schema", &self.schema)
            .finish()
    }
}

impl<S: ObjectStore + Send + 'static> LakehouseTableProvider<S> {
    pub fn new(
        mut lakehouse: Lakehouse<S>,
        table: &str,
        table_ref: TableRef,
    ) -> DfResult<Self> {
        let manifest = lakehouse
            .resolve_manifest(table, &table_ref)
            .map_err(to_df_error)?;
        let schema = lake_arrow_schema(&manifest.schema);
        Ok(Self {
            lakehouse: Mutex::new(lakehouse),
            table: table.to_string(),
            table_ref,
            schema,
            last_scan_stats: Mutex::new(ScanStats::default()),
        })
    }

    pub fn table_ref(&self) -> &TableRef {
        &self.table_ref
    }

    /// Pushdown/pruning counters from the most recent provider scan.
    pub fn last_scan_stats(&self) -> ScanStats {
        self.last_scan_stats
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    fn apply_filters_and_projection(
        &self,
        projection: Option<&[usize]>,
        filters: &[LakeExpr],
        limit: Option<usize>,
    ) -> DfResult<Vec<LakeRecordBatch>> {
        let pushable: Vec<AxionFilterExpr> = filters
            .iter()
            .filter_map(|expr| lake_expr_to_filter(expr, &self.schema))
            .collect();
        let axion_filter = if pushable.is_empty() {
            None
        } else if pushable.len() == 1 {
            Some(pushable.into_iter().next().unwrap())
        } else {
            Some(AxionFilterExpr::and(pushable))
        };
        let projected_names: Option<Vec<String>> = match projection {
            Some(indices) => {
                let mut names = Vec::with_capacity(indices.len());
                for &idx in indices {
                    let field = self.schema.fields().get(idx).ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "projection index {idx} out of range for table {}",
                            self.table
                        ))
                    })?;
                    names.push(field.name().clone());
                }
                Some(names)
            }
            None => None,
        };
        let planned_schema: LakeSchemaRef = match projection {
            Some(indices) => StdArc::new(self.schema.project(indices)?),
            None => self.schema.clone(),
        };
        let (batch, scan_stats) = {
            let mut guard = self
                .lakehouse
                .lock()
                .map_err(|_| DataFusionError::Execution("lakehouse mutex poisoned".to_string()))?;
            guard
                .scan_batch_with_stats(
                    &self.table,
                    &self.table_ref,
                    axion_filter.as_ref(),
                    projected_names.as_deref(),
                    limit,
                )
                .map_err(to_df_error)?
        };
        if let Ok(mut stats) = self.last_scan_stats.lock() {
            *stats = scan_stats;
        }
        let row_count = batch.num_rows;
        if batch.schema.len() != planned_schema.fields().len() {
            return Err(DataFusionError::Execution(
                "lakehouse projection returned wrong column count".to_string(),
            ));
        }
        let mut arrays = Vec::with_capacity(batch.columns.len());
        for (idx, col) in batch.columns.iter().enumerate() {
            let (name, ty) = &batch.schema[idx];
            let field = planned_schema.field(idx);
            let expected_ty = crate::arrow_bridge::column_type_from_arrow(field.data_type())
                .map_err(DataFusionError::Execution)?;
            if field.name() != name || expected_ty != *ty {
                return Err(DataFusionError::Execution(format!(
                    "lakehouse projected column {idx} mismatch: got ({name}, {ty:?})"
                )));
            }
            arrays.push(column_to_arrow(col).map_err(to_df_error)?);
        }
        let record = if planned_schema.fields().is_empty() {
            use arrow_array::RecordBatchOptions;
            LakeRecordBatch::try_new_with_options(
                planned_schema.clone(),
                arrays,
                &RecordBatchOptions::new().with_row_count(Some(row_count)),
            )?
        } else {
            LakeRecordBatch::try_new(planned_schema.clone(), arrays)?
        };
        Ok(vec![record])
    }
}

#[async_trait::async_trait]
impl<S: ObjectStore + Send + 'static> TableProvider for LakehouseTableProvider<S> {
    fn schema(&self) -> LakeSchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&LakeExpr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if lake_expr_to_filter(expr, &self.schema).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[LakeExpr],
        limit: Option<usize>,
    ) -> DfResult<StdArc<dyn ExecutionPlan>> {
        let records = self.apply_filters_and_projection(projection, filters, limit)?;
        let output_schema = match projection {
            Some(indices) => StdArc::new(self.schema.project(indices)?),
            None => self.schema.clone(),
        };
        let source = MemorySourceConfig::try_new(&[records], output_schema, None)?;
        Ok(DataSourceExec::from_data_source(source))
    }
}

/// Registers a lakehouse table snapshot/branch/tag as a DataFusion table provider.
pub fn register_lakehouse_table<S: ObjectStore + Send + 'static>(
    ctx: &SessionContext,
    name: &str,
    lakehouse: Lakehouse<S>,
    table: &str,
    table_ref: TableRef,
) -> DfResult<()> {
    let provider = LakehouseTableProvider::new(lakehouse, table, table_ref)?;
    ctx.register_table(name, StdArc::new(provider))?;
    Ok(())
}

/// Result of a DataFusion SQL query over a registered lakehouse table.
#[derive(Debug, Clone, PartialEq)]
pub struct LakehouseQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<axion_schema::Value>>,
}

/// Registers one lakehouse table into a fresh `SessionContext` and executes `sql`.
pub async fn query_lakehouse_sql<S: ObjectStore + Send + 'static>(
    lakehouse: Lakehouse<S>,
    table: &str,
    table_ref: TableRef,
    register_as: &str,
    sql: &str,
) -> DfResult<LakehouseQueryResult> {
    let ctx = SessionContext::new();
    register_lakehouse_table(&ctx, register_as, lakehouse, table, table_ref)?;
    let df = ctx.sql(sql).await?;
    let columns: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let batches = df.collect().await?;
    let mut rows = Vec::new();
    for batch in batches {
        let (col_batch, _) =
            crate::arrow_bridge::record_batch_to_column_batch(&batch).map_err(to_df_error)?;
        rows.extend(axion_lakehouse::rows_from_batch(&col_batch));
    }
    Ok(LakehouseQueryResult { columns, rows })
}

/// Blocking convenience wrapper around [`query_lakehouse_sql`] for CLI/tests.
pub fn query_lakehouse_sql_sync<S: ObjectStore + Send + 'static>(
    lakehouse: Lakehouse<S>,
    table: &str,
    table_ref: TableRef,
    register_as: &str,
    sql: &str,
) -> DfResult<LakehouseQueryResult> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    runtime.block_on(query_lakehouse_sql(
        lakehouse,
        table,
        table_ref,
        register_as,
        sql,
    ))
}
