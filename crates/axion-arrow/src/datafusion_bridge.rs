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
