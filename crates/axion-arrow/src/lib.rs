//! Optional external Apache Arrow / DataFusion integration for AxionDB.
//!
//! The bridge is strictly feature-gated and lives in its own crate so the core kernel
//! crates (`axion-hal`, `axion-wal`, `axion-storage`, `axion-consensus`, `axion-db`,
//! `axion-schema`, `axion-columnar`, `axion-codegen`) stay dependency-free `std`-only.
//!
//! - `--features arrow`: convert Axion `ColumnBatch` / `ColumnarExport` data to Arrow
//!   `RecordBatch` without touching kernel traits, and read/write Arrow IPC streams
//!   with the Apache Arrow IPC implementation.
//! - `--features parquet`: export/import lakehouse tables, `ColumnBatch`es, and Axion tables as
//!   Parquet with typed schema mapping, metadata, row-group stats, and SNAPPY compression.
//! - `--features datafusion`: additionally register exported batches and lakehouse tables
//!   (`TableProvider` with projection/filter/limit pushdown) with a DataFusion `SessionContext`.
//!
//! Without features, [`rows_to_ipc_stream`] provides a deterministic std-only Arrow IPC
//! stream writer used by `axion-sql-http`.

#[cfg(feature = "arrow")]
mod arrow_bridge;
#[cfg(feature = "datafusion")]
mod datafusion_bridge;
mod ipc;
#[cfg(feature = "arrow")]
mod ipc_arrow;
#[cfg(feature = "parquet")]
mod parquet_bridge;

#[cfg(feature = "arrow")]
pub use arrow_bridge::{
    column_batch_to_record_batch, export_columnar_to_record_batch, kv_columns_to_record_batch,
    table_to_record_batch,
};
#[cfg(feature = "parquet")]
pub use parquet_bridge::{
    export_column_batch_parquet, export_column_batch_parquet_with_specs,
    export_lakehouse_parquet, export_record_batch_parquet, export_table_engine_parquet,
    import_lakehouse_parquet, import_table_engine_parquet, parquet_file_summary,
    parquet_to_column_batch, read_parquet_table, ParquetCompression, ParquetConnectorError,
    ParquetExportOptions, ParquetFileSummary, ParquetImportMode, ParquetImportOptions,
    ParquetTableData, ParquetTableImportMode, ParquetTableImportOptions,
    ParquetTableImportSummary, PARQUET_FORMAT_KEY, PARQUET_FORMAT_VERSION,
    PARQUET_PRIMARY_KEY_KEY,
};
#[cfg(feature = "datafusion")]
pub use datafusion_bridge::{
    query_lakehouse_sql, query_lakehouse_sql_sync, register_column_batch,
    register_columnar_export, register_lakehouse_table, register_table_engine,
    LakehouseQueryResult, LakehouseTableProvider,
};
pub use ipc::rows_to_ipc_stream;
#[cfg(feature = "arrow")]
pub use ipc_arrow::{ipc_stream_to_record_batches, record_batch_to_ipc_stream};

pub const ARROW_BRIDGE_ENABLED: bool = cfg!(feature = "arrow");
pub const DATAFUSION_BRIDGE_ENABLED: bool = cfg!(feature = "datafusion");
pub const PARQUET_BRIDGE_ENABLED: bool = cfg!(feature = "parquet");
