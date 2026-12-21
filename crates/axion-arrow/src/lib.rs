//! Optional external Apache Arrow / DataFusion integration for AxionDB.
//!
//! The bridge is strictly feature-gated and lives in its own crate so the core kernel
//! crates (`axion-hal`, `axion-wal`, `axion-storage`, `axion-consensus`, `axion-db`,
//! `axion-schema`, `axion-columnar`, `axion-codegen`) stay dependency-free `std`-only.
//!
//! - `--features arrow`: convert Axion `ColumnBatch` / `ColumnarExport` data to Arrow
//!   `RecordBatch` without touching kernel traits.
//! - `--features datafusion`: additionally register exported batches with a DataFusion
//!   `SessionContext` for external SQL/analytical execution.

#[cfg(feature = "arrow")]
mod arrow_bridge;
#[cfg(feature = "datafusion")]
mod datafusion_bridge;

#[cfg(feature = "arrow")]
pub use arrow_bridge::{
    column_batch_to_record_batch, export_columnar_to_record_batch, kv_columns_to_record_batch,
    table_to_record_batch,
};
#[cfg(feature = "datafusion")]
pub use datafusion_bridge::{
    register_column_batch, register_columnar_export, register_table_engine,
};

pub const ARROW_BRIDGE_ENABLED: bool = cfg!(feature = "arrow");
pub const DATAFUSION_BRIDGE_ENABLED: bool = cfg!(feature = "datafusion");
