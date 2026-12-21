//! Durable schema catalog, typed rows, secondary indexes, and SQL engine (`axion-schema`).

pub mod catalog;
pub mod codec;
pub mod sql;
pub mod types;

pub use catalog::{CatalogInfo, TableEngine};
pub use sql::{QueryResult, ScanPlan};
pub use types::{
    cmp_value, ColumnDef, ColumnType, IndexDef, RowFilter, SchemaError, TableSchema, Value,
};
