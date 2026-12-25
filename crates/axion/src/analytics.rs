//! Analytics serving surface behind the optional `analytics` feature.
//!
//! This module exposes a small verified bridge from the facade's row engine to
//! the compiled columnar/Arrow crates: read-only SQL result export as a
//! deterministic Arrow IPC stream (`analytics_query`) and projected row-table
//! scans as a contiguous `ColumnBatch` (`analytics_table_batch`). It does not
//! claim a separate analytics listener or hybrid planner integration; those
//! remain separate phases (see `docs/facade.md`).

use axion_columnar::{ColumnBatch, TableColumnarExport};
use axion_schema::{ColumnType, QueryResult, Value};

use crate::error::AxionError;
use crate::profile::CapabilityId;
use crate::Axion;

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsQueryResult {
    pub columns: Vec<(String, ColumnType)>,
    pub rows: Vec<Vec<Value>>,
    /// Deterministic Arrow IPC stream for the result batch (std-only writer).
    pub ipc_stream: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsTableBatch {
    pub batch: ColumnBatch,
    /// Deterministic Arrow IPC stream for the projected table batch.
    pub ipc_stream: Vec<u8>,
}

impl Axion {
    fn require_analytics_capability(&self) -> Result<(), AxionError> {
        if !self
            .profile
            .capabilities()
            .contains(CapabilityId::Analytics)
        {
            return Err(AxionError::CapabilityNotEnabled("analytics".to_string()));
        }
        Ok(())
    }

    /// Executes read-only SQL and exports the row result as a deterministic
    /// Arrow IPC stream. Mutating statements fail closed; the lexical gate
    /// accepts `SELECT`/`WITH`/`SHOW`/`EXPLAIN`-prefixed statements only.
    pub fn analytics_query(&mut self, sql: &str) -> Result<AnalyticsQueryResult, AxionError> {
        self.require_analytics_capability()?;
        let trimmed = sql.trim_start();
        let first: String = trimmed
            .chars()
            .take_while(|c| c.is_ascii_alphabetic())
            .collect::<String>()
            .to_ascii_uppercase();
        if !matches!(first.as_str(), "SELECT" | "WITH" | "SHOW" | "EXPLAIN") {
            return Err(AxionError::Analytics(
                "analytics_query only accepts read-only SELECT/WITH/SHOW/EXPLAIN statements"
                    .to_string(),
            ));
        }
        let results = self.execute_sql(sql)?;
        let mut columns = Vec::new();
        let mut rows = Vec::new();
        for result in results {
            if let QueryResult::Rows {
                columns: c,
                rows: r,
                ..
            } = result
            {
                columns = c;
                rows = r;
            }
        }
        if columns.is_empty() {
            return Err(AxionError::Analytics(
                "analytics_query did not produce a row set".to_string(),
            ));
        }
        let ipc_stream = axion_arrow::rows_to_ipc_stream(&columns, &rows)?;
        Ok(AnalyticsQueryResult {
            columns,
            rows,
            ipc_stream,
        })
    }

    /// Exports the current rows of `table` (optionally projected by column
    /// name) through the columnar batch bridge, plus its deterministic Arrow
    /// IPC stream.
    pub fn analytics_table_batch(
        &mut self,
        table: &str,
        projection: Option<&[String]>,
    ) -> Result<AnalyticsTableBatch, AxionError> {
        self.require_analytics_capability()?;
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        let projected_refs: Option<Vec<&str>> =
            projection.map(|cols| cols.iter().map(String::as_str).collect());
        let batch = match engine {
            crate::Engine::Disk(e) => e.export_table_batch(table, projected_refs.as_deref())?,
            crate::Engine::Memory(e) => e.export_table_batch(table, projected_refs.as_deref())?,
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridDisk(e) => {
                e.engine().export_table_batch(table, projected_refs.as_deref())?
            }
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridMemory(e) => {
                e.engine().export_table_batch(table, projected_refs.as_deref())?
            }
        };
        let ipc_stream = axion_arrow::rows_to_ipc_stream(&batch.schema, &batch_rows(&batch))?;
        Ok(AnalyticsTableBatch { batch, ipc_stream })
    }
}

fn batch_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    (0..batch.num_rows)
        .map(|row| {
            batch
                .columns
                .iter()
                .map(|col| col.get_value(row))
                .collect::<Vec<_>>()
        })
        .collect()
}
