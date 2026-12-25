//! Feature-gated hybrid row/columnar/lakehouse facade surface (`hybrid` feature).
//!
//! When the active profile includes the `hybrid` capability, the facade owns a
//! deterministic `HybridTable` around its single `TableEngine`. Normal
//! `Axion::execute_sql`/`query` calls route eligible single-table `SELECT`s
//! through the conservative hybrid planner (`Row`/`Columnar`/`Cold`) and fall
//! back to the row engine for everything else. Transactions, row filters,
//! savepoints, checkpoints, reopen, and SQL error semantics stay on the
//! authoritative row engine.

use axion_hal::{Environment, OsEnv, SimEnv};
use axion_manifest::{AxionManifest, TableLayout};
use axion_hybrid::{HybridTable, RoutedSqlResult, SqlQueryResult};
use axion_schema::RowFilter;

use crate::error::AxionError;
use crate::profile::CapabilityId;
use crate::{Axion, Engine};

pub enum HybridBackend<'a> {
    Disk(&'a mut HybridTable<OsEnv>),
    Memory(&'a mut HybridTable<SimEnv>),
}

impl<'a> HybridBackend<'a> {
    fn route_query_sql(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: axion_hybrid::ReadConsistency,
    ) -> Result<SqlQueryResult, AxionError> {
        match self {
            HybridBackend::Disk(table) => table
                .route_query_sql(sql, row_filters, consistency)
                .map_err(AxionError::from),
            HybridBackend::Memory(table) => table
                .route_query_sql(sql, row_filters, consistency)
                .map_err(AxionError::from),
        }
    }

    fn execute_sql_routed(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: axion_hybrid::ReadConsistency,
    ) -> Result<RoutedSqlResult, AxionError> {
        match self {
            HybridBackend::Disk(table) => table
                .execute_sql_routed(sql, row_filters, consistency)
                .map_err(AxionError::from),
            HybridBackend::Memory(table) => table
                .execute_sql_routed(sql, row_filters, consistency)
                .map_err(AxionError::from),
        }
    }

    fn refresh(&mut self, table: &str) -> Result<axion_hybrid::ProjectionManifest, AxionError> {
        match self {
            HybridBackend::Disk(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.refresh().map_err(AxionError::from)
            }
            HybridBackend::Memory(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.refresh().map_err(AxionError::from)
            }
        }
    }

    #[cfg(feature = "hybrid-lakehouse")]
    fn refresh_cold(&mut self, table: &str) -> Result<axion_hybrid::ColdManifest, AxionError> {
        match self {
            HybridBackend::Disk(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.refresh_cold().map_err(AxionError::from)
            }
            HybridBackend::Memory(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.refresh_cold().map_err(AxionError::from)
            }
        }
    }

    fn stats(&mut self, table: &str) -> Result<axion_hybrid::HybridStats, AxionError> {
        match self {
            HybridBackend::Disk(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.stats().map_err(AxionError::from)
            }
            HybridBackend::Memory(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.stats().map_err(AxionError::from)
            }
        }
    }
}

impl Axion {
    fn hybrid_backend_mut(&mut self) -> Result<HybridBackend<'_>, AxionError> {
        if !self.profile.capabilities().contains(CapabilityId::Hybrid) {
            return Err(AxionError::CapabilityNotEnabled("hybrid".to_string()));
        }
        match self.engine.as_mut() {
            Some(Engine::HybridDisk(table)) => Ok(HybridBackend::Disk(table)),
            Some(Engine::HybridMemory(table)) => Ok(HybridBackend::Memory(table)),
            Some(_) => Err(AxionError::CapabilityNotEnabled("hybrid".to_string())),
            None => Err(AxionError::Closed),
        }
    }

    /// Executes a single SQL `SELECT` and reports which hybrid tier served it
    /// (`Row`/`Columnar`/`Cold`) with `Auto` consistency. Requires the compiled
    /// `hybrid` feature and an enabled `hybrid` capability profile.
    pub fn query_routed(&mut self, sql: &str) -> Result<SqlQueryResult, AxionError> {
        self.query_routed_with_row_filters(sql, &[], axion_hybrid::ReadConsistency::Auto)
    }

    /// Like [`Self::query_routed`] with an explicit consistency mode.
    pub fn query_routed_with_consistency(
        &mut self,
        sql: &str,
        consistency: axion_hybrid::ReadConsistency,
    ) -> Result<SqlQueryResult, AxionError> {
        self.query_routed_with_row_filters(sql, &[], consistency)
    }

    /// Like [`Self::query_routed`] with RLS equality row filters (non-empty
    /// filters force row execution; strict `Columnar`/`Cold` rejects them).
    pub fn query_routed_with_row_filters(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: axion_hybrid::ReadConsistency,
    ) -> Result<SqlQueryResult, AxionError> {
        self.hybrid_backend_mut()?
            .route_query_sql(sql, row_filters, consistency)
    }

    /// Executes normal SQL (single SELECT routed; other SQL on the row engine)
    /// and returns both the engine results and the recorded route metadata.
    pub fn execute_sql_routed(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: axion_hybrid::ReadConsistency,
    ) -> Result<RoutedSqlResult, AxionError> {
        self.hybrid_backend_mut()?
            .execute_sql_routed(sql, row_filters, consistency)
    }

    /// Executes SQL with equality row-level security filters through the routed
    /// path (or the direct row engine when the hybrid capability is not active).
    pub fn execute_sql_with_row_filters(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
    ) -> Result<Vec<axion_schema::QueryResult>, AxionError> {
        match self.engine.as_mut() {
            Some(Engine::HybridDisk(table)) => table
                .execute_sql_routed(sql, row_filters, axion_hybrid::ReadConsistency::Auto)
                .map(|result| result.results)
                .map_err(AxionError::from),
            Some(Engine::HybridMemory(table)) => table
                .execute_sql_routed(sql, row_filters, axion_hybrid::ReadConsistency::Auto)
                .map(|result| result.results)
                .map_err(AxionError::from),
            Some(Engine::Disk(engine)) => {
                engine
                    .execute_sql_with_row_filters(sql, row_filters)
                    .map_err(AxionError::from)
            }
            Some(Engine::Memory(engine)) => {
                engine
                    .execute_sql_with_row_filters(sql, row_filters)
                    .map_err(AxionError::from)
            }
            None => Err(AxionError::Closed),
        }
    }

    /// Materializes the warm `.axcol` projection for `table` (manual refresh).
    pub fn refresh_hybrid(
        &mut self,
        table: &str,
    ) -> Result<axion_hybrid::ProjectionManifest, AxionError> {
        self.hybrid_backend_mut()?.refresh(table)
    }

    /// Refreshes the feature-gated cold lakehouse snapshot for `table`.
    #[cfg(feature = "hybrid-lakehouse")]
    pub fn refresh_hybrid_cold(
        &mut self,
        table: &str,
    ) -> Result<axion_hybrid::ColdManifest, AxionError> {
        self.hybrid_backend_mut()?.refresh_cold(table)
    }

    /// Runtime maintenance counters and projection/cold metrics for `table`.
    pub fn hybrid_stats(
        &mut self,
        table: &str,
    ) -> Result<axion_hybrid::HybridStats, AxionError> {
        self.hybrid_backend_mut()?.stats(table)
    }

    /// Sets the refresh policy used for subsequent routed reads/writes and
    /// maintenance calls.
    pub fn set_hybrid_policy(
        &mut self,
        policy: axion_hybrid::RefreshPolicy,
    ) -> Result<(), AxionError> {
        match self.hybrid_backend_mut()? {
            HybridBackend::Disk(table) => table.set_policy(policy),
            HybridBackend::Memory(table) => table.set_policy(policy),
        }
        Ok(())
    }
}

pub(crate) fn materialize_manifest_hints<E: Environment>(
    hybrid: &mut HybridTable<E>,
    manifest: &AxionManifest,
) -> Result<(), AxionError> {
    for (name, entry) in &manifest.tables {
        let wants_projection = matches!(
            entry.layout,
            TableLayout::Hybrid | TableLayout::Lakehouse | TableLayout::Columnar
        ) || entry.projections.iter().any(|projection| {
            projection.materialized
                && matches!(
                    projection.layout,
                    TableLayout::Columnar | TableLayout::Hybrid | TableLayout::Lakehouse
                )
        });
        if wants_projection {
            hybrid.switch_table(name)?;
            hybrid.refresh()?;
        }
    }
    Ok(())
}
