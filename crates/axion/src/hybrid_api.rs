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

#[cfg(all(feature = "hybrid", any(feature = "server", feature = "sql-http", feature = "sync")))]
mod server_router {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;

    use axion_hal::{Environment, OsEnv};
    use axion_hybrid::{
        HybridError, HybridTable, ProjectionManifest, ReadConsistency, ReadPath, RefreshPolicy,
        RouteReason,
    };
    use axion_schema::{QueryResult, RowFilter, SchemaError, TableEngine};

    use crate::error::AxionError;

    static NEXT_PLACEHOLDER: AtomicU64 = AtomicU64::new(0);

    /// Per-server hybrid route counters and last decision (used by tests and
    /// diagnostics to verify warm/cold routing over network frontends).
    #[derive(Debug, Clone, PartialEq, Eq, Default)]
    pub struct HybridRouteStats {
        pub row: u64,
        pub columnar: u64,
        pub cold: u64,
        pub last_path: Option<ReadPath>,
        pub last_reason: Option<RouteReason>,
        pub last_fallback_reason: Option<String>,
    }

    /// Shared hybrid read router used by the unified server frontends. The
    /// authoritative `TableEngine` stays owned by the shared server mutex; this
    /// type holds a placeholder engine plus the `HybridTable` sidecar state and
    /// swaps the real engine in only while the shared mutex is held, so writes,
    /// transactions, HA WAL capture, online backup, and sync mirroring remain
    /// on the exact same authoritative engine.
    pub struct HybridServerRouter<E: Environment> {
        table: Mutex<HybridTable<E>>,
        stats: Mutex<HybridRouteStats>,
        scratch_dir: Option<PathBuf>,
    }

    struct EngineSwap<'a, E: Environment> {
        table: &'a mut HybridTable<E>,
        shared: &'a mut TableEngine<E>,
    }

    impl<'a, E: Environment> EngineSwap<'a, E> {
        fn new(table: &'a mut HybridTable<E>, shared: &'a mut TableEngine<E>) -> Self {
            let swap = Self { table, shared };
            std::mem::swap(swap.table.engine_mut(), swap.shared);
            swap
        }

        fn hybrid(&mut self) -> &mut HybridTable<E> {
            self.table
        }
    }

    impl<E: Environment> Drop for EngineSwap<'_, E> {
        fn drop(&mut self) {
            std::mem::swap(self.table.engine_mut(), self.shared);
        }
    }

    fn create_placeholder() -> Result<(PathBuf, TableEngine<OsEnv>), AxionError> {
        let id = NEXT_PLACEHOLDER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "axion-hybrid-router-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let env = OsEnv::new(dir.clone())?;
        let engine = TableEngine::open_owned(env, "placeholder")?;
        Ok((dir, engine))
    }

    impl HybridServerRouter<OsEnv> {
        /// Creates an `OsEnv` router with a scratch placeholder engine; the real
        /// engine is passed into `execute_routed`/`refresh`/`stats` from the
        /// shared server mutex.
        pub fn placeholder(prefix: &str, policy: RefreshPolicy) -> Result<Self, AxionError> {
            let (scratch_dir, engine) = create_placeholder()?;
            Self::from_placeholder_engine(engine, prefix, policy, Some(scratch_dir))
        }
    }

    impl<E: Environment> HybridServerRouter<E> {
        /// Wraps an already-open placeholder engine (the real shared engine stays
        /// outside) plus optional scratch-directory cleanup.
        pub fn from_placeholder_engine(
            engine: TableEngine<E>,
            prefix: &str,
            policy: RefreshPolicy,
            scratch_dir: Option<PathBuf>,
        ) -> Result<Self, AxionError> {
            let table = HybridTable::from_engine(engine, prefix, "", policy)?;
            Ok(Self {
                table: Mutex::new(table),
                stats: Mutex::new(HybridRouteStats::default()),
                scratch_dir,
            })
        }

        fn lock_table(&self) -> std::sync::MutexGuard<'_, HybridTable<E>> {
            self.table
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        }

        fn record(&self, result: &axion_hybrid::RoutedSqlResult) {
            let mut stats = self
                .stats
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match result.path {
                ReadPath::Row => stats.row += 1,
                ReadPath::Columnar => stats.columnar += 1,
                ReadPath::Cold => stats.cold += 1,
            }
            stats.last_path = Some(result.path);
            stats.last_reason = Some(result.reason);
            stats.last_fallback_reason = result.fallback_reason.clone();
        }

        /// Routes an eligible single-table SELECT through `HybridTable` with
        /// `Auto` consistency while the shared engine mutex is held. Returns
        /// `Ok(None)` for non-SELECT SQL, row filters, or active transactions so
        /// callers fall back to normal row-engine execution.
        pub fn execute_routed(
            &self,
            shared: &mut TableEngine<E>,
            sql: &str,
            filters: &[RowFilter],
        ) -> Result<Option<Vec<QueryResult>>, SchemaError> {
            if !filters.is_empty() || shared.any_transaction_active() {
                return Ok(None);
            }
            if axion_hybrid::sql::single_select_table(sql).is_none() {
                return Ok(None);
            }
            let mut table = self.lock_table();
            let result = {
                let mut swap = EngineSwap::new(&mut table, shared);
                swap.hybrid().execute_sql_routed(sql, &[], ReadConsistency::Auto)
            };
            drop(table);
            match result {
                Ok(routed) => {
                    self.record(&routed);
                    Ok(Some(routed.results))
                }
                Err(HybridError::Schema(err)) => Err(err),
                Err(err) => Err(SchemaError::Io(axion_hal::IoError::Other(
                    err.to_string(),
                ))),
            }
        }

        pub fn refresh(
            &self,
            shared: &mut TableEngine<E>,
            table: &str,
        ) -> Result<ProjectionManifest, AxionError> {
            let mut guard = self.lock_table();
            let result = {
                let mut swap = EngineSwap::new(&mut guard, shared);
                match swap.hybrid().switch_table(table) {
                    Ok(()) => swap.hybrid().refresh(),
                    Err(err) => Err(err),
                }
            };
            drop(guard);
            result.map_err(AxionError::from)
        }

        #[cfg(feature = "hybrid-lakehouse")]
        pub fn refresh_cold(
            &self,
            shared: &mut TableEngine<E>,
            table: &str,
        ) -> Result<axion_hybrid::ColdManifest, AxionError> {
            let mut guard = self.lock_table();
            let result = {
                let mut swap = EngineSwap::new(&mut guard, shared);
                match swap.hybrid().switch_table(table) {
                    Ok(()) => swap.hybrid().refresh_cold(),
                    Err(err) => Err(err),
                }
            };
            drop(guard);
            result.map_err(AxionError::from)
        }

        pub fn stats(
            &self,
            shared: &mut TableEngine<E>,
            table: &str,
        ) -> Result<axion_hybrid::HybridStats, AxionError> {
            let mut guard = self.lock_table();
            let result = {
                let mut swap = EngineSwap::new(&mut guard, shared);
                match swap.hybrid().switch_table(table) {
                    Ok(()) => swap.hybrid().stats(),
                    Err(err) => Err(err),
                }
            };
            drop(guard);
            result.map_err(AxionError::from)
        }

        pub fn set_policy(&self, policy: RefreshPolicy) {
            self.lock_table().set_policy(policy);
        }

        pub fn route_stats(&self) -> HybridRouteStats {
            self.stats
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }
    }

    impl<E: Environment> Drop for HybridServerRouter<E> {
        fn drop(&mut self) {
            if let Some(dir) = &self.scratch_dir {
                let _ = std::fs::remove_dir_all(dir);
            }
        }
    }

    #[cfg(feature = "server")]
    impl<E: Environment + Send + 'static> axion_pgwire::SqlRoutingHook<E>
        for HybridServerRouter<E>
    where
        E::File: Send,
    {
        fn route_sql(
            &self,
            engine: &mut TableEngine<E>,
            sql: &str,
            filters: &[RowFilter],
        ) -> Result<Option<Vec<QueryResult>>, SchemaError> {
            self.execute_routed(engine, sql, filters)
        }

        fn can_route(&self, sql: &str, filters: &[RowFilter]) -> bool {
            filters.is_empty() && axion_hybrid::sql::single_select_table(sql).is_some()
        }
    }

    #[cfg(feature = "sql-http")]
    impl<E: Environment + Send + 'static> axion_sql_http::SqlHttpRoutingHook<E>
        for HybridServerRouter<E>
    where
        E::File: Send,
    {
        fn route_sql(
            &self,
            engine: &mut TableEngine<E>,
            sql: &str,
        ) -> Result<Option<Vec<QueryResult>>, SchemaError> {
            self.execute_routed(engine, sql, &[])
        }
    }

    #[cfg(feature = "analytics")]
    impl<E: Environment + Send + 'static> crate::analytics::AnalyticsSqlRouter<E>
        for HybridServerRouter<E>
    where
        E::File: Send,
    {
        fn route_sql(
            &self,
            engine: &mut TableEngine<E>,
            sql: &str,
        ) -> Result<Option<Vec<QueryResult>>, SchemaError> {
            self.execute_routed(engine, sql, &[])
        }

        fn last_route(&self) -> Option<String> {
            let stats = self.route_stats();
            let path = stats.last_path?;
            let path = match path {
                ReadPath::Row => "row",
                ReadPath::Columnar => "columnar",
                ReadPath::Cold => "cold",
            };
            Some(match stats.last_reason {
                Some(reason) => format!("{path}:{reason:?}"),
                None => path.to_string(),
            })
        }
    }
}

#[cfg(all(feature = "hybrid", any(feature = "server", feature = "sql-http", feature = "sync")))]
pub use server_router::{HybridRouteStats, HybridServerRouter};
