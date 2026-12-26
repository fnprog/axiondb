//! `HybridTable`: one logical table over the hot row `TableEngine` and an optional
//! materialized `.axcol` columnar projection with crash-safe sidecar manifests.
//!
//! The row engine remains authoritative. Projections are derived state: every
//! materialization records the table id, schema CRC, history sequence, row count, row
//! fingerprint, and a checksummed `.axcol` segment in a sidecar manifest. Reads verify
//! freshness before using the columnar path and deterministically fall back to the row
//! path when stale/corrupt unless strict columnar consistency is requested.

#[cfg(feature = "lakehouse")]
pub mod cold;
pub mod error;
pub mod manifest;
pub mod query;

use std::collections::{BTreeMap, BTreeSet};

use axion_columnar::{
    aggregate, decode_segment_stats, eval_expr, hash_group_by_aggregate, pivot_rows_to_batch,
    project_batch_named, sort_batch, take_batch, top_k_batch, try_filter_batch_expr,
    write_segment, ColumnArray, ColumnBatch, NullBitmap, SegmentReader as AxcolSegmentReader,
};
use axion_hal::{crc32c, Environment, StorageFile};
use axion_schema::{
    cmp_value, codec, ColumnType, HistoryOp, QueryResult, RowFilter, ScanPlan, SchemaError,
    TableEngine, TableSchema, Value,
};
#[cfg(feature = "lakehouse")]
use axion_schema::{ColumnDef, TextCollation};

pub mod sql;

#[cfg(feature = "lakehouse")]
pub use axion_lakehouse::{RetentionMetrics, RetentionPlan, RetentionPolicy, RetentionReport};
#[cfg(feature = "lakehouse")]
pub use cold::{
    ColdCacheConfig, ColdCacheStats, ColdHistoryEntry, ColdManifest, ColdScan, ColdSegmentSummary,
    ColdSnapshotRef, ColdStaleReason, ColdStats, ColdStatus, ColdVerification,
    DEFAULT_COLD_CACHE_MAX_BYTES, DEFAULT_COLD_CACHE_MAX_ENTRIES,
};
pub use error::{HybridError, HybridResult};
pub use manifest::{ColumnZoneMap, ProjectionManifest, SegmentMeta, SegmentRowGroup};
pub use query::{
    AggFunc, AnalyticalQuery, AnalyticalResult, BatchScanResult, ColumnBatch as ColumnarBatch,
    ColumnPredicate, FilterExpr, ReadConsistency, ReadPath, RouteReason, SelectRoute, SortKey,
    SqlQueryResult,
};
pub use sql::{plan_sql as plan_analytical_sql, SqlPlan};

use manifest::{
    compute_zone_maps, extend_rows_hash_state, fingerprint_rows, fingerprint_rows_v1,
    finish_row_fingerprint, manifest_path, rows_hash_state, schema_crc, segment_path,
    segment_prefix, validate_rows_materializable, validate_segment_path,
};
use query::{
    apply_offset_limit, batch_to_rows, dedup_rows_preserve, filter_output_row, output_table_schema,
    remap_agg, remap_filter, remap_scalar_expr, row_eval_aggregate, row_eval_rows,
    row_matches_filter, scalar_columns, sort_rows, validate_filter_indices, validate_query,
    QueryMeta,
};
use sql::{plan_sql as build_sql_plan, HistoricalBasis};
#[cfg(feature = "lakehouse")]
use sql::{historical_select_info, strip_historical_clauses, HistoricalForm, HistoricalSqlInfo};

/// Automatic refresh triggers evaluated on analytical reads / `refresh_if_due`.
///
/// `Manual` (the default) only refreshes on an explicit `refresh()` call. With either
/// trigger set, an existing stale projection is rebuilt before an `Auto` analytical read
/// when the history sequence advanced by at least `after_changes` or `Environment::now()`
/// advanced by at least `interval_ticks`; structural staleness (schema/segment/corrupt
/// manifest) is repaired immediately while a policy is enabled. A missing projection is
/// never built implicitly.
pub const DEFAULT_COMPACT_AFTER_SEGMENTS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RefreshPolicy {
    pub after_changes: Option<u64>,
    pub interval_ticks: Option<u64>,
    /// Attempt synchronous incremental maintenance after eligible SQL writes/commits and
    /// enable automatic stale-repair on `Auto` reads. No background thread is used.
    pub auto_refresh: bool,
    /// Compact when the manifest reaches this many segments. `None` means the default
    /// heuristic (`DEFAULT_COMPACT_AFTER_SEGMENTS`) applies only when `auto_refresh` is on.
    pub compact_after_segments: Option<usize>,
}

impl RefreshPolicy {
    pub fn manual() -> Self {
        Self::default()
    }

    /// Convenience policy: auto-refresh on eligible maintenance plus 8-segment compaction.
    pub fn auto() -> Self {
        Self {
            after_changes: Some(1),
            interval_ticks: None,
            auto_refresh: true,
            compact_after_segments: Some(DEFAULT_COMPACT_AFTER_SEGMENTS),
        }
    }

    pub fn enabled(&self) -> bool {
        self.auto_refresh || self.after_changes.is_some() || self.interval_ticks.is_some()
    }

    pub fn with_auto_refresh(mut self) -> Self {
        self.auto_refresh = true;
        self
    }

    pub fn with_compact_after_segments(mut self, segments: usize) -> Self {
        self.compact_after_segments = Some(segments.max(2));
        self
    }
}

/// Runtime maintenance counters and manifest metrics for a hybrid table.
#[derive(Debug, Clone, PartialEq)]
pub struct HybridStats {
    pub table: String,
    pub rows: u64,
    pub history_seq: u64,
    pub projection: ProjectionStatus,
    pub manifest_segments: usize,
    pub manifest_segment_bytes: u64,
    pub manifest_history_seq: Option<u64>,
    pub manifest_row_count: Option<u64>,
    pub manifest_built_at_ticks: Option<u64>,
    pub full_refreshes: u64,
    pub incremental_refreshes: u64,
    pub compactions: u64,
    pub auto_write_refreshes: u64,
    pub auto_compactions: u64,
    /// Warm `.axcol` segments skipped by whole-segment zone maps.
    pub warm_segments_pruned: u64,
    /// Warm row groups examined after segment-level pruning.
    pub warm_row_groups_scanned: u64,
    /// Warm row groups skipped by persisted row-group stats.
    pub warm_row_groups_pruned: u64,
    /// Warm column chunks decoded (late materialization skips projection-only columns).
    pub warm_columns_decoded: u64,
    #[cfg(feature = "lakehouse")]
    pub cold_status: Option<cold::ColdStatus>,
    #[cfg(feature = "lakehouse")]
    pub cold_stats: Option<cold::ColdStats>,
    #[cfg(feature = "lakehouse")]
    pub cold_cache: Option<cold::ColdCacheStats>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StaleReason {
    ManifestCorrupt(String),
    TableMissing,
    TableIdChanged { manifest: u32, current: u32 },
    SchemaChanged,
    HistorySeq { manifest: u64, current: u64 },
    RowCount { manifest: u64, current: u64 },
    SegmentMissing,
    SegmentLength { manifest: u64, actual: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionStatus {
    Missing,
    Fresh { history_seq: u64, row_count: u64 },
    Stale(StaleReason),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionVerification {
    pub matches: bool,
    pub reason: String,
    pub manifest_history_seq: u64,
    pub current_history_seq: u64,
    pub manifest_schema_crc: u32,
    pub current_schema_crc: u32,
    pub manifest_row_count: u64,
    pub current_row_count: u64,
    pub manifest_row_fingerprint: u64,
    pub current_row_fingerprint: u64,
    pub segment_row_fingerprint: u64,
    pub rows_match: bool,
    pub columns_match: bool,
    pub segment_crc: u32,
    pub segment_len: u64,
    pub segment_count: usize,
    pub total_segment_bytes: u64,
}

#[derive(Debug, Clone, Default)]
struct MaintenanceCounters {
    full_refreshes: u64,
    incremental_refreshes: u64,
    compactions: u64,
    auto_write_refreshes: u64,
    auto_compactions: u64,
    warm_segments_pruned: u64,
    warm_row_groups_scanned: u64,
    warm_row_groups_pruned: u64,
    warm_columns_decoded: u64,
}

#[derive(Default)]
struct TableState {
    manifest: Option<ProjectionManifest>,
    manifest_error: Option<String>,
    counters: MaintenanceCounters,
    #[cfg(feature = "lakehouse")]
    cold: cold::ColdState,
}

/// Result of executing normal SQL through the routed hybrid path.
#[derive(Debug, Clone, PartialEq)]
pub struct RoutedSqlResult {
    pub results: Vec<QueryResult>,
    pub path: ReadPath,
    pub reason: RouteReason,
    pub snapshot_seq: u64,
    pub fallback_reason: Option<String>,
}

pub struct HybridTable<E: Environment> {
    engine: TableEngine<E>,
    prefix: String,
    table: String,
    policy: RefreshPolicy,
    manifest: Option<ProjectionManifest>,
    manifest_error: Option<String>,
    counters: MaintenanceCounters,
    #[cfg(feature = "lakehouse")]
    cold: cold::ColdState,
    /// Per-table projection state saved when routing normal SQL across tables.
    saved: BTreeMap<String, TableState>,
}

#[cfg(feature = "lakehouse")]
struct ColdVersionData {
    schema: TableSchema,
    rows: Vec<Vec<Value>>,
    reported_seq: u64,
}

impl<E: Environment> HybridTable<E> {
    pub fn open(env: E, prefix: &str, table: &str) -> HybridResult<Self> {
        Self::open_with_policy(env, prefix, table, RefreshPolicy::manual())
    }

    pub fn open_with_policy(
        env: E,
        prefix: &str,
        table: &str,
        policy: RefreshPolicy,
    ) -> HybridResult<Self> {
        let engine = TableEngine::open_owned(env, prefix)?;
        Self::from_engine(engine, prefix, table, policy)
    }

    /// Wraps an already-open owned `TableEngine` (for example one created by a
    /// facade) without reopening storage. `table` may be empty to defer table
    /// selection until [`HybridTable::switch_table`] is called.
    pub fn from_engine(
        mut engine: TableEngine<E>,
        prefix: &str,
        table: &str,
        policy: RefreshPolicy,
    ) -> HybridResult<Self> {
        engine.set_default_system_time(true);
        if !table.is_empty() {
            if let Ok(schema) = engine.get_table(table) {
                if schema.system_time.is_none() {
                    engine.set_table_system_time(table, None)?;
                }
            }
        }
        let mut hybrid = Self {
            engine,
            prefix: prefix.to_string(),
            table: table.to_string(),
            policy,
            manifest: None,
            manifest_error: None,
            counters: MaintenanceCounters::default(),
            #[cfg(feature = "lakehouse")]
            cold: cold::ColdState::default(),
            saved: BTreeMap::new(),
        };
        if !table.is_empty() {
            hybrid.cleanup_stale_temps();
            hybrid.reload_manifest()?;
            #[cfg(feature = "lakehouse")]
            hybrid.reload_cold_manifest()?;
        }
        Ok(hybrid)
    }

    /// Switches the active per-table projection state for multi-table routing,
    /// saving the previous table's manifest/counters/cold state and restoring
    /// the target table's state from memory or the sidecar files.
    pub fn switch_table(&mut self, table: &str) -> HybridResult<()> {
        if table == self.table {
            return Ok(());
        }
        let old_table = std::mem::replace(&mut self.table, table.to_string());
        if !old_table.is_empty() {
            let state = TableState {
                manifest: self.manifest.take(),
                manifest_error: self.manifest_error.take(),
                counters: std::mem::take(&mut self.counters),
                #[cfg(feature = "lakehouse")]
                cold: std::mem::take(&mut self.cold),
            };
            self.saved.insert(old_table, state);
        }
        if let Some(state) = self.saved.remove(table) {
            self.manifest = state.manifest;
            self.manifest_error = state.manifest_error;
            self.counters = state.counters;
            #[cfg(feature = "lakehouse")]
            {
                self.cold = state.cold;
            }
        } else {
            self.manifest = None;
            self.manifest_error = None;
            self.counters = MaintenanceCounters::default();
            #[cfg(feature = "lakehouse")]
            {
                self.cold = cold::ColdState::default();
            }
        }
        self.reload_manifest()?;
        #[cfg(feature = "lakehouse")]
        self.reload_cold_manifest()?;
        Ok(())
    }

    pub fn engine(&self) -> &TableEngine<E> {
        &self.engine
    }

    pub fn engine_mut(&mut self) -> &mut TableEngine<E> {
        &mut self.engine
    }

    pub fn into_engine(self) -> TableEngine<E> {
        self.engine
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn manifest(&self) -> Option<&ProjectionManifest> {
        self.manifest.as_ref()
    }

    pub fn manifest_error(&self) -> Option<&str> {
        self.manifest_error.as_deref()
    }

    pub fn policy(&self) -> RefreshPolicy {
        self.policy
    }

    pub fn set_policy(&mut self, policy: RefreshPolicy) {
        self.policy = policy;
    }

    /// Forwards SQL (DML, transactions, SELECT, DDL) directly to the hot row engine, then
    /// best-effort incrementally maintains an existing projection when `auto_refresh` is on.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<QueryResult>, SchemaError> {
        let results = self.engine.execute_sql(sql)?;
        self.maintain_after_write();
        Ok(results)
    }

    /// Executes normal SQL through the conservative analytical router when the
    /// statement is a single `SELECT` (switching per-table projection state as
    /// needed). Non-query or multi-statement SQL runs on the authoritative row
    /// engine and reports `Row`/`SqlIneligible` or `ForcedRow`. Transactions,
    /// row filters, and `Auto` fallback errors follow [`Self::query_sql_with_row_filters`].
    pub fn execute_sql_routed(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: ReadConsistency,
    ) -> HybridResult<RoutedSqlResult> {
        if sql::single_select_table(sql).is_some() {
            let query = self.route_query_sql(sql, row_filters, consistency)?;
            let result = QueryResult::Rows {
                columns: query.columns,
                rows: query.rows,
                plan: ScanPlan::FullTableScan,
            };
            return Ok(RoutedSqlResult {
                results: vec![result],
                path: query.path,
                reason: query.reason,
                snapshot_seq: query.snapshot_seq,
                fallback_reason: query.fallback_reason,
            });
        }
        if matches!(
            consistency,
            ReadConsistency::Columnar | ReadConsistency::Cold
        ) {
            return Err(HybridError::Unsupported(
                "SQL statement is not a single SELECT eligible for analytical execution"
                    .to_string(),
            ));
        }
        let results = if row_filters.is_empty() {
            self.engine.execute_sql(sql)?
        } else {
            self.engine.execute_sql_with_row_filters(sql, row_filters)?
        };
        self.maintain_after_write();
        let snapshot_seq = self.engine.current_history_seq()?;
        Ok(RoutedSqlResult {
            results,
            path: ReadPath::Row,
            reason: if consistency == ReadConsistency::Row {
                RouteReason::ForcedRow
            } else {
                RouteReason::SqlIneligible
            },
            snapshot_seq,
            fallback_reason: Some("not a single SELECT statement".to_string()),
        })
    }

    /// Routes a single normal SQL `SELECT` after selecting its target table from
    /// the SQL text. Ineligible shapes still fall back to row SQL with the row
    /// engine's exact error/semantics.
    pub fn route_query_sql(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: ReadConsistency,
    ) -> HybridResult<SqlQueryResult> {
        let Some(table) = sql::single_select_table(sql) else {
            if !sql::starts_with_select(sql) {
                return Err(HybridError::InvalidQuery(
                    "expected a single SELECT statement".to_string(),
                ));
            }
            if !row_filters.is_empty()
                && matches!(
                    consistency,
                    ReadConsistency::Columnar | ReadConsistency::Cold
                )
            {
                return Err(HybridError::Unsupported(
                    "row filters require row SQL execution".to_string(),
                ));
            }
            if matches!(
                consistency,
                ReadConsistency::Columnar | ReadConsistency::Cold
            ) {
                return Err(HybridError::Unsupported(
                    "SQL shape is not eligible for analytical execution".to_string(),
                ));
            }
            let results = if row_filters.is_empty() {
                self.engine.execute_sql(sql)?
            } else {
                self.engine.execute_sql_with_row_filters(sql, row_filters)?
            };
            if results.len() != 1 {
                return Err(HybridError::InvalidQuery(format!(
                    "query_sql expects exactly one SELECT statement, got {} results",
                    results.len()
                )));
            }
            let snapshot_seq = self.engine.current_history_seq()?;
            return match results.into_iter().next().unwrap() {
                QueryResult::Rows { columns, rows, .. } => Ok(SqlQueryResult {
                    columns,
                    rows,
                    path: ReadPath::Row,
                    reason: if row_filters.is_empty() {
                        RouteReason::SqlIneligible
                    } else {
                        RouteReason::RowFilters
                    },
                    snapshot_seq,
                    fallback_reason: Some(
                        "SQL could not be scanned for hybrid routing".to_string(),
                    ),
                }),
                QueryResult::Command { tag } => Err(HybridError::InvalidQuery(format!(
                    "query_sql expected a SELECT result, got command {tag}"
                ))),
            };
        };
        self.switch_table(&table)?;
        self.query_sql_with_row_filters(sql, row_filters, consistency)
    }

    pub fn begin_transaction(&mut self) -> Result<(), SchemaError> {
        self.engine.begin_transaction()
    }

    pub fn commit_transaction(&mut self) -> Result<(), SchemaError> {
        self.engine.commit_transaction()?;
        self.maintain_after_write();
        Ok(())
    }

    fn maintain_after_write(&mut self) {
        if !self.policy.auto_refresh || self.engine.any_transaction_active() {
            return;
        }
        if self.manifest.is_none() {
            return;
        }
        match self.projection_status() {
            Ok(ProjectionStatus::Fresh { .. }) => {
                let _ = self.compact_if_needed();
            }
            Ok(ProjectionStatus::Stale(StaleReason::HistorySeq { .. })) => {
                match self.refresh_incremental() {
                    Ok(Some(_)) => {
                        self.counters.auto_write_refreshes += 1;
                        let _ = self.compact_if_needed();
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    pub fn rollback_transaction(&mut self) -> Result<(), SchemaError> {
        self.engine.rollback_transaction()
    }

    fn with_env<R>(&mut self, f: impl FnOnce(&mut E) -> R) -> R {
        let mut env = self
            .engine
            .take_owned_env()
            .expect("HybridTable always owns its Environment");
        let result = f(&mut env);
        self.engine.restore_owned_env(env);
        result
    }

    fn cleanup_stale_temps(&mut self) {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        self.with_env(move |env| {
            let seg_prefix = segment_prefix(&prefix, &table);
            let m_path = manifest_path(&prefix, &table);
            let manifest_tmp = format!("{m_path}.tmp");
            let paths: Vec<String> = env.list_files();
            let cold_manifest_tmp = format!(
                "{}.hybridcold.{}.manifest.tmp",
                prefix,
                manifest::hex_encode(table.as_bytes())
            );
            for path in paths {
                if path == manifest_tmp
                    || path == cold_manifest_tmp
                    || (path.starts_with(&seg_prefix) && path.ends_with(".tmp"))
                {
                    let _ = env.remove_file(&path);
                }
            }
            #[cfg(feature = "lakehouse")]
            cold::cleanup_cold_temps(env, &prefix, &table);
        });
    }

    /// Reloads the sidecar manifest from `Environment`; decode failures are kept as
    /// corrupt-projection state instead of failing open.
    pub fn reload_manifest(&mut self) -> HybridResult<()> {
        let path = manifest_path(&self.prefix, &self.table);
        let bytes = self.with_env(move |env| -> HybridResult<Option<Vec<u8>>> {
            if !env.file_exists(&path) {
                return Ok(None);
            }
            let file = env
                .open_file(&path)
                .map_err(|e| HybridError::ManifestCorrupt(format!("manifest read failed: {e}")))?;
            let len = file
                .len()
                .map_err(|e| HybridError::ManifestCorrupt(format!("manifest len failed: {e}")))?;
            let len_usize = usize::try_from(len)
                .map_err(|_| HybridError::ManifestCorrupt("manifest too large".to_string()))?;
            let mut buf = vec![0u8; len_usize];
            file.read_exact_at(0, &mut buf)
                .map_err(|e| HybridError::ManifestCorrupt(format!("manifest read failed: {e}")))?;
            Ok(Some(buf))
        })?;
        match bytes {
            None => {
                self.manifest = None;
                self.manifest_error = None;
            }
            Some(bytes) => {
                let decoded = ProjectionManifest::decode(&bytes).and_then(|manifest| {
                    if manifest.table != self.table {
                        return Err(HybridError::ManifestCorrupt(
                            "manifest table name mismatch".to_string(),
                        ));
                    }
                    for seg in &manifest.segments {
                        validate_segment_path(&seg.file, &self.prefix, &self.table)?;
                    }
                    Ok(manifest)
                });
                match decoded {
                    Ok(manifest) => {
                        self.manifest = Some(manifest);
                        self.manifest_error = None;
                    }
                    Err(err) => {
                        self.manifest = None;
                        self.manifest_error = Some(err.to_string());
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns `Fresh` only when the sidecar manifest matches the current table id, schema,
    /// committed history sequence, row count, and segment file length.
    pub fn projection_status(&mut self) -> HybridResult<ProjectionStatus> {
        if self.manifest.is_none() {
            if let Some(err) = &self.manifest_error {
                return Ok(ProjectionStatus::Stale(StaleReason::ManifestCorrupt(
                    err.clone(),
                )));
            }
            return Ok(ProjectionStatus::Missing);
        }
        let manifest = self.manifest.clone().unwrap();
        for seg in &manifest.segments {
            validate_segment_path(&seg.file, &self.prefix, &self.table)?;
        }
        let schema = match self.engine.get_table(&self.table) {
            Ok(schema) => schema,
            Err(SchemaError::TableNotFound(_)) => {
                return Ok(ProjectionStatus::Stale(StaleReason::TableMissing));
            }
            Err(err) => return Err(err.into()),
        };
        if manifest.table_id != schema.id {
            return Ok(ProjectionStatus::Stale(StaleReason::TableIdChanged {
                manifest: manifest.table_id,
                current: schema.id,
            }));
        }
        if manifest.schema_crc != schema_crc(&schema)
            || !schema_columns_match(&schema, &manifest.columns)
        {
            return Ok(ProjectionStatus::Stale(StaleReason::SchemaChanged));
        }
        let current_seq = self.engine.current_history_seq()?;
        if manifest.history_seq != current_seq {
            return Ok(ProjectionStatus::Stale(StaleReason::HistorySeq {
                manifest: manifest.history_seq,
                current: current_seq,
            }));
        }
        let current_rows = self.engine.table_row_count(&self.table)?;
        if manifest.row_count != current_rows {
            return Ok(ProjectionStatus::Stale(StaleReason::RowCount {
                manifest: manifest.row_count,
                current: current_rows,
            }));
        }
        let segments: Vec<(String, u64)> = manifest
            .segments
            .iter()
            .map(|s| (s.file.clone(), s.len))
            .collect();
        let segments_for_env = segments.clone();
        let checks = self.with_env(move |env| -> HybridResult<Vec<(bool, u64)>> {
            let mut out = Vec::with_capacity(segments_for_env.len());
            for (seg, expected_len) in &segments_for_env {
                if !env.file_exists(seg) {
                    out.push((false, *expected_len));
                    continue;
                }
                let file = env.open_file(seg).map_err(|e| {
                    HybridError::CorruptProjection(format!("segment open failed: {e}"))
                })?;
                let len = file.len().map_err(|e| {
                    HybridError::CorruptProjection(format!("segment len failed: {e}"))
                })?;
                out.push((true, len));
            }
            Ok(out)
        })?;
        for ((exists, actual), (_, expected)) in checks.into_iter().zip(&segments) {
            if !exists {
                return Ok(ProjectionStatus::Stale(StaleReason::SegmentMissing));
            }
            if actual != *expected {
                return Ok(ProjectionStatus::Stale(StaleReason::SegmentLength {
                    manifest: *expected,
                    actual,
                }));
            }
        }
        Ok(ProjectionStatus::Fresh {
            history_seq: manifest.history_seq,
            row_count: manifest.row_count,
        })
    }

    /// Full materialization/compaction: scans the current committed row state, writes one new
    /// `.axcol` segment (with zone maps), atomically swaps the sidecar manifest, then removes
    /// unreferenced old segments and stale temp files.
    pub fn refresh(&mut self) -> HybridResult<ProjectionManifest> {
        let manifest = self.do_refresh()?;
        self.counters.full_refreshes += 1;
        Ok(manifest)
    }

    fn do_refresh(&mut self) -> HybridResult<ProjectionManifest> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        let schema = self.engine.get_table(&self.table)?;
        let rows = self.engine.scan_table(&self.table)?;
        let history_seq = self.engine.current_history_seq()?;
        validate_rows_materializable(&schema, &rows)?;
        let all_indices: Vec<usize> = (0..schema.columns.len()).collect();
        let batch = pivot_rows_to_batch(&schema, &rows, &all_indices);
        let row_count = rows.len() as u64;
        let state = rows_hash_state(&rows);
        let row_fingerprint = finish_row_fingerprint(state, row_count);
        let schema_crc = schema_crc(&schema);
        let table_id = schema.id;
        let columns: Vec<(String, ColumnType)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect();
        let seg_path = segment_path(&self.prefix, &self.table, history_seq, row_fingerprint);
        let (segment_len, segment_crc, built_at_ticks, row_groups) =
            self.write_batch_segment(&seg_path, &batch)?;
        let zone_maps = compute_zone_maps(&batch);
        let manifest = ProjectionManifest {
            format_version: manifest::MANIFEST_FORMAT_VERSION,
            table: self.table.clone(),
            table_id,
            schema_crc,
            history_seq,
            row_count,
            row_fingerprint,
            built_at_ticks,
            row_hash_state: Some(state),
            last_pk: rows.last().map(|row| row[schema.pk_idx].clone()),
            segments: vec![SegmentMeta {
                file: seg_path.clone(),
                len: segment_len,
                crc: segment_crc,
                row_count,
                history_seq,
                row_fingerprint,
                zone_maps,
                row_groups,
            }],
            columns,
        };
        self.commit_manifest(&manifest)?;
        Ok(manifest)
    }

    /// Compaction: rewrite all segments as one full segment (same as `refresh` on the
    /// authoritative row store).
    pub fn compact(&mut self) -> HybridResult<ProjectionManifest> {
        let manifest = self.do_refresh()?;
        self.counters.compactions += 1;
        Ok(manifest)
    }

    /// Removes the derived projection sidecar manifest and `.axcol` segments for
    /// this table (rollback/cleanup helper). Authoritative rows are untouched.
    pub fn clear_projection(&mut self) -> HybridResult<()> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        self.with_env(move |env| -> HybridResult<()> {
            let m_path = manifest_path(&prefix, &table);
            let seg_prefix = segment_prefix(&prefix, &table);
            if env.file_exists(&m_path) {
                env.remove_file(&m_path).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "projection manifest remove failed: {e}"
                    )))
                })?;
            }
            for path in env.list_files() {
                if path == m_path
                    || (path.starts_with(&seg_prefix)
                        && (path.ends_with(".axcol") || path.ends_with(".tmp")))
                {
                    let _ = env.remove_file(&path);
                }
            }
            Ok(())
        })?;
        self.manifest = None;
        self.manifest_error = None;
        Ok(())
    }

    /// Incremental append refresh: when the committed history since the manifest contains only
    /// inserts whose primary keys extend the scan order, writes one delta `.axcol` segment and
    /// appends it to the manifest. Returns `Ok(None)` when a full `refresh()`/`compact()` is
    /// required (updates/deletes, insert interleaving keys, schema/table change, v1 manifest,
    /// or a structurally invalid/absent projection).
    pub fn refresh_incremental(&mut self) -> HybridResult<Option<ProjectionManifest>> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        let Some(manifest) = self.manifest.clone() else {
            return Ok(None);
        };
        match self.projection_status()? {
            ProjectionStatus::Fresh { .. } => return Ok(Some(manifest)),
            ProjectionStatus::Stale(StaleReason::HistorySeq {
                manifest: m_seq,
                current,
            }) => {
                if current < m_seq {
                    return Ok(None);
                }
            }
            ProjectionStatus::Stale(_) => return Ok(None),
            ProjectionStatus::Missing => return Ok(None),
        }
        if manifest.format_version != manifest::MANIFEST_FORMAT_VERSION {
            return Ok(None);
        }
        let Some(old_state) = manifest.row_hash_state else {
            return Ok(None);
        };
        let schema = self.engine.get_table(&self.table)?;
        let current_seq = self.engine.current_history_seq()?;
        if current_seq <= manifest.history_seq {
            return Ok(Some(manifest));
        }
        let current_row_count = self.engine.table_row_count(&self.table)?;
        let records = self
            .engine
            .history_after(&self.table, manifest.history_seq)?;
        if records.is_empty() {
            return Ok(None);
        }
        let mut delta_rows = Vec::with_capacity(records.len());
        let mut prev_key: Option<Vec<u8>> = manifest
            .last_pk
            .as_ref()
            .map(|pk| codec::encode_key_value(pk));
        for record in records {
            if record.op != HistoryOp::Insert {
                return Ok(None);
            }
            let pk = &record.row[schema.pk_idx];
            let key = codec::encode_key_value(pk);
            if let Some(prev) = &prev_key {
                if key <= *prev {
                    // New key sorts before the existing tail; concatenation would not match
                    // row scan order, so require a full refresh/compaction.
                    return Ok(None);
                }
            }
            prev_key = Some(key);
            delta_rows.push(record.row);
        }
        if delta_rows.is_empty()
            || manifest.row_count.checked_add(delta_rows.len() as u64) != Some(current_row_count)
        {
            return Ok(None);
        }
        validate_rows_materializable(&schema, &delta_rows)?;
        let all_indices: Vec<usize> = (0..schema.columns.len()).collect();
        let delta_batch = pivot_rows_to_batch(&schema, &delta_rows, &all_indices);
        let delta_fp = fingerprint_rows(&delta_rows);
        let seg_path = segment_path(&self.prefix, &self.table, current_seq, delta_fp);
        let (segment_len, segment_crc, built_at_ticks, row_groups) =
            self.write_batch_segment(&seg_path, &delta_batch)?;
        let zone_maps = compute_zone_maps(&delta_batch);
        let new_state = extend_rows_hash_state(old_state, &delta_rows);
        let new_count = manifest.row_count + delta_rows.len() as u64;
        let new_fp = finish_row_fingerprint(new_state, new_count);
        let last_pk = delta_rows
            .last()
            .map(|row| row[schema.pk_idx].clone())
            .or(manifest.last_pk.clone());
        let mut new_manifest = manifest;
        new_manifest.history_seq = current_seq;
        new_manifest.row_count = new_count;
        new_manifest.row_fingerprint = new_fp;
        new_manifest.built_at_ticks = built_at_ticks;
        new_manifest.row_hash_state = Some(new_state);
        new_manifest.last_pk = last_pk;
        new_manifest.segments.push(SegmentMeta {
            file: seg_path,
            len: segment_len,
            crc: segment_crc,
            row_count: delta_rows.len() as u64,
            history_seq: current_seq,
            row_fingerprint: delta_fp,
            zone_maps,
            row_groups,
        });
        self.commit_manifest(&new_manifest)?;
        self.counters.incremental_refreshes += 1;
        Ok(Some(new_manifest))
    }

    /// Tries incremental refresh and falls back to full refresh/compaction. When
    /// `auto_refresh` is enabled, also applies the segment-count compaction heuristic.
    pub fn refresh_adaptive(&mut self) -> HybridResult<ProjectionManifest> {
        let mut manifest = if let Some(manifest) = self.refresh_incremental()? {
            manifest
        } else {
            self.refresh()?
        };
        if self.policy.auto_refresh && self.compact_if_needed()? {
            manifest = self
                .manifest
                .clone()
                .ok_or(HybridError::MissingProjection)?;
        }
        Ok(manifest)
    }

    /// Compacts when the manifest has at least the configured/default segment threshold.
    pub fn compact_if_needed(&mut self) -> HybridResult<bool> {
        let threshold = match self.policy.compact_after_segments {
            Some(n) => n.max(2),
            None if self.policy.auto_refresh => DEFAULT_COMPACT_AFTER_SEGMENTS,
            None => return Ok(false),
        };
        let Some(manifest) = &self.manifest else {
            return Ok(false);
        };
        if manifest.segments.len() < threshold {
            return Ok(false);
        }
        if self.engine.any_transaction_active() {
            return Ok(false);
        }
        self.compact()?;
        self.counters.auto_compactions += 1;
        Ok(true)
    }

    fn write_batch_segment(
        &mut self,
        seg_path: &str,
        batch: &ColumnBatch,
    ) -> HybridResult<(u64, u32, u64, Vec<manifest::SegmentRowGroup>)> {
        let seg_path = seg_path.to_string();
        let batch = batch.clone();
        self.with_env(
            move |env| -> HybridResult<(u64, u32, u64, Vec<manifest::SegmentRowGroup>)> {
                write_segment(env, &seg_path, &batch).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment write failed: {e}"
                    )))
                })?;
                let file = env.open_file(&seg_path).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment verify open failed: {e}"
                    )))
                })?;
                let len = file.len().map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment verify len failed: {e}"
                    )))
                })?;
                let len_usize = usize::try_from(len).map_err(|_| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(
                        "segment too large".to_string(),
                    ))
                })?;
                let mut bytes = vec![0u8; len_usize];
                file.read_exact_at(0, &mut bytes).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment verify read failed: {e}"
                    )))
                })?;
                let stats = decode_segment_stats(&bytes).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment stats decode failed: {e}"
                    )))
                })?;
                let row_groups = stats
                    .row_groups
                    .unwrap_or_default()
                    .into_iter()
                    .map(|group| manifest::SegmentRowGroup {
                        row_count: group.row_count as u64,
                        zone_maps: group
                            .columns
                            .into_iter()
                            .map(|col| ColumnZoneMap {
                                min: col.min,
                                max: col.max,
                                null_count: col.null_count,
                            })
                            .collect(),
                    })
                    .collect();
                Ok((len, crc32c(&bytes), env.now().as_ticks(), row_groups))
            },
        )
    }

    fn commit_manifest(&mut self, manifest: &ProjectionManifest) -> HybridResult<()> {
        let encoded = manifest.encode();
        let m_path = manifest_path(&self.prefix, &self.table);
        let seg_prefix = segment_prefix(&self.prefix, &self.table);
        let keep: BTreeSet<String> = manifest.segments.iter().map(|s| s.file.clone()).collect();
        self.with_env(move |env| -> HybridResult<()> {
            atomic_write_file(env, &m_path, &encoded)?;
            // Post-commit cleanup only: unreferenced segments and stale temps.
            let paths: Vec<String> = env.list_files();
            let manifest_tmp = format!("{m_path}.tmp");
            for path in paths {
                if path == manifest_tmp
                    || (path.starts_with(&seg_prefix)
                        && (path.ends_with(".axcol") || path.ends_with(".tmp"))
                        && !keep.contains(&path))
                {
                    let _ = env.remove_file(&path);
                }
            }
            Ok(())
        })?;
        self.manifest = Some(manifest.clone());
        self.manifest_error = None;
        Ok(())
    }

    /// Rebuilds an existing stale projection when the configured policy is due.
    pub fn refresh_if_due(&mut self) -> HybridResult<bool> {
        if !self.policy.enabled() || self.engine.any_transaction_active() {
            return Ok(false);
        }
        let status = self.projection_status()?;
        if matches!(status, ProjectionStatus::Fresh { .. }) {
            return Ok(false);
        }
        let Some(manifest) = self.manifest.clone() else {
            if self.manifest_error.is_some() {
                self.refresh_adaptive()?;
                return Ok(true);
            }
            return Ok(false);
        };
        let due = self.policy_due(&manifest, &status)?;
        if due {
            self.refresh_adaptive()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn policy_due(
        &mut self,
        manifest: &ProjectionManifest,
        status: &ProjectionStatus,
    ) -> HybridResult<bool> {
        if !self.policy.enabled() {
            return Ok(false);
        }
        let due = match status {
            ProjectionStatus::Fresh { .. } | ProjectionStatus::Missing => false,
            ProjectionStatus::Stale(StaleReason::TableMissing) => false,
            ProjectionStatus::Stale(StaleReason::HistorySeq {
                manifest: m_seq,
                current: c_seq,
            }) => {
                let mut due = self.policy.auto_refresh;
                if let Some(n) = self.policy.after_changes {
                    due |= c_seq.saturating_sub(*m_seq) >= n.max(1);
                }
                if let Some(ticks) = self.policy.interval_ticks {
                    let now = self.with_env(|env| env.now().as_ticks());
                    due |= now.saturating_sub(manifest.built_at_ticks) >= ticks.max(1);
                }
                due
            }
            ProjectionStatus::Stale(StaleReason::RowCount { .. }) => {
                if self.policy.after_changes.is_some() || self.policy.interval_ticks.is_some() {
                    if let Some(ticks) = self.policy.interval_ticks {
                        let now = self.with_env(|env| env.now().as_ticks());
                        now.saturating_sub(manifest.built_at_ticks) >= ticks.max(1)
                    } else {
                        true
                    }
                } else {
                    false
                }
            }
            // Structural staleness/corruption is repaired while auto-refresh is enabled.
            ProjectionStatus::Stale(_) => true,
        };
        Ok(due)
    }

    fn choose_path(
        &mut self,
        consistency: ReadConsistency,
        allow_refresh: bool,
    ) -> HybridResult<SelectRoute> {
        if consistency == ReadConsistency::Row {
            let snapshot_seq = self.engine.current_history_seq()?;
            return Ok(SelectRoute {
                path: ReadPath::Row,
                reason: RouteReason::ForcedRow,
                snapshot_seq,
            });
        }
        if self.engine.any_transaction_active() {
            if matches!(
                consistency,
                ReadConsistency::Columnar | ReadConsistency::Cold
            ) {
                return Err(HybridError::TransactionActive);
            }
            let snapshot_seq = self.engine.current_history_seq()?;
            return Ok(SelectRoute {
                path: ReadPath::Row,
                reason: RouteReason::TransactionActive,
                snapshot_seq,
            });
        }
        if consistency == ReadConsistency::Cold {
            #[cfg(feature = "lakehouse")]
            {
                let (_snapshot_id, history_seq) = self.require_cold_fresh()?;
                return Ok(SelectRoute {
                    path: ReadPath::Cold,
                    reason: RouteReason::ColdFresh,
                    snapshot_seq: history_seq,
                });
            }
            #[cfg(not(feature = "lakehouse"))]
            {
                return Err(HybridError::ColdMissing);
            }
        }
        if consistency == ReadConsistency::Auto && allow_refresh {
            // Auto reads never fail solely because maintenance failed; fall back below.
            let _ = self.refresh_if_due();
        }
        let status = self.projection_status()?;
        let warm_route = match status {
            ProjectionStatus::Fresh { history_seq, .. } => SelectRoute {
                path: ReadPath::Columnar,
                reason: RouteReason::ProjectionFresh,
                snapshot_seq: history_seq,
            },
            ProjectionStatus::Missing => {
                if consistency == ReadConsistency::Columnar {
                    return Err(HybridError::MissingProjection);
                }
                let snapshot_seq = self.engine.current_history_seq()?;
                SelectRoute {
                    path: ReadPath::Row,
                    reason: RouteReason::ProjectionMissing,
                    snapshot_seq,
                }
            }
            ProjectionStatus::Stale(reason) => {
                if consistency == ReadConsistency::Columnar {
                    return match reason {
                        StaleReason::ManifestCorrupt(msg) => Err(HybridError::ManifestCorrupt(msg)),
                        other => Err(HybridError::StaleProjection(format!("{other:?}"))),
                    };
                }
                let snapshot_seq = self.engine.current_history_seq()?;
                let route_reason = match reason {
                    StaleReason::ManifestCorrupt(_) => RouteReason::ProjectionCorrupt,
                    _ => RouteReason::ProjectionStale,
                };
                SelectRoute {
                    path: ReadPath::Row,
                    reason: route_reason,
                    snapshot_seq,
                }
            }
        };
        if warm_route.path == ReadPath::Row && consistency == ReadConsistency::Auto {
            #[cfg(feature = "lakehouse")]
            {
                if let Some((_snapshot_id, history_seq)) = self.cold_fresh_snapshot()? {
                    return Ok(SelectRoute {
                        path: ReadPath::Cold,
                        reason: RouteReason::ColdFresh,
                        snapshot_seq: history_seq,
                    });
                }
            }
        }
        Ok(warm_route)
    }

    /// Advisory routing decision for a query: `Columnar` when the projection is fresh and
    /// eligible, otherwise `Row`. For `Auto`, policy-based refreshes are evaluated first.
    pub fn prepare_select(
        &mut self,
        query: &AnalyticalQuery,
        consistency: ReadConsistency,
    ) -> HybridResult<SelectRoute> {
        let schema = self.engine.get_table(&self.table)?;
        validate_query(&schema, query)?;
        self.choose_path(consistency, true)
    }

    /// Plans SQL against this hybrid table without executing it.
    pub fn plan_sql(&mut self, sql: &str) -> HybridResult<SqlPlan> {
        let schema = self.engine.get_table(&self.table)?;
        Ok(build_sql_plan(&schema, &self.table, sql))
    }

    /// Executes a SQL query with `Auto` consistency: simple analytical SELECTs run over fresh
    /// columnar segments; ineligible shapes, stale/missing/corrupt projections, and active
    /// transactions fall back to the authoritative row SQL engine. The result reports
    /// `path`/`reason`/`snapshot_seq` plus the planner fallback reason when applicable.
    pub fn query_sql(&mut self, sql: &str) -> HybridResult<SqlQueryResult> {
        self.query_sql_with_row_filters(sql, &[], ReadConsistency::Auto)
    }

    /// Same as `query_sql` with an explicit consistency mode. `Columnar` returns
    /// `HybridError::Unsupported` for SQL shapes outside the analytical subset or with row
    /// filters, and projection errors instead of falling back.
    pub fn query_sql_with_consistency(
        &mut self,
        sql: &str,
        consistency: ReadConsistency,
    ) -> HybridResult<SqlQueryResult> {
        self.query_sql_with_row_filters(sql, &[], consistency)
    }

    /// Executes SQL with row-level security filters. Non-empty filters force row execution
    /// (`RouteReason::RowFilters`); strict `Columnar` consistency rejects them explicitly.
    pub fn query_sql_with_row_filters(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        consistency: ReadConsistency,
    ) -> HybridResult<SqlQueryResult> {
        let schema = self.engine.get_table(&self.table)?;
        if !row_filters.is_empty() {
            if matches!(
                consistency,
                ReadConsistency::Columnar | ReadConsistency::Cold
            ) {
                return Err(HybridError::Unsupported(
                    "row filters require row SQL execution".to_string(),
                ));
            }
            return self.row_query(
                sql,
                row_filters,
                RouteReason::RowFilters,
                None,
                Some("row filters force row fallback".to_string()),
            );
        }
        #[cfg(feature = "lakehouse")]
        if consistency != ReadConsistency::Row {
            if let Some(result) = self.try_cold_historical_sql(sql, consistency)? {
                return Ok(result);
            }
        }
        let plan = build_sql_plan(&schema, &self.table, sql);
        match plan {
            SqlPlan::RowFallback { reason } => {
                if matches!(
                    consistency,
                    ReadConsistency::Columnar | ReadConsistency::Cold
                ) {
                    return Err(HybridError::Unsupported(format!(
                        "SQL shape is not eligible for analytical execution: {reason}"
                    )));
                }
                let route_reason = if consistency == ReadConsistency::Row {
                    RouteReason::ForcedRow
                } else {
                    RouteReason::SqlIneligible
                };
                self.row_query(sql, &[], route_reason, None, Some(reason))
            }
            SqlPlan::Analytical {
                query,
                output_columns,
                as_of,
            } => {
                let as_of_seq = match as_of {
                    Some(HistoricalBasis::Seq(seq)) => Some(seq),
                    Some(HistoricalBasis::Timestamp(micros)) => {
                        Some(self.engine.history_seq_at_time(micros)?)
                    }
                    None => None,
                };
                if consistency == ReadConsistency::Row {
                    return self.row_query(
                        sql,
                        &[],
                        RouteReason::ForcedRow,
                        as_of_seq,
                        None,
                    );
                }
                if let Some(seq) = as_of_seq {
                    if self.engine.any_transaction_active() {
                        if consistency == ReadConsistency::Cold {
                            return Err(HybridError::TransactionActive);
                        }
                        return self.row_query(
                            sql,
                            &[],
                            RouteReason::TransactionActive,
                            Some(seq),
                            Some("transaction active; using row history".to_string()),
                        );
                    }
                    let meta = validate_query(&schema, &query)?;
                    let mut warm_history_tried = false;
                    let mut warm_error: Option<HybridError> = None;
                    let try_warm_history = |this: &mut Self,
                                            schema: &TableSchema,
                                            meta: &QueryMeta,
                                            query: &AnalyticalQuery|
                     -> Option<HybridResult<Vec<Vec<Value>>>> {
                        let manifest = this.manifest.clone()?;
                        if manifest.history_seq != seq {
                            return None;
                        }
                        Some(this.columnar_eval_with_manifest(manifest, schema, meta, query))
                    };
                    if consistency != ReadConsistency::Cold {
                        if let Some(eval) = try_warm_history(self, &schema, &meta, &query) {
                            warm_history_tried = true;
                            match eval {
                                Ok(rows) => {
                                    return Ok(SqlQueryResult {
                                        columns: output_columns,
                                        rows,
                                        path: ReadPath::Columnar,
                                        reason: RouteReason::ColumnarHistory,
                                        snapshot_seq: seq,
                                        fallback_reason: None,
                                    })
                                }
                                Err(err) => warm_error = Some(err),
                            }
                        }
                    }
                    if consistency != ReadConsistency::Columnar {
                        let snapshot_id: Option<u64> = {
                            #[cfg(feature = "lakehouse")]
                            {
                                self.cold_snapshot_for_history_seq(seq, &schema)?
                            }
                            #[cfg(not(feature = "lakehouse"))]
                            {
                                None
                            }
                        };
                        if let Some(snapshot_id) = snapshot_id {
                            let _ = snapshot_id;
                            let eval = {
                                #[cfg(feature = "lakehouse")]
                                {
                                    self.cold_eval_at_snapshot(snapshot_id, &schema, &meta, &query)
                                }
                                #[cfg(not(feature = "lakehouse"))]
                                {
                                    Err(HybridError::ColdMissing)
                                }
                            };
                            match eval {
                                Ok(rows) => {
                                    return Ok(SqlQueryResult {
                                        columns: output_columns,
                                        rows,
                                        path: ReadPath::Cold,
                                        reason: RouteReason::ColdHistory,
                                        snapshot_seq: seq,
                                        fallback_reason: None,
                                    })
                                }
                                Err(err)
                                    if consistency == ReadConsistency::Auto
                                        && err.is_projection_error() =>
                                {
                                    return self.row_query(
                                        sql,
                                        &[],
                                        RouteReason::ColdCorrupt,
                                        Some(seq),
                                        Some(err.to_string()),
                                    )
                                }
                                Err(err) => return Err(err),
                            }
                        }
                    }
                    if consistency == ReadConsistency::Columnar {
                        if let Some(err) = warm_error {
                            return Err(err);
                        }
                        return Err(HybridError::StaleProjection(format!(
                            "no warm columnar projection for history sequence {seq}"
                        )));
                    }
                    if consistency == ReadConsistency::Cold {
                        return Err(HybridError::ColdMissing);
                    }
                    if warm_history_tried {
                        if let Some(err) = warm_error {
                            if err.is_projection_error() {
                                return self.row_query(
                                    sql,
                                    &[],
                                    RouteReason::ProjectionCorrupt,
                                    Some(seq),
                                    Some(err.to_string()),
                                );
                            }
                            return Err(err);
                        }
                    }
                    let fallback_reason = if warm_history_tried {
                        format!("warm columnar history for sequence {seq} unavailable")
                    } else {
                        format!("no cold snapshot for history sequence {seq}")
                    };
                    let reason = if warm_history_tried {
                        RouteReason::ColumnarHistoryMissing
                    } else {
                        RouteReason::ColdHistoryMissing
                    };
                    return self.row_query(
                        sql,
                        &[],
                        reason,
                        Some(seq),
                        Some(fallback_reason),
                    );
                }
                let meta = validate_query(&schema, &query)?;
                let route = self.choose_path(consistency, true)?;
                if route.path == ReadPath::Row {
                    return self.row_query(sql, &[], route.reason, None, None);
                }
                let eval = match route.path {
                    ReadPath::Cold => {
                        #[cfg(feature = "lakehouse")]
                        {
                            self.cold_eval(&schema, &meta, &query)
                        }
                        #[cfg(not(feature = "lakehouse"))]
                        {
                            Err(HybridError::ColdMissing)
                        }
                    }
                    _ => self.columnar_eval(&schema, &meta, &query),
                };
                match eval {
                    Ok(rows) => Ok(SqlQueryResult {
                        columns: output_columns,
                        rows,
                        path: route.path,
                        reason: route.reason,
                        snapshot_seq: route.snapshot_seq,
                        fallback_reason: None,
                    }),
                    Err(err)
                        if consistency == ReadConsistency::Auto && err.is_projection_error() =>
                    {
                        let reason = if route.path == ReadPath::Cold {
                            RouteReason::ColdCorrupt
                        } else {
                            RouteReason::ProjectionCorrupt
                        };
                        self.row_query(sql, &[], reason, None, Some(err.to_string()))
                    }
                    Err(err) => Err(err),
                }
            }
        }
    }

    #[cfg(feature = "lakehouse")]
    fn cold_version_row(
        &mut self,
        table: &str,
        schema: &TableSchema,
        entries: &[(u64, u64)],
        change_seq: u64,
        next_same_change_seq: Option<u64>,
        pk: &[u8],
        cache: &mut BTreeMap<u64, BTreeMap<Vec<u8>, Vec<Value>>>,
    ) -> HybridResult<Vec<Value>> {
        let Some((_entry_seq, snapshot_id)) = entries.iter().find(|(seq, _)| {
            *seq >= change_seq && next_same_change_seq.is_none_or(|next| *seq < next)
        }) else {
            return Err(HybridError::ColdMissing);
        };
        let snapshot_id = *snapshot_id;
        if !cache.contains_key(&snapshot_id) {
            let Some((snapshot_schema, rows)) =
                self.cold_table_snapshot_by_id(table, snapshot_id)?
            else {
                return Err(HybridError::ColdMissing);
            };
            if snapshot_schema.columns.len() > schema.columns.len()
                || snapshot_schema
                    .columns
                    .iter()
                    .zip(&schema.columns)
                    .any(|(left, right)| {
                        left.name != right.name || left.col_type != right.col_type
                    })
            {
                return Err(HybridError::ColdCorrupt(format!(
                    "cold snapshot {snapshot_id} for table \"{table}\" has an incompatible schema"
                )));
            }
            let snapshot_width = snapshot_schema.columns.len();
            let width = schema.columns.len();
            let mut state = BTreeMap::new();
            for mut row in rows {
                if row.len() != snapshot_width {
                    return Err(HybridError::ColdCorrupt(format!(
                        "cold snapshot {snapshot_id} for table \"{table}\" has a malformed row"
                    )));
                }
                row.resize(width, Value::Null);
                let pk = codec::encode_key_value(&row[schema.pk_idx]);
                state.insert(pk, row);
            }
            cache.insert(snapshot_id, state);
        }
        cache
            .get(&snapshot_id)
            .and_then(|state| state.get(pk))
            .cloned()
            .ok_or_else(|| {
                HybridError::ColdCorrupt(format!(
                    "cold snapshot {snapshot_id} for table \"{table}\" is missing a historical row"
                ))
            })
    }

    #[cfg(feature = "lakehouse")]
    fn cold_table_version_rows(
        &mut self,
        table: &str,
        form: HistoricalForm,
        append_hidden: bool,
    ) -> HybridResult<Option<ColdVersionData>> {
        let schema = self.engine.get_table(table)?;
        if schema.valid_time.is_some() || schema.system_time.is_none() {
            return Ok(None);
        }
        if self.engine.history_pruned_through(table)? > 0 {
            return Ok(None);
        }
        let records = self.engine.all_history_records(table)?;
        if records.is_empty() {
            return Ok(None);
        }
        let entries = self.cold_history_entries_for_table(table)?;
        let mut seq_times: BTreeMap<u64, i64> = BTreeMap::new();
        for rec in &records {
            if !seq_times.contains_key(&rec.seq) {
                let Some(time) = self.engine.history_commit_time(rec.seq)? else {
                    return Ok(None);
                };
                seq_times.insert(rec.seq, time);
            }
        }
        let mut timelines: BTreeMap<Vec<u8>, Vec<(u64, i64)>> = BTreeMap::new();
        for rec in &records {
            if rec.row.len() <= schema.pk_idx {
                return Ok(None);
            }
            let pk = codec::encode_key_value(&rec.row[schema.pk_idx]);
            timelines
                .entry(pk)
                .or_default()
                .push((rec.seq, seq_times[&rec.seq]));
        }
        let resolve_seq = |basis: HistoricalBasis| -> HybridResult<u64> {
            match basis {
                HistoricalBasis::Seq(seq) => Ok(seq),
                HistoricalBasis::Timestamp(micros) => {
                    Ok(self.engine.history_seq_at_time(micros)?)
                }
            }
        };
        let resolve_micros = |basis: HistoricalBasis| -> HybridResult<i64> {
            match basis {
                HistoricalBasis::Timestamp(micros) => Ok(micros),
                HistoricalBasis::Seq(seq) => self
                    .engine
                    .history_commit_time(seq)?
                    .ok_or_else(|| {
                        HybridError::Schema(SchemaError::ParseError(format!(
                            "SYSTEM_TIME ONLY sequence {seq} has no commit timestamp"
                        )))
                    }),
            }
        };
        let mut state_cache: BTreeMap<u64, BTreeMap<Vec<u8>, Vec<Value>>> = BTreeMap::new();
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let reported_seq;
        match form {
            HistoricalForm::Between { from, to } => {
                let from_seq = resolve_seq(from)?;
                let to_seq = resolve_seq(to)?;
                if from_seq > to_seq {
                    return Err(HybridError::Schema(SchemaError::ParseError(
                        "SYSTEM_TIME BETWEEN requires FROM <= TO".to_string(),
                    )));
                }
                reported_seq = to_seq;
                for rec in &records {
                    if rec.seq < from_seq || rec.seq > to_seq || rec.op == HistoryOp::Delete {
                        continue;
                    }
                    let pk = codec::encode_key_value(&rec.row[schema.pk_idx]);
                    let next = timelines
                        .get(&pk)
                        .and_then(|timeline| timeline.iter().find(|(seq, _)| *seq > rec.seq))
                        .copied();
                    let mut row = self.cold_version_row(
                        table,
                        &schema,
                        &entries,
                        rec.seq,
                        next.map(|(seq, _)| seq),
                        &pk,
                        &mut state_cache,
                    )?;
                    if append_hidden {
                        row.push(Value::Timestamp(seq_times[&rec.seq]));
                        row.push(
                            next.map(|(_, time)| Value::Timestamp(time))
                                .unwrap_or(Value::Null),
                        );
                    }
                    rows.push(row);
                }
            }
            HistoricalForm::Only { from, to } => {
                let from_micros = resolve_micros(from)?;
                let to_micros = resolve_micros(to)?;
                if from_micros >= to_micros {
                    return Err(HybridError::Schema(SchemaError::ParseError(
                        "FOR SYSTEM_TIME ONLY requires FROM < TO".to_string(),
                    )));
                }
                reported_seq = self.engine.history_seq_at_time(to_micros)?;
                for rec in &records {
                    if rec.op == HistoryOp::Delete {
                        continue;
                    }
                    let pk = codec::encode_key_value(&rec.row[schema.pk_idx]);
                    let version_from = seq_times[&rec.seq];
                    let next = timelines
                        .get(&pk)
                        .and_then(|timeline| timeline.iter().find(|(seq, _)| *seq > rec.seq))
                        .copied();
                    let version_to = next.map(|(_, time)| time);
                    let overlaps = version_from < to_micros
                        && version_to.is_none_or(|end| from_micros < end);
                    if !overlaps {
                        continue;
                    }
                    let mut row = self.cold_version_row(
                        table,
                        &schema,
                        &entries,
                        rec.seq,
                        next.map(|(seq, _)| seq),
                        &pk,
                        &mut state_cache,
                    )?;
                    if append_hidden {
                        let clamped_from = version_from.max(from_micros);
                        let clamped_to = match version_to {
                            Some(end) if end > to_micros => to_micros,
                            Some(end) => end,
                            None => to_micros,
                        };
                        row.push(Value::Timestamp(clamped_from));
                        row.push(Value::Timestamp(clamped_to));
                    }
                    rows.push(row);
                }
            }
            HistoricalForm::AsOf(_) => return Ok(None),
        }
        Ok(Some(ColdVersionData {
            schema,
            rows,
            reported_seq,
        }))
    }

    #[cfg(feature = "lakehouse")]
    fn try_cold_version_stream_sql(
        &mut self,
        sql: &str,
        info: &HistoricalSqlInfo,
        consistency: ReadConsistency,
    ) -> HybridResult<Option<SqlQueryResult>> {
        let sql_lower = sql.to_ascii_lowercase();
        if sql_lower.contains("_valid_from") || sql_lower.contains("_valid_to") {
            return Ok(None);
        }
        let Some(cleaned) = strip_historical_clauses(sql) else {
            return Ok(None);
        };
        let wants_hidden =
            sql_lower.contains("_system_from") || sql_lower.contains("_system_to");
        if wants_hidden || (info.tables.len() == 1 && !info.has_cte) {
            let Some(table) = info.tables.first() else {
                return Ok(None);
            };
            let schema = self.engine.get_table(table)?;
            let mut eval_schema = schema.clone();
            if wants_hidden {
                for name in ["_system_from", "_system_to"] {
                    eval_schema.columns.push(ColumnDef {
                        name: name.to_string(),
                        col_type: ColumnType::Timestamp,
                        nullable: true,
                        primary_key: false,
                        unique: false,
                        default: None,
                        generated: None,
                        collation: TextCollation::Binary,
                    });
                }
            }
            let plan = build_sql_plan(&eval_schema, table, &cleaned);
            let SqlPlan::Analytical {
                query,
                output_columns,
                as_of,
            } = plan
            else {
                return Ok(None);
            };
            if as_of.is_some() {
                return Ok(None);
            }
            if wants_hidden && query.projection.is_none() && query.select_exprs.is_empty() {
                return Ok(None);
            }
            let meta = validate_query(&eval_schema, &query)?;
            let Some(data) = self.cold_table_version_rows(table, info.form, wants_hidden)?
            else {
                return Ok(None);
            };
            let rows = if meta.aggregation {
                row_eval_aggregate(&eval_schema, &data.rows, &query, &meta)
            } else {
                row_eval_rows(&eval_schema, &data.rows, &query, &meta)
            };
            return Ok(Some(SqlQueryResult {
                columns: output_columns,
                rows,
                path: ReadPath::Cold,
                reason: RouteReason::ColdHistory,
                snapshot_seq: data.reported_seq,
                fallback_reason: None,
            }));
        }

        let mut tables = Vec::with_capacity(info.tables.len());
        let mut reported_seq = None;
        for table in &info.tables {
            let Some(data) = self.cold_table_version_rows(table, info.form, false)? else {
                return Ok(None);
            };
            reported_seq = Some(data.reported_seq);
            tables.push((table.clone(), data));
        }
        let Some(reported_seq) = reported_seq else {
            return Ok(None);
        };
        let mut synthetic = "__axion_cold_version_id".to_string();
        let mut suffix = 0usize;
        while tables.iter().any(|(_, data)| {
            data.schema
                .columns
                .iter()
                .any(|col| col.name.eq_ignore_ascii_case(&synthetic))
        }) {
            suffix += 1;
            synthetic = format!("__axion_cold_version_id_{suffix}");
        }
        if sql_lower.contains(&synthetic.to_ascii_lowercase()) {
            return Ok(None);
        }
        let env = axion_hal::SimEnv::new(0xC01D, axion_hal::FaultConfig::lossless());
        let mut temp = TableEngine::open_owned(env, "cold_hist")?;
        for (name, data) in tables {
            let mut columns = data.schema.columns.clone();
            for col in &mut columns {
                col.primary_key = false;
                col.unique = false;
                col.nullable = true;
                col.default = None;
                col.generated = None;
            }
            columns.push(ColumnDef {
                name: synthetic.clone(),
                col_type: ColumnType::Int,
                nullable: false,
                primary_key: true,
                unique: false,
                default: None,
                generated: None,
                collation: TextCollation::Binary,
            });
            temp.create_table(&name, columns, false)?;
            if !data.rows.is_empty() {
                let rows: Vec<Vec<Value>> = data
                    .rows
                    .into_iter()
                    .enumerate()
                    .map(|(idx, mut row)| {
                        row.push(Value::Int(idx as i64));
                        row
                    })
                    .collect();
                temp.insert_rows(&name, rows)?;
            }
        }
        let results = match temp.execute_sql(&cleaned) {
            Ok(results) => results,
            Err(err) => {
                if consistency == ReadConsistency::Auto {
                    return Ok(None);
                }
                return Err(err.into());
            }
        };
        if results.len() != 1 {
            if consistency == ReadConsistency::Auto {
                return Ok(None);
            }
            return Err(HybridError::InvalidQuery(format!(
                "historical SQL must return one result set, got {}",
                results.len()
            )));
        }
        match results.into_iter().next().unwrap() {
            QueryResult::Rows {
                mut columns,
                mut rows,
                ..
            } => {
                let synthetic_indices: Vec<usize> = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, (name, _))| name == &synthetic)
                    .map(|(idx, _)| idx)
                    .collect();
                if !synthetic_indices.is_empty() {
                    columns = columns
                        .into_iter()
                        .enumerate()
                        .filter(|(idx, _)| !synthetic_indices.contains(idx))
                        .map(|(_, column)| column)
                        .collect();
                    for row in &mut rows {
                        let mut idx = 0usize;
                        row.retain(|_| {
                            let keep = !synthetic_indices.contains(&idx);
                            idx += 1;
                            keep
                        });
                    }
                }
                Ok(Some(SqlQueryResult {
                    columns,
                    rows,
                    path: ReadPath::Cold,
                    reason: RouteReason::ColdHistory,
                    snapshot_seq: reported_seq,
                    fallback_reason: None,
                }))
            }
            QueryResult::Command { tag } => {
                if consistency == ReadConsistency::Auto {
                    Ok(None)
                } else {
                    Err(HybridError::InvalidQuery(format!(
                        "historical SQL expected rows, got command {tag}"
                    )))
                }
            }
        }
    }

    #[cfg(feature = "lakehouse")]
    fn try_cold_historical_sql(
        &mut self,
        sql: &str,
        consistency: ReadConsistency,
    ) -> HybridResult<Option<SqlQueryResult>> {
        let Some(info) = historical_select_info(sql) else {
            return Ok(None);
        };
        if matches!(
            info.form,
            HistoricalForm::Between { .. } | HistoricalForm::Only { .. }
        ) {
            if consistency == ReadConsistency::Columnar {
                return Ok(None);
            }
            if self.engine.any_transaction_active() {
                if consistency == ReadConsistency::Cold {
                    return Err(HybridError::TransactionActive);
                }
                return Ok(Some(self.row_query(
                    sql,
                    &[],
                    RouteReason::TransactionActive,
                    None,
                    Some("transaction active; using row history".to_string()),
                )?));
            }
            return match self.try_cold_version_stream_sql(sql, &info, consistency) {
                Ok(result) => Ok(result),
                Err(err)
                    if consistency == ReadConsistency::Auto && err.is_projection_error() =>
                {
                    let reason = if matches!(err, HybridError::ColdMissing) {
                        RouteReason::ColdHistoryMissing
                    } else {
                        RouteReason::ColdCorrupt
                    };
                    let detail = err.to_string();
                    Ok(Some(self.row_query(
                        sql,
                        &[],
                        reason,
                        None,
                        Some(detail),
                    )?))
                }
                Err(err) => Err(err),
            };
        }
        let HistoricalForm::AsOf(basis) = info.form else {
            return Ok(None);
        };
        let _ = info.has_cte;
        let seq = match basis {
            HistoricalBasis::Seq(seq) => seq,
            HistoricalBasis::Timestamp(micros) => {
                self.engine.history_seq_at_time(micros)?
            }
        };
        let Some(cleaned) = strip_historical_clauses(sql) else {
            return Ok(None);
        };
        let mut snapshots = Vec::with_capacity(info.tables.len());
        for table in &info.tables {
            match self.cold_table_snapshot_at_seq(table, seq)? {
                Some((schema, rows)) => snapshots.push((table.clone(), schema, rows)),
                None => {
                    if consistency == ReadConsistency::Cold {
                        return Err(HybridError::ColdMissing);
                    }
                    return Ok(None);
                }
            }
        }
        let env = axion_hal::SimEnv::new(0xC01D, axion_hal::FaultConfig::lossless());
        let mut temp = TableEngine::open_owned(env, "cold_hist")?;
        for (name, schema, rows) in snapshots {
            temp.create_table(&name, schema.columns, false)?;
            if !rows.is_empty() {
                temp.insert_rows(&name, rows)?;
            }
        }
        let results = match temp.execute_sql(&cleaned) {
            Ok(results) => results,
            Err(err) => {
                if consistency == ReadConsistency::Auto {
                    return Ok(None);
                }
                return Err(err.into());
            }
        };
        if results.len() != 1 {
            if consistency == ReadConsistency::Auto {
                return Ok(None);
            }
            return Err(HybridError::InvalidQuery(format!(
                "historical SQL must return one result set, got {}",
                results.len()
            )));
        }
        match results.into_iter().next().unwrap() {
            QueryResult::Rows {
                columns, rows, ..
            } => Ok(Some(SqlQueryResult {
                columns,
                rows,
                path: ReadPath::Cold,
                reason: RouteReason::ColdHistory,
                snapshot_seq: seq,
                fallback_reason: None,
            })),
            QueryResult::Command { tag } => {
                if consistency == ReadConsistency::Auto {
                    Ok(None)
                } else {
                    Err(HybridError::InvalidQuery(format!(
                        "historical SQL expected rows, got command {tag}"
                    )))
                }
            }
        }
    }

    fn row_query(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        reason: RouteReason,
        snapshot_seq: Option<u64>,
        fallback_reason: Option<String>,
    ) -> HybridResult<SqlQueryResult> {
        let results = if row_filters.is_empty() {
            self.engine.execute_sql(sql)?
        } else {
            self.engine.execute_sql_with_row_filters(sql, row_filters)?
        };
        if results.len() != 1 {
            return Err(HybridError::InvalidQuery(format!(
                "query_sql expects exactly one SELECT statement, got {} results",
                results.len()
            )));
        }
        match results.into_iter().next().unwrap() {
            QueryResult::Rows { columns, rows, .. } => {
                let snapshot_seq = match snapshot_seq {
                    Some(seq) => seq,
                    None => self.engine.current_history_seq()?,
                };
                Ok(SqlQueryResult {
                    columns,
                    rows,
                    path: ReadPath::Row,
                    reason,
                    snapshot_seq,
                    fallback_reason,
                })
            }
            QueryResult::Command { tag } => Err(HybridError::InvalidQuery(format!(
                "query_sql expected a SELECT result, got command {tag}"
            ))),
        }
    }

    /// Row-store scan (authoritative path). Also works inside explicit transactions.
    pub fn scan_rows(&mut self) -> HybridResult<Vec<Vec<Value>>> {
        Ok(self.engine.scan_table(&self.table)?)
    }

    /// Batch scan with column projection and optional filter. Filter column indices refer to
    /// the source table schema. In `Auto`, stale/corrupt columnar state falls back to rows.
    pub fn scan_batches(
        &mut self,
        projection: Option<&[&str]>,
        filter: Option<&FilterExpr>,
        consistency: ReadConsistency,
    ) -> HybridResult<BatchScanResult> {
        let schema = self.engine.get_table(&self.table)?;
        let proj_idx = resolve_projection(&schema, projection)?;
        let filter_cols = match filter {
            Some(expr) => validate_filter_indices(expr, &schema)?,
            None => Vec::new(),
        };
        let route = self.choose_path(consistency, true)?;
        if route.path == ReadPath::Row {
            return self.row_scan_batch(&schema, &proj_idx, filter);
        }
        let eval = match route.path {
            ReadPath::Cold => {
                #[cfg(feature = "lakehouse")]
                {
                    self.cold_scan_batch(&schema, &proj_idx, &filter_cols, filter)
                }
                #[cfg(not(feature = "lakehouse"))]
                {
                    Err(HybridError::ColdMissing)
                }
            }
            _ => self.columnar_scan_batch(&schema, &proj_idx, &filter_cols, filter),
        };
        match eval {
            Ok(batch) => Ok(BatchScanResult {
                batch,
                path: route.path,
                snapshot_seq: route.snapshot_seq,
            }),
            Err(err) if consistency == ReadConsistency::Auto && err.is_projection_error() => {
                self.row_scan_batch(&schema, &proj_idx, filter)
            }
            Err(err) => Err(err),
        }
    }

    fn row_scan_batch(
        &mut self,
        schema: &TableSchema,
        proj_idx: &[usize],
        filter: Option<&FilterExpr>,
    ) -> HybridResult<BatchScanResult> {
        let snapshot_seq = self.engine.current_history_seq()?;
        let rows = self.engine.scan_table(&self.table)?;
        let filtered: Vec<Vec<Value>> = match filter {
            Some(expr) => rows
                .into_iter()
                .filter(|row| row_matches_filter(schema, row, expr))
                .collect(),
            None => rows,
        };
        let batch = pivot_rows_to_batch(schema, &filtered, proj_idx);
        Ok(BatchScanResult {
            batch,
            path: ReadPath::Row,
            snapshot_seq,
        })
    }

    fn columnar_scan_batch(
        &mut self,
        schema: &TableSchema,
        proj_idx: &[usize],
        filter_cols: &[usize],
        filter: Option<&FilterExpr>,
    ) -> HybridResult<ColumnBatch> {
        let manifest = self
            .manifest
            .clone()
            .ok_or(HybridError::MissingProjection)?;
        let mut needed = BTreeSet::new();
        needed.extend(proj_idx.iter().copied());
        needed.extend(filter_cols.iter().copied());
        let load_cols: Vec<usize> = needed.into_iter().collect();
        let map = source_to_loaded(schema.columns.len(), &load_cols);
        let batch = self.load_combined_filtered(&manifest, schema, &load_cols, filter)?;
        let proj_loaded: Vec<usize> = proj_idx.iter().map(|&c| map[c]).collect();
        Ok(select_batch_columns(&batch, &proj_loaded))
    }

    /// Analytical scan with projection/filter/aggregate/top-K. Row path is an independent
    /// oracle; `Auto` uses the columnar projection when fresh and falls back to rows when
    /// stale/corrupt. `Columnar` errors instead of falling back.
    pub fn analytical_scan(
        &mut self,
        query: &AnalyticalQuery,
        consistency: ReadConsistency,
    ) -> HybridResult<AnalyticalResult> {
        let schema = self.engine.get_table(&self.table)?;
        let meta = validate_query(&schema, query)?;
        let route = self.choose_path(consistency, true)?;
        if route.path == ReadPath::Row {
            return self.row_eval_result(schema, meta, query);
        }
        let eval = match route.path {
            ReadPath::Cold => {
                #[cfg(feature = "lakehouse")]
                {
                    self.cold_eval(&schema, &meta, query)
                }
                #[cfg(not(feature = "lakehouse"))]
                {
                    Err(HybridError::ColdMissing)
                }
            }
            _ => self.columnar_eval(&schema, &meta, query),
        };
        match eval {
            Ok(rows) => Ok(AnalyticalResult {
                columns: meta.output_columns,
                rows,
                path: route.path,
                snapshot_seq: route.snapshot_seq,
            }),
            Err(err) if consistency == ReadConsistency::Auto && err.is_projection_error() => {
                self.row_eval_result(schema, meta, query)
            }
            Err(err) => Err(err),
        }
    }

    fn row_eval_result(
        &mut self,
        schema: TableSchema,
        meta: QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<AnalyticalResult> {
        let snapshot_seq = self.engine.current_history_seq()?;
        let rows = self.engine.scan_table(&self.table)?;
        let result_rows = if meta.aggregation {
            row_eval_aggregate(&schema, &rows, query, &meta)
        } else {
            row_eval_rows(&schema, &rows, query, &meta)
        };
        Ok(AnalyticalResult {
            columns: meta.output_columns,
            rows: result_rows,
            path: ReadPath::Row,
            snapshot_seq,
        })
    }

    fn columnar_eval(
        &mut self,
        schema: &TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Vec<Vec<Value>>> {
        let manifest = self
            .manifest
            .clone()
            .ok_or(HybridError::MissingProjection)?;
        self.columnar_eval_with_manifest(manifest, schema, meta, query)
    }

    fn columnar_eval_with_manifest(
        &mut self,
        manifest: ProjectionManifest,
        schema: &TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Vec<Vec<Value>>> {
        let mut needed = BTreeSet::new();
        if meta.aggregation {
            for &c in &query.group_by {
                needed.insert(c);
            }
            for (_, expr) in &meta.group_by_exprs {
                scalar_columns(expr, &mut needed);
            }
            for &agg in &query.aggregates {
                if let Some(c) = agg_column(agg) {
                    needed.insert(c);
                }
            }
        } else if !meta.select_exprs.is_empty() {
            for (_, expr) in &meta.select_exprs {
                scalar_columns(expr, &mut needed);
            }
        } else {
            for &c in &meta.projection {
                needed.insert(c);
            }
        }
        for (expr, _) in &meta.order_by_exprs {
            scalar_columns(expr, &mut needed);
        }
        for &c in &meta.filter_cols {
            needed.insert(c);
        }
        let load_cols: Vec<usize> = needed.into_iter().collect();
        let map = source_to_loaded(schema.columns.len(), &load_cols);
        let batch =
            self.load_combined_filtered(&manifest, schema, &load_cols, query.filter.as_ref())?;
        self.eval_loaded_batch(meta, query, &batch, &map)
    }

    pub(crate) fn eval_loaded_batch(
        &self,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
        batch: &ColumnBatch,
        map: &[usize],
    ) -> HybridResult<Vec<Vec<Value>>> {
        if meta.aggregation {
            let mapped_aggs: Vec<AggFunc> = query
                .aggregates
                .iter()
                .map(|&agg| remap_agg(agg, map))
                .collect();
            let mut rows: Vec<Vec<Value>> = if !meta.group_by_exprs.is_empty() {
                let group_pairs: Vec<(String, axion_columnar::ColumnArray)> = meta
                    .group_by_exprs
                    .iter()
                    .enumerate()
                    .map(|(idx, (name, expr))| {
                        let remapped = remap_scalar_expr(expr, map);
                        let arr = eval_expr(batch, None, &remapped)?;
                        Ok((format!("__grp_{idx}_{name}"), arr))
                    })
                    .collect::<HybridResult<_>>()?;
                let n_groups = group_pairs.len();
                let mut schema: Vec<(String, ColumnType)> = group_pairs
                    .iter()
                    .map(|(name, arr)| (name.clone(), arr.col_type()))
                    .collect();
                schema.extend(batch.schema.iter().cloned());
                let mut columns: Vec<ColumnArray> =
                    group_pairs.into_iter().map(|(_, arr)| arr).collect();
                columns.extend(batch.columns.iter().cloned());
                let derived = ColumnBatch::new(schema, columns, batch.num_rows);
                let group_cols: Vec<usize> = (0..n_groups).collect();
                let offset_aggs: Vec<AggFunc> = mapped_aggs
                    .into_iter()
                    .map(|agg| match agg {
                        AggFunc::Count => AggFunc::Count,
                        AggFunc::CountCol(c) => AggFunc::CountCol(n_groups + c),
                        AggFunc::CountDistinct(c) => AggFunc::CountDistinct(n_groups + c),
                        AggFunc::Sum(c) => AggFunc::Sum(n_groups + c),
                        AggFunc::Min(c) => AggFunc::Min(n_groups + c),
                        AggFunc::Max(c) => AggFunc::Max(n_groups + c),
                        AggFunc::Avg(c) => AggFunc::Avg(n_groups + c),
                    })
                    .collect();
                hash_group_by_aggregate(&derived, &group_cols, None, &offset_aggs)
                    .into_iter()
                    .map(|(mut key, values)| {
                        key.extend(values);
                        key
                    })
                    .collect()
            } else if query.group_by.is_empty() {
                let values = aggregate(batch, None, &mapped_aggs);
                vec![values]
            } else {
                let group_loaded: Vec<usize> = query.group_by.iter().map(|&c| map[c]).collect();
                let pairs = hash_group_by_aggregate(batch, &group_loaded, None, &mapped_aggs);
                pairs
                    .into_iter()
                    .map(|(mut key, values)| {
                        key.extend(values);
                        key
                    })
                    .collect()
            };
            if let Some(having) = &query.having {
                let output_schema = output_table_schema(&meta.output_columns);
                rows.retain(|row| filter_output_row(&output_schema, row, having));
            }
            if query.distinct {
                rows = dedup_rows_preserve(rows);
            }
            sort_rows(&mut rows, &meta.order_by);
            apply_offset_limit(&mut rows, query.offset, query.limit);
            return Ok(rows);
        }

        let projected = if !meta.select_exprs.is_empty() {
            let projections: Vec<(String, axion_columnar::ScalarExpr)> = meta
                .select_exprs
                .iter()
                .map(|(name, expr)| (name.clone(), remap_scalar_expr(expr, map)))
                .collect();
            project_batch_named(batch, None, &projections)?
        } else {
            let proj_loaded: Vec<usize> = meta.projection.iter().map(|&c| map[c]).collect();
            select_batch_columns(batch, &proj_loaded)
        };
        if !meta.order_by_exprs.is_empty() {
            let mut order_arrays = Vec::with_capacity(meta.order_by_exprs.len());
            for (expr, _) in &meta.order_by_exprs {
                let remapped = remap_scalar_expr(expr, map);
                order_arrays.push(eval_expr(batch, None, &remapped)?);
            }
            let out_len = projected.columns.len();
            let mut schema = projected.schema.clone();
            let mut columns = projected.columns.clone();
            let mut keys = Vec::with_capacity(meta.order_by_exprs.len());
            for (idx, ((_, asc), arr)) in
                meta.order_by_exprs.iter().zip(order_arrays).enumerate()
            {
                schema.push((format!("__order_{idx}"), arr.col_type()));
                columns.push(arr);
                keys.push(SortKey {
                    col: out_len + idx,
                    ascending: *asc,
                    nulls_first: *asc,
                });
            }
            let combined = ColumnBatch::new(schema, columns, batch.num_rows);
            let sorted = sort_batch(&combined, &keys)?;
            let mut rows: Vec<Vec<Value>> = batch_to_rows(&sorted)
                .into_iter()
                .map(|mut row| {
                    row.truncate(out_len);
                    row
                })
                .collect();
            if query.distinct {
                rows = dedup_rows_preserve(rows);
            }
            apply_offset_limit(&mut rows, query.offset, query.limit);
            return Ok(rows);
        }
        let final_batch = if !meta.order_by.is_empty() {
            if query.limit.is_some() && query.offset == 0 && !query.distinct {
                top_k_batch(&projected, &meta.order_by, query.limit.unwrap())?
            } else {
                sort_batch(&projected, &meta.order_by)?
            }
        } else if !query.distinct && query.offset == 0 {
            if let Some(k) = query.limit {
                if k < projected.num_rows {
                    let selection: Vec<usize> = (0..k).collect();
                    take_batch(&projected, &selection)?
                } else {
                    projected
                }
            } else {
                projected
            }
        } else {
            projected
        };
        let mut rows = batch_to_rows(&final_batch);
        if query.distinct {
            rows = dedup_rows_preserve(rows);
        }
        apply_offset_limit(&mut rows, query.offset, query.limit);
        Ok(rows)
    }

    /// Loads and filters requested source columns across all manifest segments in order.
    /// Whole-segment zone maps and persisted row-group stats prune without reading, and
    /// projection-only columns are decoded only for row groups with at least one match.
    fn load_combined_filtered(
        &mut self,
        manifest: &ProjectionManifest,
        schema: &TableSchema,
        load_cols: &[usize],
        filter: Option<&FilterExpr>,
    ) -> HybridResult<ColumnBatch> {
        let names: Vec<String> = load_cols
            .iter()
            .map(|&i| schema.columns[i].name.clone())
            .collect();
        let expected: Vec<(String, ColumnType)> = load_cols
            .iter()
            .map(|&i| {
                let col = &schema.columns[i];
                (col.name.clone(), col.col_type)
            })
            .collect();
        let filter_cols: Vec<usize> = if let Some(expr) = filter {
            let mut cols = BTreeSet::new();
            crate::query::filter_columns(expr, &mut cols)?;
            for &col in &cols {
                if col >= schema.columns.len() {
                    return Err(HybridError::InvalidQuery(format!(
                        "filter column {col} out of bounds for {} columns",
                        schema.columns.len()
                    )));
                }
            }
            cols.into_iter().collect()
        } else {
            Vec::new()
        };

        let mut parts: Vec<Vec<ColumnArray>> = vec![Vec::new(); load_cols.len()];
        let mut total_rows = 0usize;
        for seg in &manifest.segments {
            validate_segment_path(&seg.file, &self.prefix, &self.table)?;
            if seg.row_count == 0 {
                continue;
            }
            if let Some(expr) = filter {
                if !segment_may_match(seg, expr, schema) {
                    self.counters.warm_segments_pruned += 1;
                    continue;
                }
            }
            let bytes = self.read_verified_segment_bytes(seg)?;
            let reader = AxcolSegmentReader::open(&bytes).map_err(|e| {
                HybridError::CorruptProjection(format!("segment decode failed: {e}"))
            })?;
            if reader.num_rows() as u64 != seg.row_count {
                return Err(HybridError::CorruptProjection(format!(
                    "segment row count {} does not match manifest {}",
                    reader.num_rows(),
                    seg.row_count
                )));
            }
            if reader.schema() != manifest.columns.as_slice() {
                return Err(HybridError::CorruptProjection(
                    "segment column schema does not match manifest schema".to_string(),
                ));
            }
            let header_groups = validate_manifest_segment_stats(seg, &reader, schema)?;
            for group_idx in 0..reader.row_group_count() {
                let group_rows = reader
                    .row_group_row_count(group_idx)
                    .map_err(|e| HybridError::CorruptProjection(format!("row group: {e}")))?
                    as u64;
                if let Some(expr) = filter {
                    let zones: &[ColumnZoneMap] = if !seg.row_groups.is_empty() {
                        &seg.row_groups[group_idx].zone_maps
                    } else if let Some(groups) = &header_groups {
                        &groups[group_idx].zone_maps
                    } else {
                        &seg.zone_maps
                    };
                    if !expr_may_match(expr, zones, group_rows) {
                        self.counters.warm_row_groups_pruned += 1;
                        continue;
                    }
                }
                self.counters.warm_row_groups_scanned += 1;
                if let Some(expr) = filter {
                    let stage_names: Vec<String> = filter_cols
                        .iter()
                        .map(|&c| schema.columns[c].name.clone())
                        .collect();
                    let stage_batch = reader
                        .decode_row_group_projected(group_idx, &stage_names)
                        .map_err(|e| {
                            HybridError::CorruptProjection(format!(
                                "row group staged decode failed: {e}"
                            ))
                        })?;
                    self.counters.warm_columns_decoded += stage_names.len() as u64;
                    let stage_map = source_to_loaded(schema.columns.len(), &filter_cols);
                    let remapped = remap_filter(expr, &stage_map);
                    let selection = try_filter_batch_expr(&stage_batch, &remapped)?;
                    if selection.is_empty() {
                        // Late materialization: projection-only columns stay undecoded.
                        continue;
                    }
                    let stage_set: BTreeSet<usize> = filter_cols.iter().copied().collect();
                    let missing_cols: Vec<usize> = load_cols
                        .iter()
                        .copied()
                        .filter(|c| !stage_set.contains(c))
                        .collect();
                    let missing_batch = if missing_cols.is_empty() {
                        None
                    } else {
                        let missing_names: Vec<String> = missing_cols
                            .iter()
                            .map(|&c| schema.columns[c].name.clone())
                            .collect();
                        let batch = reader
                            .decode_row_group_projected(group_idx, &missing_names)
                            .map_err(|e| {
                                HybridError::CorruptProjection(format!(
                                    "row group projection decode failed: {e}"
                                ))
                            })?;
                        self.counters.warm_columns_decoded += missing_names.len() as u64;
                        Some(batch)
                    };
                    for (part_idx, &load_col) in load_cols.iter().enumerate() {
                        let array =
                            if let Some(pos) = filter_cols.iter().position(|&c| c == load_col) {
                                &stage_batch.columns[pos]
                            } else {
                                let pos = missing_cols
                                    .iter()
                                    .position(|&c| c == load_col)
                                    .ok_or_else(|| {
                                        HybridError::CorruptProjection(
                                            "projection column missing from row-group decode"
                                                .to_string(),
                                        )
                                    })?;
                                &missing_batch.as_ref().unwrap().columns[pos]
                            };
                        parts[part_idx].push(array.take(&selection).map_err(|e| {
                            HybridError::CorruptProjection(format!(
                                "row group selection failed: {e}"
                            ))
                        })?);
                    }
                    total_rows += selection.len();
                } else {
                    let group_batch = reader
                        .decode_row_group_projected(group_idx, &names)
                        .map_err(|e| {
                            HybridError::CorruptProjection(format!("row group decode failed: {e}"))
                        })?;
                    self.counters.warm_columns_decoded += names.len() as u64;
                    for (part_idx, array) in group_batch.columns.into_iter().enumerate() {
                        parts[part_idx].push(array);
                    }
                    total_rows += group_rows as usize;
                }
            }
        }
        let mut columns = Vec::with_capacity(expected.len());
        for (col_idx, (_, ty)) in expected.iter().enumerate() {
            let refs: Vec<&ColumnArray> = parts[col_idx].iter().collect();
            columns.push(concat_arrays(&refs, *ty)?);
        }
        Ok(ColumnBatch::new(expected, columns, total_rows))
    }

    fn read_verified_segment_bytes(&mut self, seg: &SegmentMeta) -> HybridResult<Vec<u8>> {
        let path = seg.file.clone();
        let expected_len = seg.len;
        let expected_crc = seg.crc;
        self.with_env(move |env| -> HybridResult<Vec<u8>> {
            if !env.file_exists(&path) {
                return Err(HybridError::CorruptProjection(format!(
                    "segment file {path} is missing"
                )));
            }
            let file = env
                .open_file(&path)
                .map_err(|e| HybridError::CorruptProjection(format!("segment open failed: {e}")))?;
            let len = file
                .len()
                .map_err(|e| HybridError::CorruptProjection(format!("segment len failed: {e}")))?;
            if len != expected_len {
                return Err(HybridError::CorruptProjection(format!(
                    "segment length {len} does not match manifest {expected_len}"
                )));
            }
            let len_usize = usize::try_from(len)
                .map_err(|_| HybridError::CorruptProjection("segment too large".to_string()))?;
            let mut bytes = vec![0u8; len_usize];
            file.read_exact_at(0, &mut bytes)
                .map_err(|e| HybridError::CorruptProjection(format!("segment read failed: {e}")))?;
            if crc32c(&bytes) != expected_crc {
                return Err(HybridError::CorruptProjection(
                    "segment CRC32C does not match manifest".to_string(),
                ));
            }
            Ok(bytes)
        })
    }

    /// Compares a fresh columnar projection against the row oracle for one query.
    /// Returns `Ok(false)` on any column/row mismatch; `Columnar` consistency requires a
    /// currently fresh projection.
    pub fn verify_query_oracle(&mut self, query: &AnalyticalQuery) -> HybridResult<bool> {
        let columnar = self.analytical_scan(query, ReadConsistency::Columnar)?;
        let row = self.analytical_scan(query, ReadConsistency::Row)?;
        Ok(columnar.columns == row.columns && columnar.rows == row.rows)
    }

    /// Runtime maintenance counters plus manifest/projection metrics.
    pub fn stats(&mut self) -> HybridResult<HybridStats> {
        let rows = self.engine.table_row_count(&self.table)?;
        let history_seq = self.engine.current_history_seq()?;
        let projection = self.projection_status()?;
        let (
            manifest_segments,
            manifest_segment_bytes,
            manifest_history_seq,
            manifest_row_count,
            manifest_built_at_ticks,
        ) = match &self.manifest {
            Some(m) => (
                m.segments.len(),
                m.total_segment_bytes(),
                Some(m.history_seq),
                Some(m.row_count),
                Some(m.built_at_ticks),
            ),
            None => (0, 0, None, None, None),
        };
        #[cfg(feature = "lakehouse")]
        let cold_status = Some(self.cold_status()?);
        #[cfg(feature = "lakehouse")]
        let cold_stats = Some(self.cold_stats());
        #[cfg(feature = "lakehouse")]
        let cold_cache = Some(self.cold_cache_stats());
        Ok(HybridStats {
            table: self.table.clone(),
            rows,
            history_seq,
            projection,
            manifest_segments,
            manifest_segment_bytes,
            manifest_history_seq,
            manifest_row_count,
            manifest_built_at_ticks,
            full_refreshes: self.counters.full_refreshes,
            incremental_refreshes: self.counters.incremental_refreshes,
            compactions: self.counters.compactions,
            auto_write_refreshes: self.counters.auto_write_refreshes,
            auto_compactions: self.counters.auto_compactions,
            warm_segments_pruned: self.counters.warm_segments_pruned,
            warm_row_groups_scanned: self.counters.warm_row_groups_scanned,
            warm_row_groups_pruned: self.counters.warm_row_groups_pruned,
            warm_columns_decoded: self.counters.warm_columns_decoded,
            #[cfg(feature = "lakehouse")]
            cold_status,
            #[cfg(feature = "lakehouse")]
            cold_stats,
            #[cfg(feature = "lakehouse")]
            cold_cache,
        })
    }

    /// Full row/columnar verification oracle: reloads every segment, checks manifest checksums
    /// and schema, and compares every row plus history sequence and fingerprints against the
    /// live row store.
    pub fn verify_projection(&mut self) -> HybridResult<ProjectionVerification> {
        let manifest = match self.manifest.clone() {
            Some(manifest) => manifest,
            None => {
                if let Some(err) = &self.manifest_error {
                    return Err(HybridError::CorruptProjection(err.clone()));
                }
                return Err(HybridError::MissingProjection);
            }
        };
        for seg in &manifest.segments {
            validate_segment_path(&seg.file, &self.prefix, &self.table)?;
        }
        let schema = self.engine.get_table(&self.table)?;
        let current_history_seq = self.engine.current_history_seq()?;
        let rows = self.engine.scan_table(&self.table)?;
        let current_schema_crc = schema_crc(&schema);
        let current_row_fingerprint = if manifest.format_version == 1 {
            fingerprint_rows_v1(&rows)
        } else {
            fingerprint_rows(&rows)
        };
        let columns_match = schema_columns_match(&schema, &manifest.columns);
        let all_cols: Vec<usize> = (0..schema.columns.len()).collect();
        let seg_batch = self.load_combined_filtered(&manifest, &schema, &all_cols, None)?;
        let seg_rows = batch_to_rows(&seg_batch);
        let segment_row_fingerprint = if manifest.format_version == 1 {
            fingerprint_rows_v1(&seg_rows)
        } else {
            fingerprint_rows(&seg_rows)
        };
        let rows_match = seg_rows == rows;
        let row_count = rows.len() as u64;
        let mut reasons = Vec::new();
        if manifest.table != self.table {
            reasons.push("table name mismatch");
        }
        if manifest.table_id != schema.id {
            reasons.push("table id mismatch");
        }
        if manifest.schema_crc != current_schema_crc || !columns_match {
            reasons.push("schema mismatch");
        }
        if manifest.history_seq != current_history_seq {
            reasons.push("history sequence mismatch");
        }
        if manifest.row_count != row_count {
            reasons.push("row count mismatch");
        }
        if manifest.row_fingerprint != current_row_fingerprint {
            reasons.push("row fingerprint mismatch");
        }
        if !rows_match {
            reasons.push("columnar rows differ from row store");
        }
        let matches = reasons.is_empty();
        let first_crc = manifest.segments.first().map_or(0, |s| s.crc);
        Ok(ProjectionVerification {
            matches,
            reason: reasons.join("; "),
            manifest_history_seq: manifest.history_seq,
            current_history_seq,
            manifest_schema_crc: manifest.schema_crc,
            current_schema_crc,
            manifest_row_count: manifest.row_count,
            current_row_count: row_count,
            manifest_row_fingerprint: manifest.row_fingerprint,
            current_row_fingerprint,
            segment_row_fingerprint,
            rows_match,
            columns_match,
            segment_crc: first_crc,
            segment_len: manifest.total_segment_bytes(),
            segment_count: manifest.segments.len(),
            total_segment_bytes: manifest.total_segment_bytes(),
        })
    }
}

/// Validates manifest row-group stat summary against the authoritative segment header.
fn validate_manifest_segment_stats(
    seg: &SegmentMeta,
    reader: &AxcolSegmentReader<'_>,
    schema: &TableSchema,
) -> HybridResult<Option<Vec<manifest::SegmentRowGroup>>> {
    let header_groups = reader.row_group_stats().map(|groups| {
        groups
            .iter()
            .map(|group| manifest::SegmentRowGroup {
                row_count: group.row_count as u64,
                zone_maps: group
                    .columns
                    .iter()
                    .map(|col| ColumnZoneMap {
                        min: col.min.clone(),
                        max: col.max.clone(),
                        null_count: col.null_count,
                    })
                    .collect(),
            })
            .collect::<Vec<_>>()
    });
    let manifest_columns: Vec<(String, ColumnType)> = schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect();
    if !seg.row_groups.is_empty() {
        let header = header_groups.as_ref().ok_or_else(|| {
            HybridError::CorruptProjection(
                "manifest persists row-group stats but segment header has none".to_string(),
            )
        })?;
        if header.len() != seg.row_groups.len() {
            return Err(HybridError::CorruptProjection(
                "manifest row-group count does not match segment header".to_string(),
            ));
        }
        for (manifest_group, header_group) in seg.row_groups.iter().zip(header) {
            if manifest_group.row_count != header_group.row_count {
                return Err(HybridError::CorruptProjection(
                    "manifest row-group row count does not match segment header".to_string(),
                ));
            }
            if manifest_group.zone_maps.len() != manifest_columns.len() {
                return Err(HybridError::CorruptProjection(
                    "manifest row-group zone map count mismatch".to_string(),
                ));
            }
            manifest::validate_zone_maps(
                &manifest_group.zone_maps,
                manifest_group.row_count,
                &manifest_columns,
            )
            .map_err(HybridError::CorruptProjection)?;
            for (mz, hz) in manifest_group.zone_maps.iter().zip(&header_group.zone_maps) {
                if mz.null_count != hz.null_count
                    || !zone_bound_eq(&mz.min, &hz.min)
                    || !zone_bound_eq(&mz.max, &hz.max)
                {
                    return Err(HybridError::CorruptProjection(
                        "manifest row-group stats do not match segment header stats".to_string(),
                    ));
                }
            }
        }
    }
    Ok(header_groups)
}

fn zone_bound_eq(a: &Option<Value>, b: &Option<Value>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => x == y || cmp_value(x, y) == std::cmp::Ordering::Equal,
        _ => false,
    }
}

/// Conservative zone-map filter pruning: false only when no row in the segment can match.
fn segment_may_match(seg: &SegmentMeta, expr: &FilterExpr, schema: &TableSchema) -> bool {
    if seg.zone_maps.len() != schema.columns.len() {
        return true;
    }
    if seg.row_count == 0 {
        return false;
    }
    expr_may_match(expr, &seg.zone_maps, seg.row_count)
}

fn expr_may_match(expr: &FilterExpr, zones: &[ColumnZoneMap], row_count: u64) -> bool {
    match expr {
        FilterExpr::Pred(pred) => zone_pred_may_match(pred, zones, row_count),
        FilterExpr::ScalarCompare { .. }
        | FilterExpr::ScalarIsNull { .. }
        | FilterExpr::ScalarIsBool { .. }
        | FilterExpr::ScalarLike { .. } => true,
        FilterExpr::And(children) => children.iter().all(|c| expr_may_match(c, zones, row_count)),
        FilterExpr::Or(children) => children.iter().any(|c| expr_may_match(c, zones, row_count)),
        FilterExpr::Not(_) => true,
    }
}

fn like_literal_prefix(pattern: &str) -> (String, bool) {
    let mut out = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    out.push(next);
                } else {
                    out.push('\\');
                }
            }
            '%' | '_' => return (out, true),
            other => out.push(other),
        }
    }
    (out, false)
}

fn prefix_successor(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = char::from_u32(last as u32 + 1) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn zone_pred_may_match(pred: &ColumnPredicate, zones: &[ColumnZoneMap], row_count: u64) -> bool {
    let col = match pred {
        ColumnPredicate::Eq(c, _)
        | ColumnPredicate::Neq(c, _)
        | ColumnPredicate::Lt(c, _)
        | ColumnPredicate::Le(c, _)
        | ColumnPredicate::Gt(c, _)
        | ColumnPredicate::Ge(c, _)
        | ColumnPredicate::IsNull(c)
        | ColumnPredicate::IsNotNull(c)
        | ColumnPredicate::In { col: c, .. }
        | ColumnPredicate::Between { col: c, .. }
        | ColumnPredicate::Like { col: c, .. }
        | ColumnPredicate::IsBool { col: c, .. } => *c,
    };
    let Some(zone) = zones.get(col) else {
        return true;
    };
    if row_count == 0 {
        return false;
    }
    match pred {
        ColumnPredicate::IsNull(_) => zone.null_count > 0,
        ColumnPredicate::IsNotNull(_) => zone.null_count < row_count,
        ColumnPredicate::IsBool {
            value, negated, ..
        } => {
            if zone.null_count == row_count {
                return *negated;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            let has_true = matches!(max, Value::Bool(true)) && matches!(min, Value::Bool(_));
            let has_false = matches!(min, Value::Bool(false)) && matches!(max, Value::Bool(_));
            if *negated {
                zone.null_count > 0 || if *value { has_false } else { has_true }
            } else if *value {
                has_true
            } else {
                has_false
            }
        }
        ColumnPredicate::In {
            values, negated, ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            if *negated {
                if counts_equal_zone(min, max) {
                    let only = min;
                    if values
                        .iter()
                        .any(|v| !v.is_null() && cmp_value(v, only) == std::cmp::Ordering::Equal)
                    {
                        return false;
                    }
                    return true;
                }
                return true;
            }
            values.iter().any(|v| {
                !v.is_null()
                    && cmp_value(v, min) != std::cmp::Ordering::Less
                    && cmp_value(v, max) != std::cmp::Ordering::Greater
            })
        }
        ColumnPredicate::Between {
            low,
            high,
            negated,
            ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            if low.is_null() && high.is_null() {
                return false;
            }
            if low.is_null() {
                return *negated
                    && zone
                        .max
                        .as_ref()
                        .is_some_and(|max| cmp_value(max, high) == std::cmp::Ordering::Greater);
            }
            if high.is_null() {
                return *negated
                    && zone
                        .min
                        .as_ref()
                        .is_some_and(|min| cmp_value(min, low) == std::cmp::Ordering::Less);
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            if *negated {
                cmp_value(min, low) == std::cmp::Ordering::Less
                    || cmp_value(max, high) == std::cmp::Ordering::Greater
            } else {
                cmp_value(max, low) != std::cmp::Ordering::Less
                    && cmp_value(min, high) != std::cmp::Ordering::Greater
            }
        }
        ColumnPredicate::Like {
            pattern, negated, ..
        } => {
            if zone.null_count == row_count {
                return false;
            }
            if *negated {
                return true;
            }
            let (prefix, has_wildcard) = like_literal_prefix(pattern);
            if prefix.is_empty() {
                return true;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            let (Value::Text(min), Value::Text(max)) = (min, max) else {
                return true;
            };
            if has_wildcard {
                if max.as_str() < prefix.as_str() {
                    return false;
                }
                if let Some(succ) = prefix_successor(&prefix) {
                    if min.as_str() >= succ.as_str() {
                        return false;
                    }
                }
                true
            } else {
                if max.as_str() < prefix.as_str() || min.as_str() > prefix.as_str() {
                    return false;
                }
                true
            }
        }
        ColumnPredicate::Eq(_, rhs)
        | ColumnPredicate::Neq(_, rhs)
        | ColumnPredicate::Lt(_, rhs)
        | ColumnPredicate::Le(_, rhs)
        | ColumnPredicate::Gt(_, rhs)
        | ColumnPredicate::Ge(_, rhs) => {
            if rhs.is_null() {
                return false;
            }
            if zone.null_count == row_count {
                return false;
            }
            let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
                return true;
            };
            match pred {
                ColumnPredicate::Eq(_, _) => {
                    cmp_value(rhs, min) != std::cmp::Ordering::Less
                        && cmp_value(rhs, max) != std::cmp::Ordering::Greater
                }
                ColumnPredicate::Neq(_, _) => {
                    !(zone.null_count == 0
                        && counts_equal_zone(min, max)
                        && cmp_value(min, rhs) == std::cmp::Ordering::Equal)
                }
                ColumnPredicate::Lt(_, _) => cmp_value(min, rhs) == std::cmp::Ordering::Less,
                ColumnPredicate::Le(_, _) => cmp_value(min, rhs) != std::cmp::Ordering::Greater,
                ColumnPredicate::Gt(_, _) => cmp_value(max, rhs) == std::cmp::Ordering::Greater,
                ColumnPredicate::Ge(_, _) => cmp_value(max, rhs) != std::cmp::Ordering::Less,
                _ => true,
            }
        }
    }
}

fn counts_equal_zone(min: &Value, max: &Value) -> bool {
    cmp_value(min, max) == std::cmp::Ordering::Equal
}

fn concat_arrays(arrays: &[&ColumnArray], col_type: ColumnType) -> HybridResult<ColumnArray> {
    let mismatch = || {
        HybridError::CorruptProjection(
            "segment column array type does not match schema".to_string(),
        )
    };
    match col_type {
        ColumnType::Int => {
            let mut values = Vec::new();
            let mut validity = NullBitmap::new_empty();
            for arr in arrays {
                let ColumnArray::Int64 {
                    values: v,
                    validity: val,
                } = arr
                else {
                    return Err(mismatch());
                };
                for row in 0..v.len() {
                    values.push(v[row]);
                    validity.push(val.is_valid(row));
                }
            }
            Ok(ColumnArray::Int64 { values, validity })
        }
        ColumnType::Float => {
            let mut values = Vec::new();
            let mut validity = NullBitmap::new_empty();
            for arr in arrays {
                let ColumnArray::Float64 {
                    values: v,
                    validity: val,
                } = arr
                else {
                    return Err(mismatch());
                };
                for row in 0..v.len() {
                    values.push(v[row]);
                    validity.push(val.is_valid(row));
                }
            }
            Ok(ColumnArray::Float64 { values, validity })
        }
        ColumnType::Bool => {
            let mut values = Vec::new();
            let mut validity = NullBitmap::new_empty();
            for arr in arrays {
                let ColumnArray::Bool {
                    values: v,
                    validity: val,
                } = arr
                else {
                    return Err(mismatch());
                };
                for row in 0..v.len() {
                    values.push(v[row]);
                    validity.push(val.is_valid(row));
                }
            }
            Ok(ColumnArray::Bool { values, validity })
        }
        ColumnType::Text
        | ColumnType::Jsonb
        | ColumnType::Uuid
        | ColumnType::Array
        | ColumnType::Inet
        | ColumnType::Blob => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            let mut validity = NullBitmap::new_empty();
            let expect_utf8 = matches!(
                col_type,
                ColumnType::Text
                    | ColumnType::Jsonb
                    | ColumnType::Uuid
                    | ColumnType::Array
                    | ColumnType::Inet
            );
            for arr in arrays {
                let (is_utf8, offs, src_data, val) = match arr {
                    ColumnArray::Utf8 {
                        offsets,
                        data,
                        validity,
                    } => (true, offsets, data, validity),
                    ColumnArray::Binary {
                        offsets,
                        data,
                        validity,
                    } => (false, offsets, data, validity),
                    _ => return Err(mismatch()),
                };
                if expect_utf8 != is_utf8 {
                    return Err(mismatch());
                }
                for row in 0..val.len() {
                    let valid = val.is_valid(row);
                    validity.push(valid);
                    if valid {
                        let start = offs[row] as usize;
                        let end = offs[row + 1] as usize;
                        if start > end || end > src_data.len() {
                            return Err(HybridError::CorruptProjection(
                                "invalid string/binary offsets in segment".to_string(),
                            ));
                        }
                        data.extend_from_slice(&src_data[start..end]);
                    }
                    offsets.push(u32::try_from(data.len()).map_err(|_| {
                        HybridError::CorruptProjection(
                            "concatenated column buffer exceeds u32 offsets".to_string(),
                        )
                    })?);
                }
            }
            if matches!(
                col_type,
                ColumnType::Text
                    | ColumnType::Jsonb
                    | ColumnType::Uuid
                    | ColumnType::Array
                    | ColumnType::Inet
            ) {
                Ok(ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                })
            } else {
                Ok(ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                })
            }
        }
        ColumnType::Date => {
            let mut values = Vec::new();
            let mut validity = NullBitmap::new_empty();
            for arr in arrays {
                let ColumnArray::Date32 {
                    values: v,
                    validity: val,
                } = arr
                else {
                    return Err(mismatch());
                };
                for row in 0..v.len() {
                    values.push(v[row]);
                    validity.push(val.is_valid(row));
                }
            }
            Ok(ColumnArray::Date32 { values, validity })
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut values = Vec::new();
            let mut validity = NullBitmap::new_empty();
            for arr in arrays {
                let ColumnArray::Timestamp64 {
                    values: v,
                    validity: val,
                } = arr
                else {
                    return Err(mismatch());
                };
                for row in 0..v.len() {
                    values.push(v[row]);
                    validity.push(val.is_valid(row));
                }
            }
            Ok(ColumnArray::Timestamp64 { values, validity })
        }
    }
}

fn schema_columns_match(schema: &TableSchema, columns: &[(String, ColumnType)]) -> bool {
    schema.columns.len() == columns.len()
        && schema
            .columns
            .iter()
            .zip(columns)
            .all(|(def, (name, col_type))| def.name == *name && def.col_type == *col_type)
}

fn resolve_projection(
    schema: &TableSchema,
    projection: Option<&[&str]>,
) -> HybridResult<Vec<usize>> {
    let indices: Vec<usize> = match projection {
        None => (0..schema.columns.len()).collect(),
        Some(names) => {
            if names.is_empty() {
                return Err(HybridError::InvalidQuery(
                    "projection must contain at least one column".to_string(),
                ));
            }
            let mut out = Vec::with_capacity(names.len());
            for name in names {
                let idx = schema.column_index(name).ok_or_else(|| {
                    HybridError::Schema(SchemaError::ColumnNotFound((*name).to_string()))
                })?;
                out.push(idx);
            }
            out
        }
    };
    Ok(indices)
}

pub(crate) fn source_to_loaded(num_source_cols: usize, load_cols: &[usize]) -> Vec<usize> {
    let mut map = vec![0usize; num_source_cols];
    for (loaded_idx, &source_idx) in load_cols.iter().enumerate() {
        map[source_idx] = loaded_idx;
    }
    map
}

pub(crate) fn select_batch_columns(batch: &ColumnBatch, indices: &[usize]) -> ColumnBatch {
    let schema: Vec<(String, ColumnType)> = indices
        .iter()
        .map(|&idx| batch.schema[idx].clone())
        .collect();
    let columns = indices
        .iter()
        .map(|&idx| batch.columns[idx].clone())
        .collect();
    ColumnBatch::new(schema, columns, batch.num_rows)
}

pub(crate) fn agg_column(agg: AggFunc) -> Option<usize> {
    match agg {
        AggFunc::Count => None,
        AggFunc::CountCol(c)
        | AggFunc::CountDistinct(c)
        | AggFunc::Sum(c)
        | AggFunc::Min(c)
        | AggFunc::Max(c)
        | AggFunc::Avg(c) => Some(c),
    }
}

fn atomic_write_file<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> HybridResult<()> {
    let tmp = format!("{path}.tmp");
    let result = (|| -> HybridResult<()> {
        let mut file = env.open_file(&tmp).map_err(|e| {
            HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                "manifest temp open failed: {e}"
            )))
        })?;
        file.set_len(0).map_err(|e| {
            HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                "manifest temp truncate failed: {e}"
            )))
        })?;
        file.write_all_at(0, bytes).map_err(|e| {
            HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                "manifest temp write failed: {e}"
            )))
        })?;
        file.sync_all().map_err(|e| {
            HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                "manifest temp sync failed: {e}"
            )))
        })?;
        env.rename_file(&tmp, path).map_err(|e| {
            HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                "manifest rename failed: {e}"
            )))
        })?;
        Ok(())
    })();
    if result.is_err() {
        let _ = env.remove_file(&tmp);
    }
    result
}
