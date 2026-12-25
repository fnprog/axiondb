//! `HybridTable`: one logical table over the hot row `TableEngine` and an optional
//! materialized `.axcol` columnar projection with crash-safe sidecar manifests.
//!
//! The row engine remains authoritative. Projections are derived state: every
//! materialization records the table id, schema CRC, history sequence, row count, row
//! fingerprint, and a checksummed `.axcol` segment in a sidecar manifest. Reads verify
//! freshness before using the columnar path and deterministically fall back to the row
//! path when stale/corrupt unless strict columnar consistency is requested.

pub mod error;
pub mod manifest;
pub mod query;

use std::collections::BTreeSet;

use axion_columnar::{
    aggregate, filter_batch_expr, hash_group_by_aggregate, pivot_rows_to_batch,
    read_segment_projected, sort_batch, take_batch, top_k_batch, write_segment, ColumnBatch,
};
use axion_hal::{crc32c, Environment, StorageFile};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, TableSchema, Value};

pub use error::{HybridError, HybridResult};
pub use manifest::ProjectionManifest;
pub use query::{
    AggFunc, AnalyticalQuery, AnalyticalResult, BatchScanResult, ColumnBatch as ColumnarBatch,
    ColumnPredicate, FilterExpr, ReadConsistency, ReadPath, RouteReason, SelectRoute, SortKey,
};

use manifest::{
    fingerprint_rows, manifest_path, schema_crc, segment_path, segment_prefix,
    validate_rows_materializable, validate_segment_path,
};
use query::{
    apply_limit, batch_to_rows, remap_agg, remap_filter, row_eval_aggregate, row_eval_rows,
    row_matches_filter, sort_rows, validate_filter_indices, validate_query, QueryMeta,
};

/// Automatic refresh triggers evaluated on analytical reads / `refresh_if_due`.
///
/// `Manual` (the default) only refreshes on an explicit `refresh()` call. With either
/// trigger set, an existing stale projection is rebuilt before an `Auto` analytical read
/// when the history sequence advanced by at least `after_changes` or `Environment::now()`
/// advanced by at least `interval_ticks`; structural staleness (schema/segment/corrupt
/// manifest) is repaired immediately while a policy is enabled. A missing projection is
/// never built implicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RefreshPolicy {
    pub after_changes: Option<u64>,
    pub interval_ticks: Option<u64>,
}

impl RefreshPolicy {
    pub fn manual() -> Self {
        Self::default()
    }

    pub fn enabled(&self) -> bool {
        self.after_changes.is_some() || self.interval_ticks.is_some()
    }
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
}

pub struct HybridTable<E: Environment> {
    engine: TableEngine<E>,
    prefix: String,
    table: String,
    policy: RefreshPolicy,
    manifest: Option<ProjectionManifest>,
    manifest_error: Option<String>,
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
        let mut hybrid = Self {
            engine,
            prefix: prefix.to_string(),
            table: table.to_string(),
            policy,
            manifest: None,
            manifest_error: None,
        };
        hybrid.cleanup_stale_temps();
        hybrid.reload_manifest()?;
        Ok(hybrid)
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

    /// Forwards SQL (DML, transactions, SELECT, DDL) directly to the hot row engine.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<QueryResult>, SchemaError> {
        self.engine.execute_sql(sql)
    }

    pub fn begin_transaction(&mut self) -> Result<(), SchemaError> {
        self.engine.begin_transaction()
    }

    pub fn commit_transaction(&mut self) -> Result<(), SchemaError> {
        self.engine.commit_transaction()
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
            for path in paths {
                if path == manifest_tmp || (path.starts_with(&seg_prefix) && path.ends_with(".tmp"))
                {
                    let _ = env.remove_file(&path);
                }
            }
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
                    validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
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
        validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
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
        let seg = manifest.segment_file.clone();
        let expected_len = manifest.segment_len;
        let check = self.with_env(move |env| -> HybridResult<Option<u64>> {
            if !env.file_exists(&seg) {
                return Ok(Some(u64::MAX));
            }
            let file = env
                .open_file(&seg)
                .map_err(|e| HybridError::CorruptProjection(format!("segment open failed: {e}")))?;
            let len = file
                .len()
                .map_err(|e| HybridError::CorruptProjection(format!("segment len failed: {e}")))?;
            Ok(Some(len))
        })?;
        match check {
            Some(u64::MAX) => Ok(ProjectionStatus::Stale(StaleReason::SegmentMissing)),
            Some(actual) if actual != expected_len => {
                Ok(ProjectionStatus::Stale(StaleReason::SegmentLength {
                    manifest: expected_len,
                    actual,
                }))
            }
            _ => Ok(ProjectionStatus::Fresh {
                history_seq: manifest.history_seq,
                row_count: manifest.row_count,
            }),
        }
    }

    /// Materializes the current committed row state into a new `.axcol` segment and
    /// atomically swaps the sidecar manifest.
    pub fn refresh(&mut self) -> HybridResult<ProjectionManifest> {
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
        let row_fingerprint = fingerprint_rows(&rows);
        let schema_crc = schema_crc(&schema);
        let table_id = schema.id;
        let columns: Vec<(String, ColumnType)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect();
        let seg_path = segment_path(&self.prefix, &self.table, history_seq, row_fingerprint);
        let seg_path_for_write = seg_path.clone();

        let (segment_len, segment_crc, built_at_ticks) =
            self.with_env(move |env| -> HybridResult<(u64, u32, u64)> {
                write_segment(env, &seg_path_for_write, &batch).map_err(|e| {
                    HybridError::Io(axion_hal::IoError::InvalidInput(format!(
                        "segment write failed: {e}"
                    )))
                })?;
                let file = env.open_file(&seg_path_for_write).map_err(|e| {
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
                Ok((len, crc32c(&bytes), env.now().as_ticks()))
            })?;

        let manifest = ProjectionManifest {
            format_version: manifest::MANIFEST_FORMAT_VERSION,
            table: self.table.clone(),
            table_id,
            schema_crc,
            history_seq,
            row_count,
            row_fingerprint,
            built_at_ticks,
            segment_file: seg_path.clone(),
            segment_len,
            segment_crc,
            columns,
        };
        let encoded = manifest.encode();
        let m_path = manifest_path(&self.prefix, &self.table);
        let seg_prefix = segment_prefix(&self.prefix, &self.table);
        let new_seg = seg_path.clone();
        self.with_env(move |env| -> HybridResult<()> {
            atomic_write_file(env, &m_path, &encoded)?;
            // Post-commit cleanup only: unreferenced old segments and stale temps.
            let paths: Vec<String> = env.list_files();
            let manifest_tmp = format!("{m_path}.tmp");
            for path in paths {
                if path == new_seg {
                    continue;
                }
                if path == manifest_tmp
                    || (path.starts_with(&seg_prefix)
                        && (path.ends_with(".axcol") || path.ends_with(".tmp")))
                {
                    let _ = env.remove_file(&path);
                }
            }
            Ok(())
        })?;
        self.manifest = Some(manifest.clone());
        self.manifest_error = None;
        Ok(manifest)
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
                self.refresh()?;
                return Ok(true);
            }
            return Ok(false);
        };
        let due = self.policy_due(&manifest, &status)?;
        if due {
            self.refresh()?;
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
                let mut due = false;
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
            if consistency == ReadConsistency::Columnar {
                return Err(HybridError::TransactionActive);
            }
            let snapshot_seq = self.engine.current_history_seq()?;
            return Ok(SelectRoute {
                path: ReadPath::Row,
                reason: RouteReason::TransactionActive,
                snapshot_seq,
            });
        }
        if consistency == ReadConsistency::Auto && allow_refresh {
            // Auto reads never fail solely because maintenance failed; fall back below.
            let _ = self.refresh_if_due();
        }
        let status = self.projection_status()?;
        match status {
            ProjectionStatus::Fresh { history_seq, .. } => Ok(SelectRoute {
                path: ReadPath::Columnar,
                reason: RouteReason::ProjectionFresh,
                snapshot_seq: history_seq,
            }),
            ProjectionStatus::Missing => {
                if consistency == ReadConsistency::Columnar {
                    return Err(HybridError::MissingProjection);
                }
                let snapshot_seq = self.engine.current_history_seq()?;
                Ok(SelectRoute {
                    path: ReadPath::Row,
                    reason: RouteReason::ProjectionMissing,
                    snapshot_seq,
                })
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
                Ok(SelectRoute {
                    path: ReadPath::Row,
                    reason: route_reason,
                    snapshot_seq,
                })
            }
        }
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
        match self.columnar_scan_batch(&schema, &proj_idx, &filter_cols, filter) {
            Ok(batch) => Ok(BatchScanResult {
                batch,
                path: ReadPath::Columnar,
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
        validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
        let mut needed = BTreeSet::new();
        needed.extend(proj_idx.iter().copied());
        needed.extend(filter_cols.iter().copied());
        let load_cols: Vec<usize> = needed.into_iter().collect();
        let map = source_to_loaded(schema.columns.len(), &load_cols);
        let batch = self.load_columnar_batch(&manifest, schema, &load_cols)?;
        let proj_loaded: Vec<usize> = proj_idx.iter().map(|&c| map[c]).collect();
        let projected = select_batch_columns(&batch, &proj_loaded);
        let output = match filter {
            Some(expr) => {
                let remapped = remap_filter(expr, &map);
                let selection = filter_batch_expr(&batch, &remapped);
                take_batch(&projected, &selection)?
            }
            None => projected,
        };
        Ok(output)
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
        match self.columnar_eval(&schema, &meta, query) {
            Ok(rows) => Ok(AnalyticalResult {
                columns: meta.output_columns,
                rows,
                path: ReadPath::Columnar,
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
        validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
        let mut needed = BTreeSet::new();
        if meta.aggregation {
            for &c in &query.group_by {
                needed.insert(c);
            }
            for &agg in &query.aggregates {
                if let Some(c) = agg_column(agg) {
                    needed.insert(c);
                }
            }
        } else {
            for &c in &meta.projection {
                needed.insert(c);
            }
        }
        for &c in &meta.filter_cols {
            needed.insert(c);
        }
        let load_cols: Vec<usize> = needed.into_iter().collect();
        let map = source_to_loaded(schema.columns.len(), &load_cols);
        let batch = self.load_columnar_batch(&manifest, schema, &load_cols)?;
        let selection = match &query.filter {
            Some(expr) => {
                let remapped = remap_filter(expr, &map);
                Some(filter_batch_expr(&batch, &remapped))
            }
            None => None,
        };

        if meta.aggregation {
            let mapped_aggs: Vec<AggFunc> = query
                .aggregates
                .iter()
                .map(|&agg| remap_agg(agg, &map))
                .collect();
            let mut rows: Vec<Vec<Value>> = if query.group_by.is_empty() {
                let values = aggregate(&batch, selection.as_deref(), &mapped_aggs);
                vec![values]
            } else {
                let group_loaded: Vec<usize> = query.group_by.iter().map(|&c| map[c]).collect();
                let pairs = hash_group_by_aggregate(
                    &batch,
                    &group_loaded,
                    selection.as_deref(),
                    &mapped_aggs,
                );
                pairs
                    .into_iter()
                    .map(|(mut key, values)| {
                        key.extend(values);
                        key
                    })
                    .collect()
            };
            sort_rows(&mut rows, &meta.order_by);
            apply_limit(&mut rows, query.limit);
            return Ok(rows);
        }

        let proj_loaded: Vec<usize> = meta.projection.iter().map(|&c| map[c]).collect();
        let projected = select_batch_columns(&batch, &proj_loaded);
        let filtered = match selection {
            Some(sel) => take_batch(&projected, &sel)?,
            None => projected,
        };
        let final_batch = if !meta.order_by.is_empty() {
            if let Some(k) = query.limit {
                top_k_batch(&filtered, &meta.order_by, k)?
            } else {
                sort_batch(&filtered, &meta.order_by)?
            }
        } else if let Some(k) = query.limit {
            if k < filtered.num_rows {
                let selection: Vec<usize> = (0..k).collect();
                take_batch(&filtered, &selection)?
            } else {
                filtered
            }
        } else {
            filtered
        };
        Ok(batch_to_rows(&final_batch))
    }

    fn load_columnar_batch(
        &mut self,
        manifest: &ProjectionManifest,
        schema: &TableSchema,
        load_cols: &[usize],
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
        self.load_segment_expected(manifest, &names, &expected)
    }

    fn load_segment_expected(
        &mut self,
        manifest: &ProjectionManifest,
        names: &[String],
        expected: &[(String, ColumnType)],
    ) -> HybridResult<ColumnBatch> {
        validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
        let seg = manifest.segment_file.clone();
        let expected_len = manifest.segment_len;
        let expected_crc = manifest.segment_crc;
        let name_refs: Vec<String> = names.to_vec();
        let batch = self.with_env(move |env| -> HybridResult<ColumnBatch> {
            if !env.file_exists(&seg) {
                return Err(HybridError::CorruptProjection(format!(
                    "segment file {seg} is missing"
                )));
            }
            let file = env
                .open_file(&seg)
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
            let refs: Vec<&str> = name_refs.iter().map(|s| s.as_str()).collect();
            read_segment_projected(env, &seg, &refs)
                .map_err(|e| HybridError::CorruptProjection(format!("segment decode failed: {e}")))
        })?;
        if batch.schema != expected {
            return Err(HybridError::CorruptProjection(
                "segment column schema does not match manifest/table schema".to_string(),
            ));
        }
        Ok(batch)
    }

    /// Compares a fresh columnar projection against the row oracle for one query.
    /// Returns `Ok(false)` on any column/row mismatch; `Columnar` consistency requires a
    /// currently fresh projection.
    pub fn verify_query_oracle(&mut self, query: &AnalyticalQuery) -> HybridResult<bool> {
        let columnar = self.analytical_scan(query, ReadConsistency::Columnar)?;
        let row = self.analytical_scan(query, ReadConsistency::Row)?;
        Ok(columnar.columns == row.columns && columnar.rows == row.rows)
    }

    /// Full row/columnar verification oracle: reloads the segment, checks its manifest
    /// checksum and schema, and compares every row plus history sequence and fingerprints
    /// against the live row store.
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
        validate_segment_path(&manifest.segment_file, &self.prefix, &self.table)?;
        let schema = self.engine.get_table(&self.table)?;
        let current_history_seq = self.engine.current_history_seq()?;
        let rows = self.engine.scan_table(&self.table)?;
        let current_schema_crc = schema_crc(&schema);
        let current_row_fingerprint = fingerprint_rows(&rows);
        let columns_match = schema_columns_match(&schema, &manifest.columns);
        let names: Vec<String> = manifest.columns.iter().map(|(n, _)| n.clone()).collect();
        let seg_batch = self.load_segment_expected(&manifest, &names, &manifest.columns)?;
        let seg_rows = batch_to_rows(&seg_batch);
        let segment_row_fingerprint = fingerprint_rows(&seg_rows);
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
            segment_crc: manifest.segment_crc,
            segment_len: manifest.segment_len,
        })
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

fn source_to_loaded(num_source_cols: usize, load_cols: &[usize]) -> Vec<usize> {
    let mut map = vec![0usize; num_source_cols];
    for (loaded_idx, &source_idx) in load_cols.iter().enumerate() {
        map[source_idx] = loaded_idx;
    }
    map
}

fn select_batch_columns(batch: &ColumnBatch, indices: &[usize]) -> ColumnBatch {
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

fn agg_column(agg: AggFunc) -> Option<usize> {
    match agg {
        AggFunc::Count => None,
        AggFunc::Sum(c) | AggFunc::Min(c) | AggFunc::Max(c) | AggFunc::Avg(c) => Some(c),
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
