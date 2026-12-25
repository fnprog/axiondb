//! Std-only local object-store columnar lakehouse layer (`axion-lakehouse`).
//!
//! Tables live under `tables/<name>/` in an [`ObjectStore`]:
//! - `manifests/<id>.mf`: immutable versioned table manifests with parent lineage
//! - `data/<id>.seg`: immutable CRC32C-framed columnar append segments
//! - `indexes/<id>.idx`: immutable index-epoch zone-map metadata
//! - `refs/heads/<branch>` and `refs/tags/<tag>`: mutable/immutable snapshot refs
//! - `next_id`: CAS-allocated manifest/epoch id counter
//!
//! Commits write immutable data/index/manifest objects, then CAS the branch ref with conflict
//! retry. Scans resolve rows from the manifest's segment list in epoch order.

pub mod error;
pub mod http_store;
pub mod manifest;
pub mod object_store;
pub mod retention;
pub mod segment;
pub mod sigv4;
mod wire;

pub use error::{LakehouseError, StoreError};
#[cfg(feature = "http-transport")]
pub use http_store::TcpHttpTransport;
#[cfg(feature = "http-tls")]
pub use http_store::{
    load_tls_client_config, load_tls_client_config_from_file,
    load_tls_client_config_from_system_roots, load_tls_client_config_with_identity,
};
pub use http_store::{
    parse_retry_after, HttpObjectStore, HttpRequest, HttpResponse, HttpTransport,
    MockHttpTransport, MultipartConfig, RequestSigner, RetryConfig,
};
pub use manifest::{
    ColumnSpec, IndexEntry, IndexFile, IndexRef, Manifest, MutationKind, SegmentRef,
};
pub use object_store::{
    EnvObjectStore, LocalObjectStore, MemoryObjectStore, ObjectMeta, ObjectStore,
};
pub use retention::{RetentionMetrics, RetentionPlan, RetentionPolicy, RetentionReport};
pub use segment::{
    batch_from_rows, decode_segment, decode_segment_projected, encode_segment,
    encode_segment_with_row_group_rows, rows_from_batch, segment_info, segment_schema,
    segment_stats, ColumnStats, RowGroupStats, SegmentReader, SegmentStats, SegmentStatsSummary,
    DEFAULT_SEGMENT_ROW_GROUP_ROWS,
};
pub use sigv4::{
    format_amz_timestamp, hex_encode, hmac_sha256, sha256, sha256_hex, AwsCredentials,
    AwsSigV4Signer, SigV4Signer,
};

use std::collections::{BTreeMap, BTreeSet};

use axion_columnar::{
    aggregate as columnar_aggregate, filter_batch_expr, project_batch_named, AggFunc, ColumnBatch,
    FilterExpr, ScalarExpr,
};
use axion_schema::{codec::encode_key_value, ColumnType, Value};

const MAX_RETRIES: usize = 64;

/// Reference to a table state: a branch head, a tag, or an explicit snapshot id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableRef {
    Branch(String),
    Tag(String),
    Snapshot(u64),
}

impl TableRef {
    pub fn main() -> Self {
        TableRef::Branch("main".to_string())
    }

    pub fn branch(name: impl Into<String>) -> Self {
        TableRef::Branch(name.into())
    }

    pub fn tag(name: impl Into<String>) -> Self {
        TableRef::Tag(name.into())
    }

    pub fn snapshot(id: u64) -> Self {
        TableRef::Snapshot(id)
    }
}

/// Materialized scan result with the manifest schema and deterministic primary-key row order.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanResult {
    pub schema: Vec<ColumnSpec>,
    pub rows: Vec<Vec<Value>>,
}

enum MutationRequest {
    Rows(MutationKind, Vec<Vec<Value>>),
    DeleteKeys(Vec<Value>),
}

fn validate_name(kind: &str, name: &str) -> Result<(), LakehouseError> {
    if name.is_empty() || name == "." || name == ".." || name.len() > 128 {
        return Err(LakehouseError::InvalidInput(format!(
            "invalid {kind} name {name:?}"
        )));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
    {
        return Err(LakehouseError::InvalidInput(format!(
            "invalid {kind} name {name:?}"
        )));
    }
    Ok(())
}

fn validate_column(col: &ColumnSpec) -> Result<(), LakehouseError> {
    if col.name.is_empty() {
        return Err(LakehouseError::Schema("empty column name".to_string()));
    }
    if let Some(default) = &col.default {
        if !default.matches_type(col.col_type) {
            return Err(LakehouseError::Schema(format!(
                "default for column {} does not match {:?}",
                col.name, col.col_type
            )));
        }
        if !col.nullable && default.is_null() {
            return Err(LakehouseError::Schema(format!(
                "non-nullable column {} has null default",
                col.name
            )));
        }
    }
    Ok(())
}

fn validate_rows(
    schema: &[ColumnSpec],
    pk_idx: usize,
    rows: &[Vec<Value>],
) -> Result<(), LakehouseError> {
    for row in rows {
        if row.len() != schema.len() {
            return Err(LakehouseError::InvalidInput(format!(
                "row has {} values, schema has {}",
                row.len(),
                schema.len()
            )));
        }
        for (spec, value) in schema.iter().zip(row) {
            if !value.matches_type(spec.col_type) {
                return Err(LakehouseError::Schema(format!(
                    "value {value:?} does not match column {} type {:?}",
                    spec.name, spec.col_type
                )));
            }
            if value.is_null() && !spec.nullable {
                return Err(LakehouseError::Schema(format!(
                    "column {} is not nullable",
                    spec.name
                )));
            }
        }
        if row[pk_idx].is_null() {
            return Err(LakehouseError::Schema(
                "primary key value cannot be null".to_string(),
            ));
        }
    }
    Ok(())
}

fn parse_id(bytes: &[u8], key: &str) -> Result<u64, LakehouseError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| LakehouseError::Corrupt(format!("non-UTF8 ref id at {key}")))?;
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(LakehouseError::Corrupt(format!(
            "invalid ref id {text:?} at {key}"
        )));
    }
    text.parse::<u64>()
        .map_err(|_| LakehouseError::Corrupt(format!("invalid ref id {text:?} at {key}")))
}

fn table_prefix(table: &str) -> String {
    format!("tables/{table}")
}

fn manifest_key(table: &str, id: u64) -> String {
    format!("{}/manifests/{id:020}.mf", table_prefix(table))
}

fn data_key(table: &str, id: u64) -> String {
    format!("{}/data/{id:020}.seg", table_prefix(table))
}

fn index_key(table: &str, id: u64) -> String {
    format!("{}/indexes/{id:020}.idx", table_prefix(table))
}

fn branch_key(table: &str, branch: &str) -> String {
    format!("{}/refs/heads/{branch}", table_prefix(table))
}

fn tag_key(table: &str, tag: &str) -> String {
    format!("{}/refs/tags/{tag}", table_prefix(table))
}

fn next_id_key(table: &str) -> String {
    format!("{}/next_id", table_prefix(table))
}

/// Generic lakehouse table layer over any [`ObjectStore`].
pub struct Lakehouse<S: ObjectStore> {
    store: S,
    pub(crate) retention_metrics: RetentionMetrics,
}

impl<S: ObjectStore> Lakehouse<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            retention_metrics: RetentionMetrics::default(),
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    pub fn into_store(self) -> S {
        self.store
    }

    /// Creates a new table with manifest id 1 and a `main` branch.
    pub fn create_table(
        &mut self,
        table: &str,
        columns: Vec<ColumnSpec>,
        primary_key: &str,
    ) -> Result<(), LakehouseError> {
        validate_name("table", table)?;
        if self.store.head(&branch_key(table, "main")).is_ok() {
            return Err(LakehouseError::AlreadyExists(format!("table {table}")));
        }
        if columns.is_empty() {
            return Err(LakehouseError::Schema(
                "table needs at least one column".to_string(),
            ));
        }
        let mut names = BTreeSet::new();
        for col in &columns {
            validate_column(col)?;
            if !names.insert(col.name.clone()) {
                return Err(LakehouseError::Schema(format!(
                    "duplicate column {}",
                    col.name
                )));
            }
        }
        let pk_idx = columns
            .iter()
            .position(|c| c.name == primary_key)
            .ok_or_else(|| {
                LakehouseError::Schema(format!("primary key column {primary_key} not in schema"))
            })?;
        if columns[pk_idx].nullable {
            return Err(LakehouseError::Schema(
                "primary key column must be non-nullable".to_string(),
            ));
        }
        let manifest = Manifest {
            table: table.to_string(),
            id: 1,
            parent: None,
            primary_key: primary_key.to_string(),
            schema: columns,
            segments: Vec::new(),
            indexes: Vec::new(),
        };
        self.store
            .put(&manifest_key(table, 1), &manifest.encode())
            .map_err(|e| match e {
                StoreError::InvalidInput(msg) => LakehouseError::InvalidInput(msg),
                other => LakehouseError::Store(other),
            })?;
        let _ = self.store.put_if_absent(&next_id_key(table), b"2")?;
        if self
            .store
            .put_if_absent(&branch_key(table, "main"), b"1")?
            .is_none()
        {
            return Err(LakehouseError::AlreadyExists(format!("table {table}")));
        }
        Ok(())
    }

    fn alloc_id(&mut self, table: &str) -> Result<u64, LakehouseError> {
        for _ in 0..MAX_RETRIES {
            let key = next_id_key(table);
            let meta = self
                .store
                .head(&key)
                .map_err(|e| self.store_err(e, &format!("table {table} next_id")))?;
            let bytes = self.store.get(&key)?;
            let current = parse_id(&bytes, &key)?;
            let next = current
                .checked_add(1)
                .ok_or_else(|| LakehouseError::Corrupt("id counter overflow".to_string()))?;
            match self
                .store
                .cas(&key, Some(meta.version), next.to_string().as_bytes())
            {
                Ok(_) => return Ok(current),
                Err(StoreError::Conflict { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Err(LakehouseError::RetriesExhausted)
    }

    fn store_err(&self, err: StoreError, what: &str) -> LakehouseError {
        match err {
            StoreError::NotFound => LakehouseError::NotFound(what.to_string()),
            other => LakehouseError::Store(other),
        }
    }

    fn read_ref_id(&mut self, _table: &str, key: &str) -> Result<u64, LakehouseError> {
        let bytes = self.store.get(key).map_err(|e| self.store_err(e, key))?;
        parse_id(&bytes, key)
    }

    fn resolve_id(&mut self, table: &str, r: &TableRef) -> Result<u64, LakehouseError> {
        match r {
            TableRef::Snapshot(id) => {
                if *id == 0 {
                    return Err(LakehouseError::InvalidInput(
                        "snapshot id 0 is invalid".to_string(),
                    ));
                }
                Ok(*id)
            }
            TableRef::Branch(branch) => {
                validate_name("branch", branch)?;
                self.read_ref_id(table, &branch_key(table, branch))
            }
            TableRef::Tag(tag) => {
                validate_name("tag", tag)?;
                self.read_ref_id(table, &tag_key(table, tag))
            }
        }
    }

    fn load_manifest(&mut self, table: &str, id: u64) -> Result<Manifest, LakehouseError> {
        let key = manifest_key(table, id);
        let bytes = self
            .store
            .get(&key)
            .map_err(|e| self.store_err(e, &format!("manifest {id} of {table}")))?;
        let manifest = Manifest::decode(&bytes)?;
        if manifest.table != table {
            return Err(LakehouseError::Corrupt(format!(
                "manifest belongs to table {}, expected {table}",
                manifest.table
            )));
        }
        if manifest.id != id {
            return Err(LakehouseError::Corrupt(format!(
                "manifest id {} does not match key id {id}",
                manifest.id
            )));
        }
        Ok(manifest)
    }

    /// Loads an explicit manifest snapshot by id.
    pub fn manifest_at(&mut self, table: &str, id: u64) -> Result<Manifest, LakehouseError> {
        validate_name("table", table)?;
        self.load_manifest(table, id)
    }

    /// Resolves a branch/tag/snapshot reference to its manifest.
    pub fn resolve_manifest(
        &mut self,
        table: &str,
        r: &TableRef,
    ) -> Result<Manifest, LakehouseError> {
        validate_name("table", table)?;
        let id = self.resolve_id(table, r)?;
        self.load_manifest(table, id)
    }

    fn scan_manifest_rows(
        &mut self,
        table: &str,
        manifest: &Manifest,
    ) -> Result<Vec<Vec<Value>>, LakehouseError> {
        let pk_idx = manifest.primary_key_index()?;
        let mut state: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
        for seg_ref in &manifest.segments {
            let bytes = self
                .store
                .get(&seg_ref.key)
                .map_err(|e| self.store_err(e, &format!("segment {} of {table}", seg_ref.key)))?;
            let reader = SegmentReader::open(&bytes)?;
            if let Some(summary) = &seg_ref.stats {
                summary.validate_against(&segment::segment_stats(&bytes)?)?;
            }
            let batch = reader.decode_all()?;
            if batch.num_rows as u64 != seg_ref.row_count {
                return Err(LakehouseError::Corrupt(format!(
                    "segment {} row count {} does not match manifest {}",
                    seg_ref.key, batch.num_rows, seg_ref.row_count
                )));
            }
            let mut col_map = Vec::with_capacity(manifest.schema.len());
            for spec in &manifest.schema {
                match batch.column_index(&spec.name) {
                    Some(idx) => {
                        if batch.schema[idx].1 != spec.col_type {
                            return Err(LakehouseError::Corrupt(format!(
                                "segment {} column {} type {:?} != manifest {:?}",
                                seg_ref.key, spec.name, batch.schema[idx].1, spec.col_type
                            )));
                        }
                        col_map.push(Some(idx));
                    }
                    None => col_map.push(None),
                }
            }
            for row_idx in 0..batch.num_rows {
                let mut row = Vec::with_capacity(manifest.schema.len());
                for (spec, maybe_idx) in manifest.schema.iter().zip(&col_map) {
                    match maybe_idx {
                        Some(col_idx) => row.push(batch.columns[*col_idx].get_value(row_idx)),
                        None => row.push(spec.default.clone().unwrap_or(Value::Null)),
                    }
                }
                if row[pk_idx].is_null() {
                    return Err(LakehouseError::Corrupt(format!(
                        "segment {} contains null primary key",
                        seg_ref.key
                    )));
                }
                let key_bytes = encode_key_value(&row[pk_idx]);
                match seg_ref.kind {
                    MutationKind::Insert | MutationKind::Upsert => {
                        state.insert(key_bytes, row);
                    }
                    MutationKind::Delete => {
                        state.remove(&key_bytes);
                    }
                }
            }
        }
        Ok(state.into_values().collect())
    }

    /// Scans live rows for a branch/tag/snapshot in deterministic primary-key order.
    pub fn scan_rows(&mut self, table: &str, r: &TableRef) -> Result<ScanResult, LakehouseError> {
        let manifest = self.resolve_manifest(table, r)?;
        let rows = self.scan_manifest_rows(table, &manifest)?;
        Ok(ScanResult {
            schema: manifest.schema,
            rows,
        })
    }

    /// Scans into a `ColumnBatch`, optionally applying an `axion-columnar` filter and projection.
    pub fn scan_batch(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[String]>,
    ) -> Result<ColumnBatch, LakehouseError> {
        let scanned = self.scan_rows(table, r)?;
        let pairs: Vec<(String, ColumnType)> = scanned
            .schema
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect();
        let batch = batch_from_rows(&pairs, &scanned.rows)?;
        let selection = filter.map(|expr| filter_batch_expr(&batch, expr));
        let projections: Vec<(String, ScalarExpr)> = match projection {
            None => pairs
                .iter()
                .enumerate()
                .map(|(idx, (name, _))| (name.clone(), ScalarExpr::col(idx)))
                .collect(),
            Some(names) => {
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    let idx = batch.column_index(name).ok_or_else(|| {
                        LakehouseError::Schema(format!("projection column {name} not found"))
                    })?;
                    out.push((name.clone(), ScalarExpr::col(idx)));
                }
                out
            }
        };
        project_batch_named(&batch, selection.as_deref(), &projections).map_err(Into::into)
    }

    /// Runs columnar aggregates over a filtered scan; aggregate column indices match table schema.
    pub fn aggregate(
        &mut self,
        table: &str,
        r: &TableRef,
        filter: Option<&FilterExpr>,
        aggs: &[AggFunc],
    ) -> Result<Vec<Value>, LakehouseError> {
        let batch = self.scan_batch(table, r, filter, None)?;
        Ok(columnar_aggregate(&batch, None, aggs))
    }

    fn commit_request(
        &mut self,
        table: &str,
        branch: &str,
        request: &MutationRequest,
    ) -> Result<u64, LakehouseError> {
        validate_name("table", table)?;
        validate_name("branch", branch)?;
        let req_is_empty = match request {
            MutationRequest::Rows(_, rows) => rows.is_empty(),
            MutationRequest::DeleteKeys(keys) => keys.is_empty(),
        };
        if req_is_empty {
            let key = branch_key(table, branch);
            return self.read_ref_id(table, &key);
        }
        for _ in 0..MAX_RETRIES {
            let ref_key = branch_key(table, branch);
            let ref_meta = self
                .store
                .head(&ref_key)
                .map_err(|e| self.store_err(e, &format!("branch {branch} of {table}")))?;
            let ref_bytes = self.store.get(&ref_key)?;
            let head_id = parse_id(&ref_bytes, &ref_key)?;
            let head = self.load_manifest(table, head_id)?;
            let pk_idx = head.primary_key_index()?;

            let (kind, rows): (MutationKind, Vec<Vec<Value>>) = match request {
                MutationRequest::Rows(kind, rows) => {
                    validate_rows(&head.schema, pk_idx, rows)?;
                    if *kind == MutationKind::Insert {
                        let existing = self.scan_manifest_rows(table, &head)?;
                        let mut seen: BTreeSet<Vec<u8>> = existing
                            .iter()
                            .map(|row| encode_key_value(&row[pk_idx]))
                            .collect();
                        for row in rows {
                            if !seen.insert(encode_key_value(&row[pk_idx])) {
                                return Err(LakehouseError::DuplicateKey);
                            }
                        }
                    }
                    (*kind, rows.clone())
                }
                MutationRequest::DeleteKeys(keys) => {
                    let pk_spec = &head.schema[pk_idx];
                    let mut tombstones = Vec::with_capacity(keys.len());
                    for key in keys {
                        if key.is_null() || !key.matches_type(pk_spec.col_type) {
                            return Err(LakehouseError::Schema(format!(
                                "delete key {key:?} does not match primary key type {:?}",
                                pk_spec.col_type
                            )));
                        }
                        let mut row = vec![Value::Null; head.schema.len()];
                        row[pk_idx] = key.clone();
                        tombstones.push(row);
                    }
                    (MutationKind::Delete, tombstones)
                }
            };

            let new_id = self.alloc_id(table)?;
            let seg_bytes = encode_segment(&head.schema_pairs(), &rows)?;
            let seg_stats = segment::segment_stats(&seg_bytes)?;
            let summary = SegmentStatsSummary::from_segment_stats(&seg_stats);
            let keys: Vec<Vec<u8>> = rows
                .iter()
                .map(|row| encode_key_value(&row[pk_idx]))
                .collect();
            let min_key = keys.iter().min().cloned();
            let max_key = keys.iter().max().cloned();

            let seg_key = data_key(table, new_id);
            if self.store.put_if_absent(&seg_key, &seg_bytes)?.is_none() {
                continue;
            }
            let idx_key = index_key(table, new_id);
            let index = IndexFile {
                table: table.to_string(),
                epoch: new_id,
                entries: vec![IndexEntry {
                    segment_key: seg_key.clone(),
                    min_key: min_key.clone(),
                    max_key: max_key.clone(),
                }],
            };
            if self
                .store
                .put_if_absent(&idx_key, &index.encode())?
                .is_none()
            {
                continue;
            }
            let mut new_manifest = head.clone();
            new_manifest.id = new_id;
            new_manifest.parent = Some(head.id);
            new_manifest.segments.push(SegmentRef {
                key: seg_key,
                epoch: new_id,
                row_count: rows.len() as u64,
                kind,
                min_key,
                max_key,
                stats: Some(summary),
            });
            new_manifest.indexes.push(IndexRef {
                key: idx_key,
                epoch: new_id,
                entry_count: 1,
            });
            let mf_key = manifest_key(table, new_id);
            if self
                .store
                .put_if_absent(&mf_key, &new_manifest.encode())?
                .is_none()
            {
                continue;
            }
            match self.store.cas(
                &ref_key,
                Some(ref_meta.version),
                new_id.to_string().as_bytes(),
            ) {
                Ok(_) => return Ok(new_id),
                Err(StoreError::Conflict { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Err(LakehouseError::RetriesExhausted)
    }

    /// Appends rows, rejecting duplicate primary keys. Returns the new manifest id.
    pub fn append_rows(
        &mut self,
        table: &str,
        branch: &str,
        rows: Vec<Vec<Value>>,
    ) -> Result<u64, LakehouseError> {
        self.commit_request(
            table,
            branch,
            &MutationRequest::Rows(MutationKind::Insert, rows),
        )
    }

    /// Inserts or replaces rows by primary key. Returns the new manifest id.
    pub fn upsert_rows(
        &mut self,
        table: &str,
        branch: &str,
        rows: Vec<Vec<Value>>,
    ) -> Result<u64, LakehouseError> {
        self.commit_request(
            table,
            branch,
            &MutationRequest::Rows(MutationKind::Upsert, rows),
        )
    }

    /// Deletes rows by primary key (missing keys are ignored). Returns the new manifest id.
    pub fn delete_keys(
        &mut self,
        table: &str,
        branch: &str,
        keys: Vec<Value>,
    ) -> Result<u64, LakehouseError> {
        self.commit_request(table, branch, &MutationRequest::DeleteKeys(keys))
    }

    /// Evolves the table schema by adding a column (existing segments read its default/null).
    pub fn add_column(
        &mut self,
        table: &str,
        branch: &str,
        column: ColumnSpec,
    ) -> Result<u64, LakehouseError> {
        validate_name("table", table)?;
        validate_name("branch", branch)?;
        validate_column(&column)?;
        if !column.nullable && column.default.is_none() {
            return Err(LakehouseError::Schema(format!(
                "non-nullable column {} requires a default",
                column.name
            )));
        }
        for _ in 0..MAX_RETRIES {
            let ref_key = branch_key(table, branch);
            let ref_meta = self
                .store
                .head(&ref_key)
                .map_err(|e| self.store_err(e, &format!("branch {branch} of {table}")))?;
            let ref_bytes = self.store.get(&ref_key)?;
            let head_id = parse_id(&ref_bytes, &ref_key)?;
            let head = self.load_manifest(table, head_id)?;
            if head.schema.iter().any(|c| c.name == column.name) {
                return Err(LakehouseError::Schema(format!(
                    "column {} already exists",
                    column.name
                )));
            }
            let new_id = self.alloc_id(table)?;
            let mut new_manifest = head.clone();
            new_manifest.id = new_id;
            new_manifest.parent = Some(head.id);
            new_manifest.schema.push(column.clone());
            let mf_key = manifest_key(table, new_id);
            if self
                .store
                .put_if_absent(&mf_key, &new_manifest.encode())?
                .is_none()
            {
                continue;
            }
            match self.store.cas(
                &ref_key,
                Some(ref_meta.version),
                new_id.to_string().as_bytes(),
            ) {
                Ok(_) => return Ok(new_id),
                Err(StoreError::Conflict { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Err(LakehouseError::RetriesExhausted)
    }

    fn create_ref_named(
        &mut self,
        table: &str,
        kind: &str,
        name: &str,
        key: &str,
        from: &TableRef,
    ) -> Result<(), LakehouseError> {
        validate_name("table", table)?;
        validate_name(kind, name)?;
        let id = self.resolve_id(table, from)?;
        let _ = self.load_manifest(table, id)?;
        if self
            .store
            .put_if_absent(key, id.to_string().as_bytes())?
            .is_none()
        {
            return Err(LakehouseError::AlreadyExists(format!(
                "{kind} {name} on table {table}"
            )));
        }
        Ok(())
    }

    /// Creates a branch pointing at the manifest resolved from `from`.
    pub fn create_branch(
        &mut self,
        table: &str,
        branch: &str,
        from: &TableRef,
    ) -> Result<(), LakehouseError> {
        if branch == "main" {
            return Err(LakehouseError::AlreadyExists("branch main".to_string()));
        }
        let key = branch_key(table, branch);
        self.create_ref_named(table, "branch", branch, &key, from)
    }

    /// Creates an immutable tag pointing at the manifest resolved from `from`.
    pub fn create_tag(
        &mut self,
        table: &str,
        tag: &str,
        from: &TableRef,
    ) -> Result<(), LakehouseError> {
        let key = tag_key(table, tag);
        self.create_ref_named(table, "tag", tag, &key, from)
    }

    fn list_refs(
        &mut self,
        table: &str,
        prefix: &str,
    ) -> Result<Vec<(String, u64)>, LakehouseError> {
        validate_name("table", table)?;
        let metas = self.store.list(prefix)?;
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            let name = meta
                .key
                .strip_prefix(prefix)
                .unwrap_or_default()
                .to_string();
            let bytes = self.store.get(&meta.key)?;
            out.push((name, parse_id(&bytes, &meta.key)?));
        }
        out.sort();
        Ok(out)
    }

    pub fn list_branches(&mut self, table: &str) -> Result<Vec<(String, u64)>, LakehouseError> {
        let prefix = format!("{}/refs/heads/", table_prefix(table));
        self.list_refs(table, &prefix)
    }

    pub fn list_tags(&mut self, table: &str) -> Result<Vec<(String, u64)>, LakehouseError> {
        let prefix = format!("{}/refs/tags/", table_prefix(table));
        self.list_refs(table, &prefix)
    }

    /// Walks manifest parent lineage newest-first (bounded against cycles).
    pub fn history(
        &mut self,
        table: &str,
        from: &TableRef,
    ) -> Result<Vec<Manifest>, LakehouseError> {
        validate_name("table", table)?;
        let mut id = Some(self.resolve_id(table, from)?);
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        while let Some(current) = id {
            if !seen.insert(current) {
                return Err(LakehouseError::Corrupt(format!(
                    "manifest lineage cycle at id {current}"
                )));
            }
            let manifest = match self.load_manifest(table, current) {
                Ok(manifest) => manifest,
                Err(LakehouseError::NotFound(_))
                | Err(LakehouseError::Store(StoreError::NotFound))
                    if !out.is_empty() =>
                {
                    let pruned = retention::load_pruned(&mut self.store, table)?;
                    if pruned.contains(&current) {
                        break;
                    }
                    return Err(LakehouseError::Corrupt(format!(
                        "manifest lineage references missing pruned boundary {current}"
                    )));
                }
                Err(err) => return Err(err),
            };
            id = manifest.parent;
            out.push(manifest);
        }
        Ok(out)
    }
}
