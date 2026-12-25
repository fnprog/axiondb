//! Feature-gated versioned lakehouse cold tier for `HybridTable`.
//!
//! The hot row `TableEngine` remains authoritative. A cold snapshot is a versioned
//! `axion-lakehouse` table stored in the same `Environment` namespace as the hybrid sidecar,
//! guarded by a CRC32C-framed cold manifest recording table id, schema CRC, history sequence,
//! row count, row fingerprint, build ticks, snapshot id, and columns. Cold reads verify the
//! manifest against the current hot table and verify the lakehouse snapshot/manifest/segment
//! objects before scanning; stale/missing/corrupt cold state falls back to rows in `Auto` and
//! can be rebuilt by `refresh_cold`/`rebuild_cold`.

use std::collections::{BTreeMap, BTreeSet};

use axion_columnar::{filter_batch_expr, pivot_rows_to_batch, take_batch, ColumnBatch};
use axion_hal::{crc32c, Environment, StorageFile};
use axion_lakehouse::{
    ColumnSpec, Lakehouse, LakehouseError, ObjectMeta, ObjectStore, StoreError, TableRef,
};
use axion_schema::{codec, ColumnType, Value};

use crate::error::{HybridError, HybridResult};
use crate::manifest::{
    finish_row_fingerprint, hex_encode, rows_hash_state, schema_crc, validate_rows_materializable,
};
use crate::query::{AnalyticalQuery, FilterExpr};
use crate::{HybridTable, QueryMeta};

pub use axion_lakehouse::TableRef as ColdSnapshotRef;

const COLD_MANIFEST_MAGIC: u32 = 0x4348_5841; // "AXHC" little-endian
const COLD_MANIFEST_VERSION: u32 = 1;
const COLD_TABLE: &str = "cold";

/// Decoded cold-tier sidecar manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdManifest {
    pub format_version: u32,
    pub table: String,
    pub table_id: u32,
    pub schema_crc: u32,
    pub history_seq: u64,
    pub row_count: u64,
    pub row_fingerprint: u64,
    pub built_at_ticks: u64,
    /// Lakehouse manifest id on the cold `main` branch.
    pub snapshot_id: u64,
    pub columns: Vec<(String, ColumnType)>,
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> HybridResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| HybridError::ManifestCorrupt("cold manifest offset overflow".into()))?;
        if end > self.bytes.len() {
            return Err(HybridError::ManifestCorrupt("truncated cold manifest".into()));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u32(&mut self) -> HybridResult<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> HybridResult<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn string(&mut self) -> HybridResult<String> {
        let len = self.u32()? as usize;
        let raw = self.take(len)?;
        String::from_utf8(raw.to_vec())
            .map_err(|_| HybridError::ManifestCorrupt("cold manifest string is not UTF-8".into()))
    }
}

impl ColdManifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        put_u32(&mut buf, COLD_MANIFEST_MAGIC);
        put_u32(&mut buf, COLD_MANIFEST_VERSION);
        put_str(&mut buf, &self.table);
        put_u32(&mut buf, self.table_id);
        put_u32(&mut buf, self.schema_crc);
        put_u64(&mut buf, self.history_seq);
        put_u64(&mut buf, self.row_count);
        put_u64(&mut buf, self.row_fingerprint);
        put_u64(&mut buf, self.built_at_ticks);
        put_u64(&mut buf, self.snapshot_id);
        put_u32(&mut buf, self.columns.len() as u32);
        for (name, ty) in &self.columns {
            put_str(&mut buf, name);
            buf.push(ty.to_tag());
        }
        let crc = crc32c(&buf);
        put_u32(&mut buf, crc);
        buf
    }

    pub fn decode(bytes: &[u8]) -> HybridResult<Self> {
        let corrupt = |msg: &str| HybridError::ManifestCorrupt(format!("cold: {msg}"));
        if bytes.len() < 12 {
            return Err(corrupt("manifest too small"));
        }
        let body_end = bytes.len() - 4;
        let stored = u32::from_le_bytes(bytes[body_end..].try_into().unwrap());
        if crc32c(&bytes[..body_end]) != stored {
            return Err(corrupt("CRC32C mismatch"));
        }
        let mut r = Reader::new(&bytes[..body_end]);
        if r.u32()? != COLD_MANIFEST_MAGIC {
            return Err(corrupt("invalid magic"));
        }
        let format_version = r.u32()?;
        if format_version != COLD_MANIFEST_VERSION {
            return Err(corrupt("unsupported format version"));
        }
        let table = r.string()?;
        let table_id = r.u32()?;
        let schema_crc = r.u32()?;
        let history_seq = r.u64()?;
        let row_count = r.u64()?;
        let row_fingerprint = r.u64()?;
        let built_at_ticks = r.u64()?;
        let snapshot_id = r.u64()?;
        let num_cols = r.u32()? as usize;
        if num_cols == 0 || num_cols > 4096 {
            return Err(corrupt("invalid column count"));
        }
        let mut columns = Vec::with_capacity(num_cols.min(256));
        for _ in 0..num_cols {
            let name = r.string()?;
            let tag = r.take(1)?[0];
            let ty = ColumnType::from_tag(tag)
                .map_err(|_| corrupt("invalid column type tag"))?;
            columns.push((name, ty));
        }
        if r.pos != body_end || table.is_empty() || snapshot_id == 0 {
            return Err(corrupt("trailing bytes or empty metadata"));
        }
        Ok(Self {
            format_version,
            table,
            table_id,
            schema_crc,
            history_seq,
            row_count,
            row_fingerprint,
            built_at_ticks,
            snapshot_id,
            columns,
        })
    }
}

/// Reason a cold snapshot is not usable for the current hot table state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColdStaleReason {
    ManifestCorrupt(String),
    TableMissing,
    TableIdChanged { manifest: u32, current: u32 },
    SchemaChanged,
    HistorySeq { manifest: u64, current: u64 },
    RowCount { manifest: u64, current: u64 },
    SnapshotMissing(u64),
    Corrupt(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColdStatus {
    Missing,
    Fresh {
        snapshot_id: u64,
        history_seq: u64,
        row_count: u64,
    },
    Stale(ColdStaleReason),
}

/// Full row/checksum verification of the cold snapshot against the authoritative row store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdVerification {
    pub matches: bool,
    pub reason: String,
    pub snapshot_id: u64,
    pub manifest_history_seq: u64,
    pub current_history_seq: u64,
    pub manifest_row_count: u64,
    pub current_row_count: u64,
    pub manifest_row_fingerprint: u64,
    pub current_row_fingerprint: u64,
    pub cold_row_fingerprint: u64,
    pub rows_match: bool,
    pub columns_match: bool,
    pub segment_count: usize,
}

/// Rows/schema scanned from a cold snapshot, branch, or tag.
#[derive(Debug, Clone, PartialEq)]
pub struct ColdScan {
    pub columns: Vec<(String, ColumnType)>,
    pub rows: Vec<Vec<Value>>,
}

/// Time-travel history entry for one lakehouse manifest snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdHistoryEntry {
    pub snapshot_id: u64,
    pub parent: Option<u64>,
    pub schema_columns: usize,
    pub segment_count: usize,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ColdState {
    pub manifest: Option<ColdManifest>,
    pub error: Option<String>,
}

pub(crate) fn cold_manifest_path(prefix: &str, table: &str) -> String {
    format!(
        "{prefix}.hybridcold.{}.manifest",
        hex_encode(table.as_bytes())
    )
}

fn cold_root(prefix: &str, table: &str) -> String {
    format!("{prefix}.hybridcold.{}/", hex_encode(table.as_bytes()))
}

fn env_cold_root(prefix: &str, table: &str) -> String {
    cold_root(prefix, table)
}

fn validate_key(key: &str) -> Result<(), StoreError> {
    if key.is_empty() || key.starts_with('/') || key.contains('\\') || key.contains("//") {
        return Err(StoreError::InvalidInput(format!(
            "invalid object key {key:?}"
        )));
    }
    for part in key.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(StoreError::InvalidInput(format!(
                "invalid object key {key:?}"
            )));
        }
    }
    Ok(())
}

fn clamp_range(len: u64, offset: u64, want: u64) -> std::ops::Range<usize> {
    if offset >= len {
        return 0..0;
    }
    let start = offset as usize;
    let end = offset.saturating_add(want).min(len) as usize;
    start..end
}

fn encode_envelope(version: u64, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + data.len());
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(data);
    out
}

fn decode_envelope(bytes: &[u8]) -> Result<(u64, &[u8]), StoreError> {
    if bytes.len() < 8 {
        return Err(StoreError::InvalidInput(
            "malformed object: shorter than 8-byte version header".into(),
        ));
    }
    let version = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    if version == 0 {
        return Err(StoreError::InvalidInput(
            "malformed object: version 0 is invalid".into(),
        ));
    }
    Ok((version, &bytes[8..]))
}

/// Object store adapter over a borrowed `Environment` rooted at the table's cold namespace.
struct EnvColdStore<'a, E: Environment> {
    env: &'a mut E,
    root: String,
    temp_seq: u64,
}

impl<'a, E: Environment> EnvColdStore<'a, E> {
    fn new(env: &'a mut E, root: String) -> Self {
        Self {
            env,
            root,
            temp_seq: 0,
        }
    }

    fn physical(&self, key: &str) -> String {
        format!("{}{}", self.root, key)
    }

    fn exists(&self, key: &str) -> bool {
        self.env.file_exists(&self.physical(key))
    }

    fn read_raw(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        let path = self.physical(key);
        if !self.env.file_exists(&path) {
            return Err(StoreError::NotFound);
        }
        let file = self.env.open_file(&path)?;
        let len = file.len()? as usize;
        let mut buf = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut buf)?;
        }
        Ok(buf)
    }

    fn write_raw(&mut self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        validate_key(key)?;
        let target = self.physical(key);
        self.temp_seq += 1;
        let temp_logical = format!(
            ".tmp/{:08x}-{}-{}",
            crc32c(key.as_bytes()),
            self.temp_seq,
            key.len()
        );
        let temp = self.physical(&temp_logical);
        let result = (|| -> Result<(), StoreError> {
            let mut file = self.env.open_file(&temp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes)?;
            file.sync_all()?;
            self.env.rename_file(&temp, &target)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.env.remove_file(&temp);
        }
        result
    }

    fn envelope_meta(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        validate_key(key)?;
        let path = self.physical(key);
        if !self.env.file_exists(&path) {
            return Err(StoreError::NotFound);
        }
        let file = self.env.open_file(&path)?;
        let len = file.len()?;
        if len < 8 {
            return Err(StoreError::InvalidInput(
                "malformed object: shorter than 8-byte version header".into(),
            ));
        }
        let mut header = [0u8; 8];
        file.read_exact_at(0, &mut header)?;
        let version = u64::from_le_bytes(header);
        if version == 0 {
            return Err(StoreError::InvalidInput(
                "malformed object: version 0 is invalid".into(),
            ));
        }
        Ok(ObjectMeta {
            key: key.to_string(),
            version,
            size: len - 8,
        })
    }
}

impl<E: Environment> ObjectStore for EnvColdStore<'_, E> {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let version = match self.envelope_meta(key) {
            Ok(meta) => meta.version + 1,
            Err(StoreError::NotFound) => 1,
            Err(err) => return Err(err),
        };
        self.write_raw(key, &encode_envelope(version, data))?;
        Ok(version)
    }

    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        validate_key(key)?;
        if self.exists(key) {
            return Ok(None);
        }
        self.write_raw(key, &encode_envelope(1, data))?;
        Ok(Some(1))
    }

    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let actual = match self.envelope_meta(key) {
            Ok(meta) => Some(meta.version),
            Err(StoreError::NotFound) => None,
            Err(err) => return Err(err),
        };
        if actual != expected {
            return Err(StoreError::Conflict { expected, actual });
        }
        let version = actual.map_or(1, |v| v + 1);
        self.write_raw(key, &encode_envelope(version, data))?;
        Ok(version)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        let raw = self.read_raw(key)?;
        let (_, payload) = decode_envelope(&raw)?;
        Ok(payload.to_vec())
    }

    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        let meta = self.envelope_meta(key)?;
        let range = clamp_range(meta.size, offset, len);
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let path = self.physical(key);
        let file = self.env.open_file(&path)?;
        let mut out = vec![0u8; range.len()];
        file.read_exact_at(8 + range.start as u64, &mut out)?;
        Ok(out)
    }

    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.envelope_meta(key)
    }

    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        let root = self.root.clone();
        let mut keys: Vec<String> = self
            .env
            .list_files()
            .into_iter()
            .filter_map(|path| path.strip_prefix(&root).map(|s| s.to_string()))
            .filter(|key| !key.starts_with(".tmp/") && key.starts_with(prefix))
            .collect();
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            out.push(self.envelope_meta(&key)?);
        }
        Ok(out)
    }

    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        let path = self.physical(key);
        if !self.env.file_exists(&path) {
            return Err(StoreError::NotFound);
        }
        self.env.remove_file(&path)?;
        Ok(())
    }
}

fn cold_error(err: LakehouseError) -> HybridError {
    HybridError::ColdCorrupt(err.to_string())
}

fn wipe_cold_namespace<E: Environment>(env: &mut E, root: &str) {
    let paths: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|path| path.starts_with(root))
        .collect();
    for path in paths {
        let _ = env.remove_file(&path);
    }
}

fn lakehouse_manifest_matches(
    manifest: &axion_lakehouse::Manifest,
    columns: &[(String, ColumnType)],
) -> bool {
    manifest.schema.len() == columns.len()
        && manifest
            .schema
            .iter()
            .zip(columns)
            .all(|(spec, (name, ty))| spec.name == *name && spec.col_type == *ty)
}

fn desired_specs(schema: &axion_schema::TableSchema) -> Vec<ColumnSpec> {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let nullable = if idx == schema.pk_idx { false } else { col.nullable };
            let spec = ColumnSpec::new(col.name.clone(), col.col_type, nullable);
            match &col.default {
                Some(default) => spec.with_default(default.clone()),
                None => spec,
            }
        })
        .collect()
}

fn schema_pairs(schema: &axion_schema::TableSchema) -> Vec<(String, ColumnType)> {
    schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect()
}

fn row_value_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| match (x, y) {
            (Value::Float(x), Value::Float(y)) => {
                let nx = if *x == 0.0 { 0.0 } else { *x };
                let ny = if *y == 0.0 { 0.0 } else { *y };
                nx.to_bits() == ny.to_bits() || nx == ny
            }
            _ => x == y,
        })
}

impl<E: Environment> HybridTable<E> {
    /// Reloads the cold sidecar manifest; decode failures become corrupt-cold state.
    pub fn reload_cold_manifest(&mut self) -> HybridResult<()> {
        let path = cold_manifest_path(&self.prefix, &self.table);
        let bytes = self.with_env(move |env| -> HybridResult<Option<Vec<u8>>> {
            if !env.file_exists(&path) {
                return Ok(None);
            }
            let file = env.open_file(&path).map_err(|e| {
                HybridError::ManifestCorrupt(format!("cold manifest read failed: {e}"))
            })?;
            let len = file.len().map_err(|e| {
                HybridError::ManifestCorrupt(format!("cold manifest len failed: {e}"))
            })?;
            let len_usize = usize::try_from(len).map_err(|_| {
                HybridError::ManifestCorrupt("cold manifest too large".into())
            })?;
            let mut buf = vec![0u8; len_usize];
            file.read_exact_at(0, &mut buf).map_err(|e| {
                HybridError::ManifestCorrupt(format!("cold manifest read failed: {e}"))
            })?;
            Ok(Some(buf))
        })?;
        match bytes {
            None => {
                self.cold.manifest = None;
                self.cold.error = None;
            }
            Some(bytes) => match ColdManifest::decode(&bytes).and_then(|manifest| {
                if manifest.table != self.table {
                    return Err(HybridError::ManifestCorrupt(
                        "cold manifest table name mismatch".into(),
                    ));
                }
                Ok(manifest)
            }) {
                Ok(manifest) => {
                    self.cold.manifest = Some(manifest);
                    self.cold.error = None;
                }
                Err(err) => {
                    self.cold.manifest = None;
                    self.cold.error = Some(err.to_string());
                }
            },
        }
        Ok(())
    }

    pub fn cold_manifest(&self) -> Option<&ColdManifest> {
        self.cold.manifest.as_ref()
    }

    pub fn cold_manifest_error(&self) -> Option<&str> {
        self.cold.error.as_deref()
    }

    fn verify_cold_snapshot_objects(
        &mut self,
        snapshot_id: u64,
        columns: &[(String, ColumnType)],
        pk_name: &str,
    ) -> HybridResult<Result<(), ColdStaleReason>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let columns = columns.to_vec();
        let pk_name = pk_name.to_string();
        self.with_env(move |env| -> HybridResult<Result<(), ColdStaleReason>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = match lh.manifest_at(COLD_TABLE, snapshot_id) {
                Ok(manifest) => manifest,
                Err(LakehouseError::NotFound(_))
                | Err(LakehouseError::Store(StoreError::NotFound)) => {
                    return Ok(Err(ColdStaleReason::SnapshotMissing(snapshot_id)));
                }
                Err(err) => {
                    return Ok(Err(ColdStaleReason::Corrupt(format!(
                        "lakehouse manifest: {err}"
                    ))));
                }
            };
            if manifest.primary_key != pk_name {
                return Ok(Err(ColdStaleReason::Corrupt(
                    "lakehouse primary key mismatch".into(),
                )));
            }
            if !lakehouse_manifest_matches(&manifest, &columns) {
                return Ok(Err(ColdStaleReason::SchemaChanged));
            }
            for seg in &manifest.segments {
                match lh.store_mut().head(&seg.key) {
                    Ok(_) => {}
                    Err(StoreError::NotFound) => {
                        return Ok(Err(ColdStaleReason::Corrupt(format!(
                            "missing cold segment {}",
                            seg.key
                        ))));
                    }
                    Err(err) => {
                        return Ok(Err(ColdStaleReason::Corrupt(format!(
                            "cold segment head: {err}"
                        ))));
                    }
                }
            }
            Ok(Ok(()))
        })
    }

    /// Checks the cold sidecar against the current hot schema, history sequence, row count, and
    /// lakehouse snapshot/segment objects.
    pub fn cold_status(&mut self) -> HybridResult<ColdStatus> {
        if self.cold.manifest.is_none() {
            if let Some(err) = &self.cold.error {
                return Ok(ColdStatus::Stale(ColdStaleReason::ManifestCorrupt(
                    err.clone(),
                )));
            }
            return Ok(ColdStatus::Missing);
        }
        let manifest = self.cold.manifest.clone().unwrap();
        let schema = match self.engine.get_table(&self.table) {
            Ok(schema) => schema,
            Err(axion_schema::SchemaError::TableNotFound(_)) => {
                return Ok(ColdStatus::Stale(ColdStaleReason::TableMissing));
            }
            Err(err) => return Err(err.into()),
        };
        if manifest.table_id != schema.id {
            return Ok(ColdStatus::Stale(ColdStaleReason::TableIdChanged {
                manifest: manifest.table_id,
                current: schema.id,
            }));
        }
        if manifest.schema_crc != schema_crc(&schema)
            || manifest.columns != schema_pairs(&schema)
        {
            return Ok(ColdStatus::Stale(ColdStaleReason::SchemaChanged));
        }
        let current_seq = self.engine.current_history_seq()?;
        if manifest.history_seq != current_seq {
            return Ok(ColdStatus::Stale(ColdStaleReason::HistorySeq {
                manifest: manifest.history_seq,
                current: current_seq,
            }));
        }
        let current_rows = self.engine.table_row_count(&self.table)?;
        if manifest.row_count != current_rows {
            return Ok(ColdStatus::Stale(ColdStaleReason::RowCount {
                manifest: manifest.row_count,
                current: current_rows,
            }));
        }
        let pk_name = schema.columns[schema.pk_idx].name.clone();
        match self.verify_cold_snapshot_objects(
            manifest.snapshot_id,
            &manifest.columns,
            &pk_name,
        )? {
            Ok(()) => Ok(ColdStatus::Fresh {
                snapshot_id: manifest.snapshot_id,
                history_seq: manifest.history_seq,
                row_count: manifest.row_count,
            }),
            Err(reason) => Ok(ColdStatus::Stale(reason)),
        }
    }

    pub(crate) fn cold_fresh_snapshot(&mut self) -> HybridResult<Option<(u64, u64)>> {
        match self.cold_status()? {
            ColdStatus::Fresh {
                snapshot_id,
                history_seq,
                ..
            } => Ok(Some((snapshot_id, history_seq))),
            _ => Ok(None),
        }
    }

    pub(crate) fn require_cold_fresh(&mut self) -> HybridResult<(u64, u64)> {
        match self.cold_status()? {
            ColdStatus::Fresh {
                snapshot_id,
                history_seq,
                ..
            } => Ok((snapshot_id, history_seq)),
            ColdStatus::Missing => Err(HybridError::ColdMissing),
            ColdStatus::Stale(ColdStaleReason::ManifestCorrupt(msg))
            | ColdStatus::Stale(ColdStaleReason::Corrupt(msg)) => {
                Err(HybridError::ColdCorrupt(msg))
            }
            ColdStatus::Stale(reason) => Err(HybridError::ColdStale(format!("{reason:?}"))),
        }
    }

    /// Exports/refreshes the current committed hot rows into the versioned lakehouse cold
    /// tier. Append-only schema growth uses `add_column`; incompatible schema changes, missing
    /// cold objects, or corruption trigger a deterministic rebuild. Unchanged rows are not
    /// rewritten; new/changed rows are appended/upserted and missing keys tombstoned, creating
    /// a new immutable lakehouse manifest snapshot (branch/tag/time-travel history preserved
    /// when not rebuilding).
    pub fn refresh_cold(&mut self) -> HybridResult<ColdManifest> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        let schema = self.engine.get_table(&self.table)?;
        let rows = self.engine.scan_table(&self.table)?;
        let history_seq = self.engine.current_history_seq()?;
        validate_rows_materializable(&schema, &rows)?;
        let pk_idx = schema.pk_idx;
        let pk_name = schema.columns[pk_idx].name.clone();
        let specs = desired_specs(&schema);
        let columns = schema_pairs(&schema);
        let force_rebuild = self
            .cold
            .manifest
            .as_ref()
            .is_some_and(|m| m.table_id != schema.id);
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let refresh_schema = schema.clone();
        let refresh_rows = rows.clone();
        let specs_for_env = specs.clone();
        let columns_for_env = columns.clone();
        let pk_name_for_env = pk_name.clone();

        let (snapshot_id, built_at_ticks) = self.with_env(
            move |env| -> HybridResult<(u64, u64)> {
                let root = env_cold_root(&prefix, &table);
                let mut need_reset = false;
                let mut existed;
                {
                    let store = EnvColdStore::new(env, root.clone());
                    let mut lh = Lakehouse::new(store);
                    let branches = lh
                        .list_branches(COLD_TABLE)
                        .map_err(cold_error)?;
                    existed = !branches.is_empty() && !force_rebuild;
                    if force_rebuild {
                        need_reset = true;
                    } else if existed {
                        match lh.resolve_manifest(COLD_TABLE, &TableRef::main()) {
                            Ok(manifest) => {
                                if manifest.primary_key != pk_name_for_env {
                                    need_reset = true;
                                } else if lakehouse_manifest_matches(&manifest, &columns_for_env)
                                {
                                    // exact match
                                } else {
                                    let old_len = manifest.schema.len();
                                    let prefix_matches = old_len <= columns_for_env.len()
                                        && manifest.schema.iter().zip(&columns_for_env).all(
                                            |(spec, (name, ty))| {
                                                spec.name == *name && spec.col_type == *ty
                                            },
                                        );
                                    if !prefix_matches {
                                        need_reset = true;
                                    } else {
                                        for (idx, spec) in specs_for_env
                                            .iter()
                                            .enumerate()
                                            .skip(old_len)
                                        {
                                            if !spec.nullable && spec.default.is_none() {
                                                need_reset = true;
                                                break;
                                            }
                                            if let Err(err) = lh.add_column(
                                                COLD_TABLE,
                                                "main",
                                                ColumnSpec {
                                                    name: spec.name.clone(),
                                                    col_type: spec.col_type,
                                                    // Historical segments read default/NULL.
                                                    nullable: true,
                                                    default: spec.default.clone(),
                                                },
                                            ) {
                                                if idx == old_len {
                                                    need_reset = true;
                                                    break;
                                                }
                                                let _ = err;
                                                need_reset = true;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            Err(_) => need_reset = true,
                        }
                    }
                }
                if existed && need_reset {
                    wipe_cold_namespace(env, &root);
                    existed = false;
                }
                let reconcile = {
                    let store = EnvColdStore::new(env, root.clone());
                    let mut lh = Lakehouse::new(store);
                    (|| -> Result<u64, LakehouseError> {
                        if !existed {
                            lh.create_table(COLD_TABLE, specs_for_env.clone(), &pk_name_for_env)?;
                            return if refresh_rows.is_empty() {
                                Ok(lh.resolve_manifest(COLD_TABLE, &TableRef::main())?.id)
                            } else {
                                lh.append_rows(COLD_TABLE, "main", refresh_rows.clone())
                            };
                        }
                        // Reconcile current rows against the existing cold main head.
                        let current = lh.scan_rows(COLD_TABLE, &TableRef::main())?;
                        let mut cold_map: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
                        for row in current.rows {
                            if row.len() != refresh_schema.columns.len() {
                                return Err(LakehouseError::Corrupt(
                                    "cold row width does not match schema".into(),
                                ));
                            }
                            if row[pk_idx].is_null() {
                                return Err(LakehouseError::Corrupt(
                                    "cold row has null primary key".into(),
                                ));
                            }
                            cold_map.insert(codec::encode_key_value(&row[pk_idx]), row);
                        }
                        let mut hot_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
                        let mut changed_new = Vec::new();
                        let mut changed_existing = Vec::new();
                        for row in &refresh_rows {
                            let key = codec::encode_key_value(&row[pk_idx]);
                            hot_keys.insert(key.clone());
                            match cold_map.get(&key) {
                                Some(old) if row_value_equal(old, row) => {}
                                Some(_) => changed_existing.push(row.clone()),
                                None => changed_new.push(row.clone()),
                            }
                        }
                        let mut deleted_keys = Vec::new();
                        for (key, row) in &cold_map {
                            if !hot_keys.contains(key) {
                                deleted_keys.push(row[pk_idx].clone());
                            }
                        }
                        let has_updates = !changed_existing.is_empty();
                        let mut snapshot_id =
                            lh.resolve_manifest(COLD_TABLE, &TableRef::main())?.id;
                        if !deleted_keys.is_empty() {
                            snapshot_id =
                                lh.delete_keys(COLD_TABLE, "main", deleted_keys)?;
                        }
                        if has_updates {
                            changed_new.extend(changed_existing);
                        }
                        if !changed_new.is_empty() {
                            snapshot_id = if !has_updates {
                                lh.append_rows(COLD_TABLE, "main", changed_new)?
                            } else {
                                lh.upsert_rows(COLD_TABLE, "main", changed_new)?
                            };
                        }
                        Ok(snapshot_id)
                    })()
                };
                let snapshot_id = match reconcile {
                    Ok(id) => id,
                    Err(_) => {
                        // Corrupt/missing cold objects or unrecoverable reconcile failure:
                        // deterministic full rebuild from authoritative rows.
                        wipe_cold_namespace(env, &root);
                        let store = EnvColdStore::new(env, root);
                        let mut lh = Lakehouse::new(store);
                        lh.create_table(COLD_TABLE, specs_for_env, &pk_name_for_env)
                            .map_err(cold_error)?;
                        if refresh_rows.is_empty() {
                            lh.resolve_manifest(COLD_TABLE, &TableRef::main())
                                .map_err(cold_error)?
                                .id
                        } else {
                            lh.append_rows(COLD_TABLE, "main", refresh_rows.clone())
                                .map_err(cold_error)?
                        }
                    }
                };
                let ticks = env.now().as_ticks();
                Ok((snapshot_id, ticks))
            },
        )?;

        let row_count = rows.len() as u64;
        let state = rows_hash_state(&rows);
        let row_fingerprint = finish_row_fingerprint(state, row_count);
        let manifest = ColdManifest {
            format_version: COLD_MANIFEST_VERSION,
            table: self.table.clone(),
            table_id: schema.id,
            schema_crc: schema_crc(&schema),
            history_seq,
            row_count,
            row_fingerprint,
            built_at_ticks,
            snapshot_id,
            columns,
        };
        let encoded = manifest.encode();
        let path = cold_manifest_path(&self.prefix, &self.table);
        self.with_env(move |env| -> HybridResult<()> {
            crate::atomic_write_file(env, &path, &encoded)?;
            Ok(())
        })?;
        self.cold.manifest = Some(manifest.clone());
        self.cold.error = None;
        Ok(manifest)
    }

    /// Forces a rebuild of the cold lakehouse table from current hot rows (resets cold
    /// branch/tag lineage; the new snapshot is a single insert segment).
    pub fn rebuild_cold(&mut self) -> HybridResult<ColdManifest> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        let root = cold_root(&self.prefix, &self.table);
        self.with_env(move |env| -> HybridResult<()> {
            wipe_cold_namespace(env, &root);
            Ok(())
        })?;
        self.cold.manifest = None;
        self.cold.error = None;
        self.refresh_cold()
    }

    /// Compacts the cold table by rebuilding it from the hot rows (same reset semantics as
    /// `rebuild_cold`).
    pub fn compact_cold(&mut self) -> HybridResult<ColdManifest> {
        self.rebuild_cold()
    }

    fn load_cold_combined_filtered(
        &mut self,
        snapshot_id: u64,
        schema: &axion_schema::TableSchema,
        load_cols: &[usize],
        filter: Option<&FilterExpr>,
    ) -> HybridResult<ColumnBatch> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let schema = schema.clone();
        let load_cols = load_cols.to_vec();
        let filter = filter.cloned();
        self.with_env(move |env| -> HybridResult<ColumnBatch> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = lh
                .manifest_at(COLD_TABLE, snapshot_id)
                .map_err(cold_error)?;
            let expected_columns = schema_pairs(&schema);
            if !lakehouse_manifest_matches(&manifest, &expected_columns)
                || manifest.primary_key != schema.columns[schema.pk_idx].name
            {
                return Err(HybridError::ColdCorrupt(
                    "cold snapshot schema does not match hot schema".into(),
                ));
            }
            let scanned = lh
                .scan_rows(COLD_TABLE, &TableRef::snapshot(snapshot_id))
                .map_err(cold_error)?;
            let all_cols: Vec<usize> = (0..schema.columns.len()).collect();
            let full = pivot_rows_to_batch(&schema, &scanned.rows, &all_cols);
            let selection = match &filter {
                Some(expr) => filter_batch_expr(&full, expr),
                None => (0..full.num_rows).collect(),
            };
            let filtered = if selection.len() == full.num_rows {
                full
            } else {
                take_batch(&full, &selection).map_err(|e| {
                    HybridError::ColdCorrupt(format!("cold filter take failed: {e}"))
                })?
            };
            Ok(crate::select_batch_columns(&filtered, &load_cols))
        })
    }

    pub(crate) fn cold_eval(
        &mut self,
        schema: &axion_schema::TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Vec<Vec<Value>>> {
        let (snapshot_id, _) = self.require_cold_fresh()?;
        let mut needed = BTreeSet::new();
        if meta.aggregation {
            for &c in &query.group_by {
                needed.insert(c);
            }
            for &agg in &query.aggregates {
                if let Some(c) = crate::agg_column(agg) {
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
        let map = crate::source_to_loaded(schema.columns.len(), &load_cols);
        let batch = self.load_cold_combined_filtered(
            snapshot_id,
            schema,
            &load_cols,
            query.filter.as_ref(),
        )?;
        self.eval_loaded_batch(meta, query, &batch, &map)
    }

    pub(crate) fn cold_scan_batch(
        &mut self,
        schema: &axion_schema::TableSchema,
        proj_idx: &[usize],
        filter_cols: &[usize],
        filter: Option<&FilterExpr>,
    ) -> HybridResult<ColumnBatch> {
        let (snapshot_id, _) = self.require_cold_fresh()?;
        let mut needed = BTreeSet::new();
        needed.extend(proj_idx.iter().copied());
        needed.extend(filter_cols.iter().copied());
        let load_cols: Vec<usize> = needed.into_iter().collect();
        let map = crate::source_to_loaded(schema.columns.len(), &load_cols);
        let batch =
            self.load_cold_combined_filtered(snapshot_id, schema, &load_cols, filter)?;
        let proj_loaded: Vec<usize> = proj_idx.iter().map(|&c| map[c]).collect();
        Ok(crate::select_batch_columns(&batch, &proj_loaded))
    }

    /// Scans rows from a cold snapshot/branch/tag independent of current hot freshness.
    pub fn cold_scan_rows_at(&mut self, r: &ColdSnapshotRef) -> HybridResult<ColdScan> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let target = r.clone();
        self.with_env(move |env| -> HybridResult<ColdScan> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let scan = lh.scan_rows(COLD_TABLE, &target).map_err(cold_error)?;
            Ok(ColdScan {
                columns: scan
                    .schema
                    .into_iter()
                    .map(|c| (c.name, c.col_type))
                    .collect(),
                rows: scan.rows,
            })
        })
    }

    /// Scans a filtered/projected column batch at a cold snapshot/branch/tag.
    pub fn cold_scan_batch_at(
        &mut self,
        r: &ColdSnapshotRef,
        filter: Option<&FilterExpr>,
        projection: Option<&[&str]>,
    ) -> HybridResult<ColumnBatch> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let target = r.clone();
        let filter = filter.cloned();
        let projection: Option<Vec<String>> =
            projection.map(|p| p.iter().map(|s| s.to_string()).collect());
        self.with_env(move |env| -> HybridResult<ColumnBatch> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let scan = lh.scan_rows(COLD_TABLE, &target).map_err(cold_error)?;
            let pairs: Vec<(String, ColumnType)> = scan
                .schema
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            if let Some(expr) = &filter {
                let mut cols = BTreeSet::new();
                crate::query::filter_columns(expr, &mut cols)?;
                for col in cols {
                    if col >= pairs.len() {
                        return Err(HybridError::InvalidQuery(format!(
                            "cold filter column {col} out of bounds for {} columns",
                            pairs.len()
                        )));
                    }
                }
            }
            let batch = axion_lakehouse::batch_from_rows(&pairs, &scan.rows).map_err(cold_error)?;
            let selection = filter
                .as_ref()
                .map(|expr| filter_batch_expr(&batch, expr));
            let filtered = match selection {
                Some(sel) => take_batch(&batch, &sel).map_err(|e| {
                    HybridError::ColdCorrupt(format!("cold filter take failed: {e}"))
                })?,
                None => batch,
            };
            match projection {
                None => Ok(filtered),
                Some(names) => {
                    if names.is_empty() {
                        return Err(HybridError::InvalidQuery(
                            "projection must contain at least one column".into(),
                        ));
                    }
                    let mut idxs = Vec::with_capacity(names.len());
                    for name in &names {
                        let idx = filtered
                            .schema
                            .iter()
                            .position(|(n, _)| n == name)
                            .ok_or_else(|| {
                                HybridError::Schema(
                                    axion_schema::SchemaError::ColumnNotFound(name.clone()),
                                )
                            })?;
                        idxs.push(idx);
                    }
                    Ok(crate::select_batch_columns(&filtered, &idxs))
                }
            }
        })
    }

    pub fn cold_create_tag(&mut self, tag: &str) -> HybridResult<()> {
        let snapshot_id = self
            .cold
            .manifest
            .as_ref()
            .map(|m| m.snapshot_id)
            .ok_or(HybridError::ColdMissing)?;
        self.cold_create_tag_snapshot(tag, &ColdSnapshotRef::snapshot(snapshot_id))
    }

    pub fn cold_create_tag_snapshot(
        &mut self,
        tag: &str,
        from: &ColdSnapshotRef,
    ) -> HybridResult<()> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let tag = tag.to_string();
        let from = from.clone();
        self.with_env(move |env| -> HybridResult<()> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.create_tag(COLD_TABLE, &tag, &from).map_err(cold_error)
        })
    }

    pub fn cold_create_branch(
        &mut self,
        branch: &str,
        from: &ColdSnapshotRef,
    ) -> HybridResult<()> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let branch = branch.to_string();
        let from = from.clone();
        self.with_env(move |env| -> HybridResult<()> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.create_branch(COLD_TABLE, &branch, &from)
                .map_err(cold_error)
        })
    }

    pub fn cold_list_branches(&mut self) -> HybridResult<Vec<(String, u64)>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        self.with_env(move |env| -> HybridResult<Vec<(String, u64)>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.list_branches(COLD_TABLE).map_err(cold_error)
        })
    }

    pub fn cold_list_tags(&mut self) -> HybridResult<Vec<(String, u64)>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        self.with_env(move |env| -> HybridResult<Vec<(String, u64)>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.list_tags(COLD_TABLE).map_err(cold_error)
        })
    }

    pub fn cold_history(&mut self, from: &ColdSnapshotRef) -> HybridResult<Vec<ColdHistoryEntry>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let from = from.clone();
        self.with_env(move |env| -> HybridResult<Vec<ColdHistoryEntry>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let history = lh.history(COLD_TABLE, &from).map_err(cold_error)?;
            Ok(history
                .into_iter()
                .map(|m| ColdHistoryEntry {
                    snapshot_id: m.id,
                    parent: m.parent,
                    schema_columns: m.schema.len(),
                    segment_count: m.segments.len(),
                })
                .collect())
        })
    }

    /// Full cold verification: verifies sidecar metadata, lakehouse snapshot/meta, and compares
    /// every cold row + fingerprint against the current authoritative hot row store.
    pub fn verify_cold(&mut self) -> HybridResult<ColdVerification> {
        let manifest = match self.cold.manifest.clone() {
            Some(m) => m,
            None => {
                if let Some(err) = &self.cold.error {
                    return Err(HybridError::ManifestCorrupt(err.clone()));
                }
                return Err(HybridError::ColdMissing);
            }
        };
        let schema = self.engine.get_table(&self.table)?;
        let current_seq = self.engine.current_history_seq()?;
        let rows = self.engine.scan_table(&self.table)?;
        let current_schema_crc = schema_crc(&schema);
        let current_rows_col = schema_pairs(&schema);
        let current_row_fingerprint = finish_row_fingerprint(rows_hash_state(&rows), rows.len() as u64);
        let columns_match = manifest.columns == current_rows_col;
        let scan = self.cold_scan_rows_at(&ColdSnapshotRef::snapshot(manifest.snapshot_id))?;
        let cold_row_fingerprint =
            finish_row_fingerprint(rows_hash_state(&scan.rows), scan.rows.len() as u64);
        let rows_match = scan.rows == rows;
        let snapshot_manifest = self.with_env({
            let prefix = self.prefix.clone();
            let table = self.table.clone();
            let snapshot_id = manifest.snapshot_id;
            move |env| -> HybridResult<axion_lakehouse::Manifest> {
                let root = env_cold_root(&prefix, &table);
                let store = EnvColdStore::new(env, root);
                let mut lh = Lakehouse::new(store);
                lh.manifest_at(COLD_TABLE, snapshot_id).map_err(cold_error)
            }
        })?;
        let segment_count = snapshot_manifest.segments.len();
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
        if manifest.history_seq != current_seq {
            reasons.push("history sequence mismatch");
        }
        if manifest.row_count != rows.len() as u64 {
            reasons.push("row count mismatch");
        }
        if manifest.row_fingerprint != current_row_fingerprint {
            reasons.push("row fingerprint mismatch");
        }
        if !rows_match {
            reasons.push("cold rows differ from row store");
        }
        Ok(ColdVerification {
            matches: reasons.is_empty(),
            reason: reasons.join("; "),
            snapshot_id: manifest.snapshot_id,
            manifest_history_seq: manifest.history_seq,
            current_history_seq: current_seq,
            manifest_row_count: manifest.row_count,
            current_row_count: rows.len() as u64,
            manifest_row_fingerprint: manifest.row_fingerprint,
            current_row_fingerprint,
            cold_row_fingerprint,
            rows_match,
            columns_match,
            segment_count,
        })
    }

    /// Optional Parquet export of a cold lakehouse snapshot (feature `parquet`).
    #[cfg(feature = "parquet")]
    pub fn export_cold_parquet(
        &mut self,
        r: &ColdSnapshotRef,
    ) -> HybridResult<Vec<u8>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let target = r.clone();
        self.with_env(move |env| -> HybridResult<Vec<u8>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            axion_arrow::export_lakehouse_parquet(
                &mut lh,
                COLD_TABLE,
                &target,
                &axion_arrow::ParquetExportOptions::default(),
            )
            .map_err(|e| HybridError::ColdCorrupt(format!("parquet export failed: {e}")))
        })
    }
}

pub(crate) fn cleanup_cold_temps<E: Environment>(env: &mut E, prefix: &str, table: &str) {
    let root = cold_root(prefix, table);
    let temp_prefix = format!("{root}.tmp/");
    let paths: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|path| path.starts_with(&temp_prefix))
        .collect();
    for path in paths {
        let _ = env.remove_file(&path);
    }
}
