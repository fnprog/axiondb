//! Feature-gated versioned lakehouse cold tier for `HybridTable`.
//!
//! The hot row `TableEngine` remains authoritative. A cold snapshot is a versioned
//! `axion-lakehouse` table stored in the same `Environment` namespace as the hybrid sidecar,
//! guarded by a CRC32C-framed cold manifest recording table id, schema CRC, history sequence,
//! row count, row fingerprint, build ticks, snapshot id, and columns. Cold reads verify the
//! manifest against the current hot table and verify the lakehouse snapshot/manifest/segment
//! objects before scanning; stale/missing/corrupt cold state falls back to rows in `Auto` and
//! can be rebuilt by `refresh_cold`/`rebuild_cold`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_columnar::{try_filter_batch_expr, ColumnArray, ColumnBatch, NullBitmap};
use axion_hal::{crc32c, Environment, StorageFile};
use axion_lakehouse::{
    batch_from_rows, ColumnSpec, Lakehouse, LakehouseError, Manifest, MutationKind, ObjectMeta,
    ObjectStore, RetentionPlan, RetentionPolicy, RetentionReport, SegmentReader, SegmentRef,
    SegmentStats, SegmentStatsSummary, StoreError, TableRef,
};
use axion_schema::{cmp_value, codec, ColumnType, Value};

use crate::error::{HybridError, HybridResult};
use crate::manifest::{
    finish_row_fingerprint, hex_encode, rows_hash_state, schema_crc, validate_rows_materializable,
    ColumnZoneMap,
};
use crate::query::{AggFunc, AnalyticalQuery, FilterExpr};
use crate::{HybridTable, QueryMeta};

pub use axion_lakehouse::TableRef as ColdSnapshotRef;

const COLD_MANIFEST_MAGIC: u32 = 0x4348_5841; // "AXHC" little-endian
const COLD_MANIFEST_VERSION: u32 = 2;
const COLD_TABLE: &str = "cold";

/// Segment-stats summary persisted in the cold sidecar (v2 manifests) so stats are
/// available without opening lakehouse segment objects.
#[derive(Debug, Clone, PartialEq)]
pub struct ColdSegmentSummary {
    pub key: String,
    pub epoch: u64,
    pub row_count: u64,
    pub kind: MutationKind,
    pub stats: Option<SegmentStatsSummary>,
}

/// Decoded cold-tier sidecar manifest.
#[derive(Debug, Clone, PartialEq)]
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
    /// Segment summaries from the lakehouse head (v2 sidecar; empty for v1).
    pub segments: Vec<ColdSegmentSummary>,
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
            return Err(HybridError::ManifestCorrupt(
                "truncated cold manifest".into(),
            ));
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
        put_u32(&mut buf, self.segments.len() as u32);
        for seg in &self.segments {
            put_str(&mut buf, &seg.key);
            put_u64(&mut buf, seg.epoch);
            put_u64(&mut buf, seg.row_count);
            buf.push(mutation_kind_tag(seg.kind));
            match &seg.stats {
                None => buf.push(0),
                Some(stats) => {
                    buf.push(1);
                    let encoded = stats.encode();
                    put_u32(&mut buf, encoded.len() as u32);
                    buf.extend_from_slice(&encoded);
                }
            }
        }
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
        if format_version != 1 && format_version != COLD_MANIFEST_VERSION {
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
        let mut segments = Vec::new();
        if format_version >= 2 {
            let num_segments = r.u32()? as usize;
            if num_segments > 1_000_000 {
                return Err(corrupt("implausible cold segment count"));
            }
            segments.reserve(num_segments.min(1024));
            for _ in 0..num_segments {
                let key = r.string()?;
                let epoch = r.u64()?;
                let row_count = r.u64()?;
                let kind_tag = r.take(1)?[0];
                let kind = match kind_tag {
                    1 => MutationKind::Insert,
                    2 => MutationKind::Upsert,
                    3 => MutationKind::Delete,
                    _ => return Err(corrupt("invalid cold segment kind")),
                };
                let stats = match r.take(1)?[0] {
                    0 => None,
                    1 => {
                        let len = r.u32()? as usize;
                        let raw = r.take(len)?;
                        Some(SegmentStatsSummary::decode(raw).map_err(|e| {
                            corrupt(&format!("invalid cold segment stats summary: {e}"))
                        })?)
                    }
                    _ => return Err(corrupt("invalid cold segment stats flag")),
                };
                if key.is_empty() {
                    return Err(corrupt("empty cold segment key"));
                }
                segments.push(ColdSegmentSummary {
                    key,
                    epoch,
                    row_count,
                    kind,
                    stats,
                });
            }
        }
        let num_cols = r.u32()? as usize;
        if num_cols == 0 || num_cols > 4096 {
            return Err(corrupt("invalid column count"));
        }
        let mut columns = Vec::with_capacity(num_cols.min(256));
        for _ in 0..num_cols {
            let name = r.string()?;
            let tag = r.take(1)?[0];
            let ty = ColumnType::from_tag(tag).map_err(|_| corrupt("invalid column type tag"))?;
            columns.push((name, ty));
        }
        if r.pos != body_end || table.is_empty() || snapshot_id == 0 {
            return Err(corrupt("trailing bytes or empty metadata"));
        }
        let specs: Vec<ColumnSpec> = columns
            .iter()
            .map(|(name, ty)| ColumnSpec::new(name.clone(), *ty, true))
            .collect();
        for seg in &segments {
            if let Some(stats) = &seg.stats {
                stats
                    .validate_shape(&specs, seg.row_count)
                    .map_err(|e| corrupt(&format!("invalid cold sidecar segment stats: {e}")))?;
            }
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
            segments,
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
    SnapshotHead { manifest: u64, head: u64 },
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

/// Deterministic in-memory cold segment cache bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdCacheConfig {
    pub max_bytes: usize,
    pub max_entries: usize,
}

impl ColdCacheConfig {
    pub fn new(max_bytes: usize, max_entries: usize) -> Self {
        Self {
            max_bytes,
            max_entries,
        }
    }
}

pub const DEFAULT_COLD_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_COLD_CACHE_MAX_ENTRIES: usize = 256;

impl Default for ColdCacheConfig {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_COLD_CACHE_MAX_BYTES,
            max_entries: DEFAULT_COLD_CACHE_MAX_ENTRIES,
        }
    }
}

/// Lifetime cold cache/pruning counters plus current bounded cache usage.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ColdCacheStats {
    pub entries: usize,
    pub bytes: usize,
    pub max_entries: usize,
    pub max_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub segments_decoded: u64,
    pub segments_pruned: u64,
    pub row_groups_scanned: u64,
    pub row_groups_pruned: u64,
    pub columns_decoded: u64,
}

/// Cold-tier maintenance, stale-detection, and cache metrics.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ColdStats {
    pub refreshes: u64,
    pub rebuilds: u64,
    pub compactions: u64,
    pub stale_checks: u64,
    pub stale_detections: u64,
    pub last_snapshot_id: Option<u64>,
    pub last_segment_count: usize,
    pub last_segment_bytes: u64,
    pub last_row_count: u64,
    pub last_built_at_ticks: u64,
    pub retention_plans: u64,
    pub prunes: u64,
    pub pruned_snapshots: u64,
    pub pruned_segments: u64,
    pub reclaimed_bytes: u64,
    pub cache: ColdCacheStats,
}

fn mutation_kind_tag(kind: MutationKind) -> u8 {
    match kind {
        MutationKind::Insert => 1,
        MutationKind::Upsert => 2,
        MutationKind::Delete => 3,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ColdSegmentId {
    snapshot_id: u64,
    segment_key: String,
    epoch: u64,
    row_count: u64,
    kind: u8,
}

impl ColdSegmentId {
    fn new(snapshot_id: u64, seg: &SegmentRef) -> Self {
        Self {
            snapshot_id,
            segment_key: seg.key.clone(),
            epoch: seg.epoch,
            row_count: seg.row_count,
            kind: mutation_kind_tag(seg.kind),
        }
    }
}

#[derive(Debug, Clone)]
struct CachedRowGroup {
    row_count: usize,
    /// Column zone maps, populated from persisted v2 stats or computed after decode.
    zone_maps: BTreeMap<String, ColumnZoneMap>,
    columns: BTreeMap<String, ColumnArray>,
}

#[derive(Debug, Clone)]
struct CachedSegment {
    checksum: u32,
    segment_schema: Vec<(String, ColumnType)>,
    row_groups: Vec<CachedRowGroup>,
    bytes: usize,
    last_used: u64,
}

fn zone_maps_equal(a: &ColumnZoneMap, b: &ColumnZoneMap, ty: ColumnType) -> bool {
    if a.null_count != b.null_count {
        return false;
    }
    if ty == ColumnType::Array {
        return true;
    }
    let bound_eq = |x: &Option<Value>, y: &Option<Value>| match (x, y) {
        (None, None) => true,
        (Some(x), Some(y)) => cmp_value(x, y) == Ordering::Equal,
        _ => false,
    };
    bound_eq(&a.min, &b.min) && bound_eq(&a.max, &b.max)
}

fn column_array_bytes(col: &ColumnArray) -> usize {
    match col {
        ColumnArray::Int64 { values, validity } => values.len() * 8 + validity.as_bytes().len(),
        ColumnArray::Float64 { values, validity } => values.len() * 8 + validity.as_bytes().len(),
        ColumnArray::Timestamp64 { values, validity } => {
            values.len() * 8 + validity.as_bytes().len()
        }
        ColumnArray::Date32 { values, validity } => values.len() * 4 + validity.as_bytes().len(),
        ColumnArray::Bool { values, validity } => values.len() + validity.as_bytes().len(),
        ColumnArray::Utf8 {
            offsets,
            data,
            validity,
        } => offsets.len() * 4 + data.len() + validity.as_bytes().len(),
        ColumnArray::Binary {
            offsets,
            data,
            validity,
        } => offsets.len() * 4 + data.len() + validity.as_bytes().len(),
    }
}

fn concat_column_parts(ty: ColumnType, parts: &[ColumnArray]) -> HybridResult<ColumnArray> {
    if parts.is_empty() {
        return const_empty_column(ty);
    }
    let fault = |msg: &str| HybridError::ColdCorrupt(msg.to_string());
    let mut validity = NullBitmap::new_empty();
    for col in parts {
        if col.col_type() != ty {
            return Err(fault("cold column type mismatch across row groups"));
        }
        for i in 0..col.len() {
            validity.push(col.validity().is_valid(i));
        }
    }
    Ok(match ty {
        ColumnType::Int => {
            let mut values = Vec::new();
            for col in parts {
                if let ColumnArray::Int64 { values: v, .. } = col {
                    values.extend_from_slice(v);
                }
            }
            ColumnArray::Int64 { values, validity }
        }
        ColumnType::Float => {
            let mut values = Vec::new();
            for col in parts {
                if let ColumnArray::Float64 { values: v, .. } = col {
                    values.extend_from_slice(v);
                }
            }
            ColumnArray::Float64 { values, validity }
        }
        ColumnType::Bool => {
            let mut values = Vec::new();
            for col in parts {
                if let ColumnArray::Bool { values: v, .. } = col {
                    values.extend_from_slice(v);
                }
            }
            ColumnArray::Bool { values, validity }
        }
        ColumnType::Text
        | ColumnType::Jsonb
        | ColumnType::Uuid
        | ColumnType::Array
        | ColumnType::Inet
        | ColumnType::Blob => {
            let mut offsets = vec![0u32];
            let mut data = Vec::new();
            for col in parts {
                let (src_offsets, src_data) = match col {
                    ColumnArray::Utf8 { offsets, data, .. }
                    | ColumnArray::Binary { offsets, data, .. } => (offsets, data),
                    _ => return Err(fault("cold string/binary column type mismatch")),
                };
                let base = data.len();
                for pair in src_offsets.windows(2) {
                    let start = base + pair[0] as usize;
                    let end = base + pair[1] as usize;
                    if end < start || end > base + src_data.len() {
                        return Err(fault("cold invalid string/binary offsets"));
                    }
                    offsets.push(u32::try_from(end).map_err(|_| {
                        HybridError::ColdCorrupt("cold column exceeds u32 offsets".into())
                    })?);
                }
                data.extend_from_slice(src_data);
            }
            if ty == ColumnType::Blob {
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            } else {
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
        }
        ColumnType::Date => {
            let mut values = Vec::new();
            for col in parts {
                if let ColumnArray::Date32 { values: v, .. } = col {
                    values.extend_from_slice(v);
                }
            }
            ColumnArray::Date32 { values, validity }
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut values = Vec::new();
            for col in parts {
                if let ColumnArray::Timestamp64 { values: v, .. } = col {
                    values.extend_from_slice(v);
                }
            }
            ColumnArray::Timestamp64 { values, validity }
        }
    })
}

fn const_empty_column(ty: ColumnType) -> HybridResult<ColumnArray> {
    let validity = NullBitmap::new_empty();
    Ok(match ty {
        ColumnType::Int => ColumnArray::Int64 {
            values: Vec::new(),
            validity,
        },
        ColumnType::Float => ColumnArray::Float64 {
            values: Vec::new(),
            validity,
        },
        ColumnType::Bool => ColumnArray::Bool {
            values: Vec::new(),
            validity,
        },
        ColumnType::Text
        | ColumnType::Jsonb
        | ColumnType::Uuid
        | ColumnType::Array
        | ColumnType::Inet => ColumnArray::Utf8 {
            offsets: vec![0],
            data: Vec::new(),
            validity,
        },
        ColumnType::Blob => ColumnArray::Binary {
            offsets: vec![0],
            data: Vec::new(),
            validity,
        },
        ColumnType::Date => ColumnArray::Date32 {
            values: Vec::new(),
            validity,
        },
        ColumnType::Timestamp | ColumnType::TimestampTz => ColumnArray::Timestamp64 {
            values: Vec::new(),
            validity,
        },
    })
}

fn typed_column_value(value: Value, ty: ColumnType) -> HybridResult<Value> {
    match ty {
        ColumnType::TimestampTz => Ok(match value {
            Value::Timestamp(v) => Value::TimestampTz(v),
            other => other,
        }),
        ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            match value {
                Value::Text(s) => Value::Text(s).coerce_for_column(ty).map_err(|e| {
                    HybridError::ColdCorrupt(format!("cold column text does not match {ty:?}: {e}"))
                }),
                other => Ok(other),
            }
        }
        _ => Ok(value),
    }
}

fn zone_map_for_column(col: &ColumnArray, ty: ColumnType) -> HybridResult<ColumnZoneMap> {
    let mut min: Option<Value> = None;
    let mut max: Option<Value> = None;
    let mut null_count = 0u64;
    for row in 0..col.len() {
        if col.is_null(row) {
            null_count += 1;
            continue;
        }
        let value = typed_column_value(col.get_value(row), ty)?;
        if min
            .as_ref()
            .is_none_or(|cur| cmp_value(&value, cur) == Ordering::Less)
        {
            min = Some(value.clone());
        }
        if max
            .as_ref()
            .is_none_or(|cur| cmp_value(&value, cur) == Ordering::Greater)
        {
            max = Some(value);
        }
    }
    Ok(ColumnZoneMap {
        min,
        max,
        null_count,
    })
}

fn default_zone_map(spec: &ColumnSpec, row_count: usize) -> ColumnZoneMap {
    match &spec.default {
        Some(value) if !value.is_null() => ColumnZoneMap {
            min: Some(value.clone()),
            max: Some(value.clone()),
            null_count: 0,
        },
        _ => ColumnZoneMap {
            min: None,
            max: None,
            null_count: row_count as u64,
        },
    }
}

fn repeat_utf8_column(
    bytes: &[u8],
    rows: usize,
    validity: NullBitmap,
) -> HybridResult<ColumnArray> {
    let mut offsets = Vec::with_capacity(rows + 1);
    let mut data = Vec::new();
    offsets.push(0);
    let mut len = 0u32;
    for _ in 0..rows {
        len = len.checked_add(bytes.len() as u32).ok_or_else(|| {
            HybridError::ColdCorrupt("cold default text exceeds u32 offsets".into())
        })?;
        offsets.push(len);
    }
    if !bytes.is_empty() && rows > 0 {
        data.reserve(bytes.len() * rows);
        for _ in 0..rows {
            data.extend_from_slice(bytes);
        }
    }
    Ok(ColumnArray::Utf8 {
        offsets,
        data,
        validity,
    })
}

fn constant_column(spec: &ColumnSpec, rows: usize) -> HybridResult<ColumnArray> {
    let fault = |msg: String| HybridError::ColdCorrupt(msg);
    let value = spec.default.clone().unwrap_or(Value::Null);
    if value.is_null() {
        let validity = NullBitmap::new_all_null(rows);
        return Ok(match spec.col_type {
            ColumnType::Int => ColumnArray::Int64 {
                values: vec![0; rows],
                validity,
            },
            ColumnType::Float => ColumnArray::Float64 {
                values: vec![0.0; rows],
                validity,
            },
            ColumnType::Bool => ColumnArray::Bool {
                values: vec![false; rows],
                validity,
            },
            ColumnType::Text
            | ColumnType::Jsonb
            | ColumnType::Uuid
            | ColumnType::Array
            | ColumnType::Inet => ColumnArray::Utf8 {
                offsets: vec![0; rows + 1],
                data: Vec::new(),
                validity,
            },
            ColumnType::Blob => ColumnArray::Binary {
                offsets: vec![0; rows + 1],
                data: Vec::new(),
                validity,
            },
            ColumnType::Date => ColumnArray::Date32 {
                values: vec![0; rows],
                validity,
            },
            ColumnType::Timestamp | ColumnType::TimestampTz => ColumnArray::Timestamp64 {
                values: vec![0; rows],
                validity,
            },
        });
    }
    let validity = NullBitmap::new_all_valid(rows);
    let mismatch = |value: &Value| {
        fault(format!(
            "cold column {} default {value:?} does not match {:?}",
            spec.name, spec.col_type
        ))
    };
    Ok(match spec.col_type {
        ColumnType::Int => {
            let Value::Int(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Int64 {
                values: vec![v; rows],
                validity,
            }
        }
        ColumnType::Float => {
            let Value::Float(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Float64 {
                values: vec![v; rows],
                validity,
            }
        }
        ColumnType::Bool => {
            let Value::Bool(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Bool {
                values: vec![v; rows],
                validity,
            }
        }
        ColumnType::Text => {
            let Value::Text(text) = value else {
                return Err(mismatch(&value));
            };
            repeat_utf8_column(text.as_bytes(), rows, validity)?
        }
        ColumnType::Jsonb => {
            let Value::Jsonb(json) = value else {
                return Err(mismatch(&value));
            };
            repeat_utf8_column(json.to_json_string().as_bytes(), rows, validity)?
        }
        ColumnType::Uuid => {
            let Value::Uuid(bytes) = value else {
                return Err(mismatch(&value));
            };
            let text = axion_schema::format_uuid(&bytes);
            repeat_utf8_column(text.as_bytes(), rows, validity)?
        }
        ColumnType::Array => {
            let Value::Array(items) = value else {
                return Err(mismatch(&value));
            };
            let text = axion_schema::format_array(&items);
            repeat_utf8_column(text.as_bytes(), rows, validity)?
        }
        ColumnType::Inet => {
            let Value::Inet(addr) = value else {
                return Err(mismatch(&value));
            };
            let text = axion_schema::format_inet(&addr);
            repeat_utf8_column(text.as_bytes(), rows, validity)?
        }
        ColumnType::Blob => {
            let Value::Blob(bytes) = value else {
                return Err(mismatch(&value));
            };
            let mut offsets = Vec::with_capacity(rows + 1);
            let mut data = Vec::new();
            offsets.push(0);
            let mut len = 0u32;
            for _ in 0..rows {
                len = len
                    .checked_add(bytes.len() as u32)
                    .ok_or_else(|| fault("cold default blob exceeds u32 offsets".into()))?;
                offsets.push(len);
            }
            if !bytes.is_empty() && rows > 0 {
                data.reserve(bytes.len() * rows);
                for _ in 0..rows {
                    data.extend_from_slice(&bytes);
                }
            }
            ColumnArray::Binary {
                offsets,
                data,
                validity,
            }
        }
        ColumnType::Date => {
            let Value::Date(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Date32 {
                values: vec![v; rows],
                validity,
            }
        }
        ColumnType::Timestamp => {
            let Value::Timestamp(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Timestamp64 {
                values: vec![v; rows],
                validity,
            }
        }
        ColumnType::TimestampTz => {
            let Value::TimestampTz(v) = value else {
                return Err(mismatch(&value));
            };
            ColumnArray::Timestamp64 {
                values: vec![v; rows],
                validity,
            }
        }
    })
}

#[derive(Debug, Clone)]
pub(crate) struct ColdCache {
    config: ColdCacheConfig,
    entries: BTreeMap<ColdSegmentId, CachedSegment>,
    bytes: usize,
    clock: u64,
    stats: ColdCacheStats,
}

impl Default for ColdCache {
    fn default() -> Self {
        Self {
            config: ColdCacheConfig::default(),
            entries: BTreeMap::new(),
            bytes: 0,
            clock: 0,
            stats: ColdCacheStats::default(),
        }
    }
}

impl ColdCache {
    fn stats(&self) -> ColdCacheStats {
        ColdCacheStats {
            entries: self.entries.len(),
            bytes: self.bytes,
            max_entries: self.config.max_entries,
            max_bytes: self.config.max_bytes,
            ..self.stats.clone()
        }
    }

    fn invalidate(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    fn set_config(&mut self, config: ColdCacheConfig) {
        self.config = config;
        self.trim();
    }

    fn trim(&mut self) {
        while self.entries.len() > self.config.max_entries || self.bytes > self.config.max_bytes {
            let victim = self
                .entries
                .iter()
                .min_by(|(ka, a), (kb, b)| a.last_used.cmp(&b.last_used).then_with(|| ka.cmp(kb)))
                .map(|(key, _)| key.clone());
            let Some(key) = victim else {
                break;
            };
            if let Some(entry) = self.entries.remove(&key) {
                self.bytes = self.bytes.saturating_sub(entry.bytes);
                self.stats.evictions += 1;
            }
        }
    }

    fn check_checksum(
        &mut self,
        id: &ColdSegmentId,
        seg: &SegmentRef,
        checksum: u32,
    ) -> HybridResult<()> {
        if let Some(existing) = self.entries.get(id) {
            if existing.checksum != checksum {
                if let Some(entry) = self.entries.remove(id) {
                    self.bytes = self.bytes.saturating_sub(entry.bytes);
                }
                return Err(HybridError::ColdCorrupt(format!(
                    "cold segment {} checksum changed since it was cached",
                    seg.key
                )));
            }
        }
        Ok(())
    }

    fn ensure_entry(
        &mut self,
        id: &ColdSegmentId,
        seg: &SegmentRef,
        checksum: u32,
        manifest: &Manifest,
        reader: &SegmentReader<'_>,
    ) -> HybridResult<()> {
        if let Some(existing) = self.entries.get_mut(id) {
            self.stats.hits += 1;
            self.clock += 1;
            existing.last_used = self.clock;
            return Ok(());
        }
        self.stats.misses += 1;
        let seg_rows = reader.num_rows();
        if seg_rows as u64 != seg.row_count {
            return Err(HybridError::ColdCorrupt(format!(
                "segment {} row count {seg_rows} does not match manifest {}",
                seg.key, seg.row_count
            )));
        }
        let seg_schema = reader.schema().to_vec();
        for (name, ty) in &seg_schema {
            if let Some(spec) = manifest.schema.iter().find(|s| s.name == *name) {
                if spec.col_type != *ty {
                    return Err(HybridError::ColdCorrupt(format!(
                        "segment {} column {} type {:?} != manifest {:?}",
                        seg.key, name, ty, spec.col_type
                    )));
                }
            }
        }
        let mut row_groups = Vec::new();
        if let Some(stats_groups) = reader.row_group_stats() {
            for (group_idx, group) in stats_groups.iter().enumerate() {
                let expected_rows = reader.row_group_row_count(group_idx).map_err(cold_error)?;
                if group.row_count != expected_rows {
                    return Err(HybridError::ColdCorrupt(format!(
                        "segment {} row group {group_idx} row count {} != {}",
                        seg.key, group.row_count, expected_rows
                    )));
                }
                let mut zone_maps = BTreeMap::new();
                for (col_idx, (name, _)) in seg_schema.iter().enumerate() {
                    let stat = group.columns.get(col_idx).ok_or_else(|| {
                        HybridError::ColdCorrupt(format!(
                            "segment {} row group {group_idx} missing stats for {name}",
                            seg.key
                        ))
                    })?;
                    zone_maps.insert(
                        name.clone(),
                        ColumnZoneMap {
                            min: stat.min.clone(),
                            max: stat.max.clone(),
                            null_count: stat.null_count,
                        },
                    );
                }
                row_groups.push(CachedRowGroup {
                    row_count: group.row_count,
                    zone_maps,
                    columns: BTreeMap::new(),
                });
            }
        } else {
            for group_idx in 0..reader.row_group_count() {
                let row_count = reader.row_group_row_count(group_idx).map_err(cold_error)?;
                row_groups.push(CachedRowGroup {
                    row_count,
                    zone_maps: BTreeMap::new(),
                    columns: BTreeMap::new(),
                });
            }
        }
        let mut bytes = 128usize;
        for (name, _) in &seg_schema {
            bytes = bytes.saturating_add(name.len() + 16);
        }
        bytes = bytes.saturating_add(row_groups.len() * (32 + seg_schema.len() * 48));
        self.clock += 1;
        self.stats.segments_decoded += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        self.entries.insert(
            id.clone(),
            CachedSegment {
                checksum,
                segment_schema: seg_schema,
                row_groups,
                bytes,
                last_used: self.clock,
            },
        );
        Ok(())
    }

    fn ensure_group_columns(
        &mut self,
        id: &ColdSegmentId,
        seg: &SegmentRef,
        manifest: &Manifest,
        reader: &SegmentReader<'_>,
        group_idx: usize,
        needed_names: &[String],
    ) -> HybridResult<()> {
        let (missing_present, missing_absent) = {
            let entry = self.entries.get(id).ok_or_else(|| {
                HybridError::ColdCorrupt("cold segment cache entry missing".to_string())
            })?;
            let group = entry.row_groups.get(group_idx).ok_or_else(|| {
                HybridError::ColdCorrupt(format!(
                    "cold segment {} row group {group_idx} missing",
                    seg.key
                ))
            })?;
            let mut present = Vec::new();
            let mut absent = Vec::new();
            for name in needed_names {
                if group.columns.contains_key(name) {
                    continue;
                }
                if !manifest.schema.iter().any(|s| s.name == *name) {
                    return Err(HybridError::ColdCorrupt(format!(
                        "cold manifest schema missing column {name}"
                    )));
                }
                if entry.segment_schema.iter().any(|(n, _)| n == name) {
                    present.push(name.clone());
                } else {
                    absent.push(name.clone());
                }
            }
            (present, absent)
        };

        let mut decoded: Vec<(String, ColumnArray, ColumnZoneMap, usize)> = Vec::new();
        if !missing_present.is_empty() {
            let projected = reader
                .decode_row_group_projected(group_idx, &missing_present)
                .map_err(cold_error)?;
            let projected_names: BTreeSet<String> = projected
                .schema
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
            for name in &missing_present {
                if !projected_names.contains(name) {
                    return Err(HybridError::ColdCorrupt(format!(
                        "cold segment {} missing column {name}",
                        seg.key
                    )));
                }
            }
            for (idx, (name, ty)) in projected.schema.iter().enumerate() {
                let col = projected.columns[idx].clone();
                if col.col_type() != *ty {
                    return Err(HybridError::ColdCorrupt(format!(
                        "cold segment {} column {name} type mismatch",
                        seg.key
                    )));
                }
                let bytes = column_array_bytes(&col);
                let zone = zone_map_for_column(&col, *ty)?;
                decoded.push((name.clone(), col, zone, bytes));
            }
        }
        for name in &missing_absent {
            let spec = manifest
                .schema
                .iter()
                .find(|s| s.name == *name)
                .ok_or_else(|| {
                    HybridError::ColdCorrupt(format!("cold manifest schema missing column {name}"))
                })?;
            let row_count = self
                .entries
                .get(id)
                .and_then(|e| e.row_groups.get(group_idx))
                .map(|g| g.row_count)
                .unwrap_or(0);
            let col = constant_column(spec, row_count)?;
            let bytes = column_array_bytes(&col);
            let zone = zone_map_for_column(&col, spec.col_type)?;
            decoded.push((name.clone(), col, zone, bytes));
        }
        if !decoded.is_empty() {
            {
                let entry = self.entries.get(id).expect("cold cache entry exists");
                let group = entry.row_groups.get(group_idx).ok_or_else(|| {
                    HybridError::ColdCorrupt(format!(
                        "cold segment {} row group {group_idx} missing",
                        seg.key
                    ))
                })?;
                for (name, _, zone, _) in &decoded {
                    if let Some(persisted) = group.zone_maps.get(name) {
                        let ty = manifest
                            .schema
                            .iter()
                            .find(|s| s.name == *name)
                            .map(|s| s.col_type)
                            .ok_or_else(|| {
                                HybridError::ColdCorrupt(format!(
                                    "cold manifest schema missing column {name}"
                                ))
                            })?;
                        if !zone_maps_equal(persisted, zone, ty) {
                            return Err(HybridError::ColdCorrupt(format!(
                                "cold segment {} row group {group_idx} column {name} persisted stats mismatch",
                                seg.key
                            )));
                        }
                    }
                }
            }
            let entry = self.entries.get_mut(id).expect("cold cache entry exists");
            let old_bytes = entry.bytes;
            let group = entry.row_groups.get_mut(group_idx).ok_or_else(|| {
                HybridError::ColdCorrupt(format!(
                    "cold segment {} row group {group_idx} missing",
                    seg.key
                ))
            })?;
            for (name, col, zone, bytes) in decoded {
                let extra = bytes.saturating_add(name.len() + 32);
                entry.bytes = entry.bytes.saturating_add(extra);
                group.columns.insert(name.clone(), col);
                group.zone_maps.entry(name).or_insert(zone);
                self.stats.columns_decoded += 1;
            }
            let new_bytes = entry.bytes;
            self.bytes = self.bytes.saturating_add(new_bytes - old_bytes);
        }
        Ok(())
    }

    fn cached_group_batch(
        &self,
        id: &ColdSegmentId,
        group_idx: usize,
        columns: &[(String, ColumnType)],
    ) -> HybridResult<ColumnBatch> {
        let entry = self.entries.get(id).ok_or_else(|| {
            HybridError::ColdCorrupt("cold segment cache entry missing".to_string())
        })?;
        let group = entry.row_groups.get(group_idx).ok_or_else(|| {
            HybridError::ColdCorrupt(format!("cold segment row group {group_idx} missing"))
        })?;
        let mut cols = Vec::with_capacity(columns.len());
        for (name, ty) in columns {
            let col = group.columns.get(name).ok_or_else(|| {
                HybridError::ColdCorrupt(format!("cold segment column {name} was not decoded"))
            })?;
            if col.col_type() != *ty {
                return Err(HybridError::ColdCorrupt(format!(
                    "cold segment column {name} type mismatch"
                )));
            }
            cols.push(col.clone());
        }
        Ok(ColumnBatch::new(columns.to_vec(), cols, group.row_count))
    }

    fn take_group_column(
        &self,
        id: &ColdSegmentId,
        group_idx: usize,
        name: &str,
        ty: ColumnType,
        rows: &[usize],
    ) -> HybridResult<ColumnArray> {
        let entry = self.entries.get(id).ok_or_else(|| {
            HybridError::ColdCorrupt("cold segment cache entry missing".to_string())
        })?;
        let group = entry.row_groups.get(group_idx).ok_or_else(|| {
            HybridError::ColdCorrupt(format!("cold segment row group {group_idx} missing"))
        })?;
        let col = group.columns.get(name).ok_or_else(|| {
            HybridError::ColdCorrupt(format!("cold segment column {name} was not decoded"))
        })?;
        if col.col_type() != ty {
            return Err(HybridError::ColdCorrupt(format!(
                "cold segment column {name} type mismatch"
            )));
        }
        col.take(rows)
            .map_err(|e| HybridError::ColdCorrupt(format!("cold column take failed: {e}")))
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ColdState {
    pub manifest: Option<ColdManifest>,
    pub error: Option<String>,
    pub cache: ColdCache,
    pub refreshes: u64,
    pub rebuilds: u64,
    pub compactions: u64,
    pub stale_checks: u64,
    pub stale_detections: u64,
    pub last_snapshot_id: Option<u64>,
    pub last_segment_count: usize,
    pub last_segment_bytes: u64,
    pub last_row_count: u64,
    pub last_built_at_ticks: u64,
    pub retention_plans: u64,
    pub prunes: u64,
    pub pruned_snapshots: u64,
    pub pruned_segments: u64,
    pub reclaimed_bytes: u64,
}

pub(crate) fn cold_manifest_path(prefix: &str, table: &str) -> String {
    format!(
        "{prefix}.hybridcold.{}.manifest",
        hex_encode(table.as_bytes())
    )
}

pub(crate) fn cold_history_map_path(prefix: &str, table: &str) -> String {
    format!(
        "{prefix}.hybridcold.{}.history",
        hex_encode(table.as_bytes())
    )
}

const COLD_HISTORY_MAGIC: &[u8; 4] = b"AXHT";
const COLD_HISTORY_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ColdTimeEntry {
    history_seq: u64,
    snapshot_id: u64,
    schema_crc: u32,
}

fn encode_cold_history(entries: &[ColdTimeEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + entries.len() * 20);
    out.extend_from_slice(COLD_HISTORY_MAGIC);
    out.extend_from_slice(&COLD_HISTORY_VERSION.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries {
        out.extend_from_slice(&entry.history_seq.to_le_bytes());
        out.extend_from_slice(&entry.snapshot_id.to_le_bytes());
        out.extend_from_slice(&entry.schema_crc.to_le_bytes());
    }
    out
}

fn decode_cold_history(bytes: &[u8]) -> HybridResult<Vec<ColdTimeEntry>> {
    if bytes.len() < 12 || &bytes[..4] != COLD_HISTORY_MAGIC {
        return Err(HybridError::ManifestCorrupt(
            "invalid cold history map magic".into(),
        ));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if version != COLD_HISTORY_VERSION {
        return Err(HybridError::ManifestCorrupt(format!(
            "unsupported cold history map version {version}"
        )));
    }
    let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    if bytes.len() != 12 + count.saturating_mul(20) {
        return Err(HybridError::ManifestCorrupt(
            "cold history map length mismatch".into(),
        ));
    }
    let mut out = Vec::with_capacity(count);
    let mut pos = 12;
    for _ in 0..count {
        let history_seq = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
        let snapshot_id = u64::from_le_bytes(bytes[pos + 8..pos + 16].try_into().unwrap());
        let schema_crc = u32::from_le_bytes(bytes[pos + 16..pos + 20].try_into().unwrap());
        out.push(ColdTimeEntry {
            history_seq,
            snapshot_id,
            schema_crc,
        });
        pos += 20;
    }
    Ok(out)
}

fn read_env_file<E: Environment>(env: &mut E, path: &str) -> HybridResult<Option<Vec<u8>>> {
    if !env.file_exists(path) {
        return Ok(None);
    }
    let file = env.open_file(path).map_err(|e| {
        HybridError::ColdCorrupt(format!("cold history map read failed: {e}"))
    })?;
    let len = file.len().map_err(|e| {
        HybridError::ColdCorrupt(format!("cold history map len failed: {e}"))
    })?;
    let len_usize = usize::try_from(len)
        .map_err(|_| HybridError::ColdCorrupt("cold history map too large".into()))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(0, &mut buf).map_err(|e| {
        HybridError::ColdCorrupt(format!("cold history map read failed: {e}"))
    })?;
    Ok(Some(buf))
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

fn validate_cold_segment_stats(seg: &SegmentRef, reader: &SegmentReader<'_>) -> HybridResult<()> {
    if let Some(summary) = &seg.stats {
        let actual = SegmentStats {
            version: reader.version(),
            num_rows: reader.num_rows(),
            schema: reader.schema().to_vec(),
            row_groups: reader.row_group_stats().map(|g| g.to_vec()),
        };
        summary.validate_against(&actual).map_err(cold_error)?;
    }
    Ok(())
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
            let nullable = if idx == schema.pk_idx {
                false
            } else {
                col.nullable
            };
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

fn schema_pairs_for_indices(
    columns: &[(String, ColumnType)],
    indices: &[usize],
) -> Vec<(String, ColumnType)> {
    indices.iter().map(|&idx| columns[idx].clone()).collect()
}

fn key_ranges_overlap(a: &SegmentRef, b: &SegmentRef) -> bool {
    match (&a.min_key, &a.max_key, &b.min_key, &b.max_key) {
        (Some(a_min), Some(a_max), Some(b_min), Some(b_max)) => a_min <= b_max && b_min <= a_max,
        _ => true,
    }
}

fn cold_segment_may_match(
    cache: &ColdCache,
    id: &ColdSegmentId,
    manifest: &Manifest,
    seg: &SegmentRef,
    filter: &FilterExpr,
) -> bool {
    let Some(entry) = cache.entries.get(id) else {
        return true;
    };
    let mut cols = BTreeSet::new();
    if crate::query::filter_columns(filter, &mut cols).is_err() {
        return true;
    }
    let mut zones = vec![
        ColumnZoneMap {
            min: None,
            max: None,
            null_count: 0,
        };
        manifest.schema.len()
    ];
    for col in cols {
        let Some(spec) = manifest.schema.get(col) else {
            return true;
        };
        let present = entry.segment_schema.iter().any(|(n, _)| n == &spec.name);
        let mut zone = ColumnZoneMap {
            min: None,
            max: None,
            null_count: 0,
        };
        for group in &entry.row_groups {
            let group_zone = if let Some(zone) = group.zone_maps.get(&spec.name) {
                zone.clone()
            } else if !present {
                default_zone_map(spec, group.row_count)
            } else {
                return true;
            };
            if let Some(value) = group_zone.min {
                if zone
                    .min
                    .as_ref()
                    .is_none_or(|cur| cmp_value(&value, cur) == Ordering::Less)
                {
                    zone.min = Some(value);
                }
            }
            if let Some(value) = group_zone.max {
                if zone
                    .max
                    .as_ref()
                    .is_none_or(|cur| cmp_value(&value, cur) == Ordering::Greater)
                {
                    zone.max = Some(value);
                }
            }
            zone.null_count = zone.null_count.saturating_add(group_zone.null_count);
        }
        zones[col] = zone;
    }
    crate::expr_may_match(filter, &zones, seg.row_count)
}

fn cold_group_may_match(
    cache: &ColdCache,
    id: &ColdSegmentId,
    manifest: &Manifest,
    group_idx: usize,
    filter: &FilterExpr,
    filter_cols: &[usize],
) -> bool {
    let Some(entry) = cache.entries.get(id) else {
        return true;
    };
    let Some(group) = entry.row_groups.get(group_idx) else {
        return true;
    };
    let mut zones = vec![
        ColumnZoneMap {
            min: None,
            max: None,
            null_count: 0,
        };
        manifest.schema.len()
    ];
    for &col in filter_cols {
        let Some(spec) = manifest.schema.get(col) else {
            return true;
        };
        let zone = if let Some(zone) = group.zone_maps.get(&spec.name) {
            zone.clone()
        } else if !entry.segment_schema.iter().any(|(n, _)| n == &spec.name) {
            default_zone_map(spec, group.row_count)
        } else {
            return true;
        };
        zones[col] = zone;
    }
    crate::expr_may_match(filter, &zones, group.row_count as u64)
}

fn read_cold_segment<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    seg: &SegmentRef,
) -> HybridResult<Vec<u8>> {
    lh.store_mut().get(&seg.key).map_err(|err| {
        HybridError::ColdCorrupt(format!("cold segment {} read failed: {err}", seg.key))
    })
}

fn scan_single_insert_segment<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    cache: &mut ColdCache,
    manifest: &Manifest,
    snapshot_id: u64,
    columns: &[(String, ColumnType)],
    pk_idx: usize,
    load_cols: &[usize],
    load_pairs: &[(String, ColumnType)],
    filter_cols: &[usize],
    filter: Option<&FilterExpr>,
) -> HybridResult<Option<ColumnBatch>> {
    let seg = &manifest.segments[0];
    if seg.row_count == 0 {
        return Ok(Some(batch_from_rows(load_pairs, &[]).map_err(cold_error)?));
    }
    let id = ColdSegmentId::new(snapshot_id, seg);
    let raw = read_cold_segment(lh, seg)?;
    let checksum = crc32c(&raw);
    cache.check_checksum(&id, seg, checksum)?;
    let reader = SegmentReader::open(&raw).map_err(cold_error)?;
    validate_cold_segment_stats(seg, &reader)?;
    cache.ensure_entry(&id, seg, checksum, manifest, &reader)?;

    let mut stage_set = BTreeSet::new();
    stage_set.extend(filter_cols.iter().copied());
    stage_set.insert(pk_idx);
    let stage_cols: Vec<usize> = stage_set.into_iter().collect();
    let stage_map = crate::source_to_loaded(columns.len(), &stage_cols);
    let stage_pairs = schema_pairs_for_indices(columns, &stage_cols);
    let stage_names: Vec<String> = stage_pairs.iter().map(|(n, _)| n.clone()).collect();
    let load_names: Vec<String> = load_pairs.iter().map(|(n, _)| n.clone()).collect();
    let pk_pairs = schema_pairs_for_indices(columns, &[pk_idx]);

    let mut parts: Vec<Vec<ColumnArray>> = vec![Vec::new(); load_pairs.len()];
    let mut total_rows = 0usize;
    let mut prev_pk: Option<Vec<u8>> = None;
    let mut sorted = true;

    for group_idx in 0..reader.row_group_count() {
        let row_count = reader.row_group_row_count(group_idx).map_err(cold_error)?;
        if row_count == 0 {
            continue;
        }
        if let Some(expr) = filter {
            if !cold_group_may_match(cache, &id, manifest, group_idx, expr, filter_cols) {
                cache.stats.row_groups_pruned += 1;
                continue;
            }
        }
        cache.stats.row_groups_scanned += 1;
        cache.ensure_group_columns(&id, seg, manifest, &reader, group_idx, &stage_names)?;
        let pk_batch = cache.cached_group_batch(&id, group_idx, &pk_pairs)?;
        for row in 0..pk_batch.num_rows {
            let pk = pk_batch.get_value(0, row);
            if pk.is_null() {
                return Err(HybridError::ColdCorrupt(format!(
                    "segment {} contains null primary key",
                    seg.key
                )));
            }
            let key = codec::encode_key_value(&pk);
            if let Some(prev_key) = &prev_pk {
                if key < *prev_key {
                    sorted = false;
                    break;
                }
            }
            prev_pk = Some(key);
        }
        if !sorted {
            break;
        }

        let selection: Vec<usize> = if let Some(expr) = filter {
            let stage_batch = cache.cached_group_batch(&id, group_idx, &stage_pairs)?;
            let remapped = crate::query::remap_filter(expr, &stage_map);
            try_filter_batch_expr(&stage_batch, &remapped)?
        } else {
            (0..row_count).collect()
        };
        if selection.is_empty() {
            // Late materialization: no row matched, so projection columns stay undecoded.
            continue;
        }
        cache.ensure_group_columns(&id, seg, manifest, &reader, group_idx, &load_names)?;
        for (part_idx, &load_col) in load_cols.iter().enumerate() {
            let (name, ty) = &columns[load_col];
            let taken = cache.take_group_column(&id, group_idx, name, *ty, &selection)?;
            parts[part_idx].push(taken);
        }
        total_rows += selection.len();
    }

    cache.trim();
    if !sorted {
        return Ok(None);
    }
    if total_rows == 0 {
        return Ok(Some(batch_from_rows(load_pairs, &[]).map_err(cold_error)?));
    }
    let mut out_cols = Vec::with_capacity(load_pairs.len());
    for (idx, (_, ty)) in load_pairs.iter().enumerate() {
        out_cols.push(concat_column_parts(*ty, &parts[idx])?);
    }
    Ok(Some(ColumnBatch::new(
        load_pairs.to_vec(),
        out_cols,
        total_rows,
    )))
}

fn scan_general_merge<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    cache: &mut ColdCache,
    manifest: &Manifest,
    snapshot_id: u64,
    columns: &[(String, ColumnType)],
    pk_idx: usize,
    load_pairs: &[(String, ColumnType)],
    filter_cols: &[usize],
    filter: Option<&FilterExpr>,
) -> HybridResult<ColumnBatch> {
    let mut kept: Vec<(usize, bool)> = Vec::new();
    let mut kept_segments: Vec<&SegmentRef> = Vec::new();
    for (idx, seg) in manifest.segments.iter().enumerate() {
        if seg.row_count == 0 {
            continue;
        }
        let id = ColdSegmentId::new(snapshot_id, seg);
        let overlaps = kept_segments
            .iter()
            .any(|earlier| key_ranges_overlap(earlier, seg));
        let prunable = if seg.kind == MutationKind::Delete {
            !overlaps
        } else if let Some(expr) = filter {
            !overlaps && !cold_segment_may_match(cache, &id, manifest, seg, expr)
        } else {
            false
        };
        if prunable {
            cache.stats.segments_pruned += 1;
            continue;
        }
        kept_segments.push(seg);
        kept.push((idx, overlaps));
    }
    if kept.is_empty() {
        return batch_from_rows(load_pairs, &[]).map_err(cold_error);
    }

    let mut stage_set = BTreeSet::new();
    stage_set.extend(filter_cols.iter().copied());
    stage_set.insert(pk_idx);
    let stage_cols: Vec<usize> = stage_set.into_iter().collect();
    let stage_map = crate::source_to_loaded(columns.len(), &stage_cols);
    let stage_pairs = schema_pairs_for_indices(columns, &stage_cols);
    let stage_names: Vec<String> = stage_pairs.iter().map(|(n, _)| n.clone()).collect();
    let pk_pair = schema_pairs_for_indices(columns, &[pk_idx]);
    let pk_names = vec![columns[pk_idx].0.clone()];
    let load_names: Vec<String> = load_pairs.iter().map(|(n, _)| n.clone()).collect();

    let mut merged: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
    let pk_pos = stage_map[pk_idx];
    for (idx, overlaps) in kept {
        let seg = &manifest.segments[idx];
        let id = ColdSegmentId::new(snapshot_id, seg);
        let raw = read_cold_segment(lh, seg)?;
        let checksum = crc32c(&raw);
        cache.check_checksum(&id, seg, checksum)?;
        let reader = SegmentReader::open(&raw).map_err(cold_error)?;
        validate_cold_segment_stats(seg, &reader)?;
        cache.ensure_entry(&id, seg, checksum, manifest, &reader)?;

        if seg.kind == MutationKind::Delete {
            for group_idx in 0..reader.row_group_count() {
                let row_count = reader.row_group_row_count(group_idx).map_err(cold_error)?;
                if row_count == 0 {
                    continue;
                }
                cache.stats.row_groups_scanned += 1;
                cache.ensure_group_columns(&id, seg, manifest, &reader, group_idx, &pk_names)?;
                let batch = cache.cached_group_batch(&id, group_idx, &pk_pair)?;
                for row in 0..batch.num_rows {
                    let pk = batch.get_value(0, row);
                    if pk.is_null() {
                        return Err(HybridError::ColdCorrupt(format!(
                            "segment {} contains null primary key",
                            seg.key
                        )));
                    }
                    merged.remove(&codec::encode_key_value(&pk));
                }
            }
            cache.trim();
            continue;
        }

        let can_prune_groups = filter.is_some() && !overlaps;
        for group_idx in 0..reader.row_group_count() {
            let row_count = reader.row_group_row_count(group_idx).map_err(cold_error)?;
            if row_count == 0 {
                continue;
            }
            if let Some(expr) = filter {
                if can_prune_groups
                    && !cold_group_may_match(cache, &id, manifest, group_idx, expr, filter_cols)
                {
                    cache.stats.row_groups_pruned += 1;
                    continue;
                }
            }
            cache.stats.row_groups_scanned += 1;
            cache.ensure_group_columns(&id, seg, manifest, &reader, group_idx, &stage_names)?;
            let stage_batch = cache.cached_group_batch(&id, group_idx, &stage_pairs)?;
            let matched: Option<Vec<bool>> = match filter {
                Some(expr) => {
                    let remapped = crate::query::remap_filter(expr, &stage_map);
                    let selection = try_filter_batch_expr(&stage_batch, &remapped)?;
                    let mut matched = vec![false; stage_batch.num_rows];
                    for row in selection {
                        matched[row] = true;
                    }
                    Some(matched)
                }
                None => None,
            };
            let any_match = matched
                .as_ref()
                .is_none_or(|matched| matched.iter().any(|&m| m));
            if !any_match {
                // Non-matching rows still shadow/delete earlier keys, but projection columns
                // are not decoded for this group (late materialization).
                for row in 0..stage_batch.num_rows {
                    let pk = stage_batch.get_value(pk_pos, row);
                    if pk.is_null() {
                        return Err(HybridError::ColdCorrupt(format!(
                            "segment {} contains null primary key",
                            seg.key
                        )));
                    }
                    merged.remove(&codec::encode_key_value(&pk));
                }
                continue;
            }
            cache.ensure_group_columns(&id, seg, manifest, &reader, group_idx, &load_names)?;
            let load_batch = cache.cached_group_batch(&id, group_idx, load_pairs)?;
            for row in 0..stage_batch.num_rows {
                let pk = stage_batch.get_value(pk_pos, row);
                if pk.is_null() {
                    return Err(HybridError::ColdCorrupt(format!(
                        "segment {} contains null primary key",
                        seg.key
                    )));
                }
                let key = codec::encode_key_value(&pk);
                let is_match = matched.as_ref().is_none_or(|matched| matched[row]);
                if is_match {
                    let values: Vec<Value> = (0..load_pairs.len())
                        .map(|col| load_batch.get_value(col, row))
                        .collect();
                    merged.insert(key, values);
                } else {
                    merged.remove(&key);
                }
            }
        }
        cache.trim();
    }
    let rows: Vec<Vec<Value>> = merged.into_values().collect();
    batch_from_rows(load_pairs, &rows).map_err(cold_error)
}

fn scan_cold_snapshot<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    cache: &mut ColdCache,
    manifest: &Manifest,
    snapshot_id: u64,
    columns: &[(String, ColumnType)],
    pk_idx: usize,
    load_cols: &[usize],
    filter: Option<&FilterExpr>,
) -> HybridResult<ColumnBatch> {
    let mut filter_col_set = BTreeSet::new();
    if let Some(expr) = filter {
        crate::query::filter_columns(expr, &mut filter_col_set)?;
        for &col in &filter_col_set {
            if col >= columns.len() {
                return Err(HybridError::InvalidQuery(format!(
                    "cold filter column {col} out of bounds for {} columns",
                    columns.len()
                )));
            }
        }
    }
    let filter_cols: Vec<usize> = filter_col_set.into_iter().collect();
    let load_pairs = schema_pairs_for_indices(columns, load_cols);

    // Single Insert segment: no tombstones/overwrites, preserve lakehouse PK order when sorted.
    if manifest.segments.len() == 1 && manifest.segments[0].kind == MutationKind::Insert {
        if let Some(batch) = scan_single_insert_segment(
            lh,
            cache,
            manifest,
            snapshot_id,
            columns,
            pk_idx,
            load_cols,
            &load_pairs,
            &filter_cols,
            filter,
        )? {
            return Ok(batch);
        }
    }

    // General key-merge path: last mutation wins; prune only non-matching segments whose key
    // range cannot shadow an earlier kept segment.
    scan_general_merge(
        lh,
        cache,
        manifest,
        snapshot_id,
        columns,
        pk_idx,
        &load_pairs,
        &filter_cols,
        filter,
    )
}

enum ColdAggState {
    Count(i64),
    Sum {
        int_sum: i64,
        float_sum: f64,
        is_float: bool,
        count: u64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        sum: f64,
        count: u64,
    },
}

impl ColdAggState {
    fn new(agg: AggFunc) -> Self {
        match agg {
            AggFunc::Count => Self::Count(0),
            AggFunc::CountCol(_) | AggFunc::CountDistinct(_) => Self::Count(0),
            AggFunc::Sum(_) => Self::Sum {
                int_sum: 0,
                float_sum: 0.0,
                is_float: false,
                count: 0,
            },
            AggFunc::Min(_) => Self::Min(None),
            AggFunc::Max(_) => Self::Max(None),
            AggFunc::Avg(_) => Self::Avg { sum: 0.0, count: 0 },
        }
    }

    fn feed_zone(&mut self, zone: &ColumnZoneMap, row_count: usize, is_min: bool) {
        if row_count == 0 || zone.null_count as usize >= row_count {
            return;
        }
        let candidate = if is_min {
            zone.min.as_ref()
        } else {
            zone.max.as_ref()
        };
        let Some(value) = candidate else {
            return;
        };
        match self {
            Self::Min(cur) => {
                if cur
                    .as_ref()
                    .is_none_or(|existing| cmp_value(value, existing) == Ordering::Less)
                {
                    *cur = Some(value.clone());
                }
            }
            Self::Max(cur) => {
                if cur
                    .as_ref()
                    .is_none_or(|existing| cmp_value(value, existing) == Ordering::Greater)
                {
                    *cur = Some(value.clone());
                }
            }
            _ => {}
        }
    }

    fn feed_sum_avg(&mut self, col: &ColumnArray) {
        match (self, col) {
            (
                Self::Sum {
                    int_sum,
                    float_sum: _,
                    is_float: _,
                    count,
                },
                ColumnArray::Int64 { values, validity },
            ) => {
                for (idx, &value) in values.iter().enumerate() {
                    if validity.is_valid(idx) {
                        *int_sum += value;
                        *count += 1;
                    }
                }
            }
            (
                Self::Sum {
                    int_sum: _,
                    float_sum,
                    is_float,
                    count,
                },
                ColumnArray::Float64 { values, validity },
            ) => {
                *is_float = true;
                for (idx, &value) in values.iter().enumerate() {
                    if validity.is_valid(idx) {
                        *float_sum += value;
                        *count += 1;
                    }
                }
            }
            (Self::Avg { sum, count }, ColumnArray::Int64 { values, validity }) => {
                for (idx, &value) in values.iter().enumerate() {
                    if validity.is_valid(idx) {
                        *sum += value as f64;
                        *count += 1;
                    }
                }
            }
            (Self::Avg { sum, count }, ColumnArray::Float64 { values, validity }) => {
                for (idx, &value) in values.iter().enumerate() {
                    if validity.is_valid(idx) {
                        *sum += value;
                        *count += 1;
                    }
                }
            }
            _ => {}
        }
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(c) => Value::Int(c),
            Self::Sum {
                int_sum,
                float_sum,
                is_float,
                count,
            } => {
                if count == 0 {
                    Value::Null
                } else if is_float {
                    Value::Float(float_sum + int_sum as f64)
                } else {
                    Value::Int(int_sum)
                }
            }
            Self::Min(v) | Self::Max(v) => v.unwrap_or(Value::Null),
            Self::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / count as f64)
                }
            }
        }
    }
}

fn cold_aggregate_pushdown<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    cache: &mut ColdCache,
    manifest: &Manifest,
    snapshot_id: u64,
    columns: &[(String, ColumnType)],
    meta: &crate::query::QueryMeta,
    query: &AnalyticalQuery,
) -> HybridResult<Option<Vec<Vec<Value>>>> {
    if !meta.aggregation
        || !query.group_by.is_empty()
        || !query.group_by_exprs.is_empty()
        || query.filter.is_some()
    {
        return Ok(None);
    }
    if query
        .aggregates
        .iter()
        .any(|agg| matches!(agg, AggFunc::CountCol(_) | AggFunc::CountDistinct(_)))
    {
        return Ok(None);
    }
    if manifest
        .segments
        .iter()
        .any(|seg| seg.kind != MutationKind::Insert)
    {
        return Ok(None);
    }
    let mut states: Vec<ColdAggState> = query
        .aggregates
        .iter()
        .copied()
        .map(ColdAggState::new)
        .collect();
    for seg in &manifest.segments {
        if seg.row_count == 0 {
            continue;
        }
        let id = ColdSegmentId::new(snapshot_id, seg);
        let raw = read_cold_segment(lh, seg)?;
        let checksum = crc32c(&raw);
        cache.check_checksum(&id, seg, checksum)?;
        let reader = SegmentReader::open(&raw).map_err(cold_error)?;
        validate_cold_segment_stats(seg, &reader)?;
        cache.ensure_entry(&id, seg, checksum, manifest, &reader)?;
        for (state, &agg) in states.iter_mut().zip(&query.aggregates) {
            if matches!(agg, AggFunc::Count) {
                if let ColdAggState::Count(count) = state {
                    *count += seg.row_count as i64;
                }
            }
        }
        let mut decode_set = BTreeSet::new();
        for &agg in &query.aggregates {
            match agg {
                AggFunc::Sum(col) | AggFunc::Avg(col) => {
                    decode_set.insert(columns[col].0.clone());
                }
                AggFunc::Min(col) | AggFunc::Max(col) => {
                    let name = &columns[col].0;
                    let needs_decode = cache
                        .entries
                        .get(&id)
                        .map(|entry| {
                            entry.segment_schema.iter().any(|(n, _)| n == name)
                                && entry
                                    .row_groups
                                    .iter()
                                    .any(|group| !group.zone_maps.contains_key(name))
                        })
                        .unwrap_or(true);
                    if needs_decode {
                        decode_set.insert(name.clone());
                    }
                }
                AggFunc::Count
                | AggFunc::CountCol(_)
                | AggFunc::CountDistinct(_) => {}
            }
        }
        let decode_names: Vec<String> = decode_set.into_iter().collect();
        for group_idx in 0..reader.row_group_count() {
            let row_count = reader.row_group_row_count(group_idx).map_err(cold_error)?;
            if row_count == 0 {
                continue;
            }
            if !decode_names.is_empty() {
                cache.ensure_group_columns(
                    &id,
                    seg,
                    manifest,
                    &reader,
                    group_idx,
                    &decode_names,
                )?;
            }
            let entry = cache.entries.get(&id).ok_or_else(|| {
                HybridError::ColdCorrupt("cold segment cache entry missing".to_string())
            })?;
            let group = entry.row_groups.get(group_idx).ok_or_else(|| {
                HybridError::ColdCorrupt(format!(
                    "cold segment {} row group {group_idx} missing",
                    seg.key
                ))
            })?;
            for (state, &agg) in states.iter_mut().zip(&query.aggregates) {
                match agg {
                    AggFunc::Count
                    | AggFunc::CountCol(_)
                    | AggFunc::CountDistinct(_) => {}
                    AggFunc::Sum(col) | AggFunc::Avg(col) => {
                        let name = &columns[col].0;
                        let array = group.columns.get(name).ok_or_else(|| {
                            HybridError::ColdCorrupt(format!(
                                "cold aggregate column {name} was not decoded"
                            ))
                        })?;
                        state.feed_sum_avg(array);
                    }
                    AggFunc::Min(col) | AggFunc::Max(col) => {
                        let name = &columns[col].0;
                        let spec = manifest
                            .schema
                            .iter()
                            .find(|s| s.name == *name)
                            .ok_or_else(|| {
                                HybridError::ColdCorrupt(format!(
                                    "cold manifest schema missing column {name}"
                                ))
                            })?;
                        let zone = if let Some(zone) = group.zone_maps.get(name) {
                            zone.clone()
                        } else if !entry.segment_schema.iter().any(|(n, _)| n == name) {
                            default_zone_map(spec, row_count)
                        } else {
                            let array = group.columns.get(name).ok_or_else(|| {
                                HybridError::ColdCorrupt(format!(
                                    "cold aggregate column {name} was not decoded"
                                ))
                            })?;
                            zone_map_for_column(array, spec.col_type)?
                        };
                        let is_min = matches!(agg, AggFunc::Min(_));
                        state.feed_zone(&zone, row_count, is_min);
                    }
                }
            }
        }
        cache.trim();
    }
    let mut rows = vec![states
        .into_iter()
        .map(ColdAggState::finish)
        .collect::<Vec<_>>()];
    if let Some(having) = &query.having {
        let output_schema = crate::query::output_table_schema(&meta.output_columns);
        rows.retain(|r| crate::query::filter_output_row(&output_schema, r, having));
    }
    if query.distinct {
        rows = crate::query::dedup_rows_preserve(rows);
    }
    crate::query::sort_rows(&mut rows, &meta.order_by);
    crate::query::apply_offset_limit(&mut rows, query.offset, query.limit);
    Ok(Some(rows))
}

impl<E: Environment> HybridTable<E> {
    /// Reloads the cold sidecar manifest; decode failures become corrupt-cold state.
    pub fn reload_cold_manifest(&mut self) -> HybridResult<()> {
        self.cold.cache.invalidate();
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
            let len_usize = usize::try_from(len)
                .map_err(|_| HybridError::ManifestCorrupt("cold manifest too large".into()))?;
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

    /// Finds any recorded cold snapshot id for a table/history sequence
    /// (cross-table historical routing), using the history map or sidecar manifest.
    pub(crate) fn cold_snapshot_for_table_history_seq(
        &mut self,
        table: &str,
        history_seq: u64,
    ) -> HybridResult<Option<u64>> {
        let path = cold_history_map_path(&self.prefix, table);
        let bytes = self.with_env(move |env| read_env_file(env, &path))?;
        if let Some(bytes) = bytes {
            let entries = decode_cold_history(&bytes)?;
            if let Some(entry) = entries
                .into_iter()
                .rev()
                .find(|entry| entry.history_seq == history_seq)
            {
                return Ok(Some(entry.snapshot_id));
            }
        }
        if table == self.table {
            if let Some(manifest) = &self.cold.manifest {
                if manifest.history_seq == history_seq {
                    return Ok(Some(manifest.snapshot_id));
                }
            }
        }
        let manifest_path = cold_manifest_path(&self.prefix, table);
        let bytes = self.with_env(move |env| read_env_file(env, &manifest_path))?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let manifest = ColdManifest::decode(&bytes)?;
        Ok((manifest.history_seq == history_seq).then_some(manifest.snapshot_id))
    }

    /// Recorded cold history entries `(history_seq, snapshot_id)` for a table,
    /// sorted by sequence, including sidecar manifest fallback.
    pub(crate) fn cold_history_entries_for_table(
        &mut self,
        table: &str,
    ) -> HybridResult<Vec<(u64, u64)>> {
        let mut entries = Vec::new();
        let path = cold_history_map_path(&self.prefix, table);
        let bytes = self.with_env(move |env| read_env_file(env, &path))?;
        if let Some(bytes) = bytes {
            for entry in decode_cold_history(&bytes)? {
                entries.push((entry.history_seq, entry.snapshot_id));
            }
        }
        let manifest_path = cold_manifest_path(&self.prefix, table);
        let bytes = self.with_env(move |env| read_env_file(env, &manifest_path))?;
        if let Some(bytes) = bytes {
            if let Ok(manifest) = ColdManifest::decode(&bytes) {
                if !entries
                    .iter()
                    .any(|(seq, snap)| *seq == manifest.history_seq && *snap == manifest.snapshot_id)
                {
                    entries.push((manifest.history_seq, manifest.snapshot_id));
                }
            }
        }
        entries.sort_by_key(|(seq, _)| *seq);
        entries.dedup_by_key(|(seq, _)| *seq);
        Ok(entries)
    }

    /// Loads schema and rows for an arbitrary table's cold snapshot at a history sequence.
    pub(crate) fn cold_table_snapshot_at_seq(
        &mut self,
        table: &str,
        history_seq: u64,
    ) -> HybridResult<Option<(axion_schema::TableSchema, Vec<Vec<Value>>)>> {
        let Some(snapshot_id) = self.cold_snapshot_for_table_history_seq(table, history_seq)? else {
            return Ok(None);
        };
        self.cold_table_snapshot_by_id(table, snapshot_id)
    }

    /// Loads schema and rows for an explicit cold snapshot id of a table.
    pub(crate) fn cold_table_snapshot_by_id(
        &mut self,
        table: &str,
        snapshot_id: u64,
    ) -> HybridResult<Option<(axion_schema::TableSchema, Vec<Vec<Value>>)>> {
        let prefix = self.prefix.clone();
        let table_name = table.to_string();
        let mut cache = ColdCache::default();
        let cache_ref = &mut cache;
        let result = self.with_env(move |env| -> HybridResult<Option<(axion_schema::TableSchema, Vec<Vec<Value>>)>> {
            let root = env_cold_root(&prefix, &table_name);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = match lh.manifest_at(COLD_TABLE, snapshot_id) {
                Ok(manifest) => manifest,
                Err(LakehouseError::NotFound(_))
                | Err(LakehouseError::Store(StoreError::NotFound)) => return Ok(None),
                Err(err) => return Err(cold_error(err)),
            };
            let pk_idx = manifest.primary_key_index().map_err(cold_error)?;
            let columns_pairs: Vec<(String, ColumnType)> = manifest
                .schema
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            let columns: Vec<axion_schema::ColumnDef> = manifest
                .schema
                .iter()
                .enumerate()
                .map(|(idx, spec)| axion_schema::ColumnDef {
                    name: spec.name.clone(),
                    col_type: spec.col_type,
                    nullable: if idx == pk_idx { false } else { spec.nullable },
                    primary_key: idx == pk_idx,
                    unique: idx == pk_idx,
                    default: spec.default.clone(),
                    generated: None,
                    collation: axion_schema::TextCollation::Binary,
                })
                .collect();
            let schema = axion_schema::TableSchema {
                id: 0,
                name: table_name.clone(),
                columns,
                pk_idx,
                indexes: Vec::new(),
                next_index_id: 1,
                checks: Vec::new(),
                foreign_keys: Vec::new(),
                valid_time: None,
                system_time: None,
            };
            let all_cols: Vec<usize> = (0..columns_pairs.len()).collect();
            let batch = scan_cold_snapshot(
                &mut lh,
                cache_ref,
                &manifest,
                snapshot_id,
                &columns_pairs,
                pk_idx,
                &all_cols,
                None,
            )?;
            Ok(Some((schema, crate::query::batch_to_rows(&batch))))
        });
        result
    }

    /// Finds an immutable cold snapshot recorded for a history sequence and
    /// matching the current schema CRC. Returns `None` when unavailable.
    pub(crate) fn cold_snapshot_for_history_seq(
        &mut self,
        history_seq: u64,
        schema: &axion_schema::TableSchema,
    ) -> HybridResult<Option<u64>> {
        let current_crc = schema_crc(schema);
        if let Some(manifest) = &self.cold.manifest {
            if manifest.history_seq == history_seq
                && manifest.schema_crc == current_crc
                && manifest.columns == schema_pairs(schema)
            {
                return Ok(Some(manifest.snapshot_id));
            }
        }
        let path = cold_history_map_path(&self.prefix, &self.table);
        let bytes = self.with_env(move |env| read_env_file(env, &path))?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let entries = decode_cold_history(&bytes)?;
        Ok(entries
            .into_iter()
            .rev()
            .find(|entry| {
                entry.history_seq == history_seq && entry.schema_crc == current_crc
            })
            .map(|entry| entry.snapshot_id))
    }

    pub fn cold_manifest_error(&self) -> Option<&str> {
        self.cold.error.as_deref()
    }

    fn verify_cold_snapshot_objects(
        &mut self,
        snapshot_id: u64,
        columns: &[(String, ColumnType)],
        pk_name: &str,
        expected_segments: Option<&[ColdSegmentSummary]>,
    ) -> HybridResult<Result<(), ColdStaleReason>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let columns = columns.to_vec();
        let pk_name = pk_name.to_string();
        let expected_segments = expected_segments.map(|s| s.to_vec());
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
            match lh.resolve_manifest(COLD_TABLE, &TableRef::main()) {
                Ok(head) if head.id != snapshot_id => {
                    return Ok(Err(ColdStaleReason::SnapshotHead {
                        manifest: snapshot_id,
                        head: head.id,
                    }));
                }
                Ok(_) => {}
                Err(LakehouseError::NotFound(_))
                | Err(LakehouseError::Store(StoreError::NotFound)) => {
                    return Ok(Err(ColdStaleReason::SnapshotMissing(snapshot_id)));
                }
                Err(err) => {
                    return Ok(Err(ColdStaleReason::Corrupt(format!(
                        "lakehouse main branch: {err}"
                    ))));
                }
            }
            if manifest.primary_key != pk_name {
                return Ok(Err(ColdStaleReason::Corrupt(
                    "lakehouse primary key mismatch".into(),
                )));
            }
            if !lakehouse_manifest_matches(&manifest, &columns) {
                return Ok(Err(ColdStaleReason::SchemaChanged));
            }
            if let Some(expected) = &expected_segments {
                if expected.len() != manifest.segments.len() {
                    return Ok(Err(ColdStaleReason::Corrupt(
                        "cold sidecar segment count does not match lakehouse manifest".into(),
                    )));
                }
                for (sidecar, actual) in expected.iter().zip(&manifest.segments) {
                    if sidecar.key != actual.key
                        || sidecar.epoch != actual.epoch
                        || sidecar.row_count != actual.row_count
                        || sidecar.kind != actual.kind
                        || sidecar.stats != actual.stats
                    {
                        return Ok(Err(ColdStaleReason::Corrupt(
                            "cold sidecar segment stats do not match lakehouse manifest".into(),
                        )));
                    }
                }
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

    fn cold_stale(&mut self, reason: ColdStaleReason) -> ColdStatus {
        self.cold.stale_detections += 1;
        ColdStatus::Stale(reason)
    }

    /// Bounded deterministic cold segment cache configuration.
    pub fn cold_cache_config(&self) -> ColdCacheConfig {
        self.cold.cache.config
    }

    pub fn cold_cache_stats(&self) -> ColdCacheStats {
        self.cold.cache.stats()
    }

    pub fn cold_stats(&self) -> ColdStats {
        ColdStats {
            refreshes: self.cold.refreshes,
            rebuilds: self.cold.rebuilds,
            compactions: self.cold.compactions,
            stale_checks: self.cold.stale_checks,
            stale_detections: self.cold.stale_detections,
            last_snapshot_id: self.cold.last_snapshot_id,
            last_segment_count: self.cold.last_segment_count,
            last_segment_bytes: self.cold.last_segment_bytes,
            last_row_count: self.cold.last_row_count,
            last_built_at_ticks: self.cold.last_built_at_ticks,
            retention_plans: self.cold.retention_plans,
            prunes: self.cold.prunes,
            pruned_snapshots: self.cold.pruned_snapshots,
            pruned_segments: self.cold.pruned_segments,
            reclaimed_bytes: self.cold.reclaimed_bytes,
            cache: self.cold.cache.stats(),
        }
    }

    /// Updates cache bounds immediately and deterministically evicts over-limit entries.
    pub fn set_cold_cache_config(&mut self, config: ColdCacheConfig) {
        self.cold.cache.set_config(config);
    }

    /// Drops all cached cold segment batches without resetting lifetime counters.
    pub fn clear_cold_cache(&mut self) {
        self.cold.cache.invalidate();
    }

    /// Checks the cold sidecar against the current hot schema, history sequence, row count, and
    /// lakehouse snapshot/segment objects.
    pub fn cold_status(&mut self) -> HybridResult<ColdStatus> {
        self.cold.stale_checks += 1;
        if self.cold.manifest.is_none() {
            if let Some(err) = &self.cold.error {
                let reason = ColdStaleReason::ManifestCorrupt(err.clone());
                return Ok(self.cold_stale(reason));
            }
            return Ok(ColdStatus::Missing);
        }
        let manifest = self.cold.manifest.clone().unwrap();
        let schema = match self.engine.get_table(&self.table) {
            Ok(schema) => schema,
            Err(axion_schema::SchemaError::TableNotFound(_)) => {
                return Ok(self.cold_stale(ColdStaleReason::TableMissing));
            }
            Err(err) => return Err(err.into()),
        };
        if manifest.table_id != schema.id {
            return Ok(self.cold_stale(ColdStaleReason::TableIdChanged {
                manifest: manifest.table_id,
                current: schema.id,
            }));
        }
        if manifest.schema_crc != schema_crc(&schema) || manifest.columns != schema_pairs(&schema) {
            return Ok(self.cold_stale(ColdStaleReason::SchemaChanged));
        }
        let current_seq = self.engine.current_history_seq()?;
        if manifest.history_seq != current_seq {
            return Ok(self.cold_stale(ColdStaleReason::HistorySeq {
                manifest: manifest.history_seq,
                current: current_seq,
            }));
        }
        let current_rows = self.engine.table_row_count(&self.table)?;
        if manifest.row_count != current_rows {
            return Ok(self.cold_stale(ColdStaleReason::RowCount {
                manifest: manifest.row_count,
                current: current_rows,
            }));
        }
        let pk_name = schema.columns[schema.pk_idx].name.clone();
        match self.verify_cold_snapshot_objects(
            manifest.snapshot_id,
            &manifest.columns,
            &pk_name,
            if manifest.format_version >= 2 {
                Some(&manifest.segments)
            } else {
                None
            },
        )? {
            Ok(()) => Ok(ColdStatus::Fresh {
                snapshot_id: manifest.snapshot_id,
                history_seq: manifest.history_seq,
                row_count: manifest.row_count,
            }),
            Err(reason) => Ok(self.cold_stale(reason)),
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
        let (manifest, rebuilt) = self.refresh_cold_inner()?;
        self.cold.refreshes += 1;
        if rebuilt {
            self.cold.rebuilds += 1;
        }
        Ok(manifest)
    }

    fn refresh_cold_inner(&mut self) -> HybridResult<(ColdManifest, bool)> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        self.cold.cache.invalidate();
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

        let (snapshot_id, built_at_ticks, rebuilt, segment_count, segment_bytes, cold_segments) =
            self.with_env(
                move |env| -> HybridResult<(u64, u64, bool, usize, u64, Vec<ColdSegmentSummary>)> {
                    let root = env_cold_root(&prefix, &table);
                    let mut need_reset = false;
                    let mut rebuilt = force_rebuild;
                    let mut existed;
                    {
                        let store = EnvColdStore::new(env, root.clone());
                        let mut lh = Lakehouse::new(store);
                        let branches = lh.list_branches(COLD_TABLE).map_err(cold_error)?;
                        existed = !branches.is_empty() && !force_rebuild;
                        if force_rebuild {
                            need_reset = true;
                        } else if existed {
                            match lh.resolve_manifest(COLD_TABLE, &TableRef::main()) {
                                Ok(manifest) => {
                                    if manifest.primary_key != pk_name_for_env {
                                        need_reset = true;
                                    } else if lakehouse_manifest_matches(
                                        &manifest,
                                        &columns_for_env,
                                    ) {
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
                                            for (idx, spec) in
                                                specs_for_env.iter().enumerate().skip(old_len)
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
                        rebuilt = true;
                    }
                    let reconcile = {
                        let store = EnvColdStore::new(env, root.clone());
                        let mut lh = Lakehouse::new(store);
                        (|| -> Result<u64, LakehouseError> {
                            if !existed {
                                lh.create_table(
                                    COLD_TABLE,
                                    specs_for_env.clone(),
                                    &pk_name_for_env,
                                )?;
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
                                snapshot_id = lh.delete_keys(COLD_TABLE, "main", deleted_keys)?;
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
                            rebuilt = true;
                            wipe_cold_namespace(env, &root);
                            let store = EnvColdStore::new(env, root.clone());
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
                    let (segment_count, segment_bytes, cold_segments) = {
                        let store = EnvColdStore::new(env, root);
                        let mut lh = Lakehouse::new(store);
                        let head = lh
                            .manifest_at(COLD_TABLE, snapshot_id)
                            .map_err(cold_error)?;
                        let mut bytes = 0u64;
                        for seg in &head.segments {
                            let meta = lh.store_mut().head(&seg.key).map_err(|err| {
                                HybridError::ColdCorrupt(format!(
                                    "cold segment head {} failed: {err}",
                                    seg.key
                                ))
                            })?;
                            bytes = bytes.saturating_add(meta.size);
                        }
                        let summaries = head
                            .segments
                            .iter()
                            .map(|seg| ColdSegmentSummary {
                                key: seg.key.clone(),
                                epoch: seg.epoch,
                                row_count: seg.row_count,
                                kind: seg.kind,
                                stats: seg.stats.clone(),
                            })
                            .collect();
                        (head.segments.len(), bytes, summaries)
                    };
                    Ok((
                        snapshot_id,
                        ticks,
                        rebuilt,
                        segment_count,
                        segment_bytes,
                        cold_segments,
                    ))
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
            segments: cold_segments,
            columns,
        };
        let encoded = manifest.encode();
        let path = cold_manifest_path(&self.prefix, &self.table);
        self.with_env(move |env| -> HybridResult<()> {
            crate::atomic_write_file(env, &path, &encoded)?;
            Ok(())
        })?;
        let history_map = cold_history_map_path(&self.prefix, &self.table);
        let entry = ColdTimeEntry {
            history_seq: manifest.history_seq,
            snapshot_id: manifest.snapshot_id,
            schema_crc: manifest.schema_crc,
        };
        self.with_env(move |env| -> HybridResult<()> {
            let mut entries = match read_env_file(env, &history_map)? {
                Some(bytes) => decode_cold_history(&bytes).unwrap_or_default(),
                None => Vec::new(),
            };
            entries.retain(|e| e.history_seq != entry.history_seq);
            entries.push(entry);
            entries.sort_by_key(|e| e.history_seq);
            let encoded = encode_cold_history(&entries);
            crate::atomic_write_file(env, &history_map, &encoded)
        })?;
        self.cold.manifest = Some(manifest.clone());
        self.cold.error = None;
        self.cold.last_snapshot_id = Some(manifest.snapshot_id);
        self.cold.last_segment_count = segment_count;
        self.cold.last_segment_bytes = segment_bytes;
        self.cold.last_row_count = manifest.row_count;
        self.cold.last_built_at_ticks = manifest.built_at_ticks;
        Ok((manifest, rebuilt))
    }

    fn rebuild_cold_inner(&mut self) -> HybridResult<ColdManifest> {
        if self.engine.any_transaction_active() {
            return Err(HybridError::TransactionActive);
        }
        self.cold.cache.invalidate();
        let root = cold_root(&self.prefix, &self.table);
        self.with_env(move |env| -> HybridResult<()> {
            wipe_cold_namespace(env, &root);
            Ok(())
        })?;
        let history_map = cold_history_map_path(&self.prefix, &self.table);
        self.with_env(move |env| -> HybridResult<()> {
            if env.file_exists(&history_map) {
                let _ = env.remove_file(&history_map);
            }
            Ok(())
        })?;
        self.cold.manifest = None;
        self.cold.error = None;
        let (manifest, _) = self.refresh_cold_inner()?;
        Ok(manifest)
    }

    /// Forces a rebuild of the cold lakehouse table from current hot rows (resets cold
    /// branch/tag lineage; the new snapshot is a single insert segment).
    pub fn rebuild_cold(&mut self) -> HybridResult<ColdManifest> {
        let manifest = self.rebuild_cold_inner()?;
        self.cold.rebuilds += 1;
        Ok(manifest)
    }

    /// Compacts the cold table by rebuilding it from the hot rows (same reset semantics as
    /// `rebuild_cold`).
    pub fn compact_cold(&mut self) -> HybridResult<ColdManifest> {
        let manifest = self.rebuild_cold_inner()?;
        self.cold.compactions += 1;
        Ok(manifest)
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
        let mut cache = std::mem::take(&mut self.cold.cache);
        let cache_ref = &mut cache;
        let result = self.with_env(move |env| -> HybridResult<ColumnBatch> {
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
            let manifest_columns: Vec<(String, ColumnType)> = manifest
                .schema
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            scan_cold_snapshot(
                &mut lh,
                cache_ref,
                &manifest,
                snapshot_id,
                &manifest_columns,
                schema.pk_idx,
                &load_cols,
                filter.as_ref(),
            )
        });
        self.cold.cache = cache;
        result
    }

    fn try_cold_aggregate_pushdown(
        &mut self,
        snapshot_id: u64,
        schema: &axion_schema::TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Option<Vec<Vec<Value>>>> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let schema_cols = schema_pairs(schema);
        let pk_name = schema.columns[schema.pk_idx].name.clone();
        let meta = meta.clone();
        let query = query.clone();
        let mut cache = std::mem::take(&mut self.cold.cache);
        let cache_ref = &mut cache;
        let result = self.with_env(move |env| -> HybridResult<Option<Vec<Vec<Value>>>> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = lh
                .manifest_at(COLD_TABLE, snapshot_id)
                .map_err(cold_error)?;
            if !lakehouse_manifest_matches(&manifest, &schema_cols)
                || manifest.primary_key != pk_name
            {
                return Err(HybridError::ColdCorrupt(
                    "cold snapshot schema does not match hot schema".into(),
                ));
            }
            cold_aggregate_pushdown(
                &mut lh,
                cache_ref,
                &manifest,
                snapshot_id,
                &schema_cols,
                &meta,
                &query,
            )
        });
        self.cold.cache = cache;
        result
    }

    pub(crate) fn cold_eval(
        &mut self,
        schema: &axion_schema::TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Vec<Vec<Value>>> {
        let (snapshot_id, _) = self.require_cold_fresh()?;
        self.cold_eval_at_snapshot(snapshot_id, schema, meta, query)
    }

    pub(crate) fn cold_eval_at_snapshot(
        &mut self,
        snapshot_id: u64,
        schema: &axion_schema::TableSchema,
        meta: &QueryMeta,
        query: &AnalyticalQuery,
    ) -> HybridResult<Vec<Vec<Value>>> {
        if meta.aggregation && query.group_by.is_empty() && query.filter.is_none() {
            if let Some(rows) =
                self.try_cold_aggregate_pushdown(snapshot_id, schema, meta, query)?
            {
                return Ok(rows);
            }
        }
        let mut needed = BTreeSet::new();
        if meta.aggregation {
            for &c in &query.group_by {
                needed.insert(c);
            }
            for (_, expr) in &meta.group_by_exprs {
                crate::query::scalar_columns(expr, &mut needed);
            }
            for &agg in &query.aggregates {
                if let Some(c) = crate::agg_column(agg) {
                    needed.insert(c);
                }
            }
        } else if !meta.select_exprs.is_empty() {
            for (_, expr) in &meta.select_exprs {
                crate::query::scalar_columns(expr, &mut needed);
            }
        } else {
            for &c in &meta.projection {
                needed.insert(c);
            }
        }
        for (expr, _) in &meta.order_by_exprs {
            crate::query::scalar_columns(expr, &mut needed);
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
        let batch = self.load_cold_combined_filtered(snapshot_id, schema, &load_cols, filter)?;
        let proj_loaded: Vec<usize> = proj_idx.iter().map(|&c| map[c]).collect();
        Ok(crate::select_batch_columns(&batch, &proj_loaded))
    }

    /// Scans rows from a cold snapshot/branch/tag independent of current hot freshness.
    pub fn cold_scan_rows_at(&mut self, r: &ColdSnapshotRef) -> HybridResult<ColdScan> {
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let target = r.clone();
        let mut cache = std::mem::take(&mut self.cold.cache);
        let cache_ref = &mut cache;
        let result = self.with_env(move |env| -> HybridResult<ColdScan> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = lh
                .resolve_manifest(COLD_TABLE, &target)
                .map_err(cold_error)?;
            let columns: Vec<(String, ColumnType)> = manifest
                .schema
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            let pk_idx = manifest.primary_key_index().map_err(cold_error)?;
            let all_cols: Vec<usize> = (0..columns.len()).collect();
            let batch = scan_cold_snapshot(
                &mut lh,
                cache_ref,
                &manifest,
                manifest.id,
                &columns,
                pk_idx,
                &all_cols,
                None,
            )?;
            let rows = crate::query::batch_to_rows(&batch);
            Ok(ColdScan { columns, rows })
        });
        self.cold.cache = cache;
        result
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
        let mut cache = std::mem::take(&mut self.cold.cache);
        let cache_ref = &mut cache;
        let result = self.with_env(move |env| -> HybridResult<ColumnBatch> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            let manifest = lh
                .resolve_manifest(COLD_TABLE, &target)
                .map_err(cold_error)?;
            let columns: Vec<(String, ColumnType)> = manifest
                .schema
                .iter()
                .map(|c| (c.name.clone(), c.col_type))
                .collect();
            let pk_idx = manifest.primary_key_index().map_err(cold_error)?;
            let filter_cols: Vec<usize> = if let Some(expr) = &filter {
                let mut cols = BTreeSet::new();
                crate::query::filter_columns(expr, &mut cols)?;
                for &col in &cols {
                    if col >= columns.len() {
                        return Err(HybridError::InvalidQuery(format!(
                            "cold filter column {col} out of bounds for {} columns",
                            columns.len()
                        )));
                    }
                }
                cols.into_iter().collect()
            } else {
                Vec::new()
            };
            let projection_idxs: Option<Vec<usize>> = match &projection {
                None => None,
                Some(names) => {
                    if names.is_empty() {
                        return Err(HybridError::InvalidQuery(
                            "projection must contain at least one column".into(),
                        ));
                    }
                    let mut idxs = Vec::with_capacity(names.len());
                    for name in names {
                        let idx = columns.iter().position(|(n, _)| n == name).ok_or_else(|| {
                            HybridError::Schema(axion_schema::SchemaError::ColumnNotFound(
                                name.clone(),
                            ))
                        })?;
                        idxs.push(idx);
                    }
                    Some(idxs)
                }
            };
            let mut load_set = BTreeSet::new();
            match &projection_idxs {
                Some(idxs) => load_set.extend(idxs.iter().copied()),
                None => load_set.extend(0..columns.len()),
            }
            load_set.extend(filter_cols.iter().copied());
            let load_cols: Vec<usize> = load_set.into_iter().collect();
            let batch = scan_cold_snapshot(
                &mut lh,
                cache_ref,
                &manifest,
                manifest.id,
                &columns,
                pk_idx,
                &load_cols,
                filter.as_ref(),
            )?;
            match projection_idxs {
                None => Ok(batch),
                Some(idxs) => {
                    let map = crate::source_to_loaded(columns.len(), &load_cols);
                    let positions: Vec<usize> = idxs.iter().map(|&c| map[c]).collect();
                    Ok(crate::select_batch_columns(&batch, &positions))
                }
            }
        });
        self.cold.cache = cache;
        result
    }

    /// Dry-run cold lakehouse retention plan. Never mutates objects; always protects the
    /// active cold sidecar snapshot, branch/tag refs, and policy-protected snapshots.
    pub fn cold_plan_retention(&mut self, policy: &RetentionPolicy) -> HybridResult<RetentionPlan> {
        let mut policy = policy.clone();
        if let Some(manifest) = &self.cold.manifest {
            policy.protect_snapshots.insert(manifest.snapshot_id);
        }
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let plan = self.with_env(move |env| -> HybridResult<RetentionPlan> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.plan_retention(COLD_TABLE, &policy).map_err(cold_error)
        })?;
        self.cold.retention_plans += 1;
        Ok(plan)
    }

    /// Dry-run alias for `prune_cold`.
    pub fn prune_cold_dry_run(&mut self, policy: &RetentionPolicy) -> HybridResult<RetentionPlan> {
        self.cold_plan_retention(policy)
    }

    /// Safely prunes unreachable/expired cold snapshots and their unique data/index objects.
    /// Fails closed on corrupt manifests/refs and never deletes active cold sidecar snapshots,
    /// branch heads, tag targets, or explicit protected snapshots.
    pub fn prune_cold(&mut self, policy: &RetentionPolicy) -> HybridResult<RetentionReport> {
        let mut policy = policy.clone();
        if let Some(manifest) = &self.cold.manifest {
            policy.protect_snapshots.insert(manifest.snapshot_id);
        }
        self.cold.cache.invalidate();
        let prefix = self.prefix.clone();
        let table = self.table.clone();
        let report = self.with_env(move |env| -> HybridResult<RetentionReport> {
            let root = env_cold_root(&prefix, &table);
            let store = EnvColdStore::new(env, root);
            let mut lh = Lakehouse::new(store);
            lh.prune_retention(COLD_TABLE, &policy).map_err(cold_error)
        })?;
        self.cold.prunes += 1;
        self.cold.pruned_snapshots += report.deleted_snapshots as u64;
        self.cold.pruned_segments += report.deleted_segments as u64;
        self.cold.reclaimed_bytes = self
            .cold
            .reclaimed_bytes
            .saturating_add(report.bytes_reclaimed);
        Ok(report)
    }

    /// Alias for [`Self::prune_cold`].
    pub fn cold_prune_retention(
        &mut self,
        policy: &RetentionPolicy,
    ) -> HybridResult<RetentionReport> {
        self.prune_cold(policy)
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
        self.cold.cache.invalidate();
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

    pub fn cold_create_branch(&mut self, branch: &str, from: &ColdSnapshotRef) -> HybridResult<()> {
        self.cold.cache.invalidate();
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
        let current_row_fingerprint =
            finish_row_fingerprint(rows_hash_state(&rows), rows.len() as u64);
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
    pub fn export_cold_parquet(&mut self, r: &ColdSnapshotRef) -> HybridResult<Vec<u8>> {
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
