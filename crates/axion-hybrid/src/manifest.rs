//! Checksummed sidecar manifests, segment metadata/zone maps, and deterministic fingerprints.

use std::cmp::Ordering;

use axion_columnar::ColumnBatch;
use axion_hal::crc32c;
use axion_schema::{cmp_value, codec, ColumnType, SchemaError, TableSchema, Value};

use crate::error::{HybridError, HybridResult};

pub(crate) const MANIFEST_MAGIC: u32 = 0x4D48_5841; // "AXHM" little-endian
pub(crate) const MANIFEST_FORMAT_VERSION: u32 = 3;

/// Per-column min/max/null-count metadata for one immutable `.axcol` segment.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnZoneMap {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
}

/// Per-row-group min/max/null-count metadata (manifest-level summary).
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentRowGroup {
    pub row_count: u64,
    pub zone_maps: Vec<ColumnZoneMap>,
}

/// Durable description of one immutable `.axcol` segment.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentMeta {
    pub file: String,
    pub len: u64,
    pub crc: u32,
    pub row_count: u64,
    pub history_seq: u64,
    pub row_fingerprint: u64,
    /// One entry per table column (empty for decoded legacy v1 manifests).
    pub zone_maps: Vec<ColumnZoneMap>,
    /// Persisted row-group stats summary (empty for legacy v1/v2 manifests).
    pub row_groups: Vec<SegmentRowGroup>,
}

/// Durable description of one table's materialized `.axcol` projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionManifest {
    pub format_version: u32,
    pub table: String,
    pub table_id: u32,
    pub schema_crc: u32,
    pub history_seq: u64,
    pub row_count: u64,
    pub row_fingerprint: u64,
    pub built_at_ticks: u64,
    /// FNV-1a state after streaming encoded rows in scan order (v2 incremental support).
    pub row_hash_state: Option<u64>,
    /// Last row's primary-key value when known, used to validate append-order preservation.
    pub last_pk: Option<Value>,
    /// Ordered segments whose concatenation equals the row scan order.
    pub segments: Vec<SegmentMeta>,
    pub columns: Vec<(String, ColumnType)>,
}

impl ProjectionManifest {
    pub fn segment_files(&self) -> Vec<String> {
        self.segments.iter().map(|s| s.file.clone()).collect()
    }

    pub fn total_segment_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.len).sum()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            96 + self.table.len()
                + self
                    .segments
                    .iter()
                    .map(|s| s.file.len() + 128)
                    .sum::<usize>()
                + self.columns.len() * 24,
        );
        buf.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        buf.extend_from_slice(&MANIFEST_FORMAT_VERSION.to_le_bytes());
        put_str(&mut buf, &self.table);
        buf.extend_from_slice(&self.table_id.to_le_bytes());
        buf.extend_from_slice(&self.schema_crc.to_le_bytes());
        buf.extend_from_slice(&self.history_seq.to_le_bytes());
        buf.extend_from_slice(&self.row_count.to_le_bytes());
        buf.extend_from_slice(&self.row_fingerprint.to_le_bytes());
        buf.extend_from_slice(&self.built_at_ticks.to_le_bytes());
        match self.row_hash_state {
            Some(state) => {
                buf.push(1);
                buf.extend_from_slice(&state.to_le_bytes());
            }
            None => buf.push(0),
        }
        match &self.last_pk {
            Some(v) => {
                buf.push(1);
                put_value(&mut buf, v);
            }
            None => buf.push(0),
        }
        buf.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for (name, col_type) in &self.columns {
            put_str(&mut buf, name);
            buf.push(col_type.to_tag());
        }
        buf.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for seg in &self.segments {
            put_str(&mut buf, &seg.file);
            buf.extend_from_slice(&seg.len.to_le_bytes());
            buf.extend_from_slice(&seg.crc.to_le_bytes());
            buf.extend_from_slice(&seg.row_count.to_le_bytes());
            buf.extend_from_slice(&seg.history_seq.to_le_bytes());
            buf.extend_from_slice(&seg.row_fingerprint.to_le_bytes());
            buf.extend_from_slice(&(seg.zone_maps.len() as u32).to_le_bytes());
            for zm in &seg.zone_maps {
                buf.extend_from_slice(&zm.null_count.to_le_bytes());
                match &zm.min {
                    Some(v) => {
                        buf.push(1);
                        put_value(&mut buf, v);
                    }
                    None => buf.push(0),
                }
                match &zm.max {
                    Some(v) => {
                        buf.push(1);
                        put_value(&mut buf, v);
                    }
                    None => buf.push(0),
                }
            }
            buf.extend_from_slice(&(seg.row_groups.len() as u32).to_le_bytes());
            for group in &seg.row_groups {
                buf.extend_from_slice(&group.row_count.to_le_bytes());
                buf.extend_from_slice(&(group.zone_maps.len() as u32).to_le_bytes());
                for zm in &group.zone_maps {
                    buf.extend_from_slice(&zm.null_count.to_le_bytes());
                    match &zm.min {
                        Some(v) => {
                            buf.push(1);
                            put_value(&mut buf, v);
                        }
                        None => buf.push(0),
                    }
                    match &zm.max {
                        Some(v) => {
                            buf.push(1);
                            put_value(&mut buf, v);
                        }
                        None => buf.push(0),
                    }
                }
            }
        }
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(bytes: &[u8]) -> HybridResult<Self> {
        let corrupt = |msg: &str| HybridError::ManifestCorrupt(msg.to_string());
        if bytes.len() < 4 + 4 + 4 {
            return Err(corrupt("manifest too small"));
        }
        let body_end = bytes.len() - 4;
        let stored_crc = u32::from_le_bytes(bytes[body_end..].try_into().unwrap());
        if crc32c(&bytes[..body_end]) != stored_crc {
            return Err(corrupt("manifest CRC32C mismatch"));
        }
        let mut pos = 0usize;
        let magic = read_u32(&bytes[..body_end], &mut pos)?;
        if magic != MANIFEST_MAGIC {
            return Err(corrupt("invalid manifest magic"));
        }
        let format_version = read_u32(&bytes[..body_end], &mut pos)?;
        if format_version != 1 && format_version != 2 && format_version != MANIFEST_FORMAT_VERSION {
            return Err(HybridError::ManifestCorrupt(format!(
                "unsupported manifest format version {format_version}"
            )));
        }
        let table = read_str(&bytes[..body_end], &mut pos)?;
        let table_id = read_u32(&bytes[..body_end], &mut pos)?;
        let schema_crc = read_u32(&bytes[..body_end], &mut pos)?;
        let history_seq = read_u64(&bytes[..body_end], &mut pos)?;
        let row_count = read_u64(&bytes[..body_end], &mut pos)?;
        let row_fingerprint = read_u64(&bytes[..body_end], &mut pos)?;
        let built_at_ticks = read_u64(&bytes[..body_end], &mut pos)?;

        if format_version == 1 {
            let segment_file = read_str(&bytes[..body_end], &mut pos)?;
            let segment_len = read_u64(&bytes[..body_end], &mut pos)?;
            let segment_crc = read_u32(&bytes[..body_end], &mut pos)?;
            let (columns, _) = read_columns(&bytes[..body_end], &mut pos)?;
            if pos != body_end {
                return Err(corrupt("trailing bytes in manifest"));
            }
            if table.is_empty() || segment_file.is_empty() {
                return Err(corrupt("empty manifest table or segment path"));
            }
            let segments = vec![SegmentMeta {
                file: segment_file,
                len: segment_len,
                crc: segment_crc,
                row_count,
                history_seq,
                row_fingerprint,
                zone_maps: Vec::new(),
                row_groups: Vec::new(),
            }];
            return Ok(Self {
                format_version,
                table,
                table_id,
                schema_crc,
                history_seq,
                row_count,
                row_fingerprint,
                built_at_ticks,
                row_hash_state: None,
                last_pk: None,
                segments,
                columns,
            });
        }

        let row_hash_state = match take(&bytes[..body_end], &mut pos, 1)?[0] {
            0 => None,
            1 => Some(read_u64(&bytes[..body_end], &mut pos)?),
            _ => return Err(corrupt("invalid row_hash_state flag")),
        };
        let last_pk = match take(&bytes[..body_end], &mut pos, 1)?[0] {
            0 => None,
            1 => Some(read_value(&bytes[..body_end], &mut pos)?),
            _ => return Err(corrupt("invalid last_pk flag")),
        };
        let (columns, _) = read_columns(&bytes[..body_end], &mut pos)?;
        let num_segments = read_u32(&bytes[..body_end], &mut pos)? as usize;
        if num_segments == 0 || num_segments > 65536 {
            return Err(corrupt("invalid manifest segment count"));
        }
        let mut segments = Vec::with_capacity(num_segments.min(64));
        let mut total_rows = 0u64;
        for _ in 0..num_segments {
            let file = read_str(&bytes[..body_end], &mut pos)?;
            let len = read_u64(&bytes[..body_end], &mut pos)?;
            let crc = read_u32(&bytes[..body_end], &mut pos)?;
            let seg_rows = read_u64(&bytes[..body_end], &mut pos)?;
            let seg_seq = read_u64(&bytes[..body_end], &mut pos)?;
            let seg_fp = read_u64(&bytes[..body_end], &mut pos)?;
            let num_zone = read_u32(&bytes[..body_end], &mut pos)? as usize;
            if num_zone != columns.len() {
                return Err(corrupt("segment zone map count does not match columns"));
            }
            let mut zone_maps = Vec::with_capacity(num_zone);
            for _ in 0..num_zone {
                let null_count = read_u64(&bytes[..body_end], &mut pos)?;
                let min = match take(&bytes[..body_end], &mut pos, 1)?[0] {
                    0 => None,
                    1 => Some(read_value(&bytes[..body_end], &mut pos)?),
                    _ => return Err(corrupt("invalid zone map min flag")),
                };
                let max = match take(&bytes[..body_end], &mut pos, 1)?[0] {
                    0 => None,
                    1 => Some(read_value(&bytes[..body_end], &mut pos)?),
                    _ => return Err(corrupt("invalid zone map max flag")),
                };
                zone_maps.push(ColumnZoneMap {
                    min,
                    max,
                    null_count,
                });
            }
            let row_groups = if format_version >= 3 {
                let num_groups = read_u32(&bytes[..body_end], &mut pos)? as usize;
                if num_groups > 1_000_000 {
                    return Err(corrupt("manifest row group count is implausible"));
                }
                let mut groups = Vec::with_capacity(num_groups.min(1024));
                for _ in 0..num_groups {
                    let group_rows = read_u64(&bytes[..body_end], &mut pos)?;
                    let num_zone = read_u32(&bytes[..body_end], &mut pos)? as usize;
                    if num_zone != columns.len() {
                        return Err(corrupt("row group zone map count does not match columns"));
                    }
                    let mut group_zones = Vec::with_capacity(num_zone);
                    for _ in 0..num_zone {
                        let null_count = read_u64(&bytes[..body_end], &mut pos)?;
                        let min = match take(&bytes[..body_end], &mut pos, 1)?[0] {
                            0 => None,
                            1 => Some(read_value(&bytes[..body_end], &mut pos)?),
                            _ => return Err(corrupt("invalid row group min flag")),
                        };
                        let max = match take(&bytes[..body_end], &mut pos, 1)?[0] {
                            0 => None,
                            1 => Some(read_value(&bytes[..body_end], &mut pos)?),
                            _ => return Err(corrupt("invalid row group max flag")),
                        };
                        group_zones.push(ColumnZoneMap {
                            min,
                            max,
                            null_count,
                        });
                    }
                    validate_zone_maps(&group_zones, group_rows, &columns)
                        .map_err(|msg| corrupt(&msg))?;
                    groups.push(SegmentRowGroup {
                        row_count: group_rows,
                        zone_maps: group_zones,
                    });
                }
                groups
            } else {
                Vec::new()
            };
            if !zone_maps.is_empty() {
                validate_zone_maps(&zone_maps, seg_rows, &columns).map_err(|msg| corrupt(&msg))?;
            }
            if !row_groups.is_empty() {
                let group_rows: u64 = row_groups.iter().try_fold(0u64, |acc, g| {
                    acc.checked_add(g.row_count)
                        .ok_or_else(|| corrupt("row group row count overflow"))
                })?;
                if group_rows != seg_rows {
                    return Err(corrupt(
                        "row group row counts do not sum to segment row count",
                    ));
                }
                if let Some(bad) = row_groups.iter().find(|g| g.row_count == 0) {
                    let _ = bad;
                    return Err(corrupt("empty row group in manifest"));
                }
            }
            if file.is_empty() {
                return Err(corrupt("empty segment file path"));
            }
            total_rows = total_rows.checked_add(seg_rows).ok_or_else(|| {
                HybridError::ManifestCorrupt("segment row count overflow".to_string())
            })?;
            segments.push(SegmentMeta {
                file,
                len,
                crc,
                row_count: seg_rows,
                history_seq: seg_seq,
                row_fingerprint: seg_fp,
                zone_maps,
                row_groups,
            });
        }
        if pos != body_end {
            return Err(corrupt("trailing bytes in manifest"));
        }
        if table.is_empty() {
            return Err(corrupt("empty manifest table"));
        }
        if total_rows != row_count {
            return Err(corrupt(
                "segment row counts do not sum to manifest row count",
            ));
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
            row_hash_state,
            last_pk,
            segments,
            columns,
        })
    }

    pub fn matches_columns(&self, columns: &[(String, ColumnType)]) -> bool {
        self.columns == columns
    }
}

fn read_columns(bytes: &[u8], pos: &mut usize) -> HybridResult<(Vec<(String, ColumnType)>, usize)> {
    let num_columns = read_u32(bytes, pos)? as usize;
    if num_columns == 0 || num_columns > 4096 {
        return Err(HybridError::ManifestCorrupt(
            "invalid manifest column count".to_string(),
        ));
    }
    let mut columns = Vec::with_capacity(num_columns.min(256));
    for _ in 0..num_columns {
        let name = read_str(bytes, pos)?;
        let tag = take(bytes, pos, 1)?[0];
        let col_type = ColumnType::from_tag(tag)
            .map_err(|_| HybridError::ManifestCorrupt(format!("invalid column type tag {tag}")))?;
        columns.push((name, col_type));
    }
    Ok((columns, num_columns))
}

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn manifest_path(prefix: &str, table: &str) -> String {
    format!("{prefix}.hybrid.{}.manifest", hex_encode(table.as_bytes()))
}

pub(crate) fn segment_prefix(prefix: &str, table: &str) -> String {
    format!("{prefix}.hybrid.{}.", hex_encode(table.as_bytes()))
}

pub(crate) fn segment_path(
    prefix: &str,
    table: &str,
    history_seq: u64,
    row_fingerprint: u64,
) -> String {
    format!(
        "{}{}.{:016x}.axcol",
        segment_prefix(prefix, table),
        history_seq,
        row_fingerprint
    )
}

/// Rejects decoded manifest segment paths that could escape this table's sidecar namespace.
pub(crate) fn validate_segment_path(
    segment_file: &str,
    prefix: &str,
    table: &str,
) -> HybridResult<()> {
    let expected_prefix = segment_prefix(prefix, table);
    if !segment_file.starts_with(&expected_prefix)
        || !segment_file.ends_with(".axcol")
        || segment_file.contains('/')
        || segment_file.contains('\\')
        || segment_file.contains("..")
    {
        return Err(HybridError::ManifestCorrupt(
            "manifest segment path is outside the table sidecar namespace".to_string(),
        ));
    }
    Ok(())
}

/// CRC over the row-shape-bearing parts of a table schema (columns + primary-key position).
pub(crate) fn schema_crc(schema: &TableSchema) -> u32 {
    let mut buf = Vec::with_capacity(16 + schema.columns.len() * 24);
    buf.extend_from_slice(&(schema.pk_idx as u32).to_le_bytes());
    buf.extend_from_slice(&(schema.columns.len() as u32).to_le_bytes());
    for col in &schema.columns {
        put_str(&mut buf, &col.name);
        buf.push(col.col_type.to_tag());
    }
    crc32c(&buf)
}

fn feed_bytes(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= b as u64;
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

/// FNV-1a state after streaming canonical row codec bytes in scan order (chainable).
pub(crate) fn rows_hash_state(rows: &[Vec<Value>]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for row in rows {
        let encoded = codec::encode_row(row);
        feed_bytes(&mut hash, &encoded);
    }
    hash
}

pub(crate) fn extend_rows_hash_state(mut state: u64, rows: &[Vec<Value>]) -> u64 {
    for row in rows {
        let encoded = codec::encode_row(row);
        feed_bytes(&mut state, &encoded);
    }
    state
}

pub(crate) fn finish_row_fingerprint(mut state: u64, row_count: u64) -> u64 {
    feed_bytes(&mut state, &row_count.to_le_bytes());
    state
}

/// FNV-1a 64 over canonical row codec bytes in scan order, with the row count suffix.
pub fn fingerprint_rows(rows: &[Vec<Value>]) -> u64 {
    finish_row_fingerprint(rows_hash_state(rows), rows.len() as u64)
}

/// Legacy v1 fingerprint layout (row count prefix, then rows) for reading old manifests.
pub(crate) fn fingerprint_rows_v1(rows: &[Vec<Value>]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    feed_bytes(&mut hash, &(rows.len() as u64).to_le_bytes());
    for row in rows {
        let encoded = codec::encode_row(row);
        feed_bytes(&mut hash, &encoded);
    }
    hash
}

pub(crate) fn validate_zone_maps(
    zones: &[ColumnZoneMap],
    row_count: u64,
    columns: &[(String, ColumnType)],
) -> Result<(), String> {
    if zones.len() != columns.len() {
        return Err("zone map column count does not match schema".to_string());
    }
    for (zone, (name, col_type)) in zones.iter().zip(columns) {
        if zone.null_count > row_count {
            return Err(format!(
                "column {name} null_count {} exceeds row count {row_count}",
                zone.null_count
            ));
        }
        match (&zone.min, &zone.max) {
            (None, None) => {
                if zone.null_count < row_count {
                    return Err(format!("column {name} has non-null rows but no min/max"));
                }
            }
            (Some(min), Some(max)) => {
                if zone.null_count == row_count {
                    return Err(format!(
                        "column {name} has all-null rows but min/max present"
                    ));
                }
                if min.is_null()
                    || max.is_null()
                    || !min.matches_type(*col_type)
                    || !max.matches_type(*col_type)
                {
                    return Err(format!("column {name} min/max type mismatch"));
                }
                if cmp_value(min, max) == Ordering::Greater {
                    return Err(format!("column {name} min > max"));
                }
            }
            _ => {
                return Err(format!("column {name} min/max presence mismatch"));
            }
        }
    }
    Ok(())
}

pub(crate) fn compute_zone_maps(batch: &ColumnBatch) -> Vec<ColumnZoneMap> {
    let mut out = Vec::with_capacity(batch.columns.len());
    for col_idx in 0..batch.columns.len() {
        let mut min: Option<Value> = None;
        let mut max: Option<Value> = None;
        let mut null_count = 0u64;
        for row in 0..batch.num_rows {
            let value = batch.get_value(col_idx, row);
            if value.is_null() {
                null_count += 1;
                continue;
            }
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
        out.push(ColumnZoneMap {
            min,
            max,
            null_count,
        });
    }
    out
}

pub(crate) fn validate_rows_materializable(
    schema: &TableSchema,
    rows: &[Vec<Value>],
) -> HybridResult<()> {
    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != schema.columns.len() {
            return Err(HybridError::Schema(SchemaError::CorruptCatalog(format!(
                "table \"{}\" row {row_idx} has {} values, expected {}",
                schema.name,
                row.len(),
                schema.columns.len()
            ))));
        }
        for (value, col) in row.iter().zip(&schema.columns) {
            if !value.matches_type(col.col_type) {
                return Err(HybridError::Unsupported(format!(
                    "table \"{}\" column \"{}\" value {value:?} does not match {:?}",
                    schema.name, col.name, col.col_type
                )));
            }
        }
    }
    Ok(())
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn put_value(buf: &mut Vec<u8>, value: &Value) {
    let encoded = codec::encode_row(std::slice::from_ref(value));
    buf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
    buf.extend_from_slice(&encoded);
}

fn read_value(bytes: &[u8], pos: &mut usize) -> HybridResult<Value> {
    let len = read_u32(bytes, pos)? as usize;
    let raw = take(bytes, pos, len)?;
    let mut row = codec::decode_row(raw)
        .map_err(|err| HybridError::ManifestCorrupt(format!("invalid manifest value: {err}")))?;
    if row.len() != 1 {
        return Err(HybridError::ManifestCorrupt(
            "manifest value row must have one column".to_string(),
        ));
    }
    Ok(row.pop().unwrap())
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> HybridResult<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| HybridError::ManifestCorrupt("manifest offset overflow".to_string()))?;
    if end > bytes.len() {
        return Err(HybridError::ManifestCorrupt(
            "truncated manifest".to_string(),
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> HybridResult<u32> {
    Ok(u32::from_le_bytes(take(bytes, pos, 4)?.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> HybridResult<u64> {
    Ok(u64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap()))
}

fn read_str(bytes: &[u8], pos: &mut usize) -> HybridResult<String> {
    let len = read_u32(bytes, pos)? as usize;
    let raw = take(bytes, pos, len)?;
    String::from_utf8(raw.to_vec())
        .map_err(|_| HybridError::ManifestCorrupt("manifest string is not UTF-8".to_string()))
}
