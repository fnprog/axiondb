//! Checksummed sidecar manifest and deterministic row/schema fingerprints.

use axion_hal::crc32c;
use axion_schema::{codec, ColumnType, SchemaError, TableSchema, Value};

use crate::error::{HybridError, HybridResult};

pub(crate) const MANIFEST_MAGIC: u32 = 0x4D48_5841; // "AXHM" little-endian
pub(crate) const MANIFEST_FORMAT_VERSION: u32 = 1;

/// Durable description of one table's materialized `.axcol` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionManifest {
    pub format_version: u32,
    pub table: String,
    pub table_id: u32,
    pub schema_crc: u32,
    pub history_seq: u64,
    pub row_count: u64,
    pub row_fingerprint: u64,
    pub built_at_ticks: u64,
    pub segment_file: String,
    pub segment_len: u64,
    pub segment_crc: u32,
    pub columns: Vec<(String, ColumnType)>,
}

impl ProjectionManifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            64 + self.table.len() + self.segment_file.len() + self.columns.len() * 24,
        );
        buf.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        buf.extend_from_slice(&self.format_version.to_le_bytes());
        put_str(&mut buf, &self.table);
        buf.extend_from_slice(&self.table_id.to_le_bytes());
        buf.extend_from_slice(&self.schema_crc.to_le_bytes());
        buf.extend_from_slice(&self.history_seq.to_le_bytes());
        buf.extend_from_slice(&self.row_count.to_le_bytes());
        buf.extend_from_slice(&self.row_fingerprint.to_le_bytes());
        buf.extend_from_slice(&self.built_at_ticks.to_le_bytes());
        put_str(&mut buf, &self.segment_file);
        buf.extend_from_slice(&self.segment_len.to_le_bytes());
        buf.extend_from_slice(&self.segment_crc.to_le_bytes());
        buf.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for (name, col_type) in &self.columns {
            put_str(&mut buf, name);
            buf.push(col_type.to_tag());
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
        if format_version != MANIFEST_FORMAT_VERSION {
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
        let segment_file = read_str(&bytes[..body_end], &mut pos)?;
        let segment_len = read_u64(&bytes[..body_end], &mut pos)?;
        let segment_crc = read_u32(&bytes[..body_end], &mut pos)?;
        let num_columns = read_u32(&bytes[..body_end], &mut pos)? as usize;
        if num_columns == 0 || num_columns > 4096 {
            return Err(corrupt("invalid manifest column count"));
        }
        let mut columns = Vec::with_capacity(num_columns.min(256));
        for _ in 0..num_columns {
            let name = read_str(&bytes[..body_end], &mut pos)?;
            let tag = take(&bytes[..body_end], &mut pos, 1)?[0];
            let col_type = ColumnType::from_tag(tag).map_err(|_| {
                HybridError::ManifestCorrupt(format!("invalid column type tag {tag}"))
            })?;
            columns.push((name, col_type));
        }
        if pos != body_end {
            return Err(corrupt("trailing bytes in manifest"));
        }
        if table.is_empty() || segment_file.is_empty() {
            return Err(corrupt("empty manifest table or segment path"));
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
            segment_file,
            segment_len,
            segment_crc,
            columns,
        })
    }

    pub fn matches_columns(&self, columns: &[(String, ColumnType)]) -> bool {
        self.columns == columns
    }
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

/// FNV-1a 64 over canonical row codec bytes in scan order.
pub fn fingerprint_rows(rows: &[Vec<Value>]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    fn feed(hash: &mut u64, bytes: &[u8]) {
        for &b in bytes {
            *hash ^= b as u64;
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    feed(&mut hash, &(rows.len() as u64).to_le_bytes());
    for row in rows {
        let encoded = codec::encode_row(row);
        feed(&mut hash, &encoded);
    }
    hash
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
