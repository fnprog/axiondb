//! Immutable CRC32C-verified `.axcol` on-disk columnar segments with projection pushdown.
//!
//! Version 2 segments persist deterministic row-group (page) column stats and chunk byte
//! ranges. Version 1 segments remain fully readable (one implicit row group, no persisted
//! row-group stats); new writes always emit v2.

use std::cmp::Ordering;
use std::ops::Range;

use axion_hal::{crc32c, Environment, IoError, IoResult, StorageFile};
use axion_schema::codec;
use axion_schema::{cmp_value, ColumnType, Value};

use crate::array::{ColumnArray, ColumnBatch, NullBitmap};

const AXCOL_MAGIC: u32 = 0x4158_434C; // "AXCL"
const AXCOL_VERSION_V1: u32 = 1;
const AXCOL_VERSION_V2: u32 = 2;

/// Default rows per `.axcol` v2 row group (page).
pub const DEFAULT_AXCOL_ROW_GROUP_ROWS: usize = 1024;

/// Persisted min/max/null-count statistics for one column in one row group.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
    /// Encoded chunk byte length (v2); 0 for legacy v1 implicit groups.
    pub byte_len: usize,
}

/// Persisted statistics for one row group (page).
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupStats {
    pub row_count: usize,
    pub columns: Vec<ColumnStats>,
}

/// Segment-level view returned without decoding column data.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentStats {
    pub version: u32,
    pub num_rows: usize,
    pub schema: Vec<(String, ColumnType)>,
    /// Present for v2 segments; `None` for legacy v1 segments.
    pub row_groups: Option<Vec<RowGroupStats>>,
}

fn invalid(msg: impl Into<String>) -> IoError {
    IoError::InvalidInput(msg.into())
}

fn encode_column_payload(col: &ColumnArray) -> Vec<u8> {
    let mut out = Vec::new();
    let validity = col.validity().as_bytes();
    out.extend_from_slice(&(validity.len() as u32).to_le_bytes());
    out.extend_from_slice(validity);

    match col {
        ColumnArray::Int64 { values, .. } => {
            out.reserve(values.len() * 8);
            for &v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Float64 { values, .. } => {
            out.reserve(values.len() * 8);
            for &v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Bool { values, .. } => {
            out.reserve(values.len());
            for &v in values {
                out.push(u8::from(v));
            }
        }
        ColumnArray::Utf8 { offsets, data, .. } | ColumnArray::Binary { offsets, data, .. } => {
            out.reserve(offsets.len() * 4 + 4 + data.len());
            for &off in offsets {
                out.extend_from_slice(&off.to_le_bytes());
            }
            out.extend_from_slice(&(data.len() as u32).to_le_bytes());
            out.extend_from_slice(data);
        }
        ColumnArray::Date32 { values, .. } => {
            out.reserve(values.len() * 4);
            for &v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Timestamp64 { values, .. } => {
            out.reserve(values.len() * 8);
            for &v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
    out
}

fn decode_column_payload(
    col_type: ColumnType,
    num_rows: usize,
    slice: &[u8],
) -> IoResult<ColumnArray> {
    let mut pos = 0usize;
    let val_len = read_u32(slice, &mut pos)? as usize;
    let expected_val_len = num_rows.div_ceil(8);
    if val_len != expected_val_len {
        return Err(invalid(format!(
            "invalid .axcol validity length {val_len}, expected {expected_val_len}"
        )));
    }
    let val_bytes = take(slice, &mut pos, val_len)?.to_vec();
    let validity = NullBitmap::from_bytes(val_bytes, num_rows)?;

    let arr = match col_type {
        ColumnType::Int => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = take(slice, &mut pos, 8)?;
                values.push(i64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Int64 { values, validity }
        }
        ColumnType::Float => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = take(slice, &mut pos, 8)?;
                values.push(f64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Float64 { values, validity }
        }
        ColumnType::Bool => {
            let raw = take(slice, &mut pos, num_rows)?;
            let mut values = Vec::with_capacity(num_rows);
            for &b in raw {
                match b {
                    0 => values.push(false),
                    1 => values.push(true),
                    other => return Err(invalid(format!("invalid bool byte {other} in .axcol"))),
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
            let mut offsets = Vec::with_capacity(num_rows + 1);
            for _ in 0..=num_rows {
                offsets.push(read_u32(slice, &mut pos)?);
            }
            let data_len = read_u32(slice, &mut pos)? as usize;
            let data = take(slice, &mut pos, data_len)?.to_vec();
            if offsets.first() != Some(&0)
                || offsets.last() != Some(&(data.len() as u32))
                || offsets.windows(2).any(|pair| pair[0] > pair[1])
            {
                return Err(invalid(
                    "invalid string/binary offsets in .axcol column payload",
                ));
            }
            let utf8 = matches!(
                col_type,
                ColumnType::Text
                    | ColumnType::Jsonb
                    | ColumnType::Uuid
                    | ColumnType::Array
                    | ColumnType::Inet
            );
            if utf8 && std::str::from_utf8(&data).is_err() {
                return Err(invalid("invalid UTF-8 in .axcol text column"));
            }
            if utf8 {
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            } else {
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            }
        }
        ColumnType::Date => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = take(slice, &mut pos, 4)?;
                values.push(i32::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Date32 { values, validity }
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = take(slice, &mut pos, 8)?;
                values.push(i64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Timestamp64 { values, validity }
        }
    };

    if pos != slice.len() {
        return Err(invalid("trailing bytes in .axcol column payload"));
    }
    Ok(arr)
}

fn empty_column(ty: ColumnType) -> ColumnArray {
    let validity = NullBitmap::new_empty();
    match ty {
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
    }
}

fn concat_columns(cols: &[ColumnArray]) -> IoResult<ColumnArray> {
    let first = cols
        .first()
        .ok_or_else(|| invalid("empty .axcol column parts"))?;
    let mut validity = NullBitmap::new_empty();
    for col in cols {
        if col.col_type() != first.col_type() {
            // Text-like columns all decode as Utf8; treat matching variants only.
            let compatible = matches!(
                (col, first),
                (ColumnArray::Utf8 { .. }, ColumnArray::Utf8 { .. })
                    | (ColumnArray::Binary { .. }, ColumnArray::Binary { .. })
            );
            if !compatible {
                return Err(invalid(
                    "column type mismatch while concatenating .axcol row groups",
                ));
            }
        }
        for i in 0..col.len() {
            validity.push(col.validity().is_valid(i));
        }
    }
    let out =
        match first {
            ColumnArray::Int64 { .. } => {
                let mut values = Vec::new();
                for col in cols {
                    if let ColumnArray::Int64 { values: v, .. } = col {
                        values.extend_from_slice(v);
                    }
                }
                ColumnArray::Int64 { values, validity }
            }
            ColumnArray::Float64 { .. } => {
                let mut values = Vec::new();
                for col in cols {
                    if let ColumnArray::Float64 { values: v, .. } = col {
                        values.extend_from_slice(v);
                    }
                }
                ColumnArray::Float64 { values, validity }
            }
            ColumnArray::Bool { .. } => {
                let mut values = Vec::new();
                for col in cols {
                    if let ColumnArray::Bool { values: v, .. } = col {
                        values.extend_from_slice(v);
                    }
                }
                ColumnArray::Bool { values, validity }
            }
            ColumnArray::Date32 { .. } => {
                let mut values = Vec::new();
                for col in cols {
                    if let ColumnArray::Date32 { values: v, .. } = col {
                        values.extend_from_slice(v);
                    }
                }
                ColumnArray::Date32 { values, validity }
            }
            ColumnArray::Timestamp64 { .. } => {
                let mut values = Vec::new();
                for col in cols {
                    if let ColumnArray::Timestamp64 { values: v, .. } = col {
                        values.extend_from_slice(v);
                    }
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            ColumnArray::Utf8 { .. } | ColumnArray::Binary { .. } => {
                let is_utf8 = matches!(first, ColumnArray::Utf8 { .. });
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for col in cols {
                    let (src_offsets, src_data) = match col {
                        ColumnArray::Utf8 { offsets, data, .. }
                        | ColumnArray::Binary { offsets, data, .. } => (offsets, data),
                        _ => return Err(invalid("mixed column types in .axcol concat")),
                    };
                    let base = data.len();
                    for pair in src_offsets.windows(2) {
                        let start = base + pair[0] as usize;
                        let end = base + pair[1] as usize;
                        if end < start || end > base + src_data.len() {
                            return Err(invalid(
                                "invalid string/binary offsets during .axcol concat",
                            ));
                        }
                        offsets.push(u32::try_from(end).map_err(|_| {
                            invalid("concatenated .axcol column exceeds u32 offsets")
                        })?);
                    }
                    data.extend_from_slice(src_data);
                }
                if is_utf8 {
                    ColumnArray::Utf8 {
                        offsets,
                        data,
                        validity,
                    }
                } else {
                    ColumnArray::Binary {
                        offsets,
                        data,
                        validity,
                    }
                }
            }
        };
    Ok(out)
}

fn compute_stats(batch: &ColumnBatch, col_idx: usize, start: usize, end: usize) -> ColumnStats {
    let mut min: Option<Value> = None;
    let mut max: Option<Value> = None;
    let mut null_count = 0u64;
    for row in start..end {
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
    ColumnStats {
        min,
        max,
        null_count,
        byte_len: 0,
    }
}

/// Computes deterministic per-row-group column stats for a batch without encoding it.
pub fn row_group_stats_for_batch(batch: &ColumnBatch, row_group_rows: usize) -> Vec<RowGroupStats> {
    let step = row_group_rows.max(1);
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < batch.num_rows {
        let end = (start + step).min(batch.num_rows);
        let columns = (0..batch.columns.len())
            .map(|col| compute_stats(batch, col, start, end))
            .collect();
        out.push(RowGroupStats {
            row_count: end - start,
            columns,
        });
        start = end;
    }
    out
}

fn encode_value(value: &Value) -> Vec<u8> {
    codec::encode_row(std::slice::from_ref(value))
}

fn decode_value(bytes: &[u8]) -> IoResult<Value> {
    let mut row =
        codec::decode_row(bytes).map_err(|e| invalid(format!("invalid .axcol stat value: {e}")))?;
    if row.len() != 1 {
        return Err(invalid("invalid .axcol stat value row width"));
    }
    Ok(row.remove(0))
}

fn put_opt_value(buf: &mut Vec<u8>, value: &Option<Value>) {
    match value {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            let encoded = encode_value(v);
            buf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
            buf.extend_from_slice(&encoded);
        }
    }
}

fn validate_column_stats(
    stats: &ColumnStats,
    row_count: usize,
    schema_col: &(String, ColumnType),
) -> IoResult<()> {
    let (name, ty) = schema_col;
    if stats.null_count > row_count as u64 {
        return Err(invalid(format!(
            ".axcol column {name} null_count {} exceeds row group row count {row_count}",
            stats.null_count
        )));
    }
    let has_non_null = stats.null_count < row_count as u64;
    match (&stats.min, &stats.max) {
        (None, None) => {
            if has_non_null {
                return Err(invalid(format!(
                    ".axcol column {name} has non-null rows but no persisted min/max"
                )));
            }
        }
        (Some(min), Some(max)) => {
            if !has_non_null {
                return Err(invalid(format!(
                    ".axcol column {name} has all-null rows but persisted min/max"
                )));
            }
            if min.is_null() || max.is_null() {
                return Err(invalid(format!(
                    ".axcol column {name} persisted min/max is NULL"
                )));
            }
            if !min.matches_type(*ty) || !max.matches_type(*ty) {
                return Err(invalid(format!(
                    ".axcol column {name} persisted min/max type mismatch for {ty:?}"
                )));
            }
            if cmp_value(min, max) == Ordering::Greater {
                return Err(invalid(format!(".axcol column {name} persisted min > max")));
            }
        }
        _ => {
            return Err(invalid(format!(
                ".axcol column {name} persisted min/max presence mismatch"
            )))
        }
    }
    Ok(())
}

fn decoded_value_for_type(col: &ColumnArray, row: usize, ty: ColumnType) -> IoResult<Value> {
    let value = col.get_value(row);
    match ty {
        ColumnType::TimestampTz => Ok(match value {
            Value::Timestamp(v) => Value::TimestampTz(v),
            other => other,
        }),
        ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            match value {
                Value::Text(s) => Value::Text(s).coerce_for_column(ty).map_err(|e| {
                    invalid(format!(".axcol text does not match {ty:?} stats type: {e}"))
                }),
                other => Ok(other),
            }
        }
        _ => Ok(value),
    }
}

fn validate_decoded_stats(
    stat: &ColumnStats,
    col: &ColumnArray,
    ty: ColumnType,
    column_name: &str,
) -> IoResult<()> {
    let mut null_count = 0u64;
    for row in 0..col.len() {
        if col.is_null(row) {
            null_count += 1;
        }
    }
    if null_count != stat.null_count {
        return Err(invalid(format!(
            ".axcol column {column_name} persisted null_count {} != decoded {null_count}",
            stat.null_count
        )));
    }
    if ty == ColumnType::Array {
        // Array values are encoded as text and may lose element subtypes; only null counts
        // are cross-checked (same policy as the lakehouse segment codec).
        return Ok(());
    }
    let mut min: Option<Value> = None;
    let mut max: Option<Value> = None;
    for row in 0..col.len() {
        if col.is_null(row) {
            continue;
        }
        let value = decoded_value_for_type(col, row, ty)?;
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
    let bound_eq = |a: &Option<Value>, b: &Option<Value>| match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => cmp_value(x, y) == Ordering::Equal,
        _ => false,
    };
    if !bound_eq(&stat.min, &min) || !bound_eq(&stat.max, &max) {
        return Err(invalid(format!(
            ".axcol column {column_name} persisted min/max ({:?}, {:?}) != decoded ({min:?}, {max:?})",
            stat.min, stat.max
        )));
    }
    Ok(())
}

/// Parsed `.axcol` segment metadata plus payload ranges; decoding is on demand per row group.
pub struct SegmentReader<'a> {
    body: &'a [u8],
    version: u32,
    num_rows: usize,
    schema: Vec<(String, ColumnType)>,
    row_group_rows: Vec<usize>,
    ranges: Vec<Vec<Range<usize>>>,
    row_group_stats: Option<Vec<RowGroupStats>>,
}

impl<'a> SegmentReader<'a> {
    /// Verifies the segment CRC/framing and parses metadata and persisted row-group stats.
    pub fn open(bytes: &'a [u8]) -> IoResult<Self> {
        if bytes.len() < 12 {
            return Err(invalid(".axcol segment too small"));
        }
        let body_end = bytes.len() - 4;
        let stored_crc = u32::from_le_bytes(bytes[body_end..].try_into().unwrap());
        if crc32c(&bytes[..body_end]) != stored_crc {
            return Err(invalid(".axcol segment CRC32C mismatch"));
        }
        let body = &bytes[..body_end];
        let mut pos = 0usize;
        let magic = read_u32(body, &mut pos)?;
        let version = read_u32(body, &mut pos)?;
        if magic != AXCOL_MAGIC || (version != AXCOL_VERSION_V1 && version != AXCOL_VERSION_V2) {
            return Err(invalid("invalid .axcol magic or version"));
        }
        let num_rows_u64 = read_u64(body, &mut pos)?;
        let num_rows =
            usize::try_from(num_rows_u64).map_err(|_| invalid(".axcol row count overflow"))?;
        let num_cols = read_u32(body, &mut pos)? as usize;
        if num_cols > 4096 {
            return Err(invalid(".axcol column count is implausible"));
        }

        if version == AXCOL_VERSION_V1 {
            let mut schema = Vec::with_capacity(num_cols);
            let mut ranges = Vec::with_capacity(num_cols);
            for _ in 0..num_cols {
                let name_len = read_u32(body, &mut pos)? as usize;
                let name_raw = take(body, &mut pos, name_len)?;
                let name = String::from_utf8(name_raw.to_vec())
                    .map_err(|e| invalid(format!("invalid .axcol column UTF-8: {e}")))?;
                let tag = take(body, &mut pos, 1)?[0];
                let ty = ColumnType::from_tag(tag).map_err(|e| invalid(e.to_string()))?;
                if schema
                    .iter()
                    .any(|(existing, _): &(String, ColumnType)| *existing == name)
                {
                    return Err(invalid(format!("duplicate .axcol column {name}")));
                }
                let offset = read_u64(body, &mut pos)?;
                let len = read_u64(body, &mut pos)?;
                let start = usize::try_from(offset)
                    .map_err(|_| invalid(".axcol column offset too large"))?;
                let len_usize =
                    usize::try_from(len).map_err(|_| invalid(".axcol column length too large"))?;
                let end = start
                    .checked_add(len_usize)
                    .ok_or_else(|| invalid(".axcol column offset overflow"))?;
                if end > body.len() {
                    return Err(invalid(".axcol column data out of bounds"));
                }
                schema.push((name, ty));
                ranges.push(start..end);
            }
            let row_group_rows = if num_rows == 0 {
                Vec::new()
            } else {
                vec![num_rows]
            };
            let group_ranges = if num_rows == 0 {
                Vec::new()
            } else {
                vec![ranges]
            };
            return Ok(Self {
                body,
                version,
                num_rows,
                schema,
                row_group_rows,
                ranges: group_ranges,
                row_group_stats: None,
            });
        }

        let mut schema = Vec::with_capacity(num_cols);
        for _ in 0..num_cols {
            let name_len = read_u32(body, &mut pos)? as usize;
            let name_raw = take(body, &mut pos, name_len)?;
            let name = String::from_utf8(name_raw.to_vec())
                .map_err(|e| invalid(format!("invalid .axcol column UTF-8: {e}")))?;
            let tag = take(body, &mut pos, 1)?[0];
            let ty = ColumnType::from_tag(tag).map_err(|e| invalid(e.to_string()))?;
            if schema
                .iter()
                .any(|(existing, _): &(String, ColumnType)| *existing == name)
            {
                return Err(invalid(format!("duplicate .axcol column {name}")));
            }
            schema.push((name, ty));
        }
        let num_groups = read_u32(body, &mut pos)? as usize;
        if num_groups > 1_000_000 {
            return Err(invalid(".axcol row group count is implausible"));
        }
        if num_rows == 0 {
            if num_groups != 0 {
                return Err(invalid("empty .axcol segment must have zero row groups"));
            }
        } else if num_groups == 0 {
            return Err(invalid("non-empty .axcol segment has zero row groups"));
        }
        let mut row_group_rows = Vec::with_capacity(num_groups.min(1024));
        let mut sum_rows = 0usize;
        for _ in 0..num_groups {
            let count_u64 = read_u64(body, &mut pos)?;
            let count = usize::try_from(count_u64)
                .map_err(|_| invalid(".axcol row group row count overflow"))?;
            if count == 0 {
                return Err(invalid("empty row group in non-empty .axcol segment"));
            }
            sum_rows = sum_rows
                .checked_add(count)
                .ok_or_else(|| invalid(".axcol row group row count overflow"))?;
            row_group_rows.push(count);
        }
        if sum_rows != num_rows {
            return Err(invalid(format!(
                ".axcol row group row counts sum to {sum_rows}, expected {num_rows}"
            )));
        }
        let dir_count = num_groups
            .checked_mul(num_cols)
            .ok_or_else(|| invalid(".axcol directory overflow"))?;
        let mut dir = Vec::with_capacity(dir_count.min(4096));
        for _ in 0..dir_count {
            let offset = read_u64(body, &mut pos)?;
            let len = read_u64(body, &mut pos)?;
            dir.push((offset, len));
        }
        let mut stats_groups = Vec::with_capacity(num_groups);
        for group_idx in 0..num_groups {
            let row_count = row_group_rows[group_idx];
            let mut cols = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                let null_count = read_u64(body, &mut pos)?;
                let min = match take(body, &mut pos, 1)?[0] {
                    0 => None,
                    1 => {
                        let len = read_u32(body, &mut pos)? as usize;
                        Some(decode_value(take(body, &mut pos, len)?)?)
                    }
                    _ => return Err(invalid("invalid .axcol stat min flag")),
                };
                let max = match take(body, &mut pos, 1)?[0] {
                    0 => None,
                    1 => {
                        let len = read_u32(body, &mut pos)? as usize;
                        Some(decode_value(take(body, &mut pos, len)?)?)
                    }
                    _ => return Err(invalid("invalid .axcol stat max flag")),
                };
                let byte_len = usize::try_from(dir[group_idx * num_cols + col_idx].1)
                    .map_err(|_| invalid(".axcol chunk length overflow"))?;
                let stat = ColumnStats {
                    min,
                    max,
                    null_count,
                    byte_len,
                };
                validate_column_stats(&stat, row_count, &schema[col_idx])?;
                cols.push(stat);
            }
            stats_groups.push(RowGroupStats {
                row_count,
                columns: cols,
            });
        }
        let data_start = pos;
        let mut ranges = Vec::with_capacity(num_groups);
        let mut expected = 0u64;
        for group_idx in 0..num_groups {
            let mut group_ranges = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                let (offset, len) = dir[group_idx * num_cols + col_idx];
                if offset != expected {
                    return Err(invalid("non-contiguous .axcol chunk directory"));
                }
                let rel_start = usize::try_from(offset)
                    .map_err(|_| invalid(".axcol segment offset overflow"))?;
                let rel_end_u64 = offset
                    .checked_add(len)
                    .ok_or_else(|| invalid(".axcol segment range overflow"))?;
                let rel_end = usize::try_from(rel_end_u64)
                    .map_err(|_| invalid(".axcol segment range overflow"))?;
                let start = data_start
                    .checked_add(rel_start)
                    .ok_or_else(|| invalid(".axcol segment offset overflow"))?;
                let end = data_start
                    .checked_add(rel_end)
                    .ok_or_else(|| invalid(".axcol segment offset overflow"))?;
                if end > body.len() {
                    return Err(invalid(".axcol chunk extends past segment end"));
                }
                group_ranges.push(start..end);
                expected = rel_end_u64;
            }
            ranges.push(group_ranges);
        }
        let expected_end = data_start
            .checked_add(
                usize::try_from(expected).map_err(|_| invalid(".axcol data length overflow"))?,
            )
            .ok_or_else(|| invalid(".axcol data length overflow"))?;
        if expected_end != body.len() {
            return Err(invalid("trailing bytes or truncated .axcol chunks"));
        }
        Ok(Self {
            body,
            version,
            num_rows,
            schema,
            row_group_rows,
            ranges,
            row_group_stats: Some(stats_groups),
        })
    }

    pub fn version(&self) -> u32 {
        self.version
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub fn schema(&self) -> &[(String, ColumnType)] {
        &self.schema
    }

    pub fn row_group_stats(&self) -> Option<&[RowGroupStats]> {
        self.row_group_stats.as_deref()
    }

    pub fn row_group_count(&self) -> usize {
        self.row_group_rows.len()
    }

    pub fn row_group_row_count(&self, group_idx: usize) -> IoResult<usize> {
        self.row_group_rows
            .get(group_idx)
            .copied()
            .ok_or_else(|| invalid(format!("row group index {group_idx} out of bounds")))
    }

    /// Decodes only requested columns (in requested order) from one row group.
    pub fn decode_row_group_projected(
        &self,
        group_idx: usize,
        wanted: &[String],
    ) -> IoResult<ColumnBatch> {
        let row_count = self.row_group_row_count(group_idx)?;
        let mut schema = Vec::with_capacity(wanted.len());
        let mut columns = Vec::with_capacity(wanted.len());
        for name in wanted {
            let col_idx = self
                .schema
                .iter()
                .position(|(n, _)| n == name)
                .ok_or_else(|| invalid(format!("column '{name}' not in .axcol segment")))?;
            let (_, ty) = self.schema[col_idx];
            let range = self.ranges[group_idx][col_idx].clone();
            let arr = decode_column_payload(ty, row_count, &self.body[range])?;
            if let Some(groups) = &self.row_group_stats {
                validate_decoded_stats(
                    &groups[group_idx].columns[col_idx],
                    &arr,
                    ty,
                    &self.schema[col_idx].0,
                )?;
            }
            schema.push(self.schema[col_idx].clone());
            columns.push(arr);
        }
        Ok(ColumnBatch::new(schema, columns, row_count))
    }

    pub fn decode_row_group(&self, group_idx: usize) -> IoResult<ColumnBatch> {
        let wanted: Vec<String> = self.schema.iter().map(|(n, _)| n.clone()).collect();
        self.decode_row_group_projected(group_idx, &wanted)
    }

    fn decode_all_projected(&self, wanted: &[String]) -> IoResult<ColumnBatch> {
        let mut out_schema = Vec::with_capacity(wanted.len());
        let mut out_columns = Vec::with_capacity(wanted.len());
        for name in wanted {
            let col_idx = self
                .schema
                .iter()
                .position(|(n, _)| n == name)
                .ok_or_else(|| invalid(format!("column '{name}' not in .axcol segment")))?;
            let (col_name, ty) = self.schema[col_idx].clone();
            out_schema.push((col_name.clone(), ty));
            if self.num_rows == 0 {
                out_columns.push(empty_column(ty));
                continue;
            }
            let mut parts = Vec::with_capacity(self.ranges.len());
            for group_idx in 0..self.ranges.len() {
                let row_count = self.row_group_rows[group_idx];
                let range = self.ranges[group_idx][col_idx].clone();
                let arr = decode_column_payload(ty, row_count, &self.body[range])?;
                if let Some(groups) = &self.row_group_stats {
                    validate_decoded_stats(
                        &groups[group_idx].columns[col_idx],
                        &arr,
                        ty,
                        &col_name,
                    )?;
                }
                parts.push(arr);
            }
            out_columns.push(concat_columns(&parts)?);
        }
        Ok(ColumnBatch::new(out_schema, out_columns, self.num_rows))
    }

    /// Decodes all columns across all row groups.
    pub fn decode_all(&self) -> IoResult<ColumnBatch> {
        let wanted: Vec<String> = self.schema.iter().map(|(n, _)| n.clone()).collect();
        self.decode_all_projected(&wanted)
    }

    /// Decodes only requested columns across all row groups.
    pub fn decode_all_projected_columns(&self, wanted: &[String]) -> IoResult<ColumnBatch> {
        self.decode_all_projected(wanted)
    }
}

fn write_bytes<E: Environment>(env: &mut E, path: &str, buf: &[u8]) -> IoResult<()> {
    let tmp_path = format!("{path}.tmp");
    {
        let mut f = env.open_file(&tmp_path)?;
        f.set_len(0)?;
        f.write_all_at(0, buf)?;
        f.sync_all()?;
    }
    env.rename_file(&tmp_path, path)?;
    Ok(())
}

/// Atomically writes a `ColumnBatch` as a CRC32C-checksummed `.axcol` v2 segment with
/// persisted row-group stats using the default row-group size.
pub fn write_segment<E: Environment>(env: &mut E, path: &str, batch: &ColumnBatch) -> IoResult<()> {
    write_segment_with_row_group_rows(env, path, batch, DEFAULT_AXCOL_ROW_GROUP_ROWS)
}

/// Atomically writes a `.axcol` v2 segment split into deterministic row groups.
pub fn write_segment_with_row_group_rows<E: Environment>(
    env: &mut E,
    path: &str,
    batch: &ColumnBatch,
    row_group_rows: usize,
) -> IoResult<()> {
    if row_group_rows == 0 {
        return Err(invalid("row group rows must be greater than zero"));
    }
    if batch.schema.len() != batch.columns.len() {
        return Err(invalid(".axcol schema/column count mismatch"));
    }
    let num_rows = batch.num_rows;
    let step = row_group_rows.max(1);
    let mut group_row_counts = Vec::new();
    let mut group_chunks: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut group_stats: Vec<Vec<ColumnStats>> = Vec::new();
    let mut start = 0usize;
    while start < num_rows {
        let end = (start + step).min(num_rows);
        let indices: Vec<usize> = (start..end).collect();
        let mut chunks = Vec::with_capacity(batch.columns.len());
        let mut stats = Vec::with_capacity(batch.columns.len());
        for col_idx in 0..batch.columns.len() {
            let part = batch.columns[col_idx].take(&indices)?;
            chunks.push(encode_column_payload(&part));
            let mut stat = compute_stats(batch, col_idx, start, end);
            stat.byte_len = chunks.last().unwrap().len();
            stats.push(stat);
        }
        group_row_counts.push(end - start);
        group_chunks.push(chunks);
        group_stats.push(stats);
        start = end;
    }

    let mut buf = Vec::new();
    buf.extend_from_slice(&AXCOL_MAGIC.to_le_bytes());
    buf.extend_from_slice(&AXCOL_VERSION_V2.to_le_bytes());
    buf.extend_from_slice(&(num_rows as u64).to_le_bytes());
    buf.extend_from_slice(&(batch.schema.len() as u32).to_le_bytes());
    for (name, ty) in &batch.schema {
        buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.push(ty.to_tag());
    }
    buf.extend_from_slice(&(group_row_counts.len() as u32).to_le_bytes());
    for count in &group_row_counts {
        buf.extend_from_slice(&(*count as u64).to_le_bytes());
    }
    let mut running = 0u64;
    for chunks in &group_chunks {
        for chunk in chunks {
            let len = chunk.len() as u64;
            buf.extend_from_slice(&running.to_le_bytes());
            buf.extend_from_slice(&len.to_le_bytes());
            running = running
                .checked_add(len)
                .ok_or_else(|| invalid(".axcol segment size overflow"))?;
        }
    }
    for stats in &group_stats {
        for stat in stats {
            buf.extend_from_slice(&stat.null_count.to_le_bytes());
            put_opt_value(&mut buf, &stat.min);
            put_opt_value(&mut buf, &stat.max);
        }
    }
    for chunks in &group_chunks {
        for chunk in chunks {
            buf.extend_from_slice(chunk);
        }
    }
    let crc = crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    write_bytes(env, path, &buf)
}

fn read_verified_bytes<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len < 12 {
        return Err(invalid(".axcol segment too small"));
    }
    let len_usize = usize::try_from(len).map_err(|_| invalid(".axcol segment too large"))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(0, &mut buf)?;
    Ok(buf)
}

/// Reads and verifies segment metadata/persisted row-group stats without decoding columns.
pub fn read_segment_stats<E: Environment>(env: &mut E, path: &str) -> IoResult<SegmentStats> {
    let bytes = read_verified_bytes(env, path)?;
    decode_segment_stats(&bytes)
}

/// Decodes and verifies `.axcol` metadata/persisted row-group stats from raw bytes.
pub fn decode_segment_stats(bytes: &[u8]) -> IoResult<SegmentStats> {
    let reader = SegmentReader::open(bytes)?;
    Ok(SegmentStats {
        version: reader.version(),
        num_rows: reader.num_rows(),
        schema: reader.schema().to_vec(),
        row_groups: reader.row_group_stats().map(|g| g.to_vec()),
    })
}

/// Reads and verifies all columns of an `.axcol` segment.
pub fn read_segment<E: Environment>(env: &mut E, path: &str) -> IoResult<ColumnBatch> {
    let bytes = read_verified_bytes(env, path)?;
    SegmentReader::open(&bytes)?.decode_all()
}

/// Reads and verifies an `.axcol` segment, decoding ONLY the requested columns (in requested
/// order) with projection pushdown.
pub fn read_segment_projected<E: Environment>(
    env: &mut E,
    path: &str,
    col_names: &[&str],
) -> IoResult<ColumnBatch> {
    let bytes = read_verified_bytes(env, path)?;
    let wanted: Vec<String> = col_names.iter().map(|s| s.to_string()).collect();
    SegmentReader::open(&bytes)?.decode_all_projected_columns(&wanted)
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> IoResult<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| invalid(".axcol read overflow"))?;
    if end > bytes.len() {
        return Err(IoError::UnexpectedEof);
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> IoResult<u32> {
    Ok(u32::from_le_bytes(take(bytes, pos, 4)?.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> IoResult<u64> {
    Ok(u64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap()))
}
