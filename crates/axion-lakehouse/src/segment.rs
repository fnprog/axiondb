//! Deterministic CRC32C-framed columnar segment bytes built on `axion-columnar` primitives.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Range;

use axion_columnar::{ColumnArray, ColumnBatch, NullBitmap};
use axion_schema::{cmp_value, ColumnType, Value};

use crate::error::LakehouseError;
use crate::manifest::ColumnSpec;
use crate::wire::{append_crc, put_opt_value, put_str, split_crc, Reader};

const SEGMENT_MAGIC: &[u8; 4] = b"AXLS";
const SEGMENT_VERSION_V1: u8 = 1;
const SEGMENT_VERSION_V2: u8 = 2;
/// Default rows per encoded row group (page) for v2 segments.
pub const DEFAULT_SEGMENT_ROW_GROUP_ROWS: usize = 1024;

fn validity_for(
    rows: &[Vec<Value>],
    col_idx: usize,
    is_null: impl Fn(&Value) -> bool,
) -> NullBitmap {
    let mut validity = NullBitmap::new_empty();
    for row in rows {
        validity.push(!is_null(&row[col_idx]));
    }
    validity
}

/// Builds a `ColumnBatch` from typed rows, validating column count and value types.
pub fn batch_from_rows(
    schema: &[(String, ColumnType)],
    rows: &[Vec<Value>],
) -> Result<ColumnBatch, LakehouseError> {
    let mut columns = Vec::with_capacity(schema.len());
    for (col_idx, (name, ty)) in schema.iter().enumerate() {
        for row in rows {
            if row.len() != schema.len() {
                return Err(LakehouseError::InvalidInput(format!(
                    "row has {} values, schema has {}",
                    row.len(),
                    schema.len()
                )));
            }
            if !row[col_idx].matches_type(*ty) {
                return Err(LakehouseError::Schema(format!(
                    "value {:?} does not match column {name} type {ty:?}",
                    row[col_idx]
                )));
            }
        }
        let validity = validity_for(rows, col_idx, Value::is_null);
        let arr = match ty {
            ColumnType::Int => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::Int(v) => *v,
                        _ => 0,
                    });
                }
                ColumnArray::Int64 { values, validity }
            }
            ColumnType::Float => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::Float(v) => *v,
                        _ => 0.0,
                    });
                }
                ColumnArray::Float64 { values, validity }
            }
            ColumnType::Bool => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::Bool(v) => *v,
                        _ => false,
                    });
                }
                ColumnArray::Bool { values, validity }
            }
            ColumnType::Text => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    if let Value::Text(s) = &row[col_idx] {
                        data.extend_from_slice(s.as_bytes());
                    }
                    let off = u32::try_from(data.len()).map_err(|_| {
                        LakehouseError::InvalidInput("text column exceeds u32 offsets".to_string())
                    })?;
                    offsets.push(off);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Jsonb => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    if let Value::Jsonb(v) = &row[col_idx] {
                        data.extend_from_slice(v.to_json_string().as_bytes());
                    }
                    let off = u32::try_from(data.len()).map_err(|_| {
                        LakehouseError::InvalidInput("jsonb column exceeds u32 offsets".to_string())
                    })?;
                    offsets.push(off);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Blob => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    if let Value::Blob(b) = &row[col_idx] {
                        data.extend_from_slice(b);
                    }
                    let off = u32::try_from(data.len()).map_err(|_| {
                        LakehouseError::InvalidInput("blob column exceeds u32 offsets".to_string())
                    })?;
                    offsets.push(off);
                }
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Date => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::Date(v) => *v,
                        _ => 0,
                    });
                }
                ColumnArray::Date32 { values, validity }
            }
            ColumnType::Timestamp => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::Timestamp(v) => *v,
                        _ => 0,
                    });
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            ColumnType::TimestampTz => {
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    values.push(match &row[col_idx] {
                        Value::TimestampTz(v) => *v,
                        _ => 0,
                    });
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for row in rows {
                    match &row[col_idx] {
                        Value::Uuid(bytes) => {
                            data.extend_from_slice(axion_schema::format_uuid(bytes).as_bytes());
                        }
                        Value::Array(items) => {
                            data.extend_from_slice(axion_schema::format_array(items).as_bytes());
                        }
                        Value::Inet(addr) => {
                            data.extend_from_slice(axion_schema::format_inet(addr).as_bytes());
                        }
                        _ => {}
                    }
                    let off = u32::try_from(data.len()).map_err(|_| {
                        LakehouseError::InvalidInput("uuid column exceeds u32 offsets".to_string())
                    })?;
                    offsets.push(off);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
        };
        columns.push(arr);
    }
    Ok(ColumnBatch::new(schema.to_vec(), columns, rows.len()))
}

/// Converts a `ColumnBatch` into row-major typed values.
pub fn rows_from_batch(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    (0..batch.num_rows)
        .map(|row| batch.columns.iter().map(|col| col.get_value(row)).collect())
        .collect()
}

fn encode_column(col: &ColumnArray) -> Vec<u8> {
    let mut out = Vec::new();
    let validity = col.validity().as_bytes();
    out.extend_from_slice(&(validity.len() as u32).to_le_bytes());
    out.extend_from_slice(validity);
    match col {
        ColumnArray::Int64 { values, .. } => {
            for v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Float64 { values, .. } => {
            for v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Bool { values, .. } => {
            for v in values {
                out.push(u8::from(*v));
            }
        }
        ColumnArray::Utf8 { offsets, data, .. } | ColumnArray::Binary { offsets, data, .. } => {
            for off in offsets {
                out.extend_from_slice(&off.to_le_bytes());
            }
            out.extend_from_slice(&(data.len() as u32).to_le_bytes());
            out.extend_from_slice(data);
        }
        ColumnArray::Date32 { values, .. } => {
            for v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        ColumnArray::Timestamp64 { values, .. } => {
            for v in values {
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
    out
}

fn decode_column(
    ty: ColumnType,
    num_rows: usize,
    bytes: &[u8],
) -> Result<ColumnArray, LakehouseError> {
    let mut reader = Reader::new(bytes);
    let validity_len = reader.u32()? as usize;
    let expected_validity_len = num_rows.div_ceil(8);
    if validity_len != expected_validity_len {
        return Err(LakehouseError::Corrupt(format!(
            "validity bitmap length {validity_len}, expected {expected_validity_len}"
        )));
    }
    let validity_bytes = reader.take(validity_len)?.to_vec();
    let validity = NullBitmap::from_bytes(validity_bytes, num_rows)
        .map_err(|e| LakehouseError::Corrupt(e.to_string()))?;

    let arr = match ty {
        ColumnType::Int => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = reader.take(8)?;
                values.push(i64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Int64 { values, validity }
        }
        ColumnType::Float => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = reader.take(8)?;
                values.push(f64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Float64 { values, validity }
        }
        ColumnType::Bool => {
            let raw = reader.take(num_rows)?;
            let mut values = Vec::with_capacity(num_rows);
            for &b in raw {
                match b {
                    0 => values.push(false),
                    1 => values.push(true),
                    other => {
                        return Err(LakehouseError::Corrupt(format!(
                            "invalid bool byte {other}"
                        )))
                    }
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
                offsets.push(reader.u32()?);
            }
            let data_len = reader.u32()? as usize;
            let data = reader.take(data_len)?.to_vec();
            if offsets.first() != Some(&0)
                || offsets.last() != Some(&(data.len() as u32))
                || offsets.windows(2).any(|pair| pair[0] > pair[1])
            {
                return Err(LakehouseError::Corrupt(
                    "invalid string/binary offsets".to_string(),
                ));
            }
            if matches!(
                ty,
                ColumnType::Text
                    | ColumnType::Jsonb
                    | ColumnType::Uuid
                    | ColumnType::Array
                    | ColumnType::Inet
            ) && std::str::from_utf8(&data).is_err()
            {
                return Err(LakehouseError::Corrupt(
                    "invalid UTF-8 in text column".to_string(),
                ));
            }
            if matches!(
                ty,
                ColumnType::Text
                    | ColumnType::Jsonb
                    | ColumnType::Uuid
                    | ColumnType::Array
                    | ColumnType::Inet
            ) {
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
                let raw = reader.take(4)?;
                values.push(i32::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Date32 { values, validity }
        }
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            let mut values = Vec::with_capacity(num_rows);
            for _ in 0..num_rows {
                let raw = reader.take(8)?;
                values.push(i64::from_le_bytes(raw.try_into().unwrap()));
            }
            ColumnArray::Timestamp64 { values, validity }
        }
    };
    reader.finish()?;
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

fn concat_columns(cols: &[ColumnArray]) -> Result<ColumnArray, LakehouseError> {
    let first = cols
        .first()
        .ok_or_else(|| LakehouseError::Corrupt("empty column parts".to_string()))?;
    let mut validity = NullBitmap::new_empty();
    for col in cols {
        if col.col_type() != first.col_type() {
            return Err(LakehouseError::Corrupt(
                "column type mismatch while concatenating row groups".to_string(),
            ));
        }
        for i in 0..col.len() {
            validity.push(col.validity().is_valid(i));
        }
    }
    let out = match first {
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
                    _ => unreachable!(),
                };
                let base = data.len();
                for pair in src_offsets.windows(2) {
                    let start = base + pair[0] as usize;
                    let end = base + pair[1] as usize;
                    if end < start || end > base + src_data.len() {
                        return Err(LakehouseError::Corrupt(
                            "invalid string/binary offsets during row-group concat".to_string(),
                        ));
                    }
                    offsets.push(u32::try_from(end).map_err(|_| {
                        LakehouseError::Corrupt(
                            "concatenated column exceeds u32 offsets".to_string(),
                        )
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

/// Persisted min/max/null-count statistics for one column in one row group.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
    /// Encoded chunk byte length (v2); 0 when unavailable (legacy v1).
    pub byte_len: usize,
}

/// Persisted statistics for one row group (page).
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupStats {
    pub row_count: usize,
    pub columns: Vec<ColumnStats>,
}

/// Segment-level view returned by [`segment_stats`] without decoding column data.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentStats {
    pub version: u8,
    pub num_rows: usize,
    pub schema: Vec<(String, ColumnType)>,
    /// Present for v2 segments; `None` for legacy v1 segments (stats not persisted).
    pub row_groups: Option<Vec<RowGroupStats>>,
}

fn compute_column_stats(values: &[Vec<Value>], col_idx: usize) -> ColumnStats {
    let mut min: Option<Value> = None;
    let mut max: Option<Value> = None;
    let mut null_count = 0u64;
    for row in values {
        let value = &row[col_idx];
        if value.is_null() {
            null_count += 1;
            continue;
        }
        if min
            .as_ref()
            .is_none_or(|cur| cmp_value(value, cur) == Ordering::Less)
        {
            min = Some(value.clone());
        }
        if max
            .as_ref()
            .is_none_or(|cur| cmp_value(value, cur) == Ordering::Greater)
        {
            max = Some(value.clone());
        }
    }
    ColumnStats {
        min,
        max,
        null_count,
        byte_len: 0,
    }
}

fn validate_column_stats(
    stats: &ColumnStats,
    row_count: usize,
    schema_col: &(String, ColumnType),
) -> Result<(), LakehouseError> {
    let (name, ty) = schema_col;
    if stats.null_count > row_count as u64 {
        return Err(LakehouseError::Corrupt(format!(
            "column {name} null_count {} exceeds row group row count {row_count}",
            stats.null_count
        )));
    }
    let has_non_null = stats.null_count < row_count as u64;
    match (&stats.min, &stats.max) {
        (None, None) => {
            if has_non_null {
                return Err(LakehouseError::Corrupt(format!(
                    "column {name} has non-null rows but no persisted min/max"
                )));
            }
        }
        (Some(min), Some(max)) => {
            if !has_non_null {
                return Err(LakehouseError::Corrupt(format!(
                    "column {name} has all-null rows but persisted min/max"
                )));
            }
            if min.is_null() || max.is_null() {
                return Err(LakehouseError::Corrupt(format!(
                    "column {name} persisted min/max is NULL"
                )));
            }
            if !min.matches_type(*ty) || !max.matches_type(*ty) {
                return Err(LakehouseError::Corrupt(format!(
                    "column {name} persisted min/max type mismatch for {ty:?}"
                )));
            }
            if cmp_value(min, max) == Ordering::Greater {
                return Err(LakehouseError::Corrupt(format!(
                    "column {name} persisted min > max"
                )));
            }
        }
        _ => {
            return Err(LakehouseError::Corrupt(format!(
                "column {name} persisted min/max presence mismatch"
            )));
        }
    }
    Ok(())
}

/// Encodes typed rows as a deterministic CRC32C-verified segment using the default row group size.
pub fn encode_segment(
    schema: &[(String, ColumnType)],
    rows: &[Vec<Value>],
) -> Result<Vec<u8>, LakehouseError> {
    encode_segment_with_row_group_rows(schema, rows, DEFAULT_SEGMENT_ROW_GROUP_ROWS)
}

/// Encodes typed rows as a v2 segment split into deterministic row groups.
pub fn encode_segment_with_row_group_rows(
    schema: &[(String, ColumnType)],
    rows: &[Vec<Value>],
    row_group_rows: usize,
) -> Result<Vec<u8>, LakehouseError> {
    if row_group_rows == 0 {
        return Err(LakehouseError::InvalidInput(
            "row group rows must be greater than zero".to_string(),
        ));
    }
    let num_rows = rows.len();
    let mut group_row_counts = Vec::new();
    let mut group_chunks: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut group_stats: Vec<Vec<ColumnStats>> = Vec::new();
    for chunk in rows.chunks(row_group_rows) {
        let batch = batch_from_rows(schema, chunk)?;
        let mut chunks = Vec::with_capacity(batch.columns.len());
        for col in &batch.columns {
            chunks.push(encode_column(col));
        }
        let mut stats = Vec::with_capacity(schema.len());
        for col_idx in 0..schema.len() {
            stats.push(compute_column_stats(chunk, col_idx));
        }
        group_row_counts.push(chunk.len());
        group_chunks.push(chunks);
        group_stats.push(stats);
    }

    let mut out = Vec::new();
    out.extend_from_slice(SEGMENT_MAGIC);
    out.push(SEGMENT_VERSION_V2);
    out.extend_from_slice(&(num_rows as u64).to_le_bytes());
    out.extend_from_slice(&(schema.len() as u32).to_le_bytes());
    for (name, ty) in schema {
        put_str(&mut out, name);
        out.push(ty.to_tag());
    }
    out.extend_from_slice(&(group_row_counts.len() as u32).to_le_bytes());
    for count in &group_row_counts {
        out.extend_from_slice(&(*count as u64).to_le_bytes());
    }

    // Directory: relative chunk offset/length from the start of the chunk data region.
    let mut running = 0u64;
    for chunks in &group_chunks {
        for chunk in chunks {
            let len = chunk.len() as u64;
            out.extend_from_slice(&running.to_le_bytes());
            out.extend_from_slice(&len.to_le_bytes());
            running = running
                .checked_add(len)
                .ok_or_else(|| LakehouseError::InvalidInput("segment size overflow".to_string()))?;
        }
    }
    for stats in &group_stats {
        for stat in stats {
            out.extend_from_slice(&stat.null_count.to_le_bytes());
            put_opt_value(&mut out, &stat.min);
            put_opt_value(&mut out, &stat.max);
        }
    }
    for chunks in &group_chunks {
        for chunk in chunks {
            out.extend_from_slice(chunk);
        }
    }
    append_crc(&mut out);
    Ok(out)
}

/// Parsed segment metadata plus borrowed payload ranges; decoding is on demand.
#[derive(Debug, Clone)]
pub struct SegmentReader<'a> {
    body: &'a [u8],
    version: u8,
    num_rows: usize,
    schema: Vec<(String, ColumnType)>,
    row_group_rows: Vec<usize>,
    /// Per row group, per segment-schema column payload byte ranges into `body`.
    ranges: Vec<Vec<Range<usize>>>,
    row_group_stats: Option<Vec<RowGroupStats>>,
}

fn decoded_value_for_type(
    col: &ColumnArray,
    row: usize,
    ty: ColumnType,
) -> Result<Value, LakehouseError> {
    let value = col.get_value(row);
    match ty {
        ColumnType::TimestampTz => Ok(match value {
            Value::Timestamp(v) => Value::TimestampTz(v),
            other => other,
        }),
        ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            match value {
                Value::Text(s) => Value::Text(s).coerce_for_column(ty).map_err(|e| {
                    LakehouseError::Corrupt(format!(
                        "column text does not match {ty:?} stats type: {e}"
                    ))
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
) -> Result<(), LakehouseError> {
    let mut min: Option<Value> = None;
    let mut max: Option<Value> = None;
    let mut null_count = 0u64;
    for row in 0..col.len() {
        if col.is_null(row) {
            null_count += 1;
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
    if null_count != stat.null_count {
        return Err(LakehouseError::Corrupt(format!(
            "column {column_name} persisted null_count {} != decoded {null_count}",
            stat.null_count
        )));
    }
    // Array values are stored as text in `ColumnArray` and can lose element subtypes, so only
    // null counts are cross-checked for arrays.
    if ty == ColumnType::Array {
        return Ok(());
    }
    let bound_eq = |a: &Option<Value>, b: &Option<Value>| match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => cmp_value(x, y) == Ordering::Equal,
        _ => false,
    };
    if !bound_eq(&stat.min, &min) || !bound_eq(&stat.max, &max) {
        return Err(LakehouseError::Corrupt(format!(
            "column {column_name} persisted min/max ({:?}, {:?}) != decoded ({min:?}, {max:?})",
            stat.min, stat.max
        )));
    }
    Ok(())
}

impl<'a> SegmentReader<'a> {
    /// Verifies the segment CRC/framing and parses metadata and persisted row-group stats.
    pub fn open(bytes: &'a [u8]) -> Result<Self, LakehouseError> {
        let body = split_crc(bytes, "segment")?;
        let mut reader = Reader::new(body);
        if reader.take(4)? != SEGMENT_MAGIC {
            return Err(LakehouseError::Corrupt("bad segment magic".to_string()));
        }
        let version = reader.u8()?;
        if version != SEGMENT_VERSION_V1 && version != SEGMENT_VERSION_V2 {
            return Err(LakehouseError::Corrupt(format!(
                "unsupported segment version {version}"
            )));
        }
        let num_rows_u64 = reader.u64()?;
        let num_rows = usize::try_from(num_rows_u64)
            .map_err(|_| LakehouseError::Corrupt("segment row count overflow".to_string()))?;
        let num_cols = reader.u32()? as usize;
        let mut schema = Vec::with_capacity(num_cols.min(1024));
        for _ in 0..num_cols {
            let name = reader.string()?;
            let tag = reader.u8()?;
            let ty = ColumnType::from_tag(tag)
                .map_err(|e| LakehouseError::Corrupt(format!("invalid column type: {e}")))?;
            if schema
                .iter()
                .any(|(existing, _): &(String, ColumnType)| *existing == name)
            {
                return Err(LakehouseError::Corrupt(format!(
                    "duplicate column name {name} in segment"
                )));
            }
            schema.push((name, ty));
        }
        if num_rows > body.len() {
            return Err(LakehouseError::Corrupt(
                "segment row count exceeds object size".to_string(),
            ));
        }

        if version == SEGMENT_VERSION_V1 {
            let mut ranges = Vec::with_capacity(num_cols);
            for _ in 0..num_cols {
                let len = reader.u32()? as usize;
                let start = reader.position();
                let _ = reader.take(len)?;
                let end = reader.position();
                ranges.push(start..end);
            }
            reader.finish()?;
            let group_rows = if num_rows == 0 {
                Vec::new()
            } else {
                vec![num_rows]
            };
            let range_groups = if num_rows == 0 {
                Vec::new()
            } else {
                vec![ranges]
            };
            return Ok(Self {
                body,
                version,
                num_rows,
                schema,
                row_group_rows: group_rows,
                ranges: range_groups,
                row_group_stats: None,
            });
        }

        let num_groups = reader.u32()? as usize;
        if num_groups > 1_000_000 {
            return Err(LakehouseError::Corrupt(format!(
                "segment row group count {num_groups} is implausible"
            )));
        }
        if num_rows == 0 {
            if num_groups != 0 {
                return Err(LakehouseError::Corrupt(
                    "empty segment must have zero row groups".to_string(),
                ));
            }
        } else if num_groups == 0 {
            return Err(LakehouseError::Corrupt(
                "non-empty segment has zero row groups".to_string(),
            ));
        }
        let mut row_group_rows = Vec::with_capacity(num_groups.min(1024));
        let mut sum_rows = 0usize;
        for _ in 0..num_groups {
            let count_u64 = reader.u64()?;
            let count = usize::try_from(count_u64)
                .map_err(|_| LakehouseError::Corrupt("row group row count overflow".to_string()))?;
            if count == 0 {
                return Err(LakehouseError::Corrupt(
                    "empty row group in non-empty segment".to_string(),
                ));
            }
            sum_rows = sum_rows.checked_add(count).ok_or_else(|| {
                LakehouseError::Corrupt("row group row count overflow".to_string())
            })?;
            row_group_rows.push(count);
        }
        if sum_rows != num_rows {
            return Err(LakehouseError::Corrupt(format!(
                "row group row counts sum to {sum_rows}, expected {num_rows}"
            )));
        }
        let dir_count = num_groups
            .checked_mul(num_cols)
            .ok_or_else(|| LakehouseError::Corrupt("segment directory overflow".to_string()))?;
        let mut dir = Vec::with_capacity(dir_count.min(4096));
        for _ in 0..dir_count {
            let offset = reader.u64()?;
            let len = reader.u64()?;
            dir.push((offset, len));
        }
        let mut stats_groups = Vec::with_capacity(num_groups);
        for group_idx in 0..num_groups {
            let row_count = row_group_rows[group_idx];
            let mut cols = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                let null_count = reader.u64()?;
                let min = reader.opt_value()?;
                let max = reader.opt_value()?;
                let byte_len = dir[group_idx * num_cols + col_idx].1;
                let byte_len = usize::try_from(byte_len).map_err(|_| {
                    LakehouseError::Corrupt("segment chunk length overflow".to_string())
                })?;
                let stats = ColumnStats {
                    min,
                    max,
                    null_count,
                    byte_len,
                };
                validate_column_stats(&stats, row_count, &schema[col_idx])?;
                cols.push(stats);
            }
            stats_groups.push(RowGroupStats {
                row_count,
                columns: cols,
            });
        }
        let data_start = reader.position();
        let mut ranges = Vec::with_capacity(num_groups);
        let mut expected = 0u64;
        for group_idx in 0..num_groups {
            let mut group_ranges = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                let (offset, len) = dir[group_idx * num_cols + col_idx];
                if offset != expected {
                    return Err(LakehouseError::Corrupt(
                        "non-contiguous segment chunk directory".to_string(),
                    ));
                }
                let rel_start = usize::try_from(offset)
                    .map_err(|_| LakehouseError::Corrupt("segment offset overflow".to_string()))?;
                let rel_end_u64 = offset
                    .checked_add(len)
                    .ok_or_else(|| LakehouseError::Corrupt("segment range overflow".to_string()))?;
                let rel_end = usize::try_from(rel_end_u64)
                    .map_err(|_| LakehouseError::Corrupt("segment range overflow".to_string()))?;
                let start = data_start.checked_add(rel_start).ok_or_else(|| {
                    LakehouseError::Corrupt("segment offset overflow".to_string())
                })?;
                let end = data_start.checked_add(rel_end).ok_or_else(|| {
                    LakehouseError::Corrupt("segment offset overflow".to_string())
                })?;
                if end > body.len() {
                    return Err(LakehouseError::Corrupt(
                        "segment chunk extends past object end".to_string(),
                    ));
                }
                group_ranges.push(start..end);
                expected = rel_end_u64;
            }
            ranges.push(group_ranges);
        }
        let expected_end = data_start
            .checked_add(
                usize::try_from(expected).map_err(|_| {
                    LakehouseError::Corrupt("segment data length overflow".to_string())
                })?,
            )
            .ok_or_else(|| LakehouseError::Corrupt("segment data length overflow".to_string()))?;
        if expected_end != body.len() {
            return Err(LakehouseError::Corrupt(
                "trailing bytes or truncated segment chunks".to_string(),
            ));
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

    pub fn version(&self) -> u8 {
        self.version
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub fn schema(&self) -> &[(String, ColumnType)] {
        &self.schema
    }

    /// Persisted row-group stats for v2 segments; `None` for legacy v1 segments.
    pub fn row_group_stats(&self) -> Option<&[RowGroupStats]> {
        self.row_group_stats.as_deref()
    }

    pub fn row_group_count(&self) -> usize {
        self.row_group_rows.len()
    }

    pub fn row_group_row_count(&self, group_idx: usize) -> Result<usize, LakehouseError> {
        self.row_group_rows.get(group_idx).copied().ok_or_else(|| {
            LakehouseError::InvalidInput(format!(
                "row group index {group_idx} out of bounds for {} row groups",
                self.row_group_rows.len()
            ))
        })
    }

    fn decode_group_projected(
        &self,
        group_idx: usize,
        wanted: &BTreeSet<&str>,
    ) -> Result<ColumnBatch, LakehouseError> {
        if group_idx >= self.ranges.len() {
            return Err(LakehouseError::InvalidInput(format!(
                "row group index {group_idx} out of bounds for {} row groups",
                self.ranges.len()
            )));
        }
        let row_count = self.row_group_rows[group_idx];
        let mut schema = Vec::new();
        let mut columns = Vec::new();
        for (col_idx, (name, ty)) in self.schema.iter().enumerate() {
            if !wanted.contains(name.as_str()) {
                continue;
            }
            let range = self.ranges[group_idx][col_idx].clone();
            let payload = &self.body[range];
            schema.push((name.clone(), *ty));
            columns.push(decode_column(*ty, row_count, payload)?);
        }
        Ok(ColumnBatch::new(schema, columns, row_count))
    }

    /// Decodes requested columns from one row group and cross-checks decoded values against
    /// the persisted v2 row-group statistics (fails closed on mismatch).
    pub fn decode_row_group_projected_checked(
        &self,
        group_idx: usize,
        wanted: &[String],
    ) -> Result<ColumnBatch, LakehouseError> {
        let batch = self.decode_row_group_projected(group_idx, wanted)?;
        if let Some(groups) = &self.row_group_stats {
            let group = groups.get(group_idx).ok_or_else(|| {
                LakehouseError::Corrupt("row group stats index out of bounds".to_string())
            })?;
            for (out_idx, (name, ty)) in batch.schema.iter().enumerate() {
                let Some(seg_idx) = self.schema.iter().position(|(n, _)| n == name) else {
                    return Err(LakehouseError::Corrupt(format!(
                        "decoded column {name} missing from segment schema"
                    )));
                };
                let stat = group.columns.get(seg_idx).ok_or_else(|| {
                    LakehouseError::Corrupt(format!(
                        "row group stats missing column {name}"
                    ))
                })?;
                validate_decoded_stats(stat, &batch.columns[out_idx], *ty, name)?;
            }
        }
        Ok(batch)
    }

    /// Decodes one row group (all columns).
    pub fn decode_row_group(&self, group_idx: usize) -> Result<ColumnBatch, LakehouseError> {
        let wanted: BTreeSet<&str> = self.schema.iter().map(|(n, _)| n.as_str()).collect();
        self.decode_group_projected(group_idx, &wanted)
    }

    /// Decodes only requested columns from one row group without touching other chunks.
    pub fn decode_row_group_projected(
        &self,
        group_idx: usize,
        wanted: &[String],
    ) -> Result<ColumnBatch, LakehouseError> {
        let wanted: BTreeSet<&str> = wanted.iter().map(String::as_str).collect();
        self.decode_group_projected(group_idx, &wanted)
    }

    fn decode_all_projected_set(
        &self,
        wanted: &BTreeSet<&str>,
    ) -> Result<ColumnBatch, LakehouseError> {
        let selected: Vec<usize> = self
            .schema
            .iter()
            .enumerate()
            .filter(|(_, (name, _))| wanted.contains(name.as_str()))
            .map(|(idx, _)| idx)
            .collect();
        let out_schema: Vec<(String, ColumnType)> = selected
            .iter()
            .map(|&idx| self.schema[idx].clone())
            .collect();
        if self.row_group_rows.is_empty() {
            let columns = out_schema.iter().map(|(_, ty)| empty_column(*ty)).collect();
            return Ok(ColumnBatch::new(out_schema, columns, self.num_rows));
        }
        let mut columns = Vec::with_capacity(selected.len());
        for &col_idx in &selected {
            if self.num_rows == 0 {
                columns.push(empty_column(self.schema[col_idx].1));
                continue;
            }
            let mut parts = Vec::with_capacity(self.ranges.len());
            let ty = self.schema[col_idx].1;
            for group_idx in 0..self.ranges.len() {
                let range = self.ranges[group_idx][col_idx].clone();
                let payload = &self.body[range];
                let part = decode_column(ty, self.row_group_rows[group_idx], payload)?;
                if let Some(stats_groups) = &self.row_group_stats {
                    if let Some(stat) = stats_groups
                        .get(group_idx)
                        .and_then(|group| group.columns.get(col_idx))
                    {
                        validate_decoded_stats(
                            stat,
                            &part,
                            self.schema[col_idx].1,
                            &self.schema[col_idx].0,
                        )?;
                    }
                }
                parts.push(part);
            }
            columns.push(if parts.len() == 1 {
                parts.pop().unwrap()
            } else {
                concat_columns(&parts)?
            });
        }
        Ok(ColumnBatch::new(out_schema, columns, self.num_rows))
    }

    /// Decodes all row groups and concatenates them into one batch.
    pub fn decode_all(&self) -> Result<ColumnBatch, LakehouseError> {
        let wanted: BTreeSet<&str> = self.schema.iter().map(|(n, _)| n.as_str()).collect();
        self.decode_all_projected_set(&wanted)
    }

    /// Decodes only requested columns across all row groups.
    pub fn decode_all_projected(&self, wanted: &[String]) -> Result<ColumnBatch, LakehouseError> {
        let wanted: BTreeSet<&str> = wanted.iter().map(String::as_str).collect();
        self.decode_all_projected_set(&wanted)
    }
}

/// Compact persisted segment-stats summary stored in manifests/sidecars without opening
/// the segment object.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentStatsSummary {
    pub version: u8,
    pub row_groups: Option<Vec<RowGroupStats>>,
}

impl SegmentStatsSummary {
    pub fn from_segment_stats(stats: &SegmentStats) -> Self {
        Self {
            version: stats.version,
            row_groups: stats.row_groups.clone(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(self.version);
        match &self.row_groups {
            None => buf.push(0),
            Some(groups) => {
                buf.push(1);
                buf.extend_from_slice(&(groups.len() as u32).to_le_bytes());
                for group in groups {
                    buf.extend_from_slice(&(group.row_count as u64).to_le_bytes());
                    buf.extend_from_slice(&(group.columns.len() as u32).to_le_bytes());
                    for col in &group.columns {
                        buf.extend_from_slice(&col.null_count.to_le_bytes());
                        put_opt_value(&mut buf, &col.min);
                        put_opt_value(&mut buf, &col.max);
                        buf.extend_from_slice(&(col.byte_len as u64).to_le_bytes());
                    }
                }
            }
        }
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, LakehouseError> {
        let mut reader = Reader::new(bytes);
        let version = reader.u8()?;
        if version != SEGMENT_VERSION_V1 && version != SEGMENT_VERSION_V2 {
            return Err(LakehouseError::Corrupt(format!(
                "unsupported segment stats version {version}"
            )));
        }
        let row_groups = match reader.u8()? {
            0 => None,
            1 => {
                let num_groups = reader.u32()? as usize;
                if num_groups > 1_000_000 {
                    return Err(LakehouseError::Corrupt(
                        "segment stats row group count implausible".to_string(),
                    ));
                }
                let mut groups = Vec::with_capacity(num_groups.min(1024));
                for _ in 0..num_groups {
                    let row_count_u64 = reader.u64()?;
                    let row_count = usize::try_from(row_count_u64).map_err(|_| {
                        LakehouseError::Corrupt("segment stats row count overflow".to_string())
                    })?;
                    let num_cols = reader.u32()? as usize;
                    if num_cols > 4096 {
                        return Err(LakehouseError::Corrupt(
                            "segment stats column count implausible".to_string(),
                        ));
                    }
                    let mut columns = Vec::with_capacity(num_cols.min(256));
                    for _ in 0..num_cols {
                        let null_count = reader.u64()?;
                        let min = reader.opt_value()?;
                        let max = reader.opt_value()?;
                        let byte_len_u64 = reader.u64()?;
                        let byte_len = usize::try_from(byte_len_u64).map_err(|_| {
                            LakehouseError::Corrupt(
                                "segment stats byte length overflow".to_string(),
                            )
                        })?;
                        columns.push(ColumnStats {
                            min,
                            max,
                            null_count,
                            byte_len,
                        });
                    }
                    groups.push(RowGroupStats { row_count, columns });
                }
                Some(groups)
            }
            other => {
                return Err(LakehouseError::Corrupt(format!(
                    "invalid segment stats row_groups flag {other}"
                )))
            }
        };
        reader.finish()?;
        if version == SEGMENT_VERSION_V1 && row_groups.is_some() {
            return Err(LakehouseError::Corrupt(
                "v1 segment stats cannot contain row groups".to_string(),
            ));
        }
        Ok(Self {
            version,
            row_groups,
        })
    }

    /// Validates the summary against manifest schema/row count and segment semantics.
    pub fn validate_shape(
        &self,
        schema: &[ColumnSpec],
        expected_rows: u64,
    ) -> Result<(), LakehouseError> {
        match &self.row_groups {
            None => {
                if self.version == SEGMENT_VERSION_V2 && expected_rows > 0 {
                    return Err(LakehouseError::Corrupt(
                        "v2 segment summary missing row-group stats".to_string(),
                    ));
                }
            }
            Some(groups) => {
                if self.version != SEGMENT_VERSION_V2 {
                    return Err(LakehouseError::Corrupt(
                        "non-v2 segment summary carries row-group stats".to_string(),
                    ));
                }
                let mut rows = 0u64;
                for group in groups {
                    if group.row_count == 0 {
                        return Err(LakehouseError::Corrupt(
                            "empty row group in segment stats summary".to_string(),
                        ));
                    }
                    if group.columns.len() > schema.len() {
                        return Err(LakehouseError::Corrupt(
                            "segment stats summary column count exceeds schema".to_string(),
                        ));
                    }
                    for (col, spec) in group.columns.iter().zip(schema) {
                        validate_column_stats(
                            col,
                            group.row_count,
                            &(spec.name.clone(), spec.col_type),
                        )?;
                    }
                    rows = rows.checked_add(group.row_count as u64).ok_or_else(|| {
                        LakehouseError::Corrupt("segment stats row count overflow".to_string())
                    })?;
                }
                if rows != expected_rows {
                    return Err(LakehouseError::Corrupt(format!(
                        "segment stats rows {rows} != segment row_count {expected_rows}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Cross-checks the manifest summary against authoritative segment header stats.
    pub fn validate_against(&self, actual: &SegmentStats) -> Result<(), LakehouseError> {
        if self.version != actual.version {
            return Err(LakehouseError::Corrupt(format!(
                "manifest segment stats version {} != segment header {}",
                self.version, actual.version
            )));
        }
        if self.row_groups != actual.row_groups {
            return Err(LakehouseError::Corrupt(
                "manifest segment stats do not match segment header stats".to_string(),
            ));
        }
        Ok(())
    }
}

/// Validates segment framing/checksum and returns `(row_count, schema)` without decoding columns.
pub fn segment_info(bytes: &[u8]) -> Result<(usize, Vec<(String, ColumnType)>), LakehouseError> {
    let reader = SegmentReader::open(bytes)?;
    Ok((reader.num_rows(), reader.schema().to_vec()))
}

/// Validates segment framing/checksum and returns its full schema without decoding columns.
pub fn segment_schema(bytes: &[u8]) -> Result<Vec<(String, ColumnType)>, LakehouseError> {
    Ok(segment_info(bytes)?.1)
}

/// Returns segment metadata and persisted row-group stats without decoding column data.
pub fn segment_stats(bytes: &[u8]) -> Result<SegmentStats, LakehouseError> {
    let reader = SegmentReader::open(bytes)?;
    Ok(SegmentStats {
        version: reader.version(),
        num_rows: reader.num_rows(),
        schema: reader.schema().to_vec(),
        row_groups: reader.row_group_stats().map(|groups| groups.to_vec()),
    })
}

/// Decodes and verifies a columnar segment back into a `ColumnBatch`.
pub fn decode_segment(bytes: &[u8]) -> Result<ColumnBatch, LakehouseError> {
    SegmentReader::open(bytes)?.decode_all()
}

/// Decodes only requested columns across a CRC-verified segment; missing columns are skipped.
/// The returned batch contains requested columns in segment schema order.
pub fn decode_segment_projected(
    bytes: &[u8],
    wanted: &[String],
) -> Result<ColumnBatch, LakehouseError> {
    SegmentReader::open(bytes)?.decode_all_projected(wanted)
}
