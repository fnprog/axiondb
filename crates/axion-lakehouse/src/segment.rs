//! Deterministic CRC32C-framed columnar segment bytes built on `axion-columnar` primitives.

use std::collections::BTreeSet;

use axion_columnar::{ColumnArray, ColumnBatch, NullBitmap};
use axion_schema::{ColumnType, Value};

use crate::error::LakehouseError;
use crate::wire::{append_crc, put_bytes, put_str, split_crc, Reader};

const SEGMENT_MAGIC: &[u8; 4] = b"AXLS";
const SEGMENT_VERSION: u8 = 1;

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
        ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet | ColumnType::Blob => {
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
            if matches!(ty, ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array)
                && std::str::from_utf8(&data).is_err()
            {
                return Err(LakehouseError::Corrupt(
                    "invalid UTF-8 in text column".to_string(),
                ));
            }
            if matches!(ty, ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array) {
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

/// Encodes typed rows as a deterministic CRC32C-verified columnar segment.
pub fn encode_segment(
    schema: &[(String, ColumnType)],
    rows: &[Vec<Value>],
) -> Result<Vec<u8>, LakehouseError> {
    let batch = batch_from_rows(schema, rows)?;
    let mut out = Vec::new();
    out.extend_from_slice(SEGMENT_MAGIC);
    out.push(SEGMENT_VERSION);
    out.extend_from_slice(&(batch.num_rows as u64).to_le_bytes());
    out.extend_from_slice(&(batch.schema.len() as u32).to_le_bytes());
    for (name, ty) in &batch.schema {
        put_str(&mut out, name);
        out.push(ty.to_tag());
    }
    for col in &batch.columns {
        put_bytes(&mut out, &encode_column(col));
    }
    append_crc(&mut out);
    Ok(out)
}

struct SegmentHeader<'a> {
    num_rows: usize,
    schema: Vec<(String, ColumnType)>,
    reader: Reader<'a>,
}

fn open_segment<'a>(bytes: &'a [u8]) -> Result<SegmentHeader<'a>, LakehouseError> {
    let body = split_crc(bytes, "segment")?;
    let mut reader = Reader::new(body);
    if reader.take(4)? != SEGMENT_MAGIC {
        return Err(LakehouseError::Corrupt("bad segment magic".to_string()));
    }
    let version = reader.u8()?;
    if version != SEGMENT_VERSION {
        return Err(LakehouseError::Corrupt(format!(
            "unsupported segment version {version}"
        )));
    }
    let num_rows = reader.u64()? as usize;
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
    Ok(SegmentHeader {
        num_rows,
        schema,
        reader,
    })
}

/// Decodes and verifies a columnar segment back into a `ColumnBatch`.
pub fn decode_segment(bytes: &[u8]) -> Result<ColumnBatch, LakehouseError> {
    let mut header = open_segment(bytes)?;
    let mut columns = Vec::with_capacity(header.schema.len());
    for (_, ty) in &header.schema {
        let len = header.reader.u32()? as usize;
        let payload = header.reader.take(len)?;
        columns.push(decode_column(*ty, header.num_rows, payload)?);
    }
    header.reader.finish()?;
    Ok(ColumnBatch::new(header.schema, columns, header.num_rows))
}

/// Decodes only the requested columns from a CRC-verified segment; missing columns are skipped.
/// The returned batch contains requested columns in segment schema order.
pub fn decode_segment_projected(
    bytes: &[u8],
    wanted: &[String],
) -> Result<ColumnBatch, LakehouseError> {
    let wanted: BTreeSet<&str> = wanted.iter().map(String::as_str).collect();
    let mut header = open_segment(bytes)?;
    let mut schema = Vec::new();
    let mut columns = Vec::new();
    for (name, ty) in &header.schema {
        if wanted.contains(name.as_str()) {
            let len = header.reader.u32()? as usize;
            let payload = header.reader.take(len)?;
            schema.push((name.clone(), *ty));
            columns.push(decode_column(*ty, header.num_rows, payload)?);
        } else {
            header.reader.skip_bytes()?;
        }
    }
    header.reader.finish()?;
    Ok(ColumnBatch::new(schema, columns, header.num_rows))
}

/// Validates segment framing/checksum and returns `(row_count, schema)` without decoding columns.
pub fn segment_info(bytes: &[u8]) -> Result<(usize, Vec<(String, ColumnType)>), LakehouseError> {
    let mut header = open_segment(bytes)?;
    let num_rows = header.num_rows;
    for _ in 0..header.schema.len() {
        header.reader.skip_bytes()?;
    }
    header.reader.finish()?;
    Ok((num_rows, header.schema))
}

/// Validates segment framing/checksum and returns its full schema without decoding columns.
pub fn segment_schema(bytes: &[u8]) -> Result<Vec<(String, ColumnType)>, LakehouseError> {
    Ok(segment_info(bytes)?.1)
}
