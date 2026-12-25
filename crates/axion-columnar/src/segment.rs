//! Immutable CRC32C-verified `.axcol` on-disk columnar segments with projection pushdown.

use axion_hal::{crc32c, Environment, IoError, IoResult, StorageFile};
use axion_schema::ColumnType;

use crate::array::{ColumnArray, ColumnBatch, NullBitmap};

const AXCOL_MAGIC: u32 = 0x4158_434C; // "AXCL"
const AXCOL_VERSION: u32 = 1;
const AXCOL_HEADER_SIZE: usize = 20;

struct ColMeta {
    name: String,
    col_type: ColumnType,
    data_offset: u64,
    data_len: u64,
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
            let values = raw.iter().map(|&b| b != 0).collect();
            ColumnArray::Bool { values, validity }
        }
        ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet | ColumnType::Blob => {
            let mut offsets = Vec::with_capacity(num_rows + 1);
            for _ in 0..(num_rows + 1) {
                offsets.push(read_u32(slice, &mut pos)?);
            }
            let data_len = read_u32(slice, &mut pos)? as usize;
            let data = take(slice, &mut pos, data_len)?.to_vec();
            if matches!(
                col_type,
                ColumnType::Text | ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet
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
        return Err(IoError::InvalidInput(
            "trailing bytes in .axcol column payload".to_string(),
        ));
    }
    Ok(arr)
}

/// Atomically writes a `ColumnBatch` as a CRC32C-checksummed `.axcol` segment.
pub fn write_segment<E: Environment>(
    env: &mut E,
    path: &str,
    batch: &ColumnBatch,
) -> IoResult<()> {
    let payloads: Vec<Vec<u8>> = batch.columns.iter().map(encode_column_payload).collect();

    let mut dir_len = 0usize;
    for (name, _) in &batch.schema {
        dir_len += 4 + name.len() + 1 + 8 + 8;
    }

    assert_eq!(batch.schema.len(), payloads.len());
    assert_eq!(batch.columns.len(), payloads.len());
    let payload_bytes: usize = payloads.iter().map(|p| p.len()).sum();
    let mut buf = Vec::with_capacity(AXCOL_HEADER_SIZE + dir_len + payload_bytes + 4);
    buf.extend_from_slice(&AXCOL_MAGIC.to_le_bytes());
    buf.extend_from_slice(&AXCOL_VERSION.to_le_bytes());
    buf.extend_from_slice(&(batch.num_rows as u64).to_le_bytes());
    buf.extend_from_slice(&(batch.schema.len() as u32).to_le_bytes());

    let mut cur_offset = (AXCOL_HEADER_SIZE + dir_len) as u64;
    for ((name, col_type), payload) in batch.schema.iter().zip(&payloads) {
        let nb = name.as_bytes();
        buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
        buf.extend_from_slice(nb);
        buf.push(col_type.to_tag());
        buf.extend_from_slice(&cur_offset.to_le_bytes());
        let plen = payload.len() as u64;
        buf.extend_from_slice(&plen.to_le_bytes());
        cur_offset += plen;
    }

    for payload in payloads {
        buf.extend_from_slice(&payload);
    }
    assert_eq!(buf.len(), cur_offset as usize);
    assert_eq!(buf.len(), AXCOL_HEADER_SIZE + dir_len + payload_bytes);

    let crc = crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());

    let tmp_path = format!("{path}.tmp");
    {
        let mut f = env.open_file(&tmp_path)?;
        f.set_len(0)?;
        f.write_all_at(0, &buf)?;
        f.sync_all()?;
    }
    env.rename_file(&tmp_path, path)?;
    Ok(())
}

fn read_and_verify_segment_bytes<E: Environment>(
    env: &mut E,
    path: &str,
) -> IoResult<(Vec<u8>, u64, Vec<ColMeta>)> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len < (AXCOL_HEADER_SIZE + 4) as u64 {
        return Err(IoError::InvalidInput(".axcol segment too small".to_string()));
    }
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput(".axcol segment too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(0, &mut buf)?;

    assert!(buf.len() >= AXCOL_HEADER_SIZE + 4);
    let body_end = buf.len() - 4;
    let stored_crc = u32::from_le_bytes(buf[body_end..].try_into().unwrap());
    if crc32c(&buf[..body_end]) != stored_crc {
        return Err(IoError::InvalidInput(
            ".axcol segment CRC32C mismatch".to_string(),
        ));
    }

    let mut pos = 0usize;
    let magic = read_u32(&buf[..body_end], &mut pos)?;
    let version = read_u32(&buf[..body_end], &mut pos)?;
    let num_rows = read_u64(&buf[..body_end], &mut pos)?;
    let num_cols = read_u32(&buf[..body_end], &mut pos)? as usize;

    if magic != AXCOL_MAGIC || version != AXCOL_VERSION {
        return Err(IoError::InvalidInput(
            "invalid .axcol magic or version".to_string(),
        ));
    }

    let mut metas = Vec::with_capacity(num_cols.min(256));
    for _ in 0..num_cols {
        let name_len = read_u32(&buf[..body_end], &mut pos)? as usize;
        let name_bytes = take(&buf[..body_end], &mut pos, name_len)?;
        let name = String::from_utf8(name_bytes.to_vec())
            .map_err(|e| IoError::InvalidInput(format!("invalid .axcol column UTF-8: {e}")))?;
        let tag = take(&buf[..body_end], &mut pos, 1)?[0];
        let col_type = ColumnType::from_tag(tag)
            .map_err(|e| IoError::InvalidInput(e.to_string()))?;
        let data_offset = read_u64(&buf[..body_end], &mut pos)?;
        let data_len = read_u64(&buf[..body_end], &mut pos)?;
        let end = data_offset
            .checked_add(data_len)
            .ok_or_else(|| IoError::InvalidInput(".axcol column offset overflow".to_string()))?;
        if end > body_end as u64 {
            return Err(IoError::InvalidInput(
                ".axcol column data out of bounds".to_string(),
            ));
        }
        metas.push(ColMeta {
            name,
            col_type,
            data_offset,
            data_len,
        });
    }

    Ok((buf, num_rows, metas))
}

/// Reads and verifies all columns of an `.axcol` segment.
pub fn read_segment<E: Environment>(env: &mut E, path: &str) -> IoResult<ColumnBatch> {
    let (buf, num_rows, metas) = read_and_verify_segment_bytes(env, path)?;
    let num_rows_usize = num_rows as usize;
    let mut schema = Vec::with_capacity(metas.len());
    let mut columns = Vec::with_capacity(metas.len());

    for m in metas {
        let start = usize::try_from(m.data_offset)
            .map_err(|_| IoError::InvalidInput(".axcol column offset too large".to_string()))?;
        let end = start
            .checked_add(usize::try_from(m.data_len).map_err(|_| {
                IoError::InvalidInput(".axcol column length too large".to_string())
            })?)
            .ok_or_else(|| IoError::InvalidInput(".axcol column bounds overflow".to_string()))?;
        assert!(end <= buf.len());
        let arr = decode_column_payload(m.col_type, num_rows_usize, &buf[start..end])?;
        schema.push((m.name, m.col_type));
        columns.push(arr);
    }
    assert_eq!(schema.len(), columns.len());

    Ok(ColumnBatch::new(schema, columns, num_rows_usize))
}

/// Reads and verifies an `.axcol` segment, decoding ONLY the requested columns (projection pushdown).
pub fn read_segment_projected<E: Environment>(
    env: &mut E,
    path: &str,
    col_names: &[&str],
) -> IoResult<ColumnBatch> {
    let (buf, num_rows, metas) = read_and_verify_segment_bytes(env, path)?;
    let num_rows_usize = num_rows as usize;
    let mut schema = Vec::with_capacity(col_names.len());
    let mut columns = Vec::with_capacity(col_names.len());

    for &req_name in col_names {
        let m = metas
            .iter()
            .find(|m| m.name == req_name)
            .ok_or_else(|| IoError::InvalidInput(format!("column '{req_name}' not in segment")))?;
        let start = m.data_offset as usize;
        let end = start + m.data_len as usize;
        let arr = decode_column_payload(m.col_type, num_rows_usize, &buf[start..end])?;
        schema.push((m.name.clone(), m.col_type));
        columns.push(arr);
    }

    Ok(ColumnBatch::new(schema, columns, num_rows_usize))
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> IoResult<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| IoError::InvalidInput(".axcol read overflow".to_string()))?;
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
