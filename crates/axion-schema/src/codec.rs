//! Order-preserving, self-delimiting key encoding and typed row serialization.

use crate::types::{SchemaError, Value};

const KEY_NULL: u8 = 0x00;
const KEY_BOOL: u8 = 0x01;
const KEY_INT: u8 = 0x02;
const KEY_FLOAT: u8 = 0x03;
const KEY_TEXT: u8 = 0x04;
const KEY_BLOB: u8 = 0x05;
const KEY_DATE: u8 = 0x06;
const KEY_TIMESTAMP: u8 = 0x07;
const KEY_JSONB: u8 = 0x08;
const KEY_TIMESTAMPTZ: u8 = 0x09;
const KEY_UUID: u8 = 0x0a;
const KEY_ARRAY: u8 = 0x0b;
const KEY_INET: u8 = 0x0c;

pub fn catalog_next_id_key() -> Vec<u8> {
    b"__cat:next_id".to_vec()
}

pub fn catalog_meta_key() -> Vec<u8> {
    b"__cat:meta".to_vec()
}

pub fn history_seq_key() -> Vec<u8> {
    b"__cat:hseq".to_vec()
}

/// Key for an append-only row history record: `h | table_id | seq | encoded_pk`.
pub fn history_key(table_id: u32, seq: u64, encoded_pk: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + encoded_pk.len());
    out.push(b'h');
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(encoded_pk);
    out
}

pub fn history_table_bounds(table_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(5);
    start.push(b'h');
    start.extend_from_slice(&table_id.to_be_bytes());
    let end = prefix_end(&start);
    (start, end)
}

/// Scan bounds covering all history records for `table_id` with sequence `<= max_seq`.
pub fn history_scan_bounds(table_id: u32, max_seq: u64) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(5);
    start.push(b'h');
    start.extend_from_slice(&table_id.to_be_bytes());
    if max_seq == u64::MAX {
        return (start.clone(), prefix_end(&start));
    }
    let mut end = start.clone();
    end.extend_from_slice(&(max_seq + 1).to_be_bytes());
    (start, end)
}

/// Point-history index: `v | table_id | encoded_pk | seq` (empty value).
/// Lets per-row history reads avoid scanning the whole table log.
pub fn history_index_key(table_id: u32, encoded_pk: &[u8], seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + encoded_pk.len());
    out.push(b'v');
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(encoded_pk);
    out.extend_from_slice(&seq.to_be_bytes());
    out
}

pub fn history_index_table_bounds(table_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(5);
    start.push(b'v');
    start.extend_from_slice(&table_id.to_be_bytes());
    let end = prefix_end(&start);
    (start, end)
}

pub fn history_index_pk_bounds(table_id: u32, encoded_pk: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(5 + encoded_pk.len());
    start.push(b'v');
    start.extend_from_slice(&table_id.to_be_bytes());
    start.extend_from_slice(encoded_pk);
    let end = prefix_end(&start);
    (start, end)
}

/// Commit timestamp mapping for a history sequence (microseconds since Unix epoch).
pub fn history_time_key(seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(b"__cat:htime:");
    out.extend_from_slice(&seq.to_be_bytes());
    out
}

pub fn history_time_bounds() -> (Vec<u8>, Vec<u8>) {
    let start = b"__cat:htime:".to_vec();
    let end = prefix_end(&start);
    (start, end)
}

/// Highest sequence whose history has been pruned for a table.
pub fn history_pruned_key(table_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(21);
    out.extend_from_slice(b"__cat:hprune:");
    out.extend_from_slice(&table_id.to_be_bytes());
    out
}

pub fn table_stats_key(table_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(20);
    out.extend_from_slice(b"__cat:stat:");
    out.extend_from_slice(&table_id.to_be_bytes());
    out
}

pub fn column_stats_key(table_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(21);
    out.extend_from_slice(b"__cat:cstat:");
    out.extend_from_slice(&table_id.to_be_bytes());
    out
}

pub fn catalog_table_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + name.len());
    out.extend_from_slice(b"__cat:tbl:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_table_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cat:tbl:".to_vec(), b"__cat:tbl;".to_vec())
}

pub fn catalog_view_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(11 + name.len());
    out.extend_from_slice(b"__cat:view:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_view_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cat:view:".to_vec(), b"__cat:view;".to_vec())
}

pub fn catalog_mv_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + name.len());
    out.extend_from_slice(b"__cat:mv:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_mv_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cat:mv:".to_vec(), b"__cat:mv;".to_vec())
}

pub fn catalog_mv_row_prefix(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(14 + name.len());
    out.extend_from_slice(b"__cat:mvrow:");
    out.extend_from_slice(name.as_bytes());
    out.push(b':');
    out
}

pub fn catalog_mv_row_key(name: &str, row_idx: u64) -> Vec<u8> {
    let mut out = catalog_mv_row_prefix(name);
    out.extend_from_slice(&row_idx.to_be_bytes());
    out
}

pub fn catalog_mv_row_bounds(name: &str) -> (Vec<u8>, Vec<u8>) {
    let start = catalog_mv_row_prefix(name);
    let end = prefix_end(&start);
    (start, end)
}

pub fn catalog_trigger_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(14 + name.len());
    out.extend_from_slice(b"__cat:trigger:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_trigger_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cat:trigger:".to_vec(), b"__cat:trigger;".to_vec())
}

pub fn catalog_function_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(11 + name.len());
    out.extend_from_slice(b"__cat:func:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_function_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cat:func:".to_vec(), b"__cat:func;".to_vec())
}

pub fn cdc_log_key(seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + 8);
    out.extend_from_slice(b"__cdc:log:");
    out.extend_from_slice(&seq.to_be_bytes());
    out
}

pub fn cdc_log_bounds() -> (Vec<u8>, Vec<u8>) {
    (b"__cdc:log:".to_vec(), b"__cdc:log;".to_vec())
}

pub fn cdc_meta_key() -> Vec<u8> {
    b"__cat:cdc:meta".to_vec()
}

pub fn catalog_changefeed_key(name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(19 + name.len());
    out.extend_from_slice(b"__cat:changefeed:");
    out.extend_from_slice(name.as_bytes());
    out
}

pub fn catalog_changefeed_bounds() -> (Vec<u8>, Vec<u8>) {
    (
        b"__cat:changefeed:".to_vec(),
        b"__cat:changefeed;".to_vec(),
    )
}

pub fn row_key(table_id: u32, encoded_pk: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(6 + encoded_pk.len());
    row_key_into(&mut out, table_id, encoded_pk);
    out
}

/// Writes a row key into `out`, reusing its allocation.
pub fn row_key_into(out: &mut Vec<u8>, table_id: u32, encoded_pk: &[u8]) {
    out.clear();
    out.reserve(6 + encoded_pk.len());
    out.push(b'r');
    out.extend_from_slice(&table_id.to_be_bytes());
    out.push(0x00);
    out.extend_from_slice(encoded_pk);
}

pub fn row_scan_bounds(table_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(6);
    start.push(b'r');
    start.extend_from_slice(&table_id.to_be_bytes());
    start.push(0x00);

    let mut end = Vec::with_capacity(6);
    end.push(b'r');
    end.extend_from_slice(&table_id.to_be_bytes());
    end.push(0x01);

    (start, end)
}

pub fn unique_index_key(table_id: u32, index_id: u16, encoded_col: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + encoded_col.len());
    out.push(b'u');
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out.push(0x00);
    out.extend_from_slice(encoded_col);
    out
}

pub fn index_scan_bounds(table_id: u32, index_id: u16, unique: bool) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(7);
    start.push(if unique { b'u' } else { b'i' });
    start.extend_from_slice(&table_id.to_be_bytes());
    start.extend_from_slice(&index_id.to_be_bytes());
    (start.clone(), prefix_end(&start))
}

pub fn non_unique_index_key(
    table_id: u32,
    index_id: u16,
    encoded_col: &[u8],
    encoded_pk: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + encoded_col.len() + encoded_pk.len());
    out.push(b'i');
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out.push(0x00);
    out.extend_from_slice(encoded_col);
    out.extend_from_slice(encoded_pk);
    out
}

pub fn non_unique_index_prefix_bounds(
    table_id: u32,
    index_id: u16,
    encoded_col: &[u8],
) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(8 + encoded_col.len());
    start.push(b'i');
    start.extend_from_slice(&table_id.to_be_bytes());
    start.extend_from_slice(&index_id.to_be_bytes());
    start.push(0x00);
    start.extend_from_slice(encoded_col);

    let end = prefix_end(&start);
    (start, end)
}

pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return end;
        }
    }
    end.push(0xFF);
    end
}

fn push_escaped_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

/// Encodes a `Value` into a self-delimiting, lexicographically order-preserving byte key.
pub fn encode_key_value(val: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    encode_key_value_into(&mut out, val);
    out
}

/// Appends the collation-aware key encoding of `val` to `out`.
pub fn encode_key_value_collated_into(
    out: &mut Vec<u8>,
    val: &Value,
    collation: crate::types::TextCollation,
) {
    match (collation, val) {
        (crate::types::TextCollation::Binary, _) => encode_key_value_into(out, val),
        (collation, Value::Text(s)) => {
            out.push(KEY_TEXT);
            let folded = collation.fold_text(s);
            push_escaped_bytes(out, folded.as_bytes());
        }
        (_, _) => encode_key_value_into(out, val),
    }
}

/// Encodes a `Value` using a text collation for order-preserving key lookups.
pub fn encode_key_value_collated(
    val: &Value,
    collation: crate::types::TextCollation,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    encode_key_value_collated_into(&mut out, val, collation);
    out
}

/// Appends the order-preserving key encoding of `val` to `out`.
pub fn encode_key_value_into(out: &mut Vec<u8>, val: &Value) {
    match val {
        Value::Null => out.push(KEY_NULL),
        Value::Bool(b) => {
            out.push(KEY_BOOL);
            out.push(u8::from(*b));
        }
        Value::Int(i) => {
            out.push(KEY_INT);
            let ordered = (*i as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Float(f) => {
            out.push(KEY_FLOAT);
            let norm = if *f == 0.0 { 0.0 } else { *f };
            let bits = norm.to_bits();
            let ordered = if (bits >> 63) != 0 {
                !bits
            } else {
                bits ^ (1u64 << 63)
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Text(s) => {
            out.push(KEY_TEXT);
            push_escaped_bytes(out, s.as_bytes());
        }
        Value::Blob(bytes) => {
            out.push(KEY_BLOB);
            push_escaped_bytes(out, bytes);
        }
        Value::Date(days) => {
            out.push(KEY_DATE);
            let ordered = (*days as u32) ^ (1u32 << 31);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Timestamp(micros) => {
            out.push(KEY_TIMESTAMP);
            let ordered = (*micros as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Jsonb(value) => {
            out.push(KEY_JSONB);
            let bytes = value.to_jsonb().unwrap_or_else(|_| value.to_json_string().into_bytes());
            push_escaped_bytes(out, &bytes);
        }
        Value::TimestampTz(micros) => {
            out.push(KEY_TIMESTAMPTZ);
            let ordered = (*micros as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Uuid(bytes) => {
            out.push(KEY_UUID);
            out.extend_from_slice(bytes);
        }
        Value::Array(items) => {
            out.push(KEY_ARRAY);
            out.extend_from_slice(&(items.len() as u32).to_be_bytes());
            for item in items {
                encode_key_value_into(out, item);
            }
        }
        Value::Inet(addr) => {
            out.push(KEY_INET);
            out.push(addr.family);
            out.extend_from_slice(&addr.addr);
            out.push(addr.prefix);
        }
    }
}

/// Returns the byte length of the first self-delimiting key value at the start of `bytes`.
pub fn encoded_value_len(bytes: &[u8]) -> Result<usize, SchemaError> {
    let tag = *bytes
        .first()
        .ok_or_else(|| SchemaError::CorruptCatalog("empty encoded key value".to_string()))?;
    match tag {
        KEY_NULL => Ok(1),
        KEY_BOOL => {
            if bytes.len() < 2 {
                return Err(SchemaError::CorruptCatalog("truncated bool key".to_string()));
            }
            Ok(2)
        }
        KEY_INT | KEY_FLOAT | KEY_TIMESTAMP | KEY_TIMESTAMPTZ => {
            if bytes.len() < 9 {
                return Err(SchemaError::CorruptCatalog("truncated numeric key".to_string()));
            }
            Ok(9)
        }
        KEY_UUID => {
            if bytes.len() < 17 {
                return Err(SchemaError::CorruptCatalog("truncated uuid key".to_string()));
            }
            Ok(17)
        }
        KEY_ARRAY => {
            if bytes.len() < 5 {
                return Err(SchemaError::CorruptCatalog("truncated array key".to_string()));
            }
            let count = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
            let mut pos = 5usize;
            for _ in 0..count {
                if pos >= bytes.len() {
                    return Err(SchemaError::CorruptCatalog("truncated array key".to_string()));
                }
                pos += encoded_value_len(&bytes[pos..])?;
            }
            Ok(pos)
        }
        KEY_DATE => {
            if bytes.len() < 5 {
                return Err(SchemaError::CorruptCatalog("truncated date key".to_string()));
            }
            Ok(5)
        }
        KEY_TEXT | KEY_BLOB | KEY_JSONB => {
            let mut i = 1usize;
            while i < bytes.len() {
                if bytes[i] == 0x00 {
                    if i + 1 < bytes.len() && bytes[i + 1] == 0x00 {
                        return Ok(i + 2);
                    }
                    if i + 1 < bytes.len() && bytes[i + 1] == 0xFF {
                        i += 2;
                        continue;
                    }
                    return Err(SchemaError::CorruptCatalog(
                        "invalid escaped key bytes".to_string(),
                    ));
                }
                i += 1;
            }
            Err(SchemaError::CorruptCatalog(
                "unterminated string/blob key".to_string(),
            ))
        }
        other => Err(SchemaError::CorruptCatalog(format!(
            "unknown key value tag: {other}"
        ))),
    }
}

fn push_encoded_value(buf: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => buf.push(KEY_NULL),
        Value::Bool(b) => {
            buf.push(KEY_BOOL);
            buf.push(u8::from(*b));
        }
        Value::Int(i) => {
            buf.push(KEY_INT);
            buf.extend_from_slice(&i.to_le_bytes());
        }
        Value::Float(f) => {
            buf.push(KEY_FLOAT);
            buf.extend_from_slice(&f.to_le_bytes());
        }
        Value::Text(s) => {
            buf.push(KEY_TEXT);
            let bytes = s.as_bytes();
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        Value::Blob(bytes) => {
            buf.push(KEY_BLOB);
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        Value::Date(days) => {
            buf.push(KEY_DATE);
            buf.extend_from_slice(&days.to_le_bytes());
        }
        Value::Timestamp(micros) => {
            buf.push(KEY_TIMESTAMP);
            buf.extend_from_slice(&micros.to_le_bytes());
        }
        Value::Jsonb(value) => {
            buf.push(KEY_JSONB);
            let bytes = value.to_jsonb().unwrap_or_else(|_| value.to_json_string().into_bytes());
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&bytes);
        }
        Value::TimestampTz(micros) => {
            buf.push(KEY_TIMESTAMPTZ);
            buf.extend_from_slice(&micros.to_le_bytes());
        }
        Value::Uuid(bytes) => {
            buf.push(KEY_UUID);
            buf.extend_from_slice(bytes);
        }
        Value::Array(items) => {
            buf.push(KEY_ARRAY);
            buf.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for item in items {
                push_encoded_value(buf, item);
            }
        }
        Value::Inet(addr) => {
            buf.push(KEY_INET);
            buf.push(addr.family);
            buf.extend_from_slice(&addr.addr);
            buf.push(addr.prefix);
        }
    }
}

/// Decodes one row-encoded value starting at `*pos`.
fn decode_row_value_at(bytes: &[u8], pos: &mut usize) -> Result<Value, SchemaError> {
    let tag = read_u8(bytes, pos)?;
    Ok(match tag {
        KEY_NULL => Value::Null,
        KEY_BOOL => Value::Bool(read_u8(bytes, pos)? != 0),
        KEY_INT => Value::Int(i64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap())),
        KEY_FLOAT => Value::Float(f64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap())),
        KEY_TEXT => {
            let len = read_u32(bytes, pos)? as usize;
            Value::Text(
                String::from_utf8(take(bytes, pos, len)?.to_vec()).map_err(|e| {
                    SchemaError::CorruptCatalog(format!("invalid row UTF-8: {e}"))
                })?,
            )
        }
        KEY_BLOB => {
            let len = read_u32(bytes, pos)? as usize;
            Value::Blob(take(bytes, pos, len)?.to_vec())
        }
        KEY_DATE => Value::Date(i32::from_le_bytes(take(bytes, pos, 4)?.try_into().unwrap())),
        KEY_TIMESTAMP => {
            Value::Timestamp(i64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap()))
        }
        KEY_TIMESTAMPTZ => {
            Value::TimestampTz(i64::from_le_bytes(take(bytes, pos, 8)?.try_into().unwrap()))
        }
        KEY_UUID => Value::Uuid(take(bytes, pos, 16)?.try_into().unwrap()),
        KEY_JSONB => {
            let len = read_u32(bytes, pos)? as usize;
            let raw = take(bytes, pos, len)?;
            let value = axion_json::decode_jsonb(raw).or_else(|_| {
                std::str::from_utf8(raw)
                    .map_err(|e| SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}")))
                    .and_then(|s| {
                        axion_json::parse(s).map_err(|e| {
                            SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}"))
                        })
                    })
            })?;
            Value::Jsonb(value)
        }
        KEY_ARRAY => {
            let count = read_u32(bytes, pos)? as usize;
            let mut items = Vec::with_capacity(count.min(256));
            for _ in 0..count {
                items.push(decode_row_value_at(bytes, pos)?);
            }
            Value::Array(items)
        }
        KEY_INET => {
            let family = read_u8(bytes, pos)?;
            let addr: [u8; 16] = take(bytes, pos, 16)?.try_into().unwrap();
            let prefix = read_u8(bytes, pos)?;
            Value::Inet(crate::types::InetAddr { family, addr, prefix })
        }
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "unknown row value tag: {other}"
            )))
        }
    })
}

/// Encodes a full row of typed `Value`s into compact little-endian bytes.
pub fn encode_row(values: &[Value]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + values.len() * 12);
    encode_row_into(&mut buf, values);
    buf
}

/// Encodes a full row into `buf`, reusing its allocation.
pub(crate) fn encode_row_into(buf: &mut Vec<u8>, values: &[Value]) {
    assert!(
        u32::try_from(values.len()).is_ok(),
        "row column count exceeds u32::MAX"
    );
    buf.clear();
    buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
    for v in values {
        push_encoded_value(buf, v);
    }
}

/// Encodes a row whose values are reordered by `order` (column indices).
pub(crate) fn encode_row_selected_into(buf: &mut Vec<u8>, values: &[Value], order: &[usize]) {
    assert!(
        u32::try_from(order.len()).is_ok(),
        "row column count exceeds u32::MAX"
    );
    buf.extend_from_slice(&(order.len() as u32).to_le_bytes());
    for &idx in order {
        push_encoded_value(buf, &values[idx]);
    }
}

pub fn decode_row(bytes: &[u8]) -> Result<Vec<Value>, SchemaError> {
    let mut pos = 0usize;
    let count = read_u32(bytes, &mut pos)? as usize;
    let mut values = Vec::with_capacity(count.min(256));

    for _ in 0..count {
        let tag = read_u8(bytes, &mut pos)?;
        let v = match tag {
            KEY_NULL => Value::Null,
            KEY_BOOL => Value::Bool(read_u8(bytes, &mut pos)? != 0),
            KEY_INT => Value::Int(i64::from_le_bytes(take(bytes, &mut pos, 8)?.try_into().unwrap())),
            KEY_FLOAT => {
                Value::Float(f64::from_le_bytes(take(bytes, &mut pos, 8)?.try_into().unwrap()))
            }
            KEY_TEXT => {
                let len = read_u32(bytes, &mut pos)? as usize;
                let s_bytes = take(bytes, &mut pos, len)?;
                let s = String::from_utf8(s_bytes.to_vec())
                    .map_err(|e| SchemaError::CorruptCatalog(format!("invalid row UTF-8: {e}")))?;
                Value::Text(s)
            }
            KEY_BLOB => {
                let len = read_u32(bytes, &mut pos)? as usize;
                let b_bytes = take(bytes, &mut pos, len)?;
                Value::Blob(b_bytes.to_vec())
            }
            KEY_DATE => {
                Value::Date(i32::from_le_bytes(take(bytes, &mut pos, 4)?.try_into().unwrap()))
            }
            KEY_TIMESTAMP => Value::Timestamp(i64::from_le_bytes(
                take(bytes, &mut pos, 8)?.try_into().unwrap(),
            )),
            KEY_JSONB => {
                let len = read_u32(bytes, &mut pos)? as usize;
                let raw = take(bytes, &mut pos, len)?;
                let value = axion_json::decode_jsonb(raw).or_else(|_| {
                    std::str::from_utf8(raw)
                        .map_err(|e| SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}")))
                        .and_then(|s| {
                            axion_json::parse(s)
                                .map_err(|e| SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}")))
                        })
                })?;
                Value::Jsonb(value)
            }
            KEY_TIMESTAMPTZ => Value::TimestampTz(i64::from_le_bytes(
                take(bytes, &mut pos, 8)?.try_into().unwrap(),
            )),
            KEY_UUID => {
                let raw = take(bytes, &mut pos, 16)?;
                let arr: [u8; 16] = raw.try_into().unwrap();
                Value::Uuid(arr)
            }
            KEY_ARRAY => {
                let count = read_u32(bytes, &mut pos)? as usize;
                let mut items = Vec::with_capacity(count.min(256));
                for _ in 0..count {
                    items.push(decode_row_value_at(bytes, &mut pos)?);
                }
                Value::Array(items)
            }
            KEY_INET => {
                let family = read_u8(bytes, &mut pos)?;
                let addr: [u8; 16] = take(bytes, &mut pos, 16)?.try_into().unwrap();
                let prefix = read_u8(bytes, &mut pos)?;
                Value::Inet(crate::types::InetAddr { family, addr, prefix })
            }
            other => {
                return Err(SchemaError::CorruptCatalog(format!(
                    "unknown row value tag: {other}"
                )))
            }
        };
        values.push(v);
    }

    if pos != bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in encoded row".to_string(),
        ));
    }
    Ok(values)
}

/// Decodes only `selected_indices` from an encoded row into a full-width row of
/// `total_columns`, filling unselected slots with `Value::Null`. Skipped values are
/// still structurally validated (lengths, tags, trailing bytes) and skipped TEXT is
/// UTF-8 validated without allocating.
pub fn decode_row_projected(
    bytes: &[u8],
    selected_indices: &[usize],
    total_columns: usize,
) -> Result<Vec<Value>, SchemaError> {
    let mut values = Vec::new();
    decode_row_projected_into(bytes, selected_indices, total_columns, &mut values)?;
    Ok(values)
}

/// Same as [`decode_row_projected`] but reuses `values`' allocation across rows.
pub(crate) fn decode_row_projected_into(
    bytes: &[u8],
    selected_indices: &[usize],
    total_columns: usize,
    values: &mut Vec<Value>,
) -> Result<(), SchemaError> {
    decode_row_projected_into_impl(bytes, selected_indices, total_columns, values, true)
}

/// Like [`decode_row_projected_into`], but assumes `values` is already initialized to
/// `total_columns` `Value::Null`s for the same selected set; skipped slots stay untouched.
pub(crate) fn decode_row_projected_into_reuse(
    bytes: &[u8],
    selected_indices: &[usize],
    total_columns: usize,
    values: &mut Vec<Value>,
) -> Result<(), SchemaError> {
    decode_row_projected_into_impl(bytes, selected_indices, total_columns, values, false)
}

fn decode_row_projected_into_impl(
    bytes: &[u8],
    selected_indices: &[usize],
    total_columns: usize,
    values: &mut Vec<Value>,
    reset_all: bool,
) -> Result<(), SchemaError> {
    let bytes_len = bytes.len();
    if bytes_len < 4 {
        return Err(SchemaError::CorruptCatalog(
            "unexpected EOF decoding row".to_string(),
        ));
    }
    let count = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    if count > total_columns {
        return Err(SchemaError::CorruptCatalog(format!(
            "row has {count} columns but table has {total_columns}"
        )));
    }
    if reset_all {
        values.clear();
        values.resize(total_columns, Value::Null);
    } else {
        debug_assert_eq!(values.len(), total_columns);
    }

    // Avoid a per-row linear scan of `selected_indices` for ordinary table widths.
    let mut selected_mask: u64 = 0;
    let use_mask = total_columns <= 64;
    if use_mask {
        for &idx in selected_indices {
            if idx < total_columns {
                selected_mask |= 1u64 << idx;
            }
        }
    }

    let eof = || {
        SchemaError::CorruptCatalog("unexpected EOF decoding row".to_string())
    };
    let mut pos = 4usize;
    for col_idx in 0..count {
        let wanted = if use_mask {
            (selected_mask >> col_idx) & 1 != 0
        } else {
            selected_indices.contains(&col_idx)
        };
        let tag = *bytes.get(pos).ok_or_else(eof)?;
        pos += 1;
        match tag {
            KEY_NULL => {
                if wanted {
                    values[col_idx] = Value::Null;
                }
            }
            KEY_BOOL => {
                let b = *bytes.get(pos).ok_or_else(eof)? != 0;
                pos += 1;
                if wanted {
                    values[col_idx] = Value::Bool(b);
                }
            }
            KEY_INT => {
                if bytes_len - pos < 8 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 8];
                pos += 8;
                if wanted {
                    values[col_idx] =
                        Value::Int(i64::from_le_bytes(raw.try_into().unwrap()));
                }
            }
            KEY_FLOAT => {
                if bytes_len - pos < 8 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 8];
                pos += 8;
                if wanted {
                    values[col_idx] =
                        Value::Float(f64::from_le_bytes(raw.try_into().unwrap()));
                }
            }
            KEY_TEXT => {
                if bytes_len - pos < 4 {
                    return Err(eof());
                }
                let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if bytes_len - pos < len {
                    return Err(eof());
                }
                let s_bytes = &bytes[pos..pos + len];
                pos += len;
                if wanted {
                    let s = std::str::from_utf8(s_bytes).map_err(|e| {
                        SchemaError::CorruptCatalog(format!("invalid row UTF-8: {e}"))
                    })?;
                    values[col_idx] = Value::Text(s.to_owned());
                } else if !s_bytes.is_ascii() {
                    // Skipped TEXT still needs UTF-8 validation, but ASCII checks are cheaper.
                    std::str::from_utf8(s_bytes).map_err(|e| {
                        SchemaError::CorruptCatalog(format!("invalid row UTF-8: {e}"))
                    })?;
                }
            }
            KEY_BLOB => {
                if bytes_len - pos < 4 {
                    return Err(eof());
                }
                let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if bytes_len - pos < len {
                    return Err(eof());
                }
                let b_bytes = &bytes[pos..pos + len];
                pos += len;
                if wanted {
                    values[col_idx] = Value::Blob(b_bytes.to_vec());
                }
            }
            KEY_JSONB => {
                if bytes_len - pos < 4 {
                    return Err(eof());
                }
                let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if bytes_len - pos < len {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + len];
                pos += len;
                if wanted {
                    let value = axion_json::decode_jsonb(raw).or_else(|_| {
                        std::str::from_utf8(raw)
                            .map_err(|e| {
                                SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}"))
                            })
                            .and_then(|s| {
                                axion_json::parse(s).map_err(|e| {
                                    SchemaError::CorruptCatalog(format!("invalid JSONB row: {e}"))
                                })
                            })
                    })?;
                    values[col_idx] = Value::Jsonb(value);
                }
            }
            KEY_TIMESTAMPTZ => {
                if bytes_len - pos < 8 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 8];
                pos += 8;
                if wanted {
                    values[col_idx] =
                        Value::TimestampTz(i64::from_le_bytes(raw.try_into().unwrap()));
                }
            }
            KEY_UUID => {
                if bytes_len - pos < 16 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 16];
                pos += 16;
                if wanted {
                    values[col_idx] = Value::Uuid(raw.try_into().unwrap());
                }
            }
            KEY_ARRAY => {
                if bytes_len - pos < 4 {
                    return Err(eof());
                }
                let count =
                    u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let mut items = Vec::with_capacity(if wanted { count.min(256) } else { 0 });
                for _ in 0..count {
                    let item = decode_row_value_at(bytes, &mut pos)?;
                    if wanted {
                        items.push(item);
                    }
                }
                if wanted {
                    values[col_idx] = Value::Array(items);
                }
            }
            KEY_INET => {
                if bytes_len - pos < 18 {
                    return Err(eof());
                }
                let family = bytes[pos];
                let addr: [u8; 16] = bytes[pos + 1..pos + 17].try_into().unwrap();
                let prefix = bytes[pos + 17];
                pos += 18;
                if wanted {
                    values[col_idx] = Value::Inet(crate::types::InetAddr {
                        family,
                        addr,
                        prefix,
                    });
                }
            }
            KEY_DATE => {
                if bytes_len - pos < 4 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 4];
                pos += 4;
                if wanted {
                    values[col_idx] =
                        Value::Date(i32::from_le_bytes(raw.try_into().unwrap()));
                }
            }
            KEY_TIMESTAMP => {
                if bytes_len - pos < 8 {
                    return Err(eof());
                }
                let raw = &bytes[pos..pos + 8];
                pos += 8;
                if wanted {
                    values[col_idx] =
                        Value::Timestamp(i64::from_le_bytes(raw.try_into().unwrap()));
                }
            }
            other => {
                return Err(SchemaError::CorruptCatalog(format!(
                    "unknown row value tag: {other}"
                )))
            }
        }
    }

    if pos != bytes_len {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in encoded row".to_string(),
        ));
    }
    Ok(())
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], SchemaError> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| SchemaError::CorruptCatalog("row decode overflow".to_string()))?;
    if end > bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "unexpected EOF decoding row".to_string(),
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u8(bytes: &[u8], pos: &mut usize) -> Result<u8, SchemaError> {
    Ok(take(bytes, pos, 1)?[0])
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, SchemaError> {
    Ok(u32::from_le_bytes(take(bytes, pos, 4)?.try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_order_preserving_key_encoding() {
        let ints = [i64::MIN, -100, -1, 0, 1, 42, i64::MAX];
        for w in ints.windows(2) {
            assert!(
                encode_key_value(&Value::Int(w[0])) < encode_key_value(&Value::Int(w[1])),
                "{} vs {}",
                w[0],
                w[1]
            );
        }

        let floats = [f64::NEG_INFINITY, -100.5, -0.001, 0.0, 0.001, 100.5, f64::INFINITY];
        for w in floats.windows(2) {
            assert!(
                encode_key_value(&Value::Float(w[0])) < encode_key_value(&Value::Float(w[1])),
                "{} vs {}",
                w[0],
                w[1]
            );
        }
        assert_eq!(
            encode_key_value(&Value::Float(-0.0)),
            encode_key_value(&Value::Float(0.0))
        );

        let texts = ["", "a", "a\0", "a\0b", "ab", "b"];
        for w in texts.windows(2) {
            assert!(
                encode_key_value(&Value::Text(w[0].to_string()))
                    < encode_key_value(&Value::Text(w[1].to_string())),
                "{:?} vs {:?}",
                w[0],
                w[1]
            );
        }
    }

    #[test]
    fn test_row_encode_decode_roundtrip() {
        let row = vec![
            Value::Int(-99),
            Value::Float(3.5),
            Value::Bool(true),
            Value::Text("hello".to_string()),
            Value::Blob(vec![0, 1, 2, 255]),
            Value::Null,
        ];
        let encoded = encode_row(&row);
        let decoded = decode_row(&encoded).unwrap();
        assert_eq!(row, decoded);
    }

    #[test]
    fn test_row_decode_projected_all_types_padding_and_validation() {
        let row = vec![
            Value::Int(-99),
            Value::Float(3.5),
            Value::Bool(true),
            Value::Text("hello".to_string()),
            Value::Blob(vec![0, 1, 2, 255]),
            Value::Null,
            Value::Date(-12345),
            Value::Timestamp(1_700_000_000_000_000),
        ];
        let encoded = encode_row(&row);
        let projected = decode_row_projected(&encoded, &[0, 2, 3, 4, 6, 7], 10).unwrap();
        assert_eq!(projected.len(), 10);
        assert_eq!(projected[0], Value::Int(-99));
        assert_eq!(projected[1], Value::Null);
        assert_eq!(projected[2], Value::Bool(true));
        assert_eq!(projected[3], Value::Text("hello".to_string()));
        assert_eq!(projected[4], Value::Blob(vec![0, 1, 2, 255]));
        assert_eq!(projected[5], Value::Null);
        assert_eq!(projected[6], Value::Date(-12345));
        assert_eq!(projected[7], Value::Timestamp(1_700_000_000_000_000));
        assert_eq!(projected[8], Value::Null);
        assert_eq!(projected[9], Value::Null);

        // Skipping everything still validates the row structure.
        let empty = decode_row_projected(&encoded, &[], 8).unwrap();
        assert_eq!(empty, vec![Value::Null; 8]);

        // Corrupt skipped TEXT UTF-8 must fail like full decode.
        let text_row = encode_row(&[Value::Text("abc".to_string()), Value::Int(7)]);
        let mut bad_utf8 = text_row.clone();
        bad_utf8[9] = 0xFF;
        assert!(decode_row(&bad_utf8).is_err());
        assert!(decode_row_projected(&bad_utf8, &[1], 2).is_err());

        // Truncated skipped BLOB payload must fail.
        let blob_row = encode_row(&[Value::Blob(vec![1, 2, 3, 4]), Value::Int(7)]);
        assert!(decode_row_projected(&blob_row[..blob_row.len() - 1], &[0], 2).is_err());

        // Trailing bytes, unknown tags, and too many columns must fail.
        let mut trailing = encoded.clone();
        trailing.push(0);
        assert!(decode_row_projected(&trailing, &[0], 8).is_err());
        let mut bad_tag = encode_row(&[Value::Int(1), Value::Int(2)]);
        bad_tag[4] = 0x7F;
        assert!(decode_row_projected(&bad_tag, &[1], 2).is_err());
        assert!(decode_row_projected(&encoded, &[0], 4).is_err());
    }

    #[test]
    fn test_row_decode_projected_into_reuses_buffer_and_wide_rows() {
        let first = encode_row(&[
            Value::Int(1),
            Value::Text("héllo".to_string()),
            Value::Blob(vec![1, 2, 3]),
            Value::Null,
        ]);
        let second = encode_row(&[
            Value::Int(2),
            Value::Null,
            Value::Blob(vec![9]),
            Value::Float(1.25),
        ]);
        let mut buf = Vec::new();
        decode_row_projected_into(&first, &[0, 1, 2], 4, &mut buf).unwrap();
        assert_eq!(
            buf,
            vec![
                Value::Int(1),
                Value::Text("héllo".into()),
                Value::Blob(vec![1, 2, 3]),
                Value::Null,
            ]
        );
        let mut reuse = vec![Value::Null; 4];
        decode_row_projected_into_reuse(&first, &[0, 1, 2], 4, &mut reuse).unwrap();
        assert_eq!(
            reuse,
            vec![
                Value::Int(1),
                Value::Text("héllo".into()),
                Value::Blob(vec![1, 2, 3]),
                Value::Null,
            ]
        );
        decode_row_projected_into_reuse(&second, &[0, 1, 2], 4, &mut reuse).unwrap();
        assert_eq!(
            reuse,
            vec![
                Value::Int(2),
                Value::Null,
                Value::Blob(vec![9]),
                Value::Null,
            ]
        );
        decode_row_projected_into(&second, &[0, 1, 2, 3], 5, &mut buf).unwrap();
        assert_eq!(
            buf,
            vec![
                Value::Int(2),
                Value::Null,
                Value::Blob(vec![9]),
                Value::Float(1.25),
                Value::Null,
            ]
        );

        let wide: Vec<Value> = (0..70i64)
            .map(|i| match i % 3 {
                0 => Value::Null,
                1 => Value::Int(i * 10),
                _ => Value::Text(format!("v{i}")),
            })
            .collect();
        let encoded = encode_row(&wide);
        let projected = decode_row_projected(&encoded, &[0, 1, 2, 18, 19, 68, 69], 70).unwrap();
        assert_eq!(projected.len(), 70);
        for (idx, value) in projected.iter().enumerate() {
            if [0, 1, 2, 18, 19, 68, 69].contains(&idx) {
                assert_eq!(value, &wide[idx]);
            } else {
                assert_eq!(value, &Value::Null);
            }
        }
    }

    #[test]
    fn test_collated_key_encoding_folds_only_text_and_preserves_self_delimiting() {
        use crate::types::{cmp_values_collated, TextCollation};
        let cases = [
            TextCollation::Binary,
            TextCollation::NoCase,
            TextCollation::UnicodeNoCase,
        ];
        for collation in cases {
            let a = encode_key_value_collated(&Value::Text("Abc".into()), collation);
            let b = encode_key_value_collated(&Value::Text("aBC".into()), collation);
            let eq = cmp_values_collated(
                &Value::Text("Abc".into()),
                &Value::Text("aBC".into()),
                collation,
            );
            assert_eq!(a == b, eq == std::cmp::Ordering::Equal);
            assert_eq!(encoded_value_len(&a).unwrap(), a.len());
            assert_eq!(encoded_value_len(&b).unwrap(), b.len());
            if collation == TextCollation::Binary {
                assert_eq!(a, encode_key_value(&Value::Text("Abc".into())));
            }
        }
        let uni = TextCollation::UnicodeNoCase;
        assert_eq!(
            encode_key_value_collated(&Value::Text("Straße".into()), uni),
            encode_key_value_collated(&Value::Text("STRASSE".into()), uni)
        );
        let ascii = TextCollation::NoCase;
        assert_ne!(
            encode_key_value_collated(&Value::Text("Straße".into()), ascii),
            encode_key_value_collated(&Value::Text("STRASSE".into()), ascii)
        );
        assert_eq!(
            encode_key_value_collated(&Value::Int(7), uni),
            encode_key_value(&Value::Int(7))
        );
    }
}
