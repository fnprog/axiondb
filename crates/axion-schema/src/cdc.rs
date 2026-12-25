//! Durable change-data-capture (CDC) log types, encoding, and sink adapters.

use std::collections::BTreeMap;
use std::io::Write;

use axion_hal::IoError;

use crate::codec::{decode_row, encode_row, encode_row_selected_into};
use crate::types::{ColumnDef, SchemaError, Value};

pub const CDC_META_MAGIC: u32 = 0x4158_444D; // "AXDM"
pub const CDC_META_VERSION: u32 = 1;
pub const CDC_META_SIZE: usize = 4 + 4 + 8 + 8 + 1 + 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
}

impl ChangeOp {
    pub fn as_str(self) -> &'static str {
        match self {
            ChangeOp::Insert => "insert",
            ChangeOp::Update => "update",
            ChangeOp::Delete => "delete",
        }
    }

    fn tag(self) -> u8 {
        match self {
            ChangeOp::Insert => 1,
            ChangeOp::Update => 2,
            ChangeOp::Delete => 3,
        }
    }

    fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(ChangeOp::Insert),
            2 => Some(ChangeOp::Update),
            3 => Some(ChangeOp::Delete),
            _ => None,
        }
    }
}

/// One durable row change in the ordered CDC log.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeEvent {
    /// Globally monotonic sequence number (also the resume token component).
    pub seq: u64,
    pub table: String,
    pub table_id: u32,
    /// Encoded primary key of the row after the operation (old key for deletes).
    pub row_key: Vec<u8>,
    /// Present when an UPDATE changes the primary key.
    pub new_row_key: Option<Vec<u8>>,
    pub op: ChangeOp,
    pub old_row: Option<Vec<Value>>,
    pub new_row: Option<Vec<Value>>,
    /// Old values of changed columns (all columns for DELETE).
    pub old_values: BTreeMap<String, Value>,
    /// New values of changed columns (all columns for INSERT).
    pub new_values: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangefeedDef {
    pub name: String,
    /// Optional table filter; `None` captures all tables.
    pub table: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChangeBatch {
    pub events: Vec<ChangeEvent>,
    /// Pass this back as the `cursor` argument to resume after the last consumed event.
    pub next_cursor: u64,
    /// Latest sequence allocated in the log (head).
    pub latest_cursor: u64,
    pub has_more: bool,
    /// Every sequence `<= pruned_through` has been pruned by retention.
    pub pruned_through: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CdcMeta {
    pub next_seq: u64,
    pub pruned_through: u64,
    pub retention_max_events: Option<u64>,
}

impl Default for CdcMeta {
    fn default() -> Self {
        Self {
            next_seq: 1,
            pruned_through: 0,
            retention_max_events: None,
        }
    }
}

impl CdcMeta {
    pub fn head_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }
}

pub fn encode_cdc_meta(meta: &CdcMeta) -> Vec<u8> {
    let mut buf = vec![0u8; CDC_META_SIZE];
    encode_cdc_meta_into(meta, &mut buf);
    buf
}

pub(crate) fn encode_cdc_meta_into(meta: &CdcMeta, buf: &mut [u8]) {
    assert_eq!(buf.len(), CDC_META_SIZE);
    buf[0..4].copy_from_slice(&CDC_META_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&CDC_META_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&meta.next_seq.to_le_bytes());
    buf[16..24].copy_from_slice(&meta.pruned_through.to_le_bytes());
    match meta.retention_max_events {
        Some(max) => {
            buf[24] = 1;
            buf[25..33].copy_from_slice(&max.to_le_bytes());
        }
        None => {
            buf[24..33].fill(0);
        }
    }
}

pub fn decode_cdc_meta(bytes: &[u8]) -> Result<CdcMeta, SchemaError> {
    if bytes.len() != CDC_META_SIZE {
        return Err(SchemaError::CorruptCatalog(format!(
            "invalid CDC metadata size {}",
            bytes.len()
        )));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if magic != CDC_META_MAGIC || version != CDC_META_VERSION {
        return Err(SchemaError::CorruptCatalog(
            "invalid CDC metadata header".to_string(),
        ));
    }
    let next_seq = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let pruned_through = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    if next_seq == 0 || pruned_through >= next_seq {
        return Err(SchemaError::CorruptCatalog(
            "invalid CDC sequence metadata".to_string(),
        ));
    }
    let retention_max_events = match bytes[24] {
        0 => None,
        1 => Some(u64::from_le_bytes(bytes[25..33].try_into().unwrap())),
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "invalid CDC retention flag {other}"
            )))
        }
    };
    if retention_max_events == Some(0) {
        return Err(SchemaError::CorruptCatalog(
            "CDC retention max_events must be >= 1".to_string(),
        ));
    }
    Ok(CdcMeta {
        next_seq,
        pruned_through,
        retention_max_events,
    })
}

fn push_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    push_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn push_str(out: &mut Vec<u8>, s: &str) {
    push_bytes(out, s.as_bytes());
}

fn take<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], SchemaError> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| SchemaError::CorruptCatalog("CDC decode overflow".to_string()))?;
    if end > bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "unexpected EOF decoding CDC event".to_string(),
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, SchemaError> {
    Ok(u32::from_le_bytes(take(bytes, pos, 4)?.try_into().unwrap()))
}

fn read_bytes(bytes: &[u8], pos: &mut usize) -> Result<Vec<u8>, SchemaError> {
    let len = read_u32(bytes, pos)? as usize;
    Ok(take(bytes, pos, len)?.to_vec())
}

fn read_str(bytes: &[u8], pos: &mut usize) -> Result<String, SchemaError> {
    let raw = read_bytes(bytes, pos)?;
    String::from_utf8(raw)
        .map_err(|_| SchemaError::CorruptCatalog("invalid UTF-8 in CDC event".to_string()))
}

fn encode_map(map: &BTreeMap<String, Value>) -> Vec<u8> {
    let mut out = Vec::new();
    push_u32(&mut out, map.len() as u32);
    let mut values = Vec::with_capacity(map.len());
    for (name, value) in map {
        push_str(&mut out, name);
        values.push(value.clone());
    }
    out.extend_from_slice(&encode_row(&values));
    out
}

fn decode_map(bytes: &[u8], pos: &mut usize) -> Result<BTreeMap<String, Value>, SchemaError> {
    let count = read_u32(bytes, pos)? as usize;
    let mut names = Vec::with_capacity(count.min(256));
    for _ in 0..count {
        names.push(read_str(bytes, pos)?);
    }
    let row_len = encoded_row_len(&bytes[*pos..])?;
    let values = decode_row(take(bytes, pos, row_len)?)?;
    if values.len() != names.len() {
        return Err(SchemaError::CorruptCatalog(
            "CDC column map length mismatch".to_string(),
        ));
    }
    let mut map = BTreeMap::new();
    for (name, value) in names.into_iter().zip(values) {
        map.insert(name, value);
    }
    Ok(map)
}

fn encoded_row_len(bytes: &[u8]) -> Result<usize, SchemaError> {
    if bytes.len() < 4 {
        return Err(SchemaError::CorruptCatalog(
            "truncated CDC row".to_string(),
        ));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;
    for _ in 0..count {
        let tag = *take(bytes, &mut pos, 1)?.first().unwrap();
        match tag {
            0x00 => {}
            0x01 => {
                take(bytes, &mut pos, 1)?;
            }
            0x02 | 0x03 | 0x07 => {
                take(bytes, &mut pos, 8)?;
            }
            0x06 => {
                take(bytes, &mut pos, 4)?;
            }
            0x04 | 0x05 => {
                let len = read_u32(bytes, &mut pos)? as usize;
                take(bytes, &mut pos, len)?;
            }
            other => {
                return Err(SchemaError::CorruptCatalog(format!(
                    "unknown CDC row value tag {other}"
                )))
            }
        }
    }
    Ok(pos)
}

pub fn encode_change_event(event: &ChangeEvent) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"AXCE");
    out.push(1);
    out.extend_from_slice(&event.seq.to_le_bytes());
    out.extend_from_slice(&event.table_id.to_le_bytes());
    push_str(&mut out, &event.table);
    push_bytes(&mut out, &event.row_key);
    match &event.new_row_key {
        Some(key) => {
            out.push(1);
            push_bytes(&mut out, key);
        }
        None => out.push(0),
    }
    out.push(event.op.tag());
    match &event.old_row {
        Some(row) => {
            out.push(1);
            out.extend_from_slice(&encode_row(row));
        }
        None => out.push(0),
    }
    match &event.new_row {
        Some(row) => {
            out.push(1);
            out.extend_from_slice(&encode_row(row));
        }
        None => out.push(0),
    }
    out.extend_from_slice(&encode_map(&event.old_values));
    out.extend_from_slice(&encode_map(&event.new_values));
    out
}

/// Encodes an insert event without materializing a `ChangeEvent` or its column map.
pub(crate) fn encode_insert_value_names(
    columns: &[ColumnDef],
    value_order: &[usize],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + value_order.len() * 8);
    out.extend_from_slice(&(value_order.len() as u32).to_le_bytes());
    for &idx in value_order {
        push_str(&mut out, &columns[idx].name);
    }
    out
}

pub(crate) fn encode_insert_change_event_into(
    out: &mut Vec<u8>,
    seq: u64,
    table: &str,
    table_id: u32,
    row_key: &[u8],
    row: &[Value],
    encoded_row: &[u8],
    value_order: &[usize],
    value_names: &[u8],
) {
    let capacity = 5
        + 8
        + 4
        + 4
        + table.len()
        + 4
        + row_key.len()
        + 4
        + encoded_row.len()
        + 12
        + value_names.len()
        + 4
        + row.len() * 12;
    out.clear();
    out.reserve(capacity);
    out.extend_from_slice(b"AXCE");
    out.push(1);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&table_id.to_le_bytes());
    push_str(out, table);
    push_bytes(out, row_key);
    out.push(0);
    out.push(ChangeOp::Insert.tag());
    out.push(0);
    out.push(1);
    out.extend_from_slice(encoded_row);
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(value_names);
    encode_row_selected_into(out, row, value_order);
}

pub fn decode_change_event(bytes: &[u8]) -> Result<ChangeEvent, SchemaError> {
    if bytes.len() < 5 || &bytes[..4] != b"AXCE" || bytes[4] != 1 {
        return Err(SchemaError::CorruptCatalog(
            "invalid CDC event header".to_string(),
        ));
    }
    let mut pos = 5usize;
    let seq = u64::from_le_bytes(take(bytes, &mut pos, 8)?.try_into().unwrap());
    let table_id = u32::from_le_bytes(take(bytes, &mut pos, 4)?.try_into().unwrap());
    let table = read_str(bytes, &mut pos)?;
    let row_key = read_bytes(bytes, &mut pos)?;
    let new_row_key = match take(bytes, &mut pos, 1)?[0] {
        0 => None,
        1 => Some(read_bytes(bytes, &mut pos)?),
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "invalid CDC new_row_key flag {other}"
            )))
        }
    };
    let op = ChangeOp::from_tag(take(bytes, &mut pos, 1)?[0]).ok_or_else(|| {
        SchemaError::CorruptCatalog("invalid CDC operation tag".to_string())
    })?;
    let old_row = match take(bytes, &mut pos, 1)?[0] {
        0 => None,
        1 => {
            let len = encoded_row_len(&bytes[pos..])?;
            Some(decode_row(take(bytes, &mut pos, len)?)?)
        }
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "invalid CDC old_row flag {other}"
            )))
        }
    };
    let new_row = match take(bytes, &mut pos, 1)?[0] {
        0 => None,
        1 => {
            let len = encoded_row_len(&bytes[pos..])?;
            Some(decode_row(take(bytes, &mut pos, len)?)?)
        }
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "invalid CDC new_row flag {other}"
            )))
        }
    };
    let old_values = decode_map(bytes, &mut pos)?;
    let new_values = decode_map(bytes, &mut pos)?;
    if pos != bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in CDC event".to_string(),
        ));
    }
    Ok(ChangeEvent {
        seq,
        table,
        table_id,
        row_key,
        new_row_key,
        op,
        old_row,
        new_row,
        old_values,
        new_values,
    })
}

fn encode_len_str(out: &mut Vec<u8>, s: &str) {
    push_str(out, s);
}

pub fn encode_changefeed(def: &ChangefeedDef) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"AXCF");
    out.push(1);
    encode_len_str(&mut out, &def.name);
    match &def.table {
        Some(table) => {
            out.push(1);
            encode_len_str(&mut out, table);
        }
        None => out.push(0),
    }
    out
}

pub fn decode_changefeed(bytes: &[u8]) -> Result<ChangefeedDef, SchemaError> {
    if bytes.len() < 5 || &bytes[..4] != b"AXCF" || bytes[4] != 1 {
        return Err(SchemaError::CorruptCatalog(
            "invalid changefeed definition header".to_string(),
        ));
    }
    let mut pos = 5usize;
    let name = read_str(bytes, &mut pos)?;
    let table = match take(bytes, &mut pos, 1)?[0] {
        0 => None,
        1 => Some(read_str(bytes, &mut pos)?),
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "invalid changefeed table flag {other}"
            )))
        }
    };
    if pos != bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in changefeed definition".to_string(),
        ));
    }
    Ok(ChangefeedDef { name, table })
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn json_escape(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn json_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Int(v) => out.push_str(&v.to_string()),
        Value::Float(v) => {
            if v.is_finite() {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                out.push_str(&format!("{norm:?}"));
            } else {
                out.push_str(&format!("\"{v}\""));
            }
        }
        Value::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
        Value::Text(s) => json_escape(s, out),
        Value::Blob(bytes) => {
            out.push_str("{\"$blob\":\"");
            out.push_str(&hex_bytes(bytes));
            out.push_str("\"}");
        }
        Value::Date(days) => out.push_str(&format!("{{\"$date\":{days}}}")),
        Value::Timestamp(micros) => out.push_str(&format!("{{\"$timestamp\":{micros}}}")),
        Value::TimestampTz(micros) => out.push_str(&format!("{{\"$timestamptz\":{micros}}}")),
        Value::Uuid(bytes) => out.push_str(&format!("{{\"$uuid\":\"{}\"}}", crate::types::format_uuid(bytes))),
        Value::Jsonb(value) => out.push_str(&value.to_json_string()),
        Value::Inet(addr) => json_escape(&crate::types::format_inet(addr), out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_value(item, out);
            }
            out.push(']');
        }
    }
}

pub fn json_row(row: &[Value]) -> String {
    let mut out = String::from("[");
    for (i, v) in row.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_value(v, &mut out);
    }
    out.push(']');
    out
}

pub fn json_values(values: &BTreeMap<String, Value>) -> String {
    let mut out = String::from("{");
    for (i, (name, value)) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_escape(name, &mut out);
        out.push(':');
        json_value(value, &mut out);
    }
    out.push('}');
    out
}

impl ChangeEvent {
    /// Deterministic single-line JSON encoding used by the JSONL sink and SQL `SHOW CHANGES`.
    pub fn to_json(&self) -> String {
        let mut out = String::new();
        out.push_str("{\"seq\":");
        out.push_str(&self.seq.to_string());
        out.push_str(",\"table\":");
        json_escape(&self.table, &mut out);
        out.push_str(",\"table_id\":");
        out.push_str(&self.table_id.to_string());
        out.push_str(",\"op\":");
        json_escape(self.op.as_str(), &mut out);
        out.push_str(",\"row_key\":");
        json_escape(&hex_bytes(&self.row_key), &mut out);
        out.push_str(",\"new_row_key\":");
        match &self.new_row_key {
            Some(key) => json_escape(&hex_bytes(key), &mut out),
            None => out.push_str("null"),
        }
        out.push_str(",\"old_row\":");
        match &self.old_row {
            Some(row) => out.push_str(&json_row(row)),
            None => out.push_str("null"),
        }
        out.push_str(",\"new_row\":");
        match &self.new_row {
            Some(row) => out.push_str(&json_row(row)),
            None => out.push_str("null"),
        }
        out.push_str(",\"old_values\":");
        out.push_str(&json_values(&self.old_values));
        out.push_str(",\"new_values\":");
        out.push_str(&json_values(&self.new_values));
        out.push('}');
        out
    }
}

pub trait ChangeSink {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError>;
}

#[derive(Debug, Default)]
pub struct MemorySink {
    pub events: Vec<ChangeEvent>,
}

impl MemorySink {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ChangeSink for MemorySink {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError> {
        self.events.extend_from_slice(events);
        Ok(())
    }
}

/// Writes one deterministic JSON object per line to any `std::io::Write` (e.g. a `File` in edge code).
pub struct JsonlSink<W: Write> {
    writer: W,
}

impl<W: Write> JsonlSink<W> {
    pub fn new(writer: W) -> Self {
        Self { writer }
    }

    pub fn into_inner(self) -> W {
        self.writer
    }
}

impl<W: Write> ChangeSink for JsonlSink<W> {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError> {
        for event in events {
            let line = event.to_json();
            self.writer
                .write_all(line.as_bytes())
                .and_then(|_| self.writer.write_all(b"\n"))
                .map_err(|e| SchemaError::Io(IoError::Other(e.to_string())))?;
        }
        self.writer
            .flush()
            .map_err(|e| SchemaError::Io(IoError::Other(e.to_string())))
    }
}
