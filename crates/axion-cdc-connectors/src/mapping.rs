//! External record parsing and deterministic mapping onto AxionDB tables.

use std::collections::BTreeMap;

use axion_hal::Environment;
use axion_schema::{ColumnType, TableEngine, TableSchema, Value};

use crate::error::ConnectorError;
use crate::json::{parse_json, JsonValue};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceOp {
    Upsert,
    Delete,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceRecord {
    /// Optional idempotency/dedupe key supplied by the source.
    pub id: Option<String>,
    pub op: SourceOp,
    pub table: Option<String>,
    pub data: Option<BTreeMap<String, JsonValue>>,
    pub key: Option<BTreeMap<String, JsonValue>>,
    /// Optional per-record cursor/token (used by HTTP polling sources).
    pub cursor: Option<String>,
}

/// Mapping from external JSONL/HTTP records to AxionDB tables and columns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceMapping {
    /// Target table used when a record omits `table`.
    pub default_table: Option<String>,
    /// Optional external table name -> AxionDB table name mapping.
    pub table_map: BTreeMap<String, String>,
    /// External field name -> AxionDB column name mapping.
    pub columns: BTreeMap<String, String>,
}

impl SourceMapping {
    pub fn new(default_table: impl Into<String>) -> Self {
        Self {
            default_table: Some(default_table.into()),
            table_map: BTreeMap::new(),
            columns: BTreeMap::new(),
        }
    }

    pub fn with_table(mut self, external: impl Into<String>, target: impl Into<String>) -> Self {
        self.table_map.insert(external.into(), target.into());
        self
    }

    pub fn with_column(mut self, external: impl Into<String>, column: impl Into<String>) -> Self {
        self.columns.insert(external.into(), column.into());
        self
    }

    pub fn resolve_table(&self, external: Option<&str>) -> Result<String, ConnectorError> {
        match external {
            Some(name) => Ok(self
                .table_map
                .get(name)
                .cloned()
                .unwrap_or_else(|| name.to_string())),
            None => self.default_table.clone().ok_or_else(|| {
                ConnectorError::Mapping(
                    "record has no table and mapping has no default_table".to_string(),
                )
            }),
        }
    }

    pub fn map_column<'a>(&'a self, external: &'a str) -> &'a str {
        self.columns
            .get(external)
            .map(String::as_str)
            .unwrap_or(external)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Inserted,
    Updated,
    Unchanged,
    Deleted,
    Missing,
}

/// Parses one JSONL/NDJSON record:
/// `{"id":"evt-1","op":"upsert","table":"items","data":{"id":1,...}}`
/// `{"id":"evt-2","op":"delete","key":{"id":1}}`
/// `data` may also be named `row`; `cursor`/`token` are optional per-record cursors.
pub fn parse_source_record(line: &str) -> Result<SourceRecord, ConnectorError> {
    let value = parse_json(line)?;
    let obj = value
        .as_object()
        .ok_or_else(|| ConnectorError::Mapping("record must be a JSON object".to_string()))?;
    let op_raw = match obj.get("op") {
        Some(JsonValue::Str(s)) => s.as_str(),
        Some(_) => return Err(ConnectorError::Mapping("op must be a string".to_string())),
        None => return Err(ConnectorError::Mapping("record missing op".to_string())),
    };
    let op = match op_raw {
        "upsert" | "insert" | "update" => SourceOp::Upsert,
        "delete" => SourceOp::Delete,
        other => {
            return Err(ConnectorError::Mapping(format!(
                "unsupported op \"{other}\""
            )))
        }
    };
    let id = match obj.get("id") {
        Some(JsonValue::Str(s)) => Some(s.clone()),
        Some(JsonValue::Int(v)) => Some(v.to_string()),
        Some(JsonValue::Null) | None => None,
        Some(_) => {
            return Err(ConnectorError::Mapping(
                "id must be a string, integer, or null".to_string(),
            ))
        }
    };
    let table = match obj.get("table") {
        Some(JsonValue::Str(s)) if !s.is_empty() => Some(s.clone()),
        Some(JsonValue::Str(_)) | Some(JsonValue::Null) | None => None,
        Some(_) => {
            return Err(ConnectorError::Mapping(
                "table must be a string".to_string(),
            ))
        }
    };
    let data_value = obj.get("data").or_else(|| obj.get("row"));
    let data = match data_value {
        Some(JsonValue::Object(map)) => Some(map.clone()),
        Some(_) => {
            return Err(ConnectorError::Mapping(
                "data/row must be an object".to_string(),
            ))
        }
        None => None,
    };
    let key = match obj.get("key") {
        Some(JsonValue::Object(map)) => Some(map.clone()),
        Some(_) => return Err(ConnectorError::Mapping("key must be an object".to_string())),
        None => None,
    };
    if op == SourceOp::Upsert && data.is_none() {
        return Err(ConnectorError::Mapping(
            "upsert record requires data/row object".to_string(),
        ));
    }
    if op == SourceOp::Delete && key.is_none() && data.is_none() {
        return Err(ConnectorError::Mapping(
            "delete record requires key or data/row object".to_string(),
        ));
    }
    let cursor = match obj.get("cursor").or_else(|| obj.get("token")) {
        Some(JsonValue::Str(s)) => Some(s.clone()),
        Some(JsonValue::Int(v)) => Some(v.to_string()),
        Some(JsonValue::Null) | None => None,
        Some(_) => {
            return Err(ConnectorError::Mapping(
                "cursor/token must be a string or integer".to_string(),
            ))
        }
    };
    Ok(SourceRecord {
        id,
        op,
        table,
        data,
        key,
        cursor,
    })
}

fn convert_json(value: &JsonValue, col_type: ColumnType) -> Result<Value, ConnectorError> {
    let raw = match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(v) => Value::Bool(*v),
        JsonValue::Int(v) => Value::Int(*v),
        JsonValue::Float(v) => Value::Float(*v),
        JsonValue::Str(s) => Value::Text(s.clone()),
        JsonValue::Object(obj) => {
            if let Some(JsonValue::Str(hex)) = obj.get("$blob") {
                return Ok(Value::Blob(decode_hex(hex)?));
            }
            if let Some(JsonValue::Int(v)) = obj.get("$date") {
                let days = i32::try_from(*v).map_err(|_| {
                    ConnectorError::Mapping("$date value is out of i32 range".to_string())
                })?;
                return Ok(Value::Date(days));
            }
            if let Some(JsonValue::Int(v)) = obj.get("$timestamp") {
                return Ok(Value::Timestamp(*v));
            }
            return Err(ConnectorError::Mapping(
                "JSON object is not a supported typed value".to_string(),
            ));
        }
        JsonValue::Array(_) => {
            return Err(ConnectorError::Mapping(
                "JSON arrays are not supported as column values".to_string(),
            ))
        }
    };
    Ok(raw.coerce_for_column(col_type)?)
}

fn decode_hex(text: &str) -> Result<Vec<u8>, ConnectorError> {
    if text.len() % 2 != 0 {
        return Err(ConnectorError::Mapping(
            "blob hex string has odd length".to_string(),
        ));
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks(2) {
        let hi = hex_digit(pair[0])?;
        let lo = hex_digit(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_digit(b: u8) -> Result<u8, ConnectorError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(ConnectorError::Mapping(
            "invalid hex digit in blob".to_string(),
        )),
    }
}

fn map_fields(
    mapping: &SourceMapping,
    schema: &TableSchema,
    raw: &BTreeMap<String, JsonValue>,
) -> Result<BTreeMap<usize, Value>, ConnectorError> {
    let mut out = BTreeMap::new();
    for (external, value) in raw {
        let column = mapping.map_column(external);
        let idx = schema
            .columns
            .iter()
            .position(|c| c.name == column)
            .ok_or_else(|| {
                ConnectorError::Mapping(format!(
                    "table \"{}\" has no column \"{column}\" (from field \"{external}\")",
                    schema.name
                ))
            })?;
        let converted = convert_json(value, schema.columns[idx].col_type)?;
        if out.insert(idx, converted).is_some() {
            return Err(ConnectorError::Mapping(format!(
                "multiple external fields map to column \"{column}\""
            )));
        }
    }
    Ok(out)
}

/// Applies one source record to `engine` deterministically. Upserts are idempotent by primary key:
/// existing rows are merged and updated; new rows use column defaults/Null for omitted columns.
pub fn apply_record<E: Environment>(
    engine: &mut TableEngine<E>,
    mapping: &SourceMapping,
    record: &SourceRecord,
) -> Result<ApplyOutcome, ConnectorError> {
    let table = mapping.resolve_table(record.table.as_deref())?;
    let schema = engine.get_table(&table)?;
    let pk_idx = schema.pk_idx;
    let pk_col = &schema.columns[pk_idx];

    match record.op {
        SourceOp::Upsert => {
            let raw = record
                .data
                .as_ref()
                .ok_or_else(|| ConnectorError::Mapping("upsert missing data".to_string()))?;
            let fields = map_fields(mapping, &schema, raw)?;
            let pk_value = fields.get(&pk_idx).cloned().ok_or_else(|| {
                ConnectorError::Mapping(format!(
                    "upsert for table \"{table}\" missing primary key column \"{}\"",
                    pk_col.name
                ))
            })?;
            if let Some(old_row) = engine.get_by_pk(&table, &pk_value)? {
                let mut new_row = old_row.clone();
                for (idx, value) in fields {
                    new_row[idx] = value;
                }
                if new_row == old_row {
                    return Ok(ApplyOutcome::Unchanged);
                }
                engine.update_rows_by_pk(&table, vec![(old_row, new_row)])?;
                Ok(ApplyOutcome::Updated)
            } else {
                let mut row = Vec::with_capacity(schema.columns.len());
                for (idx, col) in schema.columns.iter().enumerate() {
                    if let Some(value) = fields.get(&idx) {
                        row.push(value.clone());
                    } else if let Some(default) = &col.default {
                        row.push(default.clone());
                    } else {
                        row.push(Value::Null);
                    }
                }
                engine.insert_row(&table, row)?;
                Ok(ApplyOutcome::Inserted)
            }
        }
        SourceOp::Delete => {
            let raw = record
                .key
                .as_ref()
                .or(record.data.as_ref())
                .ok_or_else(|| ConnectorError::Mapping("delete missing key".to_string()))?;
            let fields = map_fields(mapping, &schema, raw)?;
            let pk_value = fields.get(&pk_idx).cloned().ok_or_else(|| {
                ConnectorError::Mapping(format!(
                    "delete for table \"{table}\" missing primary key column \"{}\"",
                    pk_col.name
                ))
            })?;
            match engine.get_by_pk(&table, &pk_value)? {
                Some(old_row) => {
                    engine.delete_rows(&table, &[old_row])?;
                    Ok(ApplyOutcome::Deleted)
                }
                None => Ok(ApplyOutcome::Missing),
            }
        }
    }
}
