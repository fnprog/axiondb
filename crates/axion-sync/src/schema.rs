//! Content-addressed schema catalogue, merge-strategy declarations, and
//! read-time migration lenses.

use std::collections::BTreeMap;

use axion_schema::{ColumnType, Value};

use crate::model::{MergeStrategy, SchemaVersion, SyncError};

/// Declarative schema definition stored in the authority catalogue.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaDef {
    pub tables: BTreeMap<String, BTreeMap<String, ColumnType>>,
    pub merge_strategies: BTreeMap<(String, String), MergeStrategy>,
}

impl SchemaDef {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_table(
        mut self,
        table: impl Into<String>,
        columns: impl IntoIterator<Item = (impl Into<String>, ColumnType)>,
    ) -> Self {
        let entry = self.tables.entry(table.into()).or_default();
        for (name, col_type) in columns {
            entry.insert(name.into(), col_type);
        }
        self
    }

    pub fn with_strategy(
        mut self,
        table: impl Into<String>,
        column: impl Into<String>,
        strategy: MergeStrategy,
    ) -> Self {
        self.merge_strategies
            .insert((table.into(), column.into()), strategy);
        self
    }

    pub fn validate(&self) -> Result<(), SyncError> {
        if self.tables.is_empty() {
            return Err(SyncError::InvalidQuery(
                "schema must define at least one table".to_string(),
            ));
        }
        for (table, columns) in &self.tables {
            if table.is_empty() {
                return Err(SyncError::InvalidQuery(
                    "schema table name must not be empty".to_string(),
                ));
            }
            if columns.is_empty() {
                return Err(SyncError::InvalidQuery(format!(
                    "schema table '{table}' must define at least one column"
                )));
            }
            if columns.keys().any(|c| c.is_empty()) {
                return Err(SyncError::InvalidQuery(format!(
                    "schema table '{table}' has an empty column name"
                )));
            }
        }
        for (table, column) in self.merge_strategies.keys() {
            if table.is_empty() || column.is_empty() {
                return Err(SyncError::InvalidQuery(
                    "merge strategy table and column must not be empty".to_string(),
                ));
            }
        }
        Ok(())
    }

    pub fn canonical_bytes(&self) -> Vec<u8> {
        encode_schema(self)
    }

    /// Content-addressed version derived from the canonical schema bytes.
    pub fn version(&self) -> SchemaVersion {
        SchemaVersion(fnv1a64(0xcbf29ce484222325, &encode_schema(self)))
    }
}

/// Read-time migration lens applied to row cells when moving between schema
/// versions. Renames move existing cells; defaults fill missing cells.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MigrationLens {
    pub renames: BTreeMap<String, String>,
    pub defaults: BTreeMap<String, Value>,
}

impl MigrationLens {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn rename(mut self, from: impl Into<String>, to: impl Into<String>) -> Self {
        self.renames.insert(from.into(), to.into());
        self
    }

    pub fn default_value(mut self, column: impl Into<String>, value: Value) -> Self {
        self.defaults.insert(column.into(), value);
        self
    }

    pub fn apply(&self, cells: &BTreeMap<String, Value>) -> BTreeMap<String, Value> {
        let mut out = BTreeMap::new();
        for (column, value) in cells {
            let target = self
                .renames
                .get(column)
                .cloned()
                .unwrap_or_else(|| column.clone());
            out.insert(target, value.clone());
        }
        for (column, value) in &self.defaults {
            out.entry(column.clone()).or_insert_with(|| value.clone());
        }
        out
    }
}

fn fnv1a64(seed: u64, bytes: &[u8]) -> u64 {
    let mut hash = seed;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    put_u32(buf, value.len() as u32);
    buf.extend_from_slice(value.as_bytes());
}

fn put_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => buf.push(0),
        Value::Bool(v) => {
            buf.push(1);
            buf.push(u8::from(*v));
        }
        Value::Int(v) => {
            buf.push(2);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            buf.push(3);
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::Text(v) => {
            buf.push(4);
            put_str(buf, v);
        }
        Value::Blob(v) => {
            buf.push(5);
            put_u32(buf, v.len() as u32);
            buf.extend_from_slice(v);
        }
        Value::Date(v) => {
            buf.push(6);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Timestamp(v) => {
            buf.push(7);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Jsonb(v) => {
            buf.push(8);
            put_str(buf, &v.to_json_string());
        }
        Value::TimestampTz(v) => {
            buf.push(9);
            put_str(buf, &axion_schema::format_timestamptz(*v));
        }
        Value::Uuid(v) => {
            buf.push(10);
            put_str(buf, &axion_schema::format_uuid(v));
        }
        Value::Array(v) => {
            buf.push(11);
            put_str(buf, &axion_schema::format_array(v));
        }
        Value::Inet(v) => {
            buf.push(12);
            put_str(buf, &axion_schema::format_inet(v));
        }
    }
}

fn strategy_tag(strategy: MergeStrategy) -> u8 {
    match strategy {
        MergeStrategy::Lww => 0,
        MergeStrategy::Counter => 1,
        MergeStrategy::TextMerge => 2,
        MergeStrategy::SetUnion => 3,
    }
}

fn strategy_from_tag(tag: u8) -> Result<MergeStrategy, SyncError> {
    match tag {
        0 => Ok(MergeStrategy::Lww),
        1 => Ok(MergeStrategy::Counter),
        2 => Ok(MergeStrategy::TextMerge),
        3 => Ok(MergeStrategy::SetUnion),
        other => Err(SyncError::Codec(format!(
            "unknown merge strategy tag {other}"
        ))),
    }
}

pub(crate) fn encode_schema(def: &SchemaDef) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"AXSCHEMA");
    put_u32(&mut buf, def.tables.len() as u32);
    for (table, columns) in &def.tables {
        put_str(&mut buf, table);
        put_u32(&mut buf, columns.len() as u32);
        for (column, col_type) in columns {
            put_str(&mut buf, column);
            buf.push(col_type.to_tag());
        }
    }
    put_u32(&mut buf, def.merge_strategies.len() as u32);
    for ((table, column), strategy) in &def.merge_strategies {
        put_str(&mut buf, table);
        put_str(&mut buf, column);
        buf.push(strategy_tag(*strategy));
    }
    buf
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn u8(&mut self) -> Result<u8, SyncError> {
        let b = *self
            .bytes
            .get(self.pos)
            .ok_or_else(|| SyncError::Codec("truncated schema bytes".to_string()))?;
        self.pos += 1;
        Ok(b)
    }

    fn u32(&mut self) -> Result<u32, SyncError> {
        if self.pos + 4 > self.bytes.len() {
            return Err(SyncError::Codec("truncated schema bytes".to_string()));
        }
        let value = u32::from_le_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(value)
    }

    fn i64(&mut self) -> Result<i64, SyncError> {
        if self.pos + 8 > self.bytes.len() {
            return Err(SyncError::Codec("truncated schema bytes".to_string()));
        }
        let value = i64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(value)
    }

    fn u64(&mut self) -> Result<u64, SyncError> {
        if self.pos + 8 > self.bytes.len() {
            return Err(SyncError::Codec("truncated schema bytes".to_string()));
        }
        let value = u64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(value)
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], SyncError> {
        if self.pos + len > self.bytes.len() {
            return Err(SyncError::Codec("truncated schema bytes".to_string()));
        }
        let slice = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn string(&mut self) -> Result<String, SyncError> {
        let len = self.u32()? as usize;
        let bytes = self.bytes(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| SyncError::Codec("schema string is not UTF-8".to_string()))
    }

    fn value(&mut self) -> Result<Value, SyncError> {
        match self.u8()? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Bool(self.u8()? != 0)),
            2 => Ok(Value::Int(self.i64()?)),
            3 => Ok(Value::Float(f64::from_bits(self.u64()?))),
            4 => Ok(Value::Text(self.string()?)),
            5 => {
                let len = self.u32()? as usize;
                Ok(Value::Blob(self.bytes(len)?.to_vec()))
            }
            6 => Ok(Value::Date(self.u32()? as i32)),
            7 => Ok(Value::Timestamp(self.i64()?)),
            8 => {
                let text = self.string()?;
                axion_json::parse(&text)
                    .map(Value::Jsonb)
                    .map_err(|e| SyncError::Codec(format!("invalid jsonb value: {e}")))
            }
            9 => {
                let text = self.string()?;
                axion_schema::parse_timestamptz(&text)
                    .map(Value::TimestampTz)
                    .ok_or_else(|| SyncError::Codec("invalid timestamptz value".to_string()))
            }
            10 => {
                let text = self.string()?;
                axion_schema::parse_uuid(&text)
                    .map(Value::Uuid)
                    .ok_or_else(|| SyncError::Codec("invalid uuid value".to_string()))
            }
            11 => {
                let text = self.string()?;
                axion_schema::parse_array_text(&text)
                    .map(|items| Value::Array(items.into_iter().map(Value::Text).collect()))
                    .ok_or_else(|| SyncError::Codec("invalid array value".to_string()))
            }
            12 => {
                let text = self.string()?;
                axion_schema::parse_inet(&text)
                    .map(Value::Inet)
                    .ok_or_else(|| SyncError::Codec("invalid inet value".to_string()))
            }
            other => Err(SyncError::Codec(format!(
                "unknown schema value tag {other}"
            ))),
        }
    }
}

pub(crate) fn decode_schema(bytes: &[u8]) -> Result<SchemaDef, SyncError> {
    let mut r = Reader::new(bytes);
    if r.bytes(b"AXSCHEMA".len())? != b"AXSCHEMA" {
        return Err(SyncError::Codec("invalid schema magic".to_string()));
    }
    let table_count = r.u32()? as usize;
    let mut tables = BTreeMap::new();
    for _ in 0..table_count {
        let table = r.string()?;
        let column_count = r.u32()? as usize;
        let mut columns = BTreeMap::new();
        for _ in 0..column_count {
            let column = r.string()?;
            let col_type = ColumnType::from_tag(r.u8()?).map_err(|_| {
                SyncError::Codec("unknown schema column type tag".to_string())
            })?;
            columns.insert(column, col_type);
        }
        tables.insert(table, columns);
    }
    let strategy_count = r.u32()? as usize;
    let mut merge_strategies = BTreeMap::new();
    for _ in 0..strategy_count {
        let table = r.string()?;
        let column = r.string()?;
        let strategy = strategy_from_tag(r.u8()?)?;
        merge_strategies.insert((table, column), strategy);
    }
    if r.pos != bytes.len() {
        return Err(SyncError::Codec("trailing schema bytes".to_string()));
    }
    Ok(SchemaDef {
        tables,
        merge_strategies,
    })
}

pub(crate) fn encode_lens(lens: &MigrationLens) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"AXLENS1");
    put_u32(&mut buf, lens.renames.len() as u32);
    for (from, to) in &lens.renames {
        put_str(&mut buf, from);
        put_str(&mut buf, to);
    }
    put_u32(&mut buf, lens.defaults.len() as u32);
    for (column, value) in &lens.defaults {
        put_str(&mut buf, column);
        put_value(&mut buf, value);
    }
    buf
}

pub(crate) fn decode_lens(bytes: &[u8]) -> Result<MigrationLens, SyncError> {
    let mut r = Reader::new(bytes);
    if r.bytes(b"AXLENS1".len())? != b"AXLENS1" {
        return Err(SyncError::Codec("invalid lens magic".to_string()));
    }
    let rename_count = r.u32()? as usize;
    let mut renames = BTreeMap::new();
    for _ in 0..rename_count {
        let from = r.string()?;
        let to = r.string()?;
        renames.insert(from, to);
    }
    let default_count = r.u32()? as usize;
    let mut defaults = BTreeMap::new();
    for _ in 0..default_count {
        let column = r.string()?;
        let value = r.value()?;
        defaults.insert(column, value);
    }
    if r.pos != bytes.len() {
        return Err(SyncError::Codec("trailing lens bytes".to_string()));
    }
    Ok(MigrationLens { renames, defaults })
}
