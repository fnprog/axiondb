//! Row-level security policies as query filters bound to authenticated claims.
//!
//! The authority is the sole source of policy verdicts and ships the complete
//! policy set atomically through `SyncMessage::Policies`. Absence of a policy
//! for a table denies access (default deny).

use std::collections::BTreeMap;

use axion_schema::Value;

use crate::model::SyncError;
use crate::query::{Binding, Operand, QueryFilter};

/// One table's read/write row policy. Filters may reference authenticated
/// claims through `Operand::Param`, resolved against the caller's `Binding`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RlsPolicy {
    pub table: String,
    pub read_filters: Vec<QueryFilter>,
    pub write_filters: Vec<QueryFilter>,
}

impl RlsPolicy {
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            read_filters: Vec::new(),
            write_filters: Vec::new(),
        }
    }

    pub fn read_eq(mut self, column: impl Into<String>, value: Value) -> Self {
        self.read_filters
            .push(QueryFilter::new(column, Operand::Literal(value)));
        self
    }

    pub fn read_param(mut self, column: impl Into<String>, claim: impl Into<String>) -> Self {
        self.read_filters
            .push(QueryFilter::new(column, Operand::Param(claim.into())));
        self
    }

    pub fn write_eq(mut self, column: impl Into<String>, value: Value) -> Self {
        self.write_filters
            .push(QueryFilter::new(column, Operand::Literal(value)));
        self
    }

    pub fn write_param(mut self, column: impl Into<String>, claim: impl Into<String>) -> Self {
        self.write_filters
            .push(QueryFilter::new(column, Operand::Param(claim.into())));
        self
    }

    pub fn validate(&self) -> Result<(), SyncError> {
        if self.table.is_empty() {
            return Err(SyncError::InvalidQuery(
                "RLS policy table must not be empty".to_string(),
            ));
        }
        for filter in self.read_filters.iter().chain(&self.write_filters) {
            if filter.column.is_empty() {
                return Err(SyncError::InvalidQuery(
                    "RLS policy filter column must not be empty".to_string(),
                ));
            }
            if let Operand::Param(name) = &filter.operand {
                if name.is_empty() {
                    return Err(SyncError::InvalidQuery(
                        "RLS policy claim name must not be empty".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn allows_read(
        &self,
        claims: &Binding,
        cells: &BTreeMap<String, Value>,
        deleted: bool,
    ) -> bool {
        !deleted && matches_filters(&self.read_filters, claims, cells)
    }

    pub fn allows_write(
        &self,
        claims: &Binding,
        cells: &BTreeMap<String, Value>,
        _deleted: bool,
    ) -> bool {
        matches_filters(&self.write_filters, claims, cells)
    }
}

fn matches_filters(
    filters: &[QueryFilter],
    claims: &Binding,
    cells: &BTreeMap<String, Value>,
) -> bool {
    filters.iter().all(|filter| {
        let expected = match &filter.operand {
            Operand::Literal(value) => value,
            Operand::Param(name) => match claims.params.get(name) {
                Some(value) => value,
                None => return false,
            },
        };
        cells.get(&filter.column) == Some(expected)
    })
}

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    put_u32(buf, value.len() as u32);
    buf.extend_from_slice(value.as_bytes());
}

pub(crate) fn put_policy_value(buf: &mut Vec<u8>, value: &Value) {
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

struct PolicyReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> PolicyReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn u8(&mut self) -> Result<u8, SyncError> {
        let b = *self
            .bytes
            .get(self.pos)
            .ok_or_else(|| SyncError::Codec("truncated policy bytes".to_string()))?;
        self.pos += 1;
        Ok(b)
    }

    fn u32(&mut self) -> Result<u32, SyncError> {
        if self.pos + 4 > self.bytes.len() {
            return Err(SyncError::Codec("truncated policy bytes".to_string()));
        }
        let value = u32::from_le_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(value)
    }

    fn i64(&mut self) -> Result<i64, SyncError> {
        if self.pos + 8 > self.bytes.len() {
            return Err(SyncError::Codec("truncated policy bytes".to_string()));
        }
        let value = i64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(value)
    }

    fn u64(&mut self) -> Result<u64, SyncError> {
        if self.pos + 8 > self.bytes.len() {
            return Err(SyncError::Codec("truncated policy bytes".to_string()));
        }
        let value = u64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(value)
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], SyncError> {
        if self.pos + len > self.bytes.len() {
            return Err(SyncError::Codec("truncated policy bytes".to_string()));
        }
        let slice = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn string(&mut self) -> Result<String, SyncError> {
        let len = self.u32()? as usize;
        let bytes = self.bytes(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| SyncError::Codec("policy string is not UTF-8".to_string()))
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
                "unknown policy value tag {other}"
            ))),
        }
    }
}

fn put_filters(buf: &mut Vec<u8>, filters: &[QueryFilter]) {
    put_u32(buf, filters.len() as u32);
    for filter in filters {
        put_str(buf, &filter.column);
        match &filter.operand {
            Operand::Literal(value) => {
                buf.push(0);
                put_policy_value(buf, value);
            }
            Operand::Param(name) => {
                buf.push(1);
                put_str(buf, name);
            }
        }
    }
}

fn read_filters(r: &mut PolicyReader<'_>) -> Result<Vec<QueryFilter>, SyncError> {
    let count = r.u32()? as usize;
    let mut filters = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let column = r.string()?;
        let operand = match r.u8()? {
            0 => Operand::Literal(r.value()?),
            1 => Operand::Param(r.string()?),
            other => {
                return Err(SyncError::Codec(format!(
                    "unknown policy operand tag {other}"
                )))
            }
        };
        filters.push(QueryFilter::new(column, operand));
    }
    Ok(filters)
}

pub(crate) fn encode_policy(policy: &RlsPolicy) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"AXRLS001");
    put_str(&mut buf, &policy.table);
    put_filters(&mut buf, &policy.read_filters);
    put_filters(&mut buf, &policy.write_filters);
    buf
}

pub(crate) fn decode_policy(bytes: &[u8]) -> Result<RlsPolicy, SyncError> {
    let mut r = PolicyReader::new(bytes);
    if r.bytes(b"AXRLS001".len())? != b"AXRLS001" {
        return Err(SyncError::Codec("invalid policy magic".to_string()));
    }
    let table = r.string()?;
    let read = read_filters(&mut r)?;
    let write = read_filters(&mut r)?;
    if r.pos != bytes.len() {
        return Err(SyncError::Codec("trailing policy bytes".to_string()));
    }
    Ok(RlsPolicy {
        table,
        read_filters: read,
        write_filters: write,
    })
}
