//! Content-addressed query shapes, bindings, and local filter evaluation.

use std::collections::{BTreeMap, BTreeSet};

use axion_schema::Value;

use crate::model::{RowKey, SchemaVersion, SyncError};

/// Content-addressed query shape identity (includes schema version).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ShapeId(pub [u8; 16]);

/// Content-addressed binding identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct BindingId(pub [u8; 16]);

/// Pair identifying one concrete desired/got subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct QueryKey {
    pub shape_id: ShapeId,
    pub binding_id: BindingId,
}

impl QueryKey {
    pub(crate) fn to_bytes(self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[..16].copy_from_slice(&self.shape_id.0);
        out[16..].copy_from_slice(&self.binding_id.0);
        out
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self, SyncError> {
        if bytes.len() != 32 {
            return Err(SyncError::Codec("invalid query key length".to_string()));
        }
        let mut shape = [0u8; 16];
        let mut binding = [0u8; 16];
        shape.copy_from_slice(&bytes[..16]);
        binding.copy_from_slice(&bytes[16..]);
        Ok(Self {
            shape_id: ShapeId(shape),
            binding_id: BindingId(binding),
        })
    }
}

/// A query filter operand: a literal value or a named binding parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operand {
    Literal(Value),
    Param(String),
}

impl Operand {
    pub fn literal(value: Value) -> Self {
        Self::Literal(value)
    }

    pub fn param(name: impl Into<String>) -> Self {
        Self::Param(name.into())
    }
}

/// One equality predicate in a shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryFilter {
    pub column: String,
    pub operand: Operand,
}

impl QueryFilter {
    pub fn new(column: impl Into<String>, operand: Operand) -> Self {
        Self {
            column: column.into(),
            operand,
        }
    }
}

/// Content-addressed query shape: table + schema version + equality filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryShape {
    pub table: String,
    pub schema_version: SchemaVersion,
    pub filters: Vec<QueryFilter>,
}

impl QueryShape {
    pub fn new(table: impl Into<String>, schema_version: SchemaVersion) -> Self {
        Self {
            table: table.into(),
            schema_version,
            filters: Vec::new(),
        }
    }

    pub fn filter_eq(mut self, column: impl Into<String>, value: Value) -> Self {
        self.filters
            .push(QueryFilter::new(column, Operand::Literal(value)));
        self
    }

    pub fn filter_param(mut self, column: impl Into<String>, param: impl Into<String>) -> Self {
        self.filters
            .push(QueryFilter::new(column, Operand::Param(param.into())));
        self
    }

    pub fn validate(&self) -> Result<(), SyncError> {
        if self.table.is_empty() {
            return Err(SyncError::InvalidQuery(
                "query shape table must not be empty".to_string(),
            ));
        }
        let mut seen = BTreeSet::new();
        for filter in &self.filters {
            if filter.column.is_empty() {
                return Err(SyncError::InvalidQuery(
                    "query filter column must not be empty".to_string(),
                ));
            }
            if !seen.insert(filter.column.as_str()) {
                return Err(SyncError::InvalidQuery(format!(
                    "duplicate query filter column '{}'",
                    filter.column
                )));
            }
            if let Operand::Param(name) = &filter.operand {
                if name.is_empty() {
                    return Err(SyncError::InvalidQuery(
                        "query binding parameter name must not be empty".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn shape_id(&self) -> ShapeId {
        let mut filters: Vec<&QueryFilter> = self.filters.iter().collect();
        filters.sort_by(|a, b| {
            a.column
                .cmp(&b.column)
                .then_with(|| operand_canonical(&a.operand).cmp(&operand_canonical(&b.operand)))
        });
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"axqshape-v1");
        put_str(&mut bytes, &self.table);
        bytes.extend_from_slice(&self.schema_version.0.to_le_bytes());
        bytes.extend_from_slice(&(filters.len() as u32).to_le_bytes());
        for filter in filters {
            put_str(&mut bytes, &filter.column);
            match &filter.operand {
                Operand::Literal(value) => {
                    bytes.push(0);
                    put_value(&mut bytes, value);
                }
                Operand::Param(name) => {
                    bytes.push(1);
                    put_str(&mut bytes, name);
                }
            }
        }
        ShapeId(hash128(&bytes))
    }
}

/// Binding parameter values for a query shape.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Binding {
    pub params: BTreeMap<String, Value>,
}

impl Binding {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn bind(mut self, name: impl Into<String>, value: Value) -> Self {
        self.params.insert(name.into(), value);
        self
    }

    pub fn binding_id(&self) -> BindingId {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"axqbind-v1");
        bytes.extend_from_slice(&(self.params.len() as u32).to_le_bytes());
        for (name, value) in &self.params {
            put_str(&mut bytes, name);
            put_value(&mut bytes, value);
        }
        BindingId(hash128(&bytes))
    }
}

/// A concrete query: content-addressed shape plus parameter binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuerySpec {
    pub shape: QueryShape,
    pub binding: Binding,
}

impl QuerySpec {
    pub fn new(shape: QueryShape, binding: Binding) -> Self {
        Self { shape, binding }
    }

    pub fn key(&self) -> QueryKey {
        QueryKey {
            shape_id: self.shape.shape_id(),
            binding_id: self.binding.binding_id(),
        }
    }

    pub fn validate(&self) -> Result<(), SyncError> {
        self.shape.validate()?;
        let mut required = BTreeSet::new();
        for filter in &self.shape.filters {
            if let Operand::Param(name) = &filter.operand {
                required.insert(name.as_str());
                if !self.binding.params.contains_key(name) {
                    return Err(SyncError::InvalidQuery(format!(
                        "query binding missing parameter '{name}'"
                    )));
                }
            }
        }
        for name in self.binding.params.keys() {
            if !required.contains(name.as_str()) {
                return Err(SyncError::InvalidQuery(format!(
                    "query binding has unknown parameter '{name}'"
                )));
            }
        }
        Ok(())
    }

    /// Evaluates this query over a row's table, cells and deletion state.
    pub fn matches_row(
        &self,
        key: &RowKey,
        cells: &BTreeMap<String, Value>,
        deleted: bool,
    ) -> bool {
        key.table == self.shape.table && self.matches(cells, deleted)
    }

    /// Evaluates this query over a row's cells and deletion state.
    pub fn matches(&self, cells: &BTreeMap<String, Value>, deleted: bool) -> bool {
        if deleted {
            return false;
        }
        for filter in &self.shape.filters {
            let Some(actual) = cells.get(&filter.column) else {
                return false;
            };
            let expected = match &filter.operand {
                Operand::Literal(value) => value,
                Operand::Param(name) => match self.binding.params.get(name) {
                    Some(value) => value,
                    None => return false,
                },
            };
            if actual != expected {
                return false;
            }
        }
        true
    }
}

fn operand_canonical(operand: &Operand) -> Vec<u8> {
    let mut out = Vec::new();
    match operand {
        Operand::Literal(value) => {
            out.push(0);
            put_value(&mut out, value);
        }
        Operand::Param(name) => {
            out.push(1);
            put_str(&mut out, name);
        }
    }
    out
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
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
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v);
        }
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

fn hash128(bytes: &[u8]) -> [u8; 16] {
    let lo = fnv1a64(0xcbf29ce484222325, bytes);
    let hi = fnv1a64(0x84222325cbf29ce4 ^ bytes.len() as u64, bytes);
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&lo.to_le_bytes());
    out[8..].copy_from_slice(&hi.to_le_bytes());
    out
}
