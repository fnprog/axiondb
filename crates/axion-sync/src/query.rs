//! Content-addressed query shapes, bindings, and local filter evaluation.

use std::collections::{BTreeMap, BTreeSet};

use axion_schema::{cmp_value, Value};

use crate::model::{RowImage, RowKey, SchemaVersion, SyncError};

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

/// Desired-vs-got shape coverage for a replica or client group.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryCoverage {
    pub desired: Vec<QueryKey>,
    pub got: Vec<QueryKey>,
    pub missing: Vec<QueryKey>,
    pub orphaned: Vec<QueryKey>,
}

pub(crate) fn build_coverage(mut desired: Vec<QueryKey>, mut got: Vec<QueryKey>) -> QueryCoverage {
    desired.sort();
    desired.dedup();
    got.sort();
    got.dedup();
    let missing = desired
        .iter()
        .filter(|key| !got.contains(key))
        .copied()
        .collect();
    let orphaned = got
        .iter()
        .filter(|key| !desired.contains(key))
        .copied()
        .collect();
    QueryCoverage {
        desired,
        got,
        missing,
        orphaned,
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

/// Included related rows: ship rows from `table` whose `remote_column` equals
/// a selected primary row's `local_column`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryInclude {
    pub table: String,
    pub local_column: String,
    pub remote_column: String,
}

impl QueryInclude {
    pub fn new(
        table: impl Into<String>,
        local_column: impl Into<String>,
        remote_column: impl Into<String>,
    ) -> Self {
        Self {
            table: table.into(),
            local_column: local_column.into(),
            remote_column: remote_column.into(),
        }
    }
}

/// Aggregate computed locally over a query shape's matching rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregateSpec {
    Count,
    Sum(String),
    Min(String),
    Max(String),
    Avg(String),
}

impl AggregateSpec {
    pub fn column(&self) -> Option<&str> {
        match self {
            AggregateSpec::Count => None,
            AggregateSpec::Sum(column)
            | AggregateSpec::Min(column)
            | AggregateSpec::Max(column)
            | AggregateSpec::Avg(column) => Some(column.as_str()),
        }
    }
}

/// Content-addressed query shape: table + schema version + equality filters,
/// optional includes and optional aggregate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryShape {
    pub table: String,
    pub schema_version: SchemaVersion,
    pub filters: Vec<QueryFilter>,
    pub includes: Vec<QueryInclude>,
    pub aggregate: Option<AggregateSpec>,
}

impl QueryShape {
    pub fn new(table: impl Into<String>, schema_version: SchemaVersion) -> Self {
        Self {
            table: table.into(),
            schema_version,
            filters: Vec::new(),
            includes: Vec::new(),
            aggregate: None,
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

    pub fn include(mut self, include: QueryInclude) -> Self {
        self.includes.push(include);
        self
    }

    pub fn aggregate(mut self, aggregate: AggregateSpec) -> Self {
        self.aggregate = Some(aggregate);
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
        for include in &self.includes {
            if include.table.is_empty()
                || include.local_column.is_empty()
                || include.remote_column.is_empty()
            {
                return Err(SyncError::InvalidQuery(
                    "query include table/columns must not be empty".to_string(),
                ));
            }
        }
        if let Some(aggregate) = &self.aggregate {
            if matches!(
                aggregate,
                AggregateSpec::Sum(c)
                    | AggregateSpec::Min(c)
                    | AggregateSpec::Max(c)
                    | AggregateSpec::Avg(c)
                    if c.is_empty()
            ) {
                return Err(SyncError::InvalidQuery(
                    "query aggregate column must not be empty".to_string(),
                ));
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
        bytes.extend_from_slice(b"axqshape-v2");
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
        bytes.extend_from_slice(&(self.includes.len() as u32).to_le_bytes());
        for include in &self.includes {
            put_str(&mut bytes, &include.table);
            put_str(&mut bytes, &include.local_column);
            put_str(&mut bytes, &include.remote_column);
        }
        match &self.aggregate {
            None => bytes.push(0),
            Some(AggregateSpec::Count) => bytes.push(1),
            Some(AggregateSpec::Sum(column)) => {
                bytes.push(2);
                put_str(&mut bytes, column);
            }
            Some(AggregateSpec::Min(column)) => {
                bytes.push(3);
                put_str(&mut bytes, column);
            }
            Some(AggregateSpec::Max(column)) => {
                bytes.push(4);
                put_str(&mut bytes, column);
            }
            Some(AggregateSpec::Avg(column)) => {
                bytes.push(5);
                put_str(&mut bytes, column);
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

    /// Selects primary matching rows plus rows referenced by `includes`.
    pub fn expanded_rows(
        &self,
        all_rows: &[RowImage],
    ) -> BTreeMap<RowKey, RowImage> {
        let mut selected: BTreeMap<RowKey, RowImage> = all_rows
            .iter()
            .filter(|image| self.matches_row(&image.key, &image.cells, image.deleted))
            .map(|image| (image.key.clone(), image.clone()))
            .collect();
        for include in &self.shape.includes {
            let mut values: Vec<Value> = Vec::new();
            for image in selected.values() {
                if image.key.table == self.shape.table && !image.deleted {
                    if let Some(value) = image.cells.get(&include.local_column) {
                        if !values.contains(value) {
                            values.push(value.clone());
                        }
                    }
                }
            }
            if values.is_empty() {
                continue;
            }
            for image in all_rows {
                if image.key.table != include.table || image.deleted {
                    continue;
                }
                if selected.contains_key(&image.key) {
                    continue;
                }
                if let Some(remote) = image.cells.get(&include.remote_column) {
                    if values.contains(remote) {
                        selected.insert(image.key.clone(), image.clone());
                    }
                }
            }
        }
        selected
    }

    /// Evaluates the shape's aggregate over authority row images.
    pub fn aggregate_images(
        &self,
        rows: &[RowImage],
    ) -> Result<Option<Value>, SyncError> {
        let local: Vec<crate::model::LocalRow> = rows
            .iter()
            .map(|image| crate::model::LocalRow {
                key: image.key.clone(),
                cells: image.cells.clone(),
                deleted: image.deleted,
                confirmed_seq: image.seq,
                pending: false,
            })
            .collect();
        self.aggregate_value(&local)
    }

    /// Evaluates the shape's aggregate over local rows (primary matching rows
    /// are selected when `rows` is not already filtered).
    pub fn aggregate_value(
        &self,
        rows: &[crate::model::LocalRow],
    ) -> Result<Option<Value>, SyncError> {
        let Some(aggregate) = &self.shape.aggregate else {
            return Ok(None);
        };
        let matching: Vec<&crate::model::LocalRow> = rows
            .iter()
            .filter(|row| self.matches_row(&row.key, &row.cells, row.deleted))
            .collect();
        match aggregate {
            AggregateSpec::Count => Ok(Some(Value::Int(matching.len() as i64))),
            AggregateSpec::Sum(column)
            | AggregateSpec::Min(column)
            | AggregateSpec::Max(column)
            | AggregateSpec::Avg(column) => {
                let values: Vec<&Value> = matching
                    .iter()
                    .filter_map(|row| row.cells.get(column))
                    .filter(|value| !matches!(value, Value::Null))
                    .collect();
                if values.is_empty() {
                    return Ok(Some(Value::Null));
                }
                match aggregate {
                    AggregateSpec::Sum(_) => {
                        if values.iter().all(|v| matches!(v, Value::Int(_))) {
                            let sum: i64 = values
                                .iter()
                                .map(|v| match v {
                                    Value::Int(x) => *x,
                                    _ => 0,
                                })
                                .sum();
                            Ok(Some(Value::Int(sum)))
                        } else {
                            let sum: f64 = values
                                .iter()
                                .map(|v| match v {
                                    Value::Int(x) => *x as f64,
                                    Value::Float(x) => *x,
                                    _ => 0.0,
                                })
                                .sum();
                            Ok(Some(Value::Float(sum)))
                        }
                    }
                    AggregateSpec::Min(_) | AggregateSpec::Max(_) => {
                        let want_min = matches!(aggregate, AggregateSpec::Min(_));
                        let mut best = values[0];
                        for value in values.iter().skip(1) {
                            let ord = cmp_value(value, best);
                            if (want_min && ord == std::cmp::Ordering::Less)
                                || (!want_min && ord == std::cmp::Ordering::Greater)
                            {
                                best = value;
                            }
                        }
                        Ok(Some(best.clone()))
                    }
                    AggregateSpec::Avg(_) => {
                        let mut sum = 0.0f64;
                        let mut count = 0usize;
                        for value in &values {
                            match value {
                                Value::Int(x) => {
                                    sum += *x as f64;
                                    count += 1;
                                }
                                Value::Float(x) => {
                                    sum += *x;
                                    count += 1;
                                }
                                _ => {}
                            }
                        }
                        if count == 0 {
                            Ok(Some(Value::Null))
                        } else {
                            Ok(Some(Value::Float(sum / count as f64)))
                        }
                    }
                    AggregateSpec::Count => unreachable!(),
                }
            }
        }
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
