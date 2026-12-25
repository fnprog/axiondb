//! Schema types, typed runtime values, and error definitions for `axion-schema`.

use std::cmp::Ordering;
use std::fmt;

use axion_hal::IoError;

/// Equality row filter enforced on every statement touching `table`.
#[derive(Debug, Clone, PartialEq)]
pub struct RowFilter {
    pub table: String,
    pub column: String,
    pub value: Value,
}

/// Row-level trigger event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

impl TriggerEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            TriggerEvent::Insert => "INSERT",
            TriggerEvent::Update => "UPDATE",
            TriggerEvent::Delete => "DELETE",
        }
    }
}

/// A persisted AFTER ROW trigger definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerDef {
    pub name: String,
    pub table: String,
    pub event: TriggerEvent,
    pub body: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int,
    Float,
    Bool,
    Text,
    Blob,
    Date,
    Timestamp,
}

impl ColumnType {
    pub fn pg_oid(self) -> i32 {
        match self {
            ColumnType::Int => 20,       // int8
            ColumnType::Float => 701,    // float8
            ColumnType::Bool => 16,      // bool
            ColumnType::Text => 25,      // text
            ColumnType::Blob => 17,      // bytea
            ColumnType::Date => 1082,    // date
            ColumnType::Timestamp => 1114, // timestamp without time zone
        }
    }

    pub fn type_size(self) -> i16 {
        match self {
            ColumnType::Int => 8,
            ColumnType::Float => 8,
            ColumnType::Bool => 1,
            ColumnType::Text => -1,
            ColumnType::Blob => -1,
            ColumnType::Date => 4,
            ColumnType::Timestamp => 8,
        }
    }

    pub fn to_tag(self) -> u8 {
        match self {
            ColumnType::Int => 1,
            ColumnType::Float => 2,
            ColumnType::Bool => 3,
            ColumnType::Text => 4,
            ColumnType::Blob => 5,
            ColumnType::Date => 6,
            ColumnType::Timestamp => 7,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self, SchemaError> {
        match tag {
            1 => Ok(ColumnType::Int),
            2 => Ok(ColumnType::Float),
            3 => Ok(ColumnType::Bool),
            4 => Ok(ColumnType::Text),
            5 => Ok(ColumnType::Blob),
            6 => Ok(ColumnType::Date),
            7 => Ok(ColumnType::Timestamp),
            _ => Err(SchemaError::CorruptCatalog(format!(
                "unknown ColumnType tag: {tag}"
            ))),
        }
    }
}

/// Days since 1970-01-01 in the proleptic Gregorian calendar.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Parses `YYYY-MM-DD` into days since 1970-01-01.
pub fn parse_date(text: &str) -> Option<i32> {
    let text = text.trim();
    let bytes = text.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes
            .iter()
            .enumerate()
            .any(|(i, b)| i != 4 && i != 7 && !b.is_ascii_digit())
    {
        return None;
    }
    let year: i32 = text[0..4].parse().ok()?;
    let month: u32 = text[5..7].parse().ok()?;
    let day: u32 = text[8..10].parse().ok()?;
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    if day == 0 || day > days_in_month(year, month) {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

/// Formats days since 1970-01-01 as canonical `YYYY-MM-DD`.
pub fn format_date(days: i32) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Parses `YYYY-MM-DD HH:MM:SS[.ffffff]` into microseconds since the Unix epoch.
pub fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim();
    if text.len() < 19 {
        return None;
    }
    let sep = text.as_bytes()[10];
    if sep != b' ' && sep != b'T' {
        return None;
    }
    let days = parse_date(&text[..10])?;
    let time = &text[11..];
    let bytes = time.as_bytes();
    if bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    if [0, 1, 3, 4, 6, 7].iter().any(|&i| !bytes[i].is_ascii_digit()) {
        return None;
    }
    let hour: u32 = time[0..2].parse().ok()?;
    let minute: u32 = time[3..5].parse().ok()?;
    let second: u32 = time[6..8].parse().ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut micros = 0i64;
    if bytes.len() > 8 {
        if bytes[8] != b'.' {
            return None;
        }
        let frac = &time[9..];
        if frac.is_empty()
            || frac.len() > 6
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut value: i64 = frac.parse().ok()?;
        for _ in frac.len()..6 {
            value *= 10;
        }
        micros = value;
    }
    let seconds = i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second);
    Some(i64::from(days) * MICROS_PER_DAY + seconds * 1_000_000 + micros)
}

/// Formats microseconds since the Unix epoch as canonical `YYYY-MM-DD HH:MM:SS[.ffffff]`.
pub fn format_timestamp(micros: i64) -> String {
    let days = micros.div_euclid(MICROS_PER_DAY) as i32;
    let rem = micros.rem_euclid(MICROS_PER_DAY);
    let secs = rem / 1_000_000;
    let frac = rem % 1_000_000;
    let hour = secs / 3600;
    let minute = (secs % 3600) / 60;
    let second = secs % 60;
    let mut out = format!(
        "{} {hour:02}:{minute:02}:{second:02}",
        format_date(days)
    );
    if frac != 0 {
        let frac = format!("{frac:06}");
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u32;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i32 - 719_468
}

fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i32 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (if month <= 2 { y + 1 } else { y }, month, day)
}

#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
    Blob(Vec<u8>),
    Date(i32),
    Timestamp(i64),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn matches_type(&self, col_type: ColumnType) -> bool {
        matches!(
            (self, col_type),
            (Value::Null, _)
                | (Value::Int(_), ColumnType::Int)
                | (Value::Float(_), ColumnType::Float)
                | (Value::Bool(_), ColumnType::Bool)
                | (Value::Text(_), ColumnType::Text)
                | (Value::Blob(_), ColumnType::Blob)
                | (Value::Date(_), ColumnType::Date)
                | (Value::Timestamp(_), ColumnType::Timestamp)
        )
    }

    pub fn coerce_for_column(&self, col_type: ColumnType) -> Result<Value, SchemaError> {
        match (self, col_type) {
            (Value::Null, _) => Ok(Value::Null),
            (Value::Int(i), ColumnType::Float) => Ok(Value::Float(*i as f64)),
            (Value::Text(s), ColumnType::Date) => parse_date(s).map(Value::Date).ok_or_else(|| {
                SchemaError::TypeMismatch {
                    expected: ColumnType::Date,
                    got: format!("{self:?}"),
                }
            }),
            (Value::Text(s), ColumnType::Timestamp) => {
                parse_timestamp(s).map(Value::Timestamp).ok_or_else(|| {
                    SchemaError::TypeMismatch {
                        expected: ColumnType::Timestamp,
                        got: format!("{self:?}"),
                    }
                })
            }
            (v, expected) if v.matches_type(expected) => Ok(v.clone()),
            (v, expected) => Err(SchemaError::TypeMismatch {
                expected,
                got: format!("{v:?}"),
            }),
        }
    }

    pub(crate) fn coerce_for_column_owned(self, col_type: ColumnType) -> Result<Value, SchemaError> {
        match self {
            Value::Null => Ok(Value::Null),
            Value::Int(i) if col_type == ColumnType::Float => Ok(Value::Float(i as f64)),
            Value::Text(s) if col_type == ColumnType::Date => {
                let parsed = parse_date(&s);
                parsed.map(Value::Date).ok_or_else(|| SchemaError::TypeMismatch {
                    expected: ColumnType::Date,
                    got: format!("{:?}", Value::Text(s)),
                })
            }
            Value::Text(s) if col_type == ColumnType::Timestamp => {
                let parsed = parse_timestamp(&s);
                parsed
                    .map(Value::Timestamp)
                    .ok_or_else(|| SchemaError::TypeMismatch {
                        expected: ColumnType::Timestamp,
                        got: format!("{:?}", Value::Text(s)),
                    })
            }
            other if other.matches_type(col_type) => Ok(other),
            other => Err(SchemaError::TypeMismatch {
                expected: col_type,
                got: format!("{other:?}"),
            }),
        }
    }

    pub fn format_pg_text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Int(v) => Some(v.to_string()),
            Value::Float(v) => {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                Some(norm.to_string())
            }
            Value::Bool(b) => Some(if *b { "t" } else { "f" }.to_string()),
            Value::Text(s) => Some(s.clone()),
            Value::Blob(bytes) => {
                let mut s = String::with_capacity(2 + bytes.len() * 2);
                s.push_str("\\x");
                for b in bytes {
                    s.push_str(&format!("{b:02x}"));
                }
                Some(s)
            }
            Value::Date(days) => Some(format_date(*days)),
            Value::Timestamp(micros) => Some(format_timestamp(*micros)),
        }
    }
}

fn norm_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

/// Deterministic total ordering across all `Value` variants.
pub fn cmp_value(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => norm_f64(*x).total_cmp(&norm_f64(*y)),
        (Value::Int(x), Value::Float(y)) => norm_f64(*x as f64).total_cmp(&norm_f64(*y)),
        (Value::Float(x), Value::Int(y)) => norm_f64(*x).total_cmp(&norm_f64(*y as f64)),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Blob(x), Value::Blob(y)) => x.cmp(y),
        (Value::Date(x), Value::Date(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        _ => variant_rank(a).cmp(&variant_rank(b)),
    }
}

fn variant_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int(_) => 2,
        Value::Float(_) => 3,
        Value::Text(_) => 4,
        Value::Blob(_) => 5,
        Value::Date(_) => 6,
        Value::Timestamp(_) => 7,
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        cmp_value(self, other) == Ordering::Equal
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(cmp_value(self, other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_value(self, other)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub name: String,
    pub col_type: ColumnType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<Value>,
    /// SQL scalar expression for a `GENERATED ALWAYS AS (...) STORED` column.
    pub generated: Option<String>,
}

/// Catalog definition of a materialized SQL query and its column schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewDef {
    pub name: String,
    pub query_sql: String,
    pub columns: Vec<(String, ColumnType)>,
}

/// Catalog definition of a SQL user-defined function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDef {
    pub name: String,
    pub params: Vec<(String, ColumnType)>,
    pub return_type: ColumnType,
    pub body: String,
}

const FUNCTION_MAGIC: u32 = 0x4158_5446; // "AXTF"
const FUNCTION_VERSION: u8 = 1;

impl FunctionDef {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(&FUNCTION_MAGIC.to_le_bytes());
        buf.push(FUNCTION_VERSION);
        write_str(&mut buf, &self.name);
        buf.extend_from_slice(&(self.params.len() as u32).to_le_bytes());
        for (name, ty) in &self.params {
            write_str(&mut buf, name);
            buf.push(ty.to_tag());
        }
        buf.push(self.return_type.to_tag());
        write_str(&mut buf, &self.body);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SchemaError> {
        let mut r = BytesReader { bytes, pos: 0 };
        if r.read_u32()? != FUNCTION_MAGIC || r.read_u8()? != FUNCTION_VERSION {
            return Err(SchemaError::CorruptCatalog(
                "invalid FunctionDef magic or version".to_string(),
            ));
        }
        let name = r.read_str()?;
        let param_count = r.read_u32()? as usize;
        if param_count > 256 {
            return Err(SchemaError::CorruptCatalog(
                "too many function parameters in catalog".to_string(),
            ));
        }
        let mut params = Vec::with_capacity(param_count);
        for _ in 0..param_count {
            let pname = r.read_str()?;
            let ty = ColumnType::from_tag(r.read_u8()?)?;
            params.push((pname, ty));
        }
        let return_type = ColumnType::from_tag(r.read_u8()?)?;
        let body = r.read_str()?;
        if r.pos != bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "trailing bytes in FunctionDef".to_string(),
            ));
        }
        Ok(Self {
            name,
            params,
            return_type,
            body,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub id: u16,
    pub name: String,
    pub column_idx: usize,
    /// Additional key columns after `column_idx` (empty for single-column indexes).
    pub extra_column_indices: Vec<usize>,
    pub unique: bool,
}

impl IndexDef {
    pub fn all_column_indices(&self) -> impl Iterator<Item = usize> + '_ {
        std::iter::once(self.column_idx).chain(self.extra_column_indices.iter().copied())
    }

    pub fn column_count(&self) -> usize {
        1 + self.extra_column_indices.len()
    }

    pub fn contains_column(&self, column_idx: usize) -> bool {
        self.column_idx == column_idx || self.extra_column_indices.contains(&column_idx)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CheckOp {
    fn tag(self) -> u8 {
        match self {
            CheckOp::Eq => 1,
            CheckOp::Neq => 2,
            CheckOp::Lt => 3,
            CheckOp::Le => 4,
            CheckOp::Gt => 5,
            CheckOp::Ge => 6,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, SchemaError> {
        match tag {
            1 => Ok(CheckOp::Eq),
            2 => Ok(CheckOp::Neq),
            3 => Ok(CheckOp::Lt),
            4 => Ok(CheckOp::Le),
            5 => Ok(CheckOp::Gt),
            6 => Ok(CheckOp::Ge),
            other => Err(SchemaError::CorruptCatalog(format!(
                "unknown CHECK operator tag {other}"
            ))),
        }
    }

    pub fn matches(self, ord: Ordering) -> bool {
        match self {
            CheckOp::Eq => ord == Ordering::Equal,
            CheckOp::Neq => ord != Ordering::Equal,
            CheckOp::Lt => ord == Ordering::Less,
            CheckOp::Le => ord != Ordering::Greater,
            CheckOp::Gt => ord == Ordering::Greater,
            CheckOp::Ge => ord != Ordering::Less,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDef {
    pub name: String,
    pub column: String,
    pub op: CheckOp,
    pub value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FkAction {
    Restrict,
    Cascade,
    SetNull,
}

impl FkAction {
    fn tag(self) -> u8 {
        match self {
            FkAction::Restrict => 1,
            FkAction::Cascade => 2,
            FkAction::SetNull => 3,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, SchemaError> {
        match tag {
            1 => Ok(FkAction::Restrict),
            2 => Ok(FkAction::Cascade),
            3 => Ok(FkAction::SetNull),
            other => Err(SchemaError::CorruptCatalog(format!(
                "unknown foreign-key action tag {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyDef {
    pub name: String,
    /// First child column.
    pub column: String,
    /// Additional child columns after `column` (empty for single-column FKs).
    pub extra_columns: Vec<String>,
    pub ref_table: String,
    /// First referenced parent column.
    pub ref_column: String,
    /// Additional referenced parent columns after `ref_column`.
    pub extra_ref_columns: Vec<String>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
}

impl ForeignKeyDef {
    pub fn all_columns(&self) -> impl Iterator<Item = &str> + '_ {
        std::iter::once(self.column.as_str())
            .chain(self.extra_columns.iter().map(String::as_str))
    }

    pub fn all_ref_columns(&self) -> impl Iterator<Item = &str> + '_ {
        std::iter::once(self.ref_column.as_str())
            .chain(self.extra_ref_columns.iter().map(String::as_str))
    }

    pub fn column_count(&self) -> usize {
        1 + self.extra_columns.len()
    }
}

/// Declares the application-time (valid-time) period columns of a table.
///
/// The period is half-open `[from_column, to_column)`; the FROM column is
/// non-null and must be NOT NULL, while the TO column may be NULL to mean
/// an open-ended (currently valid) interval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidTimeDef {
    pub from_column: String,
    pub to_column: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    pub id: u32,
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub pk_idx: usize,
    pub indexes: Vec<IndexDef>,
    pub next_index_id: u16,
    pub checks: Vec<CheckDef>,
    pub foreign_keys: Vec<ForeignKeyDef>,
    pub valid_time: Option<ValidTimeDef>,
}

const SCHEMA_MAGIC: u32 = 0x4158_5453; // "AXTS"
const SCHEMA_VERSION: u8 = 8;
const SCHEMA_VERSION_V1: u8 = 1;
const SCHEMA_VERSION_V2: u8 = 2;
const SCHEMA_VERSION_V3: u8 = 3;
const SCHEMA_VERSION_V4: u8 = 4;
const SCHEMA_VERSION_V5: u8 = 5;
const SCHEMA_VERSION_V6: u8 = 6;
const SCHEMA_VERSION_V7: u8 = 7;
const SCHEMA_VERSION_V8: u8 = 8;

#[derive(Clone, Copy)]
pub(crate) enum LegacyV5Layout {
    Composite,
    Generated,
    OnUpdate,
}

#[derive(Clone, Copy)]
struct SchemaLayout {
    generated: bool,
    composite_indexes: bool,
    composite_fks: bool,
    fk_on_update: bool,
}

const CURRENT_LAYOUT: SchemaLayout = SchemaLayout {
    generated: true,
    composite_indexes: true,
    composite_fks: true,
    fk_on_update: true,
};

const V6_LAYOUT: SchemaLayout = SchemaLayout {
    generated: true,
    composite_indexes: true,
    composite_fks: true,
    fk_on_update: false,
};

impl TableSchema {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Finds a single-column index on `column_idx` usable for point/range lookups.
    pub fn index_for_column(&self, column_idx: usize) -> Option<&IndexDef> {
        self.indexes
            .iter()
            .find(|idx| idx.extra_column_indices.is_empty() && idx.column_idx == column_idx)
    }

    pub fn encode(&self) -> Vec<u8> {
        self.encode_version(SCHEMA_VERSION)
    }

    pub(crate) fn encode_version(&self, version: u8) -> Vec<u8> {
        let layout = match version {
            1..=4 => SchemaLayout {
                generated: false,
                composite_indexes: false,
                composite_fks: false,
                fk_on_update: false,
            },
            5 => SchemaLayout {
                generated: false,
                composite_indexes: true,
                composite_fks: true,
                fk_on_update: false,
            },
            6 => V6_LAYOUT,
            _ => CURRENT_LAYOUT,
        };
        self.encode_with_layout(version, layout)
    }

    pub(crate) fn encode_legacy_v5(&self, kind: LegacyV5Layout) -> Vec<u8> {
        let layout = match kind {
            LegacyV5Layout::Composite => SchemaLayout {
                generated: false,
                composite_indexes: true,
                composite_fks: true,
                fk_on_update: false,
            },
            LegacyV5Layout::Generated => SchemaLayout {
                generated: true,
                composite_indexes: false,
                composite_fks: false,
                fk_on_update: false,
            },
            LegacyV5Layout::OnUpdate => SchemaLayout {
                generated: false,
                composite_indexes: false,
                composite_fks: false,
                fk_on_update: true,
            },
        };
        self.encode_with_layout(SCHEMA_VERSION_V5, layout)
    }

    fn encode_with_layout(&self, version: u8, layout: SchemaLayout) -> Vec<u8> {
        let mut buf = Vec::with_capacity(128);
        buf.extend_from_slice(&SCHEMA_MAGIC.to_le_bytes());
        buf.push(version);
        buf.extend_from_slice(&self.id.to_le_bytes());
        write_str(&mut buf, &self.name);
        buf.extend_from_slice(&(self.pk_idx as u32).to_le_bytes());
        buf.extend_from_slice(&self.next_index_id.to_le_bytes());

        buf.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for col in &self.columns {
            write_str(&mut buf, &col.name);
            buf.push(col.col_type.to_tag());
            buf.push(u8::from(col.nullable));
            buf.push(u8::from(col.primary_key));
            buf.push(u8::from(col.unique));
            if version >= SCHEMA_VERSION_V4 {
                match &col.default {
                    None => buf.push(0),
                    Some(value) => {
                        buf.push(1);
                        let encoded = crate::codec::encode_row(std::slice::from_ref(value));
                        buf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
                        buf.extend_from_slice(&encoded);
                    }
                }
            }
            if layout.generated {
                match &col.generated {
                    None => buf.push(0),
                    Some(expr) => {
                        buf.push(1);
                        write_str(&mut buf, expr);
                    }
                }
            }
        }

        buf.extend_from_slice(&(self.indexes.len() as u32).to_le_bytes());
        for idx in &self.indexes {
            buf.extend_from_slice(&idx.id.to_le_bytes());
            write_str(&mut buf, &idx.name);
            if layout.composite_indexes {
                buf.extend_from_slice(&(idx.column_count() as u32).to_le_bytes());
                for col_idx in idx.all_column_indices() {
                    buf.extend_from_slice(&(col_idx as u32).to_le_bytes());
                }
            } else {
                buf.extend_from_slice(&(idx.column_idx as u32).to_le_bytes());
            }
            buf.push(u8::from(idx.unique));
        }

        if version >= SCHEMA_VERSION_V2 {
            buf.extend_from_slice(&(self.checks.len() as u32).to_le_bytes());
            for check in &self.checks {
                write_str(&mut buf, &check.name);
                write_str(&mut buf, &check.column);
                buf.push(check.op.tag());
                let encoded = crate::codec::encode_row(std::slice::from_ref(&check.value));
                buf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
                buf.extend_from_slice(&encoded);
            }
        }

        if version >= SCHEMA_VERSION_V3 {
            buf.extend_from_slice(&(self.foreign_keys.len() as u32).to_le_bytes());
            for fk in &self.foreign_keys {
                write_str(&mut buf, &fk.name);
                if layout.composite_fks {
                    buf.extend_from_slice(&(fk.column_count() as u32).to_le_bytes());
                    for col in fk.all_columns() {
                        write_str(&mut buf, col);
                    }
                    write_str(&mut buf, &fk.ref_table);
                    let ref_count = 1 + fk.extra_ref_columns.len();
                    buf.extend_from_slice(&(ref_count as u32).to_le_bytes());
                    for col in fk.all_ref_columns() {
                        write_str(&mut buf, col);
                    }
                    buf.push(fk.on_delete.tag());
                    if layout.fk_on_update {
                        buf.push(fk.on_update.tag());
                    }
                } else {
                    write_str(&mut buf, &fk.column);
                    write_str(&mut buf, &fk.ref_table);
                    write_str(&mut buf, &fk.ref_column);
                    buf.push(fk.on_delete.tag());
                    if layout.fk_on_update {
                        buf.push(fk.on_update.tag());
                    }
                }
            }
        }

        if version >= SCHEMA_VERSION_V8 {
            match &self.valid_time {
                None => buf.push(0),
                Some(valid_time) => {
                    buf.push(1);
                    write_str(&mut buf, &valid_time.from_column);
                    write_str(&mut buf, &valid_time.to_column);
                }
            }
        }

        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SchemaError> {
        if bytes.len() < 5 {
            return Err(SchemaError::CorruptCatalog(
                "invalid TableSchema magic or version".to_string(),
            ));
        }
        let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
        if magic != SCHEMA_MAGIC {
            return Err(SchemaError::CorruptCatalog(
                "invalid TableSchema magic or version".to_string(),
            ));
        }
        match bytes[4] {
            SCHEMA_VERSION_V1..=SCHEMA_VERSION_V4 => {
                let layout = SchemaLayout {
                    generated: false,
                    composite_indexes: false,
                    composite_fks: false,
                    fk_on_update: false,
                };
                Self::decode_with_layout(bytes, layout)
            }
            SCHEMA_VERSION_V5 => {
                let layouts = [
                    SchemaLayout {
                        generated: false,
                        composite_indexes: true,
                        composite_fks: true,
                        fk_on_update: false,
                    },
                    SchemaLayout {
                        generated: true,
                        composite_indexes: false,
                        composite_fks: false,
                        fk_on_update: false,
                    },
                    SchemaLayout {
                        generated: false,
                        composite_indexes: false,
                        composite_fks: false,
                        fk_on_update: true,
                    },
                ];
                let mut last_err = None;
                for layout in layouts {
                    match Self::decode_with_layout(bytes, layout) {
                        Ok(schema) => return Ok(schema),
                        Err(err) => last_err = Some(err),
                    }
                }
                Err(last_err.unwrap_or_else(|| {
                    SchemaError::CorruptCatalog("invalid legacy v5 TableSchema".to_string())
                }))
            }
            SCHEMA_VERSION_V6 => Self::decode_with_layout(bytes, V6_LAYOUT),
            SCHEMA_VERSION_V7 | SCHEMA_VERSION_V8 => {
                Self::decode_with_layout(bytes, CURRENT_LAYOUT)
            }
            _ => Err(SchemaError::CorruptCatalog(
                "invalid TableSchema magic or version".to_string(),
            )),
        }
    }

    fn decode_with_layout(bytes: &[u8], layout: SchemaLayout) -> Result<Self, SchemaError> {
        let mut r = BytesReader { bytes, pos: 0 };
        let magic = r.read_u32()?;
        let version = r.read_u8()?;
        if magic != SCHEMA_MAGIC || version == 0 || version > SCHEMA_VERSION {
            return Err(SchemaError::CorruptCatalog(
                "invalid TableSchema magic or version".to_string(),
            ));
        }
        let id = r.read_u32()?;
        let name = r.read_str()?;
        let pk_idx = r.read_u32()? as usize;
        let next_index_id = r.read_u16()?;

        let col_count = r.read_u32()? as usize;
        let mut columns = Vec::with_capacity(col_count.min(256));
        for _ in 0..col_count {
            let col_name = r.read_str()?;
            let col_type = ColumnType::from_tag(r.read_u8()?)?;
            let nullable = r.read_u8()? != 0;
            let primary_key = r.read_u8()? != 0;
            let unique = r.read_u8()? != 0;
            let default = if version >= SCHEMA_VERSION_V4 {
                match r.read_u8()? {
                    0 => None,
                    1 => {
                        let len = r.read_u32()? as usize;
                        let raw = r.take(len)?;
                        let mut values = crate::codec::decode_row(raw)?;
                        if values.len() != 1 {
                            return Err(SchemaError::CorruptCatalog(
                                "column default must contain exactly one value".to_string(),
                            ));
                        }
                        Some(values.pop().unwrap())
                    }
                    tag => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "invalid column default tag {tag}"
                        )))
                    }
                }
            } else {
                None
            };
            let generated = if layout.generated {
                match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_str()?),
                    tag => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "invalid column generated tag {tag}"
                        )))
                    }
                }
            } else {
                None
            };
            columns.push(ColumnDef {
                name: col_name,
                col_type,
                nullable,
                primary_key,
                unique,
                default,
                generated,
            });
        }

        let idx_count = r.read_u32()? as usize;
        let mut indexes = Vec::with_capacity(idx_count.min(256));
        for _ in 0..idx_count {
            let idx_id = r.read_u16()?;
            let idx_name = r.read_str()?;
            let (column_idx, extra_column_indices) = if layout.composite_indexes {
                let col_count = r.read_u32()? as usize;
                if col_count == 0 || col_count > 256 {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "invalid index column count {col_count}"
                    )));
                }
                let mut cols = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    cols.push(r.read_u32()? as usize);
                }
                (cols[0], cols[1..].to_vec())
            } else {
                (r.read_u32()? as usize, Vec::new())
            };
            let unique = r.read_u8()? != 0;
            indexes.push(IndexDef {
                id: idx_id,
                name: idx_name,
                column_idx,
                extra_column_indices,
                unique,
            });
        }

        let mut checks = Vec::new();
        if version >= SCHEMA_VERSION_V2 {
            let check_count = r.read_u32()? as usize;
            if check_count > 256 {
                return Err(SchemaError::CorruptCatalog(
                    "too many CHECK constraints in schema".to_string(),
                ));
            }
            for _ in 0..check_count {
                let check_name = r.read_str()?;
                let column = r.read_str()?;
                let op = CheckOp::from_tag(r.read_u8()?)?;
                let value_len = r.read_u32()? as usize;
                let raw_value = r.take(value_len)?;
                let mut values = crate::codec::decode_row(raw_value)?;
                if values.len() != 1 {
                    return Err(SchemaError::CorruptCatalog(
                        "CHECK value must contain exactly one value".to_string(),
                    ));
                }
                checks.push(CheckDef {
                    name: check_name,
                    column,
                    op,
                    value: values.pop().unwrap(),
                });
            }
        }

        let mut foreign_keys = Vec::new();
        if version >= SCHEMA_VERSION_V3 && !(version == SCHEMA_VERSION_V3 && r.pos == bytes.len())
        {
            let fk_count = r.read_u32()? as usize;
            if fk_count > 256 {
                return Err(SchemaError::CorruptCatalog(
                    "too many foreign keys in schema".to_string(),
                ));
            }
            for _ in 0..fk_count {
                let name = r.read_str()?;
                let (column, extra_columns, ref_table, ref_column, extra_ref_columns) =
                    if layout.composite_fks {
                        let col_count = r.read_u32()? as usize;
                        if col_count == 0 || col_count > 256 {
                            return Err(SchemaError::CorruptCatalog(format!(
                                "invalid foreign key column count {col_count}"
                            )));
                        }
                        let mut cols = Vec::with_capacity(col_count);
                        for _ in 0..col_count {
                            cols.push(r.read_str()?);
                        }
                        let ref_table = r.read_str()?;
                        let ref_count = r.read_u32()? as usize;
                        if ref_count != col_count {
                            return Err(SchemaError::CorruptCatalog(format!(
                                "foreign key column count mismatch: {col_count} vs {ref_count}"
                            )));
                        }
                        let mut ref_cols = Vec::with_capacity(ref_count);
                        for _ in 0..ref_count {
                            ref_cols.push(r.read_str()?);
                        }
                        (
                            cols[0].clone(),
                            cols[1..].to_vec(),
                            ref_table,
                            ref_cols[0].clone(),
                            ref_cols[1..].to_vec(),
                        )
                    } else {
                        (
                            r.read_str()?,
                            Vec::new(),
                            r.read_str()?,
                            r.read_str()?,
                            Vec::new(),
                        )
                    };
                let on_delete = FkAction::from_tag(r.read_u8()?)?;
                let on_update = if layout.fk_on_update {
                    FkAction::from_tag(r.read_u8()?)?
                } else {
                    FkAction::Restrict
                };
                foreign_keys.push(ForeignKeyDef {
                    name,
                    column,
                    extra_columns,
                    ref_table,
                    ref_column,
                    extra_ref_columns,
                    on_delete,
                    on_update,
                });
            }
        }

        let valid_time = if version >= SCHEMA_VERSION_V8 {
            match r.read_u8()? {
                0 => None,
                1 => {
                    let from_column = r.read_str()?;
                    let to_column = r.read_str()?;
                    Some(ValidTimeDef {
                        from_column,
                        to_column,
                    })
                }
                tag => {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "invalid valid-time tag {tag}"
                    )))
                }
            }
        } else {
            None
        };

        if r.pos != bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "trailing bytes in TableSchema".to_string(),
            ));
        }

        Ok(Self {
            id,
            name,
            columns,
            pk_idx,
            indexes,
            next_index_id,
            checks,
            foreign_keys,
            valid_time,
        })
    }
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
    buf.extend_from_slice(b);
}

struct BytesReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> BytesReader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], SchemaError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| SchemaError::CorruptCatalog("catalog read overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "unexpected EOF decoding catalog".to_string(),
            ));
        }
        let s = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn read_u8(&mut self) -> Result<u8, SchemaError> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, SchemaError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32, SchemaError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_str(&mut self) -> Result<String, SchemaError> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|e| SchemaError::CorruptCatalog(format!("invalid UTF-8 in catalog: {e}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaError {
    TableAlreadyExists(String),
    TableNotFound(String),
    ViewAlreadyExists(String),
    ViewNotFound(String),
    MaterializedViewAlreadyExists(String),
    MaterializedViewNotFound(String),
    TriggerAlreadyExists(String),
    TriggerNotFound(String),
    TriggerRecursionExceeded(usize),
    FunctionAlreadyExists(String),
    FunctionNotFound(String),
    ChangefeedAlreadyExists(String),
    ChangefeedNotFound(String),
    ChangeCursorExpired {
        requested: u64,
        earliest_available: u64,
    },
    IndexAlreadyExists(String),
    IndexNotFound(String),
    ColumnNotFound(String),
    DuplicateColumn(String),
    MissingPrimaryKey(String),
    TypeMismatch { expected: ColumnType, got: String },
    NotNullViolation { column: String },
    PrimaryKeyViolation { table: String },
    UniqueViolation { table: String, index: String },
    CheckViolation { table: String, constraint: String },
    ForeignKeyViolation { table: String, constraint: String },
    NoActiveTransaction(String),
    TransactionAborted,
    InvalidTransactionState(String),
    SerializationFailure(String),
    SavepointNotFound(String),
    PermissionDenied(String),
    ParseError(String),
    CorruptCatalog(String),
    Overloaded(String),
    Io(IoError),
}

impl SchemaError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            SchemaError::TableAlreadyExists(_)
            | SchemaError::IndexAlreadyExists(_)
            | SchemaError::ViewAlreadyExists(_)
            | SchemaError::MaterializedViewAlreadyExists(_)
            | SchemaError::TriggerAlreadyExists(_)
            | SchemaError::ChangefeedAlreadyExists(_) => "42P07",
            SchemaError::FunctionAlreadyExists(_) => "42723",
            SchemaError::FunctionNotFound(_) => "42883",
            SchemaError::TableNotFound(_)
            | SchemaError::ViewNotFound(_)
            | SchemaError::MaterializedViewNotFound(_) => "42P01",
            SchemaError::TriggerNotFound(_) | SchemaError::ChangefeedNotFound(_) => "42704",
            SchemaError::ChangeCursorExpired { .. } => "22023",
            SchemaError::TriggerRecursionExceeded(_) => "54001",
            SchemaError::IndexNotFound(_) => "42704",
            SchemaError::ColumnNotFound(_) | SchemaError::DuplicateColumn(_) => "42703",
            SchemaError::MissingPrimaryKey(_) | SchemaError::ParseError(_) => "42601",
            SchemaError::TypeMismatch { .. } => "22P02",
            SchemaError::NotNullViolation { .. } => "23502",
            SchemaError::PrimaryKeyViolation { .. } | SchemaError::UniqueViolation { .. } => {
                "23505"
            }
            SchemaError::CheckViolation { .. } => "23514",
            SchemaError::ForeignKeyViolation { .. } => "23503",
            SchemaError::NoActiveTransaction(_) => "25P01",
            SchemaError::TransactionAborted => "25P02",
            SchemaError::InvalidTransactionState(_) => "25001",
            SchemaError::SerializationFailure(_) => "40001",
            SchemaError::SavepointNotFound(_) => "3B001",
            SchemaError::PermissionDenied(_) => "42501",
            SchemaError::Overloaded(_) => "53300",
            SchemaError::CorruptCatalog(_) | SchemaError::Io(_) => "XX000",
        }
    }
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaError::TableAlreadyExists(t) => write!(f, "table \"{t}\" already exists"),
            SchemaError::TableNotFound(t) => write!(f, "table \"{t}\" does not exist"),
            SchemaError::ViewAlreadyExists(v) => write!(f, "view \"{v}\" already exists"),
            SchemaError::ViewNotFound(v) => write!(f, "view \"{v}\" does not exist"),
            SchemaError::MaterializedViewAlreadyExists(v) => {
                write!(f, "materialized view \"{v}\" already exists")
            }
            SchemaError::MaterializedViewNotFound(v) => {
                write!(f, "materialized view \"{v}\" does not exist")
            }
            SchemaError::TriggerAlreadyExists(t) => write!(f, "trigger \"{t}\" already exists"),
            SchemaError::TriggerNotFound(t) => write!(f, "trigger \"{t}\" does not exist"),
            SchemaError::TriggerRecursionExceeded(max) => write!(
                f,
                "trigger recursion depth exceeded the maximum of {max} nested trigger invocations"
            ),
            SchemaError::FunctionAlreadyExists(v) => {
                write!(f, "function \"{v}\" already exists")
            }
            SchemaError::FunctionNotFound(v) => write!(f, "function \"{v}\" does not exist"),
            SchemaError::ChangefeedAlreadyExists(v) => {
                write!(f, "changefeed \"{v}\" already exists")
            }
            SchemaError::ChangefeedNotFound(v) => write!(f, "changefeed \"{v}\" does not exist"),
            SchemaError::ChangeCursorExpired {
                requested,
                earliest_available,
            } => write!(
                f,
                "CDC cursor {requested} has expired; earliest available sequence is {earliest_available}"
            ),
            SchemaError::IndexAlreadyExists(i) => write!(f, "index \"{i}\" already exists"),
            SchemaError::IndexNotFound(i) => write!(f, "index \"{i}\" does not exist"),
            SchemaError::ColumnNotFound(c) => write!(f, "column \"{c}\" does not exist"),
            SchemaError::DuplicateColumn(c) => write!(f, "duplicate column \"{c}\""),
            SchemaError::MissingPrimaryKey(t) => {
                write!(f, "table \"{t}\" must define exactly one PRIMARY KEY")
            }
            SchemaError::TypeMismatch { expected, got } => {
                write!(f, "type mismatch: expected {expected:?}, got {got}")
            }
            SchemaError::NotNullViolation { column } => {
                write!(f, "null value in column \"{column}\" violates not-null constraint")
            }
            SchemaError::PrimaryKeyViolation { table } => {
                write!(f, "duplicate key value violates primary key constraint on \"{table}\"")
            }
            SchemaError::UniqueViolation { table, index } => {
                write!(
                    f,
                    "duplicate key value violates unique constraint \"{index}\" on \"{table}\""
                )
            }
            SchemaError::CheckViolation { table, constraint } => {
                write!(
                    f,
                    "new row for relation \"{table}\" violates check constraint \"{constraint}\""
                )
            }
            SchemaError::ForeignKeyViolation { table, constraint } => {
                write!(
                    f,
                    "insert or update on table \"{table}\" violates foreign key constraint \"{constraint}\""
                )
            }
            SchemaError::NoActiveTransaction(msg) => write!(f, "{msg}"),
            SchemaError::TransactionAborted => write!(
                f,
                "current transaction is aborted, commands ignored until end of transaction block"
            ),
            SchemaError::InvalidTransactionState(msg) => write!(f, "{msg}"),
            SchemaError::SerializationFailure(msg) => write!(
                f,
                "could not serialize access due to concurrent update: {msg}"
            ),
            SchemaError::SavepointNotFound(name) => {
                write!(f, "savepoint \"{name}\" does not exist")
            }
            SchemaError::PermissionDenied(msg) => write!(f, "permission denied: {msg}"),
            SchemaError::ParseError(msg) => write!(f, "syntax error: {msg}"),
            SchemaError::CorruptCatalog(msg) => write!(f, "corrupt catalog/row: {msg}"),
            SchemaError::Overloaded(msg) => write!(f, "{msg}"),
            SchemaError::Io(err) => write!(f, "storage error: {err}"),
        }
    }
}

impl std::error::Error for SchemaError {}

impl From<IoError> for SchemaError {
    fn from(err: IoError) -> Self {
        SchemaError::Io(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> TableSchema {
        TableSchema {
            id: 3,
            name: "t".to_string(),
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: ColumnType::Int,
                    nullable: false,
                    primary_key: true,
                    unique: true,
                    default: None,
                    generated: None,
                },
                ColumnDef {
                    name: "name".to_string(),
                    col_type: ColumnType::Text,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: Some(Value::Text("x".to_string())),
                    generated: None,
                },
            ],
            pk_idx: 0,
            indexes: vec![IndexDef {
                id: 1,
                name: "idx".to_string(),
                column_idx: 0,
                extra_column_indices: Vec::new(),
                unique: true,
            }],
            next_index_id: 2,
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            valid_time: None,
        }
    }

    #[test]
    fn decodes_legacy_v5_layouts_and_v6() {
        let base = sample_schema();
        for layout in [
            LegacyV5Layout::Composite,
            LegacyV5Layout::Generated,
            LegacyV5Layout::OnUpdate,
        ] {
            let encoded = base.encode_legacy_v5(layout);
            let decoded = TableSchema::decode(&encoded).unwrap();
            assert_eq!(decoded, base);
        }

        let mut generated = base.clone();
        generated.columns[1].generated = Some("abs(id)".to_string());
        let decoded = TableSchema::decode(&generated.encode_legacy_v5(LegacyV5Layout::Generated))
            .unwrap();
        assert_eq!(decoded, generated);

        let mut with_fk = base.clone();
        with_fk.foreign_keys.push(ForeignKeyDef {
            name: "fk".to_string(),
            column: "id".to_string(),
            extra_columns: vec!["name".to_string()],
            ref_table: "p".to_string(),
            ref_column: "id".to_string(),
            extra_ref_columns: vec!["name".to_string()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::SetNull,
        });
        let decoded_v6 = TableSchema::decode(&with_fk.encode_version(6)).unwrap();
        assert_eq!(decoded_v6.foreign_keys[0].on_update, FkAction::Restrict);
        assert_eq!(decoded_v6.foreign_keys[0].extra_columns, vec!["name"]);
        let decoded_v7 = TableSchema::decode(&with_fk.encode_version(7)).unwrap();
        assert_eq!(decoded_v7, with_fk);
        assert_eq!(decoded_v7.valid_time, None);
        let decoded_v8 = TableSchema::decode(&with_fk.encode()).unwrap();
        assert_eq!(decoded_v8, with_fk);
        assert_eq!(decoded_v8.valid_time, None);

        let mut valid_time = base.clone();
        valid_time.valid_time = Some(ValidTimeDef {
            from_column: "id".to_string(),
            to_column: "name".to_string(),
        });
        let decoded = TableSchema::decode(&valid_time.encode()).unwrap();
        assert_eq!(decoded, valid_time);

        let mut composite_v5 = with_fk.clone();
        composite_v5.foreign_keys[0].on_update = FkAction::Restrict;
        composite_v5.indexes[0].extra_column_indices = vec![1];
        let decoded = TableSchema::decode(&composite_v5.encode_version(5)).unwrap();
        assert_eq!(decoded, composite_v5);
    }
}
