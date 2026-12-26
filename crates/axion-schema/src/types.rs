//! Schema types, typed runtime values, and error definitions for `axion-schema`.

use std::cmp::Ordering;
use std::fmt;

use axion_hal::IoError;
use axion_json::JsonValue;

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
    TimestampTz,
    Uuid,
    Jsonb,
    Array,
    Inet,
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
            ColumnType::TimestampTz => 1184, // timestamp with time zone
            ColumnType::Uuid => 2950,    // uuid
            ColumnType::Jsonb => 3802,   // jsonb
            ColumnType::Array => 1009,   // generic array text protocol
            ColumnType::Inet => 869,     // inet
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
            ColumnType::TimestampTz => 8,
            ColumnType::Uuid => 16,
            ColumnType::Jsonb => -1,
            ColumnType::Array => -1,
            ColumnType::Inet => -1,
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
            ColumnType::Jsonb => 8,
            ColumnType::TimestampTz => 9,
            ColumnType::Uuid => 10,
            ColumnType::Array => 11,
            ColumnType::Inet => 12,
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
            8 => Ok(ColumnType::Jsonb),
            9 => Ok(ColumnType::TimestampTz),
            10 => Ok(ColumnType::Uuid),
            11 => Ok(ColumnType::Array),
            12 => Ok(ColumnType::Inet),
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

/// Parses a timestamp with optional `Z` or numeric `±HH[:MM]` offset, normalized to UTC.
pub fn parse_timestamptz(text: &str) -> Option<i64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let (base, offset_secs) = if let Some(stripped) = text.strip_suffix(['Z', 'z']) {
        (stripped, 0i64)
    } else {
        // Find a trailing numeric offset after the date/time body.
        let bytes = text.as_bytes();
        let mut split = None;
        for i in (11..bytes.len()).rev() {
            if matches!(bytes[i], b'+' | b'-') {
                split = Some(i);
                break;
            }
        }
        match split {
            Some(idx) => {
                let off = &text[idx..];
                let sign = if off.starts_with('-') { -1i64 } else { 1i64 };
                let digits = off[1..].replace(':', "");
                let (h, m) = match digits.len() {
                    2 => (&digits[..2], "00"),
                    4 => (&digits[..2], &digits[2..]),
                    _ => return None,
                };
                let hours: i64 = h.parse().ok()?;
                let mins: i64 = m.parse().ok()?;
                if hours > 23 || mins > 59 {
                    return None;
                }
                (text[..idx].trim_end(), sign * (hours * 3600 + mins * 60))
            }
            None => (text, 0),
        }
    };
    let local = parse_timestamp(base)?;
    let utc = local.checked_sub(offset_secs.checked_mul(1_000_000)?)?;
    Some(utc)
}

/// Formats UTC microseconds as `YYYY-MM-DD HH:MM:SS[.ffffff]+00`.
pub fn format_timestamptz(micros: i64) -> String {
    format!("{}+00", format_timestamp(micros))
}

/// Parses a canonical UUID string (hyphenated or 32 hex digits) into 16 bytes.
pub fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let text = text.trim();
    let compact: String = if text.len() == 36
        && text.as_bytes()[8] == b'-'
        && text.as_bytes()[13] == b'-'
        && text.as_bytes()[18] == b'-'
        && text.as_bytes()[23] == b'-'
    {
        text.chars().filter(|c| *c != '-').collect()
    } else if text.len() == 32 {
        text.to_string()
    } else {
        return None;
    };
    if compact.len() != 32 || !compact.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&compact[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// Declarative table partitioning strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
    Range,
    List,
    Hash,
}

/// Bound of one partition child table.
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionBound {
    Range { from: Option<Vec<Value>>, to: Option<Vec<Value>> },
    List(Vec<Vec<Value>>),
    Hash { modulus: u32, remainder: u32 },
}

/// Parsed IPv4/IPv6 address with an optional network prefix length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InetAddr {
    pub family: u8,
    pub addr: [u8; 16],
    pub prefix: u8,
}

impl Ord for InetAddr {
    fn cmp(&self, other: &Self) -> Ordering {
        self.family
            .cmp(&other.family)
            .then_with(|| self.addr.cmp(&other.addr))
            .then_with(|| self.prefix.cmp(&other.prefix))
    }
}

impl PartialOrd for InetAddr {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Parses IPv4/IPv6 text with an optional `/prefix` length.
pub fn parse_inet(text: &str) -> Option<InetAddr> {
    let text = text.trim();
    let (addr_part, prefix_part) = match text.split_once('/') {
        Some((addr, prefix)) => (addr, Some(prefix)),
        None => (text, None),
    };
    let ip: std::net::IpAddr = addr_part.parse().ok()?;
    let mut addr = [0u8; 16];
    match ip {
        std::net::IpAddr::V4(v4) => {
            addr[..4].copy_from_slice(&v4.octets());
            let prefix = match prefix_part {
                Some(p) => p.parse::<u8>().ok()?,
                None => 32,
            };
            if prefix > 32 {
                return None;
            }
            Some(InetAddr {
                family: 4,
                addr,
                prefix,
            })
        }
        std::net::IpAddr::V6(v6) => {
            addr.copy_from_slice(&v6.octets());
            let prefix = match prefix_part {
                Some(p) => p.parse::<u8>().ok()?,
                None => 128,
            };
            if prefix > 128 {
                return None;
            }
            Some(InetAddr {
                family: 6,
                addr,
                prefix,
            })
        }
    }
}

/// Formats an inet value; the prefix is shown unless it is a full host address.
pub fn format_inet(value: &InetAddr) -> String {
    let base = if value.family == 4 {
        let v4 = std::net::Ipv4Addr::new(
            value.addr[0],
            value.addr[1],
            value.addr[2],
            value.addr[3],
        );
        v4.to_string()
    } else {
        let v6 = std::net::Ipv6Addr::from(value.addr);
        v6.to_string()
    };
    let full = if value.family == 4 { 32 } else { 128 };
    if value.prefix == full {
        base
    } else {
        format!("{base}/{}", value.prefix)
    }
}

/// Formats an array as PostgreSQL-like `{a,b,...}` text.
pub fn format_array(values: &[Value]) -> String {
    let mut out = String::from("{");
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match value {
            Value::Array(_) => out.push_str(&format_array(value.as_array().unwrap())),
            other => {
                let text = other.format_pg_text().unwrap_or_else(|| "NULL".to_string());
                let needs_quote = text.is_empty()
                    || text.contains([',', '{', '}', '"', ' ']);
                if needs_quote {
                    out.push('"');
                    for ch in text.chars() {
                        if ch == '"' || ch == '\\' {
                            out.push('\\');
                        }
                        out.push(ch);
                    }
                    out.push('"');
                } else {
                    out.push_str(&text);
                }
            }
        }
    }
    out.push('}');
    out
}

/// Parses a simple `{a,b,...}` array literal into string elements.
pub fn parse_array_text(text: &str) -> Option<Vec<String>> {
    let text = text.trim();
    let inner = text.strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    let mut chars = inner.chars().peekable();
    loop {
        let mut item = String::new();
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut closed = false;
            while let Some(ch) = chars.next() {
                if ch == '\\' {
                    if let Some(next) = chars.next() {
                        item.push(next);
                    }
                } else if ch == '"' {
                    closed = true;
                    break;
                } else {
                    item.push(ch);
                }
            }
            if !closed {
                return None;
            }
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
            if let Some(c) = chars.next() {
                if c != ',' {
                    return None;
                }
                out.push(item);
                continue;
            }
            out.push(item);
            break;
        }
        let mut done = false;
        while let Some(&ch) = chars.peek() {
            if ch == ',' {
                chars.next();
                break;
            }
            chars.next();
            item.push(ch);
            if chars.peek().is_none() {
                done = true;
                break;
            }
        }
        let trimmed = item.trim().to_string();
        out.push(trimmed);
        if done {
            break;
        }
    }
    Some(out)
}

/// Formats 16 UUID bytes in canonical lowercase hyphenated form.
pub fn format_uuid(bytes: &[u8; 16]) -> String {
    let mut out = String::with_capacity(36);
    for (i, byte) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push_str(&format!("{byte:02x}"));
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
    TimestampTz(i64),
    Uuid([u8; 16]),
    Jsonb(JsonValue),
    Array(Vec<Value>),
    Inet(InetAddr),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(v) => Some(*v),
            _ => None,
        }
    }

    fn text_to_array(&self, element: Option<&ColumnType>) -> Option<Value> {
        let Value::Text(text) = self else {
            return None;
        };
        let raw = parse_array_text(text)?;
        let mut out = Vec::with_capacity(raw.len());
        for item in raw {
            if item.eq_ignore_ascii_case("null") {
                out.push(Value::Null);
            } else if let Some(element) = element {
                let parsed = Value::Text(item).coerce_for_column(*element).ok()?;
                out.push(parsed);
            } else {
                out.push(Value::Text(item));
            }
        }
        Some(Value::Array(out))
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
                | (Value::TimestampTz(_), ColumnType::TimestampTz)
                | (Value::Uuid(_), ColumnType::Uuid)
                | (Value::Jsonb(_), ColumnType::Jsonb)
                | (Value::Array(_), ColumnType::Array)
                | (Value::Inet(_), ColumnType::Inet)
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
            (Value::Text(s), ColumnType::Jsonb) => {
                axion_json::parse(s).map(Value::Jsonb).map_err(|_| {
                    SchemaError::TypeMismatch {
                        expected: ColumnType::Jsonb,
                        got: format!("{self:?}"),
                    }
                })
            }
            (Value::Text(s), ColumnType::TimestampTz) => {
                parse_timestamptz(s).map(Value::TimestampTz).ok_or_else(|| {
                    SchemaError::TypeMismatch {
                        expected: ColumnType::TimestampTz,
                        got: format!("{self:?}"),
                    }
                })
            }
            (Value::Text(s), ColumnType::Uuid) => {
                parse_uuid(s).map(Value::Uuid).ok_or_else(|| {
                    SchemaError::TypeMismatch {
                        expected: ColumnType::Uuid,
                        got: format!("{self:?}"),
                    }
                })
            }
            (Value::Timestamp(us), ColumnType::TimestampTz) => Ok(Value::TimestampTz(*us)),
            (Value::TimestampTz(us), ColumnType::Timestamp) => Ok(Value::Timestamp(*us)),
            (Value::Text(_), ColumnType::Array) => self
                .text_to_array(None)
                .ok_or_else(|| SchemaError::TypeMismatch {
                    expected: ColumnType::Array,
                    got: format!("{self:?}"),
                }),
            (Value::Text(s), ColumnType::Inet) => {
                parse_inet(s).map(Value::Inet).ok_or_else(|| SchemaError::TypeMismatch {
                    expected: ColumnType::Inet,
                    got: format!("{self:?}"),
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
            Value::Text(s) if col_type == ColumnType::Jsonb => {
                let parsed = axion_json::parse(&s);
                let got = format!("{:?}", Value::Text(s));
                parsed
                    .map(Value::Jsonb)
                    .map_err(|_| SchemaError::TypeMismatch {
                        expected: ColumnType::Jsonb,
                        got,
                    })
            }
            Value::Text(s) if col_type == ColumnType::TimestampTz => {
                let got = format!("{:?}", Value::Text(s.clone()));
                parse_timestamptz(&s)
                    .map(Value::TimestampTz)
                    .ok_or_else(|| SchemaError::TypeMismatch {
                        expected: ColumnType::TimestampTz,
                        got,
                    })
            }
            Value::Text(s) if col_type == ColumnType::Uuid => {
                let got = format!("{:?}", Value::Text(s.clone()));
                parse_uuid(&s)
                    .map(Value::Uuid)
                    .ok_or_else(|| SchemaError::TypeMismatch {
                        expected: ColumnType::Uuid,
                        got,
                    })
            }
            Value::Timestamp(us) if col_type == ColumnType::TimestampTz => {
                Ok(Value::TimestampTz(us))
            }
            Value::TimestampTz(us) if col_type == ColumnType::Timestamp => {
                Ok(Value::Timestamp(us))
            }
            Value::Text(_) if col_type == ColumnType::Array => self
                .text_to_array(None)
                .ok_or_else(|| SchemaError::TypeMismatch {
                    expected: ColumnType::Array,
                    got: format!("{self:?}"),
                }),
            Value::Text(s) if col_type == ColumnType::Inet => {
                let got = format!("{:?}", Value::Text(s.clone()));
                parse_inet(&s)
                    .map(Value::Inet)
                    .ok_or_else(|| SchemaError::TypeMismatch {
                        expected: ColumnType::Inet,
                        got,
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
            Value::TimestampTz(micros) => Some(format_timestamptz(*micros)),
            Value::Uuid(bytes) => Some(format_uuid(bytes)),
            Value::Jsonb(value) => Some(value.to_json_string()),
            Value::Array(items) => Some(format_array(items)),
            Value::Inet(addr) => Some(format_inet(addr)),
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
        (Value::TimestampTz(x), Value::TimestampTz(y)) => x.cmp(y),
        (Value::Uuid(x), Value::Uuid(y)) => x.cmp(y),
        (Value::Jsonb(x), Value::Jsonb(y)) => jsonb_cmp(x, y),
        (Value::Inet(x), Value::Inet(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) => {
            for (a, b) in x.iter().zip(y.iter()) {
                let ord = cmp_value(a, b);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        _ => variant_rank(a).cmp(&variant_rank(b)),
    }
}

fn jsonb_cmp(a: &JsonValue, b: &JsonValue) -> Ordering {
    match (a.to_jsonb(), b.to_jsonb()) {
        (Ok(left), Ok(right)) => left.cmp(&right),
        _ => a.to_json_string().cmp(&b.to_json_string()),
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
        Value::Jsonb(_) => 8,
        Value::TimestampTz(_) => 9,
        Value::Uuid(_) => 10,
        Value::Array(_) => 11,
        Value::Inet(_) => 12,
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

/// Text comparison collation.
///
/// `Binary` compares exact UTF-8 bytes, `NoCase` preserves SQLite-compatible
/// ASCII-only case folding, and `UnicodeNoCase` uses a deterministic std-only
/// Unicode simple case fold (`to_lowercase().to_uppercase()`). Locale-specific
/// collations are intentionally unsupported and fail closed at parse time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum TextCollation {
    #[default]
    Binary,
    NoCase,
    UnicodeNoCase,
}

impl TextCollation {
    pub fn parse(name: &str) -> Result<Self, SchemaError> {
        let normalized = name.trim().to_ascii_lowercase().replace('-', "_");
        match normalized.as_str() {
            "binary" | "bin" | "bytewise" => Ok(TextCollation::Binary),
            "nocase" | "no_case" | "ascii_nocase" => Ok(TextCollation::NoCase),
            "unicode_nocase" | "unicodenocase" | "unicode_case_insensitive" => {
                Ok(TextCollation::UnicodeNoCase)
            }
            _ => Err(SchemaError::ParseError(format!(
                "unsupported collation '{name}'; locale-specific collations are not supported (supported: BINARY, NOCASE, UNICODE_NOCASE)"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TextCollation::Binary => "BINARY",
            TextCollation::NoCase => "NOCASE",
            TextCollation::UnicodeNoCase => "UNICODE_NOCASE",
        }
    }

    pub fn to_tag(self) -> u8 {
        match self {
            TextCollation::Binary => 0,
            TextCollation::NoCase => 1,
            TextCollation::UnicodeNoCase => 2,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self, SchemaError> {
        match tag {
            0 => Ok(TextCollation::Binary),
            1 => Ok(TextCollation::NoCase),
            2 => Ok(TextCollation::UnicodeNoCase),
            _ => Err(SchemaError::CorruptCatalog(format!(
                "unknown collation tag: {tag}"
            ))),
        }
    }

    pub fn fold_text(self, text: &str) -> String {
        match self {
            TextCollation::Binary => text.to_string(),
            TextCollation::NoCase => text.to_ascii_lowercase(),
            TextCollation::UnicodeNoCase => text.to_lowercase().to_uppercase(),
        }
    }

    pub fn compare_text(self, a: &str, b: &str) -> Ordering {
        match self {
            TextCollation::Binary => a.cmp(b),
            TextCollation::NoCase => a
                .bytes()
                .map(|byte| byte.to_ascii_lowercase())
                .cmp(b.bytes().map(|byte| byte.to_ascii_lowercase())),
            TextCollation::UnicodeNoCase => {
                self.fold_text(a).cmp(&self.fold_text(b))
            }
        }
    }
}

/// Compares two values using a text collation when both are TEXT.
pub fn cmp_values_collated(a: &Value, b: &Value, collation: TextCollation) -> Ordering {
    match (a, b) {
        (Value::Text(x), Value::Text(y)) => collation.compare_text(x, y),
        _ => cmp_value(a, b),
    }
}

/// Returns the grouping/ordering key representation of a value under `collation`.
pub fn collation_key_value(value: Value, collation: TextCollation) -> Value {
    match (value, collation) {
        (Value::Text(text), TextCollation::Binary) => Value::Text(text),
        (Value::Text(text), collation) => Value::Text(collation.fold_text(&text)),
        (value, _) => value,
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
    /// Default text collation for this column.
    pub collation: TextCollation,
}

/// Catalog definition of a materialized SQL query and its column schema.
#[derive(Debug, Clone, PartialEq)]
pub struct MaterializedViewDef {
    pub name: String,
    pub query_sql: String,
    pub columns: Vec<(String, ColumnType)>,
    /// Row-level filters active when the view was created; reused on maintenance.
    pub filters: Vec<RowFilter>,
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
    /// When set, indexes the JSONB value at this dotted path inside `column_idx`
    /// instead of the whole column; documents without the path are not indexed.
    pub jsonb_path: Option<String>,
    /// When set, indexes a built-in scalar expression (`lower`/`upper`) applied to
    /// `column_idx` instead of the raw column value.
    pub expr_func: Option<String>,
    /// True for BRIN-like min/max skip indexes (no key entries; uses persisted stats).
    pub zone_map: bool,
    /// Optional explicit index collation overriding the leading column default.
    pub collation: Option<TextCollation>,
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

/// Per-table temporal capability. `None` preserves atemporal (zero-overhead) storage.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SystemTimeDef {
    /// Retain history for the most recent `N` history sequences, keeping one
    /// baseline version per primary key at the prune boundary. `None` keeps all.
    pub retention: Option<u64>,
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
    pub system_time: Option<SystemTimeDef>,
}

const SCHEMA_MAGIC: u32 = 0x4158_5453; // "AXTS"
pub(crate) const SCHEMA_VERSION: u8 = 13;
const SCHEMA_VERSION_V1: u8 = 1;
const SCHEMA_VERSION_V2: u8 = 2;
const SCHEMA_VERSION_V3: u8 = 3;
const SCHEMA_VERSION_V4: u8 = 4;
const SCHEMA_VERSION_V5: u8 = 5;
const SCHEMA_VERSION_V6: u8 = 6;
const SCHEMA_VERSION_V7: u8 = 7;
const SCHEMA_VERSION_V8: u8 = 8;
const SCHEMA_VERSION_V9: u8 = 9;
const SCHEMA_VERSION_V10: u8 = 10;
const SCHEMA_VERSION_V11: u8 = 11;
const SCHEMA_VERSION_V12: u8 = 12;
const SCHEMA_VERSION_V13: u8 = 13;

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
        self.indexes.iter().find(|idx| {
            idx.extra_column_indices.is_empty()
                && idx.column_idx == column_idx
                && !idx.zone_map
                && idx.jsonb_path.is_none()
                && idx.expr_func.is_none()
        })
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
            if version >= SCHEMA_VERSION_V12 {
                buf.push(col.collation.to_tag());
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
            if version >= SCHEMA_VERSION_V9 {
                match &idx.jsonb_path {
                    None => buf.push(0),
                    Some(path) => {
                        buf.push(1);
                        write_str(&mut buf, path);
                    }
                }
            }
            if version >= SCHEMA_VERSION_V10 {
                match &idx.expr_func {
                    None => buf.push(0),
                    Some(func) => {
                        buf.push(1);
                        write_str(&mut buf, func);
                    }
                }
            }
            if version >= SCHEMA_VERSION_V11 {
                buf.push(u8::from(idx.zone_map));
            }
            if version >= SCHEMA_VERSION_V12 {
                match idx.collation {
                    None => buf.push(0),
                    Some(collation) => {
                        buf.push(1);
                        buf.push(collation.to_tag());
                    }
                }
            }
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
        if version >= SCHEMA_VERSION_V13 {
            match &self.system_time {
                None => buf.push(0),
                Some(system_time) => {
                    buf.push(1);
                    match system_time.retention {
                        None => buf.push(0),
                        Some(retention) => {
                            buf.push(1);
                            buf.extend_from_slice(&retention.to_be_bytes());
                        }
                    }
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
            SCHEMA_VERSION_V7
            | SCHEMA_VERSION_V8
            | SCHEMA_VERSION_V9
            | SCHEMA_VERSION_V10
            | SCHEMA_VERSION_V11
            | SCHEMA_VERSION_V12
            | SCHEMA_VERSION_V13 => Self::decode_with_layout(bytes, CURRENT_LAYOUT),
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
            let collation = if version >= SCHEMA_VERSION_V12 {
                TextCollation::from_tag(r.read_u8()?)?
            } else {
                TextCollation::Binary
            };
            columns.push(ColumnDef {
                name: col_name,
                col_type,
                nullable,
                primary_key,
                unique,
                default,
                generated,
                collation,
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
            let jsonb_path = if version >= SCHEMA_VERSION_V9 {
                match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_str()?),
                    tag => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "invalid index jsonb path tag {tag}"
                        )))
                    }
                }
            } else {
                None
            };
            let expr_func = if version >= SCHEMA_VERSION_V10 {
                match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_str()?),
                    tag => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "invalid index expression tag {tag}"
                        )))
                    }
                }
            } else {
                None
            };
            let zone_map = if version >= SCHEMA_VERSION_V11 {
                r.read_u8()? != 0
            } else {
                false
            };
            let collation = if version >= SCHEMA_VERSION_V12 {
                match r.read_u8()? {
                    0 => None,
                    1 => Some(TextCollation::from_tag(r.read_u8()?)?),
                    tag => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "invalid index collation tag {tag}"
                        )))
                    }
                }
            } else {
                None
            };
            indexes.push(IndexDef {
                id: idx_id,
                name: idx_name,
                column_idx,
                extra_column_indices,
                unique,
                jsonb_path,
                expr_func,
                zone_map,
                collation,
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

        // Tables written before v13 recorded system-time history unconditionally,
        // so legacy catalogs keep the capability enabled on upgrade.
        let system_time = if version >= SCHEMA_VERSION_V13 {
            match r.read_u8()? {
                0 => None,
                1 => {
                    let retention = match r.read_u8()? {
                        0 => None,
                        1 => Some(u64::from_be_bytes(
                            r.take(8)?.try_into().map_err(|_| {
                                SchemaError::CorruptCatalog(
                                    "invalid system-time retention".to_string(),
                                )
                            })?,
                        )),
                        tag => {
                            return Err(SchemaError::CorruptCatalog(format!(
                                "invalid system-time retention tag {tag}"
                            )))
                        }
                    };
                    Some(SystemTimeDef { retention })
                }
                tag => {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "invalid system-time tag {tag}"
                    )))
                }
            }
        } else {
            Some(SystemTimeDef::default())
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
            system_time,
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
    /// Feature/statement unsupported by a routed backend (SQLSTATE 0A000).
    Unsupported(String),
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
            SchemaError::Unsupported(_) => "0A000",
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
            SchemaError::Unsupported(msg) => write!(f, "feature not supported: {msg}"),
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

                    collation: TextCollation::Binary,
},
                ColumnDef {
                    name: "name".to_string(),
                    col_type: ColumnType::Text,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: Some(Value::Text("x".to_string())),
                    generated: None,

                    collation: TextCollation::Binary,
},
            ],
            pk_idx: 0,
            indexes: vec![IndexDef {
                id: 1,
                name: "idx".to_string(),
                column_idx: 0,
                extra_column_indices: Vec::new(),
                unique: true,
                jsonb_path: None,
                expr_func: None,
                zone_map: false,

                collation: None,
}],
            next_index_id: 2,
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            valid_time: None,
            system_time: None,
        }
    }

    #[test]
    fn decodes_legacy_v5_layouts_and_v6() {
        let base = sample_schema();
        let mut legacy_base = base.clone();
        legacy_base.system_time = Some(SystemTimeDef::default());
        for layout in [
            LegacyV5Layout::Composite,
            LegacyV5Layout::Generated,
            LegacyV5Layout::OnUpdate,
        ] {
            let encoded = base.encode_legacy_v5(layout);
            let decoded = TableSchema::decode(&encoded).unwrap();
            assert_eq!(decoded, legacy_base);
        }

        let mut generated = base.clone();
        generated.columns[1].generated = Some("abs(id)".to_string());
        let decoded = TableSchema::decode(&generated.encode_legacy_v5(LegacyV5Layout::Generated))
            .unwrap();
        let mut expected_generated = generated.clone();
        expected_generated.system_time = Some(SystemTimeDef::default());
        assert_eq!(decoded, expected_generated);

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
        let mut legacy_fk = with_fk.clone();
        legacy_fk.system_time = Some(SystemTimeDef::default());
        assert_eq!(decoded_v7, legacy_fk);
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
        let mut legacy_composite = composite_v5.clone();
        legacy_composite.system_time = Some(SystemTimeDef::default());
        assert_eq!(decoded, legacy_composite);
    }

    #[test]
    fn collations_roundtrip_and_decode_from_v11_defaults_to_binary() {
        assert_eq!(TextCollation::parse("BINARY").unwrap(), TextCollation::Binary);
        assert_eq!(TextCollation::parse("bin").unwrap(), TextCollation::Binary);
        assert_eq!(TextCollation::parse("NOCASE").unwrap(), TextCollation::NoCase);
        assert_eq!(
            TextCollation::parse("unicode-nocase").unwrap(),
            TextCollation::UnicodeNoCase
        );
        assert!(TextCollation::parse("en_US").is_err());

        let mut schema = sample_schema();
        schema.columns[1].collation = TextCollation::NoCase;
        schema.indexes[0].collation = Some(TextCollation::UnicodeNoCase);
        let decoded = TableSchema::decode(&schema.encode()).unwrap();
        assert_eq!(decoded, schema);
        assert_eq!(decoded.columns[1].collation, TextCollation::NoCase);
        assert_eq!(
            decoded.indexes[0].collation,
            Some(TextCollation::UnicodeNoCase)
        );

        let legacy = TableSchema::decode(&schema.encode_version(11)).unwrap();
        assert_eq!(legacy.columns[1].collation, TextCollation::Binary);
        assert_eq!(legacy.indexes[0].collation, None);
        assert_eq!(legacy.columns[0], schema.columns[0]);
    }
}
