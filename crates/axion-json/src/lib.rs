//! Deterministic std-only JSON parser/serializer and canonical binary JSONB codec.
//!
//! JSONB is a canonical, self-delimiting binary encoding: object keys are emitted in
//! sorted order, `-0.0` normalizes to `0.0`, and type tags order values across types
//! (`null < false < true < int < float < string < array < object`). Byte equality
//! therefore implies semantic equality (with `Int` and `Float` kept distinct).

use std::collections::BTreeMap;
use std::fmt;

pub const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    /// Unsigned integer that does not fit in `i64` (for example a full-range
    /// `u64` counter in operational state files).
    Uint(u64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonError {
    pub message: String,
}

impl JsonError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsonError {}

impl From<&str> for JsonValue {
    fn from(s: &str) -> Self {
        JsonValue::String(s.to_string())
    }
}

impl From<String> for JsonValue {
    fn from(s: String) -> Self {
        JsonValue::String(s)
    }
}

impl From<i64> for JsonValue {
    fn from(i: i64) -> Self {
        JsonValue::Int(i)
    }
}

impl From<f64> for JsonValue {
    fn from(f: f64) -> Self {
        JsonValue::Float(f)
    }
}

impl From<bool> for JsonValue {
    fn from(b: bool) -> Self {
        JsonValue::Bool(b)
    }
}

impl JsonValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            JsonValue::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            JsonValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            JsonValue::Int(i) => Some(*i),
            JsonValue::Uint(u) => i64::try_from(*u).ok(),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            JsonValue::Int(i) => u64::try_from(*i).ok(),
            JsonValue::Uint(u) => Some(*u),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            JsonValue::Float(f) => Some(*f),
            JsonValue::Int(i) => Some(*i as f64),
            JsonValue::Uint(u) => Some(*u as f64),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[JsonValue]> {
        match self {
            JsonValue::Array(a) => Some(a),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&BTreeMap<String, JsonValue>> {
        match self {
            JsonValue::Object(m) => Some(m),
            _ => None,
        }
    }

    /// Looks up a direct object field.
    pub fn get(&self, key: &str) -> Option<&JsonValue> {
        self.as_object()?.get(key)
    }

    /// Resolves a dotted path such as `user.name` or `items.0.id`.
    pub fn get_path(&self, path: &str) -> Option<&JsonValue> {
        if path.is_empty() {
            return None;
        }
        let mut current = self;
        for part in path.split('.') {
            current = match current {
                JsonValue::Object(map) => map.get(part)?,
                JsonValue::Array(items) => items.get(part.parse::<usize>().ok()?)?,
                _ => return None,
            };
        }
        Some(current)
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    pub fn write_json(&self, out: &mut String) {
        match self {
            JsonValue::Null => out.push_str("null"),
            JsonValue::Bool(true) => out.push_str("true"),
            JsonValue::Bool(false) => out.push_str("false"),
            JsonValue::Int(i) => out.push_str(&i.to_string()),
            JsonValue::Uint(u) => out.push_str(&u.to_string()),
            JsonValue::Float(f) => {
                if f.is_finite() {
                    let mut s = f.to_string();
                    if !s.contains(['.', 'e', 'E']) {
                        s.push_str(".0");
                    }
                    out.push_str(&s);
                } else {
                    out.push_str("null");
                }
            }
            JsonValue::String(s) => write_json_string(out, s),
            JsonValue::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
            JsonValue::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_json_string(out, k);
                    out.push(':');
                    v.write_json(out);
                }
                out.push('}');
            }
        }
    }

    /// Encodes this value into canonical JSONB bytes.
    pub fn to_jsonb(&self) -> Result<Vec<u8>, JsonError> {
        let mut out = Vec::new();
        encode_into(self, &mut out, 0)?;
        Ok(out)
    }
}

fn write_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Parses a complete JSON document, rejecting trailing data and nesting past [`MAX_DEPTH`].
pub fn parse(input: &str) -> Result<JsonValue, JsonError> {
    parse_inner(input, false)
}

/// Like [`parse`] but also rejects duplicate keys in any object.
pub fn parse_unique(input: &str) -> Result<JsonValue, JsonError> {
    parse_inner(input, true)
}

fn parse_inner(input: &str, reject_duplicates: bool) -> Result<JsonValue, JsonError> {
    let mut parser = Parser {
        bytes: input.as_bytes(),
        pos: 0,
        reject_duplicates,
    };
    parser.skip_ws();
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(JsonError::new(format!("trailing data at byte {}", parser.pos)));
    }
    Ok(value)
}

/// Parses a complete UTF-8 JSON document from bytes.
pub fn parse_bytes(input: &[u8]) -> Result<JsonValue, JsonError> {
    let text = std::str::from_utf8(input)
        .map_err(|e| JsonError::new(format!("invalid UTF-8: {e}")))?;
    parse(text)
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
    reject_duplicates: bool,
}

impl<'a> Parser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        if depth > MAX_DEPTH {
            return Err(JsonError::new("JSON nesting too deep"));
        }
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_literal("null", JsonValue::Null),
            Some(b't') => self.parse_literal("true", JsonValue::Bool(true)),
            Some(b'f') => self.parse_literal("false", JsonValue::Bool(false)),
            Some(b'"') => Ok(JsonValue::String(self.parse_string()?)),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(other) => Err(JsonError::new(format!(
                "unexpected byte '{}' at {}",
                other as char, self.pos
            ))),
            None => Err(JsonError::new("unexpected end of input")),
        }
    }

    fn parse_literal(&mut self, lit: &str, value: JsonValue) -> Result<JsonValue, JsonError> {
        if self.bytes[self.pos..].starts_with(lit.as_bytes()) {
            self.pos += lit.len();
            Ok(value)
        } else {
            Err(JsonError::new(format!("invalid literal at byte {}", self.pos)))
        }
    }

    fn parse_string(&mut self) -> Result<String, JsonError> {
        if self.next() != Some(b'"') {
            return Err(JsonError::new("expected string"));
        }
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    let escaped = self
                        .next()
                        .ok_or_else(|| JsonError::new("unexpected end of input"))?;
                    match escaped {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let cp = self.parse_hex4()?;
                            let ch = if (0xD800..=0xDBFF).contains(&cp) {
                                if self.next() != Some(b'\\') || self.next() != Some(b'u') {
                                    return Err(JsonError::new(
                                        "invalid unicode surrogate pair",
                                    ));
                                }
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(JsonError::new(
                                        "invalid unicode surrogate pair",
                                    ));
                                }
                                0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00)
                            } else if (0xDC00..=0xDFFF).contains(&cp) {
                                return Err(JsonError::new("invalid unicode surrogate pair"));
                            } else {
                                cp
                            };
                            let ch = char::from_u32(ch)
                                .ok_or_else(|| JsonError::new("invalid unicode escape"))?;
                            out.push(ch);
                        }
                        other => {
                            return Err(JsonError::new(format!(
                                "invalid escape '\\{}'",
                                other as char
                            )))
                        }
                    }
                }
                b if b < 0x20 => {
                    return Err(JsonError::new("unescaped control character in string"))
                }
                _ => {
                    let start = self.pos;
                    while self.pos < self.bytes.len()
                        && !matches!(self.bytes[self.pos], b'"' | b'\\' | 0..=0x1F)
                    {
                        self.pos += 1;
                    }
                    out.push_str(
                        std::str::from_utf8(&self.bytes[start..self.pos])
                            .map_err(|e| JsonError::new(format!("invalid UTF-8: {e}")))?,
                    );
                }
            }
        }
        Err(JsonError::new("unterminated string"))
    }

    fn parse_hex4(&mut self) -> Result<u32, JsonError> {
        let mut value = 0u32;
        for _ in 0..4 {
            let b = self
                .next()
                .ok_or_else(|| JsonError::new("unexpected end of input"))?;
            let digit = (b as char)
                .to_digit(16)
                .ok_or_else(|| JsonError::new("invalid unicode escape"))?;
            value = (value << 4) | digit;
        }
        Ok(value)
    }

    fn parse_number(&mut self) -> Result<JsonValue, JsonError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(JsonError::new("leading zero in number"));
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(JsonError::new(format!("invalid number at byte {}", self.pos))),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(JsonError::new("expected digit after decimal point"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(JsonError::new("expected digit in exponent"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|e| JsonError::new(format!("invalid UTF-8: {e}")))?;
        if !is_float {
            if let Ok(i) = text.parse::<i64>() {
                return Ok(JsonValue::Int(i));
            }
            if let Ok(u) = text.parse::<u64>() {
                return Ok(JsonValue::Uint(u));
            }
        }
        let f = text
            .parse::<f64>()
            .map_err(|_| JsonError::new(format!("invalid number: {text}")))?;
        if !f.is_finite() {
            return Err(JsonError::new(format!("number out of range: {text}")));
        }
        Ok(JsonValue::Float(f))
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.next() {
                Some(b',') => continue,
                Some(b']') => return Ok(JsonValue::Array(items)),
                _ => return Err(JsonError::new("expected ',' or ']' in array")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(JsonError::new("expected string key in object"));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.next() != Some(b':') {
                return Err(JsonError::new("expected ':' in object"));
            }
            let value = self.parse_value(depth)?;
            if self.reject_duplicates && map.contains_key(&key) {
                return Err(JsonError::new("duplicate JSON object key"));
            }
            map.insert(key, value);
            self.skip_ws();
            match self.next() {
                Some(b',') => continue,
                Some(b'}') => return Ok(JsonValue::Object(map)),
                _ => return Err(JsonError::new("expected ',' or '}' in object")),
            }
        }
    }
}

const TAG_NULL: u8 = 0x00;
const TAG_FALSE: u8 = 0x01;
const TAG_TRUE: u8 = 0x02;
const TAG_INT: u8 = 0x03;
const TAG_FLOAT: u8 = 0x04;
const TAG_STRING: u8 = 0x05;
const TAG_ARRAY: u8 = 0x06;
const TAG_OBJECT: u8 = 0x07;
const TAG_UINT: u8 = 0x08;

fn push_len(out: &mut Vec<u8>, len: usize) -> Result<(), JsonError> {
    let len = u32::try_from(len).map_err(|_| JsonError::new("JSONB value too large"))?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

fn read_len(bytes: &[u8], pos: &mut usize) -> Result<usize, JsonError> {
    if *pos + 4 > bytes.len() {
        return Err(JsonError::new("truncated JSONB length"));
    }
    let len = u32::from_be_bytes(bytes[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    Ok(len)
}

fn encode_into(value: &JsonValue, out: &mut Vec<u8>, depth: usize) -> Result<(), JsonError> {
    if depth > MAX_DEPTH {
        return Err(JsonError::new("JSON nesting too deep"));
    }
    match value {
        JsonValue::Null => out.push(TAG_NULL),
        JsonValue::Bool(false) => out.push(TAG_FALSE),
        JsonValue::Bool(true) => out.push(TAG_TRUE),
        JsonValue::Int(i) => {
            out.push(TAG_INT);
            out.extend_from_slice(&((*i as u64) ^ (1u64 << 63)).to_be_bytes());
        }
        JsonValue::Uint(u) => {
            out.push(TAG_UINT);
            out.extend_from_slice(&u.to_be_bytes());
        }
        JsonValue::Float(f) => {
            if !f.is_finite() {
                return Err(JsonError::new("non-finite float cannot be encoded as JSONB"));
            }
            let f = if *f == 0.0 { 0.0 } else { *f };
            let bits = f.to_bits();
            let sortable = if bits & (1u64 << 63) != 0 {
                !bits
            } else {
                bits ^ (1u64 << 63)
            };
            out.push(TAG_FLOAT);
            out.extend_from_slice(&sortable.to_be_bytes());
        }
        JsonValue::String(s) => {
            out.push(TAG_STRING);
            push_len(out, s.len())?;
            out.extend_from_slice(s.as_bytes());
        }
        JsonValue::Array(items) => {
            out.push(TAG_ARRAY);
            push_len(out, items.len())?;
            for item in items {
                encode_into(item, out, depth + 1)?;
            }
        }
        JsonValue::Object(map) => {
            out.push(TAG_OBJECT);
            push_len(out, map.len())?;
            for (key, item) in map {
                push_len(out, key.len())?;
                out.extend_from_slice(key.as_bytes());
                encode_into(item, out, depth + 1)?;
            }
        }
    }
    Ok(())
}

/// Encodes a value into canonical JSONB bytes.
pub fn encode_jsonb(value: &JsonValue) -> Result<Vec<u8>, JsonError> {
    value.to_jsonb()
}

/// Decodes canonical JSONB bytes, rejecting trailing data, unsorted object keys,
/// non-finite floats, and nesting past [`MAX_DEPTH`].
pub fn decode_jsonb(bytes: &[u8]) -> Result<JsonValue, JsonError> {
    let mut pos = 0;
    let value = decode_at(bytes, &mut pos, 0)?;
    if pos != bytes.len() {
        return Err(JsonError::new("trailing bytes after JSONB value"));
    }
    Ok(value)
}

fn decode_at(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<JsonValue, JsonError> {
    if depth > MAX_DEPTH {
        return Err(JsonError::new("JSON nesting too deep"));
    }
    let tag = *bytes
        .get(*pos)
        .ok_or_else(|| JsonError::new("truncated JSONB value"))?;
    *pos += 1;
    match tag {
        TAG_NULL => Ok(JsonValue::Null),
        TAG_FALSE => Ok(JsonValue::Bool(false)),
        TAG_TRUE => Ok(JsonValue::Bool(true)),
        TAG_INT => {
            let raw = read_u64(bytes, pos)?;
            Ok(JsonValue::Int((raw ^ (1u64 << 63)) as i64))
        }
        TAG_UINT => Ok(JsonValue::Uint(read_u64(bytes, pos)?)),
        TAG_FLOAT => {
            let sortable = read_u64(bytes, pos)?;
            let bits = if sortable & (1u64 << 63) != 0 {
                sortable ^ (1u64 << 63)
            } else {
                !sortable
            };
            let f = f64::from_bits(bits);
            if !f.is_finite() {
                return Err(JsonError::new("non-finite float in JSONB"));
            }
            Ok(JsonValue::Float(f))
        }
        TAG_STRING => Ok(JsonValue::String(read_string(bytes, pos)?)),
        TAG_ARRAY => {
            let count = read_len(bytes, pos)?;
            if count > bytes.len() - *pos {
                return Err(JsonError::new("JSONB array count exceeds input"));
            }
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode_at(bytes, pos, depth + 1)?);
            }
            Ok(JsonValue::Array(items))
        }
        TAG_OBJECT => {
            let count = read_len(bytes, pos)?;
            if count > bytes.len() - *pos {
                return Err(JsonError::new("JSONB object count exceeds input"));
            }
            let mut map = BTreeMap::new();
            let mut prev_key: Option<String> = None;
            for _ in 0..count {
                let key = read_string(bytes, pos)?;
                if let Some(prev) = &prev_key {
                    if key.as_str() <= prev.as_str() {
                        return Err(JsonError::new("JSONB object keys are not sorted"));
                    }
                }
                let value = decode_at(bytes, pos, depth + 1)?;
                prev_key = Some(key.clone());
                map.insert(key, value);
            }
            Ok(JsonValue::Object(map))
        }
        other => Err(JsonError::new(format!("invalid JSONB tag: {other:#x}"))),
    }
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64, JsonError> {
    if *pos + 8 > bytes.len() {
        return Err(JsonError::new("truncated JSONB number"));
    }
    let value = u64::from_be_bytes(bytes[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(value)
}

fn read_string(bytes: &[u8], pos: &mut usize) -> Result<String, JsonError> {
    let len = read_len(bytes, pos)?;
    if len > bytes.len() - *pos {
        return Err(JsonError::new("truncated JSONB string"));
    }
    let s = std::str::from_utf8(&bytes[*pos..*pos + len])
        .map_err(|e| JsonError::new(format!("invalid UTF-8 in JSONB: {e}")))?
        .to_string();
    *pos += len;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_round_trip() {
        let text = r#"{"a":[1,-2,3.5,true,false,null],"b":"x\n\"y\" \u00e9 \ud83d\ude00","c":{}}"#;
        let v = parse(text).unwrap();
        assert_eq!(v.get("a").unwrap().as_array().unwrap()[0], JsonValue::Int(1));
        assert_eq!(
            v.get("b").unwrap().as_str().unwrap(),
            "x\n\"y\" é 😀"
        );
        let reparsed = parse(&v.to_json_string()).unwrap();
        assert_eq!(v, reparsed);
    }

    #[test]
    fn rejects_malformed_json() {
        for bad in [
            "",
            "01",
            "1.",
            "1e",
            "[1,]",
            r#"{"a":1,}"#,
            "\"unterminated",
            "\"bad\\q\"",
            "{\"a\":1} trailing",
            "\"line\nbreak\"",
        ] {
            assert!(parse(bad).is_err(), "expected error for {bad:?}");
        }
        let deep = format!("{}0{}", "[".repeat(MAX_DEPTH + 1), "]".repeat(MAX_DEPTH + 1));
        assert!(parse(&deep).is_err());
    }

    #[test]
    fn parses_full_u64_range_distinct_from_i64() {
        let v = parse(r#"{"max":18446744073709551615,"neg":-1}"#).unwrap();
        assert_eq!(v.get("max").unwrap(), &JsonValue::Uint(u64::MAX));
        assert_eq!(v.get("neg").unwrap(), &JsonValue::Int(-1));
        assert_eq!(v.get("max").unwrap().to_json_string(), u64::MAX.to_string());
        let bytes = v.to_jsonb().unwrap();
        assert_eq!(decode_jsonb(&bytes).unwrap(), v);
    }

    #[test]
    fn parse_unique_rejects_duplicate_keys() {
        assert!(parse(r#"{"a":1,"a":2}"#).is_ok());
        assert!(parse_unique(r#"{"a":1,"a":2}"#).is_err());
        assert!(parse_unique(r#"{"a":{"b":1,"b":2}}"#).is_err());
        assert!(parse_unique(r#"{"a":1,"b":[1,2]}"#).is_ok());
    }

    #[test]
    fn jsonb_is_canonical() {
        let a = parse(r#"{"b":2,"a":-0.0,"c":[1,{"z":true,"y":null}]}"#).unwrap();
        let b = parse(r#"{ "c" : [ 1 , { "y" : null , "z" : true } ] , "a" : -0.0 , "b" : 2 }"#).unwrap();
        assert_eq!(a.to_jsonb().unwrap(), b.to_jsonb().unwrap());
        assert_eq!(decode_jsonb(&a.to_jsonb().unwrap()).unwrap(), b);
    }

    #[test]
    fn jsonb_keeps_types_distinct() {
        assert_ne!(
            JsonValue::Int(1).to_jsonb().unwrap(),
            JsonValue::Float(1.0).to_jsonb().unwrap()
        );
        assert_ne!(
            JsonValue::Null.to_jsonb().unwrap(),
            JsonValue::Bool(false).to_jsonb().unwrap()
        );
    }

    #[test]
    fn jsonb_preserves_order() {
        let ints = [i64::MIN, -5, 0, 7, i64::MAX];
        let encoded: Vec<Vec<u8>> = ints.iter().map(|i| JsonValue::Int(*i).to_jsonb().unwrap()).collect();
        assert!(encoded.windows(2).all(|w| w[0] < w[1]));

        let floats = [-2.5, -0.0, 0.5, 100.25];
        let encoded: Vec<Vec<u8>> = floats
            .iter()
            .map(|f| JsonValue::Float(*f).to_jsonb().unwrap())
            .collect();
        assert!(encoded.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn jsonb_rejects_non_canonical_or_corrupt() {
        // Object with keys in descending order: tag=0x07, count=2, then "b",1,"a",2.
        let mut unsorted = vec![TAG_OBJECT, 0, 0, 0, 2, 0, 0, 0, 1, b'b', TAG_INT];
        unsorted.extend_from_slice(&((1u64) ^ (1u64 << 63)).to_be_bytes());
        unsorted.extend_from_slice(&[0, 0, 0, 1, b'a', TAG_INT]);
        unsorted.extend_from_slice(&((2u64) ^ (1u64 << 63)).to_be_bytes());
        assert!(decode_jsonb(&unsorted).is_err());
        let mut bytes = parse(r#"{"a":1,"b":2}"#).unwrap().to_jsonb().unwrap();
        bytes.pop();
        assert!(decode_jsonb(&bytes).is_err());
        assert!(JsonValue::Float(f64::NAN).to_jsonb().is_err());
    }

    #[test]
    fn get_path_supports_nested_fields_and_arrays() {
        let v = parse(r#"{"user":{"name":"ana","tags":["x","y"]}}"#).unwrap();
        assert_eq!(v.get_path("user.name").unwrap().as_str(), Some("ana"));
        assert_eq!(v.get_path("user.tags.1").unwrap().as_str(), Some("y"));
        assert!(v.get_path("user.missing").is_none());
        assert!(v.get_path("user.tags.9").is_none());
    }
}
