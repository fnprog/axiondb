//! Small deterministic JSON parser/serializer (std only).

use std::collections::BTreeMap;

use crate::error::ConnectorError;

#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    pub fn as_object(&self) -> Option<&BTreeMap<String, JsonValue>> {
        match self {
            JsonValue::Object(map) => Some(map),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            JsonValue::Str(s) => Some(s),
            _ => None,
        }
    }
}

pub const MAX_JSON_DEPTH: usize = 64;

pub fn parse_json(input: &str) -> Result<JsonValue, ConnectorError> {
    let mut parser = Parser {
        bytes: input.as_bytes(),
        pos: 0,
    };
    parser.skip_ws();
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(ConnectorError::Json(format!(
            "trailing data at byte {}",
            parser.pos
        )));
    }
    Ok(value)
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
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

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, ConnectorError> {
        if depth > MAX_JSON_DEPTH {
            return Err(ConnectorError::Json("JSON nesting too deep".to_string()));
        }
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_literal("null", JsonValue::Null),
            Some(b't') => self.parse_literal("true", JsonValue::Bool(true)),
            Some(b'f') => self.parse_literal("false", JsonValue::Bool(false)),
            Some(b'"') => Ok(JsonValue::Str(self.parse_string()?)),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(other) => Err(ConnectorError::Json(format!(
                "unexpected byte '{}' at {}",
                other as char, self.pos
            ))),
            None => Err(ConnectorError::Json("unexpected end of input".to_string())),
        }
    }

    fn parse_literal(&mut self, lit: &str, value: JsonValue) -> Result<JsonValue, ConnectorError> {
        if self.bytes[self.pos..].starts_with(lit.as_bytes()) {
            self.pos += lit.len();
            Ok(value)
        } else {
            Err(ConnectorError::Json(format!(
                "invalid literal at byte {}",
                self.pos
            )))
        }
    }

    fn parse_string(&mut self) -> Result<String, ConnectorError> {
        if self.next() != Some(b'"') {
            return Err(ConnectorError::Json("expected string".to_string()));
        }
        let mut out = String::new();
        while let Some(b) = self.next() {
            match b {
                b'"' => return Ok(out),
                b'\\' => match self.next() {
                    Some(b'"') => out.push('"'),
                    Some(b'\\') => out.push('\\'),
                    Some(b'/') => out.push('/'),
                    Some(b'b') => out.push('\u{0008}'),
                    Some(b'f') => out.push('\u{000c}'),
                    Some(b'n') => out.push('\n'),
                    Some(b'r') => out.push('\r'),
                    Some(b't') => out.push('\t'),
                    Some(b'u') => {
                        let cp = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&cp) {
                            if self.next() != Some(b'\\') || self.next() != Some(b'u') {
                                return Err(ConnectorError::Json(
                                    "invalid unicode surrogate pair".to_string(),
                                ));
                            }
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(ConnectorError::Json(
                                    "invalid unicode surrogate pair".to_string(),
                                ));
                            }
                            let scalar =
                                0x10000 + (((cp as u32) - 0xD800) << 10) + ((low as u32) - 0xDC00);
                            let ch = char::from_u32(scalar).ok_or_else(|| {
                                ConnectorError::Json("invalid unicode scalar".to_string())
                            })?;
                            out.push(ch);
                        } else {
                            let ch = char::from_u32(cp as u32).ok_or_else(|| {
                                ConnectorError::Json("invalid unicode escape".to_string())
                            })?;
                            out.push(ch);
                        }
                    }
                    other => return Err(ConnectorError::Json(format!("invalid escape {other:?}"))),
                },
                b if b < 0x20 => {
                    return Err(ConnectorError::Json(
                        "control character in string".to_string(),
                    ))
                }
                b => {
                    // Preserve UTF-8 sequences by decoding from the original bytes.
                    let start = self.pos - 1;
                    let width = utf8_width(b);
                    let end = start + width;
                    if end > self.bytes.len() {
                        return Err(ConnectorError::Json("truncated UTF-8 sequence".to_string()));
                    }
                    let s = std::str::from_utf8(&self.bytes[start..end])
                        .map_err(|_| ConnectorError::Json("invalid UTF-8 in string".to_string()))?;
                    out.push_str(s);
                    self.pos = end;
                }
            }
        }
        Err(ConnectorError::Json("unterminated string".to_string()))
    }

    fn parse_hex4(&mut self) -> Result<u16, ConnectorError> {
        let mut value: u16 = 0;
        for _ in 0..4 {
            let b = self
                .next()
                .ok_or_else(|| ConnectorError::Json("truncated unicode escape".to_string()))?;
            let digit = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => {
                    return Err(ConnectorError::Json(
                        "invalid unicode escape digit".to_string(),
                    ))
                }
            };
            value = (value << 4) | digit as u16;
        }
        Ok(value)
    }

    fn parse_number(&mut self) -> Result<JsonValue, ConnectorError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            return Err(ConnectorError::Json(format!(
                "invalid number at byte {start}"
            )));
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            let frac_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(ConnectorError::Json("invalid number fraction".to_string()));
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(ConnectorError::Json("invalid number exponent".to_string()));
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| ConnectorError::Json("invalid number bytes".to_string()))?;
        if !is_float {
            if let Ok(v) = text.parse::<i64>() {
                return Ok(JsonValue::Int(v));
            }
        }
        let value = text
            .parse::<f64>()
            .map_err(|_| ConnectorError::Json(format!("invalid number {text}")))?;
        if !value.is_finite() {
            return Err(ConnectorError::Json(format!(
                "non-finite JSON number {text}"
            )));
        }
        Ok(JsonValue::Float(value))
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, ConnectorError> {
        self.pos += 1; // '['
        let mut values = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(values));
        }
        loop {
            values.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.next() {
                Some(b',') => continue,
                Some(b']') => return Ok(JsonValue::Array(values)),
                _ => return Err(ConnectorError::Json("expected ',' or ']'".to_string())),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, ConnectorError> {
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.next() != Some(b':') {
                return Err(ConnectorError::Json("expected ':'".to_string()));
            }
            let value = self.parse_value(depth)?;
            if map.insert(key, value).is_some() {
                return Err(ConnectorError::Json(
                    "duplicate JSON object key".to_string(),
                ));
            }
            self.skip_ws();
            match self.next() {
                Some(b',') => continue,
                Some(b'}') => return Ok(JsonValue::Object(map)),
                _ => return Err(ConnectorError::Json("expected ',' or '}'".to_string())),
            }
        }
    }
}

fn utf8_width(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

pub fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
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
    out
}

pub fn json_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::Bool(v) => v.to_string(),
        JsonValue::Int(v) => v.to_string(),
        JsonValue::Float(v) => {
            if *v == 0.0 {
                "0.0".to_string()
            } else {
                format!("{v:?}")
            }
        }
        JsonValue::Str(s) => escape_json_string(s),
        JsonValue::Array(values) => {
            let mut out = String::from("[");
            for (i, v) in values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&json_to_string(v));
            }
            out.push(']');
            out
        }
        JsonValue::Object(map) => {
            let mut out = String::from("{");
            for (i, (k, v)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&escape_json_string(k));
                out.push(':');
                out.push_str(&json_to_string(v));
            }
            out.push('}');
            out
        }
    }
}
