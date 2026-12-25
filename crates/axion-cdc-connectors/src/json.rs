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
    convert(axion_json::parse_unique(input).map_err(|e| ConnectorError::Json(e.to_string()))?)
}

fn convert(value: axion_json::JsonValue) -> Result<JsonValue, ConnectorError> {
    match value {
        axion_json::JsonValue::Null => Ok(JsonValue::Null),
        axion_json::JsonValue::Bool(b) => Ok(JsonValue::Bool(b)),
        axion_json::JsonValue::Int(i) => Ok(JsonValue::Int(i)),
        axion_json::JsonValue::Uint(u) => Ok(match i64::try_from(u) {
            Ok(i) => JsonValue::Int(i),
            Err(_) => JsonValue::Float(u as f64),
        }),
        axion_json::JsonValue::Float(f) => Ok(JsonValue::Float(f)),
        axion_json::JsonValue::String(s) => Ok(JsonValue::Str(s)),
        axion_json::JsonValue::Array(items) => items
            .into_iter()
            .map(convert)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        axion_json::JsonValue::Object(map) => map
            .into_iter()
            .map(|(k, v)| Ok((k, convert(v)?)))
            .collect::<Result<BTreeMap<_, _>, _>>()
            .map(JsonValue::Object),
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
