//! Deterministic JSON state parser backed by the shared `axion-json` codec.

use std::collections::BTreeMap;

use axion_json::JsonValue as CoreJson;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JsonValue {
    Null,
    Bool(bool),
    Number(u64),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    pub(crate) fn as_object(&self) -> Result<&BTreeMap<String, JsonValue>, String> {
        match self {
            JsonValue::Object(map) => Ok(map),
            _ => Err("expected JSON object".to_string()),
        }
    }

    pub(crate) fn as_u64(&self) -> Result<u64, String> {
        match self {
            JsonValue::Number(n) => Ok(*n),
            _ => Err("expected JSON number".to_string()),
        }
    }
}

pub(crate) fn parse_json(text: &str) -> Result<JsonValue, String> {
    convert(axion_json::parse_unique(text).map_err(|e| e.to_string())?)
}

fn convert(value: CoreJson) -> Result<JsonValue, String> {
    match value {
        CoreJson::Null => Ok(JsonValue::Null),
        CoreJson::Bool(b) => Ok(JsonValue::Bool(b)),
        CoreJson::String(s) => Ok(JsonValue::String(s)),
        CoreJson::Array(items) => items
            .into_iter()
            .map(convert)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        CoreJson::Object(map) => map
            .into_iter()
            .map(|(k, v)| Ok((k, convert(v)?)))
            .collect::<Result<BTreeMap<_, _>, String>>()
            .map(JsonValue::Object),
        CoreJson::Int(i) if i >= 0 => Ok(JsonValue::Number(i as u64)),
        CoreJson::Uint(u) => Ok(JsonValue::Number(u)),
        CoreJson::Int(_) => Err("negative JSON numbers are unsupported".to_string()),
        CoreJson::Float(_) => Err("non-integer JSON numbers are unsupported".to_string()),
    }
}
