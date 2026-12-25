//! Tiny std-only JSON parser/serializer for the search HTTP endpoints.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Arr(Vec<Json>),
    Obj(BTreeMap<String, Json>),
}

impl Json {
    pub fn parse(input: &str) -> Result<Json, String> {
        convert(axion_json::parse(input).map_err(|e| e.to_string())?)
    }

    #[allow(dead_code)]
    pub fn object(&self) -> Result<&BTreeMap<String, Json>, String> {
        match self {
            Json::Obj(map) => Ok(map),
            _ => Err("expected JSON object".to_string()),
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Json::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Json::Int(v) => Some(*v),
            Json::Float(v)
                if v.fract() == 0.0 && *v >= i64::MIN as f64 && *v <= i64::MAX as f64 =>
            {
                Some(*v as i64)
            }
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Json::Int(v) => Some(*v as f64),
            Json::Float(v) => Some(*v),
            _ => None,
        }
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        self.write_to(&mut out);
        out
    }

    fn write_to(&self, out: &mut String) {
        match self {
            Json::Null => out.push_str("null"),
            Json::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
            Json::Int(v) => out.push_str(&v.to_string()),
            Json::Float(v) => {
                if v.is_finite() {
                    out.push_str(&v.to_string());
                } else {
                    out.push_str("null");
                }
            }
            Json::Str(s) => write_json_string(out, s),
            Json::Arr(values) => {
                out.push('[');
                for (i, value) in values.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    value.write_to(out);
                }
                out.push(']');
            }
            Json::Obj(map) => {
                out.push('{');
                for (i, (key, value)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_json_string(out, key);
                    out.push(':');
                    value.write_to(out);
                }
                out.push('}');
            }
        }
    }
}

fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < '\u{20}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}


fn convert(value: axion_json::JsonValue) -> Result<Json, String> {
    match value {
        axion_json::JsonValue::Null => Ok(Json::Null),
        axion_json::JsonValue::Bool(b) => Ok(Json::Bool(b)),
        axion_json::JsonValue::Int(i) => Ok(Json::Int(i)),
        axion_json::JsonValue::Uint(u) => Ok(match i64::try_from(u) {
            Ok(i) => Json::Int(i),
            Err(_) => Json::Float(u as f64),
        }),
        axion_json::JsonValue::Float(f) => Ok(Json::Float(f)),
        axion_json::JsonValue::String(s) => Ok(Json::Str(s)),
        axion_json::JsonValue::Array(items) => items
            .into_iter()
            .map(convert)
            .collect::<Result<Vec<_>, _>>()
            .map(Json::Arr),
        axion_json::JsonValue::Object(map) => map
            .into_iter()
            .map(|(k, v)| Ok((k, convert(v)?)))
            .collect::<Result<BTreeMap<_, _>, String>>()
            .map(Json::Obj),
    }
}
