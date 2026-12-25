//! Minimal deterministic JSON parser/serializer helpers (std-only, no dependencies).

use std::fmt::Write as _;

#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

impl JsonValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            JsonValue::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            JsonValue::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[JsonValue]> {
        match self {
            JsonValue::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&[(String, JsonValue)]> {
        match self {
            JsonValue::Object(fields) => Some(fields),
            _ => None,
        }
    }
}

/// Parses one JSON value with strict syntax checks and a nesting-depth bound.
pub fn parse_json(input: &str) -> Result<JsonValue, String> {
    convert(axion_json::parse_unique(input).map_err(|e| e.to_string())?)
}

fn convert(value: axion_json::JsonValue) -> Result<JsonValue, String> {
    match value {
        axion_json::JsonValue::Null => Ok(JsonValue::Null),
        axion_json::JsonValue::Bool(b) => Ok(JsonValue::Bool(b)),
        axion_json::JsonValue::Int(i) => Ok(JsonValue::Int(i)),
        axion_json::JsonValue::Uint(u) => Ok(match i64::try_from(u) {
            Ok(i) => JsonValue::Int(i),
            Err(_) => JsonValue::Float(u as f64),
        }),
        axion_json::JsonValue::Float(f) => Ok(JsonValue::Float(f)),
        axion_json::JsonValue::String(s) => Ok(JsonValue::String(s)),
        axion_json::JsonValue::Array(items) => items
            .into_iter()
            .map(convert)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        axion_json::JsonValue::Object(map) => map
            .into_iter()
            .map(|(k, v)| Ok((k, convert(v)?)))
            .collect::<Result<Vec<_>, String>>()
            .map(JsonValue::Object),
    }
}

pub fn json_escape_into(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn json_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    json_escape_into(&mut out, value);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_escapes_unicode_and_rejects_malformed_input() {
        let parsed =
            parse_json(r#"{"s":"a\"b\\c\n\u0041\u00e9\ud83d\ude00","n":[-1,2.5,true,null]}"#)
                .unwrap();
        let fields = parsed.as_object().unwrap();
        let field = |name: &str| {
            &fields
                .iter()
                .find(|(key, _)| key == name)
                .expect("field present")
                .1
        };
        assert_eq!(field("s").as_str(), Some("a\"b\\c\nA\u{e9}\u{1f600}"));
        assert_eq!(field("n").as_array().unwrap().len(), 4);

        for bad in [
            "",
            "{",
            "{\"a\":1,\"a\":2}",
            "{\"a\":01}",
            "{\"a\":1} tail",
            "\"\\ud800\"",
            "\"raw\nnewline\"",
            "[1,]",
        ] {
            assert!(parse_json(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[test]
    fn escaping_round_trips_through_parser() {
        let original = "quote\" slash\\ newline\n tab\t ctrl\u{0001} unicode é";
        let encoded = json_string(original);
        assert_eq!(parse_json(&encoded).unwrap().as_str(), Some(original));
    }
}
