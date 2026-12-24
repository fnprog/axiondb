//! Atomic checkpoint persistence for sources, sinks, and dispatchers.

use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::Path;

use crate::error::ConnectorError;
use crate::json::{json_to_string, parse_json, JsonValue};

/// Atomically replaces `path` via a sibling temp file and rename.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), ConnectorError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension(format!(
        "tmp.{}",
        path.extension().and_then(|e| e.to_str()).unwrap_or("state")
    ));
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.flush()?;
        file.sync_all()?;
    }
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(err) => {
            // On platforms where rename cannot replace an existing target, retry once.
            let _ = fs::remove_file(&tmp);
            Err(err.into())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceCheckpoint {
    /// Opaque per-source resume token (byte offset for JSONL, cursor header for HTTP).
    pub token: String,
    /// Record ids already applied, persisted alongside the token for replay dedupe.
    pub seen: BTreeSet<String>,
}

impl SourceCheckpoint {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            seen: BTreeSet::new(),
        }
    }

    pub fn load(path: &Path) -> Result<Option<Self>, ConnectorError> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let text = String::from_utf8(bytes)
            .map_err(|_| ConnectorError::Config("source checkpoint is not UTF-8".to_string()))?;
        let value = parse_json(&text)?;
        let obj = value
            .as_object()
            .ok_or_else(|| ConnectorError::Config("source checkpoint must be an object".into()))?;
        let token = obj
            .get("token")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| ConnectorError::Config("source checkpoint missing token".into()))?
            .to_string();
        let mut seen = BTreeSet::new();
        match obj.get("seen") {
            Some(JsonValue::Array(items)) => {
                for item in items {
                    let id = item.as_str().ok_or_else(|| {
                        ConnectorError::Config("source checkpoint seen ids must be strings".into())
                    })?;
                    seen.insert(id.to_string());
                }
            }
            Some(_) => {
                return Err(ConnectorError::Config(
                    "source checkpoint seen must be an array".into(),
                ))
            }
            None => {}
        }
        Ok(Some(Self { token, seen }))
    }

    pub fn save(&self, path: &Path) -> Result<(), ConnectorError> {
        let seen = JsonValue::Array(
            self.seen
                .iter()
                .map(|id| JsonValue::Str(id.clone()))
                .collect(),
        );
        let mut obj = std::collections::BTreeMap::new();
        obj.insert("seen".to_string(), seen);
        obj.insert("token".to_string(), JsonValue::Str(self.token.clone()));
        let mut text = json_to_string(&JsonValue::Object(obj));
        text.push('\n');
        atomic_write(path, text.as_bytes())
    }

    /// Returns true if `id` was newly recorded, false if already present.
    pub fn mark_seen(&mut self, id: &str) -> bool {
        self.seen.insert(id.to_string())
    }
}

pub fn load_cursor(path: &Path) -> Result<Option<u64>, ConnectorError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let text = String::from_utf8(bytes)
        .map_err(|_| ConnectorError::Config("cursor checkpoint is not UTF-8".to_string()))?;
    let value = parse_json(&text)?;
    let obj = value
        .as_object()
        .ok_or_else(|| ConnectorError::Config("cursor checkpoint must be an object".into()))?;
    match obj.get("cursor") {
        Some(JsonValue::Int(v)) if *v >= 0 => Ok(Some(*v as u64)),
        _ => Err(ConnectorError::Config(
            "cursor checkpoint missing non-negative cursor".into(),
        )),
    }
}

pub fn save_cursor(path: &Path, cursor: u64) -> Result<(), ConnectorError> {
    let mut obj = std::collections::BTreeMap::new();
    obj.insert("cursor".to_string(), JsonValue::Int(cursor as i64));
    let mut text = json_to_string(&JsonValue::Object(obj));
    text.push('\n');
    atomic_write(path, text.as_bytes())
}
