//! Deterministic structured audit trail for SQL executions.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use axion_hal::{Environment, IoError, IoResult, StorageFile};

use crate::auth::PgRole;
use crate::json::{parse_json, JsonValue};
use crate::persist;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    pub seq: u64,
    pub user: String,
    pub role: String,
    pub sql: String,
    pub success: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredAuditRecord {
    seq: u64,
    user: String,
    role: Cow<'static, str>,
    sql: String,
    success: bool,
    detail: Cow<'static, str>,
}

impl StoredAuditRecord {
    fn to_public(&self) -> AuditRecord {
        AuditRecord {
            seq: self.seq,
            user: self.user.clone(),
            role: self.role.to_string(),
            sql: self.sql.clone(),
            success: self.success,
            detail: self.detail.to_string(),
        }
    }

    fn json_line(&self) -> String {
        format!(
            "{{\"seq\":{},\"user\":\"{}\",\"role\":\"{}\",\"sql\":\"{}\",\"success\":{},\"detail\":\"{}\"}}",
            self.seq,
            escape_json(&self.user),
            escape_json(&self.role),
            escape_json(&self.sql),
            self.success,
            escape_json(&self.detail)
        )
    }
}

impl From<AuditRecord> for StoredAuditRecord {
    fn from(record: AuditRecord) -> Self {
        Self {
            seq: record.seq,
            user: record.user,
            role: Cow::Owned(record.role),
            sql: record.sql,
            success: record.success,
            detail: Cow::Owned(record.detail),
        }
    }
}

#[derive(Debug, Default)]
struct AuditState {
    entries: VecDeque<StoredAuditRecord>,
    file_path: Option<PathBuf>,
    dirty: bool,
    max_entries: Option<usize>,
    evicted: u64,
}

#[derive(Debug, Default)]
pub struct AuditLog {
    state: Mutex<AuditState>,
}

fn escape_json(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn record_json_line(record: &AuditRecord) -> String {
    format!(
        "{{\"seq\":{},\"user\":\"{}\",\"role\":\"{}\",\"sql\":\"{}\",\"success\":{},\"detail\":\"{}\"}}",
        record.seq,
        escape_json(&record.user),
        escape_json(&record.role),
        escape_json(&record.sql),
        record.success,
        escape_json(&record.detail)
    )
}

fn parse_jsonl(text: &str) -> Result<Vec<AuditRecord>, String> {
    let mut records = Vec::new();
    let mut last_seq = 0u64;
    for (line_idx, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let value = parse_json(trimmed)
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?;
        let obj = value
            .as_object()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?;
        let field = |name: &str| -> Result<&JsonValue, String> {
            obj.get(name)
                .ok_or_else(|| format!("line {}: missing field {name}", line_idx + 1))
        };
        let seq = field("seq")?.as_u64().map_err(|err| format!("line {}: {err}", line_idx + 1))?;
        if seq == 0 || seq <= last_seq {
            return Err(format!(
                "line {}: audit seq must be positive and strictly increasing",
                line_idx + 1
            ));
        }
        last_seq = seq;
        let user = field("user")?
            .as_str()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?
            .to_string();
        let role = field("role")?
            .as_str()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?
            .to_string();
        let sql = field("sql")?
            .as_str()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?
            .to_string();
        let success = field("success")?
            .as_bool()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?;
        let detail = field("detail")?
            .as_str()
            .map_err(|err| format!("line {}: {err}", line_idx + 1))?
            .to_string();
        records.push(AuditRecord {
            seq,
            user,
            role,
            sql,
            success,
            detail,
        });
    }
    Ok(records)
}

impl AuditLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bounds the in-memory audit ring to the newest `max_entries` records.
    pub fn with_max_entries(max_entries: usize) -> Self {
        let log = Self::new();
        log.set_max_entries(Some(max_entries));
        log
    }

    pub fn set_max_entries(&self, max_entries: Option<usize>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.max_entries = max_entries.filter(|max| *max > 0);
        Self::trim_locked(&mut state);
    }

    pub fn max_entries(&self) -> Option<usize> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .max_entries
    }

    pub fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn evicted(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .evicted
    }

    fn trim_locked(state: &mut AuditState) {
        let Some(max) = state.max_entries else {
            return;
        };
        while state.entries.len() > max {
            state.entries.pop_front();
            state.evicted = state.evicted.saturating_add(1);
        }
    }

    pub fn set_file_path(&self, path: impl Into<PathBuf>) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .file_path = Some(path.into());
    }

    pub fn file_path(&self) -> Option<PathBuf> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .file_path
            .clone()
    }

    pub fn record(
        &self,
        user: &str,
        role: PgRole,
        sql: &str,
        success: bool,
        detail: impl Into<String>,
    ) {
        self.record_stored(
            user,
            role,
            sql,
            success,
            Cow::Owned(detail.into()),
        );
    }

    /// Records a successful statement with the common static `"ok"` detail.
    pub fn record_ok(&self, user: &str, role: PgRole, sql: &str) {
        self.record_stored(user, role, sql, true, Cow::Borrowed("ok"));
    }

    fn record_stored(
        &self,
        user: &str,
        role: PgRole,
        sql: &str,
        success: bool,
        detail: Cow<'static, str>,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let seq = state
            .entries
            .back()
            .map_or(1, |record| record.seq.saturating_add(1));
        let reuse = match state.max_entries {
            Some(max) if state.entries.len() >= max => {
                state.evicted = state.evicted.saturating_add(1);
                state.entries.pop_front()
            }
            _ => None,
        };
        let record = match reuse {
            Some(mut old) => {
                old.seq = seq;
                old.user.clear();
                old.user.push_str(user);
                old.role = Cow::Borrowed(role.as_str());
                old.sql.clear();
                old.sql.push_str(sql);
                old.success = success;
                old.detail = detail;
                old
            }
            None => StoredAuditRecord {
                seq,
                user: user.to_string(),
                role: Cow::Borrowed(role.as_str()),
                sql: sql.to_string(),
                success,
                detail,
            },
        };
        let persisted = state
            .file_path
            .as_ref()
            .map(|path| (path.clone(), format!("{}\n", record.json_line())));
        state.entries.push_back(record);
        if let Some((path, line)) = persisted {
            if persist::append_line_atomic(&path, &line).is_err() {
                state.dirty = true;
            }
        }
    }

    /// True when a synchronous append failed and the file needs an atomic rewrite.
    pub fn is_dirty(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .dirty
    }

    pub fn entries(&self) -> Vec<AuditRecord> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .iter()
            .map(StoredAuditRecord::to_public)
            .collect()
    }

    pub fn to_jsonl(&self) -> String {
        let mut out = String::new();
        for record in self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .iter()
        {
            out.push_str(&record.json_line());
            out.push('\n');
        }
        out
    }

    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"entries\":[");
        for (idx, record) in self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entries
            .iter()
            .enumerate()
        {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(&record.json_line());
        }
        out.push_str("]}");
        out
    }

    /// Replaces the in-memory audit entries from JSON Lines text, failing closed on corruption.
    pub fn load_jsonl_str(&mut self, text: &str) -> IoResult<usize> {
        let records = parse_jsonl(text).map_err(IoError::InvalidInput)?;
        let count = records.len();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.entries = records.into_iter().map(StoredAuditRecord::from).collect();
        state.evicted = 0;
        Self::trim_locked(&mut state);
        state.dirty = false;
        Ok(count)
    }

    /// Loads audit entries from a HAL `Environment` file.
    pub fn load_jsonl<E: Environment>(&mut self, env: &mut E, path: &str) -> IoResult<usize> {
        if !env.file_exists(path) {
            return Err(IoError::NotFound);
        }
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("audit file too large".to_string()))?;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| IoError::InvalidInput("audit file is not UTF-8".to_string()))?;
        self.load_jsonl_str(text)
    }

    /// Loads audit JSONL from an OS file and configures future records to append to it.
    pub fn load_jsonl_file(&mut self, path: &Path) -> io::Result<usize> {
        let text = fs::read_to_string(path)?;
        let records = parse_jsonl(&text)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        let count = records.len();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.entries = records.into_iter().map(StoredAuditRecord::from).collect();
        state.evicted = 0;
        Self::trim_locked(&mut state);
        state.file_path = Some(path.to_path_buf());
        state.dirty = false;
        Ok(count)
    }

    /// Appends one record as a durable JSONL line through a HAL environment.
    pub fn append_jsonl<E: Environment>(
        &self,
        env: &mut E,
        path: &str,
        record: &AuditRecord,
    ) -> IoResult<()> {
        let mut file = env.open_file(path)?;
        let len = file.len()?;
        let line = format!("{}\n", record_json_line(record));
        file.write_all_at(len, line.as_bytes())?;
        file.sync_all()
    }

    /// Appends one record as a durable JSONL line to an OS file.
    pub fn append_jsonl_file(path: &Path, record: &AuditRecord) -> io::Result<()> {
        let line = format!("{}\n", record_json_line(record));
        persist::append_line_atomic(path, &line)
    }

    /// Atomically persists the audit trail as JSON Lines through the HAL environment.
    pub fn persist_jsonl<E: Environment>(&self, env: &mut E, path: &str) -> IoResult<()> {
        let bytes = self.to_jsonl();
        let tmp = format!("{path}.tmp");
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes.as_bytes())?;
            file.sync_all()?;
        }
        env.rename_file(&tmp, path)?;
        Ok(())
    }

    /// Atomically rewrites the full audit JSONL snapshot to an OS file.
    pub fn persist_jsonl_file(&self, path: &Path) -> io::Result<()> {
        let bytes = self.to_jsonl();
        persist::write_atomic(path, bytes.as_bytes())
    }

    /// Flushes the full loaded/recorded audit trail to the configured file, if any.
    pub fn flush_file(&self) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(path) = state.file_path.clone() else {
            return Ok(());
        };
        // Evicted records live only in the append-only file; never truncate them with
        // the bounded in-memory ring. Only append any missing retained tail records.
        if state.evicted > 0 && path.exists() {
            if state.dirty {
                let existing = fs::read_to_string(&path).unwrap_or_default();
                let last_seq = parse_jsonl(&existing)
                    .ok()
                    .and_then(|records| records.last().map(|record| record.seq))
                    .unwrap_or(0);
                let missing: Vec<String> = state
                    .entries
                    .iter()
                    .filter(|record| record.seq > last_seq)
                    .map(|record| format!("{}\n", record.json_line()))
                    .collect();
                for line in missing {
                    persist::append_line_atomic(&path, &line)?;
                }
            }
            state.dirty = false;
            return Ok(());
        }
        let mut bytes = String::new();
        for record in &state.entries {
            bytes.push_str(&record.json_line());
            bytes.push('\n');
        }
        // Keep the audit lock across the atomic rewrite so concurrent appends are
        // serialized before/after the snapshot instead of being overwritten.
        persist::write_atomic(&path, bytes.as_bytes())?;
        state.dirty = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};

    #[test]
    fn audit_log_serializes_and_persists() {
        let log = AuditLog::new();
        log.record("alice", PgRole::ReadWrite, "SELECT \"x\"\nFROM t;", true, "ok");
        log.record("bob", PgRole::ReadOnly, "DELETE FROM t;", false, "42501: denied");
        let jsonl = log.to_jsonl();
        assert!(jsonl.contains("{\"seq\":1,\"user\":\"alice\",\"role\":\"read_write\""));
        assert!(jsonl.contains("\\\"x\\\"\\nFROM t;"));
        assert!(jsonl.contains("\"success\":false,\"detail\":\"42501: denied\""));
        assert_eq!(log.entries().len(), 2);

        let mut env = SimEnv::new(6100, FaultConfig::lossless());
        log.persist_jsonl(&mut env, "audit.jsonl").unwrap();
        let mut loaded = AuditLog::new();
        assert_eq!(loaded.load_jsonl(&mut env, "audit.jsonl").unwrap(), 2);
        assert_eq!(loaded.entries(), log.entries());
        loaded.record("carol", PgRole::Admin, "SELECT 1;", true, "ok");
        assert_eq!(loaded.entries().last().unwrap().seq, 3);

        let mut bad = AuditLog::new();
        assert!(bad.load_jsonl_str("{\"seq\":1}\n").is_err());
        assert!(bad.load_jsonl_str("not json").is_err());
        assert!(bad.load_jsonl_str(&jsonl.replace("\"seq\":2", "\"seq\":1")).is_err());
    }


    #[test]
    fn audit_ring_bounds_memory_keeps_newest_and_never_truncates_append_file() {
        let dir = std::env::temp_dir().join(format!(
            "axiondb_audit_ring_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        let log = AuditLog::with_max_entries(3);
        log.set_file_path(&path);
        for i in 1..=5 {
            log.record("alice", PgRole::Admin, &format!("SELECT {i};"), true, "ok");
        }
        assert_eq!(log.len(), 3);
        assert_eq!(log.evicted(), 2);
        let entries = log.entries();
        assert_eq!(entries.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3, 4, 5]);
        assert_eq!(log.to_jsonl().lines().count(), 3);

        // The append-only file keeps all 5 durable records; ring flush does not truncate.
        log.flush_file().unwrap();
        let durable = fs::read_to_string(&path).unwrap();
        assert_eq!(durable.lines().count(), 5);
        assert!(durable.lines().last().unwrap().contains("SELECT 5;"));

        let mut reloaded = AuditLog::with_max_entries(3);
        assert_eq!(reloaded.load_jsonl_file(&path).unwrap(), 5);
        assert_eq!(reloaded.len(), 3);
        assert_eq!(reloaded.evicted(), 2);
        assert_eq!(
            reloaded.entries().iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        reloaded.set_file_path(&path);
        reloaded.flush_file().unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap().lines().count(), 5);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn audit_file_append_and_reload() {
        let dir = std::env::temp_dir().join(format!(
            "axiondb_audit_unit_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        let log = AuditLog::new();
        log.set_file_path(&path);
        log.record("alice", PgRole::Admin, "SELECT 1;", true, "ok");
        log.record("bob", PgRole::ReadOnly, "SELECT 2;", true, "ok");

        let mut reopened = AuditLog::new();
        assert_eq!(reopened.load_jsonl_file(&path).unwrap(), 2);
        reopened.record("carol", PgRole::Admin, "SELECT 3;", false, "boom");
        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 3);
        assert!(text.contains("\"seq\":3"));

        // Atomic flush writes the same canonical snapshot.
        reopened.flush_file().unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), reopened.to_jsonl());

        let mut corrupt = AuditLog::new();
        let bad_path = dir.join("bad.jsonl");
        fs::write(&bad_path, "{\"seq\":1,\"user\":\"a\"}\n").unwrap();
        assert!(corrupt.load_jsonl_file(&bad_path).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
}
