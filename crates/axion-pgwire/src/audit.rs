//! Deterministic structured audit trail for SQL executions.

use std::fmt::Write as _;
use std::sync::Mutex;

use axion_hal::{Environment, IoResult, StorageFile};

use crate::auth::PgRole;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    pub seq: u64,
    pub user: String,
    pub role: String,
    pub sql: String,
    pub success: bool,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct AuditLog {
    entries: Mutex<Vec<AuditRecord>>,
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

impl AuditLog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(
        &self,
        user: &str,
        role: PgRole,
        sql: &str,
        success: bool,
        detail: impl Into<String>,
    ) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let seq = entries.len() as u64 + 1;
        entries.push(AuditRecord {
            seq,
            user: user.to_string(),
            role: role.as_str().to_string(),
            sql: sql.to_string(),
            success,
            detail: detail.into(),
        });
    }

    pub fn entries(&self) -> Vec<AuditRecord> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn to_jsonl(&self) -> String {
        let mut out = String::new();
        for record in self.entries() {
            let _ = writeln!(
                out,
                "{{\"seq\":{},\"user\":\"{}\",\"role\":\"{}\",\"sql\":\"{}\",\"success\":{},\"detail\":\"{}\"}}",
                record.seq,
                escape_json(&record.user),
                escape_json(&record.role),
                escape_json(&record.sql),
                record.success,
                escape_json(&record.detail)
            );
        }
        out
    }

    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"entries\":[");
        for (idx, record) in self.entries().into_iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"seq\":{},\"user\":\"{}\",\"role\":\"{}\",\"sql\":\"{}\",\"success\":{},\"detail\":\"{}\"}}",
                record.seq,
                escape_json(&record.user),
                escape_json(&record.role),
                escape_json(&record.sql),
                record.success,
                escape_json(&record.detail)
            );
        }
        out.push_str("]}");
        out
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
        let file = env.open_file("audit.jsonl").unwrap();
        let len = file.len().unwrap() as usize;
        let mut bytes = vec![0u8; len];
        file.read_exact_at(0, &mut bytes).unwrap();
        assert_eq!(String::from_utf8(bytes).unwrap(), jsonl);
    }
}
