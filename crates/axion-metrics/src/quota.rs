//! Deterministic per-subject quotas (queries/rows/bytes) with reset and role/tenant limits.

use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use axion_hal::{Environment, IoError, IoResult, StorageFile};

use crate::json::{parse_json, JsonValue};

/// Optional upper bounds for one subject, tenant or role. `None` means unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuotaLimits {
    pub max_queries: Option<u64>,
    pub max_rows: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl QuotaLimits {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_queries(mut self, limit: u64) -> Self {
        self.max_queries = Some(limit);
        self
    }

    pub fn with_max_rows(mut self, limit: u64) -> Self {
        self.max_rows = Some(limit);
        self
    }

    pub fn with_max_bytes(mut self, limit: u64) -> Self {
        self.max_bytes = Some(limit);
        self
    }

    pub fn is_unlimited(&self) -> bool {
        self.max_queries.is_none() && self.max_rows.is_none() && self.max_bytes.is_none()
    }

    /// Component-wise minimum of two limit sets (the stricter bound wins).
    pub fn tighten(self, other: QuotaLimits) -> QuotaLimits {
        fn min_opt(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            match (a, b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        }
        QuotaLimits {
            max_queries: min_opt(self.max_queries, other.max_queries),
            max_rows: min_opt(self.max_rows, other.max_rows),
            max_bytes: min_opt(self.max_bytes, other.max_bytes),
        }
    }

    fn to_json(&self) -> String {
        fn opt(value: Option<u64>) -> String {
            value.map_or_else(|| "null".to_string(), |v| v.to_string())
        }
        format!(
            "{{\"max_queries\":{},\"max_rows\":{},\"max_bytes\":{}}}",
            opt(self.max_queries),
            opt(self.max_rows),
            opt(self.max_bytes)
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuotaUsage {
    pub queries: u64,
    pub rows: u64,
    pub bytes: u64,
}

impl QuotaUsage {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"queries\":{},\"rows\":{},\"bytes\":{}}}",
            self.queries, self.rows, self.bytes
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaResource {
    Queries,
    Rows,
    Bytes,
}

impl QuotaResource {
    pub fn as_str(self) -> &'static str {
        match self {
            QuotaResource::Queries => "queries",
            QuotaResource::Rows => "rows",
            QuotaResource::Bytes => "bytes",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaExceeded {
    pub subject: String,
    pub resource: QuotaResource,
    pub limit: u64,
    pub used: u64,
    pub requested: u64,
}

impl fmt::Display for QuotaExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "quota exceeded for {}: {} limit {} (used {}, requested {})",
            self.subject,
            self.resource.as_str(),
            self.limit,
            self.used,
            self.requested
        )
    }
}

impl std::error::Error for QuotaExceeded {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaSnapshot {
    pub subject: String,
    pub usage: QuotaUsage,
    pub limits: QuotaLimits,
}

#[derive(Debug)]
struct QuotaState {
    subject_limits: BTreeMap<String, QuotaLimits>,
    tenant_limits: BTreeMap<String, QuotaLimits>,
    role_limits: BTreeMap<String, QuotaLimits>,
    usage: BTreeMap<String, QuotaUsage>,
    revision: u64,
    dirty: bool,
}

impl Default for QuotaState {
    fn default() -> Self {
        Self {
            subject_limits: BTreeMap::new(),
            tenant_limits: BTreeMap::new(),
            role_limits: BTreeMap::new(),
            usage: BTreeMap::new(),
            revision: 0,
            dirty: false,
        }
    }
}

fn mark_dirty(state: &mut QuotaState) {
    state.revision = state.revision.wrapping_add(1);
    state.dirty = true;
}

/// Thread-safe deterministic quota counter registry. All state transitions are atomic and
/// accounting is driven only by caller-supplied deltas (never wall-clock time).
#[derive(Debug, Default)]
pub struct QuotaRegistry {
    state: Mutex<QuotaState>,
    persist_path: Mutex<Option<PathBuf>>,
}

impl QuotaRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QuotaState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Associates an OS file path used by `persist_configured`, admin resets, and shutdown flush.
    pub fn set_persist_path(&self, path: impl Into<PathBuf>) {
        *self
            .persist_path
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(path.into());
    }

    pub fn persist_path(&self) -> Option<PathBuf> {
        self.persist_path
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Persists full quota state (usage + limits) through a HAL `Environment`.
    pub fn persist_json<E: Environment>(&self, env: &mut E, path: &str) -> IoResult<()> {
        let (bytes, revision) = {
            let state = self.lock();
            (render_json(&state), state.revision)
        };
        let tmp = format!("{path}.tmp");
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes.as_bytes())?;
            file.sync_all()?;
        }
        env.rename_file(&tmp, path)?;
        self.clear_dirty_if_unchanged(revision);
        Ok(())
    }

    /// Loads and replaces full quota state from a HAL `Environment` JSON file.
    pub fn load_json<E: Environment>(&self, env: &mut E, path: &str) -> IoResult<usize> {
        if !env.file_exists(path) {
            return Err(IoError::NotFound);
        }
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("quota snapshot too large".to_string()))?;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| IoError::InvalidInput("quota snapshot is not UTF-8".to_string()))?;
        self.load_json_str(text)
    }

    /// Parses and atomically replaces full quota state from canonical JSON.
    pub fn load_json_str(&self, text: &str) -> IoResult<usize> {
        let (parsed, loaded) = parse_quota_state(text).map_err(IoError::InvalidInput)?;
        let mut state = self.lock();
        let revision = state.revision.wrapping_add(1);
        *state = parsed;
        state.dirty = false;
        state.revision = revision;
        Ok(loaded)
    }

    /// Atomically persists full quota state to an OS file.
    pub fn persist_json_file(&self, path: &Path) -> io::Result<()> {
        let (bytes, revision) = {
            let state = self.lock();
            (render_json(&state), state.revision)
        };
        crate::write_atomic_file(path, bytes.as_bytes())?;
        self.clear_dirty_if_unchanged(revision);
        Ok(())
    }

    /// True when limits/usage changed since the last successful persistence/load.
    pub fn is_dirty(&self) -> bool {
        self.lock().dirty
    }

    fn clear_dirty_if_unchanged(&self, revision: u64) {
        let mut state = self.lock();
        if state.revision == revision {
            state.dirty = false;
        }
    }

    /// Loads and replaces full quota state from an OS JSON file.
    pub fn load_json_file(&self, path: &Path) -> io::Result<usize> {
        let bytes = fs::read(path)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "quota snapshot is not UTF-8")
        })?;
        self.load_json_str(text)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
    }

    /// Persists to the configured path when one is set.
    pub fn persist_configured(&self) -> io::Result<()> {
        let path = self.persist_path();
        match path {
            Some(path) => self.persist_json_file(&path),
            None => Ok(()),
        }
    }

    pub fn set_subject_limit(&self, subject: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        let next = (!limits.is_unlimited()).then_some(limits);
        if state.subject_limits.get(subject).copied() == next {
            return;
        }
        match next {
            Some(limits) => {
                state.subject_limits.insert(subject.to_string(), limits);
            }
            None => {
                state.subject_limits.remove(subject);
            }
        }
        mark_dirty(&mut state);
    }

    pub fn set_tenant_limit(&self, tenant: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        let next = (!limits.is_unlimited()).then_some(limits);
        if state.tenant_limits.get(tenant).copied() == next {
            return;
        }
        match next {
            Some(limits) => {
                state.tenant_limits.insert(tenant.to_string(), limits);
            }
            None => {
                state.tenant_limits.remove(tenant);
            }
        }
        mark_dirty(&mut state);
    }

    pub fn set_role_limit(&self, role: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        let next = (!limits.is_unlimited()).then_some(limits);
        if state.role_limits.get(role).copied() == next {
            return;
        }
        match next {
            Some(limits) => {
                state.role_limits.insert(role.to_string(), limits);
            }
            None => {
                state.role_limits.remove(role);
            }
        }
        mark_dirty(&mut state);
    }

    fn effective_limits(
        state: &QuotaState,
        subject: &str,
        tenant: Option<&str>,
        role: &str,
    ) -> QuotaLimits {
        if state.role_limits.is_empty()
            && state.tenant_limits.is_empty()
            && state.subject_limits.is_empty()
        {
            return QuotaLimits::default();
        }
        let mut limits = QuotaLimits::default();
        if let Some(role) = state.role_limits.get(role) {
            limits = limits.tighten(*role);
        }
        if let Some(tenant) = tenant.and_then(|t| state.tenant_limits.get(t)) {
            limits = limits.tighten(*tenant);
        }
        if let Some(subject) = state.subject_limits.get(subject) {
            limits = limits.tighten(*subject);
        }
        limits
    }

    fn check(
        subject: &str,
        resource: QuotaResource,
        used: u64,
        requested: u64,
        limit: Option<u64>,
    ) -> Result<(), QuotaExceeded> {
        if let Some(limit) = limit {
            if used.saturating_add(requested) > limit {
                return Err(QuotaExceeded {
                    subject: subject.to_string(),
                    resource,
                    limit,
                    used,
                    requested,
                });
            }
        }
        Ok(())
    }

    /// Atomically validates and charges `delta` against the effective limits for
    /// `(subject, tenant, role)`. On rejection no counters are modified.
    pub fn consume(
        &self,
        subject: &str,
        tenant: Option<&str>,
        role: &str,
        delta: QuotaUsage,
    ) -> Result<(), QuotaExceeded> {
        let mut state = self.lock();
        let limits = Self::effective_limits(&state, subject, tenant, role);
        if let Some(entry) = state.usage.get_mut(subject) {
            Self::check(
                subject,
                QuotaResource::Queries,
                entry.queries,
                delta.queries,
                limits.max_queries,
            )?;
            Self::check(
                subject,
                QuotaResource::Rows,
                entry.rows,
                delta.rows,
                limits.max_rows,
            )?;
            Self::check(
                subject,
                QuotaResource::Bytes,
                entry.bytes,
                delta.bytes,
                limits.max_bytes,
            )?;
            entry.queries = entry.queries.saturating_add(delta.queries);
            entry.rows = entry.rows.saturating_add(delta.rows);
            entry.bytes = entry.bytes.saturating_add(delta.bytes);
        } else {
            let current = QuotaUsage::default();
            Self::check(
                subject,
                QuotaResource::Queries,
                current.queries,
                delta.queries,
                limits.max_queries,
            )?;
            Self::check(
                subject,
                QuotaResource::Rows,
                current.rows,
                delta.rows,
                limits.max_rows,
            )?;
            Self::check(
                subject,
                QuotaResource::Bytes,
                current.bytes,
                delta.bytes,
                limits.max_bytes,
            )?;
            let entry = state.usage.entry(subject.to_string()).or_default();
            entry.queries = entry.queries.saturating_add(delta.queries);
            entry.rows = entry.rows.saturating_add(delta.rows);
            entry.bytes = entry.bytes.saturating_add(delta.bytes);
        }
        mark_dirty(&mut state);
        Ok(())
    }

    pub fn usage(&self, subject: &str) -> QuotaUsage {
        self.lock()
            .usage
            .get(subject)
            .copied()
            .unwrap_or_default()
    }

    pub fn limits_for(&self, subject: &str, tenant: Option<&str>, role: &str) -> QuotaLimits {
        Self::effective_limits(&self.lock(), subject, tenant, role)
    }

    /// Resets counters for one subject. Returns true if a counter entry existed.
    /// When a persistence path is configured, the quota snapshot is saved immediately.
    pub fn reset(&self, subject: &str) -> bool {
        let existed = {
            let mut state = self.lock();
            let existed = state.usage.remove(subject).is_some();
            if existed {
                mark_dirty(&mut state);
            }
            existed
        };
        if existed {
            let _ = self.persist_configured();
        }
        existed
    }

    pub fn reset_all(&self) {
        {
            let mut state = self.lock();
            state.usage.clear();
            mark_dirty(&mut state);
        }
        let _ = self.persist_configured();
    }

    pub fn snapshot(&self) -> Vec<QuotaSnapshot> {
        let state = self.lock();
        let mut subjects: BTreeMap<String, QuotaSnapshot> = BTreeMap::new();
        for (subject, usage) in &state.usage {
            let limits = state
                .subject_limits
                .get(subject)
                .copied()
                .unwrap_or_default();
            subjects.insert(
                subject.clone(),
                QuotaSnapshot {
                    subject: subject.clone(),
                    usage: *usage,
                    limits,
                },
            );
        }
        for (subject, limits) in &state.subject_limits {
            subjects.entry(subject.clone()).or_insert_with(|| QuotaSnapshot {
                subject: subject.clone(),
                usage: QuotaUsage::default(),
                limits: *limits,
            });
        }
        subjects.into_values().collect()
    }

    pub fn tenant_limits(&self) -> BTreeMap<String, QuotaLimits> {
        self.lock().tenant_limits.clone()
    }

    pub fn role_limits(&self) -> BTreeMap<String, QuotaLimits> {
        self.lock().role_limits.clone()
    }

    /// Deterministic JSON summary for admin endpoints.
    pub fn to_json(&self) -> String {
        render_json(&self.lock())
    }
}

fn render_json(state: &QuotaState) -> String {
    let mut subjects: BTreeMap<String, (QuotaUsage, Option<QuotaLimits>)> = BTreeMap::new();
    for (subject, usage) in &state.usage {
        subjects.insert(subject.clone(), (*usage, state.subject_limits.get(subject).copied()));
    }
    for (subject, limits) in &state.subject_limits {
        subjects.entry(subject.clone()).or_insert((QuotaUsage::default(), Some(*limits)));
    }
    let mut out = String::from("{\"subjects\":{");
    for (idx, (subject, (usage, limits))) in subjects.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        json_escape_into(&mut out, subject);
        let _ = write!(out, "\":{{\"usage\":{},\"limits\":", usage.to_json());
        match limits {
            Some(limits) => out.push_str(&limits.to_json()),
            None => out.push_str("null"),
        }
        out.push('}');
    }
    out.push_str("},\"tenants\":{");
    for (idx, (tenant, limits)) in state.tenant_limits.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        json_escape_into(&mut out, tenant);
        out.push_str("\":");
        out.push_str(&limits.to_json());
    }
    out.push_str("},\"roles\":{");
    for (idx, (role, limits)) in state.role_limits.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        json_escape_into(&mut out, role);
        out.push_str("\":");
        out.push_str(&limits.to_json());
    }
    out.push_str("}}");
    out
}

fn parse_quota_limits(value: &JsonValue) -> Result<QuotaLimits, String> {
    let obj = value.as_object()?;
    let opt = |name: &str| -> Result<Option<u64>, String> {
        match obj.get(name).ok_or_else(|| format!("limits missing {name}"))? {
            JsonValue::Null => Ok(None),
            JsonValue::Number(n) => Ok(Some(*n)),
            _ => Err(format!("invalid limit value for {name}")),
        }
    };
    Ok(QuotaLimits {
        max_queries: opt("max_queries")?,
        max_rows: opt("max_rows")?,
        max_bytes: opt("max_bytes")?,
    })
}

fn parse_quota_usage(value: &JsonValue) -> Result<QuotaUsage, String> {
    let obj = value.as_object()?;
    let get = |name: &str| -> Result<u64, String> {
        obj.get(name)
            .ok_or_else(|| format!("usage missing {name}"))?
            .as_u64()
    };
    Ok(QuotaUsage {
        queries: get("queries")?,
        rows: get("rows")?,
        bytes: get("bytes")?,
    })
}

fn parse_quota_state(text: &str) -> Result<(QuotaState, usize), String> {
    let root = parse_json(text)?;
    let root = root.as_object()?;
    let mut state = QuotaState::default();
    let mut loaded = 0usize;

    let subjects = root
        .get("subjects")
        .ok_or_else(|| "missing subjects".to_string())?
        .as_object()?;
    for (subject, value) in subjects {
        let obj = value.as_object()?;
        let usage = parse_quota_usage(
            obj.get("usage")
                .ok_or_else(|| "subject missing usage".to_string())?,
        )?;
        let limits = obj
            .get("limits")
            .ok_or_else(|| "subject missing limits".to_string())?;
        state.usage.insert(subject.clone(), usage);
        match limits {
            JsonValue::Null => {}
            _ => {
                let limits = parse_quota_limits(limits)?;
                if !limits.is_unlimited() {
                    state.subject_limits.insert(subject.clone(), limits);
                }
            }
        }
        loaded += 1;
    }

    let tenants = root
        .get("tenants")
        .ok_or_else(|| "missing tenants".to_string())?
        .as_object()?;
    for (tenant, value) in tenants {
        let limits = parse_quota_limits(value)?;
        if !limits.is_unlimited() {
            state.tenant_limits.insert(tenant.clone(), limits);
        }
        loaded += 1;
    }

    let roles = root
        .get("roles")
        .ok_or_else(|| "missing roles".to_string())?
        .as_object()?;
    for (role, value) in roles {
        let limits = parse_quota_limits(value)?;
        if !limits.is_unlimited() {
            state.role_limits.insert(role.clone(), limits);
        }
        loaded += 1;
    }

    Ok((state, loaded))
}

fn json_escape_into(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_limits_tighten_and_consume() {
        let registry = QuotaRegistry::new();
        registry.set_role_limit("read_write", QuotaLimits::new().with_max_queries(10).with_max_rows(100));
        registry.set_tenant_limit("acme", QuotaLimits::new().with_max_queries(5).with_max_bytes(1000));
        registry.set_subject_limit("alice", QuotaLimits::new().with_max_rows(10));

        let delta = QuotaUsage { queries: 1, rows: 5, bytes: 100 };
        registry.consume("alice", Some("acme"), "read_write", delta).unwrap();
        registry.consume("alice", Some("acme"), "read_write", delta).unwrap();
        assert_eq!(registry.usage("alice"), QuotaUsage { queries: 2, rows: 10, bytes: 200 });
        let exceeded = registry.consume("alice", Some("acme"), "read_write", delta).unwrap_err();
        assert_eq!(exceeded.resource, QuotaResource::Rows);
        assert_eq!(exceeded.limit, 10);
        assert_eq!(registry.usage("alice").rows, 10);

        // Query limit from tenant applies to every user under the tenant.
        registry.reset("alice");
        for _ in 0..5 {
            registry.consume("alice", Some("acme"), "read_write", QuotaUsage { queries: 1, ..Default::default() }).unwrap();
        }
        let exceeded = registry.consume("alice", Some("acme"), "read_write", QuotaUsage { queries: 1, ..Default::default() }).unwrap_err();
        assert_eq!(exceeded.resource, QuotaResource::Queries);
        assert_eq!(exceeded.limit, 5);

        assert!(registry.reset("alice"));
        assert_eq!(registry.usage("alice").queries, 0);
        assert!(!registry.reset("missing"));
    }

    #[test]
    fn quota_reset_all_and_json_are_deterministic() {
        let registry = QuotaRegistry::new();
        registry.set_subject_limit("bob", QuotaLimits::new().with_max_bytes(10));
        registry.consume("bob", None, "admin", QuotaUsage { queries: 1, rows: 2, bytes: 3 }).unwrap();
        registry.consume("alice", None, "admin", QuotaUsage { queries: 2, rows: 0, bytes: 0 }).unwrap();
        let json = registry.to_json();
        assert_eq!(
            json,
            "{\"subjects\":{\"alice\":{\"usage\":{\"queries\":2,\"rows\":0,\"bytes\":0},\"limits\":null},\"bob\":{\"usage\":{\"queries\":1,\"rows\":2,\"bytes\":3},\"limits\":{\"max_queries\":null,\"max_rows\":null,\"max_bytes\":10}}},\"tenants\":{},\"roles\":{}}"
        );
        registry.reset_all();
        assert_eq!(registry.usage("alice"), QuotaUsage::default());
        assert_eq!(registry.snapshot().len(), 1); // configured subject remains listed
    }
    #[test]
    fn quota_json_roundtrip_env_file_and_corrupt_fail_closed() {
        let mut env = axion_hal::SimEnv::new(7302, axion_hal::FaultConfig::lossless());
        let registry = QuotaRegistry::new();
        registry.set_role_limit("read_write", QuotaLimits::new().with_max_queries(10));
        registry.set_tenant_limit("acme", QuotaLimits::new().with_max_rows(50));
        registry.set_subject_limit("alice", QuotaLimits::new().with_max_bytes(500));
        registry
            .consume(
                "alice",
                Some("acme"),
                "read_write",
                QuotaUsage {
                    queries: 2,
                    rows: 7,
                    bytes: 99,
                },
            )
            .unwrap();
        registry.persist_json(&mut env, "quotas.json").unwrap();

        let loaded = QuotaRegistry::new();
        assert_eq!(loaded.load_json(&mut env, "quotas.json").unwrap(), 3);
        assert_eq!(loaded.to_json(), registry.to_json());
        assert_eq!(loaded.usage("alice").rows, 7);
        assert_eq!(loaded.tenant_limits().get("acme").unwrap().max_rows, Some(50));
        assert_eq!(loaded.role_limits().get("read_write").unwrap().max_queries, Some(10));
        assert_eq!(
            loaded.limits_for("alice", Some("acme"), "read_write"),
            QuotaLimits {
                max_queries: Some(10),
                max_rows: Some(50),
                max_bytes: Some(500),
            }
        );

        let bad = [
            "not json".to_string(),
            registry.to_json().replace("\"queries\":2", "\"queries\":\"2\""),
            registry.to_json().replace("\"max_rows\":50", "\"max_rows\":-1"),
            registry.to_json().replace("{\"subjects\":", "{\"nope\":"),
        ];
        for (idx, text) in bad.iter().enumerate() {
            assert!(loaded.load_json_str(text).is_err(), "case {idx}");
        }
        // Failed loads leave the previous state intact.
        assert_eq!(loaded.usage("alice").rows, 7);

        let dir = std::env::temp_dir().join(format!(
            "axiondb_quota_persist_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("quotas.json");
        loaded.set_persist_path(&path);
        loaded.reset("alice");
        let saved = fs::read_to_string(&path).unwrap();
        assert!(saved.contains("\"alice\""));
        assert!(saved.contains("\"queries\":0"));
        let from_file = QuotaRegistry::new();
        assert!(from_file.load_json_file(&path).unwrap() >= 3);
        assert!(from_file.reset("alice"));
        let _ = fs::remove_dir_all(&dir);
    }

}
