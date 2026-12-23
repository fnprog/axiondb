//! Deterministic per-subject quotas (queries/rows/bytes) with reset and role/tenant limits.

use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Write as _;
use std::sync::Mutex;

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
}

impl Default for QuotaState {
    fn default() -> Self {
        Self {
            subject_limits: BTreeMap::new(),
            tenant_limits: BTreeMap::new(),
            role_limits: BTreeMap::new(),
            usage: BTreeMap::new(),
        }
    }
}

/// Thread-safe deterministic quota counter registry. All state transitions are atomic and
/// accounting is driven only by caller-supplied deltas (never wall-clock time).
#[derive(Debug, Default)]
pub struct QuotaRegistry {
    state: Mutex<QuotaState>,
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

    pub fn set_subject_limit(&self, subject: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.subject_limits.remove(subject);
        } else {
            state.subject_limits.insert(subject.to_string(), limits);
        }
    }

    pub fn set_tenant_limit(&self, tenant: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.tenant_limits.remove(tenant);
        } else {
            state.tenant_limits.insert(tenant.to_string(), limits);
        }
    }

    pub fn set_role_limit(&self, role: &str, limits: QuotaLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.role_limits.remove(role);
        } else {
            state.role_limits.insert(role.to_string(), limits);
        }
    }

    fn effective_limits(
        state: &QuotaState,
        subject: &str,
        tenant: Option<&str>,
        role: &str,
    ) -> QuotaLimits {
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
        let current = state.usage.get(subject).copied().unwrap_or_default();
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
    pub fn reset(&self, subject: &str) -> bool {
        self.lock().usage.remove(subject).is_some()
    }

    pub fn reset_all(&self) {
        self.lock().usage.clear();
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
        let state = self.lock();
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
}
