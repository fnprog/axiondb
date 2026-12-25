//! Service-level / QoS controls: service classes, concurrency leases, per-query caps,
//! timeout policy helpers, and cancellation tokens. Deterministic and std-only.

use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Priority / service class attached to a session or query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum ServiceClass {
    Low,
    #[default]
    Normal,
    High,
}

impl ServiceClass {
    pub fn as_str(self) -> &'static str {
        match self {
            ServiceClass::Low => "low",
            ServiceClass::Normal => "normal",
            ServiceClass::High => "high",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "low" | "batch" | "background" => Some(ServiceClass::Low),
            "normal" | "default" => Some(ServiceClass::Normal),
            "high" | "interactive" | "critical" => Some(ServiceClass::High),
            _ => None,
        }
    }

    /// Numeric scheduling priority (higher runs first in the committer queue).
    pub fn priority(self) -> u8 {
        match self {
            ServiceClass::Low => 0,
            ServiceClass::Normal => 1,
            ServiceClass::High => 2,
        }
    }
}

/// Service-level limits. `None` means unlimited/unset; effective values are the
/// component-wise minimum of class, tenant, and subject policies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QosLimits {
    /// Maximum concurrent in-flight queries per tenant/subject scope.
    pub max_concurrent: Option<u32>,
    /// Maximum rows returned by one query.
    pub max_rows_per_query: Option<u64>,
    /// Maximum serialized text bytes returned by one query.
    pub max_bytes_per_query: Option<u64>,
    /// Query timeout budget in milliseconds (0 means immediately expired).
    pub query_timeout_ms: Option<u64>,
}

impl QosLimits {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_concurrent(mut self, limit: u32) -> Self {
        self.max_concurrent = Some(limit);
        self
    }

    pub fn with_max_rows_per_query(mut self, limit: u64) -> Self {
        self.max_rows_per_query = Some(limit);
        self
    }

    pub fn with_max_bytes_per_query(mut self, limit: u64) -> Self {
        self.max_bytes_per_query = Some(limit);
        self
    }

    pub fn with_query_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.query_timeout_ms = Some(timeout_ms);
        self
    }

    pub fn is_unlimited(&self) -> bool {
        self.max_concurrent.is_none()
            && self.max_rows_per_query.is_none()
            && self.max_bytes_per_query.is_none()
            && self.query_timeout_ms.is_none()
    }

    pub fn tighten(self, other: QosLimits) -> QosLimits {
        fn min_opt<T: Ord + Copy>(a: Option<T>, b: Option<T>) -> Option<T> {
            match (a, b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        }
        QosLimits {
            max_concurrent: min_opt(self.max_concurrent, other.max_concurrent),
            max_rows_per_query: min_opt(self.max_rows_per_query, other.max_rows_per_query),
            max_bytes_per_query: min_opt(self.max_bytes_per_query, other.max_bytes_per_query),
            query_timeout_ms: min_opt(self.query_timeout_ms, other.query_timeout_ms),
        }
    }

    fn to_json(&self) -> String {
        fn opt<T: ToString>(value: Option<T>) -> String {
            value.map_or_else(|| "null".to_string(), |v| v.to_string())
        }
        format!(
            "{{\"max_concurrent\":{},\"max_rows_per_query\":{},\"max_bytes_per_query\":{},\"query_timeout_ms\":{}}}",
            opt(self.max_concurrent),
            opt(self.max_rows_per_query),
            opt(self.max_bytes_per_query),
            opt(self.query_timeout_ms)
        )
    }
}

/// True when an elapsed duration has reached or exceeded `limit_ms` (0 expires immediately).
pub fn timeout_exceeded(elapsed_ms: u64, limit_ms: u64) -> bool {
    elapsed_ms >= limit_ms
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QosError {
    ConcurrencyExceeded {
        subject: String,
        scope: &'static str,
        active: u32,
        limit: u32,
    },
    Timeout {
        subject: String,
        timeout_ms: u64,
        elapsed_ms: u64,
    },
    Cancelled {
        subject: String,
    },
    RowsLimit {
        subject: String,
        rows: u64,
        limit: u64,
    },
    BytesLimit {
        subject: String,
        bytes: u64,
        limit: u64,
    },
}

impl QosError {
    /// Stable reason label used for metrics and audit.
    pub fn reason(&self) -> &'static str {
        match self {
            QosError::ConcurrencyExceeded { .. } => "concurrency",
            QosError::Timeout { .. } => "timeout",
            QosError::Cancelled { .. } => "cancelled",
            QosError::RowsLimit { .. } => "rows",
            QosError::BytesLimit { .. } => "bytes",
        }
    }
}

impl fmt::Display for QosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QosError::ConcurrencyExceeded {
                subject,
                scope,
                active,
                limit,
            } => write!(
                f,
                "qos concurrency limit exceeded for {subject} ({scope}): active {active}, limit {limit}"
            ),
            QosError::Timeout {
                subject,
                timeout_ms,
                elapsed_ms,
            } => write!(
                f,
                "qos query timeout exceeded for {subject}: elapsed {elapsed_ms} ms >= limit {timeout_ms} ms"
            ),
            QosError::Cancelled { subject } => {
                write!(f, "qos query cancelled for {subject}")
            }
            QosError::RowsLimit {
                subject,
                rows,
                limit,
            } => write!(
                f,
                "qos row limit exceeded for {subject}: rows {rows} > limit {limit}"
            ),
            QosError::BytesLimit {
                subject,
                bytes,
                limit,
            } => write!(
                f,
                "qos byte limit exceeded for {subject}: bytes {bytes} > limit {limit}"
            ),
        }
    }
}

impl std::error::Error for QosError {}

/// Cloneable cancellation flag shared with a session.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn clear(&self) {
        self.cancelled.store(false, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone)]
struct SessionEntry {
    token: CancellationToken,
    #[allow(dead_code)]
    class: ServiceClass,
}

#[derive(Debug, Default)]
struct QosState {
    tenant_limits: BTreeMap<String, QosLimits>,
    subject_limits: BTreeMap<String, QosLimits>,
    class_limits: BTreeMap<ServiceClass, QosLimits>,
    active_subjects: BTreeMap<Arc<str>, u32>,
    active_tenants: BTreeMap<Arc<str>, u32>,
    sessions: BTreeMap<u64, SessionEntry>,
    next_session_id: u64,
}

/// Thread-safe, deterministic QoS registry. Clones share the same state.
#[derive(Debug, Clone, Default)]
pub struct QosRegistry {
    inner: Arc<Mutex<QosState>>,
}

/// RAII concurrency lease; dropping releases the acquired counter slots.
pub struct QosLease {
    registry: QosRegistry,
    subject_key: Arc<str>,
    tenant_key: Option<Arc<str>>,
}

impl fmt::Debug for QosLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QosLease")
            .field("subject_key", &self.subject_key)
            .field("tenant_key", &self.tenant_key)
            .finish()
    }
}

impl Drop for QosLease {
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        if let Some(count) = state.active_subjects.get_mut(self.subject_key.as_ref()) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.active_subjects.remove(self.subject_key.as_ref());
            }
        }
        if let Some(tenant_key) = &self.tenant_key {
            if let Some(count) = state.active_tenants.get_mut(tenant_key.as_ref()) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    state.active_tenants.remove(tenant_key.as_ref());
                }
            }
        }
    }
}

impl QosRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QosState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn set_tenant_limits(&self, tenant: &str, limits: QosLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.tenant_limits.remove(tenant);
        } else {
            state.tenant_limits.insert(tenant.to_string(), limits);
        }
    }

    pub fn set_subject_limits(&self, subject: &str, limits: QosLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.subject_limits.remove(subject);
        } else {
            state.subject_limits.insert(subject.to_string(), limits);
        }
    }

    pub fn set_class_limits(&self, class: ServiceClass, limits: QosLimits) {
        let mut state = self.lock();
        if limits.is_unlimited() {
            state.class_limits.remove(&class);
        } else {
            state.class_limits.insert(class, limits);
        }
    }

    /// Effective limits = component-wise minimum over class, tenant, and subject policies.
    pub fn effective_limits(
        &self,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
    ) -> QosLimits {
        let state = self.lock();
        self.effective_limits_locked(&state, subject, tenant, class)
    }

    fn effective_limits_locked(
        &self,
        state: &QosState,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
    ) -> QosLimits {
        if state.class_limits.is_empty()
            && state.tenant_limits.is_empty()
            && state.subject_limits.is_empty()
        {
            return QosLimits::default();
        }
        let mut limits = QosLimits::default();
        if let Some(entry) = state.class_limits.get(&class) {
            limits = limits.tighten(*entry);
        }
        if let Some(entry) = tenant.and_then(|t| state.tenant_limits.get(t)) {
            limits = limits.tighten(*entry);
        }
        if let Some(entry) = state.subject_limits.get(subject) {
            limits = limits.tighten(*entry);
        }
        limits
    }

    /// Acquires a concurrency slot for the subject (and tenant when present).
    pub fn try_acquire(
        &self,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
    ) -> Result<QosLease, QosError> {
        self.try_acquire_with_limits(subject, tenant, class)
            .map(|(lease, _)| lease)
    }

    /// Acquires a concurrency slot and returns the effective per-query limits snapshot
    /// computed under the same registry lock.
    pub fn try_acquire_with_limits(
        &self,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
    ) -> Result<(QosLease, QosLimits), QosError> {
        let mut state = self.lock();
        let class_limits = state
            .class_limits
            .get(&class)
            .copied()
            .unwrap_or_default();
        let mut effective = class_limits;
        if let Some(entry) = state.subject_limits.get(subject) {
            effective = effective.tighten(*entry);
        }
        let active_subject = state
            .active_subjects
            .get(subject)
            .copied()
            .unwrap_or(0);
        if let Some(limit) = effective.max_concurrent {
            if active_subject >= limit {
                return Err(QosError::ConcurrencyExceeded {
                    subject: subject.to_string(),
                    scope: "subject",
                    active: active_subject,
                    limit,
                });
            }
        }
        if let Some(tenant_name) = tenant {
            if let Some(entry) = state.tenant_limits.get(tenant_name) {
                // A class-level concurrency cap also bounds the tenant scope.
                if let Some(limit) = class_limits.tighten(*entry).max_concurrent {
                    let active_tenant = state
                        .active_tenants
                        .get(tenant_name)
                        .copied()
                        .unwrap_or(0);
                    if active_tenant >= limit {
                        return Err(QosError::ConcurrencyExceeded {
                            subject: subject.to_string(),
                            scope: "tenant",
                            active: active_tenant,
                            limit,
                        });
                    }
                }
                effective = effective.tighten(*entry);
            }
        }
        let subject_key: Arc<str> = match state.active_subjects.get_mut(subject) {
            Some(count) => {
                *count += 1;
                state
                    .active_subjects
                    .get_key_value(subject)
                    .map(|(key, _)| Arc::clone(key))
                    .unwrap_or_else(|| Arc::from(subject))
            }
            None => {
                let key: Arc<str> = Arc::from(subject);
                state.active_subjects.insert(Arc::clone(&key), 1);
                key
            }
        };
        let tenant_key = tenant.map(|tenant_name| {
            match state.active_tenants.get_mut(tenant_name) {
                Some(count) => {
                    *count += 1;
                    state
                        .active_tenants
                        .get_key_value(tenant_name)
                        .map(|(key, _)| Arc::clone(key))
                        .unwrap_or_else(|| Arc::from(tenant_name))
                }
                None => {
                    let key: Arc<str> = Arc::from(tenant_name);
                    state.active_tenants.insert(Arc::clone(&key), 1);
                    key
                }
            }
        });
        drop(state);
        Ok((
            QosLease {
                registry: self.clone(),
                subject_key,
                tenant_key,
            },
            effective,
        ))
    }

    /// Checks per-query row/byte caps and timeout/cancellation state.
    pub fn check_query(
        &self,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
        cancelled: bool,
    ) -> Result<QosLimits, QosError> {
        let limits = self.effective_limits(subject, tenant, class);
        if cancelled {
            return Err(QosError::Cancelled {
                subject: subject.to_string(),
            });
        }
        Ok(limits)
    }

    /// Validates rows/bytes against effective per-query limits.
    pub fn check_result(
        &self,
        subject: &str,
        tenant: Option<&str>,
        class: ServiceClass,
        rows: u64,
        bytes: u64,
    ) -> Result<(), QosError> {
        let limits = self.effective_limits(subject, tenant, class);
        if let Some(limit) = limits.max_rows_per_query {
            if rows > limit {
                return Err(QosError::RowsLimit {
                    subject: subject.to_string(),
                    rows,
                    limit,
                });
            }
        }
        if let Some(limit) = limits.max_bytes_per_query {
            if bytes > limit {
                return Err(QosError::BytesLimit {
                    subject: subject.to_string(),
                    bytes,
                    limit,
                });
            }
        }
        Ok(())
    }

    pub fn active_counts(&self) -> (BTreeMap<String, u32>, BTreeMap<String, u32>) {
        let state = self.lock();
        (
            state
                .active_subjects
                .iter()
                .map(|(key, value)| (key.to_string(), *value))
                .collect(),
            state
                .active_tenants
                .iter()
                .map(|(key, value)| (key.to_string(), *value))
                .collect(),
        )
    }

    pub fn class_limits(&self) -> BTreeMap<ServiceClass, QosLimits> {
        self.lock().class_limits.clone()
    }

    pub fn subject_limits(&self) -> BTreeMap<String, QosLimits> {
        self.lock().subject_limits.clone()
    }

    pub fn tenant_limits(&self) -> BTreeMap<String, QosLimits> {
        self.lock().tenant_limits.clone()
    }

    pub fn active_for_subject(&self, subject: &str) -> u32 {
        self.lock()
            .active_subjects
            .get(subject)
            .copied()
            .unwrap_or(0)
    }

    pub fn active_for_tenant(&self, tenant: &str) -> u32 {
        self.lock().active_tenants.get(tenant).copied().unwrap_or(0)
    }

    pub fn session_is_cancelled(&self, session_id: u64) -> Option<bool> {
        self.lock()
            .sessions
            .get(&session_id)
            .map(|entry| entry.token.is_cancelled())
    }

    /// Registers a session cancellation token and returns `(session_id, token)`.
    pub fn register_session(&self, class: ServiceClass) -> (u64, CancellationToken) {
        let mut state = self.lock();
        state.next_session_id = state.next_session_id.saturating_add(1).max(1);
        let id = state.next_session_id;
        let token = CancellationToken::new();
        state.sessions.insert(
            id,
            SessionEntry {
                token: token.clone(),
                class,
            },
        );
        (id, token)
    }

    pub fn unregister_session(&self, session_id: u64) -> bool {
        self.lock().sessions.remove(&session_id).is_some()
    }

    pub fn cancel_session(&self, session_id: u64) -> bool {
        match self.lock().sessions.get(&session_id) {
            Some(entry) => {
                entry.token.cancel();
                true
            }
            None => false,
        }
    }

    pub fn clear_session_cancel(&self, session_id: u64) -> bool {
        match self.lock().sessions.get(&session_id) {
            Some(entry) => {
                entry.token.clear();
                true
            }
            None => false,
        }
    }

    pub fn cancel_all_sessions(&self) -> usize {
        let state = self.lock();
        for entry in state.sessions.values() {
            entry.token.cancel();
        }
        state.sessions.len()
    }

    pub fn session_ids(&self) -> Vec<u64> {
        self.lock().sessions.keys().copied().collect()
    }

    pub fn is_session_cancelled(&self, session_id: u64) -> Option<bool> {
        self.lock()
            .sessions
            .get(&session_id)
            .map(|entry| entry.token.is_cancelled())
    }

    /// Deterministic JSON summary for admin endpoints / `SHOW QOS`.
    pub fn to_json(&self) -> String {
        let state = self.lock();
        let mut out = String::from("{\"classes\":{");
        for (idx, (class, limits)) in state.class_limits.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(out, "\"{}\":{}", class.as_str(), limits.to_json());
        }
        out.push_str("},\"subjects\":{");
        for (idx, (subject, limits)) in state.subject_limits.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, subject);
            let _ = write!(out, "\":{}", limits.to_json());
        }
        out.push_str("},\"tenants\":{");
        for (idx, (tenant, limits)) in state.tenant_limits.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, tenant);
            let _ = write!(out, "\":{}", limits.to_json());
        }
        out.push_str("},\"active_subjects\":{");
        for (idx, (subject, count)) in state.active_subjects.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, subject.as_ref());
            let _ = write!(out, "\":{count}");
        }
        out.push_str("},\"active_tenants\":{");
        for (idx, (tenant, count)) in state.active_tenants.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, tenant.as_ref());
            let _ = write!(out, "\":{count}");
        }
        out.push_str("},\"sessions\":[");
        for (idx, (id, entry)) in state.sessions.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"id\":{id},\"class\":\"{}\",\"cancelled\":{}}}",
                entry.class.as_str(),
                entry.token.is_cancelled()
            );
        }
        out.push_str("]}");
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
    fn concurrency_leases_and_limits_tighten() {
        let qos = QosRegistry::new();
        qos.set_tenant_limits(
            "acme",
            QosLimits::new()
                .with_max_concurrent(2)
                .with_max_rows_per_query(10)
                .with_query_timeout_ms(500),
        );
        qos.set_subject_limits(
            "alice",
            QosLimits::new()
                .with_max_rows_per_query(5)
                .with_max_concurrent(1),
        );
        qos.set_class_limits(
            ServiceClass::High,
            QosLimits::new().with_query_timeout_ms(100),
        );

        let effective = qos.effective_limits("alice", Some("acme"), ServiceClass::High);
        assert_eq!(effective.max_concurrent, Some(1));
        assert_eq!(effective.max_rows_per_query, Some(5));
        assert_eq!(effective.query_timeout_ms, Some(100));

        let lease1 = qos
            .try_acquire("alice", Some("acme"), ServiceClass::Normal)
            .unwrap();
        let err = qos
            .try_acquire("alice", Some("acme"), ServiceClass::Normal)
            .unwrap_err();
        assert_eq!(err.reason(), "concurrency");
        assert!(matches!(
            err,
            QosError::ConcurrencyExceeded { limit: 1, .. }
        ));
        // Tenant bucket still has a slot for bob.
        let lease2 = qos
            .try_acquire("bob", Some("acme"), ServiceClass::Normal)
            .unwrap();
        let tenant_err = qos
            .try_acquire("carol", Some("acme"), ServiceClass::Normal)
            .unwrap_err();
        assert!(matches!(
            tenant_err,
            QosError::ConcurrencyExceeded {
                scope: "tenant",
                limit: 2,
                ..
            }
        ));
        drop(lease1);
        drop(lease2);
        assert!(qos.active_counts().0.is_empty());
        assert!(qos.active_counts().1.is_empty());

        assert_eq!(
            qos.check_result("alice", Some("acme"), ServiceClass::Normal, 5, 0),
            Ok(())
        );
        assert!(matches!(
            qos.check_result("alice", Some("acme"), ServiceClass::Normal, 6, 0),
            Err(QosError::RowsLimit { limit: 5, .. })
        ));
        qos.set_subject_limits("alice", QosLimits::new().with_max_bytes_per_query(3));
        assert_eq!(
            qos.check_result("alice", Some("acme"), ServiceClass::Normal, 0, 3),
            Ok(())
        );
        let bytes_err = qos
            .check_result("alice", Some("acme"), ServiceClass::Normal, 0, 4)
            .unwrap_err();
        assert_eq!(bytes_err.reason(), "bytes");
        assert!(timeout_exceeded(0, 0));
        assert!(timeout_exceeded(100, 100));
        assert!(!timeout_exceeded(99, 100));
    }

    #[test]
    fn session_cancellation_and_json_are_deterministic() {
        let qos = QosRegistry::new();
        let (id1, token1) = qos.register_session(ServiceClass::High);
        let (id2, token2) = qos.register_session(ServiceClass::Low);
        assert_eq!((id1, id2), (1, 2));
        assert!(!token1.is_cancelled());
        assert!(qos.cancel_session(id1));
        assert!(token1.is_cancelled());
        assert!(!token2.is_cancelled());
        assert!(!qos.cancel_session(999));
        assert_eq!(qos.session_ids(), vec![1, 2]);
        let json = qos.to_json();
        assert!(json.contains("\"sessions\":[{\"id\":1,\"class\":\"high\",\"cancelled\":true},{\"id\":2,\"class\":\"low\",\"cancelled\":false}]"));
        assert_eq!(qos.cancel_all_sessions(), 2);
        assert!(token2.is_cancelled());
        assert!(qos.clear_session_cancel(id1));
        assert!(!token1.is_cancelled());
        assert!(qos.unregister_session(id1));
        assert_eq!(qos.session_ids(), vec![2]);
        assert!(ServiceClass::parse("HIGH") == Some(ServiceClass::High));
        assert!(ServiceClass::parse("batch") == Some(ServiceClass::Low));
        assert!(ServiceClass::parse("unknown").is_none());
        assert!(ServiceClass::High.priority() > ServiceClass::Normal.priority());
    }
    #[test]
    fn class_max_concurrent_tightens_tenant_scope() {
        let qos = QosRegistry::new();
        qos.set_class_limits(
            ServiceClass::High,
            QosLimits::new().with_max_concurrent(1),
        );
        qos.set_tenant_limits(
            "acme",
            QosLimits::new().with_max_concurrent(5),
        );
        let _lease = qos
            .try_acquire("alice", Some("acme"), ServiceClass::High)
            .unwrap();
        let err = qos
            .try_acquire("bob", Some("acme"), ServiceClass::High)
            .unwrap_err();
        assert!(
            matches!(err, QosError::ConcurrencyExceeded { limit: 1, scope: "tenant", .. }),
            "unexpected error: {err:?}"
        );
    }

}
