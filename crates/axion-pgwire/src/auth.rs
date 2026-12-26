//! Edge-crate authentication (SCRAM-SHA-256) and TLS (rustls) support for `axion-pgwire`.
//!
//! This is the only kernel-adjacent crate permitted to pull external crates for security
//! (explicit decision recorded in AGENT.md); core storage/consensus/schema crates stay `std`-only.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axion_hal::{Environment, IoResult, StorageFile};
use axion_metrics::{QosLimits, QosRegistry, QuotaLimits, QuotaRegistry, ServiceClass};
use axion_schema::{RowFilter, Value};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use subtle::ConstantTimeEq;

use crate::json::{parse_json, JsonValue};
use crate::jwt::{JwtConfig, JwtIdentity};
use crate::ldap::{AuthenticatedIdentity, PasswordAuthenticator};
use crate::persist;

pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";
/// PostgreSQL SQLSTATE used when a per-user/tenant/role quota is exceeded.
pub const SQLSTATE_QUOTA_EXCEEDED: &str = "53400";
/// Fixed prefix for generated API keys (`axk_<id>_<base64url-secret>`).
pub const API_KEY_PREFIX: &str = "axk_";

/// Role-based access control level attached to an authenticated user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PgRole {
    /// SELECT only.
    ReadOnly,
    /// SELECT plus INSERT/UPDATE/DELETE; DDL is denied.
    ReadWrite,
    /// Full access including CREATE TABLE/INDEX.
    Admin,
}

impl PgRole {
    pub fn as_str(self) -> &'static str {
        match self {
            PgRole::ReadOnly => "read_only",
            PgRole::ReadWrite => "read_write",
            PgRole::Admin => "admin",
        }
    }
}

/// Server-side SCRAM credential store with per-user RBAC roles.
#[derive(Clone)]
pub struct PgAuthConfig {
    pub credentials: BTreeMap<String, String>,
    pub iterations: u32,
    pub roles: BTreeMap<String, PgRole>,
}

impl std::fmt::Debug for PgAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgAuthConfig")
            .field("users", &self.credentials.keys().collect::<Vec<_>>())
            .field("iterations", &self.iterations)
            .field("roles", &self.roles)
            .finish()
    }
}

impl Default for PgAuthConfig {
    fn default() -> Self {
        Self {
            credentials: BTreeMap::new(),
            iterations: 4_096,
            roles: BTreeMap::new(),
        }
    }
}

impl PgAuthConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a user with `Admin` role (backwards-compatible default).
    pub fn with_user(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, PgRole::Admin);
        self
    }

    pub fn add_user(&mut self, user: impl Into<String>, password: impl Into<String>) {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, PgRole::Admin);
    }

    pub fn with_user_role(
        mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        role: PgRole,
    ) -> Self {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, role);
        self
    }

    pub fn add_user_role(
        &mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        role: PgRole,
    ) {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, role);
    }

    pub fn role_for(&self, user: &str) -> Option<PgRole> {
        self.roles
            .get(user)
            .copied()
            .or_else(|| self.credentials.contains_key(user).then_some(PgRole::Admin))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlStatementKind {
    Read,
    Write,
    Ddl,
    Unknown,
}

fn peek_next_keyword(sql: &str, mut i: usize) -> String {
    let bytes = sql.as_bytes();
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        break;
    }
    let start = i;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    sql[start..i].to_ascii_uppercase()
}

fn statement_kinds(sql: &str) -> Result<Vec<SqlStatementKind>, String> {
    let bytes = sql.as_bytes();
    let mut kinds = Vec::new();
    let mut i = 0usize;
    let mut at_start = true;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            continue;
        }
        if b == b';' {
            at_start = true;
            i += 1;
            continue;
        }
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated string literal".to_string());
            }
            if at_start {
                kinds.push(SqlStatementKind::Unknown);
                at_start = false;
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i >= bytes.len() {
                return Err("unterminated quoted identifier".to_string());
            }
            i += 1;
            if at_start {
                kinds.push(SqlStatementKind::Unknown);
                at_start = false;
            }
            continue;
        }
        if at_start {
            if b.is_ascii_alphabetic() || b == b'_' {
                let start = i;
                i += 1;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
                {
                    i += 1;
                }
                let keyword = sql[start..i].to_ascii_uppercase();
                kinds.push(match keyword.as_str() {
                    "SELECT"
                    | "WITH"
                    | "BEGIN"
                    | "START"
                    | "COMMIT"
                    | "ROLLBACK"
                    | "SAVEPOINT"
                    | "RELEASE" => SqlStatementKind::Read,
                    "SET" => {
                        if peek_next_keyword(sql, i) == "TRANSACTION" {
                            SqlStatementKind::Read
                        } else {
                            SqlStatementKind::Unknown
                        }
                    }
                    "SHOW" => {
                        if matches!(
                            peek_next_keyword(sql, i).as_str(),
                            "SEARCH" | "TRANSACTION" | "TRANSACTION_ISOLATION"
                        )
                        {
                            SqlStatementKind::Read
                        } else {
                            SqlStatementKind::Unknown
                        }
                    }
                    "INSERT" | "UPDATE" | "DELETE" => SqlStatementKind::Write,
                    "COPY" => copy_statement_kind(sql, i),
                    "SEARCH" => {
                        if peek_next_keyword(sql, i) == "REFRESH" {
                            SqlStatementKind::Write
                        } else {
                            SqlStatementKind::Read
                        }
                    }
                    "CREATE" | "DROP" | "ALTER" | "TRUNCATE" => SqlStatementKind::Ddl,
                    _ => SqlStatementKind::Unknown,
                });
            } else {
                kinds.push(SqlStatementKind::Unknown);
                i += 1;
            }
            at_start = false;
            continue;
        }
        i += 1;
    }
    Ok(kinds)
}

fn skip_copy_ws_comments(bytes: &[u8], mut i: usize) -> usize {
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        return i;
    }
}

fn skip_copy_parens(bytes: &[u8], mut i: usize) -> usize {
    if i >= bytes.len() || bytes[i] != b'(' {
        return i;
    }
    let mut depth = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            let quote = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        match b {
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    i
}

fn skip_copy_ident(bytes: &[u8], mut i: usize) -> usize {
    if i < bytes.len() && bytes[i] == b'"' {
        i += 1;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i += 1;
        }
        return i;
    }
    while i < bytes.len()
        && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
    {
        i += 1;
    }
    i
}

fn copy_statement_kind(sql: &str, start: usize) -> SqlStatementKind {
    let bytes = sql.as_bytes();
    let mut i = skip_copy_ws_comments(bytes, start);
    if i < bytes.len() && bytes[i] == b'(' {
        i = skip_copy_parens(bytes, i);
    } else {
        i = skip_copy_ident(bytes, i);
        loop {
            let j = skip_copy_ws_comments(bytes, i);
            if j < bytes.len() && bytes[j] == b'.' {
                i = skip_copy_ident(bytes, skip_copy_ws_comments(bytes, j + 1));
            } else {
                i = j;
                break;
            }
        }
        i = skip_copy_ws_comments(bytes, i);
        if i < bytes.len() && bytes[i] == b'(' {
            i = skip_copy_parens(bytes, i);
        }
    }
    i = skip_copy_ws_comments(bytes, i);
    let start = i;
    while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
        i += 1;
    }
    match sql[start..i].to_ascii_uppercase().as_str() {
        "TO" => SqlStatementKind::Read,
        "FROM" => SqlStatementKind::Write,
        _ => SqlStatementKind::Unknown,
    }
}

/// Rejects every statement that can mutate storage or schema. Used by read-only
/// HA standbys; only SELECT/WITH/SHOW/EXPLAIN, transaction control, and SET TRANSACTION
/// are accepted. Fail-closed on lexing errors.
pub fn check_sql_read_only(sql: &str) -> Result<(), String> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut at_start = true;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            continue;
        }
        if b == b';' {
            at_start = true;
            i += 1;
            continue;
        }
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated string literal".to_string());
            }
            if at_start {
                return Err("read-only standby rejects this statement".to_string());
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i >= bytes.len() {
                return Err("unterminated quoted identifier".to_string());
            }
            i += 1;
            if at_start {
                return Err("read-only standby rejects this statement".to_string());
            }
            continue;
        }
        if at_start {
            if !(b.is_ascii_alphabetic() || b == b'_') {
                return Err("read-only standby rejects this statement".to_string());
            }
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
            {
                i += 1;
            }
            let keyword = sql[start..i].to_ascii_uppercase();
            let allowed = match keyword.as_str() {
                "SELECT" | "WITH" | "SHOW" | "EXPLAIN" | "BEGIN" | "START" | "COMMIT"
                | "ROLLBACK" | "SAVEPOINT" | "RELEASE" => true,
                "SET" => peek_next_keyword(sql, i) == "TRANSACTION",
                _ => false,
            };
            if !allowed {
                return Err(format!(
                    "read-only standby rejects {} statements",
                    keyword
                ));
            }
            at_start = false;
            continue;
        }
        i += 1;
    }
    Ok(())
}

/// Authorizes every statement in `sql` against `role`. Returns an error message when denied.
pub fn check_sql_permission(role: PgRole, sql: &str) -> Result<(), String> {
    let kinds = statement_kinds(sql)?;
    for kind in kinds {
        match (role, kind) {
            (_, SqlStatementKind::Read) => {}
            (PgRole::ReadOnly, SqlStatementKind::Write) => {
                return Err(format!(
                    "permission denied: role {} cannot execute write statements",
                    role.as_str()
                ));
            }
            (PgRole::ReadWrite, SqlStatementKind::Write) => {}
            (PgRole::Admin, SqlStatementKind::Write) => {}
            (PgRole::Admin, SqlStatementKind::Ddl) => {}
            (_, SqlStatementKind::Ddl) => {
                return Err(format!(
                    "permission denied: role {} cannot execute DDL statements",
                    role.as_str()
                ));
            }
            (PgRole::Admin, SqlStatementKind::Unknown) => {}
            (_, SqlStatementKind::Unknown) => {
                return Err(format!(
                    "permission denied: role {} cannot execute this statement",
                    role.as_str()
                ));
            }
        }
    }
    Ok(())
}

/// Default failed-login limit per username within the failure window.
pub const DEFAULT_AUTH_MAX_FAILURES: usize = 10;
/// Default sliding window for counting failed logins (seconds).
pub const DEFAULT_AUTH_FAILURE_WINDOW_SECS: u64 = 300;
/// Default lockout/backoff duration after exceeding the failure limit (seconds).
pub const DEFAULT_AUTH_LOCKOUT_SECS: u64 = 30;

#[derive(Debug, Clone, Copy)]
struct AuthFailureState {
    window_start: u64,
    failures: u32,
    locked_until: u64,
}

/// Per-username failed-login limiter/lockout shared across PGWire connections.
/// Uses `BTreeMap` and is bounded to avoid unbounded memory growth from username
/// spraying. `max_failures == 0` disables limiting.
#[derive(Debug)]
pub struct AuthRateLimiter {
    max_failures: usize,
    window_secs: u64,
    lockout_secs: u64,
    state: Mutex<BTreeMap<String, AuthFailureState>>,
}

impl AuthRateLimiter {
    pub fn new(max_failures: usize, window_secs: u64, lockout_secs: u64) -> Self {
        Self {
            max_failures,
            window_secs: window_secs.max(1),
            lockout_secs: lockout_secs.max(1),
            state: Mutex::new(BTreeMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, AuthFailureState>> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Returns remaining lockout seconds when `user` is currently throttled.
    pub fn retry_after(&self, user: &str, now: u64) -> Option<u64> {
        if self.max_failures == 0 {
            return None;
        }
        let mut state = self.lock();
        let Some(entry) = state.get(user) else {
            return None;
        };
        if entry.locked_until > now {
            return Some(entry.locked_until.saturating_sub(now));
        }
        if now.saturating_sub(entry.window_start) >= self.window_secs {
            state.remove(user);
        }
        None
    }

    /// Records one failed attempt; returns `Some(lockout_secs)` when this failure
    /// triggers a new lockout.
    pub fn record_failure(&self, user: &str, now: u64) -> Option<u64> {
        if self.max_failures == 0 {
            return None;
        }
        let mut state = self.lock();
        if state.len() >= 4096 && !state.contains_key(user) {
            state.retain(|_, entry| {
                entry.locked_until > now
                    || now.saturating_sub(entry.window_start) < self.window_secs
            });
            if state.len() >= 4096 {
                state.clear();
            }
        }
        let entry = state
            .entry(user.to_string())
            .or_insert(AuthFailureState {
                window_start: now,
                failures: 0,
                locked_until: 0,
            });
        if entry.locked_until > now {
            return Some(entry.locked_until.saturating_sub(now));
        }
        if entry.failures == 0 || now.saturating_sub(entry.window_start) >= self.window_secs {
            entry.window_start = now;
            entry.failures = 0;
        }
        entry.failures = entry.failures.saturating_add(1);
        if entry.failures as usize >= self.max_failures {
            entry.failures = 0;
            entry.window_start = now;
            entry.locked_until = now.saturating_add(self.lockout_secs);
            Some(self.lockout_secs)
        } else {
            None
        }
    }

    /// Clears failure counters after a successful authentication.
    pub fn record_success(&self, user: &str) {
        if self.max_failures == 0 {
            return;
        }
        self.lock().remove(user);
    }
}

/// Server authentication/TLS configuration. The default is the legacy unauthenticated
/// plaintext mode so existing callers of `PgServer::bind` remain compatible.
#[derive(Clone)]
pub struct PgServerConfig {
    pub auth: Option<PgAuthConfig>,
    pub tls: Option<Arc<ServerConfig>>,
    pub require_tls: bool,
    /// Optional rustls server configuration for the admin HTTP listener (HTTPS when set).
    pub admin_tls: Option<Arc<ServerConfig>>,
    /// Per-user equality row-level security filters (table -> column = value).
    pub row_policies: BTreeMap<String, Vec<RowFilter>>,
    /// Scoped API keys and tenant tokens (shared across server connections).
    pub api_keys: Arc<ApiKeyStore>,
    /// Deterministic query/rows/bytes quota registry.
    pub quotas: Arc<QuotaRegistry>,
    /// Claim-injected equality row policies keyed by claim name (e.g. `tenant`).
    pub claim_policies: BTreeMap<String, Vec<ClaimRowPolicy>>,
    /// Simple tenant isolation: table name (case-insensitive) -> tenant column.
    pub tenant_policies: BTreeMap<String, String>,
    /// Optional legacy full-access bearer token required for the admin HTTP surface.
    pub admin_token: Option<String>,
    /// Optional scoped admin HTTP bearer tokens (checked alongside `admin_token`).
    pub admin_tokens: Vec<crate::AdminTokenEntry>,
    /// Static JWT/OIDC-style bearer token validation configuration.
    pub jwt: Option<JwtConfig>,
    /// Optional pluggable password authenticator (LDAP simple bind or static test backend).
    pub authenticator: Option<Arc<dyn PasswordAuthenticator>>,
    /// Service-level QoS (concurrency, per-query caps, timeout, cancellation) registry.
    pub qos: Arc<QosRegistry>,
    /// Service class used when a session has no `service_class` claim.
    pub default_service_class: ServiceClass,
    /// Optional durable API-key state file (rewritten atomically on create/revoke).
    pub api_keys_file: Option<PathBuf>,
    /// Optional durable audit JSONL file (appended durably per record).
    pub audit_file: Option<PathBuf>,
    /// Optional cap on retained in-memory audit records (newest records kept;
    /// durable `audit_file` append history is never truncated).
    pub audit_max_entries: Option<usize>,
    /// Optional durable quota state file (persisted on admin reset/flush/shutdown).
    pub quota_file: Option<PathBuf>,
    /// Optional durable metrics snapshot file (persisted on flush/shutdown).
    pub metrics_file: Option<PathBuf>,
    /// Optional cap on concurrently active client connections.
    pub max_connections: Option<usize>,
    /// Optional cap on queued pending queries waiting for the group committer
    /// (`None` uses `DEFAULT_MAX_PENDING_QUERIES`).
    pub max_pending_queries: Option<usize>,
    /// Optional socket read timeout applied to accepted connections.
    pub read_timeout: Option<Duration>,
    /// Optional socket write timeout applied to accepted connections.
    pub write_timeout: Option<Duration>,
    /// Optional idle timeout between client messages (combined with `read_timeout`).
    pub idle_timeout: Option<Duration>,
    /// Maximum time to drain active handlers on graceful shutdown (default 5s).
    pub shutdown_grace: Option<Duration>,
    /// Failed-login limit per username within `auth_failure_window_secs` (0 disables).
    pub auth_max_failures: usize,
    /// Sliding window in seconds for counting failed logins.
    pub auth_failure_window_secs: u64,
    /// Lockout/backoff seconds after `auth_max_failures` consecutive failures.
    pub auth_lockout_secs: u64,
    /// Optional periodic interval for persisting dirty operational state while serving;
    /// `None` or zero disables automatic background flushes.
    pub state_flush_interval: Option<Duration>,
    /// Optional online backup repository/encryption/source configuration.
    pub online_backup: Option<crate::OnlineBackupConfig>,
    /// Optional durable online-backup job history file (overrides/attaches to online_backup).
    pub online_backup_jobs_file: Option<PathBuf>,
    /// Optional synchronous HA replication hook; when set, mutating SQL groups
    /// must be durably replicated before results are acknowledged.
    pub ha_hook: Option<Arc<dyn crate::HaReplicationHook>>,
    /// Optional graph SQL hook; when set, graph SQL statements are dispatched to the
    /// graph backend (and fail closed in the hook when the graph capability is disabled).
    pub graph_hook: Option<Arc<dyn crate::GraphSqlHook>>,
    /// Reject every SQL statement that can mutate storage or schema (standby mode).
    pub read_only: bool,
}

impl Default for PgServerConfig {
    fn default() -> Self {
        Self {
            auth: None,
            tls: None,
            require_tls: false,
            admin_tls: None,
            row_policies: BTreeMap::new(),
            api_keys: Arc::new(ApiKeyStore::new()),
            quotas: Arc::new(QuotaRegistry::new()),
            claim_policies: BTreeMap::new(),
            tenant_policies: BTreeMap::new(),
            admin_token: None,
            admin_tokens: Vec::new(),
            jwt: None,
            authenticator: None,
            qos: Arc::new(QosRegistry::new()),
            default_service_class: ServiceClass::default(),
            api_keys_file: None,
            audit_file: None,
            audit_max_entries: None,
            quota_file: None,
            metrics_file: None,
            max_connections: None,
            max_pending_queries: None,
            read_timeout: None,
            write_timeout: None,
            idle_timeout: None,
            shutdown_grace: None,
            auth_max_failures: DEFAULT_AUTH_MAX_FAILURES,
            auth_failure_window_secs: DEFAULT_AUTH_FAILURE_WINDOW_SECS,
            auth_lockout_secs: DEFAULT_AUTH_LOCKOUT_SECS,
            state_flush_interval: None,
            online_backup: None,
            online_backup_jobs_file: None,
            ha_hook: None,
            graph_hook: None,
            read_only: false,
        }
    }
}

impl PgServerConfig {
    /// Adds an equality row filter for `user` on `table.column = value`.
    pub fn with_row_policy(
        mut self,
        user: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
        value: Value,
    ) -> Self {
        self.add_row_policy(user, table, column, value);
        self
    }

    pub fn add_row_policy(
        &mut self,
        user: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
        value: Value,
    ) {
        self.row_policies
            .entry(user.into())
            .or_default()
            .push(RowFilter {
                table: table.into().to_ascii_lowercase(),
                column: column.into().to_ascii_lowercase(),
                value,
            });
    }

    /// Injects `table.column = <claim value>` for authenticated sessions carrying `claim`.
    pub fn with_claim_row_policy(
        mut self,
        claim: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
    ) -> Self {
        self.claim_policies
            .entry(claim.into())
            .or_default()
            .push(ClaimRowPolicy {
                table: table.into().to_ascii_lowercase(),
                column: column.into().to_ascii_lowercase(),
            });
        self
    }

    /// Enables strict tenant isolation on `table.column`; sessions without a tenant claim
    /// are denied access to the table.
    pub fn with_tenant_policy(
        mut self,
        table: impl Into<String>,
        column: impl Into<String>,
    ) -> Self {
        let table = table.into().to_ascii_lowercase();
        let column = column.into().to_ascii_lowercase();
        self.tenant_policies.insert(table, column);
        self
    }

    pub fn with_quota(self, subject: impl AsRef<str>, limits: QuotaLimits) -> Self {
        self.quotas.set_subject_limit(subject.as_ref(), limits);
        self
    }

    pub fn with_tenant_quota(self, tenant: impl AsRef<str>, limits: QuotaLimits) -> Self {
        self.quotas.set_tenant_limit(tenant.as_ref(), limits);
        self
    }

    pub fn with_role_quota(self, role: PgRole, limits: QuotaLimits) -> Self {
        self.quotas.set_role_limit(role.as_str(), limits);
        self
    }

    /// Loads PEM cert/key into a rustls server configuration for the admin HTTP listener.
    pub fn with_admin_tls(mut self, cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Self> {
        self.admin_tls = Some(load_tls_config(cert_pem, key_pem)?);
        Ok(self)
    }

    /// Sets a prebuilt rustls server configuration for the admin HTTP listener.
    pub fn with_admin_tls_config(mut self, tls: Arc<ServerConfig>) -> Self {
        self.admin_tls = Some(tls);
        self
    }

    pub fn with_admin_token(mut self, token: impl Into<String>) -> Self {
        self.admin_token = Some(token.into());
        self
    }

    /// Adds a scoped admin HTTP bearer token (full access remains in `with_admin_token`).
    pub fn with_admin_token_scoped(
        mut self,
        token: impl Into<String>,
        scopes: crate::AdminScopes,
    ) -> Self {
        self.admin_tokens
            .push(crate::AdminTokenEntry::new(token, scopes));
        self
    }

    /// Adds a prebuilt scoped admin token entry with an explicit label.
    pub fn with_admin_token_entry(mut self, entry: crate::AdminTokenEntry) -> Self {
        self.admin_tokens.push(entry);
        self
    }

    pub fn with_jwt(mut self, jwt: JwtConfig) -> Self {
        self.jwt = Some(jwt);
        self
    }

    pub fn with_authenticator(mut self, authenticator: Arc<dyn PasswordAuthenticator>) -> Self {
        self.authenticator = Some(authenticator);
        self
    }

    pub fn with_default_service_class(mut self, class: ServiceClass) -> Self {
        self.default_service_class = class;
        self
    }

    pub fn with_qos_tenant(self, tenant: impl AsRef<str>, limits: QosLimits) -> Self {
        self.qos.set_tenant_limits(tenant.as_ref(), limits);
        self
    }

    pub fn with_qos_subject(self, subject: impl AsRef<str>, limits: QosLimits) -> Self {
        self.qos.set_subject_limits(subject.as_ref(), limits);
        self
    }

    pub fn with_qos_class(self, class: ServiceClass, limits: QosLimits) -> Self {
        self.qos.set_class_limits(class, limits);
        self
    }

    /// Configures durable API-key persistence. Existing files are loaded eagerly when valid;
    /// a corrupt file is left untouched so `PgServer::bind_with_config` fails closed.
    pub fn with_api_keys_file(mut self, path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        self.api_keys_file = Some(path.clone());
        match ApiKeyStore::load_file(&path) {
            Ok(store) => self.api_keys = Arc::new(store),
            Err(_) if !path.exists() => {
                self.api_keys.set_persist_path(&path);
            }
            Err(_) => {}
        }
        self
    }

    pub fn with_audit_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.audit_file = Some(path.into());
        self
    }

    /// Bounds the in-memory audit trail ring to the newest `max_entries` records.
    /// A configured `audit_file` still appends and retains every durable record.
    pub fn with_audit_max_entries(mut self, max_entries: usize) -> Self {
        self.audit_max_entries = Some(max_entries);
        self
    }

    pub fn with_quota_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.quota_file = Some(path.into());
        self
    }

    pub fn with_metrics_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.metrics_file = Some(path.into());
        self
    }

    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = Some(max_connections);
        self
    }

    /// Caps queued pending queries waiting for group commit; excess queries fail
    /// fast with SQLSTATE `53300` (query queue full).
    pub fn with_max_pending_queries(mut self, max_pending_queries: usize) -> Self {
        self.max_pending_queries = Some(max_pending_queries);
        self
    }

    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = Some(timeout);
        self
    }

    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = Some(timeout);
        self
    }

    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = Some(timeout);
        self
    }

    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = Some(grace);
        self
    }

    /// Configures failed-login limiting (`max_failures == 0` disables it).
    pub fn with_auth_rate_limit(
        mut self,
        max_failures: usize,
        window_secs: u64,
        lockout_secs: u64,
    ) -> Self {
        self.auth_max_failures = max_failures;
        self.auth_failure_window_secs = window_secs;
        self.auth_lockout_secs = lockout_secs;
        self
    }

    /// Persists dirty operational state (quota/metrics snapshots) every `interval`
    /// while serving. Zero disables periodic flushes.
    pub fn with_state_flush_interval(mut self, interval: Duration) -> Self {
        self.state_flush_interval = Some(interval);
        self
    }

    /// Attaches a synchronous HA replication hook for mutating SQL commits.
    pub fn with_ha_hook(mut self, hook: Arc<dyn crate::HaReplicationHook>) -> Self {
        self.ha_hook = Some(hook);
        self
    }

    /// Enforces read-only standby semantics for every SQL statement.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn with_graph_hook(mut self, hook: Arc<dyn crate::GraphSqlHook>) -> Self {
        self.graph_hook = Some(hook);
        self
    }

    pub fn with_online_backup(mut self, mut backup: crate::OnlineBackupConfig) -> Self {
        if backup.jobs_file.is_none() {
            backup.jobs_file = self.online_backup_jobs_file.clone();
        }
        self.online_backup = Some(backup);
        self
    }

    /// Convenience builder: enable online backups rooted at `repo_dir` with defaults
    /// (prefix `axion`, full backups, no encryption).
    pub fn with_online_backup_repo(mut self, repo_dir: impl Into<PathBuf>) -> Self {
        let mut backup = crate::OnlineBackupConfig::new(repo_dir);
        backup.jobs_file = self.online_backup_jobs_file.clone();
        self.online_backup = Some(backup);
        self
    }

    /// Sets the durable background online-backup job history file. Existing/corrupt files
    /// are validated and loaded at bind (corrupt files fail bind closed); mutations are
    /// persisted atomically with mode `0600` on Unix.
    pub fn with_online_backup_jobs_file(mut self, path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        self.online_backup_jobs_file = Some(path.clone());
        if let Some(backup) = &mut self.online_backup {
            backup.jobs_file = Some(path);
        }
        self
    }

    /// True when SCRAM, API keys, JWT bearer tokens, or a password authenticator are configured.
    pub fn auth_required(&self) -> bool {
        self.auth.is_some()
            || !self.api_keys.is_empty()
            || self.jwt.is_some()
            || self.authenticator.is_some()
    }

    /// Resolves all RLS equality filters for `session` and validates tenant policies
    /// against the tables referenced by `sql`.
    pub fn resolve_row_filters(
        &self,
        session: &PgSession,
        sql: &str,
    ) -> Result<Vec<RowFilter>, String> {
        if self.row_policies.is_empty()
            && self.claim_policies.is_empty()
            && self.tenant_policies.is_empty()
        {
            return Ok(Vec::new());
        }
        // SQL identifiers are normalized to ASCII lowercase; normalize configured
        // policy table/column names the same way so filters can never be silently missed.
        let mut filters: Vec<RowFilter> = self
            .row_policies
            .get(&session.user)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|mut filter| {
                filter.table = filter.table.to_ascii_lowercase();
                filter.column = filter.column.to_ascii_lowercase();
                filter
            })
            .collect();
        for (claim, policies) in &self.claim_policies {
            let Some(value) = session.claims.get(claim) else {
                continue;
            };
            for policy in policies {
                let filter = RowFilter {
                    table: policy.table.to_ascii_lowercase(),
                    column: policy.column.to_ascii_lowercase(),
                    value: Value::Text(value.clone()),
                };
                if !filters.contains(&filter) {
                    filters.push(filter);
                }
            }
        }
        if !self.tenant_policies.is_empty() {
            let tenant = session
                .tenant
                .clone()
                .or_else(|| session.claims.get("tenant").cloned());
            // Tenantless admin sessions manage schema and bypass tenant row filters.
            let bypass = session.role == PgRole::Admin && tenant.is_none();
            if !bypass {
                let tokens = tokenize_sql(sql)?;
                let search_query = ident_at(&tokens, 0) == Some("search");
                let tables = extract_table_refs(sql)?;
                if let Some(tenant) = &tenant {
                    // Install tenant filters for every protected table so indirect
                    // SQL (views, materialized views, SEARCH indexes) cannot miss one.
                    for (table, column) in &self.tenant_policies {
                        let filter = RowFilter {
                            table: table.to_ascii_lowercase(),
                            column: column.to_ascii_lowercase(),
                            value: Value::Text(tenant.clone()),
                        };
                        if !filters.contains(&filter) {
                            filters.push(filter);
                        }
                    }
                } else {
                    for referenced in &tables {
                        if let Some((table, _)) = self
                            .tenant_policies
                            .iter()
                            .find(|(table, _)| table.eq_ignore_ascii_case(referenced))
                        {
                            return Err(format!(
                                "permission denied: tenant claim required for table \"{table}\""
                            ));
                        }
                    }
                    if search_query {
                        return Err(
                            "permission denied: tenant claim required for search queries"
                                .to_string(),
                        );
                    }
                    // Fail closed for indirect reads (views and SHOW CHANGES): a Null
                    // equality filter denies every non-null row for protected tables.
                    for (table, column) in &self.tenant_policies {
                        let filter = RowFilter {
                            table: table.to_ascii_lowercase(),
                            column: column.to_ascii_lowercase(),
                            value: Value::Null,
                        };
                        if !filters.contains(&filter) {
                            filters.push(filter);
                        }
                    }
                }
            }
        }
        Ok(filters)
    }
}

impl std::fmt::Debug for PgServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgServerConfig")
            .field("auth_required", &self.auth_required())
            .field("tls_enabled", &self.tls.is_some())
            .field("admin_tls_enabled", &self.admin_tls.is_some())
            .field("require_tls", &self.require_tls)
            .field("row_policy_users", &self.row_policies.len())
            .field("api_keys", &self.api_keys.len())
            .field("quotas_configured", &!self.quotas.snapshot().is_empty())
            .field("tenant_policies", &self.tenant_policies.len())
            .field("jwt_enabled", &self.jwt.is_some())
            .field(
                "authenticator",
                &self.authenticator.as_ref().map(|a| a.method()),
            )
            .field("default_service_class", &self.default_service_class)
            .field("api_keys_file", &self.api_keys_file.is_some())
            .field("audit_file", &self.audit_file.is_some())
            .field("quota_file", &self.quota_file.is_some())
            .field("metrics_file", &self.metrics_file.is_some())
            .field("max_connections", &self.max_connections)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("shutdown_grace", &self.shutdown_grace)
            .field("auth_max_failures", &self.auth_max_failures)
            .field("auth_failure_window_secs", &self.auth_failure_window_secs)
            .field("auth_lockout_secs", &self.auth_lockout_secs)
            .field("state_flush_interval", &self.state_flush_interval)
            .field("online_backup", &self.online_backup)
            .field("online_backup_jobs_file", &self.online_backup_jobs_file.is_some())
            .field("ha_hook", &self.ha_hook.is_some())
            .field("graph_hook", &self.graph_hook.is_some())
            .field("read_only", &self.read_only)
            .finish()
    }
}

/// Loads a PEM certificate chain and private key into a rustls server configuration.
#[allow(deprecated)]
pub fn load_tls_config(cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Arc<ServerConfig>> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &cert_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidData, format!("invalid cert PEM: {e}"))
        })?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no certificates found in PEM",
        ));
    }
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &key_pem[..])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid key PEM: {e}")))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key found in PEM"))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Arc::new(config))
}

/// Builds a rustls client configuration trusting the supplied PEM root certificate(s).
#[allow(deprecated)]
pub fn load_client_tls_config(root_cert_pem: &[u8]) -> io::Result<Arc<ClientConfig>> {
    build_client_tls_config(root_cert_pem, None)
}

/// Builds a rustls client configuration trusting the supplied PEM CA root(s) and
/// presenting a PEM client certificate chain + private key (mTLS).
#[allow(deprecated)]
pub fn load_client_tls_config_with_identity(
    root_cert_pem: &[u8],
    client_cert_pem: &[u8],
    client_key_pem: &[u8],
) -> io::Result<Arc<ClientConfig>> {
    build_client_tls_config(root_cert_pem, Some((client_cert_pem, client_key_pem)))
}

/// Loads system CA roots from `SSL_CERT_FILE` when set, otherwise the standard
/// `/etc/ssl/certs/ca-certificates.crt` bundle, and builds a rustls client config.
pub fn load_system_client_tls_config() -> io::Result<Arc<ClientConfig>> {
    load_system_client_tls_config_with_identity(None)
}

/// Like `load_system_client_tls_config`, optionally presenting a PEM client
/// certificate chain + private key.
pub fn load_system_client_tls_config_with_identity(
    identity: Option<(&[u8], &[u8])>,
) -> io::Result<Arc<ClientConfig>> {
    let path = std::env::var_os("SSL_CERT_FILE")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/etc/ssl/certs/ca-certificates.crt"));
    let pem = fs::read(&path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("read system CA bundle {}: {e}", path.display()),
        )
    })?;
    let root_pem = std::str::from_utf8(&pem).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("system CA bundle {} is not UTF-8 PEM", path.display()),
        )
    })?;
    match identity {
        Some((cert_pem, key_pem)) => {
            build_client_tls_config(root_pem.as_bytes(), Some((cert_pem, key_pem)))
        }
        None => build_client_tls_config(root_pem.as_bytes(), None),
    }
}

#[allow(deprecated)]
fn build_client_tls_config(
    root_cert_pem: &[u8],
    identity: Option<(&[u8], &[u8])>,
) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &root_cert_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidData, format!("invalid root PEM: {e}"))
        })?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no root certificates found in PEM",
        ));
    }
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .with_root_certificates(roots);
    let config = if let Some((client_cert_pem, client_key_pem)) = identity {
        let client_certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut &client_cert_pem[..])
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid client cert PEM: {e}"),
                    )
                })?;
        if client_certs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "no client certificates found in PEM",
            ));
        }
        let client_key: PrivateKeyDer<'static> =
            rustls_pemfile::private_key(&mut &client_key_pem[..])
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid client key PEM: {e}"),
                    )
                })?
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "no client private key found in PEM",
                    )
                })?;
        builder
            .with_client_auth_cert(client_certs, client_key)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
    } else {
        builder.with_no_client_auth()
    };
    Ok(Arc::new(config))
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let digest = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&key, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let iterations = NonZeroU32::new(iterations.max(1)).expect("iterations >= 1");
    let mut out = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        salt,
        password,
        &mut out,
    );
    out
}

fn random_bytes(len: usize) -> Result<Vec<u8>, String> {
    let rng = SystemRandom::new();
    let mut bytes = vec![0u8; len];
    rng.fill(&mut bytes)
        .map_err(|_| "failed to obtain OS randomness".to_string())?;
    Ok(bytes)
}

fn random_nonce() -> Result<String, String> {
    Ok(URL_SAFE_NO_PAD.encode(random_bytes(18)?))
}

pub fn generate_scram_nonce() -> Result<String, String> {
    random_nonce()
}

fn escape_username(name: &str) -> String {
    name.replace('=', "=3D").replace(',', "=2C")
}

fn unescape_username(name: &str) -> Result<String, String> {
    let bytes = name.as_bytes();
    let mut out = String::with_capacity(name.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'=' {
            if i + 2 >= bytes.len() {
                return Err("invalid SCRAM username escape".to_string());
            }
            match &name[i + 1..i + 3] {
                "3D" => {
                    out.push('=');
                    i += 3;
                }
                "2C" => {
                    out.push(',');
                    i += 3;
                }
                _ => return Err("invalid SCRAM username escape".to_string()),
            }
        } else if bytes[i] == b',' {
            return Err("unescaped comma in SCRAM username".to_string());
        } else {
            let ch = name[i..]
                .chars()
                .next()
                .ok_or("invalid UTF-8 in username")?;
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Ok(out)
}

fn parse_scram_attrs(input: &str) -> Result<BTreeMap<&str, &str>, String> {
    let mut attrs = BTreeMap::new();
    for part in input.split(',') {
        if part.is_empty() {
            return Err("empty SCRAM attribute".to_string());
        }
        let (name, value) = part
            .split_once('=')
            .ok_or_else(|| "malformed SCRAM attribute".to_string())?;
        if name.is_empty() || attrs.contains_key(name) {
            return Err("duplicate or empty SCRAM attribute".to_string());
        }
        attrs.insert(name, value);
    }
    Ok(attrs)
}

/// Client-first SCRAM message pieces: `(full_message, client_first_bare)`.
pub fn scram_client_first(username: &str, client_nonce: &str) -> Result<(String, String), String> {
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return Err("invalid SCRAM client nonce".to_string());
    }
    let bare = format!("n={},r={}", escape_username(username), client_nonce);
    Ok((format!("n,,{bare}"), bare))
}

pub struct ScramClientFinish {
    pub client_final: String,
    pub expected_server_final: String,
}

/// Client final message and the expected server-final `v=...` value.
pub fn scram_client_final(
    password: &str,
    client_first_bare: &str,
    server_first: &str,
) -> Result<ScramClientFinish, String> {
    scram_client_final_with_binding(password, client_first_bare, server_first, "biws")
}

fn scram_client_final_with_binding(
    password: &str,
    client_first_bare: &str,
    server_first: &str,
    c_b64: &str,
) -> Result<ScramClientFinish, String> {
    let cf = parse_scram_attrs(client_first_bare)?;
    let client_nonce = cf
        .get("r")
        .copied()
        .ok_or_else(|| "client-first missing nonce".to_string())?;
    let sf = parse_scram_attrs(server_first)?;
    let combined_nonce = sf
        .get("r")
        .copied()
        .ok_or_else(|| "server-first missing nonce".to_string())?;
    if !combined_nonce.starts_with(client_nonce) || combined_nonce.len() <= client_nonce.len() {
        return Err("server nonce does not extend client nonce".to_string());
    }
    let salt_b64 = sf
        .get("s")
        .copied()
        .ok_or_else(|| "server-first missing salt".to_string())?;
    let salt = STANDARD
        .decode(salt_b64)
        .map_err(|_| "invalid server salt encoding".to_string())?;
    let iterations = sf
        .get("i")
        .copied()
        .ok_or_else(|| "server-first missing iterations".to_string())?
        .parse::<u32>()
        .map_err(|_| "invalid server iterations".to_string())?;
    if iterations == 0 {
        return Err("server iterations must be positive".to_string());
    }

    let salted = pbkdf2_sha256(password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let client_final_without_proof = format!("c={c_b64},r={combined_nonce}");
    let auth_message = format!("{client_first_bare},{server_first},{client_final_without_proof}");
    let client_signature = hmac_sha256(&stored_key, auth_message.as_bytes());
    let mut proof = [0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_signature[i];
    }
    let client_final = format!("{client_final_without_proof},p={}", STANDARD.encode(proof));
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_signature = hmac_sha256(&server_key, auth_message.as_bytes());
    let expected_server_final = format!("v={}", STANDARD.encode(server_signature));
    Ok(ScramClientFinish {
        client_final,
        expected_server_final,
    })
}

pub fn scram_verify_server_final(
    expected_server_final: &str,
    actual_server_final: &str,
) -> Result<(), String> {
    let attrs = parse_scram_attrs(actual_server_final)?;
    if attrs.contains_key("e") {
        return Err("server reported SCRAM failure".to_string());
    }
    let actual = attrs
        .get("v")
        .copied()
        .ok_or_else(|| "server-final missing verifier".to_string())?;
    let expected = expected_server_final
        .strip_prefix("v=")
        .ok_or_else(|| "invalid expected server verifier".to_string())?;
    if expected.as_bytes().ct_eq(actual.as_bytes()).into() {
        Ok(())
    } else {
        Err("server signature verification failed".to_string())
    }
}

/// Server-side SCRAM state after `client-first-message`.
pub struct ScramServerState {
    gs2_header: String,
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

impl std::fmt::Debug for ScramServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramServerState")
            .field("combined_nonce", &self.combined_nonce)
            .finish_non_exhaustive()
    }
}

/// Processes `client-first-message` and returns `(server-first-message, state)`.
pub fn scram_server_start(
    expected_user: &str,
    password: &str,
    client_first: &str,
    iterations: u32,
) -> Result<(String, ScramServerState), String> {
    let (gs2_header, client_first_bare) = if let Some(rest) = client_first.strip_prefix("n,,") {
        ("n,,", rest)
    } else if let Some(rest) = client_first.strip_prefix("y,,") {
        // libpq over TLS sends y,, (client supports channel binding; server did not offer -PLUS).
        ("y,,", rest)
    } else {
        return Err("unsupported SCRAM channel binding".to_string());
    };
    let attrs = parse_scram_attrs(client_first_bare)?;
    if attrs.contains_key("m") {
        return Err("mandatory SCRAM extensions are unsupported".to_string());
    }
    let raw_user = attrs
        .get("n")
        .copied()
        .ok_or_else(|| "client-first missing username".to_string())?;
    let supplied_user = unescape_username(raw_user)?;
    // libpq/psql sends `n=,r=...` (empty username) and relies on the startup user.
    if !supplied_user.is_empty() && supplied_user != expected_user {
        return Err("SCRAM username mismatch".to_string());
    }
    let client_nonce = attrs
        .get("r")
        .copied()
        .ok_or_else(|| "client-first missing nonce".to_string())?;
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return Err("invalid SCRAM client nonce".to_string());
    }
    let combined_nonce = format!("{client_nonce}{}", random_nonce()?);
    let salt = random_bytes(16)?;
    let iterations = iterations.max(1);
    let salted = pbkdf2_sha256(password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_first = format!(
        "r={combined_nonce},s={},i={iterations}",
        STANDARD.encode(&salt)
    );
    Ok((
        server_first.clone(),
        ScramServerState {
            gs2_header: gs2_header.to_string(),
            client_first_bare: client_first_bare.to_string(),
            server_first,
            combined_nonce,
            stored_key,
            server_key,
        },
    ))
}

impl ScramServerState {
    /// Verifies `client-final-message` and returns `server-final-message` (`v=...`).
    pub fn finish(&self, client_final: &str) -> Result<String, String> {
        let proof_marker = ",p=";
        let proof_pos = client_final
            .rfind(proof_marker)
            .ok_or_else(|| "client-final missing proof".to_string())?;
        let proof_b64 = &client_final[proof_pos + proof_marker.len()..];
        if proof_b64.contains(',') {
            return Err("SCRAM proof must be the final attribute".to_string());
        }
        let without_proof = &client_final[..proof_pos];
        let attrs = parse_scram_attrs(without_proof)?;
        let expected_c = STANDARD.encode(self.gs2_header.as_bytes());
        if attrs.get("c").copied() != Some(expected_c.as_str()) {
            return Err("unsupported SCRAM channel binding data".to_string());
        }
        if attrs.get("r").copied() != Some(self.combined_nonce.as_str()) {
            return Err("SCRAM nonce mismatch".to_string());
        }
        let proof = STANDARD
            .decode(proof_b64)
            .map_err(|_| "invalid SCRAM proof encoding".to_string())?;
        if proof.len() != 32 {
            return Err("invalid SCRAM proof length".to_string());
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );
        let client_signature = hmac_sha256(&self.stored_key, auth_message.as_bytes());
        let mut recovered_key = [0u8; 32];
        for i in 0..32 {
            recovered_key[i] = proof[i] ^ client_signature[i];
        }
        let recovered_hash = sha256(&recovered_key);
        if !bool::from(recovered_hash.ct_eq(&self.stored_key)) {
            return Err("SCRAM proof verification failed".to_string());
        }
        let server_signature = hmac_sha256(&self.server_key, auth_message.as_bytes());
        Ok(format!("v={}", STANDARD.encode(server_signature)))
    }
}

/// A claim-injected RLS equality policy (`table.column = session.claims[claim]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimRowPolicy {
    pub table: String,
    pub column: String,
}

/// Public metadata for an API key. Secrets and salted hashes are never included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKeyMetadata {
    pub id: String,
    pub user: String,
    pub role: PgRole,
    pub tenant: Option<String>,
    pub claims: BTreeMap<String, String>,
    /// Empty means unrestricted; entries support exact names, `*`, or `prefix*`.
    pub tables: Vec<String>,
    /// Empty means unrestricted; entries support exact names, `*`, or `prefix*`.
    pub indexes: Vec<String>,
    pub created_at: u64,
    pub expires_at: Option<u64>,
    pub revoked: bool,
}

impl ApiKeyMetadata {
    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"id\":\"");
        json_escape_into(&mut out, &self.id);
        out.push_str("\",\"user\":\"");
        json_escape_into(&mut out, &self.user);
        out.push_str("\",\"role\":\"");
        out.push_str(self.role.as_str());
        out.push_str("\",\"tenant\":");
        match &self.tenant {
            Some(tenant) => {
                out.push('"');
                json_escape_into(&mut out, tenant);
                out.push('"');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"claims\":{");
        for (idx, (k, v)) in self.claims.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, k);
            out.push_str("\":\"");
            json_escape_into(&mut out, v);
            out.push('"');
        }
        out.push_str("},\"tables\":[");
        for (idx, table) in self.tables.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, table);
            out.push('"');
        }
        out.push_str("],\"indexes\":[");
        for (idx, index) in self.indexes.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, index);
            out.push('"');
        }
        out.push_str("],\"created_at\":");
        out.push_str(&self.created_at.to_string());
        out.push_str(",\"expires_at\":");
        match self.expires_at {
            Some(ts) => out.push_str(&ts.to_string()),
            None => out.push_str("null"),
        }
        out.push_str(",\"revoked\":");
        out.push_str(if self.revoked { "true" } else { "false" });
        out.push('}');
        out
    }
}

/// Specification used to mint a new scoped API key.
#[derive(Debug, Clone)]
pub struct ApiKeySpec {
    pub id: Option<String>,
    pub user: String,
    pub role: PgRole,
    pub tenant: Option<String>,
    pub claims: BTreeMap<String, String>,
    pub tables: Vec<String>,
    pub indexes: Vec<String>,
    pub created_at: u64,
    pub expires_at: Option<u64>,
}

impl ApiKeySpec {
    pub fn new(user: impl Into<String>, role: PgRole) -> Self {
        Self {
            id: None,
            user: user.into(),
            role,
            tenant: None,
            claims: BTreeMap::new(),
            tables: Vec::new(),
            indexes: Vec::new(),
            created_at: 0,
            expires_at: None,
        }
    }

    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn with_claim(mut self, claim: impl Into<String>, value: impl Into<String>) -> Self {
        self.claims.insert(claim.into(), value.into());
        self
    }

    pub fn with_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tables = tables.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_indexes<I, S>(mut self, indexes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.indexes = indexes.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_created_at(mut self, created_at: u64) -> Self {
        self.created_at = created_at;
        self
    }

    pub fn with_expires_at(mut self, expires_at: u64) -> Self {
        self.expires_at = Some(expires_at);
        self
    }
}

/// Result of creating an API key. `api_key` is the only time the plaintext key is exposed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedApiKey {
    pub id: String,
    pub api_key: String,
    pub metadata: ApiKeyMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiKeyError {
    Malformed(String),
    Invalid,
    Revoked,
    Expired,
    Duplicate(String),
    Storage(String),
}

impl std::fmt::Display for ApiKeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiKeyError::Malformed(msg) => write!(f, "malformed API key: {msg}"),
            ApiKeyError::Invalid => write!(f, "invalid API key"),
            ApiKeyError::Revoked => write!(f, "API key revoked"),
            ApiKeyError::Expired => write!(f, "API key expired"),
            ApiKeyError::Duplicate(id) => write!(f, "API key id already exists: {id}"),
            ApiKeyError::Storage(msg) => write!(f, "API key storage error: {msg}"),
        }
    }
}

impl std::error::Error for ApiKeyError {}

#[derive(Clone)]
struct StoredApiKey {
    metadata: ApiKeyMetadata,
    salt: [u8; 16],
    hash: [u8; 32],
    iterations: u32,
}

impl std::fmt::Debug for StoredApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredApiKey")
            .field("id", &self.metadata.id)
            .field("revoked", &self.metadata.revoked)
            .finish_non_exhaustive()
    }
}

struct ApiKeyState {
    keys: BTreeMap<String, StoredApiKey>,
    next_id: u64,
    persist_path: Option<PathBuf>,
}

/// Thread-safe scoped API-key/tenant-token store. Keys are stored only as
/// PBKDF2-HMAC-SHA256(salt, secret) hashes; verification is constant-time.
pub struct ApiKeyStore {
    state: Mutex<ApiKeyState>,
    iterations: u32,
}

impl std::fmt::Debug for ApiKeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeyStore")
            .field("len", &self.len())
            .field("iterations", &self.iterations)
            .field("persist_path", &self.persist_path())
            .finish()
    }
}

impl Default for ApiKeyStore {
    fn default() -> Self {
        Self::new()
    }
}

fn validate_key_id(id: &str) -> Result<(), ApiKeyError> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
    {
        return Err(ApiKeyError::Malformed(
            "id must be 1..=64 chars of ASCII alphanumerics, '-' or '.'".to_string(),
        ));
    }
    Ok(())
}

fn corrupt_store(msg: impl Into<String>) -> ApiKeyError {
    ApiKeyError::Storage(format!("corrupt API key store: {}", msg.into()))
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex(text: &str, expected_len: usize) -> Result<Vec<u8>, ApiKeyError> {
    if text.len() != expected_len * 2 {
        return Err(corrupt_store("hex field has wrong length"));
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(expected_len);
    for chunk in bytes.chunks_exact(2) {
        let nibble = |b: u8| -> Option<u8> {
            match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            }
        };
        let hi = nibble(chunk[0]).ok_or_else(|| corrupt_store("invalid hex in key material"))?;
        let lo = nibble(chunk[1]).ok_or_else(|| corrupt_store("invalid hex in key material"))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn serialize_api_key_state(state: &ApiKeyState, default_iterations: u32) -> String {
    use std::fmt::Write as _;
    let mut out = String::from("{\"version\":1,\"next_id\":");
    let _ = write!(out, "{}", state.next_id);
    let _ = write!(out, ",\"iterations\":{}", default_iterations);
    out.push_str(",\"keys\":[");
    for (idx, (_, stored)) in state.keys.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let meta = &stored.metadata;
        out.push_str("{\"id\":\"");
        json_escape_into(&mut out, &meta.id);
        out.push_str("\",\"user\":\"");
        json_escape_into(&mut out, &meta.user);
        out.push_str("\",\"role\":\"");
        out.push_str(meta.role.as_str());
        out.push_str("\",\"tenant\":");
        match &meta.tenant {
            Some(tenant) => {
                out.push('"');
                json_escape_into(&mut out, tenant);
                out.push('"');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"claims\":{");
        for (claim_idx, (k, v)) in meta.claims.iter().enumerate() {
            if claim_idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, k);
            out.push_str("\":\"");
            json_escape_into(&mut out, v);
            out.push('"');
        }
        out.push_str("},\"tables\":[");
        for (table_idx, table) in meta.tables.iter().enumerate() {
            if table_idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, table);
            out.push('"');
        }
        out.push_str("],\"indexes\":[");
        for (index_idx, index) in meta.indexes.iter().enumerate() {
            if index_idx > 0 {
                out.push(',');
            }
            out.push('"');
            json_escape_into(&mut out, index);
            out.push('"');
        }
        let _ = write!(
            out,
            "],\"created_at\":{},\"expires_at\":",
            meta.created_at
        );
        match meta.expires_at {
            Some(ts) => {
                let _ = write!(out, "{}", ts);
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"revoked\":");
        out.push_str(if meta.revoked { "true" } else { "false" });
        out.push_str(",\"salt\":\"");
        out.push_str(&encode_hex(&stored.salt));
        out.push_str("\",\"hash\":\"");
        out.push_str(&encode_hex(&stored.hash));
        out.push_str("\",\"iterations\":");
        let _ = write!(out, "{}", stored.iterations);
        out.push('}');
    }
    out.push_str("]}");
    out
}

fn parse_api_key_state(text: &str, persist_path: Option<PathBuf>) -> Result<ApiKeyState, ApiKeyError> {
    let root = parse_json(text).map_err(corrupt_store)?;
    let root = root.as_object().map_err(corrupt_store)?;
    let version = root
        .get("version")
        .ok_or_else(|| corrupt_store("missing version"))
        .and_then(|v| v.as_u64().map_err(corrupt_store))?;
    if version != 1 {
        return Err(corrupt_store(format!("unsupported version {version}")));
    }
    let next_id = root
        .get("next_id")
        .ok_or_else(|| corrupt_store("missing next_id"))
        .and_then(|v| v.as_u64().map_err(corrupt_store))?;
    let iterations = root
        .get("iterations")
        .ok_or_else(|| corrupt_store("missing iterations"))
        .and_then(|v| v.as_u64().map_err(corrupt_store))?;
    let _ = u32::try_from(iterations)
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| corrupt_store("invalid default iterations"))?;
    let keys = root
        .get("keys")
        .ok_or_else(|| corrupt_store("missing keys"))
        .and_then(|v| v.as_array().map_err(corrupt_store))?;
    let mut parsed = BTreeMap::new();
    for value in keys {
        let obj = value.as_object().map_err(corrupt_store)?;
        let get = |name: &str| -> Result<&JsonValue, ApiKeyError> {
            obj.get(name)
                .ok_or_else(|| corrupt_store(format!("key missing field {name}")))
        };
        let id = get("id")?
            .as_str()
            .map_err(corrupt_store)?
            .to_string();
        validate_key_id(&id).map_err(|e| corrupt_store(e.to_string()))?;
        if parsed.contains_key(&id) {
            return Err(corrupt_store(format!("duplicate key id {id}")));
        }
        let user = get("user")?.as_str().map_err(corrupt_store)?.to_string();
        if user.is_empty() {
            return Err(corrupt_store("empty user"));
        }
        let role = match get("role")?.as_str().map_err(corrupt_store)? {
            "read_only" => PgRole::ReadOnly,
            "read_write" => PgRole::ReadWrite,
            "admin" => PgRole::Admin,
            other => return Err(corrupt_store(format!("unknown role {other}"))),
        };
        let tenant = match get("tenant")? {
            JsonValue::Null => None,
            JsonValue::String(s) => Some(s.clone()),
            _ => return Err(corrupt_store("invalid tenant")),
        };
        let mut claims = BTreeMap::new();
        for (k, v) in get("claims")?
            .as_object()
            .map_err(corrupt_store)?
        {
            let value = v.as_str().map_err(corrupt_store)?;
            claims.insert(k.clone(), value.to_string());
        }
        let parse_string_array = |name: &str| -> Result<Vec<String>, ApiKeyError> {
            get(name)?
                .as_array()
                .map_err(corrupt_store)?
                .iter()
                .map(|v| v.as_str().map(|s| s.to_string()).map_err(corrupt_store))
                .collect()
        };
        let tables = parse_string_array("tables")?;
        let indexes = parse_string_array("indexes")?;
        let created_at = get("created_at")?.as_u64().map_err(corrupt_store)?;
        let expires_at = match get("expires_at")? {
            JsonValue::Null => None,
            JsonValue::Number(ts) => Some(*ts),
            _ => return Err(corrupt_store("invalid expires_at")),
        };
        let revoked = get("revoked")?.as_bool().map_err(corrupt_store)?;
        let salt_vec = decode_hex(get("salt")?.as_str().map_err(corrupt_store)?, 16)?;
        let mut salt = [0u8; 16];
        salt.copy_from_slice(&salt_vec);
        let hash_vec = decode_hex(get("hash")?.as_str().map_err(corrupt_store)?, 32)?;
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&hash_vec);
        let key_iterations = get("iterations")?
            .as_u64()
            .map_err(corrupt_store)
            .and_then(|v| {
                u32::try_from(v)
                    .ok()
                    .filter(|v| *v > 0)
                    .ok_or_else(|| corrupt_store("invalid key iterations"))
            })?;
        let metadata = ApiKeyMetadata {
            id: id.clone(),
            user,
            role,
            tenant,
            claims,
            tables,
            indexes,
            created_at,
            expires_at,
            revoked,
        };
        parsed.insert(
            id,
            StoredApiKey {
                metadata,
                salt,
                hash,
                iterations: key_iterations,
            },
        );
    }
    Ok(ApiKeyState {
        keys: parsed,
        next_id,
        persist_path,
    })
}

impl ApiKeyStore {
    pub fn new() -> Self {
        Self::with_iterations(4_096)
    }

    pub fn with_iterations(iterations: u32) -> Self {
        Self {
            state: Mutex::new(ApiKeyState {
                keys: BTreeMap::new(),
                next_id: 0,
                persist_path: None,
            }),
            iterations: iterations.max(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ApiKeyState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Associates an OS file path so subsequent create/revoke operations are persisted
    /// atomically and durably. Does not load existing content.
    pub fn set_persist_path(&self, path: impl Into<PathBuf>) {
        self.lock().persist_path = Some(path.into());
    }

    pub fn persist_path(&self) -> Option<PathBuf> {
        self.lock().persist_path.clone()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().keys.is_empty()
    }

    pub fn len(&self) -> usize {
        self.lock().keys.len()
    }

    /// Mints a new key with format `axk_<id>_<base64url(32-byte secret)>`.
    pub fn create(&self, spec: ApiKeySpec) -> Result<CreatedApiKey, ApiKeyError> {
        if spec.user.is_empty() {
            return Err(ApiKeyError::Malformed("user must not be empty".to_string()));
        }
        let mut state = self.lock();
        let previous_next_id = state.next_id;
        let id = match spec.id {
            Some(id) => {
                validate_key_id(&id)?;
                if state.keys.contains_key(&id) {
                    return Err(ApiKeyError::Duplicate(id));
                }
                id
            }
            None => loop {
                state.next_id = state.next_id.checked_add(1).ok_or_else(|| {
                    ApiKeyError::Storage("API key id space exhausted".to_string())
                })?;
                let candidate = format!("key-{:06}", state.next_id);
                if !state.keys.contains_key(&candidate) {
                    break candidate;
                }
            },
        };
        let secret = random_bytes(32).map_err(ApiKeyError::Storage)?;
        let salt_vec = random_bytes(16).map_err(ApiKeyError::Storage)?;
        let mut salt = [0u8; 16];
        salt.copy_from_slice(&salt_vec);
        let hash = pbkdf2_sha256(&secret, &salt, self.iterations);
        let api_key = format!("{API_KEY_PREFIX}{id}_{}", URL_SAFE_NO_PAD.encode(&secret));
        let mut claims = spec.claims;
        if let Some(tenant) = &spec.tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        let metadata = ApiKeyMetadata {
            id: id.clone(),
            user: spec.user,
            role: spec.role,
            tenant: spec.tenant,
            claims,
            tables: spec.tables,
            indexes: spec.indexes,
            created_at: spec.created_at,
            expires_at: spec.expires_at,
            revoked: false,
        };
        let stored = StoredApiKey {
            metadata: metadata.clone(),
            salt,
            hash,
            iterations: self.iterations,
        };
        state.keys.insert(id.clone(), stored);
        if let Some(path) = state.persist_path.clone() {
            let json = serialize_api_key_state(&state, self.iterations);
            if let Err(err) = persist::write_atomic(&path, json.as_bytes()) {
                state.keys.remove(&id);
                state.next_id = previous_next_id;
                return Err(ApiKeyError::Storage(format!(
                    "persist {}: {err}",
                    path.display()
                )));
            }
        }
        Ok(CreatedApiKey {
            id,
            api_key,
            metadata,
        })
    }

    /// Parses and authenticates a bearer key at `now` (Unix seconds).
    pub fn authenticate(&self, api_key: &str, now: u64) -> Result<ApiKeyMetadata, ApiKeyError> {
        let (id, secret) = parse_api_key(api_key)?;
        let stored = self
            .lock()
            .keys
            .get(&id)
            .cloned()
            .ok_or(ApiKeyError::Invalid)?;
        let hash = pbkdf2_sha256(&secret, &stored.salt, stored.iterations);
        if !bool::from(hash.ct_eq(&stored.hash)) {
            return Err(ApiKeyError::Invalid);
        }
        if stored.metadata.revoked {
            return Err(ApiKeyError::Revoked);
        }
        if let Some(expires_at) = stored.metadata.expires_at {
            if now >= expires_at {
                return Err(ApiKeyError::Expired);
            }
        }
        Ok(stored.metadata)
    }

    pub fn revoke(&self, id: &str) -> bool {
        matches!(self.revoke_checked(id), Ok(true))
    }

    /// Revokes a key and persists when a file path is configured. Persistence failure
    /// rolls back the in-memory revocation and is returned as an error.
    pub fn revoke_checked(&self, id: &str) -> Result<bool, ApiKeyError> {
        let mut state = self.lock();
        let Some(stored) = state.keys.get_mut(id) else {
            return Ok(false);
        };
        if stored.metadata.revoked {
            return Ok(true);
        }
        stored.metadata.revoked = true;
        if let Some(path) = state.persist_path.clone() {
            let json = serialize_api_key_state(&state, self.iterations);
            if let Err(err) = persist::write_atomic(&path, json.as_bytes()) {
                if let Some(stored) = state.keys.get_mut(id) {
                    stored.metadata.revoked = false;
                }
                return Err(ApiKeyError::Storage(format!(
                    "persist {}: {err}",
                    path.display()
                )));
            }
        }
        Ok(true)
    }

    pub fn get(&self, id: &str) -> Option<ApiKeyMetadata> {
        self.lock()
            .keys
            .get(id)
            .map(|stored| stored.metadata.clone())
    }

    pub fn list(&self) -> Vec<ApiKeyMetadata> {
        self.lock()
            .keys
            .values()
            .map(|stored| stored.metadata.clone())
            .collect()
    }

    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"keys\":[");
        for (idx, meta) in self.list().iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(&meta.to_json());
        }
        out.push_str("]}");
        out
    }

    /// Full durable state (metadata + salt/hash/iterations/next_id; never plaintext secrets).
    pub fn to_persisted_json(&self) -> String {
        let state = self.lock();
        serialize_api_key_state(&state, self.iterations)
    }

    /// Persists full API-key state atomically through a HAL `Environment`.
    pub fn persist<E: Environment>(&self, env: &mut E, path: &str) -> Result<(), ApiKeyError> {
        let bytes = self.to_persisted_json();
        let tmp = format!("{path}.tmp");
        let write = (|| -> IoResult<()> {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes.as_bytes())?;
            file.sync_all()?;
            drop(file);
            env.rename_file(&tmp, path)
        })();
        match write {
            Ok(()) => Ok(()),
            Err(err) => {
                let _ = env.remove_file(&tmp);
                Err(ApiKeyError::Storage(err.to_string()))
            }
        }
    }

    /// Loads full API-key state from a HAL `Environment` file.
    pub fn load<E: Environment>(env: &mut E, path: &str) -> Result<Self, ApiKeyError> {
        if !env.file_exists(path) {
            return Err(ApiKeyError::Storage(format!("not found: {path}")));
        }
        let file = env
            .open_file(path)
            .map_err(|err| ApiKeyError::Storage(err.to_string()))?;
        let len = file
            .len()
            .map_err(|err| ApiKeyError::Storage(err.to_string()))?;
        if len > 16 * 1024 * 1024 {
            return Err(corrupt_store("file exceeds size limit"));
        }
        let len = usize::try_from(len).map_err(|_| corrupt_store("file too large"))?;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut bytes)
                .map_err(|err| ApiKeyError::Storage(err.to_string()))?;
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| corrupt_store("invalid UTF-8"))?;
        let state = parse_api_key_state(text, None)?;
        Ok(Self {
            state: Mutex::new(state),
            iterations: root_iterations(text)?,
        })
    }

    /// Loads an existing env file, or creates and persists a fresh empty store if absent.
    pub fn load_or_create<E: Environment>(
        env: &mut E,
        path: &str,
        iterations: u32,
    ) -> Result<Self, ApiKeyError> {
        if env.file_exists(path) {
            Self::load(env, path)
        } else {
            let store = Self::with_iterations(iterations);
            store.persist(env, path)?;
            Ok(store)
        }
    }

    /// Atomically persists full API-key state to an OS file (mode 0600 on Unix).
    pub fn persist_file(&self, path: &Path) -> Result<(), ApiKeyError> {
        let bytes = self.to_persisted_json();
        persist::write_atomic(path, bytes.as_bytes())
            .map_err(|err| ApiKeyError::Storage(format!("persist {}: {err}", path.display())))
    }

    /// Persists to the configured path when one is set.
    pub fn persist_configured(&self) -> Result<(), ApiKeyError> {
        let state = self.lock();
        let Some(path) = state.persist_path.clone() else {
            return Ok(());
        };
        let bytes = serialize_api_key_state(&state, self.iterations);
        // Keep the state lock until the snapshot is durable so an older snapshot cannot
        // overwrite a newer concurrent create/revoke mutation.
        persist::write_atomic(&path, bytes.as_bytes())
            .map_err(|err| ApiKeyError::Storage(format!("persist {}: {err}", path.display())))
    }

    /// Loads full API-key state from an OS file and ties future mutations to it.
    pub fn load_file(path: &Path) -> Result<Self, ApiKeyError> {
        let bytes = fs::read(path)
            .map_err(|err| ApiKeyError::Storage(format!("read {}: {err}", path.display())))?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err(corrupt_store("file exceeds size limit"));
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| corrupt_store("invalid UTF-8"))?;
        let iterations = root_iterations(text)?;
        let state = parse_api_key_state(text, Some(path.to_path_buf()))?;
        Ok(Self {
            state: Mutex::new(state),
            iterations,
        })
    }

    /// Loads an existing OS file or creates and atomically writes a fresh empty store.
    pub fn load_or_create_file(path: &Path, iterations: u32) -> Result<Self, ApiKeyError> {
        if path.exists() {
            Self::load_file(path)
        } else {
            let store = Self::with_iterations(iterations);
            store.set_persist_path(path);
            store.persist_file(path)?;
            Ok(store)
        }
    }
}

fn root_iterations(text: &str) -> Result<u32, ApiKeyError> {
    let root = parse_json(text).map_err(corrupt_store)?;
    let root = root.as_object().map_err(corrupt_store)?;
    let iterations = root
        .get("iterations")
        .ok_or_else(|| corrupt_store("missing iterations"))
        .and_then(|v| v.as_u64().map_err(corrupt_store))?;
    u32::try_from(iterations)
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| corrupt_store("invalid default iterations"))
}

fn parse_api_key(api_key: &str) -> Result<(String, Vec<u8>), ApiKeyError> {
    let rest = api_key
        .strip_prefix(API_KEY_PREFIX)
        .ok_or_else(|| ApiKeyError::Malformed("missing axk_ prefix".to_string()))?;
    let (id, secret_b64) = rest
        .split_once('_')
        .ok_or_else(|| ApiKeyError::Malformed("expected axk_<id>_<secret>".to_string()))?;
    validate_key_id(id)?;
    if secret_b64.is_empty() {
        return Err(ApiKeyError::Malformed(
            "secret must be URL-safe base64 without padding".to_string(),
        ));
    }
    let secret = URL_SAFE_NO_PAD
        .decode(secret_b64)
        .map_err(|_| ApiKeyError::Malformed("invalid base64url secret".to_string()))?;
    if secret.len() != 32 {
        return Err(ApiKeyError::Malformed(
            "secret must decode to exactly 32 bytes".to_string(),
        ));
    }
    Ok((id.to_string(), secret))
}

fn json_escape_into(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
}

/// Authenticated session claims derived from SCRAM or API-key/tenant-token auth.
#[derive(Debug, Clone)]
pub struct PgSession {
    pub user: String,
    pub role: PgRole,
    pub tenant: Option<String>,
    pub claims: BTreeMap<String, String>,
    pub table_scopes: Vec<String>,
    pub index_scopes: Vec<String>,
    pub key_id: Option<String>,
    /// Set only for sessions authenticated with a scoped API key/tenant token.
    pub api_key_id: Option<String>,
}

impl PgSession {
    pub fn legacy_admin(user: impl Into<String>) -> Self {
        Self {
            user: user.into(),
            role: PgRole::Admin,
            tenant: None,
            claims: BTreeMap::new(),
            table_scopes: Vec::new(),
            index_scopes: Vec::new(),
            key_id: None,
            api_key_id: None,
        }
    }

    pub fn from_api_key(metadata: &ApiKeyMetadata) -> Self {
        let mut claims = metadata.claims.clone();
        if let Some(tenant) = &metadata.tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        let tenant = metadata
            .tenant
            .clone()
            .or_else(|| claims.get("tenant").cloned());
        Self {
            user: metadata.user.clone(),
            role: metadata.role,
            tenant,
            claims,
            table_scopes: metadata.tables.clone(),
            index_scopes: metadata.indexes.clone(),
            key_id: Some(metadata.id.clone()),
            api_key_id: Some(metadata.id.clone()),
        }
    }

    pub fn from_jwt(identity: &JwtIdentity) -> Self {
        let mut claims = identity.claims.clone();
        if let Some(tenant) = &identity.tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        if let Some(class) = &identity.service_class {
            claims.insert("service_class".to_string(), class.clone());
        }
        Self {
            user: identity.user.clone(),
            role: identity.role,
            tenant: identity
                .tenant
                .clone()
                .or_else(|| claims.get("tenant").cloned()),
            claims,
            table_scopes: identity.table_scopes.clone(),
            index_scopes: identity.index_scopes.clone(),
            key_id: identity.key_id.clone(),
            api_key_id: None,
        }
    }

    pub fn from_authenticator(identity: &AuthenticatedIdentity) -> Self {
        let mut claims = identity.claims.clone();
        if let Some(tenant) = &identity.tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        if let Some(class) = &identity.service_class {
            claims.insert("service_class".to_string(), class.clone());
        }
        Self {
            user: identity.user.clone(),
            role: identity.role,
            tenant: identity
                .tenant
                .clone()
                .or_else(|| claims.get("tenant").cloned()),
            claims,
            table_scopes: identity.table_scopes.clone(),
            index_scopes: identity.index_scopes.clone(),
            key_id: None,
            api_key_id: None,
        }
    }

    pub fn service_class(&self) -> Option<ServiceClass> {
        self.claims
            .get("service_class")
            .and_then(|value| ServiceClass::parse(value))
    }

    pub fn claim(&self, name: &str) -> Option<&str> {
        self.claims.get(name).map(String::as_str)
    }

    /// Quota counter subject: tenant-scoped keys share `tenant:<name>` counters.
    pub fn quota_subject(&self) -> String {
        self.quota_subject_cow().into_owned()
    }

    pub fn quota_subject_cow(&self) -> std::borrow::Cow<'_, str> {
        match &self.tenant {
            Some(tenant) => std::borrow::Cow::Owned(format!("tenant:{tenant}")),
            None => std::borrow::Cow::Borrowed(&self.user),
        }
    }
}

fn scope_allows(scopes: &[String], name: &str) -> bool {
    if scopes.is_empty() {
        return true;
    }
    let name = name.to_ascii_lowercase();
    scopes.iter().any(|scope| {
        let scope = scope.to_ascii_lowercase();
        if scope == "*" {
            return true;
        }
        if let Some(prefix) = scope.strip_suffix('*') {
            return name.starts_with(prefix);
        }
        scope == name
    })
}

/// Authorizes `sql` using the session's role and optional table/index scopes.
pub fn check_session_sql_permission(session: &PgSession, sql: &str) -> Result<(), String> {
    // Admin sessions without scopes may execute every statement kind; skip lexing.
    if session.role == PgRole::Admin
        && session.table_scopes.is_empty()
        && session.index_scopes.is_empty()
    {
        return Ok(());
    }
    check_sql_permission(session.role, sql)?;
    if !session.table_scopes.is_empty() {
        let tokens = tokenize_sql(sql)?;
        if is_unscoped_show_changes(&tokens) {
            return Err(
                "permission denied: table-scoped API keys must filter SHOW CHANGES with ON/FROM <table>"
                    .to_string(),
            );
        }
        if is_unscoped_create_changefeed(&tokens) {
            return Err(
                "permission denied: table-scoped API keys must create changefeeds with ON <table>"
                    .to_string(),
            );
        }
        for table in extract_table_refs(sql)? {
            if !scope_allows(&session.table_scopes, &table) {
                return Err(format!(
                    "permission denied: API key is not scoped to table \"{table}\""
                ));
            }
        }
    }
    if !session.index_scopes.is_empty() {
        for index in extract_index_refs(sql)? {
            if !scope_allows(&session.index_scopes, &index) {
                return Err(format!(
                    "permission denied: API key is not scoped to index \"{index}\""
                ));
            }
        }
    }
    Ok(())
}

fn is_unscoped_show_changes(tokens: &[SqlToken]) -> bool {
    let mut i = 0usize;
    while i < tokens.len() {
        if i > 0 && tokens[i - 1] != SqlToken::Punct(';') {
            i += 1;
            continue;
        }
        if ident_at(tokens, i) == Some("show") && ident_at(tokens, i + 1) == Some("changes") {
            let stmt_end = tokens[i..]
                .iter()
                .position(|token| token == &SqlToken::Punct(';'))
                .map(|offset| i + offset)
                .unwrap_or(tokens.len());
            let mut j = i + 2;
            let mut has_table = false;
            while j + 1 < stmt_end {
                if matches!(ident_at(tokens, j), Some("on") | Some("from"))
                    && ident_at(tokens, j + 1).is_some()
                {
                    has_table = true;
                    break;
                }
                j += 1;
            }
            if !has_table {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn is_unscoped_create_changefeed(tokens: &[SqlToken]) -> bool {
    let mut i = 0usize;
    while i < tokens.len() {
        if i > 0 && tokens[i - 1] != SqlToken::Punct(';') {
            i += 1;
            continue;
        }
        if ident_at(tokens, i) == Some("create") {
            let mut j = i + 1;
            if ident_at(tokens, j) == Some("or") && ident_at(tokens, j + 1) == Some("replace") {
                j += 2;
            }
            if ident_at(tokens, j) == Some("changefeed") {
                let mut k = skip_if_not_exists(tokens, j + 1);
                if ident_at(tokens, k).is_some() {
                    k += 1;
                }
                if ident_at(tokens, k) != Some("on") || ident_at(tokens, k + 1).is_none() {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlToken {
    Ident(String),
    Punct(char),
}

fn tokenize_sql(sql: &str) -> Result<Vec<SqlToken>, String> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            continue;
        }
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated string literal".to_string());
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            let mut ident = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        ident.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else if bytes[i].is_ascii() {
                    ident.push(bytes[i] as char);
                    i += 1;
                } else {
                    let ch = sql[i..].chars().next().unwrap();
                    ident.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed {
                return Err("unterminated quoted identifier".to_string());
            }
            tokens.push(SqlToken::Ident(ident.to_ascii_lowercase()));
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            tokens.push(SqlToken::Ident(sql[start..i].to_ascii_lowercase()));
            continue;
        }
        if b.is_ascii_digit() {
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.') {
                i += 1;
            }
            continue;
        }
        if matches!(b, b'(' | b')' | b',' | b'.' | b';') {
            tokens.push(SqlToken::Punct(b as char));
        }
        i += 1;
    }
    Ok(tokens)
}

fn ident_at(tokens: &[SqlToken], idx: usize) -> Option<&str> {
    match tokens.get(idx) {
        Some(SqlToken::Ident(value)) => Some(value.as_str()),
        _ => None,
    }
}

fn parse_table_name(tokens: &[SqlToken], idx: usize) -> Option<(String, usize)> {
    let first = ident_at(tokens, idx)?;
    if first.is_empty() {
        return None;
    }
    if tokens.get(idx + 1) == Some(&SqlToken::Punct('.')) {
        let second = ident_at(tokens, idx + 2)?;
        if !second.is_empty() {
            return Some((second.to_string(), idx + 3));
        }
    }
    Some((first.to_string(), idx + 1))
}

fn skip_if_not_exists(tokens: &[SqlToken], idx: usize) -> usize {
    if ident_at(tokens, idx) == Some("if")
        && ident_at(tokens, idx + 1) == Some("not")
        && ident_at(tokens, idx + 2) == Some("exists")
    {
        idx + 3
    } else if ident_at(tokens, idx) == Some("if") && ident_at(tokens, idx + 1) == Some("exists") {
        idx + 2
    } else {
        idx
    }
}

fn is_clause_keyword(word: &str) -> bool {
    matches!(
        word,
        "where"
            | "group"
            | "order"
            | "limit"
            | "offset"
            | "having"
            | "union"
            | "intersect"
            | "except"
            | "join"
            | "left"
            | "right"
            | "inner"
            | "outer"
            | "full"
            | "cross"
            | "on"
            | "using"
            | "set"
            | "values"
            | "returning"
            | "as"
            | "from"
            | "into"
            | "table"
            | "index"
            | "select"
            | "insert"
            | "update"
            | "delete"
            | "create"
            | "drop"
            | "alter"
            | "truncate"
            | "show"
            | "analyze"
            | "with"
            | "and"
            | "or"
    )
}

fn skip_balanced(tokens: &[SqlToken], mut idx: usize) -> usize {
    if tokens.get(idx) != Some(&SqlToken::Punct('(')) {
        return idx;
    }
    let mut depth = 0usize;
    while idx < tokens.len() {
        match tokens.get(idx) {
            Some(SqlToken::Punct('(')) => depth += 1,
            Some(SqlToken::Punct(')')) => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return idx + 1;
                }
            }
            _ => {}
        }
        idx += 1;
    }
    idx
}

struct CteDef {
    name: String,
    /// Index just after the CTE query's closing `)`: references at or after this
    /// index and before `stmt_end` resolve to the CTE.
    scope_start: usize,
    stmt_end: usize,
}

/// Collects top-level CTE names together with the token range in which each name
/// is actually in scope. A CTE's own definition is outside its scope (non-recursive
/// CTEs resolve a self-named table to the base table), and the scope ends at `;`.
fn collect_cte_defs(tokens: &[SqlToken]) -> Vec<CteDef> {
    let mut defs = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        if ident_at(tokens, i) != Some("with") {
            i += 1;
            continue;
        }
        if i > 0 && tokens.get(i - 1) != Some(&SqlToken::Punct(';')) {
            i += 1;
            continue;
        }
        let stmt_end = tokens[i..]
            .iter()
            .position(|token| token == &SqlToken::Punct(';'))
            .map(|offset| i + offset)
            .unwrap_or(tokens.len());
        let mut j = i + 1;
        if ident_at(tokens, j) == Some("recursive") {
            j += 1;
        }
        loop {
            let Some(name) = ident_at(tokens, j) else {
                break;
            };
            let name = name.to_string();
            j += 1;
            if tokens.get(j) == Some(&SqlToken::Punct('(')) {
                j = skip_balanced(tokens, j);
            }
            if ident_at(tokens, j) != Some("as") {
                break;
            }
            j += 1;
            if tokens.get(j) != Some(&SqlToken::Punct('(')) {
                break;
            }
            j = skip_balanced(tokens, j);
            defs.push(CteDef {
                name,
                scope_start: j,
                stmt_end,
            });
            if tokens.get(j) == Some(&SqlToken::Punct(',')) {
                j += 1;
                continue;
            }
            break;
        }
        i = stmt_end.max(i + 1);
    }
    defs
}

/// Extracts table names referenced by a SQL statement (fail-closed on lex errors).
pub fn extract_table_refs(sql: &str) -> Result<Vec<String>, String> {
    let tokens = tokenize_sql(sql)?;
    let ctes = collect_cte_defs(&tokens);
    let mut refs: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    let mut create_index = false;
    let mut i = 0usize;
    while i < tokens.len() {
        if tokens[i] == SqlToken::Punct(';') {
            create_index = false;
            i += 1;
            continue;
        }
        let Some(word) = ident_at(&tokens, i) else {
            i += 1;
            continue;
        };
        match word {
            "create" => {
                let mut j = i + 1;
                if ident_at(&tokens, j) == Some("or") && ident_at(&tokens, j + 1) == Some("replace") {
                    j += 2;
                }
                if ident_at(&tokens, j) == Some("unique") {
                    j += 1;
                }
                if ident_at(&tokens, j) == Some("search") && ident_at(&tokens, j + 1) == Some("index") {
                    let mut k = skip_if_not_exists(&tokens, j + 2);
                    if ident_at(&tokens, k).is_some() {
                        k += 1;
                    }
                    let mut next_i = k;
                    while k < tokens.len() && tokens[k] != SqlToken::Punct(';') {
                        if ident_at(&tokens, k) == Some("on") {
                            if let Some((table, next)) = parse_table_name(&tokens, k + 1) {
                                refs.entry(table).or_default().push(k + 1);
                                next_i = next;
                                break;
                            }
                        }
                        k += 1;
                    }
                    i = next_i.max(i + 1);
                    continue;
                }
                match ident_at(&tokens, j) {
                    Some("trigger") => {
                        let mut k = skip_if_not_exists(&tokens, j + 1);
                        if ident_at(&tokens, k).is_some() {
                            k += 1;
                        }
                        while k < tokens.len() && tokens[k] != SqlToken::Punct(';') {
                            if ident_at(&tokens, k) == Some("on") {
                                if let Some((table, next)) = parse_table_name(&tokens, k + 1) {
                                    refs.entry(table).or_default().push(k + 1);
                                    i = next;
                                    break;
                                }
                            }
                            k += 1;
                        }
                        if k >= tokens.len() || tokens[k] == SqlToken::Punct(';') {
                            i = k;
                        }
                        continue;
                    }
                    Some("changefeed") => {
                        let mut k = skip_if_not_exists(&tokens, j + 1);
                        if ident_at(&tokens, k).is_some() {
                            k += 1;
                        }
                        if ident_at(&tokens, k) == Some("on") {
                            if let Some((table, next)) = parse_table_name(&tokens, k + 1) {
                                refs.entry(table).or_default().push(k + 1);
                                i = next;
                                continue;
                            }
                        }
                    }
                    Some("index") => {
                        create_index = true;
                        j += 1;
                        j = skip_if_not_exists(&tokens, j);
                        if ident_at(&tokens, j).is_some() {
                            j += 1;
                        }
                        while j < tokens.len()
                            && tokens[j] != SqlToken::Punct(';')
                            && ident_at(&tokens, j) != Some("on")
                        {
                            j += 1;
                        }
                        if ident_at(&tokens, j) == Some("on") {
                            if let Some((table, next)) = parse_table_name(&tokens, j + 1) {
                                refs.entry(table).or_default().push(j + 1);
                                i = next;
                                continue;
                            }
                        }
                    }
                    Some("table") => {
                        j += 1;
                        j = skip_if_not_exists(&tokens, j);
                        if let Some((table, next)) = parse_table_name(&tokens, j) {
                            refs.entry(table).or_default().push(j);
                            i = next;
                            continue;
                        }
                    }
                    _ => {}
                }
            }
            "drop" => {
                let j = i + 1;
                match ident_at(&tokens, j) {
                    Some("table") => {
                        let k = skip_if_not_exists(&tokens, j + 1);
                        if let Some((table, next)) = parse_table_name(&tokens, k) {
                            refs.entry(table).or_default().push(k);
                            i = next;
                            continue;
                        }
                    }
                    Some("index") => {
                        create_index = false;
                    }
                    _ => {}
                }
            }
            "alter" | "truncate" | "analyze" => {
                let mut j = i + 1;
                if ident_at(&tokens, j) == Some("table") {
                    j += 1;
                }
                let k = skip_if_not_exists(&tokens, j);
                if let Some((table, next)) = parse_table_name(&tokens, k) {
                    refs.entry(table).or_default().push(k);
                    i = next;
                    continue;
                }
            }
            "copy" => {
                if tokens.get(i + 1) == Some(&SqlToken::Punct('(')) {
                    i += 1;
                    continue;
                }
                if let Some((table, next)) = parse_table_name(&tokens, i + 1) {
                    refs.entry(table).or_default().push(i + 1);
                    let mut j = next;
                    if tokens.get(j) == Some(&SqlToken::Punct('(')) {
                        j = skip_balanced(&tokens, j);
                    }
                    while j < tokens.len() && tokens[j] != SqlToken::Punct(';') {
                        if ident_at(&tokens, j) == Some("to")
                            || ident_at(&tokens, j) == Some("from")
                        {
                            j += 2;
                            break;
                        }
                        j += 1;
                    }
                    i = j;
                    continue;
                }
            }
            "insert" => {
                if ident_at(&tokens, i + 1) == Some("into") {
                    if let Some((table, next)) = parse_table_name(&tokens, i + 2) {
                        refs.entry(table).or_default().push(i + 2);
                        i = next;
                        continue;
                    }
                }
            }
            "update" => {
                if let Some((table, next)) = parse_table_name(&tokens, i + 1) {
                    refs.entry(table).or_default().push(i + 1);
                    i = next;
                    continue;
                }
            }
            "delete" => {
                if ident_at(&tokens, i + 1) == Some("from") {
                    if let Some((table, next)) = parse_table_name(&tokens, i + 2) {
                        refs.entry(table).or_default().push(i + 2);
                        i = next;
                        continue;
                    }
                }
            }
            "from" => {
                let mut j = i + 1;
                loop {
                    if tokens.get(j) == Some(&SqlToken::Punct('(')) {
                        break;
                    }
                    let Some((table, next)) = parse_table_name(&tokens, j) else {
                        break;
                    };
                    refs.entry(table).or_default().push(j);
                    j = next;
                    if ident_at(&tokens, j) == Some("as") && ident_at(&tokens, j + 1).is_some() {
                        j += 2;
                    } else if let Some(alias) = ident_at(&tokens, j) {
                        if !is_clause_keyword(alias) {
                            j += 1;
                        }
                    }
                    if tokens.get(j) == Some(&SqlToken::Punct(',')) {
                        j += 1;
                        continue;
                    }
                    break;
                }
                i = j.max(i + 1);
                continue;
            }
            "join" => {
                if let Some((table, next)) = parse_table_name(&tokens, i + 1) {
                    refs.entry(table).or_default().push(i + 1);
                    i = next;
                    continue;
                }
            }
            "on" if create_index => {
                if let Some((table, next)) = parse_table_name(&tokens, i + 1) {
                    refs.entry(table).or_default().push(i + 1);
                    i = next;
                    create_index = false;
                    continue;
                }
            }
            "show" => {
                if matches!(ident_at(&tokens, i + 1), Some("indexes") | Some("stats")) {
                    let j = i + 2;
                    if matches!(ident_at(&tokens, j), Some("from") | Some("on")) {
                        if let Some((table, next)) = parse_table_name(&tokens, j + 1) {
                            refs.entry(table).or_default().push(j + 1);
                            i = next;
                            continue;
                        }
                    }
                } else if ident_at(&tokens, i + 1) == Some("changes") {
                    let mut j = i + 2;
                    while j < tokens.len() && tokens[j] != SqlToken::Punct(';') {
                        if matches!(ident_at(&tokens, j), Some("on") | Some("from")) {
                            if let Some((table, next)) = parse_table_name(&tokens, j + 1) {
                                refs.entry(table).or_default().push(j + 1);
                                j = next;
                                continue;
                            }
                        }
                        j += 1;
                    }
                    i = j;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }
    let mut out = BTreeSet::new();
    for (name, positions) in refs {
        if name.is_empty() {
            continue;
        }
        let is_cte_only = positions.iter().all(|&pos| {
            ctes.iter().any(|cte| {
                cte.name == name && pos >= cte.scope_start && pos < cte.stmt_end
            })
        });
        if !is_cte_only {
            out.insert(name);
        }
    }
    Ok(out.into_iter().collect())
}

/// Extracts index names referenced by CREATE/DROP INDEX statements.
pub fn extract_index_refs(sql: &str) -> Result<Vec<String>, String> {
    let tokens = tokenize_sql(sql)?;
    let mut refs = BTreeSet::new();
    let mut i = 0usize;
    while i < tokens.len() {
        match ident_at(&tokens, i) {
            Some("create") => {
                let mut j = i + 1;
                if ident_at(&tokens, j) == Some("or") && ident_at(&tokens, j + 1) == Some("replace") {
                    j += 2;
                }
                if ident_at(&tokens, j) == Some("unique") {
                    j += 1;
                }
                if ident_at(&tokens, j) == Some("search") && ident_at(&tokens, j + 1) == Some("index") {
                    let j = skip_if_not_exists(&tokens, j + 2);
                    if let Some((name, _)) = parse_table_name(&tokens, j) {
                        refs.insert(name);
                    }
                } else if ident_at(&tokens, j) == Some("index") {
                    j += 1;
                    j = skip_if_not_exists(&tokens, j);
                    if let Some((name, _)) = parse_table_name(&tokens, j) {
                        refs.insert(name);
                    }
                }
            }
            Some("drop") => {
                let j = i + 1;
                if ident_at(&tokens, j) == Some("search") && ident_at(&tokens, j + 1) == Some("index") {
                    let k = skip_if_not_exists(&tokens, j + 2);
                    if let Some((name, _)) = parse_table_name(&tokens, k) {
                        refs.insert(name);
                    }
                } else if ident_at(&tokens, j) == Some("index") {
                    let k = skip_if_not_exists(&tokens, j + 1);
                    if let Some((name, _)) = parse_table_name(&tokens, k) {
                        refs.insert(name);
                    }
                }
            }
            Some("search") => {
                if i > 0
                    && matches!(ident_at(&tokens, i - 1), Some("create") | Some("drop"))
                {
                    // CREATE/DROP SEARCH INDEX handled on the leading keyword.
                    i += 1;
                    continue;
                }
                if ident_at(&tokens, i + 1) == Some("refresh") {
                    let j = i + 2;
                    if let Some((name, _)) = parse_table_name(&tokens, j) {
                        refs.insert(name);
                    }
                } else {
                    let j = i + 1;
                    if let Some((name, _)) = parse_table_name(&tokens, j) {
                        refs.insert(name);
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok(refs.into_iter().filter(|name| !name.is_empty()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rbac_statement_classifier_and_denials() {
        assert!(check_sql_permission(PgRole::ReadOnly, "SELECT 1;").is_ok());
        assert!(check_sql_permission(
            PgRole::ReadOnly,
            "WITH x AS (SELECT 1) SELECT * FROM x;"
        )
        .is_ok());
        assert!(check_sql_permission(PgRole::ReadOnly, "/* note ; */ SELECT ';' AS s;").is_ok());
        assert!(check_sql_permission(PgRole::ReadOnly, "INSERT INTO t VALUES (1);").is_err());
        assert!(
            check_sql_permission(PgRole::ReadOnly, "SELECT 1; -- sneaky\n DELETE FROM t;").is_err()
        );
        assert!(check_sql_permission(
            PgRole::ReadWrite,
            "INSERT INTO t VALUES (1); UPDATE t SET v = 2; DELETE FROM t;"
        )
        .is_ok());
        assert!(
            check_sql_permission(PgRole::ReadWrite, "CREATE TABLE t (id INT PRIMARY KEY);")
                .is_err()
        );
        assert!(
            check_sql_permission(PgRole::Admin, "CREATE TABLE t (id INT PRIMARY KEY);").is_ok()
        );
        assert!(check_sql_permission(PgRole::ReadOnly, "SELECT 'unterminated").is_err());
        assert!(check_sql_permission(PgRole::ReadOnly, "/* unterminated").is_err());
    }

    #[test]
    fn test_scram_sha256_roundtrip_and_rejection() {
        let (client_first, client_first_bare) =
            scram_client_first("alice", "fixed-client-nonce").unwrap();
        let (server_first, state) = scram_server_start(
            "alice",
            "correct horse battery staple",
            &client_first,
            4_096,
        )
        .unwrap();
        let finish = scram_client_final(
            "correct horse battery staple",
            &client_first_bare,
            &server_first,
        )
        .unwrap();
        let server_final = state.finish(&finish.client_final).unwrap();
        scram_verify_server_final(&finish.expected_server_final, &server_final).unwrap();

        let wrong =
            scram_client_final("wrong password", &client_first_bare, &server_first).unwrap();
        assert!(state.finish(&wrong.client_final).is_err());
        assert!(scram_verify_server_final(&finish.expected_server_final, "v=bogus").is_err());
    }

    #[test]
    fn test_scram_libpq_empty_username_uses_startup_user() {
        // Standard libpq/psql transcript: startup carries user=alice, SCRAM n= is empty.
        let client_first = "n,,n=,r=libpq-nonce";
        let client_first_bare = "n=,r=libpq-nonce";
        let (server_first, state) =
            scram_server_start("alice", "secret", client_first, 4_096).unwrap();
        let finish = scram_client_final("secret", client_first_bare, &server_first).unwrap();
        let server_final = state.finish(&finish.client_final).unwrap();
        scram_verify_server_final(&finish.expected_server_final, &server_final).unwrap();

        // A non-empty mismatched username is still rejected.
        assert!(scram_server_start("alice", "secret", "n,,n=bob,r=x", 4_096).is_err());

        // libpq over TLS sends y,, and c=eSws when -PLUS was not offered.
        let (server_first, state) =
            scram_server_start("alice", "secret", "y,,n=,r=tls-nonce", 4_096).unwrap();
        let finish = scram_client_final_with_binding(
            "secret",
            "n=,r=tls-nonce",
            &server_first,
            "eSws",
        )
        .unwrap();
        let server_final = state.finish(&finish.client_final).unwrap();
        scram_verify_server_final(&finish.expected_server_final, &server_final).unwrap();
        // Wrong channel binding data is still rejected.
        let wrong_c = scram_client_final("secret", "n=,r=tls-nonce", &server_first).unwrap();
        assert!(state.finish(&wrong_c.client_final).is_err());
    }

    #[test]
    fn test_api_key_format_hash_storage_expiry_and_revocation() {
        let store = ApiKeyStore::with_iterations(128);
        assert!(store.is_empty());
        let created = store
            .create(
                ApiKeySpec::new("alice", PgRole::ReadWrite)
                    .with_id("k1")
                    .with_tenant("acme")
                    .with_claim("region", "eu")
                    .with_tables(["docs"])
                    .with_indexes(["idx_docs"])
                    .with_created_at(10)
                    .with_expires_at(1_000),
            )
            .unwrap();
        assert!(created.api_key.starts_with("axk_k1_"));
        assert_eq!(created.id, "k1");
        assert_eq!(parse_api_key(&created.api_key).unwrap().0, "k1");
        assert_eq!(created.metadata.tenant.as_deref(), Some("acme"));
        assert_eq!(
            created.metadata.claims.get("tenant").map(String::as_str),
            Some("acme")
        );
        assert_eq!(
            created.metadata.claims.get("region").map(String::as_str),
            Some("eu")
        );
        assert_eq!(created.metadata.tables, vec!["docs"]);
        assert_eq!(created.metadata.indexes, vec!["idx_docs"]);

        let duplicate = store
            .create(ApiKeySpec::new("bob", PgRole::ReadOnly).with_id("k1"))
            .unwrap_err();
        assert_eq!(duplicate, ApiKeyError::Duplicate("k1".to_string()));
        assert!(store
            .create(ApiKeySpec::new("bad", PgRole::ReadOnly).with_id("bad_id"))
            .is_err());
        assert!(store
            .create(ApiKeySpec::new("", PgRole::ReadOnly).with_id("empty"))
            .is_err());

        // Raw secrets and hashes never appear in Debug/JSON metadata.
        assert!(!format!("{:?}", store).contains(&created.api_key));
        assert!(!store.to_json().contains(&created.api_key));
        assert!(!store.to_json().contains("hash"));
        assert!(!store.to_json().contains("salt"));

        let meta = store.authenticate(&created.api_key, 999).unwrap();
        assert_eq!(meta.id, "k1");
        assert_eq!(meta.user, "alice");
        assert_eq!(meta.role, PgRole::ReadWrite);

        // Tamper with a meaningful base64url secret character.
        let secret_start = "axk_k1_".len();
        let mut tampered = created.api_key.clone().into_bytes();
        tampered[secret_start + 5] = if tampered[secret_start + 5] == b'A' {
            b'B'
        } else {
            b'A'
        };
        let tampered = String::from_utf8(tampered).unwrap();
        assert_eq!(
            store.authenticate(&tampered, 0).unwrap_err(),
            ApiKeyError::Invalid
        );

        assert_eq!(
            store.authenticate(&created.api_key, 1_000).unwrap_err(),
            ApiKeyError::Expired
        );
        assert!(store.revoke("k1"));
        assert_eq!(
            store.authenticate(&created.api_key, 999).unwrap_err(),
            ApiKeyError::Revoked
        );
        assert!(!store.revoke("missing"));
        assert_eq!(store.list().len(), 1);
        assert_eq!(store.get("k1").unwrap().revoked, true);

        // Auto ids are deterministic and sequential.
        let auto = store
            .create(ApiKeySpec::new("bob", PgRole::ReadOnly))
            .unwrap();
        assert_eq!(auto.id, "key-000001");
    }

    #[test]
    fn test_api_key_malformed_inputs_and_scope_extraction() {
        for bad in [
            "",
            "plain",
            "axk_",
            "axk_id",
            "axk_bad_id_secret",
            "axk_id_short",
            "axk_id_!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!",
            "axk_id_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        ] {
            let store = ApiKeyStore::new();
            let err = store.authenticate(bad, 0).unwrap_err();
            assert!(
                matches!(err, ApiKeyError::Malformed(_) | ApiKeyError::Invalid),
                "{bad}: {err}"
            );
        }
        let store = ApiKeyStore::with_iterations(16);
        let valid = store
            .create(ApiKeySpec::new("u", PgRole::ReadOnly).with_id("id1"))
            .unwrap();
        let wrong_id = valid.api_key.replacen("axk_id1_", "axk_id2_", 1);
        assert_eq!(
            store.authenticate(&wrong_id, 0).unwrap_err(),
            ApiKeyError::Invalid
        );

        assert_eq!(
            extract_table_refs(
                "SELECT * FROM docs d JOIN secrets s ON d.id = s.id WHERE d.id = 1;"
            )
            .unwrap(),
            vec!["docs", "secrets"]
        );
        assert_eq!(
            extract_table_refs(
                "INSERT INTO docs VALUES (1); UPDATE docs SET x = 1; DELETE FROM docs;"
            )
            .unwrap(),
            vec!["docs"]
        );
        assert_eq!(
            extract_table_refs(
                "CREATE TABLE IF NOT EXISTS t (id INT); DROP TABLE IF EXISTS old_t;"
            )
            .unwrap(),
            vec!["old_t", "t"]
        );
        assert_eq!(
            extract_table_refs("CREATE INDEX idx_t ON t (id); DROP INDEX idx_t;").unwrap(),
            vec!["t"]
        );
        assert_eq!(
            extract_index_refs(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_a ON t (id); DROP INDEX IF EXISTS idx_b;"
            )
            .unwrap(),
            vec!["idx_a", "idx_b"]
        );
        assert_eq!(
            extract_table_refs("WITH c AS (SELECT * FROM t) SELECT * FROM c;").unwrap(),
            vec!["t"]
        );
        assert!(extract_table_refs("SELECT 'unterminated").is_err());

        let admin = PgSession {
            user: "svc".into(),
            role: PgRole::Admin,
            tenant: Some("acme".into()),
            claims: BTreeMap::new(),
            table_scopes: vec!["docs".into(), "idx_*".into()],
            index_scopes: vec!["idx_docs".into()],
            key_id: Some("k".into()),
            api_key_id: None,
        };
        assert!(check_session_sql_permission(&admin, "SELECT * FROM docs;").is_ok());
        let denied = check_session_sql_permission(&admin, "SELECT * FROM secrets;").unwrap_err();
        assert!(denied.contains("not scoped to table"));
        let denied = check_session_sql_permission(&admin, "CREATE INDEX idx_other ON docs (id);")
            .unwrap_err();
        assert!(denied.contains("not scoped to index"));
        assert!(
            check_session_sql_permission(&admin, "CREATE INDEX idx_docs ON docs (id);").is_ok()
        );

        let read_only = PgSession {
            role: PgRole::ReadOnly,
            table_scopes: vec!["docs".into()],
            ..admin.clone()
        };
        assert!(check_session_sql_permission(&read_only, "INSERT INTO docs VALUES (1);").is_err());
        assert!(check_session_sql_permission(&read_only, "SELECT * FROM docs;").is_ok());
    }

    #[test]
    fn test_claim_and_tenant_row_filter_resolution() {
        let config = PgServerConfig::default()
            .with_tenant_policy("docs", "tenant")
            .with_claim_row_policy("team", "docs", "team");
        let session = PgSession {
            user: "svc".into(),
            role: PgRole::ReadWrite,
            tenant: Some("acme".into()),
            claims: BTreeMap::from([
                ("tenant".to_string(), "acme".to_string()),
                ("team".to_string(), "alpha".to_string()),
            ]),
            table_scopes: vec!["docs".into()],
            index_scopes: Vec::new(),
            key_id: None,
            api_key_id: None,
        };
        let filters = config
            .resolve_row_filters(&session, "SELECT * FROM docs WHERE id = 1;")
            .unwrap();
        assert_eq!(filters.len(), 2);
        assert!(filters
            .iter()
            .any(|f| f.column == "tenant" && f.value == Value::Text("acme".into())));
        assert!(filters
            .iter()
            .any(|f| f.column == "team" && f.value == Value::Text("alpha".into())));

        let tenantless = PgSession {
            tenant: None,
            claims: BTreeMap::new(),
            ..session.clone()
        };
        let denied = config
            .resolve_row_filters(&tenantless, "SELECT * FROM docs;")
            .unwrap_err();
        assert!(denied.contains("tenant claim required"));

        let admin = PgSession {
            role: PgRole::Admin,
            tenant: None,
            claims: BTreeMap::new(),
            ..session
        };
        assert!(config
            .resolve_row_filters(&admin, "SELECT * FROM docs;")
            .unwrap()
            .is_empty());
    }
    #[test]
    fn test_api_key_env_roundtrip_next_id_and_corrupt_fail_closed() {
        let mut env = axion_hal::SimEnv::new(7301, axion_hal::FaultConfig::lossless());
        let store = ApiKeyStore::load_or_create(&mut env, "keys.json", 64).unwrap();
        let first = store
            .create(ApiKeySpec::new("alice", PgRole::ReadWrite))
            .unwrap();
        assert_eq!(first.id, "key-000001");
        let explicit = store
            .create(
                ApiKeySpec::new("bob", PgRole::ReadOnly)
                    .with_id("bob-key")
                    .with_tenant("acme")
                    .with_claim("region", "eu")
                    .with_tables(["docs", "aud_*"])
                    .with_indexes(["idx_docs"])
                    .with_created_at(12)
                    .with_expires_at(2_000),
            )
            .unwrap();
        assert!(store.revoke("bob-key"));
        let second_auto = store
            .create(ApiKeySpec::new("carol", PgRole::Admin))
            .unwrap();
        assert_eq!(second_auto.id, "key-000002");
        store.persist(&mut env, "keys.json").unwrap();

        let persisted = store.to_persisted_json();
        assert!(!persisted.contains(&first.api_key));
        assert!(!persisted.contains(&explicit.api_key));
        assert!(!persisted.contains("\"api_key\""));
        assert!(persisted.contains("\"salt\""));
        assert!(persisted.contains("\"hash\""));
        assert!(persisted.contains("\"next_id\":2"));

        let reloaded = ApiKeyStore::load_or_create(&mut env, "keys.json", 1).unwrap();
        assert_eq!(reloaded.len(), 3);
        let meta = reloaded.get("bob-key").unwrap();
        assert_eq!(meta.user, "bob");
        assert_eq!(meta.tenant.as_deref(), Some("acme"));
        assert_eq!(meta.claims.get("region").map(String::as_str), Some("eu"));
        assert_eq!(meta.tables, vec!["docs", "aud_*"]);
        assert_eq!(meta.indexes, vec!["idx_docs"]);
        assert_eq!(meta.created_at, 12);
        assert_eq!(meta.expires_at, Some(2_000));
        assert!(meta.revoked);
        assert_eq!(
            reloaded.authenticate(&first.api_key, 10).unwrap().user,
            "alice"
        );
        assert_eq!(
            reloaded.authenticate(&second_auto.api_key, 10).unwrap().id,
            "key-000002"
        );
        assert_eq!(
            reloaded.authenticate(&explicit.api_key, 10).unwrap_err(),
            ApiKeyError::Revoked
        );
        // Tampering with one secret byte must fail constant-time verification.
        let (prefix, secret) = first.api_key.rsplit_once('_').unwrap();
        let mut chars: Vec<char> = secret.chars().collect();
        chars[0] = if chars[0] == 'A' { 'B' } else { 'A' };
        let tampered = format!("{prefix}_{}", chars.into_iter().collect::<String>());
        assert_eq!(
            reloaded.authenticate(&tampered, 10).unwrap_err(),
            ApiKeyError::Invalid
        );
        // next_id survived reopen (no reuse of key-000003).
        let third = reloaded
            .create(ApiKeySpec::new("dave", PgRole::ReadOnly))
            .unwrap();
        assert_eq!(third.id, "key-000003");

        let bad_cases = [
            "not json".to_string(),
            persisted.replace("\"version\":1", "\"version\":2"),
            persisted.replace("read_only", "superuser"),
            persisted.replace("\"salt\":\"", "\"salt\":\"zz"),
            persisted.replace("\"next_id\":2", "\"next_id\":\"2\""),
            persisted.replace(",\"iterations\":64", ",\"iterations\":0"),
            persisted.replacen("key-000001", "duplicate", 1).replacen("key-000002", "duplicate", 1),
        ];
        for (idx, bad) in bad_cases.iter().enumerate() {
            let path = format!("bad-{idx}.json");
            let tmp = format!("{path}.tmp");
            let mut file = env.open_file(&tmp).unwrap();
            file.set_len(0).unwrap();
            file.write_all_at(0, bad.as_bytes()).unwrap();
            file.sync_all().unwrap();
            drop(file);
            env.rename_file(&tmp, &path).unwrap();
            assert!(
                ApiKeyStore::load(&mut env, &path).is_err(),
                "case {idx} should fail closed"
            );
        }
        // load_or_create must not overwrite an existing corrupt file.
        let mut file = env.open_file("corrupt-existing.json").unwrap();
        file.set_len(0).unwrap();
        file.write_all_at(0, b"{bad").unwrap();
        file.sync_all().unwrap();
        drop(file);
        assert!(ApiKeyStore::load_or_create(&mut env, "corrupt-existing.json", 64).is_err());
    }

    #[test]
    fn test_api_key_file_auto_persist_permissions_and_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "axiondb_apikey_persist_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("api_keys.json");

        let store = ApiKeyStore::load_or_create_file(&path, 64).unwrap();
        let created = store
            .create(
                ApiKeySpec::new("alice", PgRole::Admin)
                    .with_id("persist1")
                    .with_tables(["docs"])
                    .with_expires_at(9_999_999_999),
            )
            .unwrap();
        assert!(path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "API key file must be owner-only");
        }
        assert!(!fs::read_to_string(&path).unwrap().contains(&created.api_key));
        assert!(store.revoke("persist1"));
        assert!(store.revoke_checked("persist1").unwrap());

        let reopened = ApiKeyStore::load_file(&path).unwrap();
        assert_eq!(reopened.get("persist1").unwrap().tables, vec!["docs"]);
        assert!(reopened.get("persist1").unwrap().revoked);
        assert_eq!(
            reopened.authenticate(&created.api_key, 0).unwrap_err(),
            ApiKeyError::Revoked
        );
        let auto = reopened
            .create(ApiKeySpec::new("bob", PgRole::ReadOnly))
            .unwrap();
        assert_eq!(auto.id, "key-000001");

        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "atomic temp files must be renamed/cleaned");

        fs::write(&path, b"{corrupt").unwrap();
        assert!(ApiKeyStore::load_file(&path).is_err());
        assert!(ApiKeyStore::load_or_create_file(&path, 64).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"{corrupt");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn api_key_auto_id_overflow_fails_closed_without_panic() {
        let mut env = axion_hal::SimEnv::new(99, axion_hal::FaultConfig::lossless());
        let json = format!(
            "{{\"version\":1,\"next_id\":{},\"iterations\":1,\"keys\":[]}}",
            u64::MAX
        );
        {
            use axion_hal::StorageFile;
            let mut file = env.open_file("keys.json").unwrap();
            file.write_all_at(0, json.as_bytes()).unwrap();
            file.sync_all().unwrap();
        }
        let store = ApiKeyStore::load(&mut env, "keys.json").unwrap();
        let err = store
            .create(ApiKeySpec::new("u", PgRole::ReadOnly))
            .unwrap_err();
        assert!(matches!(err, ApiKeyError::Storage(_)), "{err:?}");
        assert!(store.is_empty());
    }

    #[test]
    fn auth_rate_limiter_locks_and_resets_deterministically() {
        let limiter = AuthRateLimiter::new(3, 60, 20);
        assert_eq!(limiter.retry_after("alice", 100), None);
        assert_eq!(limiter.record_failure("alice", 100), None);
        assert_eq!(limiter.record_failure("alice", 101), None);
        assert_eq!(limiter.record_failure("alice", 102), Some(20));
        assert_eq!(limiter.retry_after("alice", 102), Some(20));
        assert_eq!(limiter.retry_after("alice", 121), Some(1));
        assert_eq!(limiter.retry_after("alice", 122), None);
        // Window expires and success clears failures.
        assert_eq!(limiter.record_failure("alice", 122), None);
        limiter.record_success("alice");
        assert_eq!(limiter.record_failure("alice", 123), None);
        assert_eq!(limiter.record_failure("alice", 124), None);
        assert_eq!(limiter.record_failure("alice", 125), Some(20));
        // Heavy username spraying stays bounded.
        for idx in 0..6000u64 {
            let _ = limiter.record_failure(&format!("user-{idx}"), 1000);
        }
        assert!(limiter.lock().len() <= 4096);
        // Zero disables limiting.
        let off = AuthRateLimiter::new(0, 60, 20);
        assert_eq!(off.record_failure("alice", 1), None);
        assert_eq!(off.retry_after("alice", 1), None);
    }

    #[test]
    fn auth_config_debug_redacts_passwords_and_limiter_and_ldap_redact_secrets() {
        let auth = PgAuthConfig::new().with_user_role("alice", "super-secret-pw", PgRole::Admin);
        let debug = format!("{auth:?}");
        assert!(!debug.contains("super-secret-pw"), "{debug}");
        assert!(debug.contains("alice"), "{debug}");
        let ldap = crate::ldap::LdapConfig::new("127.0.0.1:389", "dc=example")
            .with_search_bind("cn=svc,dc=example", "svc-secret-pw");
        let debug = format!("{ldap:?}");
        assert!(!debug.contains("svc-secret-pw"), "{debug}");
        assert!(debug.contains("redacted"), "{debug}");
    }

}
