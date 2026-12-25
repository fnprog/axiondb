//! TCP server wrapper exposing `axion-schema` over PostgreSQL Wire Protocol v3 (`axion-pgwire`).

pub mod admin;
mod admin_auth;
pub mod audit;
pub mod auth;
mod copy;
mod json;
pub mod jwt;
pub mod ldap;
mod online_backup;
pub mod oidc;
mod persist;
pub mod protocol;

use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::Environment;
use axion_metrics::Metrics;

pub use admin::{
    spawn_admin_http_server, spawn_admin_http_server_with_shutdown, AdminHttpServer, AdminState,
};
pub use admin_auth::{
    match_admin_token, validate_admin_auth, AdminIdentity, AdminScopes, AdminTokenEntry,
};
pub use audit::{AuditLog, AuditRecord};
use axion_schema::{QueryResult, RowFilter, SchemaError, TableEngine};

pub use auth::{
    check_session_sql_permission, check_sql_permission, check_sql_read_only,
    extract_index_refs, extract_table_refs,
    load_client_tls_config, load_client_tls_config_with_identity, load_system_client_tls_config,
    load_system_client_tls_config_with_identity, load_tls_config, ApiKeyError, ApiKeyMetadata,
    ApiKeySpec, ApiKeyStore, ClaimRowPolicy, CreatedApiKey, PgAuthConfig, PgRole, PgServerConfig,
    PgSession, SCRAM_SHA_256, SQLSTATE_QUOTA_EXCEEDED,
};
pub use axion_metrics::{
    timeout_exceeded, CancellationToken, MetricKind, MetricSample, Metrics as StructuredMetrics,
    QosError, QosLease, QosLimits, QosRegistry, QuotaExceeded, QuotaLimits, QuotaRegistry,
    QuotaResource, QuotaUsage, ServiceClass,
};
pub use jwt::{JwtAlgorithm, JwtConfig, JwtError, JwtIdentity};
pub use ldap::{
    resolve_group_role, AuthError, AuthenticatedIdentity, LdapAuthenticator, LdapBindMode,
    LdapConfig, LdapTlsMode, PasswordAuthenticator, StaticAuthenticator,
};
pub use oidc::{HttpResponse, OidcConfig, OidcHttpTransport, OidcRuntime, StdOidcHttpTransport};
pub use online_backup::{
    OnlineBackupConfig, OnlineBackupError, OnlineBackupJob, OnlineBackupJobProgress,
    OnlineBackupJobState, OnlineBackupSummary, DEFAULT_MAX_JOB_HISTORY,
};
use online_backup::{EngineOnlineBackup, OnlineBackupHook};


/// Optional hook that lets a frontend route eligible read-only SQL through a
/// shared hybrid engine while the shared engine mutex is held. Returning
/// `Ok(None)` falls back to the normal row engine execution path; `Ok(Some)`
/// supplies the complete statement result. Mutations/writes must return
/// `Ok(None)` so group commit, WAL capture, and HA replication stay intact.
pub trait SqlRoutingHook<E: Environment>: Send + Sync {
    fn route_sql(
        &self,
        engine: &mut TableEngine<E>,
        sql: &str,
        filters: &[RowFilter],
    ) -> Result<Option<Vec<QueryResult>>, SchemaError>;

    /// Cheap eligibility check used to decide whether a batch of jobs can use
    /// the routed read path without splitting group-commit write batches.
    fn can_route(&self, _sql: &str, _filters: &[RowFilter]) -> bool {
        false
    }
}

/// Synchronous HA replication hook invoked by the SQL committer after a mutating
/// group batch is flushed locally and before any client result is acknowledged.
/// `replicate` must return Ok only after the required quorum has durably applied
/// the frames; failure must fence the primary and surface an error to clients.
pub trait HaReplicationHook: Send + Sync {
    /// Returns Err when this node has been fenced and must reject execution.
    fn check_fenced(&self) -> Result<(), String> {
        Ok(())
    }

    /// Dynamic read-only role (auto standby before winning election). Read-only
    /// SQL is still allowed; mutating SQL is rejected with SQLSTATE 42501.
    fn is_read_only(&self) -> bool {
        false
    }

    /// Optional read-consistency guard run before SQL execution (for example a
    /// bounded-staleness standby read check). Runs outside the engine mutex.
    fn check_read(&self) -> Result<(), String> {
        Ok(())
    }

    /// Synchronously replicate exact WAL frames and wait for the configured quorum.
    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String>;
}

pub use protocol::{
    serve_stream, serve_stream_with_config, PgBackendOutcome, PgBackendServer, PgClient,
    PgCopyIn, PgCopyOut, PgQueryOutput, DEFAULT_MAX_PENDING_QUERIES,
};

/// Result of a graph SQL script executed through a [`GraphSqlHook`].
#[derive(Debug, Clone, PartialEq)]
pub struct GraphSqlOutcome {
    pub results: Vec<axion_schema::QueryResult>,
    pub in_transaction: bool,
}

/// Optional graph SQL routing hook for PGWire. Implementations own the graph backend and
/// enforce capability/read-only/policy decisions; PGWire keeps auth/RBAC/RLS fail-closed.
pub trait GraphSqlHook: Send + Sync {
    /// True when `sql` is graph SQL and must be dispatched to the graph backend.
    fn handles(&self, sql: &str) -> bool;
    /// True when the graph script may mutate the graph (used for read-only/RBAC checks).
    fn is_write(&self, sql: &str) -> bool;
    /// Executes graph SQL and returns row results plus graph transaction state.
    fn execute(
        &self,
        sql: &str,
        read_only: bool,
    ) -> Result<GraphSqlOutcome, axion_schema::SchemaError>;
    /// True when a graph transaction is currently active/aborted (for PGWire txn status).
    fn in_transaction(&self) -> bool {
        false
    }
}
use protocol::{serve_stream_with_committer_config, GroupCommitter};

/// Production CLI default for the in-memory audit ring (newest records kept).
pub const DEFAULT_AUDIT_MAX_ENTRIES: usize = 10_000;

pub struct PgServer<E: Environment + Send + 'static> {
    listener: TcpListener,
    committer: GroupCommitter<E>,
    engine: Arc<Mutex<TableEngine<E>>>,
    online_backup: Option<Arc<dyn OnlineBackupHook>>,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
    config: Arc<RwLock<PgServerConfig>>,
    active_connections: Arc<AtomicUsize>,
    auth_limiter: Arc<auth::AuthRateLimiter>,
    _marker: std::marker::PhantomData<E>,
}

struct ConnectionGuard {
    active: Arc<AtomicUsize>,
    metrics: Arc<Metrics>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let previous = self.active.fetch_sub(1, Ordering::SeqCst);
        let now = previous.saturating_sub(1);
        self.metrics
            .set("pgwire_connections_active", &[], now as u64);
    }
}

fn send_too_many_connections(stream: &mut TcpStream) {
    let mut body = Vec::with_capacity(96);
    body.push(b'S');
    body.extend_from_slice(b"FATAL\0");
    body.push(b'V');
    body.extend_from_slice(b"FATAL\0");
    body.push(b'C');
    body.extend_from_slice(b"53300\0");
    body.push(b'M');
    body.extend_from_slice(b"too many connections\0");
    body.push(0);
    let len = (body.len() + 4) as i32;
    let mut frame = Vec::with_capacity(body.len() + 5);
    frame.push(b'E');
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

fn apply_socket_timeouts(stream: &TcpStream, config: &PgServerConfig) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let read_timeout = match (config.read_timeout, config.idle_timeout) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    stream.set_read_timeout(read_timeout)?;
    stream.set_write_timeout(config.write_timeout)?;
    Ok(())
}

fn map_api_key_error(err: ApiKeyError) -> io::Error {
    let kind = match err {
        ApiKeyError::Storage(ref msg) if msg.contains("corrupt") => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, err.to_string())
}

fn keep_first(slot: &mut Option<io::Error>, result: io::Result<()>) {
    if let Err(err) = result {
        if slot.is_none() {
            *slot = Some(err);
        }
    }
}

fn online_backup_same(
    old: Option<&OnlineBackupConfig>,
    new: Option<&OnlineBackupConfig>,
) -> bool {
    match (old, new) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.repo_dir == b.repo_dir
                && a.prefix == b.prefix
                && a.incremental == b.incremental
                && a.async_default == b.async_default
                && a.max_job_history == b.max_job_history
                && a.key == b.key
                && a.source_data_dir == b.source_data_dir
                && a.source_data_key == b.source_data_key
                && a.jobs_file == b.jobs_file
                && a.key_provider.is_some() == b.key_provider.is_some()
        }
        _ => false,
    }
}

fn validate_reload_config(
    old: &PgServerConfig,
    new: &PgServerConfig,
) -> Result<(), String> {
    let mut immutable = Vec::new();
    macro_rules! check_immutable {
        ($field:ident) => {
            if old.$field != new.$field {
                immutable.push(stringify!($field));
            }
        };
    }
    check_immutable!(api_keys_file);
    check_immutable!(audit_file);
    check_immutable!(quota_file);
    check_immutable!(metrics_file);
    check_immutable!(max_connections);
    check_immutable!(audit_max_entries);
    check_immutable!(max_pending_queries);
    check_immutable!(read_timeout);
    check_immutable!(write_timeout);
    check_immutable!(idle_timeout);
    check_immutable!(shutdown_grace);
    check_immutable!(auth_max_failures);
    check_immutable!(auth_failure_window_secs);
    check_immutable!(auth_lockout_secs);
    check_immutable!(state_flush_interval);
    check_immutable!(online_backup_jobs_file);
    if !online_backup_same(old.online_backup.as_ref(), new.online_backup.as_ref()) {
        immutable.push("online_backup");
    }
    if !immutable.is_empty() {
        return Err(format!(
            "cannot reload immutable server config field(s): {} (restart required)",
            immutable.join(", ")
        ));
    }
    if new.require_tls && new.tls.is_none() {
        return Err("cannot reload require_tls without tls configuration".to_string());
    }
    crate::admin_auth::validate_admin_auth(&new.admin_token, &new.admin_tokens)?;
    Ok(())
}

impl<E: Environment + Send + 'static> PgServer<E> {
    pub fn bind<A: ToSocketAddrs>(addr: A, engine: Arc<Mutex<TableEngine<E>>>) -> io::Result<Self>
    where
        E::File: Send,
    {
        Self::bind_with_config(addr, engine, PgServerConfig::default())
    }

    pub fn bind_with_config<A: ToSocketAddrs>(
        addr: A,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: PgServerConfig,
    ) -> io::Result<Self>
    where
        E::File: Send,
    {
        Self::bind_with_config_and_router(addr, engine, config, None)
    }

    /// Like [`Self::bind_with_config`], with an optional SQL routing hook used by
    /// the facade server to route eligible single-table SELECTs through
    /// `HybridTable` while keeping writes/transactions/HA on the row engine.
    pub fn bind_with_config_and_router<A: ToSocketAddrs>(
        addr: A,
        engine: Arc<Mutex<TableEngine<E>>>,
        mut config: PgServerConfig,
        router: Option<Arc<dyn SqlRoutingHook<E>>>,
    ) -> io::Result<Self>
    where
        E::File: Send,
    {
        crate::admin_auth::validate_admin_auth(&config.admin_token, &config.admin_tokens)
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        if config.audit_max_entries == Some(0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "audit_max_entries must be > 0",
            ));
        }
        if config.max_pending_queries == Some(0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_pending_queries must be > 0",
            ));
        }
        let max_pending_queries = config
            .max_pending_queries
            .unwrap_or(DEFAULT_MAX_PENDING_QUERIES);
        let listener = TcpListener::bind(addr)?;
        let metrics = Arc::new(Metrics::new());

        if let Some(path) = config.metrics_file.clone() {
            if path.exists() {
                metrics
                    .load_json_file(&path)
                    .map_err(|err| io::Error::new(err.kind(), format!("metrics {}: {err}", path.display())))?;
            }
        }

        let audit = if let Some(path) = config.audit_file.clone() {
            let mut log = AuditLog::new();
            log.set_max_entries(config.audit_max_entries);
            if path.exists() {
                log.load_jsonl_file(&path)?;
            }
            log.set_file_path(&path);
            Arc::new(log)
        } else {
            let log = AuditLog::new();
            log.set_max_entries(config.audit_max_entries);
            Arc::new(log)
        };

        if let Some(path) = config.api_keys_file.clone() {
            if path.exists() {
                let store = ApiKeyStore::load_file(&path).map_err(map_api_key_error)?;
                config.api_keys = Arc::new(store);
            } else {
                config.api_keys.set_persist_path(&path);
                config
                    .api_keys
                    .persist_file(&path)
                    .map_err(map_api_key_error)?;
            }
        }

        if let Some(path) = config.quota_file.clone() {
            if path.exists() {
                config
                    .quotas
                    .load_json_file(&path)
                    .map_err(|err| io::Error::new(err.kind(), format!("quotas {}: {err}", path.display())))?;
            }
            config.quotas.set_persist_path(&path);
        }

        metrics.set("pgwire_connections_active", &[], 0);
        metrics.set(
            "pgwire_connections_limit",
            &[],
            config.max_connections.unwrap_or(0) as u64,
        );

        let active_connections = Arc::new(AtomicUsize::new(0));
        let auth_limiter = Arc::new(auth::AuthRateLimiter::new(
            config.auth_max_failures,
            config.auth_failure_window_secs,
            config.auth_lockout_secs,
        ));
        let committer = GroupCommitter::spawn_with_metrics(
            Arc::clone(&engine),
            Arc::clone(&metrics),
            Arc::clone(&active_connections),
            config.ha_hook.clone(),
            config.graph_hook.clone(),
            config.read_only,
            max_pending_queries,
            router,
        );
        let online_backup: Option<Arc<dyn OnlineBackupHook>> =
            match config.online_backup.as_ref() {
                Some(backup_config) => {
                    let mut backup_config = backup_config.clone();
                    if backup_config.jobs_file.is_none() {
                        backup_config.jobs_file = config.online_backup_jobs_file.clone();
                    }
                    Some(Arc::new(EngineOnlineBackup::new(
                        Arc::clone(&engine),
                        backup_config,
                        Arc::clone(&metrics),
                        Arc::clone(&audit),
                    )?) as Arc<dyn OnlineBackupHook>)
                }
                None => None,
            };
        Ok(Self {
            listener,
            committer,
            engine,
            online_backup,
            metrics,
            audit,
            config: Arc::new(RwLock::new(config)),
            active_connections,
            auth_limiter,
            _marker: std::marker::PhantomData,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Returns the structured metrics registry for this server.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Returns the server-wide audit trail.
    pub fn audit_log(&self) -> Arc<AuditLog> {
        Arc::clone(&self.audit)
    }

    fn config_snapshot(&self) -> PgServerConfig {
        self.config
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Returns the shared quota registry for inspection or resets.
    pub fn quotas(&self) -> Arc<QuotaRegistry> {
        Arc::clone(&self.config_snapshot().quotas)
    }

    /// Returns the shared API-key store for revoke/list/inspect operations.
    pub fn api_keys(&self) -> Arc<ApiKeyStore> {
        Arc::clone(&self.config_snapshot().api_keys)
    }

    /// Returns the shared QoS registry for cancel/introspection operations.
    pub fn qos(&self) -> Arc<QosRegistry> {
        Arc::clone(&self.config_snapshot().qos)
    }

    /// Returns a snapshot of the active server configuration.
    pub fn config(&self) -> PgServerConfig {
        self.config_snapshot()
    }

    /// Atomically swaps reloadable settings for new connections.
    /// Reloadable fields: `auth`, `authenticator`, `tls`, `require_tls`, `admin_tls`,
    /// `admin_token`, `admin_tokens`, `jwt`. All other fields keep their startup values;
    /// changes to comparable immutable fields (state file paths, timeouts, connection cap,
    /// online backup) are rejected with `InvalidInput`. Existing connections keep their old snapshot.
    pub fn reload_config(&self, new_config: PgServerConfig) -> io::Result<()> {
        let mut guard = self.config.write().map_err(|_| {
            io::Error::new(io::ErrorKind::Other, "PgServer config lock poisoned")
        })?;
        validate_reload_config(&guard, &new_config)
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        guard.auth = new_config.auth;
        guard.authenticator = new_config.authenticator;
        guard.tls = new_config.tls;
        guard.require_tls = new_config.require_tls;
        guard.admin_tls = new_config.admin_tls;
        guard.admin_token = new_config.admin_token;
        guard.admin_tokens = new_config.admin_tokens;
        guard.jwt = new_config.jwt;
        Ok(())
    }

    /// Runs `f` while holding the same engine lock used by SQL group execution.
    /// Queries block until `f` returns; do not call back into server SQL from `f`.
    pub fn run_exclusive<R>(&self, f: impl FnOnce(&mut TableEngine<E>) -> R) -> io::Result<R> {
        let mut guard = self
            .engine
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "TableEngine mutex poisoned"))?;
        Ok(f(&mut guard))
    }

    /// Runs an online backup using the configured repository/key, acquiring exclusive
    /// access to the engine mutex.
    pub fn create_online_backup(
        &self,
        incremental: Option<bool>,
    ) -> Result<OnlineBackupSummary, OnlineBackupError> {
        match &self.online_backup {
            Some(hook) => hook.create(incremental),
            None => Err(OnlineBackupError::NotConfigured),
        }
    }

    /// Spawns the HTTP/JSON admin surface for this server (health/metrics/config/audit/keys/quotas).
    pub fn spawn_admin_http_server(&self, addr: &str) -> io::Result<AdminHttpServer> {
        self.spawn_admin_http_server_impl(addr, None)
    }

    /// Like `spawn_admin_http_server`, but stops accepting when the shared `shutdown` flag is set.
    pub fn spawn_admin_http_server_with_shutdown(
        &self,
        addr: &str,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
    ) -> io::Result<AdminHttpServer> {
        self.spawn_admin_http_server_impl(addr, Some(shutdown))
    }

    fn spawn_admin_http_server_impl(
        &self,
        addr: &str,
        shutdown: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> io::Result<AdminHttpServer> {
        let mut state = AdminState::from_shared_config(
            Arc::clone(&self.config),
            Arc::clone(&self.metrics),
            Arc::clone(&self.audit),
        );
        state.online_backup = self.online_backup.clone();
        match shutdown {
            Some(flag) => admin::spawn_admin_http_server_with_shutdown(addr, state, flag),
            None => admin::spawn_admin_http_server(addr, state),
        }
    }

    /// Persists configured operational state (API keys, audit, quotas, metrics) atomically.
    /// Unconfigured components are skipped. API-key/audit writes already sync per mutation;
    /// quota/metrics snapshots are typically periodic or flushed here and on shutdown.
    pub fn flush_ops_state(&self) -> io::Result<()> {
        let config = self.config_snapshot();
        let mut first_error = None;
        if let Some(path) = &config.metrics_file {
            keep_first(&mut first_error, self.metrics.persist_json_file(path));
        }
        if config.audit_file.is_some() {
            keep_first(&mut first_error, self.audit.flush_file());
        }
        if config.quota_file.is_some() {
            keep_first(&mut first_error, config.quotas.persist_configured());
        }
        if config.api_keys_file.is_some() {
            keep_first(
                &mut first_error,
                config
                    .api_keys
                    .persist_configured()
                    .map_err(map_api_key_error),
            );
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// True when a configured durable component (audit/quota/metrics) has unsaved changes.
    pub fn has_dirty_ops_state(&self) -> bool {
        let config = self.config_snapshot();
        (config.audit_file.is_some() && self.audit.is_dirty())
            || (config.quota_file.is_some() && config.quotas.is_dirty())
            || (config.metrics_file.is_some() && self.metrics.is_dirty())
    }

    /// Persists only dirty configured components; returns true when a write was attempted.
    /// API-key mutations are already synchronous and are not rewritten here.
    pub fn flush_ops_state_if_dirty(&self) -> io::Result<bool> {
        let config = self.config_snapshot();
        let mut attempted = false;
        let mut first_error = None;
        if config.audit_file.is_some() && self.audit.is_dirty() {
            attempted = true;
            keep_first(&mut first_error, self.audit.flush_file());
        }
        if config.quota_file.is_some() && config.quotas.is_dirty() {
            attempted = true;
            keep_first(&mut first_error, config.quotas.persist_configured());
        }
        if let Some(path) = &config.metrics_file {
            if self.metrics.is_dirty() {
                attempted = true;
                keep_first(&mut first_error, self.metrics.persist_json_file(path));
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(attempted),
        }
    }

    fn flush_periodic_ops_state(&self) {
        if let Err(err) = self.flush_ops_state_if_dirty() {
            self.metrics
                .inc("pgwire_ops_state_flush_errors_total", &[], 1);
            eprintln!("axion-pgwire: periodic operational state flush failed: {err}");
        }
    }

    fn flush_shutdown_ops_state(&self) -> io::Result<()> {
        let result = self.flush_ops_state();
        if let Err(err) = &result {
            self.metrics
                .inc("pgwire_ops_state_flush_errors_total", &[], 1);
            eprintln!("axion-pgwire: shutdown operational state flush failed: {err}");
        }
        result
    }

    fn try_acquire_connection(&self) -> Option<ConnectionGuard> {
        let max_connections = self.config_snapshot().max_connections;
        if let Some(max) = max_connections {
            let mut current = self.active_connections.load(Ordering::SeqCst);
            loop {
                if current >= max {
                    return None;
                }
                match self.active_connections.compare_exchange_weak(
                    current,
                    current + 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
        } else {
            self.active_connections.fetch_add(1, Ordering::SeqCst);
        }
        let active = self.active_connections.load(Ordering::SeqCst);
        self.metrics
            .set("pgwire_connections_active", &[], active as u64);
        self.metrics.inc("pgwire_connections_total", &[], 1);
        Some(ConnectionGuard {
            active: Arc::clone(&self.active_connections),
            metrics: Arc::clone(&self.metrics),
        })
    }

    fn reject_over_limit(&self, stream: &mut TcpStream) {
        self.metrics.inc(
            "pgwire_connections_rejected_total",
            &[("reason", "max_connections")],
            1,
        );
        send_too_many_connections(stream);
        let _ = stream.shutdown(std::net::Shutdown::Both);
    }

    /// Accepts and handles a single client connection synchronously on the calling thread.
    pub fn accept_one(&self) -> io::Result<()>
    where
        E::File: Send,
    {
        let (mut stream, _peer) = self.listener.accept()?;
        let config = self.config_snapshot();
        apply_socket_timeouts(&stream, &config)?;
        let Some(guard) = self.try_acquire_connection() else {
            self.reject_over_limit(&mut stream);
            return Ok(());
        };
        let _guard = guard;
        serve_stream_with_committer_config(
            stream,
            &self.committer,
            &config,
            &self.audit,
            &self.metrics,
            &self.auth_limiter,
        )
    }

    /// Runs the accept loop forever, spawning one thread per client connection.
    pub fn serve_forever(&self) -> io::Result<()>
    where
        E::File: Send,
    {
        self.serve_loop(None).map(|_| ())
    }

    /// Runs a polled accept loop that stops accepting when `shutdown` becomes `true`,
    /// drains active handlers for a bounded grace period, then flushes operational state.
    pub fn serve_with_shutdown(&self, shutdown: Arc<AtomicBool>) -> io::Result<()>
    where
        E::File: Send,
    {
        self.serve_loop(Some(shutdown)).map(|_| ())
    }

    fn serve_loop(&self, shutdown: Option<Arc<AtomicBool>>) -> io::Result<()>
    where
        E::File: Send,
    {
        let flush_interval = self
            .config_snapshot()
            .state_flush_interval
            .filter(|interval| !interval.is_zero());
        let polled = shutdown.is_some() || flush_interval.is_some();
        self.listener.set_nonblocking(polled)?;
        let mut handles: Vec<thread::JoinHandle<()>> = Vec::new();
        let mut last_flush = Instant::now();
        loop {
            if let Some(flag) = &shutdown {
                if flag.load(Ordering::SeqCst) {
                    break;
                }
            }
            if let Some(interval) = flush_interval {
                if last_flush.elapsed() >= interval {
                    self.flush_periodic_ops_state();
                    last_flush = Instant::now();
                }
            }
            match self.listener.accept() {
                Ok((mut stream, _peer)) => {
                    if let Some(flag) = &shutdown {
                        if flag.load(Ordering::SeqCst) {
                            let _ = stream.shutdown(std::net::Shutdown::Both);
                            break;
                        }
                    }
                    let config = self.config_snapshot();
                    if let Err(_err) = apply_socket_timeouts(&stream, &config) {
                        let _ = stream.shutdown(std::net::Shutdown::Both);
                        continue;
                    }
                    let Some(guard) = self.try_acquire_connection() else {
                        self.reject_over_limit(&mut stream);
                        continue;
                    };
                    let committer = self.committer.clone();
                    let audit = Arc::clone(&self.audit);
                    let metrics = Arc::clone(&self.metrics);
                    let auth_limiter = Arc::clone(&self.auth_limiter);
                    handles.push(thread::spawn(move || {
                        let _guard = guard;
                        let _ = serve_stream_with_committer_config(
                            stream,
                            &committer,
                            &config,
                            &audit,
                            &metrics,
                            &auth_limiter,
                        );
                    }));
                    let mut i = 0;
                    while i < handles.len() {
                        if handles[i].is_finished() {
                            let handle = handles.remove(i);
                            let _ = handle.join();
                        } else {
                            i += 1;
                        }
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if polled {
                        thread::sleep(Duration::from_millis(5));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }

        if shutdown.is_some() {
            let grace = self
                .config_snapshot()
                .shutdown_grace
                .unwrap_or_else(|| Duration::from_secs(5));
            let deadline = Instant::now() + grace;
            loop {
                let mut i = 0;
                while i < handles.len() {
                    if handles[i].is_finished() {
                        let handle = handles.remove(i);
                        let _ = handle.join();
                    } else {
                        i += 1;
                    }
                }
                if self.active_connections.load(Ordering::SeqCst) == 0
                    || Instant::now() >= deadline
                {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            for handle in handles {
                if handle.is_finished() {
                    let _ = handle.join();
                }
            }
        }

        self.flush_shutdown_ops_state()
    }
}
