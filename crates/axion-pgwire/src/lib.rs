//! TCP server wrapper exposing `axion-schema` over PostgreSQL Wire Protocol v3 (`axion-pgwire`).

pub mod admin;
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
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::Environment;
use axion_metrics::Metrics;

pub use admin::{spawn_admin_http_server, AdminHttpServer, AdminState};
pub use audit::{AuditLog, AuditRecord};
use axion_schema::TableEngine;

pub use auth::{
    check_session_sql_permission, check_sql_permission, extract_index_refs, extract_table_refs,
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
    resolve_group_role, AuthError, AuthenticatedIdentity, LdapAuthenticator, LdapConfig,
    LdapTlsMode, PasswordAuthenticator, StaticAuthenticator,
};
pub use oidc::{HttpResponse, OidcConfig, OidcHttpTransport, OidcRuntime, StdOidcHttpTransport};
pub use online_backup::{
    OnlineBackupConfig, OnlineBackupError, OnlineBackupSummary,
};
use online_backup::{EngineOnlineBackup, OnlineBackupHook};
pub use protocol::{
    serve_stream, serve_stream_with_config, PgClient, PgCopyIn, PgCopyOut, PgQueryOutput,
};
use protocol::{serve_stream_with_committer_config, GroupCommitter};

pub struct PgServer<E: Environment + Send + 'static> {
    listener: TcpListener,
    committer: GroupCommitter,
    engine: Arc<Mutex<TableEngine<E>>>,
    online_backup: Option<Arc<dyn OnlineBackupHook>>,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
    config: PgServerConfig,
    active_connections: Arc<AtomicUsize>,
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
        mut config: PgServerConfig,
    ) -> io::Result<Self>
    where
        E::File: Send,
    {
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
            if path.exists() {
                log.load_jsonl_file(&path)?;
            }
            log.set_file_path(&path);
            Arc::new(log)
        } else {
            Arc::new(AuditLog::new())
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

        let committer = GroupCommitter::spawn_with_metrics(Arc::clone(&engine), Arc::clone(&metrics));
        let online_backup: Option<Arc<dyn OnlineBackupHook>> =
            config.online_backup.as_ref().map(|backup_config| {
                Arc::new(EngineOnlineBackup::new(
                    Arc::clone(&engine),
                    backup_config.clone(),
                )) as Arc<dyn OnlineBackupHook>
            });
        Ok(Self {
            listener,
            committer,
            engine,
            online_backup,
            metrics,
            audit,
            config,
            active_connections: Arc::new(AtomicUsize::new(0)),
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

    /// Returns the shared quota registry for inspection or resets.
    pub fn quotas(&self) -> Arc<QuotaRegistry> {
        Arc::clone(&self.config.quotas)
    }

    /// Returns the shared API-key store for revoke/list/inspect operations.
    pub fn api_keys(&self) -> Arc<ApiKeyStore> {
        Arc::clone(&self.config.api_keys)
    }

    /// Returns the shared QoS registry for cancel/introspection operations.
    pub fn qos(&self) -> Arc<QosRegistry> {
        Arc::clone(&self.config.qos)
    }

    /// Returns the active server configuration.
    pub fn config(&self) -> &PgServerConfig {
        &self.config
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
        let mut state = AdminState::from_config(
            &self.config,
            Arc::clone(&self.metrics),
            Arc::clone(&self.audit),
        );
        state.online_backup = self.online_backup.clone();
        admin::spawn_admin_http_server(addr, state)
    }

    /// Persists configured operational state (API keys, audit, quotas, metrics) atomically.
    /// Unconfigured components are skipped. API-key/audit writes already sync per mutation;
    /// quota/metrics snapshots are typically periodic or flushed here and on shutdown.
    pub fn flush_ops_state(&self) -> io::Result<()> {
        let mut first_error = None;
        if let Some(path) = &self.config.metrics_file {
            keep_first(&mut first_error, self.metrics.persist_json_file(path));
        }
        if self.config.audit_file.is_some() {
            keep_first(&mut first_error, self.audit.flush_file());
        }
        if self.config.quota_file.is_some() {
            keep_first(&mut first_error, self.config.quotas.persist_configured());
        }
        if self.config.api_keys_file.is_some() {
            keep_first(
                &mut first_error,
                self.config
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
        (self.config.audit_file.is_some() && self.audit.is_dirty())
            || (self.config.quota_file.is_some() && self.config.quotas.is_dirty())
            || (self.config.metrics_file.is_some() && self.metrics.is_dirty())
    }

    /// Persists only dirty configured components; returns true when a write was attempted.
    /// API-key mutations are already synchronous and are not rewritten here.
    pub fn flush_ops_state_if_dirty(&self) -> io::Result<bool> {
        let mut attempted = false;
        let mut first_error = None;
        if self.config.audit_file.is_some() && self.audit.is_dirty() {
            attempted = true;
            keep_first(&mut first_error, self.audit.flush_file());
        }
        if self.config.quota_file.is_some() && self.config.quotas.is_dirty() {
            attempted = true;
            keep_first(&mut first_error, self.config.quotas.persist_configured());
        }
        if let Some(path) = &self.config.metrics_file {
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
        if let Some(max) = self.config.max_connections {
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
    pub fn accept_one(&self) -> io::Result<()> {
        let (mut stream, _peer) = self.listener.accept()?;
        apply_socket_timeouts(&stream, &self.config)?;
        let Some(guard) = self.try_acquire_connection() else {
            self.reject_over_limit(&mut stream);
            return Ok(());
        };
        let _guard = guard;
        serve_stream_with_committer_config(
            stream,
            &self.committer,
            &self.config,
            &self.audit,
            &self.metrics,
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
            .config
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
                    if let Err(_err) = apply_socket_timeouts(&stream, &self.config) {
                        let _ = stream.shutdown(std::net::Shutdown::Both);
                        continue;
                    }
                    let Some(guard) = self.try_acquire_connection() else {
                        self.reject_over_limit(&mut stream);
                        continue;
                    };
                    let committer = self.committer.clone();
                    let config = self.config.clone();
                    let audit = Arc::clone(&self.audit);
                    let metrics = Arc::clone(&self.metrics);
                    handles.push(thread::spawn(move || {
                        let _guard = guard;
                        let _ = serve_stream_with_committer_config(
                            stream, &committer, &config, &audit, &metrics,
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
                .config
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
