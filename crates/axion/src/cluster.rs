//! Sharded SQL HTTP and PostgreSQL Wire Protocol frontends over
//! `axion_sharding::SqlShardCluster`.
//!
//! Sharded mode is a separate listener set from the single-engine PGWire/SQL HTTP
//! server so ordinary `server`, `server+ha`, and HA `cluster` deployments keep
//! their existing behavior. It exposes the documented sharded SQL subset over:
//! - SQL HTTP: `POST /query` `{"sql":"...", "max_rows": N}`, `/health`,
//!   `/metadata`, `/tables` with bearer/X-API-Key auth, read-only and limits.
//! - PGWire (v3): simple + extended query protocol, positional parameters,
//!   SCRAM/RBAC/TLS/QoS/audit reused from `axion-pgwire` via `PgBackendServer`,
//!   buffered explicit transactions committed through the shard router's 2PC
//!   coordinator, and fail-closed read-only/RLS checks.
//!
//! Optional networked Raft control plane (`ControlPlaneNode`) replicates
//! membership, routing table, coordinator 2PC intents/decisions and txn-id
//! high-water over TCP; without it, local mirrored coordinator dirs remain.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rustls::{ServerConnection, StreamOwned};

use axion_hal::{IoError, OsEnv};
use axion_pgwire::auth::check_sql_read_only;
use axion_pgwire::{PgBackendOutcome, PgBackendServer, PgServerConfig};
use axion_schema::{ColumnType, QueryResult, RowFilter, SchemaError, Value};
use axion_sharding::{
    split_sql_statements, ControlPlaneClient, ControlPlaneConfig, ControlPlaneNode,
    RemoteCoordinator, RouterError, ShardReplication, SqlShardCluster, TcpShardReplicator,
};
use axion_sql_http::json::{json_escape_into, parse_json};
use axion_sql_http::SqlHttpConfig;

use crate::error::AxionError;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADER_COUNT: usize = 100;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);
const CONTROL_BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(15);

/// Configuration for the sharded SQL HTTP listener.
pub struct ShardedClusterServeConfig {
    pub http_addr: String,
    pub sql_http: SqlHttpConfig,
    pub shutdown_grace: Duration,
}

impl std::fmt::Debug for ShardedClusterServeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedClusterServeConfig")
            .field("http_addr", &self.http_addr)
            .field("sql_http", &self.sql_http)
            .field("shutdown_grace", &self.shutdown_grace)
            .finish()
    }
}

/// Configuration for the sharded PGWire listener.
pub struct ShardedPgConfig {
    pub pg_addr: String,
    pub pg_config: PgServerConfig,
    /// Optional SQL text byte limit (reuses `sql_http_max_sql_bytes` from CLI).
    pub max_sql_bytes: Option<usize>,
}

impl std::fmt::Debug for ShardedPgConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedPgConfig")
            .field("pg_addr", &self.pg_addr)
            .field("pg_config", &self.pg_config)
            .field("max_sql_bytes", &self.max_sql_bytes)
            .finish()
    }
}

/// Complete configuration for a sharded cluster node serving SQL HTTP and/or
/// PGWire, optionally attached to a networked Raft control plane.
pub struct ShardedClusterNodeServeConfig {
    pub http: Option<ShardedClusterServeConfig>,
    pub pg: Option<ShardedPgConfig>,
    pub control: Option<ControlPlaneConfig>,
    /// Optional per-shard synchronous replica address lists (empty inner vec = no replicas).
    pub shard_replicas: Vec<Vec<String>>,
    pub shard_replica_token: Option<String>,
    /// Optional client TLS config for replicating to TLS-only shard replicas.
    pub shard_replica_tls: Option<Arc<rustls::ClientConfig>>,
    pub shutdown_grace: Duration,
}

impl std::fmt::Debug for ShardedClusterNodeServeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedClusterNodeServeConfig")
            .field("http", &self.http)
            .field("pg", &self.pg)
            .field("control", &self.control)
            .field("shard_replicas", &self.shard_replicas)
            .field("shard_replica_token_configured", &self.shard_replica_token.is_some())
            .field("shard_replica_tls_configured", &self.shard_replica_tls.is_some())
            .field("shutdown_grace", &self.shutdown_grace)
            .finish()
    }
}

#[derive(Default)]
struct PgTxnState {
    in_txn: bool,
    aborted: bool,
    pending: Vec<String>,
    /// Pending DML length at each active savepoint, in creation order.
    savepoints: Vec<(String, usize)>,
}

struct ClusterRuntime {
    cluster: SqlShardCluster<OsEnv>,
    sessions: BTreeMap<u64, PgTxnState>,
}

struct HttpState {
    runtime: Arc<Mutex<ClusterRuntime>>,
    config: SqlHttpConfig,
    active: Arc<AtomicUsize>,
    control: Arc<Mutex<Option<ControlPlaneNode>>>,
}

/// Running sharded cluster server over disk-backed shards and coordinator journal.
pub struct ShardedSqlServer {
    /// Primary local address (HTTP when configured, otherwise PGWire).
    addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    pg_addr: Option<SocketAddr>,
    shutdown: Arc<AtomicBool>,
    runtime: Arc<Mutex<ClusterRuntime>>,
    accept_thread: Option<JoinHandle<()>>,
    pg_accept_thread: Option<JoinHandle<()>>,
    active: Arc<AtomicUsize>,
    pg_active: Arc<AtomicUsize>,
    grace: Duration,
    pg_backend: Option<Arc<PgBackendServer>>,
    control: Arc<Mutex<Option<ControlPlaneNode>>>,
    stopped: bool,
}

impl ShardedSqlServer {
    /// Opens disk-backed shard/coordinator directories and binds the sharded SQL
    /// HTTP listener. Binding is synchronous; returned address is immediately usable.
    pub fn bind_disk(
        shard_dirs: &[PathBuf],
        coordinator_dirs: &[PathBuf],
        config: ShardedClusterServeConfig,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, AxionError> {
        let grace = config.shutdown_grace;
        let node = ShardedClusterNodeServeConfig {
            http: Some(config),
            pg: None,
            control: None,
            shard_replicas: Vec::new(),
            shard_replica_token: None,
            shard_replica_tls: None,
            shutdown_grace: grace,
        };
        Self::bind_node_disk(shard_dirs, coordinator_dirs, node, shutdown)
    }

    /// Opens disk-backed shard/coordinator directories, optionally starts the
    /// networked Raft control plane, and binds HTTP and/or PGWire listeners.
    pub fn bind_node_disk(
        shard_dirs: &[PathBuf],
        coordinator_dirs: &[PathBuf],
        config: ShardedClusterNodeServeConfig,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, AxionError> {
        if config.http.is_none() && config.pg.is_none() {
            return Err(AxionError::ServerConfig(
                "sharded cluster node requires cluster_http_addr and/or cluster_pg_addr".to_string(),
            ));
        }
        let control: Arc<Mutex<Option<ControlPlaneNode>>> = Arc::new(Mutex::new(None));
        let network_client: Option<Arc<ControlPlaneClient>> =
            if let Some(control_cfg) = config.control.clone() {
                let control_shutdown = Arc::new(AtomicBool::new(false));
                let node = ControlPlaneNode::start(control_cfg, control_shutdown)
                    .map_err(|e| AxionError::ServerConfig(format!("start cluster control plane: {e}")))?;
                let client = Arc::new(node.client().map_err(AxionError::ServerConfig)?);
                // Wait for a quorum-confirmed leader before opening/repairing the sharded router.
                let deadline = Instant::now() + CONTROL_BOOTSTRAP_TIMEOUT;
                loop {
                    if shutdown.load(Ordering::SeqCst) {
                        let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                        let _ = guard.take();
                        return Err(AxionError::ServerConfig(
                            "cluster control plane bootstrap interrupted by shutdown".to_string(),
                        ));
                    }
                    match client.metadata() {
                        Ok(_) => break,
                        Err(err) => {
                            if Instant::now() >= deadline {
                                let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                                let _ = guard.take();
                                return Err(AxionError::ServerConfig(format!(
                                    "cluster control plane did not elect a quorum leader within {}s: {err}",
                                    CONTROL_BOOTSTRAP_TIMEOUT.as_secs()
                                )));
                            }
                            thread::sleep(Duration::from_millis(20));
                        }
                    }
                }
                let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                *guard = Some(node);
                drop(guard);
                Some(client)
            } else {
                None
            };
        let shard_replicator: Option<Arc<dyn ShardReplication>> =
            if config.shard_replicas.iter().any(|addrs| !addrs.is_empty()) {
                if config.shard_replicas.len() != shard_dirs.len() {
                    let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(mut node) = guard.take() {
                        node.stop();
                    }
                    return Err(AxionError::ServerConfig(format!(
                        "shard replication config has {} shard lists but cluster has {} shards",
                        config.shard_replicas.len(),
                        shard_dirs.len()
                    )));
                }
                let mut repl = TcpShardReplicator::new(
                    config.shard_replicas.clone(),
                    config.shard_replica_token.clone(),
                    Duration::from_secs(5),
                )
                .map_err(|e| {
                    let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(mut node) = guard.take() {
                        node.stop();
                    }
                    AxionError::ServerConfig(format!("invalid shard replication config: {e}"))
                })?;
                if let Some(tls) = config.shard_replica_tls.clone() {
                    repl = repl.with_tls(tls, None);
                }
                Some(Arc::new(repl) as Arc<dyn ShardReplication>)
            } else {
                None
            };
        let cluster_result = match &network_client {
            Some(client) => {
                let network: Arc<dyn RemoteCoordinator> = client.clone();
                SqlShardCluster::open_disk_dirs_with_network(shard_dirs, coordinator_dirs, network)
            }
            None => SqlShardCluster::open_disk_dirs(shard_dirs, coordinator_dirs),
        };
        let cluster = match cluster_result {
            Ok(mut cluster) => {
                if let Some(repl) = shard_replicator.clone() {
                    cluster.attach_shard_replication(repl);
                }
                if network_client.is_some() || shard_replicator.is_some() {
                    if let Err(err) = cluster.recover() {
                        let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(mut node) = guard.take() {
                            node.stop();
                        }
                        return Err(AxionError::ServerConfig(format!(
                            "open sharded cluster recovery: {err}"
                        )));
                    }
                }
                cluster
            }
            Err(err) => {
                let mut guard = control.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(mut node) = guard.take() {
                    node.stop();
                }
                return Err(AxionError::ServerConfig(format!("open sharded cluster: {err}")));
            }
        };
        let runtime = Arc::new(Mutex::new(ClusterRuntime {
            cluster,
            sessions: BTreeMap::new(),
        }));

        let active = Arc::new(AtomicUsize::new(0));
        let pg_active = Arc::new(AtomicUsize::new(0));
        let http_cfg = config.http;
        let pg_cfg = config.pg;
        let grace = config.shutdown_grace;
        // Bind and validate every configured listener before spawning any
        // accept thread so partial bind/config failures leave nothing running.
        let http_bound = if let Some(http) = http_cfg {
            let listener = TcpListener::bind(&http.http_addr).map_err(|e| {
                AxionError::ServerConfig(format!(
                    "failed to bind sharded SQL HTTP at {}: {e}",
                    http.http_addr
                ))
            })?;
            let addr = listener
                .local_addr()
                .map_err(|e| AxionError::Server(e.to_string()))?;
            listener
                .set_nonblocking(true)
                .map_err(|e| AxionError::Server(e.to_string()))?;
            Some((listener, addr, http.sql_http))
        } else {
            None
        };
        let pg_bound = if let Some(pg) = pg_cfg {
            let listener = TcpListener::bind(&pg.pg_addr).map_err(|e| {
                AxionError::ServerConfig(format!(
                    "failed to bind sharded PGWire at {}: {e}",
                    pg.pg_addr
                ))
            })?;
            let addr = listener
                .local_addr()
                .map_err(|e| AxionError::Server(e.to_string()))?;
            listener
                .set_nonblocking(true)
                .map_err(|e| AxionError::Server(e.to_string()))?;
            let backend = Arc::new(
                PgBackendServer::new(pg.pg_config.clone())
                    .map_err(|e| AxionError::ServerConfig(format!("PGWire config: {e}")))?,
            );
            Some((listener, addr, backend, pg.pg_config, pg.max_sql_bytes))
        } else {
            None
        };
        let mut http_addr = None;
        let accept_thread = if let Some((listener, addr, sql_http)) = http_bound {
            http_addr = Some(addr);
            let state = Arc::new(HttpState {
                runtime: Arc::clone(&runtime),
                config: sql_http,
                active: Arc::clone(&active),
                control: Arc::clone(&control),
            });
            let accept_shutdown = Arc::clone(&shutdown);
            Some(
                thread::Builder::new()
                    .name("axion-sharded-sql-http".to_string())
                    .spawn(move || accept_loop(listener, state, accept_shutdown))
                    .map_err(|e| AxionError::Server(e.to_string()))?,
            )
        } else {
            None
        };
        let pg_addr = pg_bound.as_ref().map(|(_, addr, _, _, _)| *addr);
        let pg_backend = pg_bound.as_ref().map(|(_, _, backend, _, _)| Arc::clone(backend));
        let pg_accept_thread = if let Some((listener, _addr, backend, pg_config, max_sql_bytes)) = pg_bound {
            let runtime = Arc::clone(&runtime);
            let active_pg = Arc::clone(&pg_active);
            let accept_shutdown = Arc::clone(&shutdown);
            Some(
                thread::Builder::new()
                    .name("axion-sharded-pgwire".to_string())
                    .spawn(move || {
                        pg_accept_loop(
                            listener,
                            backend,
                            runtime,
                            pg_config,
                            max_sql_bytes,
                            active_pg,
                            accept_shutdown,
                        )
                    })
                    .map_err(|e| AxionError::Server(e.to_string()))?,
            )
        } else {
            None
        };
        let addr = http_addr.or(pg_addr).ok_or_else(|| {
            AxionError::ServerConfig("sharded cluster has no listener bound".to_string())
        })?;
        Ok(Self {
            addr,
            http_addr,
            pg_addr,
            shutdown,
            runtime,
            accept_thread,
            pg_accept_thread,
            active,
            pg_active,
            grace,
            pg_backend,
            control,
            stopped: false,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn local_http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    pub fn local_pg_addr(&self) -> Option<SocketAddr> {
        self.pg_addr
    }

    pub fn shard_count(&self) -> usize {
        self.runtime
            .lock()
            .map(|runtime| runtime.cluster.shard_count())
            .unwrap_or(0)
    }

    pub fn pg_metrics(&self) -> Option<Arc<axion_pgwire::StructuredMetrics>> {
        self.pg_backend.as_ref().map(|backend| backend.metrics())
    }

    pub fn control_status(&self) -> Option<axion_sharding::ControlStatus> {
        let guard = self.control.lock().ok()?;
        guard.as_ref().and_then(|node| node.status())
    }

    pub fn is_ready(&self) -> bool {
        !self.stopped && !self.shutdown.load(Ordering::SeqCst)
    }

    /// Stops accepting, drains in-flight requests up to `shutdown_grace`,
    /// checkpoints every shard, and stops the control plane node. Idempotent.
    pub fn stop(&mut self) -> Result<(), AxionError> {
        if self.stopped {
            return Ok(());
        }
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(addr) = self.http_addr {
            let _ = TcpStream::connect_timeout(&addr, Duration::from_millis(200));
        }
        if let Some(addr) = self.pg_addr {
            let _ = TcpStream::connect_timeout(&addr, Duration::from_millis(200));
        }
        if let Some(handle) = self.accept_thread.take() {
            if handle.join().is_err() {
                return Err(AxionError::Server(
                    "sharded SQL HTTP accept thread panicked".to_string(),
                ));
            }
        }
        if let Some(handle) = self.pg_accept_thread.take() {
            if handle.join().is_err() {
                return Err(AxionError::Server(
                    "sharded PGWire accept thread panicked".to_string(),
                ));
            }
        }
        let deadline = Instant::now() + self.grace;
        while (self.active.load(Ordering::SeqCst) > 0
            || self.pg_active.load(Ordering::SeqCst) > 0)
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        let mut runtime = self
            .runtime
            .lock()
            .map_err(|_| AxionError::Server("sharded cluster lock poisoned".to_string()))?;
        runtime
            .cluster
            .checkpoint()
            .map_err(|e| AxionError::Server(format!("sharded cluster checkpoint: {e}")))?;
        drop(runtime);
        let mut control = self.control.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(mut node) = control.take() {
            node.stop();
        }
        drop(control);
        self.stopped = true;
        Ok(())
    }
}

impl Drop for ShardedSqlServer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl std::fmt::Debug for ShardedSqlServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedSqlServer")
            .field("addr", &self.addr)
            .field("http_addr", &self.http_addr)
            .field("pg_addr", &self.pg_addr)
            .field("ready", &self.is_ready())
            .field("active_requests", &self.active.load(Ordering::SeqCst))
            .field("active_pg_connections", &self.pg_active.load(Ordering::SeqCst))
            .finish()
    }
}

struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn accept_loop(
    listener: TcpListener,
    state: Arc<HttpState>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                state.active.fetch_add(1, Ordering::SeqCst);
                let guard = ActiveGuard(Arc::clone(&state.active));
                let state = Arc::clone(&state);
                let stream = match wrap_http_connection(stream, &state.config) {
                    Ok(stream) => stream,
                    Err(_) => continue,
                };
                if thread::Builder::new()
                    .name("axion-sharded-http-conn".to_string())
                    .spawn(move || {
                        let _guard = guard;
                        handle_connection(stream, state);
                    })
                    .is_err()
                {
                    // Guard dropped here decrements active count.
                }
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

struct ApiError {
    status: &'static str,
    sqlstate: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: &'static str, sqlstate: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            sqlstate,
            message: message.into(),
        }
    }
}

fn router_error(err: &RouterError) -> ApiError {
    match err {
        RouterError::Unsupported(_) => ApiError::new("400 Bad Request", "0A000", err.to_string()),
        RouterError::Conflict(_) => ApiError::new("409 Conflict", "40001", err.to_string()),
        RouterError::TxnNotFound(_) => ApiError::new("404 Not Found", "3D000", err.to_string()),
        RouterError::Sql(_) => ApiError::new("400 Bad Request", "42000", err.to_string()),
        RouterError::CorruptIntent(_) | RouterError::SimulatedCrash => {
            ApiError::new("500 Internal Server Error", "XX000", err.to_string())
        }
    }
}

fn first_keyword(statement: &str) -> String {
    let bytes = statement.as_bytes();
    let mut i = 0usize;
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
    statement[start..i].to_ascii_uppercase()
}

fn extract_quoted_after(msg: &str, needle: &str) -> Option<String> {
    let idx = msg.find(needle)? + needle.len();
    let rest = msg[idx..].trim_start();
    let rest = rest.strip_prefix('"')?;
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn map_sql_router_message(msg: String) -> SchemaError {
    if msg.contains("duplicate key value violates primary key constraint") {
        let table = extract_quoted_after(&msg, "constraint on").unwrap_or_default();
        return SchemaError::PrimaryKeyViolation { table };
    }
    if msg.contains("duplicate key value violates unique constraint") {
        let index = extract_quoted_after(&msg, "constraint").unwrap_or_default();
        let table = extract_quoted_after(&msg, "on").unwrap_or_default();
        return SchemaError::UniqueViolation { table, index };
    }
    if msg.contains("null value in column") && msg.contains("violates not-null constraint") {
        let column = extract_quoted_after(&msg, "column").unwrap_or_default();
        return SchemaError::NotNullViolation { column };
    }
    if msg.contains("does not exist") && msg.contains("table") {
        if let Some(table) = extract_quoted_after(&msg, "table") {
            return SchemaError::TableNotFound(table);
        }
    }
    if msg.to_ascii_lowercase().contains("permission denied") {
        return SchemaError::PermissionDenied(msg);
    }
    if msg.contains("current transaction is aborted") {
        return SchemaError::TransactionAborted;
    }
    SchemaError::ParseError(msg)
}

fn map_router_error(err: RouterError) -> SchemaError {
    match err {
        RouterError::Unsupported(msg) => SchemaError::Unsupported(msg),
        RouterError::Conflict(msg) => SchemaError::SerializationFailure(msg),
        RouterError::TxnNotFound(id) => {
            SchemaError::InvalidTransactionState(format!("prepared transaction {id} not found"))
        }
        RouterError::CorruptIntent(msg) => SchemaError::CorruptCatalog(msg),
        RouterError::SimulatedCrash => SchemaError::Io(IoError::Other(
            "simulated shard/coordinator crash".to_string(),
        )),
        RouterError::Sql(msg) => map_sql_router_message(msg),
    }
}

enum SavepointCmd {
    Savepoint(String),
    RollbackTo(String),
    Release(String),
}

fn next_sql_word(input: &str, pos: &mut usize) -> Result<Option<String>, SchemaError> {
    let bytes = input.as_bytes();
    loop {
        while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
            *pos += 1;
        }
        if *pos + 1 < bytes.len() && bytes[*pos] == b'-' && bytes[*pos + 1] == b'-' {
            *pos += 2;
            while *pos < bytes.len() && bytes[*pos] != b'\n' {
                *pos += 1;
            }
            continue;
        }
        if *pos + 1 < bytes.len() && bytes[*pos] == b'/' && bytes[*pos + 1] == b'*' {
            let Some(end) = input[*pos + 2..].find("*/") else {
                return Err(SchemaError::ParseError(
                    "unterminated block comment in savepoint statement".to_string(),
                ));
            };
            *pos += 2 + end + 2;
            continue;
        }
        break;
    }
    if *pos >= bytes.len() {
        return Ok(None);
    }
    let b = bytes[*pos];
    if b == b'"' {
        *pos += 1;
        let mut out = String::new();
        loop {
            if *pos >= bytes.len() {
                return Err(SchemaError::ParseError(
                    "unterminated quoted savepoint name".to_string(),
                ));
            }
            if bytes[*pos] == b'"' {
                if *pos + 1 < bytes.len() && bytes[*pos + 1] == b'"' {
                    out.push('"');
                    *pos += 2;
                    continue;
                }
                *pos += 1;
                break;
            }
            let ch = input[*pos..].chars().next().unwrap();
            out.push(ch);
            *pos += ch.len_utf8();
        }
        if out.is_empty() {
            return Err(SchemaError::ParseError(
                "empty savepoint name".to_string(),
            ));
        }
        return Ok(Some(out));
    }
    if b.is_ascii_alphabetic() || b == b'_' {
        let start = *pos;
        *pos += 1;
        while *pos < bytes.len() && (bytes[*pos].is_ascii_alphanumeric() || bytes[*pos] == b'_') {
            *pos += 1;
        }
        return Ok(Some(input[start..*pos].to_ascii_lowercase()));
    }
    Err(SchemaError::ParseError(
        "unexpected token in savepoint statement".to_string(),
    ))
}

fn expect_savepoint_end(input: &str, pos: &mut usize) -> Result<(), SchemaError> {
    if next_sql_word(input, pos)?.is_some() {
        return Err(SchemaError::ParseError(
            "unexpected trailing tokens in savepoint statement".to_string(),
        ));
    }
    Ok(())
}

fn parse_savepoint_command(stmt: &str) -> Result<Option<SavepointCmd>, SchemaError> {
    let mut pos = 0usize;
    let Some(first) = next_sql_word(stmt, &mut pos)? else {
        return Ok(None);
    };
    match first.as_str() {
        "savepoint" => {
            let Some(name) = next_sql_word(stmt, &mut pos)? else {
                return Err(SchemaError::ParseError(
                    "SAVEPOINT requires a name".to_string(),
                ));
            };
            expect_savepoint_end(stmt, &mut pos)?;
            Ok(Some(SavepointCmd::Savepoint(name)))
        }
        "rollback" => {
            let Some(second) = next_sql_word(stmt, &mut pos)? else {
                return Ok(None);
            };
            if second != "to" {
                // Plain `ROLLBACK [WORK | TRANSACTION]` keeps its existing path.
                return Ok(None);
            }
            let Some(mut name) = next_sql_word(stmt, &mut pos)? else {
                return Err(SchemaError::ParseError(
                    "ROLLBACK TO SAVEPOINT requires a name".to_string(),
                ));
            };
            if name == "savepoint" {
                let Some(after) = next_sql_word(stmt, &mut pos)? else {
                    return Err(SchemaError::ParseError(
                        "ROLLBACK TO SAVEPOINT requires a name".to_string(),
                    ));
                };
                name = after;
            }
            expect_savepoint_end(stmt, &mut pos)?;
            Ok(Some(SavepointCmd::RollbackTo(name)))
        }
        "release" => {
            let Some(mut name) = next_sql_word(stmt, &mut pos)? else {
                return Err(SchemaError::ParseError(
                    "RELEASE SAVEPOINT requires a name".to_string(),
                ));
            };
            if name == "savepoint" {
                let Some(after) = next_sql_word(stmt, &mut pos)? else {
                    return Err(SchemaError::ParseError(
                        "RELEASE SAVEPOINT requires a name".to_string(),
                    ));
                };
                name = after;
            }
            expect_savepoint_end(stmt, &mut pos)?;
            Ok(Some(SavepointCmd::Release(name)))
        }
        _ => Ok(None),
    }
}

fn pending_is_transactional_ddl(pending: &[String]) -> bool {
    pending
        .iter()
        .any(|stmt| matches!(first_keyword(stmt).as_str(), "CREATE" | "DROP"))
}

fn session_status(sess: &PgTxnState) -> u8 {
    if sess.aborted {
        b'E'
    } else if sess.in_txn {
        b'T'
    } else {
        b'I'
    }
}

fn execute_session_sql(
    cluster: &mut SqlShardCluster<OsEnv>,
    sess: &mut PgTxnState,
    read_only: bool,
    max_sql_bytes: Option<usize>,
    sql: &str,
    filters: &[RowFilter],
) -> PgBackendOutcome {
    if !filters.is_empty() {
        if sess.in_txn {
            sess.aborted = true;
        }
        return (
            Err(SchemaError::PermissionDenied(
                "row-level/tenant policies are not supported by sharded PGWire and are rejected fail-closed"
                    .to_string(),
            )),
            session_status(sess),
        );
    }
    if let Some(max) = max_sql_bytes {
        if sql.len() > max {
            if sess.in_txn {
                sess.aborted = true;
            }
            return (
                Err(SchemaError::Overloaded(format!(
                    "SQL text exceeds maximum of {max} bytes"
                ))),
                session_status(sess),
            );
        }
    }
    if read_only {
        if let Err(msg) = check_sql_read_only(sql) {
            if sess.in_txn {
                sess.aborted = true;
            }
            return (Err(SchemaError::PermissionDenied(msg)), session_status(sess));
        }
    }
    let statements = match split_sql_statements(sql) {
        Ok(statements) => statements,
        Err(err) => {
            if sess.in_txn {
                sess.aborted = true;
            }
            return (Err(map_router_error(err)), session_status(sess));
        }
    };
    if statements.is_empty() {
        return (Ok(Vec::new()), session_status(sess));
    }
    let mut results = Vec::new();
    for stmt in statements {
        if stmt.trim().is_empty() {
            continue;
        }
        let keyword = first_keyword(&stmt);
        let savepoint_cmd = match parse_savepoint_command(&stmt) {
            Ok(cmd) => cmd,
            Err(err) => {
                if sess.in_txn {
                    sess.aborted = true;
                }
                return (Err(err), session_status(sess));
            }
        };
        if sess.aborted && !matches!(keyword.as_str(), "ROLLBACK" | "ABORT" | "COMMIT" | "END") {
            return (Err(SchemaError::TransactionAborted), b'E');
        }
        match keyword.as_str() {
            "BEGIN" | "START" => {
                if sess.in_txn {
                    return (
                        Err(SchemaError::InvalidTransactionState(
                            "transaction already in progress".to_string(),
                        )),
                        b'T',
                    );
                }
                sess.in_txn = true;
                sess.aborted = false;
                sess.pending.clear();
                sess.savepoints.clear();
                results.push(QueryResult::Command {
                    tag: "BEGIN".to_string(),
                });
            }
            "COMMIT" | "END" => {
                sess.savepoints.clear();
                if !sess.in_txn {
                    results.push(QueryResult::Command {
                        tag: "COMMIT".to_string(),
                    });
                } else if sess.aborted {
                    sess.in_txn = false;
                    sess.aborted = false;
                    sess.pending.clear();
                    results.push(QueryResult::Command {
                        tag: "ROLLBACK".to_string(),
                    });
                } else if sess.pending.is_empty() {
                    sess.in_txn = false;
                    results.push(QueryResult::Command {
                        tag: "COMMIT".to_string(),
                    });
                } else {
                    let pending = std::mem::take(&mut sess.pending);
                    let commit_result = if pending_is_transactional_ddl(&pending) {
                        cluster.execute_ddl_transaction(&pending)
                    } else {
                        let refs: Vec<&str> = pending.iter().map(String::as_str).collect();
                        cluster.execute_transaction(&refs).map(|_| ())
                    };
                    match commit_result {
                        Ok(()) => {
                            sess.in_txn = false;
                            results.push(QueryResult::Command {
                                tag: "COMMIT".to_string(),
                            });
                        }
                        Err(err) => {
                            sess.in_txn = false;
                            sess.aborted = false;
                            return (Err(map_router_error(err)), b'I');
                        }
                    }
                }
            }
            "ROLLBACK" | "ABORT" => {
                if let Some(SavepointCmd::RollbackTo(name)) = savepoint_cmd {
                    if !sess.in_txn {
                        return (
                            Err(SchemaError::NoActiveTransaction(
                                "ROLLBACK TO SAVEPOINT can only be used in a transaction block"
                                    .to_string(),
                            )),
                            session_status(sess),
                        );
                    }
                    match sess
                        .savepoints
                        .iter()
                        .rposition(|(savepoint, _)| savepoint == &name)
                    {
                        Some(pos) => {
                            let pending_len = sess.savepoints[pos].1;
                            sess.pending.truncate(pending_len);
                            sess.savepoints.truncate(pos + 1);
                            sess.aborted = false;
                            results.push(QueryResult::Command {
                                tag: "ROLLBACK".to_string(),
                            });
                        }
                        None => {
                            sess.aborted = true;
                            return (
                                Err(SchemaError::SavepointNotFound(name)),
                                session_status(sess),
                            );
                        }
                    }
                } else {
                    sess.in_txn = false;
                    sess.aborted = false;
                    sess.pending.clear();
                    sess.savepoints.clear();
                    results.push(QueryResult::Command {
                        tag: "ROLLBACK".to_string(),
                    });
                }
            }
            "SAVEPOINT" => {
                let Some(SavepointCmd::Savepoint(name)) = savepoint_cmd else {
                    return (
                        Err(SchemaError::ParseError(
                            "SAVEPOINT requires a name".to_string(),
                        )),
                        session_status(sess),
                    );
                };
                if !sess.in_txn {
                    return (
                        Err(SchemaError::NoActiveTransaction(
                            "SAVEPOINT can only be used in a transaction block".to_string(),
                        )),
                        session_status(sess),
                    );
                }
                sess.savepoints.push((name, sess.pending.len()));
                results.push(QueryResult::Command {
                    tag: "SAVEPOINT".to_string(),
                });
            }
            "RELEASE" => {
                let Some(SavepointCmd::Release(name)) = savepoint_cmd else {
                    return (
                        Err(SchemaError::ParseError(
                            "RELEASE SAVEPOINT requires a name".to_string(),
                        )),
                        session_status(sess),
                    );
                };
                if !sess.in_txn {
                    return (
                        Err(SchemaError::NoActiveTransaction(
                            "RELEASE SAVEPOINT can only be used in a transaction block"
                                .to_string(),
                        )),
                        session_status(sess),
                    );
                }
                match sess
                    .savepoints
                    .iter()
                    .rposition(|(savepoint, _)| savepoint == &name)
                {
                    Some(pos) => {
                        sess.savepoints.truncate(pos);
                        results.push(QueryResult::Command {
                            tag: "RELEASE".to_string(),
                        });
                    }
                    None => {
                        sess.aborted = true;
                        return (
                            Err(SchemaError::SavepointNotFound(name)),
                            session_status(sess),
                        );
                    }
                }
            }
            _ if sess.in_txn => match keyword.as_str() {
                "INSERT" | "UPDATE" | "DELETE" => {
                    if pending_is_transactional_ddl(&sess.pending) {
                        sess.aborted = true;
                        return (
                            Err(SchemaError::Unsupported(
                                "cannot mix DML with pending transactional DDL in a sharded transaction"
                                    .to_string(),
                            )),
                            b'E',
                        );
                    }
                    sess.pending.push(stmt);
                    let tag = match keyword.as_str() {
                        "INSERT" => "INSERT 0 0",
                        "UPDATE" => "UPDATE 0",
                        _ => "DELETE 0",
                    };
                    results.push(QueryResult::Command {
                        tag: tag.to_string(),
                    });
                }
                "CREATE" | "DROP" => {
                    if !sess.pending.is_empty() && !pending_is_transactional_ddl(&sess.pending) {
                        sess.aborted = true;
                        return (
                            Err(SchemaError::Unsupported(
                                "cannot mix DDL with pending DML in a sharded transaction"
                                    .to_string(),
                            )),
                            b'E',
                        );
                    }
                    sess.pending.push(stmt);
                    results.push(QueryResult::Command {
                        tag: keyword,
                    });
                }
                "SELECT" | "WITH" | "SHOW" | "EXPLAIN" => {
                    if pending_is_transactional_ddl(&sess.pending) {
                        sess.aborted = true;
                        return (
                            Err(SchemaError::Unsupported(
                                "reads cannot observe pending transactional DDL before COMMIT in a sharded transaction"
                                    .to_string(),
                            )),
                            b'E',
                        );
                    }
                    match cluster.execute_sql(&stmt) {
                        Ok(mut rows) => results.append(&mut rows),
                        Err(err) => {
                            sess.aborted = true;
                            return (Err(map_router_error(err)), b'E');
                        }
                    }
                }
                other => {
                    sess.aborted = true;
                    return (
                        Err(SchemaError::Unsupported(format!(
                            "statement `{other}` is not supported inside a sharded transaction"
                        ))),
                        b'E',
                    );
                }
            },
            _ => match cluster.execute_sql(&stmt) {
                Ok(mut rows) => results.append(&mut rows),
                Err(err) => return (Err(map_router_error(err)), b'I'),
            },
        }
    }
    (Ok(results), session_status(sess))
}

fn execute_sharded_pg(
    runtime: &Arc<Mutex<ClusterRuntime>>,
    read_only: bool,
    max_sql_bytes: Option<usize>,
    session_id: u64,
    sql: &str,
    filters: &[RowFilter],
) -> PgBackendOutcome {
    let mut guard = match runtime.lock() {
        Ok(guard) => guard,
        Err(_) => {
            return (
                Err(SchemaError::Io(IoError::Other(
                    "sharded cluster lock poisoned".to_string(),
                ))),
                b'I',
            )
        }
    };
    if guard.sessions.len() >= 4096 && !guard.sessions.contains_key(&session_id) {
        // Bounded per-connection transaction state (idle sessions never report a
        // disconnect callback); clearing drops only idle/aborted buffers, active
        // statements hold the runtime mutex while executing.
        guard.sessions.clear();
    }
    let mut sess = guard.sessions.remove(&session_id).unwrap_or_default();
    let outcome = execute_session_sql(
        &mut guard.cluster,
        &mut sess,
        read_only,
        max_sql_bytes,
        sql,
        filters,
    );
    guard.sessions.insert(session_id, sess);
    outcome
}

fn send_pg_fatal(stream: &mut TcpStream, sqlstate: &str, message: &str) {
    let mut body = Vec::with_capacity(96);
    body.push(b'S');
    body.extend_from_slice(b"FATAL\0");
    body.push(b'V');
    body.extend_from_slice(b"FATAL\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    let len = (body.len() + 4) as i32;
    let mut frame = Vec::with_capacity(body.len() + 5);
    frame.push(b'E');
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

fn pg_accept_loop(
    listener: TcpListener,
    backend: Arc<PgBackendServer>,
    runtime: Arc<Mutex<ClusterRuntime>>,
    config: PgServerConfig,
    max_sql_bytes: Option<usize>,
    active: Arc<AtomicUsize>,
    shutdown: Arc<AtomicBool>,
) {
    let metrics = backend.metrics();
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((mut stream, _peer)) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let mut acquired = false;
                if let Some(max) = config.max_connections {
                    let mut current = active.load(Ordering::SeqCst);
                    loop {
                        if current >= max {
                            break;
                        }
                        match active.compare_exchange_weak(
                            current,
                            current + 1,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        ) {
                            Ok(_) => {
                                acquired = true;
                                break;
                            }
                            Err(actual) => current = actual,
                        }
                    }
                } else {
                    active.fetch_add(1, Ordering::SeqCst);
                    acquired = true;
                }
                if !acquired {
                    metrics.inc(
                        "pgwire_connections_rejected_total",
                        &[("reason", "max_connections")],
                        1,
                    );
                    send_pg_fatal(&mut stream, "53300", "too many connections");
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    continue;
                }
                let active_now = active.load(Ordering::SeqCst);
                metrics.set("pgwire_connections_active", &[], active_now as u64);
                metrics.inc("pgwire_connections_total", &[], 1);
                let guard = ActiveGuard(Arc::clone(&active));
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_nodelay(true);
                let read_timeout = match (config.read_timeout, config.idle_timeout) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                let _ = stream.set_read_timeout(read_timeout);
                let _ = stream.set_write_timeout(config.write_timeout);
                let backend = Arc::clone(&backend);
                let runtime = Arc::clone(&runtime);
                let read_only = config.read_only;
                let _ = thread::Builder::new()
                    .name("axion-sharded-pg-conn".to_string())
                    .spawn(move || {
                        let _guard = guard;
                        let _ = backend.serve_stream(
                            stream,
                            move |session_id, sql, filters, _class| {
                                execute_sharded_pg(
                                    &runtime,
                                    read_only,
                                    max_sql_bytes,
                                    session_id,
                                    sql,
                                    filters,
                                )
                            },
                        );
                    });
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

enum ShardedStreamInner {
    Plain(TcpStream),
    Tls(StreamOwned<ServerConnection, TcpStream>),
}

impl Drop for ShardedStreamInner {
    fn drop(&mut self) {
        if let ShardedStreamInner::Tls(stream) = self {
            stream.conn.send_close_notify();
            let _ = stream.flush();
            let _ = stream.sock.shutdown(std::net::Shutdown::Write);
        }
    }
}

/// Cloneable connection stream for the sharded HTTP frontend (plain or TLS-only).
struct ClusterHttpStream(Arc<Mutex<ShardedStreamInner>>);

impl ClusterHttpStream {
    fn plain(stream: TcpStream) -> Self {
        Self(Arc::new(Mutex::new(ShardedStreamInner::Plain(stream))))
    }

    fn tls(stream: StreamOwned<ServerConnection, TcpStream>) -> Self {
        Self(Arc::new(Mutex::new(ShardedStreamInner::Tls(stream))))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ShardedStreamInner> {
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self(Arc::clone(&self.0)))
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.lock() {
            ShardedStreamInner::Plain(stream) => stream.set_read_timeout(timeout),
            ShardedStreamInner::Tls(stream) => stream.sock.set_read_timeout(timeout),
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.lock() {
            ShardedStreamInner::Plain(stream) => stream.set_write_timeout(timeout),
            ShardedStreamInner::Tls(stream) => stream.sock.set_write_timeout(timeout),
        }
    }
}

impl Read for ClusterHttpStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut *self.lock() {
            ShardedStreamInner::Plain(stream) => stream.read(buf),
            ShardedStreamInner::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for ClusterHttpStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut *self.lock() {
            ShardedStreamInner::Plain(stream) => stream.write(buf),
            ShardedStreamInner::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut *self.lock() {
            ShardedStreamInner::Plain(stream) => stream.flush(),
            ShardedStreamInner::Tls(stream) => stream.flush(),
        }
    }
}

fn wrap_http_connection(stream: TcpStream, config: &SqlHttpConfig) -> io::Result<ClusterHttpStream> {
    if let Some(tls) = &config.tls {
        let conn = ServerConnection::new(Arc::clone(tls))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        return Ok(ClusterHttpStream::tls(StreamOwned::new(conn, stream)));
    }
    Ok(ClusterHttpStream::plain(stream))
}

fn handle_connection(mut stream: ClusterHttpStream, state: Arc<HttpState>) {
    let _ = stream.set_read_timeout(Some(CONNECTION_TIMEOUT));
    let _ = stream.set_write_timeout(Some(CONNECTION_TIMEOUT));
    let mut reader = match stream.try_clone() {
        Ok(clone) => BufReader::new(clone),
        Err(_) => return,
    };
    let mut remaining = MAX_HEADER_BYTES;
    let request_line = match read_line_limited(&mut reader, &mut remaining) {
        Ok(Some(line)) => line,
        _ => return,
    };
    let request_line = match String::from_utf8(request_line) {
        Ok(line) => line,
        Err(_) => {
            respond_error(&mut stream, "400 Bad Request", "08P01", "request line is not valid UTF-8");
            return;
        }
    };
    let mut parts = request_line.trim_end_matches(['\r', '\n']).split_whitespace();
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next()) else {
        respond_error(&mut stream, "400 Bad Request", "08P01", "malformed HTTP request line");
        return;
    };
    if !version.starts_with("HTTP/1.") || parts.next().is_some() {
        respond_error(&mut stream, "400 Bad Request", "08P01", "unsupported HTTP request line");
        return;
    }
    let method = method.to_string();
    let target = target.to_string();
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    loop {
        let line = match read_line_limited(&mut reader, &mut remaining) {
            Ok(Some(line)) => line,
            Ok(None) => {
                respond_error(&mut stream, "400 Bad Request", "08P01", "unexpected EOF while reading headers");
                return;
            }
            Err(_) => {
                respond_error(&mut stream, "431 Request Header Fields Too Large", "54000", "request headers exceed maximum size");
                return;
            }
        };
        let line = match String::from_utf8(line) {
            Ok(line) => line,
            Err(_) => {
                respond_error(&mut stream, "400 Bad Request", "08P01", "header line is not valid UTF-8");
                return;
            }
        };
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEADER_COUNT {
            respond_error(&mut stream, "431 Request Header Fields Too Large", "54000", "too many request headers");
            return;
        }
        let Some((name, value)) = trimmed.split_once(':') else {
            respond_error(&mut stream, "400 Bad Request", "08P01", "malformed HTTP header");
            return;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        if name.is_empty() || headers.contains_key(&name) || value.bytes().any(|b| (b < 0x20 && b != b'\t') || b == 0x7f) {
            respond_error(&mut stream, "400 Bad Request", "08P01", "invalid or duplicate HTTP header");
            return;
        }
        headers.insert(name, value);
    }
    if let Some(encoding) = headers.get("transfer-encoding") {
        if !encoding.eq_ignore_ascii_case("identity") {
            respond_error(&mut stream, "400 Bad Request", "0A000", "Transfer-Encoding is not supported; send Content-Length");
            return;
        }
    }
    let content_length = match headers.get("content-length") {
        Some(raw) => match raw.parse::<usize>() {
            Ok(len) => len,
            Err(_) => {
                respond_error(&mut stream, "400 Bad Request", "08P01", "invalid Content-Length header");
                return;
            }
        },
        None => 0,
    };
    if content_length > state.config.max_request_bytes {
        respond_error(
            &mut stream,
            "413 Payload Too Large",
            "54000",
            format!("request body exceeds maximum of {} bytes", state.config.max_request_bytes),
        );
        return;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        respond_error(&mut stream, "400 Bad Request", "08P01", "incomplete HTTP request body");
        return;
    }
    let (path, _query) = match target.split_once('?') {
        Some((path, query)) => (path, query),
        None => (target.as_str(), ""),
    };
    if method == "OPTIONS" {
        respond(&mut stream, "204 No Content", "text/plain", b"", &[]);
        return;
    }
    let known = matches!(path, "/query" | "/health" | "/metadata" | "/tables");
    if !known {
        respond_error(&mut stream, "404 Not Found", "0A000", format!("unknown endpoint '{path}'"));
        return;
    }
    if path != "/health" {
        if let Some(expected) = &state.config.auth_token {
            if !is_authorized(&headers, expected) {
                respond_error_with_headers(
                    &mut stream,
                    "401 Unauthorized",
                    "28000",
                    "missing or invalid authentication token",
                    &[("WWW-Authenticate", "Bearer")],
                );
                return;
            }
        }
    }
    match (method.as_str(), path) {
        ("POST", "/query") => handle_query(&mut stream, &state, &body),
        ("GET", "/health") => {
            let body = format!(
                "{{\"ok\":true,\"status\":\"ok\",\"read_only\":{}}}",
                state.config.read_only
            );
            respond(&mut stream, "200 OK", "application/json; charset=utf-8", body.as_bytes(), &[]);
        }
        ("GET", "/metadata") => handle_metadata(&mut stream, &state),
        ("GET", "/tables") => handle_tables(&mut stream, &state),
        _ => respond_error_with_headers(
            &mut stream,
            "405 Method Not Allowed",
            "0A000",
            "method not allowed for endpoint",
            &[("Allow", "GET, POST, OPTIONS")],
        ),
    }
}

fn is_authorized(headers: &BTreeMap<String, String>, expected: &str) -> bool {
    if let Some(api_key) = headers.get("x-api-key") {
        if axion_ha::constant_time_eq(api_key.trim().as_bytes(), expected.as_bytes()) {
            return true;
        }
    }
    if let Some(auth) = headers.get("authorization") {
        if let Some((scheme, token)) = auth.trim().split_once(' ') {
            if scheme.eq_ignore_ascii_case("bearer")
                && axion_ha::constant_time_eq(token.trim().as_bytes(), expected.as_bytes())
            {
                return true;
            }
        }
    }
    false
}

struct QueryRequest {
    sql: String,
    max_rows: Option<usize>,
}

fn parse_query_request(body: &[u8]) -> Result<QueryRequest, ApiError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ApiError::new("400 Bad Request", "22P02", "request body is not valid UTF-8"))?;
    let value = parse_json(text)
        .map_err(|err| ApiError::new("400 Bad Request", "22P02", format!("invalid JSON request body: {err}")))?;
    let fields = value
        .as_object()
        .ok_or_else(|| ApiError::new("400 Bad Request", "22P02", "request body must be a JSON object"))?;
    let mut sql: Option<String> = None;
    let mut max_rows: Option<usize> = None;
    for (key, value) in fields {
        match key.as_str() {
            "sql" => {
                let Some(text) = value.as_str() else {
                    return Err(ApiError::new("400 Bad Request", "22P02", "'sql' must be a string"));
                };
                sql = Some(text.to_string());
            }
            "max_rows" => {
                let Some(n) = value.as_i64() else {
                    return Err(ApiError::new("400 Bad Request", "22P02", "'max_rows' must be an integer"));
                };
                if n < 0 {
                    return Err(ApiError::new("400 Bad Request", "22023", "'max_rows' must be non-negative"));
                }
                max_rows = Some(usize::try_from(n).unwrap_or(usize::MAX));
            }
            "params" => {
                return Err(ApiError::new(
                    "400 Bad Request",
                    "0A000",
                    "sharded SQL HTTP does not support positional params; inline literals",
                ))
            }
            other => {
                return Err(ApiError::new(
                    "400 Bad Request",
                    "22023",
                    format!("unknown request field '{other}'"),
                ))
            }
        }
    }
    let sql = sql.ok_or_else(|| ApiError::new("400 Bad Request", "42601", "missing required field 'sql'"))?;
    Ok(QueryRequest { sql, max_rows })
}

fn split_statements(sql: &str) -> Result<Vec<&str>, ApiError> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut in_str = false;
    let mut i = 0usize;
    while i < bytes.len() {
        if in_str {
            if bytes[i] == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_str = false;
            }
        } else if bytes[i] == b'\'' {
            in_str = true;
        } else if bytes[i] == b';' {
            let stmt = sql[start..i].trim();
            if !stmt.is_empty() {
                out.push(stmt);
            }
            start = i + 1;
        }
        i += 1;
    }
    if in_str {
        return Err(ApiError::new("400 Bad Request", "42601", "unterminated SQL string literal"));
    }
    let tail = sql[start..].trim();
    if !tail.is_empty() {
        out.push(tail);
    }
    Ok(out)
}

fn leading_keyword(statement: &str) -> Option<String> {
    let trimmed = statement.trim_start();
    let end = trimmed
        .char_indices()
        .find(|(_, ch)| !(ch.is_ascii_alphanumeric() || *ch == '_'))
        .map(|(idx, _)| idx)
        .unwrap_or(trimmed.len());
    let word = &trimmed[..end];
    if word.is_empty() {
        None
    } else if word.chars().all(|ch| ch.is_ascii_alphabetic() || ch == '_') {
        Some(word.to_ascii_lowercase())
    } else {
        None
    }
}

fn handle_query(stream: &mut ClusterHttpStream, state: &Arc<HttpState>, body: &[u8]) {
    let request = match parse_query_request(body) {
        Ok(request) => request,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    if request.sql.trim().is_empty() {
        respond_error(stream, "400 Bad Request", "42601", "SQL text must not be empty");
        return;
    }
    if request.sql.len() > state.config.max_sql_bytes {
        respond_error(
            stream,
            "413 Payload Too Large",
            "54000",
            format!("SQL text exceeds maximum of {} bytes", state.config.max_sql_bytes),
        );
        return;
    }
    let statements = match split_statements(&request.sql) {
        Ok(statements) => statements,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    if statements.is_empty() {
        respond_error(stream, "400 Bad Request", "42601", "SQL text contains no statements");
        return;
    }
    if statements.len() > state.config.max_statements {
        respond_error(
            stream,
            "400 Bad Request",
            "54000",
            format!(
                "too many SQL statements in one request (maximum {})",
                state.config.max_statements
            ),
        );
        return;
    }
    if state.config.read_only {
        for statement in &statements {
            let keyword = leading_keyword(statement).unwrap_or_default();
            if !matches!(
                keyword.as_str(),
                "select" | "with" | "show" | "explain" | "begin" | "commit" | "rollback" | "set"
            ) {
                respond_error(
                    stream,
                    "403 Forbidden",
                    "42501",
                    format!("read-only mode denies statement starting with '{keyword}'"),
                );
                return;
            }
        }
    }
    let max_rows = request
        .max_rows
        .unwrap_or(state.config.max_result_rows)
        .min(state.config.max_result_rows);
    let results = {
        let mut runtime = match state.runtime.lock() {
            Ok(runtime) => runtime,
            Err(_) => {
                respond_error(stream, "500 Internal Server Error", "XX000", "sharded cluster lock poisoned");
                return;
            }
        };
        match runtime.cluster.execute_sql(&request.sql) {
            Ok(results) => results,
            Err(err) => {
                let api = router_error(&err);
                drop(runtime);
                respond_error(stream, api.status, api.sqlstate, api.message);
                return;
            }
        }
    };
    let body = match success_json(&results, max_rows) {
        Ok(body) => body,
        Err(err) => {
            respond_error(stream, "400 Bad Request", "54000", err);
            return;
        }
    };
    if body.len() > state.config.max_response_bytes {
        respond_error(
            stream,
            "400 Bad Request",
            "54000",
            format!(
                "response exceeds maximum of {} bytes",
                state.config.max_response_bytes
            ),
        );
        return;
    }
    respond(stream, "200 OK", "application/json; charset=utf-8", body.as_bytes(), &[]);
}

fn handle_metadata(stream: &mut ClusterHttpStream, state: &Arc<HttpState>) {
    let (shards, version) = match state.runtime.lock() {
        Ok(runtime) => (
            runtime.cluster.shard_count(),
            runtime.cluster.routing_version(),
        ),
        Err(_) => {
            respond_error(stream, "500 Internal Server Error", "XX000", "sharded cluster lock poisoned");
            return;
        }
    };
    let control_json = state
        .control
        .lock()
        .ok()
        .and_then(|guard| guard.as_ref().and_then(|node| node.status()))
        .map(|st| {
            format!(
                ",\"control_plane\":{{\"node_id\":{},\"addr\":\"{}\",\"role\":\"{}\",\"term\":{},\"epoch\":{},\"commit_index\":{},\"applied_index\":{},\"last_log_index\":{},\"snapshot_index\":{},\"metadata_revision\":{},\"high_water\":{},\"intent_count\":{},\"member_count\":{},\"quorum\":{}}}",
                st.node_id,
                st.addr.replace('"', ""),
                st.role,
                st.term,
                st.epoch,
                st.commit_index,
                st.applied_index,
                st.last_log_index,
                st.snapshot_index,
                st.metadata_revision,
                st.high_water,
                st.intent_count,
                st.member_count,
                st.quorum,
            )
        })
        .unwrap_or_default();
    let config = &state.config;
    let body = format!(
        "{{\"ok\":true,\"service\":\"axion-sharded-sql-http\",\"profile\":\"cluster\",\"sharded\":true,\"shards\":{shards},\"routing_version\":{version}{control_json},\"endpoints\":[\"/query\",\"/metadata\",\"/health\",\"/tables\"],\"limits\":{{\"max_request_bytes\":{},\"max_sql_bytes\":{},\"max_result_rows\":{},\"max_response_bytes\":{},\"max_statements\":{}}},\"auth_required\":{},\"read_only\":{},\"subset\":\"single-table PK INSERT/UPDATE/DELETE, broadcast CREATE/DROP TABLE, scatter SELECT with ORDER/LIMIT/OFFSET/DISTINCT and mergeable COUNT/SUM/MIN/MAX/AVG/GROUP BY; no joins/CTEs/subqueries/set ops/HAVING/params\"}}",
        config.max_request_bytes,
        config.max_sql_bytes,
        config.max_result_rows,
        config.max_response_bytes,
        config.max_statements,
        config.auth_token.is_some(),
        config.read_only,
    );
    if body.len() > config.max_response_bytes {
        respond_error(stream, "400 Bad Request", "54000", "response exceeds maximum size");
        return;
    }
    respond(stream, "200 OK", "application/json; charset=utf-8", body.as_bytes(), &[]);
}

fn handle_tables(stream: &mut ClusterHttpStream, state: &Arc<HttpState>) {
    let tables = match state.runtime.lock() {
        Ok(runtime) => runtime.cluster.list_tables(),
        Err(_) => {
            respond_error(stream, "500 Internal Server Error", "XX000", "sharded cluster lock poisoned");
            return;
        }
    };
    let tables = match tables {
        Ok(tables) => tables,
        Err(err) => {
            let api = router_error(&err);
            respond_error(stream, api.status, api.sqlstate, api.message);
            return;
        }
    };
    let mut body = String::from("{\"ok\":true,\"tables\":[");
    for (idx, table) in tables.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        json_escape_into(&mut body, table);
    }
    body.push_str("]}");
    respond(stream, "200 OK", "application/json; charset=utf-8", body.as_bytes(), &[]);
}

fn success_json(results: &[QueryResult], max_rows: usize) -> Result<String, String> {
    let mut out = String::from("{\"ok\":true,\"results\":[");
    for (idx, result) in results.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        match result {
            QueryResult::Rows { columns, rows, plan } => {
                out.push_str("{\"kind\":\"rows\",\"columns\":[");
                for (col_idx, (name, col_type)) in columns.iter().enumerate() {
                    if col_idx > 0 {
                        out.push(',');
                    }
                    out.push_str("{\"name\":");
                    json_escape_into(&mut out, name);
                    out.push_str(",\"type\":");
                    json_escape_into(&mut out, column_type_name(*col_type));
                    out.push('}');
                }
                out.push_str("],\"rows\":[");
                let returned = rows.len().min(max_rows);
                for (row_idx, row) in rows.iter().take(returned).enumerate() {
                    if row_idx > 0 {
                        out.push(',');
                    }
                    out.push('[');
                    for (value_idx, value) in row.iter().enumerate() {
                        if value_idx > 0 {
                            out.push(',');
                        }
                        json_value_into(&mut out, value);
                    }
                    out.push(']');
                }
                out.push_str("],\"plan\":");
                json_escape_into(&mut out, &format!("{plan:?}"));
                out.push_str(",\"row_count\":");
                out.push_str(&returned.to_string());
                out.push_str(",\"truncated\":");
                out.push_str(if rows.len() > returned { "true" } else { "false" });
                out.push('}');
            }
            QueryResult::Command { tag } => {
                out.push_str("{\"kind\":\"command\",\"command\":");
                json_escape_into(&mut out, tag);
                out.push('}');
            }
        }
    }
    out.push_str("]}");
    Ok(out)
}

fn json_value_into(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Int(v) => out.push_str(&v.to_string()),
        Value::Float(v) => {
            if !v.is_finite() {
                json_escape_into(out, &format!("{v}"));
            } else {
                let normalized = if *v == 0.0 { 0.0 } else { *v };
                let mut rendered = format!("{normalized}");
                if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
                    rendered.push_str(".0");
                }
                out.push_str(&rendered);
            }
        }
        Value::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
        Value::Text(v) => json_escape_into(out, v),
        Value::Jsonb(v) => out.push_str(&v.to_json_string()),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_value_into(out, item);
            }
            out.push(']');
        }
        Value::Blob(_)
        | Value::Date(_)
        | Value::Timestamp(_)
        | Value::TimestampTz(_)
        | Value::Uuid(_)
        | Value::Inet(_) => {
            json_escape_into(out, &value.format_pg_text().unwrap_or_default());
        }
    }
}

fn column_type_name(col_type: ColumnType) -> &'static str {
    match col_type {
        ColumnType::Int => "int",
        ColumnType::Float => "float",
        ColumnType::Bool => "bool",
        ColumnType::Text => "text",
        ColumnType::Blob => "blob",
        ColumnType::Date => "date",
        ColumnType::Timestamp => "timestamp",
        ColumnType::TimestampTz => "timestamptz",
        ColumnType::Uuid => "uuid",
        ColumnType::Jsonb => "jsonb",
        ColumnType::Array => "array",
        ColumnType::Inet => "inet",
    }
}

fn read_line_limited<R: BufRead>(reader: &mut R, remaining: &mut usize) -> io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            if out.is_empty() {
                return Ok(None);
            }
            return Ok(Some(out));
        }
        if let Some(pos) = buf.iter().position(|&byte| byte == b'\n') {
            let take = pos + 1;
            if out.len() + take > *remaining {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "header line exceeds limit"));
            }
            out.extend_from_slice(&buf[..take]);
            reader.consume(take);
            *remaining -= take;
            return Ok(Some(out));
        }
        let take = buf.len();
        if out.len() + take > *remaining {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "header line exceeds limit"));
        }
        out.extend_from_slice(buf);
        reader.consume(take);
        *remaining -= take;
    }
}

fn respond_error(
    stream: &mut ClusterHttpStream,
    status: &'static str,
    sqlstate: &str,
    message: impl AsRef<str>,
) {
    respond_error_with_headers(stream, status, sqlstate, message, &[]);
}

fn respond_error_with_headers(
    stream: &mut ClusterHttpStream,
    status: &'static str,
    sqlstate: &str,
    message: impl AsRef<str>,
    extra: &[(&str, &str)],
) {
    let mut body = String::from("{\"ok\":false,\"error\":");
    json_escape_into(&mut body, message.as_ref());
    body.push_str(",\"sqlstate\":");
    json_escape_into(&mut body, sqlstate);
    body.push('}');
    respond(stream, status, "application/json; charset=utf-8", body.as_bytes(), extra);
}

fn respond(
    stream: &mut ClusterHttpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra_headers: &[(&str, &str)],
) {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; frame-ancestors 'none'\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        header.push_str(name);
        header.push_str(": ");
        header.push_str(value);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    let _ = stream.write_all(header.as_bytes());
    if !body.is_empty() {
        let _ = stream.write_all(body);
    }
    let _ = stream.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_schema::QueryResult;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static SEQ: AtomicUsize = AtomicUsize::new(1);

    struct TempDirs(PathBuf);

    impl Drop for TempDirs {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn setup() -> (TempDirs, SqlShardCluster<OsEnv>) {
        let root = std::env::temp_dir().join(format!(
            "axion_sharded_savepoint_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let shard0 = root.join("shard-0");
        let shard1 = root.join("shard-1");
        let coord = root.join("coordinator");
        std::fs::create_dir_all(&shard0).unwrap();
        std::fs::create_dir_all(&shard1).unwrap();
        std::fs::create_dir_all(&coord).unwrap();
        let mut cluster =
            SqlShardCluster::open_disk_dirs(&[shard0, shard1], &[coord]).unwrap();
        cluster
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            .unwrap();
        (TempDirs(root), cluster)
    }

    fn run(
        cluster: &mut SqlShardCluster<OsEnv>,
        sess: &mut PgTxnState,
        sql: &str,
    ) -> (Result<Vec<QueryResult>, SchemaError>, u8) {
        execute_session_sql(cluster, sess, false, None, sql, &[])
    }

    fn ok_status(
        cluster: &mut SqlShardCluster<OsEnv>,
        sess: &mut PgTxnState,
        sql: &str,
    ) -> (Vec<QueryResult>, u8) {
        let (result, status) = run(cluster, sess, sql);
        (result.unwrap_or_else(|e| panic!("{sql}: {e}")), status)
    }

    fn row_ids(cluster: &mut SqlShardCluster<OsEnv>) -> Vec<i64> {
        let mut ids = Vec::new();
        for result in cluster
            .execute_sql("SELECT id FROM items ORDER BY id")
            .unwrap()
        {
            if let QueryResult::Rows { rows, .. } = result {
                for row in rows {
                    if let axion_schema::Value::Int(id) = row[0] {
                        ids.push(id);
                    }
                }
            }
        }
        ids
    }

    #[test]
    fn buffered_savepoint_rollback_release_and_commit() {
        let (_dirs, mut cluster) = setup();
        let mut sess = PgTxnState::default();
        assert_eq!(ok_status(&mut cluster, &mut sess, "BEGIN").1, b'T');
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (1, 10)");
        ok_status(&mut cluster, &mut sess, "SAVEPOINT a");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (2, 20)");
        ok_status(&mut cluster, &mut sess, "SAVEPOINT b");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (3, 30)");
        let (results, status) =
            ok_status(&mut cluster, &mut sess, "ROLLBACK TO SAVEPOINT a");
        assert_eq!(status, b'T');
        assert!(matches!(
            results.as_slice(),
            [QueryResult::Command { tag }] if tag == "ROLLBACK"
        ));
        // Rolling back to `a` destroyed the later savepoint `b`.
        let (err, status) = run(&mut cluster, &mut sess, "ROLLBACK TO SAVEPOINT b");
        assert_eq!(err.unwrap_err().sqlstate(), "3B001");
        assert_eq!(status, b'E');
        let err = run(&mut cluster, &mut sess, "INSERT INTO items VALUES (9, 9)")
            .0
            .unwrap_err();
        assert_eq!(err.sqlstate(), "25P02");
        // Recovery through the still-active savepoint clears the aborted state.
        let (_, status) = ok_status(&mut cluster, &mut sess, "ROLLBACK TO a");
        assert_eq!(status, b'T');
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (4, 40)");
        let (results, status) = ok_status(&mut cluster, &mut sess, "RELEASE SAVEPOINT a");
        assert_eq!(status, b'T');
        assert!(matches!(
            results.as_slice(),
            [QueryResult::Command { tag }] if tag == "RELEASE"
        ));
        let (_, status) = ok_status(&mut cluster, &mut sess, "COMMIT");
        assert_eq!(status, b'I');
        assert_eq!(row_ids(&mut cluster), vec![1, 4]);
    }

    #[test]
    fn savepoint_recovers_aborted_buffered_transaction_without_losing_prior_dml() {
        let (_dirs, mut cluster) = setup();
        let mut sess = PgTxnState::default();
        ok_status(&mut cluster, &mut sess, "BEGIN");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (10, 1)");
        ok_status(&mut cluster, &mut sess, "SAVEPOINT keep");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (11, 1)");
        let (err, status) = run(&mut cluster, &mut sess, "SELECT * FROM missing_table");
        assert!(err.is_err());
        assert_eq!(status, b'E');
        let err = run(&mut cluster, &mut sess, "INSERT INTO items VALUES (12, 1)")
            .0
            .unwrap_err();
        assert_eq!(err.sqlstate(), "25P02");
        ok_status(&mut cluster, &mut sess, "ROLLBACK TO keep");
        let (_, status) = ok_status(&mut cluster, &mut sess, "COMMIT");
        assert_eq!(status, b'I');
        assert_eq!(row_ids(&mut cluster), vec![10]);
    }

    #[test]
    fn savepoint_requires_transaction_and_supports_quoted_names_and_comments() {
        let (_dirs, mut cluster) = setup();
        let mut sess = PgTxnState::default();
        let (err, status) = run(&mut cluster, &mut sess, "SAVEPOINT a");
        assert_eq!(err.unwrap_err().sqlstate(), "25P01");
        assert_eq!(status, b'I');
        let err = run(&mut cluster, &mut sess, "ROLLBACK TO a")
            .0
            .unwrap_err();
        assert_eq!(err.sqlstate(), "25P01");
        let err = run(&mut cluster, &mut sess, "RELEASE a")
            .0
            .unwrap_err();
        assert_eq!(err.sqlstate(), "25P01");

        ok_status(&mut cluster, &mut sess, "BEGIN");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (1, 1)");
        ok_status(
            &mut cluster,
            &mut sess,
            "/* before */ SAVEPOINT \"Mixed Case\" -- trailing",
        );
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (2, 2)");
        ok_status(
            &mut cluster,
            &mut sess,
            "ROLLBACK TO SAVEPOINT \"Mixed Case\"",
        );
        ok_status(&mut cluster, &mut sess, "ROLLBACK WORK");
        assert_eq!(row_ids(&mut cluster), Vec::<i64>::new());

        ok_status(&mut cluster, &mut sess, "BEGIN");
        ok_status(&mut cluster, &mut sess, "INSERT INTO items VALUES (3, 3)");
        ok_status(&mut cluster, &mut sess, "COMMIT WORK");
        assert_eq!(row_ids(&mut cluster), vec![3]);
    }
}
