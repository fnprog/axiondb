//! Std-only JSON-over-HTTP SQL API over `axion_schema::TableEngine`.
//!
//! Endpoints:
//! - `POST /query`: JSON body `{ "sql": "...", "params": [...], "max_rows": N }`.
//! - `POST /query-arrow` (alias `POST /adbc`): same JSON request, returns an Arrow IPC stream
//!   (`application/vnd.apache.arrow.stream`) for a single row-returning statement.
//! - `GET /schema-arrow?table=<name>`: Arrow IPC stream containing that table's schema and an
//!   empty record batch.
//! - `GET /metadata`: deterministic server capability/limits metadata JSON.
//! - `GET /health`: liveness/configuration status.
//! - `GET /tables`: sorted table names.
//! - `GET /schema`: full catalog schema JSON for all tables.
//!
//! SQL positional placeholders `$1..$n` are bound from `params` in the HTTP layer
//! (outside string literals, quoted identifiers, and comments) using deterministic
//! SQL literal rendering. Responses and errors are emitted with fixed field order,
//! deterministic escaping, and PostgreSQL-style `sqlstate` codes.
//!
//! The Arrow IPC writer is deterministic and std-only by default. The optional
//! `arrow` feature enables Apache Arrow interop in `axion-arrow` (used by tests).

pub mod json;

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(feature = "tls")]
use rustls::{ServerConfig, ServerConnection, StreamOwned};

use axion_arrow::rows_to_ipc_stream;
use axion_hal::Environment;
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};
use json::{json_escape_into, parse_json, JsonValue};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADER_COUNT: usize = 100;
const MAX_PARAMS: usize = 1024;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);

/// Optional graph SQL routing hook for the HTTP SQL server.
pub trait GraphSqlHook: Send + Sync {
    /// True when `sql` is graph SQL and must be dispatched to the graph backend.
    fn handles(&self, sql: &str) -> bool;
    /// True when the graph script may mutate the graph (used for read-only mode).
    fn is_write(&self, sql: &str) -> bool;
    /// Executes graph SQL; `read_only` denies graph mutations.
    fn execute(&self, sql: &str, read_only: bool) -> Result<Vec<QueryResult>, SchemaError>;
}

/// Optional routing hook for eligible read-only SQL executed while the shared
/// engine mutex is held. Returning `Ok(None)` falls back to the normal row
/// engine path; writes/transactions must return `Ok(None)`.
pub trait SqlHttpRoutingHook<E: Environment>: Send + Sync {
    fn route_sql(
        &self,
        engine: &mut TableEngine<E>,
        sql: &str,
    ) -> Result<Option<Vec<QueryResult>>, SchemaError>;
}

/// Limits and access controls enforced by the HTTP SQL server.
#[derive(Clone)]
pub struct SqlHttpConfig {
    /// Optional bearer token or `X-API-Key` required for all endpoints except `/health`.
    pub auth_token: Option<String>,
    /// When true, only read-only statements (`SELECT`, `WITH`, `SHOW`, `EXPLAIN`, no-op txn/set) run.
    pub read_only: bool,
    /// Maximum HTTP request body size in bytes.
    pub max_request_bytes: usize,
    /// Maximum SQL text length in bytes.
    pub max_sql_bytes: usize,
    /// Maximum rows returned per result set (also the default for absent `max_rows`).
    pub max_result_rows: usize,
    /// Maximum serialized success response size in bytes.
    pub max_response_bytes: usize,
    /// Maximum number of semicolon-separated statements accepted in one request.
    pub max_statements: usize,
    /// How long server shutdown waits for active connection handlers to finish
    /// before detaching any that are still blocked (default 5 seconds).
    pub drain_timeout: Duration,
    /// Optional rustls server configuration; when set the listener is TLS-only
    /// (no plaintext HTTP fallback). Requires the `tls` Cargo feature.
    #[cfg(feature = "tls")]
    pub tls: Option<Arc<ServerConfig>>,
    /// Optional graph SQL hook; when absent graph SQL is rejected by the row engine and
    /// `/graph/query` fails closed with "graph capability not enabled".
    pub graph_hook: Option<Arc<dyn GraphSqlHook>>,
}

impl std::fmt::Debug for SqlHttpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("SqlHttpConfig");
        out.field("auth_token", &self.auth_token.as_ref().map(|_| "<redacted>"))
            .field("read_only", &self.read_only)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("max_sql_bytes", &self.max_sql_bytes)
            .field("max_result_rows", &self.max_result_rows)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_statements", &self.max_statements)
            .field("drain_timeout", &self.drain_timeout);
        #[cfg(feature = "tls")]
        out.field("tls_configured", &self.tls.is_some());
        out.field("graph_enabled", &self.graph_hook.is_some()).finish()
    }
}

impl Default for SqlHttpConfig {
    fn default() -> Self {
        Self {
            auth_token: None,
            read_only: false,
            max_request_bytes: 1024 * 1024,
            max_sql_bytes: 64 * 1024,
            max_result_rows: 1000,
            max_response_bytes: 1024 * 1024,
            max_statements: 16,
            drain_timeout: Duration::from_secs(5),
            #[cfg(feature = "tls")]
            tls: None,
            graph_hook: None,
        }
    }
}

/// Loads a PEM certificate chain and private key into a rustls server configuration.
#[cfg(feature = "tls")]
#[allow(deprecated)]
pub fn load_tls_config(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> io::Result<Arc<rustls::ServerConfig>> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &cert_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid cert PEM: {e}")))?;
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
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Arc::new(config))
}

impl SqlHttpConfig {
    /// Enables TLS from PEM certificate chain + private key bytes.
    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Self> {
        self.tls = Some(load_tls_config(cert_pem, key_pem)?);
        Ok(self)
    }

    /// Enables TLS from a prebuilt rustls server configuration.
    #[cfg(feature = "tls")]
    pub fn with_tls_config(mut self, tls: Arc<rustls::ServerConfig>) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Enables TLS from a prebuilt rustls server configuration in place.
    #[cfg(feature = "tls")]
    pub fn set_tls_config(&mut self, tls: Arc<rustls::ServerConfig>) {
        self.tls = Some(tls);
    }

    /// True when the server will wrap accepted connections with TLS.
    #[cfg(feature = "tls")]
    pub fn tls_enabled(&self) -> bool {
        self.tls.is_some()
    }
}

/// Tracks in-flight connection handlers so shutdown can drain them instead of detaching.
struct ConnectionTracker {
    active: Mutex<usize>,
    idle: Condvar,
}

impl ConnectionTracker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            active: Mutex::new(0),
            idle: Condvar::new(),
        })
    }

    fn lock_active(&self) -> std::sync::MutexGuard<'_, usize> {
        self.active.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    fn enter(self: &Arc<Self>) -> ConnectionGuard {
        *self.lock_active() += 1;
        ConnectionGuard {
            tracker: Arc::clone(self),
        }
    }

    fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut active = self.lock_active();
        while *active > 0 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let (next, wait) = self
                .idle
                .wait_timeout(active, remaining)
                .unwrap_or_else(|poison| poison.into_inner());
            active = next;
            if wait.timed_out() && *active > 0 {
                return false;
            }
        }
        true
    }

    #[cfg(test)]
    fn active(&self) -> usize {
        *self.lock_active()
    }
}

struct ConnectionGuard {
    tracker: Arc<ConnectionTracker>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let mut active = self.tracker.lock_active();
        *active = active.saturating_sub(1);
        if *active == 0 {
            self.tracker.idle.notify_all();
        }
    }
}

struct ServerState<E: Environment> {
    engine: Arc<Mutex<TableEngine<E>>>,
    config: SqlHttpConfig,
    router: Option<Arc<dyn SqlHttpRoutingHook<E>>>,
}

/// Background threaded HTTP SQL server handle. Dropping it stops the accept loop.
pub struct SqlHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    tracker: Arc<ConnectionTracker>,
    drain_timeout: Duration,
}

impl SqlHttpServer {
    /// Binds `addr` (use port 0 for an ephemeral port) and starts the accept thread.
    pub fn bind<E>(addr: &str, engine: TableEngine<E>, config: SqlHttpConfig) -> io::Result<Self>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::bind_impl(addr, Arc::new(Mutex::new(engine)), config, None, None)
    }

    /// Binds `addr` over an engine shared with another frontend (for example PGWire).
    pub fn bind_shared<E>(
        addr: &str,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: SqlHttpConfig,
    ) -> io::Result<Self>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::bind_impl(addr, engine, config, None, None)
    }

    /// Like `bind_shared`, but also stops accepting when the shared `shutdown` flag is set.
    pub fn bind_shared_with_shutdown<E>(
        addr: &str,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: SqlHttpConfig,
        shutdown: Arc<AtomicBool>,
    ) -> io::Result<Self>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::bind_impl(addr, engine, config, Some(shutdown), None)
    }

    /// Like `bind_shared_with_shutdown`, with an optional SQL routing hook used
    /// by the facade server to route eligible SELECTs through `HybridTable`.
    pub fn bind_shared_with_shutdown_and_router<E>(
        addr: &str,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: SqlHttpConfig,
        shutdown: Arc<AtomicBool>,
        router: Option<Arc<dyn SqlHttpRoutingHook<E>>>,
    ) -> io::Result<Self>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::bind_impl(addr, engine, config, Some(shutdown), router)
    }

    fn bind_impl<E>(
        addr: &str,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: SqlHttpConfig,
        shutdown: Option<Arc<AtomicBool>>,
        router: Option<Arc<dyn SqlHttpRoutingHook<E>>>,
    ) -> io::Result<Self>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        let listener = TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;
        if shutdown.is_some() {
            listener.set_nonblocking(true)?;
        }
        let drain_timeout = config.drain_timeout;
        let state = Arc::new(ServerState { engine, config, router });
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let tracker = ConnectionTracker::new();
        let loop_tracker = Arc::clone(&tracker);
        let accept_thread = thread::Builder::new()
            .name("axion-sql-http".to_string())
            .spawn(move || accept_loop(listener, state, thread_stop, shutdown, loop_tracker))?;
        Ok(Self {
            addr: local_addr,
            stop,
            accept_thread: Some(accept_thread),
            tracker,
            drain_timeout,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Signals the accept loop to stop without waiting for the accept thread.
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
    }
}

impl Drop for SqlHttpServer {
    fn drop(&mut self) {
        self.shutdown();
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        // Drain normal in-flight requests before the caller flushes/reopens the engine.
        // Connections still blocked after the grace period are left to their socket timeouts.
        let _ = self.tracker.wait_idle(self.drain_timeout);
    }
}

fn accept_loop<E: Environment + Send + 'static>(
    listener: TcpListener,
    state: Arc<ServerState<E>>,
    stop: Arc<AtomicBool>,
    shutdown: Option<Arc<AtomicBool>>,
    tracker: Arc<ConnectionTracker>,
) where
    E::File: Send,
{
    let is_stopped = || {
        stop.load(Ordering::SeqCst)
            || shutdown
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
    };
    while !is_stopped() {
        match listener.accept() {
            Ok((stream, _)) => {
                if is_stopped() {
                    break;
                }
                let state = Arc::clone(&state);
                let guard = tracker.enter();
                let stream = match wrap_connection(stream, &state.config) {
                    Ok(stream) => stream,
                    Err(_) => continue,
                };
                let _ = thread::Builder::new()
                    .name("axion-sql-http-conn".to_string())
                    .spawn(move || {
                        let _guard = guard;
                        handle_connection(stream, state);
                    });
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if is_stopped() {
                    break;
                }
            }
        }
    }
}

struct QueryRequest {
    sql: String,
    params: Vec<JsonValue>,
    max_rows: Option<usize>,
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

enum StreamInner {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(StreamOwned<ServerConnection, TcpStream>),
}

#[cfg(feature = "tls")]
impl Drop for StreamInner {
    fn drop(&mut self) {
        if let StreamInner::Tls(stream) = self {
            stream.conn.send_close_notify();
            let _ = stream.flush();
            let _ = stream.sock.shutdown(std::net::Shutdown::Write);
        }
    }
}

/// Cloneable connection stream supporting plain TCP and optional rustls TLS.
struct HttpStream(Arc<Mutex<StreamInner>>);

impl HttpStream {
    fn plain(stream: TcpStream) -> Self {
        Self(Arc::new(Mutex::new(StreamInner::Plain(stream))))
    }

    #[cfg(feature = "tls")]
    fn tls(stream: StreamOwned<ServerConnection, TcpStream>) -> Self {
        Self(Arc::new(Mutex::new(StreamInner::Tls(stream))))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StreamInner> {
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self(Arc::clone(&self.0)))
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.lock() {
            StreamInner::Plain(stream) => stream.set_read_timeout(timeout),
            #[cfg(feature = "tls")]
            StreamInner::Tls(stream) => stream.sock.set_read_timeout(timeout),
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &*self.lock() {
            StreamInner::Plain(stream) => stream.set_write_timeout(timeout),
            #[cfg(feature = "tls")]
            StreamInner::Tls(stream) => stream.sock.set_write_timeout(timeout),
        }
    }
}

impl Read for HttpStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut *self.lock() {
            StreamInner::Plain(stream) => stream.read(buf),
            #[cfg(feature = "tls")]
            StreamInner::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for HttpStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut *self.lock() {
            StreamInner::Plain(stream) => stream.write(buf),
            #[cfg(feature = "tls")]
            StreamInner::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut *self.lock() {
            StreamInner::Plain(stream) => stream.flush(),
            #[cfg(feature = "tls")]
            StreamInner::Tls(stream) => stream.flush(),
        }
    }
}

fn wrap_connection(stream: TcpStream, config: &SqlHttpConfig) -> io::Result<HttpStream> {
    #[cfg(feature = "tls")]
    if let Some(tls) = &config.tls {
        let conn = ServerConnection::new(Arc::clone(tls))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        return Ok(HttpStream::tls(StreamOwned::new(conn, stream)));
    }
    let _ = config;
    Ok(HttpStream::plain(stream))
}

fn handle_connection<E: Environment + Send + 'static>(
    mut stream: HttpStream,
    state: Arc<ServerState<E>>,
) {
    let _ = stream.set_read_timeout(Some(CONNECTION_TIMEOUT));
    let _ = stream.set_write_timeout(Some(CONNECTION_TIMEOUT));
    let mut reader = match stream.try_clone() {
        Ok(clone) => BufReader::new(clone),
        Err(_) => return,
    };
    let mut remaining = MAX_HEADER_BYTES;
    let request_line = match read_line_limited(&mut reader, &mut remaining) {
        Ok(Some(line)) => line,
        Ok(None) => return,
        Err(_) => {
            respond_error(
                &mut stream,
                "431 Request Header Fields Too Large",
                "54000",
                "request headers exceed maximum size",
            );
            return;
        }
    };
    let request_line = match String::from_utf8(request_line) {
        Ok(line) => line,
        Err(_) => {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "request line is not valid UTF-8",
            );
            return;
        }
    };
    let mut parts = request_line
        .trim_end_matches(['\r', '\n'])
        .split_whitespace();
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next())
    else {
        respond_error(
            &mut stream,
            "400 Bad Request",
            "08P01",
            "malformed HTTP request line",
        );
        return;
    };
    if !version.starts_with("HTTP/1.") || parts.next().is_some() {
        respond_error(
            &mut stream,
            "400 Bad Request",
            "08P01",
            "unsupported HTTP request line",
        );
        return;
    }
    let method = method.to_string();
    let target = target.to_string();

    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    loop {
        let line = match read_line_limited(&mut reader, &mut remaining) {
            Ok(Some(line)) => line,
            Ok(None) => {
                respond_error(
                    &mut stream,
                    "400 Bad Request",
                    "08P01",
                    "unexpected EOF while reading headers",
                );
                return;
            }
            Err(_) => {
                respond_error(
                    &mut stream,
                    "431 Request Header Fields Too Large",
                    "54000",
                    "request headers exceed maximum size",
                );
                return;
            }
        };
        let line = match String::from_utf8(line) {
            Ok(line) => line,
            Err(_) => {
                respond_error(
                    &mut stream,
                    "400 Bad Request",
                    "08P01",
                    "header line is not valid UTF-8",
                );
                return;
            }
        };
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEADER_COUNT {
            respond_error(
                &mut stream,
                "431 Request Header Fields Too Large",
                "54000",
                "too many request headers",
            );
            return;
        }
        let Some((name, value)) = trimmed.split_once(':') else {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "malformed HTTP header",
            );
            return;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        if name.is_empty() {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "malformed HTTP header",
            );
            return;
        }
        if value
            .bytes()
            .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "invalid control character in HTTP header",
            );
            return;
        }
        if headers.contains_key(&name) {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "duplicate HTTP header",
            );
            return;
        }
        headers.insert(name, value);
    }

    if let Some(encoding) = headers.get("transfer-encoding") {
        if !encoding.eq_ignore_ascii_case("identity") {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "0A000",
                "Transfer-Encoding is not supported; send Content-Length",
            );
            return;
        }
    }

    let content_length = match headers.get("content-length") {
        Some(raw) => match raw.parse::<usize>() {
            Ok(len) => len,
            Err(_) => {
                respond_error(
                    &mut stream,
                    "400 Bad Request",
                    "08P01",
                    "invalid Content-Length header",
                );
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
            format!(
                "request body exceeds maximum of {} bytes",
                state.config.max_request_bytes
            ),
        );
        return;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        if reader.read_exact(&mut body).is_err() {
            respond_error(
                &mut stream,
                "400 Bad Request",
                "08P01",
                "incomplete HTTP request body",
            );
            return;
        }
    }

    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, query),
        None => (target.as_str(), ""),
    };
    if method == "OPTIONS" {
        respond(&mut stream, "204 No Content", "text/plain", b"", &[]);
        return;
    }

    let known_path = matches!(
        path,
        "/query"
            | "/query-arrow"
            | "/adbc"
            | "/graph/query"
            | "/schema-arrow"
            | "/metadata"
            | "/health"
            | "/tables"
            | "/schema"
    );
    if !known_path {
        respond_error(
            &mut stream,
            "404 Not Found",
            "0A000",
            format!("unknown endpoint '{path}'"),
        );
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
        ("POST", "/graph/query") => handle_graph_query(&mut stream, &state, &body),
        ("POST", "/query-arrow") | ("POST", "/adbc") => {
            handle_query_arrow(&mut stream, &state, &body)
        }
        ("GET", "/schema-arrow") => handle_schema_arrow(&mut stream, &state, query),
        ("GET", "/metadata") => handle_metadata(&mut stream, &state),
        ("GET", "/health") => {
            let body = format!(
                "{{\"ok\":true,\"status\":\"ok\",\"read_only\":{}}}",
                state.config.read_only
            );
            respond(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                body.as_bytes(),
                &[],
            );
        }
        ("GET", "/tables") => handle_tables(&mut stream, &state),
        ("GET", "/schema") => handle_schema(&mut stream, &state),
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
        if token_matches(api_key.trim(), expected) {
            return true;
        }
    }
    if let Some(auth) = headers.get("authorization") {
        let trimmed = auth.trim();
        if let Some((scheme, token)) = trimmed.split_once(' ') {
            if scheme.eq_ignore_ascii_case("bearer") && token_matches(token.trim(), expected) {
                return true;
            }
        }
    }
    false
}

/// Constant-time token comparison independent of either input length: both sides are
/// reduced to fixed-size SHA-256 digests and compared byte-for-byte without early exit.
fn token_matches(expected: &str, provided: &str) -> bool {
    let expected_hash = sha256(expected.as_bytes());
    let provided_hash = sha256(provided.as_bytes());
    let mut diff = 0u8;
    for idx in 0..expected_hash.len() {
        diff |= expected_hash[idx] ^ provided_hash[idx];
    }
    diff == 0
}

fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for idx in 0..16 {
            w[idx] = u32::from_be_bytes(chunk[idx * 4..idx * 4 + 4].try_into().unwrap());
        }
        for idx in 16..64 {
            let s0 = w[idx - 15].rotate_right(7) ^ w[idx - 15].rotate_right(18) ^ (w[idx - 15] >> 3);
            let s1 = w[idx - 2].rotate_right(17) ^ w[idx - 2].rotate_right(19) ^ (w[idx - 2] >> 10);
            w[idx] = w[idx - 16]
                .wrapping_add(s0)
                .wrapping_add(w[idx - 7])
                .wrapping_add(s1);
        }
        let mut a = state[0];
        let mut b = state[1];
        let mut c = state[2];
        let mut d = state[3];
        let mut e = state[4];
        let mut f = state[5];
        let mut g = state[6];
        let mut h = state[7];
        for idx in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[idx])
                .wrapping_add(w[idx]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }
    let mut out = [0u8; 32];
    for idx in 0..8 {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&state[idx].to_be_bytes());
    }
    out
}

fn read_line_limited<R: BufRead>(
    reader: &mut R,
    remaining: &mut usize,
) -> io::Result<Option<Vec<u8>>> {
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "header line exceeds limit",
                ));
            }
            out.extend_from_slice(&buf[..take]);
            reader.consume(take);
            *remaining -= take;
            return Ok(Some(out));
        }
        let take = buf.len();
        if out.len() + take > *remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "header line exceeds limit",
            ));
        }
        out.extend_from_slice(buf);
        reader.consume(take);
        *remaining -= take;
    }
}

fn respond_error(
    stream: &mut HttpStream,
    status: &'static str,
    sqlstate: &str,
    message: impl AsRef<str>,
) {
    respond_error_with_headers(stream, status, sqlstate, message, &[]);
}

fn respond_error_with_headers(
    stream: &mut HttpStream,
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
    respond(
        stream,
        status,
        "application/json; charset=utf-8",
        body.as_bytes(),
        extra,
    );
}

fn respond(
    stream: &mut HttpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra_headers: &[(&str, &str)],
) {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; frame-ancestors 'none'\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: content-type, authorization, x-api-key\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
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

fn parse_query_request(body: &[u8]) -> Result<QueryRequest, ApiError> {
    let text = std::str::from_utf8(body).map_err(|_| {
        ApiError::new(
            "400 Bad Request",
            "22P02",
            "request body is not valid UTF-8",
        )
    })?;
    let value = parse_json(text).map_err(|err| {
        ApiError::new(
            "400 Bad Request",
            "22P02",
            format!("invalid JSON request body: {err}"),
        )
    })?;
    let fields = value.as_object().ok_or_else(|| {
        ApiError::new(
            "400 Bad Request",
            "22P02",
            "request body must be a JSON object",
        )
    })?;
    let mut sql: Option<String> = None;
    let mut params: Option<Vec<JsonValue>> = None;
    let mut max_rows: Option<usize> = None;
    for (key, field_value) in fields {
        match key.as_str() {
            "sql" => {
                let Some(text) = field_value.as_str() else {
                    return Err(ApiError::new(
                        "400 Bad Request",
                        "22P02",
                        "'sql' must be a string",
                    ));
                };
                sql = Some(text.to_string());
            }
            "params" => {
                let items = field_value.as_array().ok_or_else(|| {
                    ApiError::new("400 Bad Request", "22P02", "'params' must be an array")
                })?;
                if items.len() > MAX_PARAMS {
                    return Err(ApiError::new(
                        "400 Bad Request",
                        "54000",
                        format!("too many parameters (maximum {MAX_PARAMS})"),
                    ));
                }
                for item in items {
                    if !matches!(
                        item,
                        JsonValue::Null
                            | JsonValue::Bool(_)
                            | JsonValue::Int(_)
                            | JsonValue::Float(_)
                            | JsonValue::String(_)
                    ) {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            "parameters must be scalar JSON values",
                        ));
                    }
                }
                params = Some(items.to_vec());
            }
            "max_rows" => {
                let n = field_value.as_i64().ok_or_else(|| {
                    ApiError::new("400 Bad Request", "22P02", "'max_rows' must be an integer")
                })?;
                if n < 0 {
                    return Err(ApiError::new(
                        "400 Bad Request",
                        "22023",
                        "'max_rows' must be non-negative",
                    ));
                }
                max_rows = Some(usize::try_from(n).map_err(|_| {
                    ApiError::new("400 Bad Request", "22023", "'max_rows' is too large")
                })?);
            }
            other => {
                return Err(ApiError::new(
                    "400 Bad Request",
                    "22023",
                    format!("unknown request field '{other}'"),
                ));
            }
        }
    }
    let sql = sql
        .ok_or_else(|| ApiError::new("400 Bad Request", "42601", "missing required field 'sql'"))?;
    Ok(QueryRequest {
        sql,
        params: params.unwrap_or_default(),
        max_rows,
    })
}

struct PreparedRequest {
    sql: String,
    max_rows: usize,
}

fn prepare_request<E: Environment>(
    state: &ServerState<E>,
    body: &[u8],
) -> Result<PreparedRequest, ApiError> {
    let request = parse_query_request(body)?;
    if request.sql.trim().is_empty() {
        return Err(ApiError::new(
            "400 Bad Request",
            "42601",
            "SQL text must not be empty",
        ));
    }
    if request.sql.len() > state.config.max_sql_bytes {
        return Err(ApiError::new(
            "413 Payload Too Large",
            "54000",
            format!(
                "SQL text exceeds maximum of {} bytes",
                state.config.max_sql_bytes
            ),
        ));
    }
    let sql = substitute_params(&request.sql, &request.params)
        .map_err(|err| ApiError::new("400 Bad Request", "42P02", err))?;
    let statements = split_statements(&sql);
    if statements.is_empty() {
        return Err(ApiError::new(
            "400 Bad Request",
            "42601",
            "SQL text contains no statements",
        ));
    }
    if statements.len() > state.config.max_statements {
        return Err(ApiError::new(
            "400 Bad Request",
            "54000",
            format!(
                "too many SQL statements in one request (maximum {})",
                state.config.max_statements
            ),
        ));
    }
    if state.config.read_only {
        if let Some(hook) = state
            .config
            .graph_hook
            .as_ref()
            .filter(|hook| hook.handles(&sql))
        {
            if hook.is_write(&sql) {
                return Err(ApiError::new(
                    "403 Forbidden",
                    "42501",
                    "read-only mode denies graph mutation statements",
                ));
            }
        } else {
            for statement in &statements {
                let keyword = leading_keyword(statement).unwrap_or_default();
                if !matches!(
                    keyword.as_str(),
                    "select"
                        | "with"
                        | "show"
                        | "explain"
                        | "begin"
                        | "commit"
                        | "rollback"
                        | "set"
                ) {
                    return Err(ApiError::new(
                        "403 Forbidden",
                        "42501",
                        format!("read-only mode denies statement starting with '{keyword}'"),
                    ));
                }
            }
        }
    }
    let max_rows = request
        .max_rows
        .unwrap_or(state.config.max_result_rows)
        .min(state.config.max_result_rows);
    Ok(PreparedRequest { sql, max_rows })
}

fn api_error_from_schema(err: &SchemaError) -> ApiError {
    let status = match err {
        SchemaError::PermissionDenied(_) => "403 Forbidden",
        _ => "400 Bad Request",
    };
    ApiError::new(status, err.sqlstate(), err.to_string())
}

fn execute_request<E: Environment>(
    state: &ServerState<E>,
    sql: &str,
) -> Result<Vec<QueryResult>, ApiError> {
    if let Some(hook) = state
        .config
        .graph_hook
        .as_ref()
        .filter(|hook| hook.handles(sql))
    {
        return hook
            .execute(sql, state.config.read_only)
            .map_err(|err| api_error_from_schema(&err));
    }
    let mut engine = state
        .engine
        .lock()
        .map_err(|_| ApiError::new("500 Internal Server Error", "XX000", "engine lock poisoned"))?;
    if let Some(router) = &state.router {
        match router.route_sql(&mut engine, sql) {
            Ok(Some(results)) => {
                drop(engine);
                return Ok(results);
            }
            Ok(None) => {}
            Err(err) => {
                drop(engine);
                return Err(api_error_from_schema(&err));
            }
        }
    }
    let execution = engine.execute_sql_group(&[sql]);
    drop(engine);
    let mut grouped = execution.map_err(|err| api_error_from_schema(&err))?;
    match grouped.pop() {
        Some(Ok(results)) => Ok(results),
        Some(Err(err)) => Err(api_error_from_schema(&err)),
        None => Ok(Vec::new()),
    }
}

fn handle_query<E: Environment>(stream: &mut HttpStream, state: &ServerState<E>, body: &[u8]) {
    let prepared = match prepare_request(state, body) {
        Ok(prepared) => prepared,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    let results = match execute_request(state, &prepared.sql) {
        Ok(results) => results,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    let body = match success_json(&results, prepared.max_rows) {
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
    respond(
        stream,
        "200 OK",
        "application/json; charset=utf-8",
        body.as_bytes(),
        &[],
    );
}

fn handle_graph_query<E: Environment>(
    stream: &mut HttpStream,
    state: &ServerState<E>,
    body: &[u8],
) {
    let Some(hook) = state.config.graph_hook.as_ref() else {
        respond_error(
            stream,
            "403 Forbidden",
            "42501",
            "graph capability is not enabled on this server",
        );
        return;
    };
    let prepared = match prepare_request(state, body) {
        Ok(prepared) => prepared,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    if !hook.handles(&prepared.sql) {
        respond_error(
            stream,
            "400 Bad Request",
            "0A000",
            "/graph/query requires a graph SQL statement",
        );
        return;
    }
    let results = match hook.execute(&prepared.sql, state.config.read_only) {
        Ok(results) => results,
        Err(err) => {
            let err = api_error_from_schema(&err);
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    let body = match success_json(&results, prepared.max_rows) {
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
    respond(
        stream,
        "200 OK",
        "application/json; charset=utf-8",
        body.as_bytes(),
        &[],
    );
}

fn handle_query_arrow<E: Environment>(stream: &mut HttpStream, state: &ServerState<E>, body: &[u8]) {
    let prepared = match prepare_request(state, body) {
        Ok(prepared) => prepared,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    let mut results = match execute_request(state, &prepared.sql) {
        Ok(results) => results,
        Err(err) => {
            respond_error(stream, err.status, err.sqlstate, err.message);
            return;
        }
    };
    if results.len() != 1 {
        respond_error(
            stream,
            "400 Bad Request",
            "0A000",
            "Arrow query endpoint requires exactly one row-returning statement",
        );
        return;
    }
    let QueryResult::Rows { columns, rows, .. } = results.pop().unwrap() else {
        respond_error(
            stream,
            "400 Bad Request",
            "0A000",
            "Arrow query endpoint requires a statement that returns rows",
        );
        return;
    };
    let returned = rows.len().min(prepared.max_rows);
    let payload = match rows_to_ipc_stream(&columns, &rows[..returned]) {
        Ok(payload) => payload,
        Err(err) => {
            respond_error(
                stream,
                "500 Internal Server Error",
                "XX000",
                format!("failed to encode Arrow IPC stream: {err}"),
            );
            return;
        }
    };
    if payload.len() > state.config.max_response_bytes {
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
    let row_count = returned.to_string();
    let truncated = if rows.len() > returned {
        "true"
    } else {
        "false"
    };
    respond(
        stream,
        "200 OK",
        "application/vnd.apache.arrow.stream",
        &payload,
        &[
            ("X-Axion-IPC-Format", "stream"),
            ("X-Axion-Row-Count", &row_count),
            ("X-Axion-Truncated", truncated),
        ],
    );
}

fn decode_query_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            b'+' => {
                out.push(b' ');
                idx += 1;
            }
            b'%' if idx + 2 < bytes.len() => {
                let hex = |byte: u8| -> Option<u8> {
                    match byte {
                        b'0'..=b'9' => Some(byte - b'0'),
                        b'a'..=b'f' => Some(byte - b'a' + 10),
                        b'A'..=b'F' => Some(byte - b'A' + 10),
                        _ => None,
                    }
                };
                match (hex(bytes[idx + 1]), hex(bytes[idx + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                        idx += 3;
                    }
                    _ => {
                        out.push(bytes[idx]);
                        idx += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                idx += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_param(query: &str, wanted: &str) -> Option<String> {
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if decode_query_component(key) == wanted {
            return Some(decode_query_component(value));
        }
    }
    None
}

fn handle_schema_arrow<E: Environment>(
    stream: &mut HttpStream,
    state: &ServerState<E>,
    query: &str,
) {
    let Some(table) = query_param(query, "table").filter(|name| !name.is_empty()) else {
        respond_error(
            stream,
            "400 Bad Request",
            "42601",
            "missing required query parameter 'table'",
        );
        return;
    };
    let columns: Vec<(String, ColumnType)> = {
        let engine = match state.engine.lock() {
            Ok(guard) => guard,
            Err(_) => {
                respond_error(
                    stream,
                    "500 Internal Server Error",
                    "XX000",
                    "engine lock poisoned",
                );
                return;
            }
        };
        match engine.get_table(&table) {
            Ok(schema) => schema
                .columns
                .iter()
                .map(|col| (col.name.clone(), col.col_type))
                .collect(),
            Err(err) => {
                drop(engine);
                respond_engine_error(stream, &err);
                return;
            }
        }
    };
    let payload = match rows_to_ipc_stream(&columns, &[]) {
        Ok(payload) => payload,
        Err(err) => {
            respond_error(
                stream,
                "500 Internal Server Error",
                "XX000",
                format!("failed to encode Arrow IPC schema: {err}"),
            );
            return;
        }
    };
    if payload.len() > state.config.max_response_bytes {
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
    respond(
        stream,
        "200 OK",
        "application/vnd.apache.arrow.stream",
        &payload,
        &[("X-Axion-IPC-Format", "stream"), ("X-Axion-Row-Count", "0")],
    );
}

fn handle_metadata<E: Environment>(stream: &mut HttpStream, state: &ServerState<E>) {
    let config = &state.config;
    let body = format!(
        "{{\"ok\":true,\"service\":\"axion-sql-http\",\"arrow_ipc\":true,\"arrow_feature_enabled\":{},\"endpoints\":[\"/query\",\"/query-arrow\",\"/adbc\",\"/schema-arrow\",\"/metadata\",\"/health\",\"/tables\",\"/schema\"],\"limits\":{{\"max_request_bytes\":{},\"max_sql_bytes\":{},\"max_result_rows\":{},\"max_response_bytes\":{},\"max_statements\":{}}},\"auth_required\":{},\"read_only\":{}}}",
        cfg!(feature = "arrow"),
        config.max_request_bytes,
        config.max_sql_bytes,
        config.max_result_rows,
        config.max_response_bytes,
        config.max_statements,
        config.auth_token.is_some(),
        config.read_only,
    );
    if body.len() > config.max_response_bytes {
        respond_error(
            stream,
            "400 Bad Request",
            "54000",
            "response exceeds maximum size",
        );
        return;
    }
    respond(
        stream,
        "200 OK",
        "application/json; charset=utf-8",
        body.as_bytes(),
        &[],
    );
}

fn respond_engine_error(stream: &mut HttpStream, err: &SchemaError) {
    let status = match err {
        SchemaError::PermissionDenied(_) => "403 Forbidden",
        _ => "400 Bad Request",
    };
    respond_error(stream, status, err.sqlstate(), err.to_string());
}

fn success_json(results: &[QueryResult], max_rows: usize) -> Result<String, String> {
    let mut out = String::from("{\"ok\":true,\"results\":[");
    for (idx, result) in results.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        match result {
            QueryResult::Rows {
                columns,
                rows,
                plan,
            } => {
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
                out.push_str(if rows.len() > returned {
                    "true"
                } else {
                    "false"
                });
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

fn handle_tables<E: Environment>(stream: &mut HttpStream, state: &ServerState<E>) {
    let engine = match state.engine.lock() {
        Ok(guard) => guard,
        Err(_) => {
            respond_error(
                stream,
                "500 Internal Server Error",
                "XX000",
                "engine lock poisoned",
            );
            return;
        }
    };
    let mut names = match engine.list_tables() {
        Ok(names) => names,
        Err(err) => {
            drop(engine);
            respond_engine_error(stream, &err);
            return;
        }
    };
    drop(engine);
    names.sort();
    let mut body = String::from("{\"ok\":true,\"tables\":[");
    for (idx, name) in names.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        json_escape_into(&mut body, name);
    }
    body.push_str("]}");
    if body.len() > state.config.max_response_bytes {
        respond_error(
            stream,
            "400 Bad Request",
            "54000",
            "response exceeds maximum size",
        );
        return;
    }
    respond(
        stream,
        "200 OK",
        "application/json; charset=utf-8",
        body.as_bytes(),
        &[],
    );
}

fn handle_schema<E: Environment>(stream: &mut HttpStream, state: &ServerState<E>) {
    let engine = match state.engine.lock() {
        Ok(guard) => guard,
        Err(_) => {
            respond_error(
                stream,
                "500 Internal Server Error",
                "XX000",
                "engine lock poisoned",
            );
            return;
        }
    };
    let body = match schema_json(&engine) {
        Ok(body) => body,
        Err(err) => {
            drop(engine);
            respond_engine_error(stream, &err);
            return;
        }
    };
    drop(engine);
    if body.len() > state.config.max_response_bytes {
        respond_error(
            stream,
            "400 Bad Request",
            "54000",
            "response exceeds maximum size",
        );
        return;
    }
    respond(
        stream,
        "200 OK",
        "application/json; charset=utf-8",
        body.as_bytes(),
        &[],
    );
}

fn schema_json<E: Environment>(engine: &TableEngine<E>) -> Result<String, SchemaError> {
    let mut tables = engine.list_tables()?;
    tables.sort();
    let mut out = String::from("{\"ok\":true,\"tables\":[");
    for (table_idx, table_name) in tables.iter().enumerate() {
        if table_idx > 0 {
            out.push(',');
        }
        let schema = engine.get_table(table_name)?;
        out.push_str("{\"name\":");
        json_escape_into(&mut out, &schema.name);
        out.push_str(",\"primary_key\":");
        json_escape_into(&mut out, &schema.columns[schema.pk_idx].name);
        out.push_str(",\"columns\":[");
        for (col_idx, col) in schema.columns.iter().enumerate() {
            if col_idx > 0 {
                out.push(',');
            }
            out.push_str("{\"name\":");
            json_escape_into(&mut out, &col.name);
            out.push_str(",\"type\":");
            json_escape_into(&mut out, column_type_name(col.col_type));
            out.push_str(",\"nullable\":");
            out.push_str(if col.nullable { "true" } else { "false" });
            out.push_str(",\"primary_key\":");
            out.push_str(if col_idx == schema.pk_idx {
                "true"
            } else {
                "false"
            });
            out.push_str(",\"unique\":");
            out.push_str(if col.unique { "true" } else { "false" });
            out.push_str(",\"default\":");
            match &col.default {
                Some(value) => json_value_into(&mut out, value),
                None => out.push_str("null"),
            }
            out.push_str(",\"generated\":");
            match &col.generated {
                Some(expr) => json_escape_into(&mut out, expr),
                None => out.push_str("null"),
            }
            out.push('}');
        }
        out.push_str("],\"indexes\":[");
        for (idx_idx, index) in schema.indexes.iter().enumerate() {
            if idx_idx > 0 {
                out.push(',');
            }
            out.push_str("{\"name\":");
            json_escape_into(&mut out, &index.name);
            out.push_str(",\"columns\":[");
            for (col_pos, col_idx) in index.all_column_indices().enumerate() {
                if col_pos > 0 {
                    out.push(',');
                }
                json_escape_into(&mut out, &schema.columns[col_idx].name);
            }
            out.push_str("],\"unique\":");
            out.push_str(if index.unique { "true" } else { "false" });
            out.push('}');
        }
        out.push_str("],\"foreign_keys\":[");
        for (fk_idx, fk) in schema.foreign_keys.iter().enumerate() {
            if fk_idx > 0 {
                out.push(',');
            }
            out.push_str("{\"columns\":[");
            for (col_pos, col) in fk.all_columns().enumerate() {
                if col_pos > 0 {
                    out.push(',');
                }
                json_escape_into(&mut out, col);
            }
            out.push_str("],\"references_table\":");
            json_escape_into(&mut out, &fk.ref_table);
            out.push_str(",\"references_columns\":[");
            for (col_pos, col) in fk.all_ref_columns().enumerate() {
                if col_pos > 0 {
                    out.push(',');
                }
                json_escape_into(&mut out, col);
            }
            out.push_str("]}");
        }
        out.push_str("]}");
    }
    out.push_str("]}");
    Ok(out)
}

fn sql_literal_from_json(value: &JsonValue) -> Result<String, String> {
    match value {
        JsonValue::Null => Ok("NULL".to_string()),
        JsonValue::Bool(true) => Ok("TRUE".to_string()),
        JsonValue::Bool(false) => Ok("FALSE".to_string()),
        JsonValue::Int(v) => Ok(v.to_string()),
        JsonValue::Float(v) => {
            if !v.is_finite() {
                return Err("parameter FLOAT must be finite".to_string());
            }
            let normalized = if *v == 0.0 { 0.0 } else { *v };
            let mut rendered = format!("{normalized}");
            if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
                rendered.push_str(".0");
            }
            Ok(rendered)
        }
        JsonValue::String(text) => {
            let mut out = String::with_capacity(text.len() + 2);
            out.push('\'');
            for ch in text.chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
            Ok(out)
        }
        _ => Err("parameters must be scalar JSON values".to_string()),
    }
}

/// Replaces positional `$n` placeholders outside SQL strings/identifiers/comments.
fn substitute_params(sql: &str, params: &[JsonValue]) -> Result<String, String> {
    let bytes = sql.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                out.push(b'\'');
                i += 1;
                while i < bytes.len() {
                    out.push(bytes[i]);
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            out.push(b'\'');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                out.push(b'"');
                i += 1;
                while i < bytes.len() {
                    out.push(bytes[i]);
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            out.push(b'"');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                while i < bytes.len() {
                    out.push(bytes[i]);
                    let newline = bytes[i] == b'\n';
                    i += 1;
                    if newline {
                        break;
                    }
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                out.push(b'/');
                out.push(b'*');
                i += 2;
                while i < bytes.len() {
                    if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        out.push(b'*');
                        out.push(b'/');
                        i += 2;
                        break;
                    }
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b'$' if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() => {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
                let n = sql[start..end]
                    .parse::<usize>()
                    .map_err(|_| "invalid parameter number".to_string())?;
                if n == 0 || n > params.len() {
                    return Err(format!(
                        "parameter ${n} is not provided (params length is {})",
                        params.len()
                    ));
                }
                let literal = sql_literal_from_json(&params[n - 1])?;
                out.extend_from_slice(literal.as_bytes());
                i = end;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| "parameter substitution produced invalid UTF-8".to_string())
}

/// Splits semicolon-separated SQL statements while ignoring strings, quoted
/// identifiers, and comments. Comment-only fragments are omitted.
fn split_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                if i + 1 < bytes.len() {
                    i += 2;
                } else {
                    i = bytes.len();
                }
            }
            b';' => {
                let fragment = sql[start..i].trim();
                if !fragment.is_empty() && leading_keyword(fragment).is_some() {
                    statements.push(fragment);
                }
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    let tail = sql[start..].trim();
    if !tail.is_empty() && leading_keyword(tail).is_some() {
        statements.push(tail);
    }
    statements
}

fn leading_keyword(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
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
            if i + 1 < bytes.len() {
                i += 2;
            } else {
                return None;
            }
            continue;
        }
        if i < bytes.len() && bytes[i] == b'(' {
            i += 1;
            continue;
        }
        break;
    }
    if i >= bytes.len() {
        return None;
    }
    let start = i;
    if !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return Some(format!("{}", bytes[i] as char));
    }
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    Some(sql[start..i].to_ascii_lowercase())
}
#[cfg(test)]
mod security_tests {
    use super::*;

    #[test]
    fn sha256_matches_standard_vectors() {
        assert_eq!(
            sha256(b"").iter().map(|b| format!("{b:02x}")).collect::<String>(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256(b"abc").iter().map(|b| format!("{b:02x}")).collect::<String>(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn connection_tracker_drains_active_handlers_with_timeout() {
        let tracker = ConnectionTracker::new();
        assert!(tracker.wait_idle(Duration::from_millis(1)));

        let guard = tracker.enter();
        assert_eq!(tracker.active(), 1);
        // A blocked handler makes the bounded drain return false, not hang forever.
        assert!(!tracker.wait_idle(Duration::from_millis(5)));

        let waiter = {
            let tracker = Arc::clone(&tracker);
            thread::spawn(move || tracker.wait_idle(Duration::from_secs(2)))
        };
        drop(guard);
        assert!(waiter.join().expect("waiter thread"));
        assert_eq!(tracker.active(), 0);
        assert!(tracker.wait_idle(Duration::from_millis(1)));
    }

    #[test]
    fn token_matches_is_length_independent_and_debug_redacts_token() {
        assert!(token_matches("secret", "secret"));
        assert!(token_matches("", ""));
        assert!(!token_matches("secret", "secret-longer"));
        assert!(!token_matches("secret-longer", "secret"));
        assert!(!token_matches("secret", "secreT"));
        let mut cfg = SqlHttpConfig::default();
        cfg.auth_token = Some("very-secret-token".to_string());
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("very-secret-token"), "{debug}");
        assert!(debug.contains("redacted"), "{debug}");
    }
}
