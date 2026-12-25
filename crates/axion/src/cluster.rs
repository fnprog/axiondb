//! Sharded SQL HTTP frontend over `axion_sharding::SqlShardCluster`.
//!
//! This is a separate listener from the single-engine PGWire/SQL HTTP server so
//! ordinary `server` and `server+ha`/`cluster` HA deployments keep their existing
//! behavior. It exposes the documented sharded SQL subset (`POST /query` with
//! `{"sql":"...", "max_rows": N}`, `GET /health`, `GET /metadata`, `GET /tables`)
//! with the same token, read-only and request/result limit controls as
//! `axion-sql-http`. No positional `params` support is provided (inline literals).

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_schema::{ColumnType, QueryResult, Value};
use axion_sharding::{RouterError, SqlShardCluster};
use axion_sql_http::json::{json_escape_into, parse_json};
use axion_sql_http::SqlHttpConfig;

use crate::error::AxionError;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADER_COUNT: usize = 100;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);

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

struct HttpState {
    cluster: Arc<Mutex<SqlShardCluster<OsEnv>>>,
    config: SqlHttpConfig,
    active: Arc<AtomicUsize>,
}

/// Running sharded SQL HTTP server over disk-backed shards and coordinator journal.
pub struct ShardedSqlServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    cluster: Arc<Mutex<SqlShardCluster<OsEnv>>>,
    accept_thread: Option<JoinHandle<()>>,
    active: Arc<AtomicUsize>,
    grace: Duration,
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
        let cluster = SqlShardCluster::open_disk_dirs(shard_dirs, coordinator_dirs)
            .map_err(|e| AxionError::ServerConfig(format!("open sharded cluster: {e}")))?;
        let cluster = Arc::new(Mutex::new(cluster));
        let listener = TcpListener::bind(&config.http_addr).map_err(|e| {
            AxionError::ServerConfig(format!(
                "failed to bind sharded SQL HTTP at {}: {e}",
                config.http_addr
            ))
        })?;
        let addr = listener.local_addr().map_err(|e| AxionError::Server(e.to_string()))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| AxionError::Server(e.to_string()))?;
        let active = Arc::new(AtomicUsize::new(0));
        let state = Arc::new(HttpState {
            cluster: Arc::clone(&cluster),
            config: config.sql_http,
            active: Arc::clone(&active),
        });
        let accept_shutdown = Arc::clone(&shutdown);
        let accept_thread = thread::Builder::new()
            .name("axion-sharded-sql-http".to_string())
            .spawn(move || accept_loop(listener, state, accept_shutdown))
            .map_err(|e| AxionError::Server(e.to_string()))?;
        Ok(Self {
            addr,
            shutdown,
            cluster,
            accept_thread: Some(accept_thread),
            active,
            grace: config.shutdown_grace,
            stopped: false,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shard_count(&self) -> usize {
        self.cluster
            .lock()
            .map(|cluster| cluster.shard_count())
            .unwrap_or(0)
    }

    pub fn is_ready(&self) -> bool {
        !self.stopped && !self.shutdown.load(Ordering::SeqCst)
    }

    /// Stops accepting, drains in-flight requests up to `shutdown_grace`, and
    /// checkpoints every shard. Idempotent.
    pub fn stop(&mut self) -> Result<(), AxionError> {
        if self.stopped {
            return Ok(());
        }
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(handle) = self.accept_thread.take() {
            if handle.join().is_err() {
                return Err(AxionError::Server(
                    "sharded SQL HTTP accept thread panicked".to_string(),
                ));
            }
        }
        let deadline = Instant::now() + self.grace;
        while self.active.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        let mut cluster = self
            .cluster
            .lock()
            .map_err(|_| AxionError::Server("sharded cluster lock poisoned".to_string()))?;
        cluster
            .checkpoint()
            .map_err(|e| AxionError::Server(format!("sharded cluster checkpoint: {e}")))?;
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
            .field("ready", &self.is_ready())
            .field("active_requests", &self.active.load(Ordering::SeqCst))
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

fn handle_connection(mut stream: TcpStream, state: Arc<HttpState>) {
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

fn handle_query(stream: &mut TcpStream, state: &Arc<HttpState>, body: &[u8]) {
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
        let mut cluster = match state.cluster.lock() {
            Ok(cluster) => cluster,
            Err(_) => {
                respond_error(stream, "500 Internal Server Error", "XX000", "sharded cluster lock poisoned");
                return;
            }
        };
        match cluster.execute_sql(&request.sql) {
            Ok(results) => results,
            Err(err) => {
                let api = router_error(&err);
                drop(cluster);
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

fn handle_metadata(stream: &mut TcpStream, state: &Arc<HttpState>) {
    let (shards, version) = match state.cluster.lock() {
        Ok(cluster) => (cluster.shard_count(), cluster.routing_version()),
        Err(_) => {
            respond_error(stream, "500 Internal Server Error", "XX000", "sharded cluster lock poisoned");
            return;
        }
    };
    let config = &state.config;
    let body = format!(
        "{{\"ok\":true,\"service\":\"axion-sharded-sql-http\",\"profile\":\"cluster\",\"sharded\":true,\"shards\":{shards},\"routing_version\":{version},\"endpoints\":[\"/query\",\"/metadata\",\"/health\",\"/tables\"],\"limits\":{{\"max_request_bytes\":{},\"max_sql_bytes\":{},\"max_result_rows\":{},\"max_response_bytes\":{},\"max_statements\":{}}},\"auth_required\":{},\"read_only\":{},\"subset\":\"single-table PK INSERT/UPDATE/DELETE, broadcast CREATE/DROP TABLE, scatter SELECT with ORDER/LIMIT/OFFSET/DISTINCT and mergeable COUNT/SUM/MIN/MAX/AVG/GROUP BY; no joins/CTEs/subqueries/set ops/HAVING/params\"}}",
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

fn handle_tables(stream: &mut TcpStream, state: &Arc<HttpState>) {
    let tables = match state.cluster.lock() {
        Ok(cluster) => cluster.list_tables(),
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
    stream: &mut TcpStream,
    status: &'static str,
    sqlstate: &str,
    message: impl AsRef<str>,
) {
    respond_error_with_headers(stream, status, sqlstate, message, &[]);
}

fn respond_error_with_headers(
    stream: &mut TcpStream,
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
    stream: &mut TcpStream,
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
