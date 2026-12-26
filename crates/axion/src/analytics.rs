//! Analytics serving surface behind the optional `analytics` feature.
//!
//! This module exposes a verified bridge from the facade's row/hybrid engine to
//! the compiled columnar/Arrow crates: strictly validated read-only SQL result
//! export as deterministic rows and an Arrow IPC stream (`analytics_query`,
//! `analytics_table_batch`), plus an opt-in loopback/token-gated HTTP analytics
//! listener (`AnalyticsHttpServer`, wired into `AxionServer`/`ServeConfig`).

use axion_columnar::{ColumnBatch, TableColumnarExport};
use axion_schema::{ColumnType, QueryResult, Value};

use crate::error::AxionError;
use crate::profile::CapabilityId;
use crate::Axion;

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsQueryResult {
    pub columns: Vec<(String, ColumnType)>,
    pub rows: Vec<Vec<Value>>,
    /// Deterministic Arrow IPC stream for the result batch (std-only writer).
    pub ipc_stream: Vec<u8>,
    /// Hybrid route path when the profile includes `hybrid` and the query was eligible/routed.
    pub route_path: Option<String>,
    /// Hybrid route reason when routed.
    pub route_reason: Option<String>,
    /// Planner row-fallback reason when applicable.
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyticsTableBatch {
    pub batch: ColumnBatch,
    /// Deterministic Arrow IPC stream for the projected table batch.
    pub ipc_stream: Vec<u8>,
}

impl Axion {
    fn require_analytics_capability(&self) -> Result<(), AxionError> {
        if !self
            .profile
            .capabilities()
            .contains(CapabilityId::Analytics)
        {
            return Err(AxionError::CapabilityNotEnabled("analytics".to_string()));
        }
        Ok(())
    }

    /// Executes read-only SQL and exports the row result as a deterministic
    /// Arrow IPC stream. Mutating statements fail closed; the lexical gate
    /// accepts `SELECT`/`WITH`/`SHOW`/`EXPLAIN`-prefixed statements only.
    pub fn analytics_query(&mut self, sql: &str) -> Result<AnalyticsQueryResult, AxionError> {
        self.require_analytics_capability()?;
        validate_read_only_sql(sql)?;
        #[cfg(feature = "hybrid")]
        let mut route_path = None;
        #[cfg(not(feature = "hybrid"))]
        let route_path = None;
        #[cfg(feature = "hybrid")]
        let mut route_reason = None;
        #[cfg(not(feature = "hybrid"))]
        let route_reason = None;
        #[cfg(feature = "hybrid")]
        let mut fallback_reason = None;
        #[cfg(not(feature = "hybrid"))]
        let fallback_reason = None;
        let results: Vec<QueryResult> = {
            #[cfg(feature = "hybrid")]
            let routed = if self.profile.capabilities().contains(CapabilityId::Hybrid)
                && axion_hybrid::sql::single_select_table(sql).is_some()
            {
                let routed = self.query_routed(sql)?;
                route_path = Some(match routed.path {
                    axion_hybrid::ReadPath::Row => "row".to_string(),
                    axion_hybrid::ReadPath::Columnar => "columnar".to_string(),
                    axion_hybrid::ReadPath::Cold => "cold".to_string(),
                });
                route_reason = Some(route_reason_name(routed.reason).to_string());
                fallback_reason = routed.fallback_reason;
                Some(vec![QueryResult::Rows {
                    columns: routed.columns,
                    rows: routed.rows,
                    plan: axion_schema::ScanPlan::FullTableScan,
                }])
            } else {
                None
            };
            #[cfg(not(feature = "hybrid"))]
            let routed: Option<Vec<QueryResult>> = None;
            match routed {
                Some(results) => results,
                None => self.execute_sql(sql)?,
            }
        };
        let mut columns = Vec::new();
        let mut rows = Vec::new();
        for result in results {
            if let QueryResult::Rows {
                columns: c,
                rows: r,
                ..
            } = result
            {
                columns = c;
                rows = r;
            }
        }
        if columns.is_empty() {
            return Err(AxionError::Analytics(
                "analytics_query did not produce a row set".to_string(),
            ));
        }
        let ipc_stream = axion_arrow::rows_to_ipc_stream(&columns, &rows)?;
        Ok(AnalyticsQueryResult {
            columns,
            rows,
            ipc_stream,
            route_path,
            route_reason,
            fallback_reason,
        })
    }

    /// Exports an authority `TableEngine` table (optionally projected) as Parquet bytes
    /// through the analytics serving surface (requires Cargo feature `analytics-parquet`).
    #[cfg(feature = "analytics-parquet")]
    pub fn analytics_table_parquet(
        &mut self,
        table: &str,
        projection: Option<&[String]>,
    ) -> Result<Vec<u8>, AxionError> {
        self.require_analytics_capability()?;
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        let projected_refs: Option<Vec<&str>> =
            projection.map(|cols| cols.iter().map(String::as_str).collect());
        let bytes = match engine {
            crate::Engine::Disk(e) => axion_arrow::export_table_engine_parquet(
                e,
                table,
                projected_refs.as_deref(),
                &axion_arrow::ParquetExportOptions::default(),
            ),
            crate::Engine::Memory(e) => axion_arrow::export_table_engine_parquet(
                e,
                table,
                projected_refs.as_deref(),
                &axion_arrow::ParquetExportOptions::default(),
            ),
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridDisk(e) => axion_arrow::export_table_engine_parquet(
                e.engine(),
                table,
                projected_refs.as_deref(),
                &axion_arrow::ParquetExportOptions::default(),
            ),
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridMemory(e) => axion_arrow::export_table_engine_parquet(
                e.engine(),
                table,
                projected_refs.as_deref(),
                &axion_arrow::ParquetExportOptions::default(),
            ),
        }
        .map_err(|e| AxionError::Analytics(format!("parquet export failed: {e}")))?;
        Ok(bytes)
    }

    /// Exports the current rows of `table` (optionally projected by column
    /// name) through the columnar batch bridge, plus its deterministic Arrow
    /// IPC stream.
    pub fn analytics_table_batch(
        &mut self,
        table: &str,
        projection: Option<&[String]>,
    ) -> Result<AnalyticsTableBatch, AxionError> {
        self.require_analytics_capability()?;
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        let projected_refs: Option<Vec<&str>> =
            projection.map(|cols| cols.iter().map(String::as_str).collect());
        let batch = match engine {
            crate::Engine::Disk(e) => e.export_table_batch(table, projected_refs.as_deref())?,
            crate::Engine::Memory(e) => e.export_table_batch(table, projected_refs.as_deref())?,
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridDisk(e) => {
                e.engine().export_table_batch(table, projected_refs.as_deref())?
            }
            #[cfg(feature = "hybrid")]
            crate::Engine::HybridMemory(e) => {
                e.engine().export_table_batch(table, projected_refs.as_deref())?
            }
        };
        let ipc_stream = axion_arrow::rows_to_ipc_stream(&batch.schema, &batch_rows(&batch))?;
        Ok(AnalyticsTableBatch { batch, ipc_stream })
    }
}

#[cfg(feature = "hybrid")]
fn route_reason_name(reason: axion_hybrid::RouteReason) -> &'static str {
    use axion_hybrid::RouteReason as R;
    match reason {
        R::ProjectionFresh => "projection_fresh",
        R::ForcedRow => "forced_row",
        R::ForcedColumnar => "forced_columnar",
        R::ProjectionStale => "projection_stale",
        R::ProjectionMissing => "projection_missing",
        R::ProjectionCorrupt => "projection_corrupt",
        R::TransactionActive => "transaction_active",
        R::SqlIneligible => "sql_ineligible",
        R::RowFilters => "row_filters",
        R::ColdFresh => "cold_fresh",
        R::ColumnarHistory => "columnar_history",
        R::ColumnarHistoryMissing => "columnar_history_missing",
        R::ColdHistory => "cold_history",
        R::ColdHistoryMissing => "cold_history_missing",
        R::ColdCorrupt => "cold_corrupt",
    }
}

fn batch_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    (0..batch.num_rows)
        .map(|row| {
            batch
                .columns
                .iter()
                .map(|col| col.get_value(row))
                .collect::<Vec<_>>()
        })
        .collect()
}


/// Strict read-only SQL gate for analytics serving. Tokenizes comments/strings
/// safely, accepts exactly one `SELECT`/`WITH`/`SHOW`/`EXPLAIN` statement, and
/// rejects mutating/transaction/DDL keywords anywhere outside strings,
/// quoted identifiers, and comments (including CTE-smuggled writes).
pub fn validate_read_only_sql(sql: &str) -> Result<(), AxionError> {
    let tokens = scan_sql_tokens(sql).map_err(AxionError::Analytics)?;
    let mut words: Vec<String> = Vec::new();
    let mut saw_semicolon = false;
    for token in tokens {
        match token {
            SqlToken::Semi => {
                if saw_semicolon {
                    return Err(AxionError::Analytics(
                        "analytics SQL accepts exactly one statement".to_string(),
                    ));
                }
                saw_semicolon = true;
            }
            SqlToken::Word(word) => {
                if saw_semicolon {
                    return Err(AxionError::Analytics(
                        "analytics SQL accepts exactly one statement".to_string(),
                    ));
                }
                words.push(word);
            }
        }
    }
    let Some(first) = words.first() else {
        return Err(AxionError::Analytics(
            "analytics SQL must be a non-empty read-only statement".to_string(),
        ));
    };
    if !matches!(first.as_str(), "select" | "with" | "show" | "explain") {
        return Err(AxionError::Analytics(
            "analytics_query only accepts read-only SELECT/WITH/SHOW/EXPLAIN statements"
                .to_string(),
        ));
    }
    const FORBIDDEN: &[&str] = &[
        "insert", "update", "delete", "merge", "create", "drop", "alter", "truncate",
        "replace", "upsert", "call", "do", "copy", "grant", "revoke", "attach", "detach",
        "pragma", "vacuum", "analyze", "reindex", "comment", "lock", "unlock", "set",
        "reset", "begin", "commit", "rollback", "savepoint", "release", "start",
        "exec", "execute", "prepare", "deallocate", "load", "import", "export", "into",
        "returning", "outfile", "dumpfile", "checkpoint",
    ];
    for word in &words {
        if FORBIDDEN.contains(&word.as_str()) {
            return Err(AxionError::Analytics(format!(
                "analytics serving is read-only: statement contains forbidden keyword '{word}'"
            )));
        }
    }
    if first == "with" && !words.iter().any(|word| word == "select") {
        return Err(AxionError::Analytics(
            "analytics WITH statements must end in a read-only SELECT".to_string(),
        ));
    }
    Ok(())
}

enum SqlToken {
    Word(String),
    Semi,
}

fn scan_sql_tokens(sql: &str) -> Result<Vec<SqlToken>, String> {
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
                return Err("unterminated block comment in analytics SQL".to_string());
            }
            continue;
        }
        if b == b'\'' || b == b'"' {
            let quote = b;
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(if quote == b'\'' {
                    "unterminated string literal in analytics SQL".to_string()
                } else {
                    "unterminated quoted identifier in analytics SQL".to_string()
                });
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_lowercase()));
            continue;
        }
        if b == b';' {
            tokens.push(SqlToken::Semi);
        }
        i += 1;
    }
    Ok(tokens)
}

/// Optional shared-router hook used by the analytics HTTP listener for hybrid
/// warm/cold execution while the shared engine mutex is held.
pub trait AnalyticsSqlRouter<E: axion_hal::Environment>: Send + Sync {
    fn route_sql(
        &self,
        engine: &mut axion_schema::TableEngine<E>,
        sql: &str,
    ) -> Result<Option<Vec<axion_schema::QueryResult>>, axion_schema::SchemaError>;

    /// Last hybrid route path/reason summary for response diagnostics.
    fn last_route(&self) -> Option<String> {
        None
    }
}

#[cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]
pub use http_server::{load_tls_config, AnalyticsHttpConfig, AnalyticsHttpServer};

#[cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]
mod http_server {
    use std::collections::BTreeMap;
    use std::io::{self, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use rustls::{ServerConfig, ServerConnection, StreamOwned};

    use axion_hal::Environment;
    use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};

    use super::{validate_read_only_sql, AnalyticsSqlRouter};

    /// Limits/auth configuration for the opt-in analytics HTTP listener.
    #[derive(Clone)]
    pub struct AnalyticsHttpConfig {
        pub auth_token: Option<String>,
        pub max_request_bytes: usize,
        pub max_sql_bytes: usize,
        pub max_result_rows: usize,
        pub max_response_bytes: usize,
        /// How long server shutdown waits for active connection handlers to finish.
        pub drain_timeout: Duration,
        /// Optional rustls server configuration; when set the listener is TLS-only.
        pub tls: Option<Arc<ServerConfig>>,
    }

    impl PartialEq for AnalyticsHttpConfig {
        fn eq(&self, other: &Self) -> bool {
            self.auth_token == other.auth_token
                && self.max_request_bytes == other.max_request_bytes
                && self.max_sql_bytes == other.max_sql_bytes
                && self.max_result_rows == other.max_result_rows
                && self.max_response_bytes == other.max_response_bytes
                && self.drain_timeout == other.drain_timeout
                && self.tls.is_some() == other.tls.is_some()
        }
    }

    impl Eq for AnalyticsHttpConfig {}

    impl Default for AnalyticsHttpConfig {
        fn default() -> Self {
            Self {
                auth_token: None,
                max_request_bytes: 1024 * 1024,
                max_sql_bytes: 64 * 1024,
                max_result_rows: 1000,
                max_response_bytes: 1024 * 1024,
                drain_timeout: Duration::from_secs(5),
                tls: None,
            }
        }
    }

    impl std::fmt::Debug for AnalyticsHttpConfig {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("AnalyticsHttpConfig")
                .field("auth_token", &self.auth_token.as_ref().map(|_| "<redacted>"))
                .field("max_request_bytes", &self.max_request_bytes)
                .field("max_sql_bytes", &self.max_sql_bytes)
                .field("max_result_rows", &self.max_result_rows)
                .field("max_response_bytes", &self.max_response_bytes)
                .field("drain_timeout", &self.drain_timeout)
                .field("tls_configured", &self.tls.is_some())
                .finish()
        }
    }

    impl AnalyticsHttpConfig {
        /// Enables TLS from a prebuilt rustls server configuration in place.
        pub fn set_tls_config(&mut self, tls: Arc<ServerConfig>) {
            self.tls = Some(tls);
        }

        /// Enables TLS from a prebuilt rustls server configuration.
        pub fn with_tls_config(mut self, tls: Arc<ServerConfig>) -> Self {
            self.tls = Some(tls);
            self
        }

        /// True when accepted connections are wrapped with TLS.
        pub fn tls_enabled(&self) -> bool {
            self.tls.is_some()
        }
    }

    /// Loads a PEM certificate chain and key into a rustls server configuration.
    #[allow(deprecated)]
    pub fn load_tls_config(cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Arc<ServerConfig>> {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};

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
            .map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidData, format!("invalid key PEM: {e}"))
            })?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "no private key found in PEM")
            })?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        Ok(Arc::new(config))
    }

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
            self.active
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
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

    enum StreamInner {
        Plain(TcpStream),
        Tls(StreamOwned<ServerConnection, TcpStream>),
    }

    impl Drop for StreamInner {
        fn drop(&mut self) {
            if let StreamInner::Tls(stream) = self {
                stream.conn.send_close_notify();
                let _ = stream.flush();
                let _ = stream.sock.shutdown(std::net::Shutdown::Write);
            }
        }
    }

    /// Cloneable analytics connection stream supporting plain TCP and rustls TLS.
    struct HttpStream(Arc<Mutex<StreamInner>>);

    impl HttpStream {
        fn plain(stream: TcpStream) -> Self {
            Self(Arc::new(Mutex::new(StreamInner::Plain(stream))))
        }

        fn tls(stream: StreamOwned<ServerConnection, TcpStream>) -> Self {
            Self(Arc::new(Mutex::new(StreamInner::Tls(stream))))
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, StreamInner> {
            self.0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
        }

        fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
            match &*self.lock() {
                StreamInner::Plain(stream) => stream.set_read_timeout(timeout),
                StreamInner::Tls(stream) => stream.sock.set_read_timeout(timeout),
            }
        }

        fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
            match &*self.lock() {
                StreamInner::Plain(stream) => stream.set_write_timeout(timeout),
                StreamInner::Tls(stream) => stream.sock.set_write_timeout(timeout),
            }
        }
    }

    impl Read for HttpStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match &mut *self.lock() {
                StreamInner::Plain(stream) => stream.read(buf),
                StreamInner::Tls(stream) => stream.read(buf),
            }
        }
    }

    impl Write for HttpStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match &mut *self.lock() {
                StreamInner::Plain(stream) => stream.write(buf),
                StreamInner::Tls(stream) => stream.write(buf),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match &mut *self.lock() {
                StreamInner::Plain(stream) => stream.flush(),
                StreamInner::Tls(stream) => stream.flush(),
            }
        }
    }

    fn wrap_connection(stream: TcpStream, config: &AnalyticsHttpConfig) -> io::Result<HttpStream> {
        if let Some(tls) = &config.tls {
            let conn = ServerConnection::new(Arc::clone(tls))
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            return Ok(HttpStream::tls(StreamOwned::new(conn, stream)));
        }
        Ok(HttpStream::plain(stream))
    }

    struct ServerState<E: Environment> {
        engine: Arc<Mutex<TableEngine<E>>>,
        router: Option<Arc<dyn AnalyticsSqlRouter<E>>>,
        config: AnalyticsHttpConfig,
    }

    /// Opt-in read-only analytics HTTP listener (`POST /query` JSON and
    /// `POST /query-arrow` / `POST /adbc` Arrow IPC). If the profile also
    /// includes `hybrid`, eligible SELECTs route through the shared
    /// `HybridTable` warm/cold paths under the same engine mutex.
    pub struct AnalyticsHttpServer {
        addr: SocketAddr,
        stop: Arc<AtomicBool>,
        accept_thread: Option<thread::JoinHandle<()>>,
        tracker: Arc<ConnectionTracker>,
        drain_timeout: Duration,
    }

    impl AnalyticsHttpServer {
        pub fn bind_shared_with_shutdown<E: Environment + Send + 'static>(
            addr: &str,
            engine: Arc<Mutex<TableEngine<E>>>,
            router: Option<Arc<dyn AnalyticsSqlRouter<E>>>,
            config: AnalyticsHttpConfig,
            shutdown: Arc<AtomicBool>,
        ) -> io::Result<Self>
        where
            E::File: Send,
        {
            let listener = TcpListener::bind(addr)?;
            let local_addr = listener.local_addr()?;
            listener.set_nonblocking(true)?;
            let drain_timeout = config.drain_timeout;
            let state = Arc::new(ServerState {
                engine,
                router,
                config,
            });
            let stop = Arc::new(AtomicBool::new(false));
            let thread_stop = Arc::clone(&stop);
            let tracker = ConnectionTracker::new();
            let loop_tracker = Arc::clone(&tracker);
            let accept_thread = thread::Builder::new()
                .name("axion-analytics-http".to_string())
                .spawn(move || {
                    accept_loop(listener, state, thread_stop, shutdown, loop_tracker)
                })?;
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

        pub fn shutdown(&self) {
            self.stop.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        }
    }

    impl Drop for AnalyticsHttpServer {
        fn drop(&mut self) {
            self.shutdown();
            if let Some(handle) = self.accept_thread.take() {
                let _ = handle.join();
            }
            let _ = self.tracker.wait_idle(self.drain_timeout);
        }
    }

    fn accept_loop<E: Environment + Send + 'static>(
        listener: TcpListener,
        state: Arc<ServerState<E>>,
        stop: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
        tracker: Arc<ConnectionTracker>,
    ) where
        E::File: Send,
    {
        while !stop.load(Ordering::SeqCst) && !shutdown.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _)) => {
                    if stop.load(Ordering::SeqCst) || shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    let state = Arc::clone(&state);
                    let guard = tracker.enter();
                    let stream = match wrap_connection(stream, &state.config) {
                        Ok(stream) => stream,
                        Err(_) => continue,
                    };
                    let _ = thread::Builder::new()
                        .name("axion-analytics-conn".to_string())
                        .spawn(move || {
                            let _guard = guard;
                            handle_connection(stream, state);
                        });
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => {
                    if stop.load(Ordering::SeqCst) || shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                }
            }
        }
    }

    #[derive(Default)]
    struct Request {
        method: String,
        path: String,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    }

    fn read_request(stream: &mut HttpStream, config: &AnalyticsHttpConfig) -> Result<Request, ApiError> {
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let header_limit = config.max_request_bytes.min(64 * 1024).max(8192);
        loop {
            let n = stream
                .read(&mut buf)
                .map_err(|_| ApiError::new("400 Bad Request", "08P01", "failed to read request"))?;
            if n == 0 {
                return Err(ApiError::new("400 Bad Request", "08P01", "incomplete HTTP request"));
            }
            raw.extend_from_slice(&buf[..n]);
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
            if raw.len() > header_limit {
                return Err(ApiError::new(
                    "431 Request Header Fields Too Large",
                    "54000",
                    "request headers exceed maximum size",
                ));
            }
        }
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| ApiError::new("400 Bad Request", "08P01", "malformed HTTP request"))?
            + 4;
        let head = std::str::from_utf8(&raw[..split])
            .map_err(|_| ApiError::new("400 Bad Request", "08P01", "invalid UTF-8 request head"))?;
        let mut lines = head.split("\r\n");
        let request_line = lines
            .next()
            .ok_or_else(|| ApiError::new("400 Bad Request", "08P01", "missing request line"))?;
        let mut parts = request_line.split_whitespace();
        let (Some(method), Some(target), Some(version)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(ApiError::new("400 Bad Request", "08P01", "malformed request line"));
        };
        if !version.starts_with("HTTP/1.") || parts.next().is_some() {
            return Err(ApiError::new("400 Bad Request", "08P01", "unsupported HTTP request"));
        }
        let path = target.split('?').next().unwrap_or(target).to_string();
        let mut headers = BTreeMap::new();
        for line in lines {
            if line.is_empty() {
                break;
            }
            let Some((name, value)) = line.split_once(':') else {
                return Err(ApiError::new("400 Bad Request", "08P01", "malformed HTTP header"));
            };
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if name.is_empty() || headers.contains_key(&name) {
                return Err(ApiError::new("400 Bad Request", "08P01", "invalid HTTP header"));
            }
            headers.insert(name, value);
        }
        let request_forbid = |msg: &str| ApiError::new("400 Bad Request", "08P01", msg);
        if let Some(enc) = headers.get("transfer-encoding") {
            if !enc.eq_ignore_ascii_case("identity") {
                return Err(request_forbid(
                    "Transfer-Encoding is not supported; send Content-Length",
                ));
            }
        }
        let content_length = match headers.get("content-length") {
            Some(raw) => raw
                .parse::<usize>()
                .map_err(|_| request_forbid("invalid Content-Length header"))?,
            None => 0,
        };
        if content_length > config.max_request_bytes {
            return Err(ApiError::new(
                "413 Payload Too Large",
                "54000",
                format!(
                    "request body exceeds maximum of {} bytes",
                    config.max_request_bytes
                ),
            ));
        }
        let mut body = Vec::with_capacity(content_length);
        body.extend_from_slice(&raw[split..]);
        if body.len() > content_length {
            body.truncate(content_length);
        }
        while body.len() < content_length {
            let need = content_length - body.len();
            let take = need.min(buf.len());
            let n = stream
                .read(&mut buf[..take])
                .map_err(|_| ApiError::new("400 Bad Request", "08P01", "incomplete HTTP body"))?;
            if n == 0 {
                return Err(ApiError::new("400 Bad Request", "08P01", "incomplete HTTP body"));
            }
            body.extend_from_slice(&buf[..n]);
        }
        Ok(Request {
            method: method.to_string(),
            path,
            headers,
            body,
        })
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

    fn token_matches(expected: &str, provided: &str) -> bool {
        let a = expected.as_bytes();
        let b = provided.as_bytes();
        let max = a.len().max(b.len());
        let mut diff = (a.len() ^ b.len()) as u8;
        for idx in 0..max {
            let x = a.get(idx).copied().unwrap_or(0);
            let y = b.get(idx).copied().unwrap_or(0);
            diff |= x ^ y;
        }
        diff == 0
    }

    fn authorized(headers: &BTreeMap<String, String>, expected: &str) -> bool {
        if let Some(api_key) = headers.get("x-api-key") {
            if token_matches(expected, api_key.trim()) {
                return true;
            }
        }
        if let Some(auth) = headers.get("authorization") {
            if let Some((scheme, token)) = auth.trim().split_once(' ') {
                if scheme.eq_ignore_ascii_case("bearer")
                    && token_matches(expected, token.trim())
                {
                    return true;
                }
            }
        }
        false
    }

    fn json_escape_into(out: &mut String, text: &str) {
        out.push('"');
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
        out.push('"');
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
                    if !rendered.contains('.')
                        && !rendered.contains('e')
                        && !rendered.contains('E')
                    {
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
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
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
                json_escape_into(out, &value.format_pg_text().unwrap_or_default())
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

    fn parse_json_request(body: &[u8]) -> Result<(String, Option<usize>), ApiError> {
        let text = std::str::from_utf8(body)
            .map_err(|_| ApiError::new("400 Bad Request", "22P02", "request body is not valid UTF-8"))?;
        let mut parser = JsonParser {
            bytes: text.as_bytes(),
            pos: 0,
        };
        parser.skip_ws();
        parser.expect(b'{')?;
        let mut sql: Option<String> = None;
        let mut max_rows: Option<usize> = None;
        parser.skip_ws();
        if parser.peek() == Some(b'}') {
            parser.pos += 1;
        } else {
            loop {
                parser.skip_ws();
                let key = parser.parse_string()?;
                parser.skip_ws();
                parser.expect(b':')?;
                parser.skip_ws();
                match key.as_str() {
                    "sql" => {
                        if sql.is_some() {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "duplicate 'sql' field",
                            ));
                        }
                        sql = Some(parser.parse_string()?);
                    }
                    "max_rows" => {
                        if max_rows.is_some() {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "duplicate 'max_rows' field",
                            ));
                        }
                        let n = parser.parse_number()?;
                        if n < 0 {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "'max_rows' must be non-negative",
                            ));
                        }
                        max_rows = Some(n as usize);
                    }
                    other => {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            format!("unknown request field '{other}'"),
                        ));
                    }
                }
                parser.skip_ws();
                match parser.peek() {
                    Some(b',') => parser.pos += 1,
                    Some(b'}') => {
                        parser.pos += 1;
                        break;
                    }
                    _ => {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            "malformed JSON object",
                        ));
                    }
                }
            }
        }
        parser.skip_ws();
        if parser.pos != parser.bytes.len() {
            return Err(ApiError::new(
                "400 Bad Request",
                "22P02",
                "trailing data after JSON request body",
            ));
        }
        let sql = sql.ok_or_else(|| {
            ApiError::new("400 Bad Request", "22P02", "missing required 'sql' field")
        })?;
        Ok((sql, max_rows))
    }

    #[cfg(feature = "analytics-parquet")]
    struct ExportRequest {
        table: String,
        projection: Option<Vec<String>>,
    }

    #[cfg(feature = "analytics-parquet")]
    fn parse_export_request(body: &[u8]) -> Result<ExportRequest, ApiError> {
        let text = std::str::from_utf8(body).map_err(|_| {
            ApiError::new("400 Bad Request", "22P02", "request body is not valid UTF-8")
        })?;
        let mut parser = JsonParser {
            bytes: text.as_bytes(),
            pos: 0,
        };
        parser.skip_ws();
        parser.expect(b'{')?;
        let mut table: Option<String> = None;
        let mut projection: Option<Vec<String>> = None;
        parser.skip_ws();
        if parser.peek() == Some(b'}') {
            parser.pos += 1;
        } else {
            loop {
                parser.skip_ws();
                let key = parser.parse_string()?;
                parser.skip_ws();
                parser.expect(b':')?;
                parser.skip_ws();
                match key.as_str() {
                    "table" => {
                        if table.is_some() {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "duplicate 'table' field",
                            ));
                        }
                        table = Some(parser.parse_string()?);
                    }
                    "projection" => {
                        if projection.is_some() {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "duplicate 'projection' field",
                            ));
                        }
                        parser.expect(b'[')?;
                        let mut cols = Vec::new();
                        parser.skip_ws();
                        if parser.peek() != Some(b']') {
                            loop {
                                parser.skip_ws();
                                cols.push(parser.parse_string()?);
                                parser.skip_ws();
                                match parser.peek() {
                                    Some(b',') => parser.pos += 1,
                                    Some(b']') => break,
                                    _ => {
                                        return Err(ApiError::new(
                                            "400 Bad Request",
                                            "22P02",
                                            "malformed projection array",
                                        ))
                                    }
                                }
                            }
                        }
                        parser.expect(b']')?;
                        projection = Some(cols);
                    }
                    other => {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            format!("unknown request field '{other}'"),
                        ))
                    }
                }
                parser.skip_ws();
                match parser.peek() {
                    Some(b',') => parser.pos += 1,
                    Some(b'}') => {
                        parser.pos += 1;
                        break;
                    }
                    _ => {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            "malformed JSON object",
                        ))
                    }
                }
            }
        }
        parser.skip_ws();
        if parser.pos != parser.bytes.len() {
            return Err(ApiError::new(
                "400 Bad Request",
                "22P02",
                "trailing data after JSON request body",
            ));
        }
        let table = table.ok_or_else(|| {
            ApiError::new("400 Bad Request", "22P02", "missing required 'table' field")
        })?;
        if table.is_empty() {
            return Err(ApiError::new(
                "400 Bad Request",
                "22P02",
                "'table' must not be empty",
            ));
        }
        Ok(ExportRequest { table, projection })
    }

    struct JsonParser<'a> {
        bytes: &'a [u8],
        pos: usize,
    }

    impl<'a> JsonParser<'a> {
        fn peek(&self) -> Option<u8> {
            self.bytes.get(self.pos).copied()
        }

        fn skip_ws(&mut self) {
            while matches!(self.peek(), Some(b' ' | b'\n' | b'\r' | b'\t')) {
                self.pos += 1;
            }
        }

        fn expect(&mut self, byte: u8) -> Result<(), ApiError> {
            if self.peek() == Some(byte) {
                self.pos += 1;
                Ok(())
            } else {
                Err(ApiError::new(
                    "400 Bad Request",
                    "22P02",
                    "malformed JSON request body",
                ))
            }
        }

        fn parse_string(&mut self) -> Result<String, ApiError> {
            self.expect(b'"')?;
            let mut out = String::new();
            while let Some(b) = self.peek() {
                self.pos += 1;
                match b {
                    b'"' => return Ok(out),
                    b'\\' => {
                        let esc = self.peek().ok_or_else(|| {
                            ApiError::new("400 Bad Request", "22P02", "truncated JSON escape")
                        })?;
                        self.pos += 1;
                        match esc {
                            b'"' => out.push('"'),
                            b'\\' => out.push('\\'),
                            b'/' => out.push('/'),
                            b'b' => out.push('\u{0008}'),
                            b'f' => out.push('\u{000c}'),
                            b'n' => out.push('\n'),
                            b'r' => out.push('\r'),
                            b't' => out.push('\t'),
                            b'u' => {
                                if self.pos + 4 > self.bytes.len() {
                                    return Err(ApiError::new(
                                        "400 Bad Request",
                                        "22P02",
                                        "truncated unicode escape",
                                    ));
                                }
                                let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
                                    .map_err(|_| {
                                        ApiError::new("400 Bad Request", "22P02", "bad unicode escape")
                                    })?;
                                let code = u32::from_str_radix(hex, 16).map_err(|_| {
                                    ApiError::new("400 Bad Request", "22P02", "bad unicode escape")
                                })?;
                                let ch = char::from_u32(code).ok_or_else(|| {
                                    ApiError::new("400 Bad Request", "22P02", "bad unicode code point")
                                })?;
                                out.push(ch);
                                self.pos += 4;
                            }
                            _ => {
                                return Err(ApiError::new(
                                    "400 Bad Request",
                                    "22P02",
                                    "invalid JSON escape",
                                ));
                            }
                        }
                    }
                    b if b < 0x20 => {
                        return Err(ApiError::new(
                            "400 Bad Request",
                            "22P02",
                            "control character in JSON string",
                        ));
                    }
                    _ => {
                        let start = self.pos - 1;
                        let width = utf8_width(b);
                        if width == 0 || start + width > self.bytes.len() {
                            return Err(ApiError::new(
                                "400 Bad Request",
                                "22P02",
                                "invalid UTF-8 in JSON string",
                            ));
                        }
                        let text = std::str::from_utf8(&self.bytes[start..start + width])
                            .map_err(|_| {
                                ApiError::new("400 Bad Request", "22P02", "invalid UTF-8 in JSON")
                            })?;
                        out.push_str(text);
                        self.pos = start + width;
                    }
                }
            }
            Err(ApiError::new(
                "400 Bad Request",
                "22P02",
                "unterminated JSON string",
            ))
        }

        fn parse_number(&mut self) -> Result<i64, ApiError> {
            let start = self.pos;
            if self.peek() == Some(b'-') {
                self.pos += 1;
            }
            let digits = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == digits {
                return Err(ApiError::new(
                    "400 Bad Request",
                    "22P02",
                    "expected integer JSON number",
                ));
            }
            let text = std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| {
                ApiError::new("400 Bad Request", "22P02", "invalid number")
            })?;
            text.parse::<i64>()
                .map_err(|_| ApiError::new("400 Bad Request", "22P02", "invalid integer number"))
        }
    }

    fn utf8_width(first: u8) -> usize {
        if first < 0x80 {
            1
        } else if first >> 5 == 0b110 {
            2
        } else if first >> 4 == 0b1110 {
            3
        } else if first >> 3 == 0b11110 {
            4
        } else {
            0
        }
    }

    fn respond(
        stream: &mut HttpStream,
        status: &str,
        content_type: &str,
        body: &[u8],
        extra: &[(&str, &str)],
    ) {
        let mut head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\n",
            body.len()
        );
        for (name, value) in extra {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        let _ = stream.write_all(head.as_bytes());
        if !body.is_empty() {
            let _ = stream.write_all(body);
        }
        let _ = stream.flush();
    }

    fn respond_error(stream: &mut HttpStream, status: &'static str, sqlstate: &str, msg: &str) {
        let mut body = String::from("{\"ok\":false,\"error\":");
        json_escape_into(&mut body, msg);
        body.push_str(",\"sqlstate\":");
        json_escape_into(&mut body, sqlstate);
        body.push('}');
        respond(
            stream,
            status,
            "application/json; charset=utf-8",
            body.as_bytes(),
            &[],
        );
    }

    fn execute_analytics<E: Environment>(
        state: &ServerState<E>,
        sql: &str,
    ) -> Result<(Vec<(String, ColumnType)>, Vec<Vec<Value>>, Option<String>), ApiError> {
        validate_read_only_sql(sql).map_err(|err| {
            ApiError::new("403 Forbidden", "42501", err.to_string())
        })?;
        let mut engine = state.engine.lock().map_err(|_| {
            ApiError::new("500 Internal Server Error", "XX000", "engine lock poisoned")
        })?;
        let results = if let Some(router) = &state.router {
            match router.route_sql(&mut engine, sql) {
                Ok(Some(results)) => results,
                Ok(None) => engine.execute_sql(sql).map_err(map_schema_error)?,
                Err(err) => return Err(map_schema_error(err)),
            }
        } else {
            engine.execute_sql(sql).map_err(map_schema_error)?
        };
        let route = state.router.as_ref().and_then(|r| r.last_route());
        drop(engine);
        let mut found_rows = None;
        for result in results {
            if let QueryResult::Rows {
                columns, rows, ..
            } = result
            {
                found_rows = Some((columns, rows));
            }
        }
        found_rows
            .map(|(columns, rows)| (columns, rows, route))
            .ok_or_else(|| {
                ApiError::new(
                    "400 Bad Request",
                    "0A000",
                    "analytics query did not produce a row set",
                )
            })
    }

    fn map_schema_error(err: SchemaError) -> ApiError {
        let status = match err {
            SchemaError::PermissionDenied(_) => "403 Forbidden",
            _ => "400 Bad Request",
        };
        ApiError::new(status, err.sqlstate(), err.to_string())
    }

    fn handle_connection<E: Environment>(mut stream: HttpStream, state: Arc<ServerState<E>>) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let request = match read_request(&mut stream, &state.config) {
            Ok(request) => request,
            Err(err) => {
                respond_error(&mut stream, err.status, err.sqlstate, &err.message);
                return;
            }
        };
        if request.method == "OPTIONS" {
            respond(&mut stream, "204 No Content", "text/plain", b"", &[]);
            return;
        }
        let known = matches!(
            request.path.as_str(),
            "/query" | "/query-arrow" | "/adbc" | "/health" | "/metadata"
        ) || (cfg!(feature = "analytics-parquet") && request.path == "/export-parquet");
        if !known {
            respond_error(
                &mut stream,
                "404 Not Found",
                "0A000",
                &format!("unknown endpoint '{}'", request.path),
            );
            return;
        }
        if request.path != "/health" {
            if let Some(expected) = &state.config.auth_token {
                if !authorized(&request.headers, expected) {
                    respond(&mut stream, "401 Unauthorized", "application/json; charset=utf-8", b"{\"ok\":false,\"error\":\"missing or invalid authentication token\",\"sqlstate\":\"28000\"}", &[("WWW-Authenticate", "Bearer")]);
                    return;
                }
            }
        }
        match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/health") => {
                respond(
                    &mut stream,
                    "200 OK",
                    "application/json; charset=utf-8",
                    b"{\"ok\":true,\"service\":\"axion-analytics\"}",
                    &[],
                );
            }
            ("GET", "/metadata") => {
                let cfg = &state.config;
                let extra_endpoint = if cfg!(feature = "analytics-parquet") {
                    ",\"/export-parquet\""
                } else {
                    ""
                };
                let extra_mode = if cfg!(feature = "analytics-parquet") {
                    ",\"parquet-export\""
                } else {
                    ""
                };
                let body = format!(
                    "{{\"ok\":true,\"service\":\"axion-analytics\",\"endpoints\":[\"/query\",\"/query-arrow\",\"/adbc\",\"/health\",\"/metadata\"{}],\"modes\":[\"http-json\",\"arrow-ipc-stream\"{}],\"limits\":{{\"max_request_bytes\":{},\"max_sql_bytes\":{},\"max_result_rows\":{},\"max_response_bytes\":{}}},\"auth_required\":{},\"read_only\":true}}",
                    extra_endpoint,
                    extra_mode,
                    cfg.max_request_bytes,
                    cfg.max_sql_bytes,
                    cfg.max_result_rows,
                    cfg.max_response_bytes,
                    cfg.auth_token.is_some()
                );
                respond(
                    &mut stream,
                    "200 OK",
                    "application/json; charset=utf-8",
                    body.as_bytes(),
                    &[],
                );
            }
            ("POST", "/query") | ("POST", "/query-arrow") | ("POST", "/adbc") => {
                let (sql, max_rows) = match parse_json_request(&request.body) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        respond_error(&mut stream, err.status, err.sqlstate, &err.message);
                        return;
                    }
                };
                if sql.len() > state.config.max_sql_bytes {
                    respond_error(
                        &mut stream,
                        "413 Payload Too Large",
                        "54000",
                        &format!(
                            "SQL text exceeds maximum of {} bytes",
                            state.config.max_sql_bytes
                        ),
                    );
                    return;
                }
                let (columns, rows, route) = match execute_analytics(&state, &sql) {
                    Ok(result) => result,
                    Err(err) => {
                        respond_error(&mut stream, err.status, err.sqlstate, &err.message);
                        return;
                    }
                };
                let limit = max_rows
                    .unwrap_or(state.config.max_result_rows)
                    .min(state.config.max_result_rows);
                let returned = rows.len().min(limit);
                let truncated = rows.len() > returned;
                if request.path == "/query" {
                    let mut body = String::from("{\"ok\":true,\"columns\":[");
                    for (idx, (name, ty)) in columns.iter().enumerate() {
                        if idx > 0 {
                            body.push(',');
                        }
                        body.push_str("{\"name\":");
                        json_escape_into(&mut body, name);
                        body.push_str(",\"type\":");
                        json_escape_into(&mut body, column_type_name(*ty));
                        body.push('}');
                    }
                    body.push_str("],\"rows\":[");
                    for (r_idx, row) in rows[..returned].iter().enumerate() {
                        if r_idx > 0 {
                            body.push(',');
                        }
                        body.push('[');
                        for (v_idx, value) in row.iter().enumerate() {
                            if v_idx > 0 {
                                body.push(',');
                            }
                            json_value_into(&mut body, value);
                        }
                        body.push(']');
                    }
                    body.push_str("],\"row_count\":");
                    body.push_str(&returned.to_string());
                    body.push_str(",\"truncated\":");
                    body.push_str(if truncated { "true" } else { "false" });
                    if let Some(route) = &route {
                        body.push_str(",\"route\":");
                        json_escape_into(&mut body, route);
                    }
                    body.push('}');
                    if body.len() > state.config.max_response_bytes {
                        respond_error(
                            &mut stream,
                            "413 Payload Too Large",
                            "54000",
                            "response exceeds maximum size",
                        );
                        return;
                    }
                    respond(
                        &mut stream,
                        "200 OK",
                        "application/json; charset=utf-8",
                        body.as_bytes(),
                        &[],
                    );
                } else {
                    let payload = match axion_arrow::rows_to_ipc_stream(
                        &columns,
                        &rows[..returned],
                    ) {
                        Ok(payload) => payload,
                        Err(err) => {
                            respond_error(
                                &mut stream,
                                "500 Internal Server Error",
                                "XX000",
                                &format!("failed to encode Arrow IPC stream: {err}"),
                            );
                            return;
                        }
                    };
                    if payload.len() > state.config.max_response_bytes {
                        respond_error(
                            &mut stream,
                            "413 Payload Too Large",
                            "54000",
                            "response exceeds maximum size",
                        );
                        return;
                    }
                    let count = returned.to_string();
                    let trunc = if truncated { "true" } else { "false" };
                    let mut extra = vec![
                        ("X-Axion-IPC-Format", "stream"),
                        ("X-Axion-Row-Count", count.as_str()),
                        ("X-Axion-Truncated", trunc),
                        ("X-Axion-Analytics", "read-only"),
                    ];
                    if let Some(route) = &route {
                        extra.push(("X-Axion-Route", route.as_str()));
                    }
                    respond(
                        &mut stream,
                        "200 OK",
                        "application/vnd.apache.arrow.stream",
                        &payload,
                        &extra,
                    );
                }
            }
            #[cfg(feature = "analytics-parquet")]
            ("POST", "/export-parquet") => {
                let export = match parse_export_request(&request.body) {
                    Ok(export) => export,
                    Err(err) => {
                        respond_error(&mut stream, err.status, err.sqlstate, &err.message);
                        return;
                    }
                };
                let engine = match state.engine.lock() {
                    Ok(engine) => engine,
                    Err(_) => {
                        respond_error(
                            &mut stream,
                            "500 Internal Server Error",
                            "XX000",
                            "engine lock poisoned",
                        );
                        return;
                    }
                };
                let projected: Option<Vec<&str>> = export
                    .projection
                    .as_ref()
                    .map(|p| p.iter().map(String::as_str).collect());
                let options = axion_arrow::ParquetExportOptions::default();
                let bytes = match axion_arrow::export_table_engine_parquet(
                    &engine,
                    &export.table,
                    projected.as_deref(),
                    &options,
                ) {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        let api_err = ApiError::new(
                            "400 Bad Request",
                            "0A000",
                            format!("parquet export failed: {err}"),
                        );
                        respond_error(&mut stream, api_err.status, api_err.sqlstate, &api_err.message);
                        return;
                    }
                };
                drop(engine);
                if bytes.len() > state.config.max_response_bytes {
                    respond_error(
                        &mut stream,
                        "413 Payload Too Large",
                        "54000",
                        "response exceeds maximum size",
                    );
                    return;
                }
                respond(
                    &mut stream,
                    "200 OK",
                    "application/vnd.apache.parquet",
                    &bytes,
                    &[
                        ("X-Axion-Format", "parquet"),
                        ("X-Axion-Analytics", "read-only"),
                    ],
                );
            }
            _ => respond(
                &mut stream,
                "405 Method Not Allowed",
                "application/json; charset=utf-8",
                b"{\"ok\":false,\"error\":\"method not allowed for endpoint\",\"sqlstate\":\"0A000\"}",
                &[("Allow", "GET, POST, OPTIONS")],
            ),
        }
    }
}
