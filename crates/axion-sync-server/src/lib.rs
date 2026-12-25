//! Std-only HTTP/WebSocket/SSE sync authority server (library + binary).
//!
//! Endpoints:
//! - `POST /sync`: length-prefixed binary batch of `axion_sync::SyncMessage`s.
//! - `POST /sync/chunked`: chunked poke assembly for large sync batches.
//! - `GET /ws`: WebSocket transport for sync message batches.
//! - `GET /sync/sse`: Server-Sent Events stream of sync replies.
//! - `GET /health`: JSON authority status (`{"ok":true,"seq":N}`).
//! - `POST /search/index`, `POST /search/upsert`, `POST /search/delete`,
//!   `POST /search/query`, `GET /search/indexes`: deterministic `axion-search`
//!   index management with snapshot persistence under the configured data dir.
//! - `GET /...`: static files under the configured static root,
//!   with `/` redirecting to `/examples/sync-notes/`.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod auth;
mod env;
mod json;
mod tls;
mod ws;
#[cfg(feature = "bridge")]
pub mod bridge;
#[cfg(test)]
mod search_tests;

use auth::SyncAuthLimiter;
pub use axion_crypto::CryptoAlgorithm;
use axion_crypto::CryptoKey;
use axion_hal::{Environment, StorageFile};
use axion_schema::Value;
use axion_search::sql::{parse_filter_expression, validate_index_name};
use axion_search::{
    DistanceMetric, Document, HybridMethod, SearchError, SearchIndex, SearchIndexConfig,
    SearchQuery,
};
use axion_sync::{
    decode_message, encode_message, ChunkAssembler, MergeStrategy, RowImage, SyncAuthority,
    SyncMessage,
};
use env::ServerEnv;
use json::Json;
pub use tls::SyncTls;

/// Complete mirror snapshot: current rows/seq, the full durable authority
/// RowStore state (history, commit dedupe, CVR/query metadata, policies,
/// schemas, views, parked/prepared commits) and search snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStateSnapshot {
    pub seq: u64,
    pub rows: Vec<RowImage>,
    pub state: Option<BTreeMap<Vec<u8>, Vec<u8>>>,
    pub search: Vec<(String, Vec<u8>)>,
}

/// Optional SQL mirror hook; implemented by [`bridge::SqlSyncMirror`].
pub trait SyncMirror: Send + Sync {
    /// Loads an existing SQL mirror snapshot (for restore when authority is empty).
    fn load_snapshot(&self) -> Result<Option<(u64, Vec<RowImage>)>, String> {
        Ok(None)
    }
    /// Replaces the SQL mirror with the full authority snapshot.
    fn reconcile(&self, seq: u64, rows: &[RowImage]) -> Result<(), String>;
    /// Applies touched accepted post-images at authority `seq`.
    fn apply(&self, seq: u64, rows: &[RowImage]) -> Result<(), String>;
    /// Loads the full mirror snapshot including durable state/search when supported.
    fn load_state_snapshot(&self) -> Result<Option<SyncStateSnapshot>, String> {
        self.load_snapshot().map(|snapshot| {
            snapshot.map(|(seq, rows)| SyncStateSnapshot {
                seq,
                rows,
                state: None,
                search: Vec::new(),
            })
        })
    }
    /// Reconciles the full mirror snapshot.
    fn reconcile_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        self.reconcile(snapshot.seq, &snapshot.rows)
    }
    /// Applies a full authoritative snapshot after an accepted sync batch.
    fn apply_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        self.apply(snapshot.seq, &snapshot.rows)
    }
    /// Returns Err if the mirror cannot accept writes (for example HA standby).
    fn ensure_writable(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Configuration for [`SyncServer`].
#[derive(Clone)]
pub struct SyncServerConfig {
    /// Listen address (`host:port`, port 0 for ephemeral).
    pub addr: String,
    /// Directory for the sync authority `RowStore` and search snapshots.
    pub data_dir: PathBuf,
    /// Static file root for the example web client (`/` redirects to `/examples/sync-notes/`).
    pub static_root: PathBuf,
    /// Optional bearer token required for every endpoint except `GET /health`.
    pub auth_token: Option<String>,
    /// Optional TLS configuration; when set the listener serves TLS only.
    pub tls: Option<SyncTls>,
    /// Optional at-rest encryption key for the authority store and search snapshots.
    pub data_key: Option<CryptoKey>,
    /// Cipher used when `data_key` is set.
    pub data_algorithm: CryptoAlgorithm,
    /// Optional SQL `TableEngine` mirror.
    pub mirror: Option<Arc<dyn SyncMirror>>,
    /// Failed bearer-auth attempts before lockout (`0` disables limiting).
    pub auth_max_failures: usize,
    /// Sliding failure window in seconds.
    pub auth_failure_window_secs: u64,
    /// Lockout duration in seconds after hitting `auth_max_failures`.
    pub auth_lockout_secs: u64,
}

impl std::fmt::Debug for SyncServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncServerConfig")
            .field("addr", &self.addr)
            .field("data_dir", &self.data_dir)
            .field("static_root", &self.static_root)
            .field("auth_token", &self.auth_token.as_ref().map(|_| "<redacted>"))
            .field("tls", &self.tls)
            .field("data_key", &self.data_key.as_ref().map(|_| "<redacted>"))
            .field("data_algorithm", &self.data_algorithm)
            .field("mirror", &self.mirror.is_some())
            .field("auth_max_failures", &self.auth_max_failures)
            .field("auth_failure_window_secs", &self.auth_failure_window_secs)
            .field("auth_lockout_secs", &self.auth_lockout_secs)
            .finish()
    }
}

impl Default for SyncServerConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:8787".to_string(),
            data_dir: PathBuf::from("./axion_sync_data"),
            static_root: PathBuf::from("."),
            auth_token: None,
            tls: None,
            data_key: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            mirror: None,
            auth_max_failures: 10,
            auth_failure_window_secs: 300,
            auth_lockout_secs: 30,
        }
    }
}

/// Running background sync server handle. Dropping it stops the accept loop.
pub struct SyncServer {
    addr: SocketAddr,
    flag: Arc<AtomicBool>,
    state: Arc<Server>,
    accept_thread: Option<JoinHandle<()>>,
}

/// Lightweight cloneable handle for live reloads (for example SIGHUP TLS reload).
#[derive(Clone)]
pub struct SyncReloadHandle {
    state: Arc<Server>,
}

impl SyncReloadHandle {
    pub fn reload_tls(&self, tls: Option<SyncTls>) -> io::Result<()> {
        let mut guard = self
            .state
            .tls
            .write()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "sync TLS lock poisoned"))?;
        *guard = tls.map(|tls| tls.server_config());
        Ok(())
    }
}

impl SyncServer {
    /// Opens the sync authority store and search data dir, binds `config.addr`,
    /// and starts the accept thread. Bind/open errors fail closed.
    pub fn bind(config: SyncServerConfig) -> io::Result<Self> {
        let flag = Arc::new(AtomicBool::new(false));
        Self::bind_with_flag(config, flag)
    }

    /// Like [`bind`](Self::bind), but also stops accepting (and wakes SSE
    /// streams) when the shared `shutdown` flag is set.
    pub fn bind_shared(config: SyncServerConfig, shutdown: Arc<AtomicBool>) -> io::Result<Self> {
        Self::bind_with_flag(config, shutdown)
    }

    /// Alias for [`bind`](Self::bind).
    pub fn start(config: SyncServerConfig) -> io::Result<Self> {
        Self::bind(config)
    }

    fn bind_with_flag(config: SyncServerConfig, flag: Arc<AtomicBool>) -> io::Result<Self> {
        fn other(msg: impl Into<String>) -> io::Error {
            io::Error::new(io::ErrorKind::InvalidData, msg.into())
        }
        if let Some(token) = &config.auth_token {
            if token.is_empty() {
                return Err(other("sync auth_token must not be empty"));
            }
        }
        if config.auth_max_failures > 0
            && (config.auth_failure_window_secs == 0 || config.auth_lockout_secs == 0)
        {
            return Err(other(
                "sync auth failure window and lockout seconds must be > 0 when limiting is enabled",
            ));
        }
        let tls = config.tls.as_ref().map(SyncTls::server_config);
        let auth_hash = config.auth_token.as_deref().map(hash_token);
        let auth_limiter = Arc::new(SyncAuthLimiter::new(
            config.auth_max_failures,
            config.auth_failure_window_secs,
            config.auth_lockout_secs,
        ));

        let listener = TcpListener::bind(&config.addr)?;
        let local_addr = listener.local_addr()?;
        if !local_addr.ip().is_loopback() && auth_hash.is_none() && tls.is_none() {
            return Err(other(
                "refusing non-loopback sync listener without auth_token or TLS",
            ));
        }
        listener.set_nonblocking(true)?;

        let mut env = ServerEnv::open(
            &config.data_dir,
            config.data_key,
            config.data_algorithm,
        )?;
        let mut authority = SyncAuthority::open(&mut env, "sync_auth")
            .map_err(|err| other(format!("failed to open authority store: {err}")))?;

        if let Some(mirror) = &config.mirror {
            let mirrored = mirror
                .load_state_snapshot()
                .map_err(|err| other(format!("failed to read SQL sync mirror: {err}")))?;
            if let Some(snap) = &mirrored {
                if snap.state.is_some() && !snap.search.is_empty() {
                    restore_missing_search_snapshots(
                        &config.data_dir,
                        config.data_key,
                        config.data_algorithm,
                        &snap.search,
                    )?;
                }
            }
            let authority_empty = authority.seq() == 0
                && authority
                    .export_state()
                    .map_err(|err| other(format!("failed to inspect authority state: {err}")))?
                    .is_empty();
            if authority_empty {
                if let Some(snap) = &mirrored {
                    if let Some(state) = &snap.state {
                        if !state.is_empty() {
                            authority.import_state(state).map_err(|err| {
                                other(format!(
                                    "failed to restore authority state from SQL mirror: {err}"
                                ))
                            })?;
                        }
                    } else if snap.seq > 0 {
                        authority.import_snapshot(snap.seq, snap.rows.clone()).map_err(|err| {
                            other(format!(
                                "failed to restore authority from SQL mirror: {err}"
                            ))
                        })?;
                    }
                }
            }
            authority
                .set_merge_strategy("notes", "likes", MergeStrategy::Counter)
                .map_err(|err| other(format!("failed to configure merge strategy: {err}")))?;
            let state = authority
                .export_state()
                .map_err(|err| other(format!("failed to export authority state: {err}")))?;
            let rows = authority
                .all_rows()
                .map_err(|err| other(format!("failed to snapshot authority for SQL mirror: {err}")))?;
            let seq = authority.seq();
            let search = list_local_search_snapshots(
                &config.data_dir,
                config.data_key,
                config.data_algorithm,
            )?;
            if let Some(snap) = &mirrored {
                if snap.seq > seq {
                    return Err(other(format!(
                        "SQL sync mirror seq {} is ahead of authority seq {seq}; refusing to reconcile",
                        snap.seq
                    )));
                }
                if snap.seq == seq {
                    let mut normalized = snap.rows.clone();
                    normalized.sort_by(|a, b| a.key.cmp(&b.key));
                    if normalized != rows {
                        return Err(other(format!(
                            "SQL sync mirror diverges from authority at seq {seq}"
                        )));
                    }
                    if let Some(sql_state) = &snap.state {
                        if sql_state != &state {
                            return Err(other(format!(
                                "SQL sync mirror durable state diverges from authority at seq {seq}"
                            )));
                        }
                    }
                }
            }
            let local = SyncStateSnapshot {
                seq,
                rows,
                state: Some(state),
                search,
            };
            mirror
                .reconcile_state(&local)
                .map_err(|err| other(format!("initial SQL sync mirror reconcile failed: {err}")))?;
            clear_mirror_pending(&config.data_dir);
        }

        let state = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: config.static_root,
            data_dir: config.data_dir,
            search_lock: Mutex::new(()),
            shutdown: Arc::clone(&flag),
            active: Mutex::new(0),
            active_cv: Condvar::new(),
            tls: RwLock::new(tls),
            auth_hash,
            auth_limiter,
            data_key: config.data_key,
            data_algorithm: config.data_algorithm,
            mirror: config.mirror,
            mirror_error: Mutex::new(None),
            mirror_sync_lock: Mutex::new(()),
        });
        let accept_state = Arc::clone(&state);
        let accept_flag = Arc::clone(&flag);
        let accept_thread = thread::Builder::new()
            .name("axion-sync-server".to_string())
            .spawn(move || accept_loop(listener, accept_state, accept_flag))?;

        Ok(Self {
            addr: local_addr,
            flag,
            state,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Shared shutdown/stop flag used by the accept loop and SSE handlers.
    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.flag)
    }

    /// Requests shutdown without joining the accept thread or draining connections.
    pub fn request_shutdown(&self) {
        self.flag.store(true, Ordering::SeqCst);
        if let Ok(mut subscribers) = self.state.sse_subscribers.lock() {
            subscribers.clear();
        }
    }

    /// True while the accept loop has not been asked to stop.
    pub fn is_ready(&self) -> bool {
        !self.flag.load(Ordering::SeqCst)
    }

    /// Atomically swaps the TLS configurations used for new connections.
    /// Existing connections keep their old TLS session. A `None` reload removes
    /// TLS; callers should validate non-loopback auth/plaintext policy first.
    pub fn reload_tls(&self, tls: Option<SyncTls>) -> io::Result<()> {
        self.reload_handle().reload_tls(tls)
    }

    pub fn reload_handle(&self) -> SyncReloadHandle {
        SyncReloadHandle {
            state: Arc::clone(&self.state),
        }
    }

    /// Requests shutdown, joins the accept thread, and waits up to `timeout`
    /// for active connection handlers to finish. Idempotent.
    pub fn drain(&mut self, timeout: Duration) -> io::Result<()> {
        self.request_shutdown();
        if let Some(handle) = self.accept_thread.take() {
            if handle.join().is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    "sync server accept thread panicked",
                ));
            }
        }
        let deadline = Instant::now() + timeout;
        let mut active = self
            .state
            .active
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "active guard poisoned"))?;
        while *active > 0 {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let (guard, _) = self
                .state
                .active_cv
                .wait_timeout(active, deadline - now)
                .map_err(|_| io::Error::new(io::ErrorKind::Other, "active guard poisoned"))?;
            active = guard;
        }
        Ok(())
    }

    /// Requests shutdown, joins the accept thread, and drains active handlers
    /// for up to 2 seconds. Idempotent.
    pub fn stop(&mut self) -> io::Result<()> {
        self.drain(Duration::from_secs(2))
    }
}

impl Drop for SyncServer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

const MIRROR_PENDING_MARKER: &str = ".axion-sync-mirror.pending";

fn write_mirror_pending(data_dir: &Path, seq: u64, err: &str) {
    let body = format!(
        "seq={seq}\nerror={}\n",
        err.replace(['\r', '\n'], " ")
    );
    let tmp = data_dir.join(format!("{MIRROR_PENDING_MARKER}.tmp"));
    if fs::write(&tmp, body).is_ok() {
        let _ = fs::rename(&tmp, data_dir.join(MIRROR_PENDING_MARKER));
    }
}

fn clear_mirror_pending(data_dir: &Path) {
    let _ = fs::remove_file(data_dir.join(MIRROR_PENDING_MARKER));
}

fn env_io_err(err: axion_hal::IoError) -> io::Error {
    io::Error::new(io::ErrorKind::Other, err.to_string())
}

fn read_env_file(env: &mut ServerEnv, path: &str) -> io::Result<Vec<u8>> {
    let file = env.open_file(path).map_err(env_io_err)?;
    let len = file.len().map_err(env_io_err)?;
    let len = usize::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "sync file too large"))?;
    let mut buf = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut buf).map_err(env_io_err)?;
    }
    Ok(buf)
}

fn list_local_search_snapshots(
    dir: &Path,
    key: Option<CryptoKey>,
    algorithm: CryptoAlgorithm,
) -> io::Result<Vec<(String, Vec<u8>)>> {
    let mut env = ServerEnv::open(dir, key, algorithm)?;
    let mut out = Vec::new();
    for file in env.list_files() {
        let Some(rest) = file.strip_prefix("search_") else {
            continue;
        };
        let Some(name) = rest.strip_suffix(".snap") else {
            continue;
        };
        validate_index_name(name).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid search snapshot name {file}: {e}"),
            )
        })?;
        let bytes = read_env_file(&mut env, &file)?;
        out.push((name.to_string(), bytes));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn restore_missing_search_snapshots(
    dir: &Path,
    key: Option<CryptoKey>,
    algorithm: CryptoAlgorithm,
    snapshots: &[(String, Vec<u8>)],
) -> io::Result<()> {
    let mut env = ServerEnv::open(dir, key, algorithm)?;
    for (name, bytes) in snapshots {
        validate_index_name(name).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid mirrored search index name {name}: {e}"),
            )
        })?;
        let path = search_snapshot_path(name);
        if env.file_exists(&path) {
            continue;
        }
        let tmp = format!("{path}.restore.tmp");
        let mut file = env.open_file(&tmp).map_err(env_io_err)?;
        file.set_len(0).map_err(env_io_err)?;
        if !bytes.is_empty() {
            file.write_all_at(0, bytes).map_err(env_io_err)?;
        }
        file.sync_all().map_err(env_io_err)?;
        drop(file);
        env.rename_file(&tmp, &path).map_err(env_io_err)?;
    }
    Ok(())
}

fn accept_loop(listener: TcpListener, server: Arc<Server>, flag: Arc<AtomicBool>) {
    while !flag.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                if flag.load(Ordering::SeqCst) {
                    break;
                }
                let srv = Arc::clone(&server);
                if let Err(err) = thread::Builder::new()
                    .name("axion-sync-conn".to_string())
                    .spawn(move || handle_connection(stream, srv))
                {
                    eprintln!("axion-sync-server: failed to spawn connection thread: {err}");
                }
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if flag.load(Ordering::SeqCst) {
                    break;
                }
            }
        }
    }
}

fn encode_batch(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for frame in frames {
        out.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        out.extend_from_slice(frame);
    }
    out
}

fn decode_batch(mut body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    const MAX_FRAME: usize = 16 * 1024 * 1024;
    let mut frames = Vec::new();
    while !body.is_empty() {
        if body.len() < 4 {
            return Err("truncated frame length".to_string());
        }
        let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        if len > MAX_FRAME {
            return Err("frame exceeds size limit".to_string());
        }
        if body.len() < 4 + len {
            return Err("truncated frame body".to_string());
        }
        frames.push(body[4..4 + len].to_vec());
        body = &body[4 + len..];
    }
    Ok(frames)
}

struct Server {
    authority: Arc<Mutex<SyncAuthority<ServerEnv>>>,
    chunks: Mutex<ChunkAssembler>,
    sse_subscribers: Mutex<Vec<mpsc::Sender<Vec<u8>>>>,
    static_root: PathBuf,
    data_dir: PathBuf,
    search_lock: Mutex<()>,
    shutdown: Arc<AtomicBool>,
    active: Mutex<usize>,
    active_cv: Condvar,
    tls: RwLock<Option<Arc<rustls::ServerConfig>>>,
    auth_hash: Option<[u8; 32]>,
    auth_limiter: Arc<SyncAuthLimiter>,
    data_key: Option<CryptoKey>,
    data_algorithm: CryptoAlgorithm,
    mirror: Option<Arc<dyn SyncMirror>>,
    mirror_error: Mutex<Option<String>>,
    mirror_sync_lock: Mutex<()>,
}

enum AuthDecision {
    Allowed,
    Unauthorized,
    Locked(u64),
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn hash_token(token: &str) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn token_matches(expected: &[u8; 32], candidate: &str) -> bool {
    let actual = hash_token(candidate);
    let mut diff = 0u8;
    for (a, b) in expected.iter().zip(actual.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

impl Server {
    fn authorize(&self, headers: &BTreeMap<String, String>, peer: &str) -> AuthDecision {
        let Some(expected) = &self.auth_hash else {
            return AuthDecision::Allowed;
        };
        let now = now_secs();
        if let Some(retry) = self.auth_limiter.retry_after(peer, now) {
            return AuthDecision::Locked(retry);
        }
        let valid = headers
            .get("authorization")
            .and_then(|value| {
                let mut parts = value.split_whitespace();
                let scheme = parts.next().unwrap_or("");
                let token = parts.next().unwrap_or("");
                if !scheme.eq_ignore_ascii_case("bearer")
                    || token.is_empty()
                    || parts.next().is_some()
                {
                    None
                } else {
                    Some(token)
                }
            })
            .is_some_and(|token| token_matches(expected, token));
        if valid {
            self.auth_limiter.record_success(peer);
            AuthDecision::Allowed
        } else {
            self.auth_limiter.record_failure(peer, now);
            AuthDecision::Unauthorized
        }
    }

    fn mirror_degraded(&self) -> Option<String> {
        self.mirror_error
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }

    fn set_mirror_degraded(&self, err: String) {
        if let Ok(mut slot) = self.mirror_error.lock() {
            *slot = Some(err);
        }
    }

    fn clear_mirror_degraded(&self) {
        if let Ok(mut slot) = self.mirror_error.lock() {
            *slot = None;
        }
    }
}

fn current_full_snapshot(server: &Server) -> Result<SyncStateSnapshot, String> {
    let (seq, rows, state) = {
        let authority = server
            .authority
            .lock()
            .map_err(|_| "authority mutex poisoned".to_string())?;
        let state = authority
            .export_state()
            .map_err(|err| format!("failed to export authority state: {err}"))?;
        let rows = authority
            .all_rows()
            .map_err(|err| format!("failed to snapshot authority rows: {err}"))?;
        (authority.seq(), rows, state)
    };
    let search = list_local_search_snapshots(
        &server.data_dir,
        server.data_key,
        server.data_algorithm,
    )
    .map_err(|err| format!("failed to snapshot search indexes: {err}"))?;
    Ok(SyncStateSnapshot {
        seq,
        rows,
        state: Some(state),
        search,
    })
}

fn recover_mirror_locked(server: &Server) -> Result<(), String> {
    let Some(current) = server.mirror_degraded() else {
        return Ok(());
    };
    let Some(mirror) = &server.mirror else {
        server.clear_mirror_degraded();
        return Ok(());
    };
    let snapshot = match current_full_snapshot(server) {
        Ok(snapshot) => snapshot,
        Err(new_err) => {
            let combined = format!("{current}; retry snapshot failed: {new_err}");
            server.set_mirror_degraded(combined.clone());
            write_mirror_pending(&server.data_dir, 0, &combined);
            return Err(combined);
        }
    };
    if let Err(new_err) = mirror.reconcile_state(&snapshot) {
        let combined = format!("{current}; retry reconcile failed: {new_err}");
        server.set_mirror_degraded(combined.clone());
        write_mirror_pending(&server.data_dir, snapshot.seq, &combined);
        return Err(combined);
    }
    server.clear_mirror_degraded();
    clear_mirror_pending(&server.data_dir);
    Ok(())
}

/// Reconciles a degraded mirror from the durable authority/search state and
/// clears the pending retry marker on success. Returns Err if still degraded.
fn try_recover_mirror(server: &Server) -> Result<(), String> {
    if server.mirror_degraded().is_none() {
        return Ok(());
    }
    let _guard = server
        .mirror_sync_lock
        .lock()
        .map_err(|_| "mirror sync lock poisoned".to_string())?;
    recover_mirror_locked(server)
}

fn sync_mirror_locked(server: &Server, incremental: bool) -> Result<(), String> {
    let Some(mirror) = &server.mirror else {
        return Ok(());
    };
    if let Some(err) = server.mirror_degraded() {
        recover_mirror_locked(server)?;
        let _ = err;
    }
    let snapshot = current_full_snapshot(server)?;
    let result = if incremental {
        mirror.apply_state(&snapshot)
    } else {
        mirror.reconcile_state(&snapshot)
    };
    match result {
        Ok(()) => {
            clear_mirror_pending(&server.data_dir);
            Ok(())
        }
        Err(err) => {
            server.set_mirror_degraded(err.clone());
            write_mirror_pending(&server.data_dir, snapshot.seq, &err);
            Err(err)
        }
    }
}

/// Mirrors the full current authority/search snapshot through the configured
/// mirror. On failure records durable pending retry state and degrades closed.
fn sync_mirror_now(server: &Server, incremental: bool) -> Result<(), String> {
    let _guard = server
        .mirror_sync_lock
        .lock()
        .map_err(|_| "mirror sync lock poisoned".to_string())?;
    sync_mirror_locked(server, incremental)
}

struct ActiveGuard<'a>(&'a Server);

impl<'a> ActiveGuard<'a> {
    fn new(server: &'a Server) -> Self {
        if let Ok(mut active) = server.active.lock() {
            *active += 1;
        }
        Self(server)
    }
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.0.active.lock() {
            *active = active.saturating_sub(1);
            self.0.active_cv.notify_all();
        }
    }
}

fn handle_connection(stream: TcpStream, server: Arc<Server>) {
    let _active = ActiveGuard::new(&server);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let peer = stream
        .peer_addr()
        .map(|addr| addr.ip().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let tls = server
        .tls
        .read()
        .ok()
        .and_then(|guard| guard.clone());
    if let Some(tls) = tls {
        let Ok(conn) = rustls::ServerConnection::new(tls) else {
            return;
        };
        let tls_stream = rustls::StreamOwned::new(conn, stream);
        handle_http(tls_stream, &server, &peer);
    } else {
        handle_http(stream, &server, &peer);
    }
}

fn handle_http<S: Read + Write>(stream: S, server: &Server, peer: &str) {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();

    let mut content_length = 0usize;
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).unwrap_or(0);
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if name == "content-length" {
                content_length = value.parse().unwrap_or(0);
            }
            headers.insert(name, value);
        }
    }
    let path = target.split('?').next().unwrap_or("/");
    let public = (method == "GET" && path == "/health") || method == "OPTIONS";
    if !public {
        match server.authorize(&headers, peer) {
            AuthDecision::Allowed => {}
            AuthDecision::Unauthorized => {
                respond(
                    &mut reader.get_mut(),
                    "401 Unauthorized",
                    "application/json",
                    b"{\"error\":\"unauthorized\"}",
                    &[("WWW-Authenticate", "Bearer")],
                );
                return;
            }
            AuthDecision::Locked(retry) => {
                let body = format!("{{\"error\":\"too many authentication failures\",\"retry_after\":{retry}}}");
                respond(
                    &mut reader.get_mut(),
                    "429 Too Many Requests",
                    "application/json",
                    body.as_bytes(),
                    &[("Retry-After", &retry.to_string())],
                );
                return;
            }
        }
    }
    if method == "GET" && path == "/ws" {
        ws::handle_websocket(&mut reader, server, &headers);
        return;
    }
    if content_length > 16 * 1024 * 1024 {
        respond(
            &mut reader.get_mut(),
            "413 Payload Too Large",
            "text/plain",
            b"payload too large",
            &[],
        );
        return;
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }
    if method == "OPTIONS" {
        respond(
            &mut reader.get_mut(),
            "204 No Content",
            "text/plain",
            b"",
            &[],
        );
        return;
    }
    let stream = reader.get_mut();
    match (method.as_str(), path) {
        ("POST", "/sync") => handle_sync(stream, server, &body),
        ("POST", "/sync/chunked") => handle_sync_chunked(stream, server, &body),
        ("GET", "/sync/sse") => handle_sse(stream, server),
        ("GET", "/health") => handle_health(stream, server),
        ("POST", "/search/index") => handle_search_index(stream, server, &body),
        ("POST", "/search/upsert") => handle_search_upsert(stream, server, &body),
        ("POST", "/search/delete") => handle_search_delete(stream, server, &body),
        ("POST", "/search/query") => handle_search_query(stream, server, &body),
        ("GET", "/search/indexes") => handle_search_indexes(stream, server),
        ("GET", "/") => respond(
            stream,
            "302 Found",
            "text/plain",
            b"",
            &[("Location", "/examples/sync-notes/")],
        ),
        ("GET", _) => handle_static(stream, &server.static_root, path),
        _ => respond(
            stream,
            "405 Method Not Allowed",
            "text/plain",
            b"method not allowed",
            &[],
        ),
    }
}

enum BatchError {
    Sync(String),
    Mirror(String),
    Degraded(String),
}

fn process_sync_messages(
    server: &Server,
    messages: Vec<SyncMessage>,
) -> Result<Vec<Vec<u8>>, BatchError> {
    let _mirror_guard = server
        .mirror_sync_lock
        .lock()
        .map_err(|_| BatchError::Degraded("mirror sync lock poisoned".to_string()))?;
    if server.mirror_degraded().is_some() {
        recover_mirror_locked(server).map_err(BatchError::Degraded)?;
    }
    if let Some(mirror) = &server.mirror {
        if messages
            .iter()
            .any(|msg| matches!(msg, SyncMessage::Commit(_)))
        {
            if let Err(err) = mirror.ensure_writable() {
                return Err(BatchError::Degraded(err));
            }
        }
    }
    let (replies, sync_err) = {
        let mut authority = server
            .authority
            .lock()
            .map_err(|_| BatchError::Mirror("authority mutex poisoned".to_string()))?;
        let mut replies = Vec::new();
        let mut sync_err = None;
        for msg in messages {
            match authority.handle_message(msg) {
                Ok(out) => {
                    for reply in out {
                        replies.push(encode_message(&reply));
                    }
                }
                Err(err) => {
                    sync_err = Some(err.to_string());
                    break;
                }
            }
        }
        (replies, sync_err)
    };
    if let Err(err) = sync_mirror_locked(server, true) {
        return Err(BatchError::Mirror(err));
    }
    if let Some(err) = sync_err {
        return Err(BatchError::Sync(err));
    }
    Ok(replies)
}

fn respond_batch_error<W: Write>(stream: &mut W, err: BatchError) {
    match err {
        BatchError::Sync(msg) => {
            respond(
                stream,
                "400 Bad Request",
                "text/plain",
                format!("sync error: {msg}").as_bytes(),
                &[],
            );
        }
        BatchError::Mirror(msg) | BatchError::Degraded(msg) => {
            respond(
                stream,
                "500 Internal Server Error",
                "text/plain",
                format!("sync mirror error: {msg}").as_bytes(),
                &[],
            );
        }
    }
}

fn handle_sync<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let frames = match decode_batch(body) {
        Ok(frames) => frames,
        Err(err) => {
            respond(stream, "400 Bad Request", "text/plain", err.as_bytes(), &[]);
            return;
        }
    };
    let mut messages = Vec::with_capacity(frames.len());
    for frame in &frames {
        match decode_message(frame) {
            Ok(msg) => messages.push(msg),
            Err(err) => {
                respond(
                    stream,
                    "400 Bad Request",
                    "text/plain",
                    format!("decode error: {err}").as_bytes(),
                    &[],
                );
                return;
            }
        }
    }
    let replies = match process_sync_messages(server, messages) {
        Ok(replies) => replies,
        Err(err) => {
            respond_batch_error(stream, err);
            return;
        }
    };
    let body = encode_batch(&replies);
    broadcast_sse(server, &body);
    respond(
        stream,
        "200 OK",
        "application/octet-stream",
        &body,
        &[],
    );
}

fn broadcast_sse(server: &Server, body: &[u8]) {
    if body.is_empty() {
        return;
    }
    let mut subscribers = match server.sse_subscribers.lock() {
        Ok(guard) => guard,
        Err(_) => return,
    };
    subscribers.retain(|tx| tx.send(body.to_vec()).is_ok());
}

fn handle_sse<W: Write>(stream: &mut W, server: &Server) {
    let (tx, rx) = mpsc::channel();
    {
        let mut subscribers = match server.sse_subscribers.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        subscribers.push(tx);
    }
    let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
    if stream.write_all(header.as_bytes()).is_err() || stream.flush().is_err() {
        return;
    }
    while !server.shutdown.load(Ordering::SeqCst) {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(body) => {
                let mut hex = String::with_capacity(body.len() * 2);
                for byte in &body {
                    hex.push_str(&format!("{byte:02x}"));
                }
                let event = format!("event: sync\ndata: {hex}\n\n");
                if stream.write_all(event.as_bytes()).is_err() || stream.flush().is_err() {
                    return;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

fn handle_sync_chunked<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let frames = match decode_batch(body) {
        Ok(frames) => frames,
        Err(err) => {
            respond(stream, "400 Bad Request", "text/plain", err.as_bytes(), &[]);
            return;
        }
    };
    let mut completed = Vec::new();
    {
        let mut assembler = match server.chunks.lock() {
            Ok(guard) => guard,
            Err(_) => {
                respond(
                    stream,
                    "500 Internal Server Error",
                    "text/plain",
                    b"lock poisoned",
                    &[],
                );
                return;
            }
        };
        for frame in frames {
            match assembler.push(&frame) {
                Ok(Some(message)) => completed.push(message),
                Ok(None) => {}
                Err(err) => {
                    respond(
                        stream,
                        "400 Bad Request",
                        "text/plain",
                        format!("chunk error: {err}").as_bytes(),
                        &[],
                    );
                    return;
                }
            }
        }
    }
    if completed.is_empty() {
        respond(stream, "202 Accepted", "application/octet-stream", &[], &[]);
        return;
    }
    let mut messages = Vec::with_capacity(completed.len());
    for frame in &completed {
        match decode_message(frame) {
            Ok(msg) => messages.push(msg),
            Err(err) => {
                respond(
                    stream,
                    "400 Bad Request",
                    "text/plain",
                    format!("decode error: {err}").as_bytes(),
                    &[],
                );
                return;
            }
        }
    }
    let replies = match process_sync_messages(server, messages) {
        Ok(replies) => replies,
        Err(err) => {
            respond_batch_error(stream, err);
            return;
        }
    };
    let body = encode_batch(&replies);
    broadcast_sse(server, &body);
    respond(
        stream,
        "200 OK",
        "application/octet-stream",
        &body,
        &[],
    );
}

enum ApiError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Internal(String),
}

impl ApiError {
    fn status(&self) -> &'static str {
        match self {
            ApiError::BadRequest(_) => "400 Bad Request",
            ApiError::NotFound(_) => "404 Not Found",
            ApiError::Conflict(_) => "409 Conflict",
            ApiError::Internal(_) => "500 Internal Server Error",
        }
    }

    fn message(&self) -> &str {
        match self {
            ApiError::BadRequest(msg)
            | ApiError::NotFound(msg)
            | ApiError::Conflict(msg)
            | ApiError::Internal(msg) => msg,
        }
    }
}

fn respond_api_error<W: Write>(stream: &mut W, err: ApiError) {
    let mut map = BTreeMap::new();
    map.insert("error".to_string(), Json::Str(err.message().to_string()));
    let body = Json::Obj(map).render();
    respond(
        stream,
        err.status(),
        "application/json",
        body.as_bytes(),
        &[],
    );
}

fn respond_json<W: Write>(stream: &mut W, value: Json) {
    let body = value.render();
    respond(stream, "200 OK", "application/json", body.as_bytes(), &[]);
}

fn parse_body_object(body: &[u8]) -> Result<BTreeMap<String, Json>, ApiError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| ApiError::BadRequest("request body is not valid UTF-8".to_string()))?;
    let value = Json::parse(text).map_err(ApiError::BadRequest)?;
    match value {
        Json::Obj(map) => Ok(map),
        _ => Err(ApiError::BadRequest(
            "request body must be a JSON object".to_string(),
        )),
    }
}

fn request_index(map: &BTreeMap<String, Json>) -> Result<String, ApiError> {
    let name = map
        .get("index")
        .and_then(Json::as_str)
        .ok_or_else(|| ApiError::BadRequest("missing string field \"index\"".to_string()))?;
    validate_index_name(name).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    Ok(name.to_string())
}

fn search_snapshot_path(name: &str) -> String {
    format!("search_{name}.snap")
}

fn open_search_env(server: &Server) -> Result<ServerEnv, ApiError> {
    ServerEnv::open(&server.data_dir, server.data_key, server.data_algorithm)
        .map_err(|e| ApiError::Internal(format!("failed to open data dir: {e}")))
}

fn load_search_index(env: &mut ServerEnv, name: &str) -> Result<SearchIndex, ApiError> {
    let path = search_snapshot_path(name);
    if !env.file_exists(&path) {
        return Err(ApiError::NotFound(format!(
            "search index \"{name}\" does not exist"
        )));
    }
    SearchIndex::load(env, &path).map_err(|e| match e {
        SearchError::CorruptSnapshot(_) | SearchError::Io(_) => ApiError::Internal(e.to_string()),
        other => ApiError::BadRequest(other.to_string()),
    })
}

fn save_search_index(
    env: &mut ServerEnv,
    name: &str,
    index: &SearchIndex,
) -> Result<(), ApiError> {
    index
        .save(env, &search_snapshot_path(name))
        .map_err(|e| ApiError::Internal(format!("failed to save search index: {e}")))
}

fn require_document_id(map: &BTreeMap<String, Json>) -> Result<String, ApiError> {
    let id = map
        .get("id")
        .and_then(Json::as_str)
        .ok_or_else(|| ApiError::BadRequest("missing string field \"id\"".to_string()))?;
    if id.is_empty() {
        return Err(ApiError::BadRequest(
            "document id must not be empty".to_string(),
        ));
    }
    Ok(id.to_string())
}

fn parse_json_vector(value: &Json, field: &str) -> Result<Vec<f32>, ApiError> {
    let values = match value {
        Json::Arr(values) => values,
        _ => {
            return Err(ApiError::BadRequest(format!(
                "field \"{field}\" must be an array of numbers"
            )))
        }
    };
    if values.is_empty() {
        return Err(ApiError::BadRequest(format!(
            "field \"{field}\" vector must not be empty"
        )));
    }
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        let Some(n) = v.as_f64() else {
            return Err(ApiError::BadRequest(format!(
                "field \"{field}\" must contain only numbers"
            )));
        };
        if !n.is_finite() {
            return Err(ApiError::BadRequest(format!(
                "field \"{field}\" must contain only finite numbers"
            )));
        }
        out.push(n as f32);
    }
    Ok(out)
}

fn parse_json_attribute(value: &Json) -> Result<Value, ApiError> {
    match value {
        Json::Null => Ok(Value::Null),
        Json::Bool(v) => Ok(Value::Bool(*v)),
        Json::Int(v) => Ok(Value::Int(*v)),
        Json::Float(v) if v.is_finite() => Ok(Value::Float(*v)),
        Json::Str(v) => Ok(Value::Text(v.clone())),
        Json::Float(_) | Json::Arr(_) | Json::Obj(_) => Err(ApiError::BadRequest(
            "attribute values must be JSON string, number, boolean, or null".to_string(),
        )),
    }
}

fn parse_metric_field(value: &Json) -> Result<DistanceMetric, ApiError> {
    match value.as_str().map(str::to_ascii_lowercase).as_deref() {
        Some("cosine") => Ok(DistanceMetric::Cosine),
        Some("dot") => Ok(DistanceMetric::Dot),
        Some("l2") | Some("euclidean") => Ok(DistanceMetric::L2),
        _ => Err(ApiError::BadRequest(
            "field \"metric\" must be \"cosine\", \"dot\", or \"l2\"".to_string(),
        )),
    }
}

fn handle_search_index<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let result = (|| -> Result<Json, ApiError> {
        let map = parse_body_object(body)?;
        let name = request_index(&map)?;
        let mut config = SearchIndexConfig::default();
        if let Some(metric) = map.get("metric") {
            config.metric = parse_metric_field(metric)?;
        }
        if let Some(k1) = map.get("k1") {
            config.bm25.k1 = k1
                .as_f64()
                .ok_or_else(|| ApiError::BadRequest("field \"k1\" must be a number".to_string()))?;
        }
        if let Some(b) = map.get("b") {
            config.bm25.b = b
                .as_f64()
                .ok_or_else(|| ApiError::BadRequest("field \"b\" must be a number".to_string()))?;
        }
        if let Some(clusters) = map.get("clusters") {
            config.ivf.clusters = match clusters {
                Json::Null => None,
                other => Some(
                    other
                        .as_i64()
                        .filter(|v| *v >= 0)
                        .ok_or_else(|| {
                            ApiError::BadRequest(
                                "field \"clusters\" must be a non-negative integer or null"
                                    .to_string(),
                            )
                        })? as usize,
                ),
            };
        }
        if let Some(nprobe) = map.get("nprobe") {
            config.ivf.nprobe = nprobe
                .as_i64()
                .filter(|v| *v >= 0)
                .ok_or_else(|| {
                    ApiError::BadRequest(
                        "field \"nprobe\" must be a non-negative integer".to_string(),
                    )
                })? as usize;
        }
        if let Some(rerank) = map.get("rerank") {
            config.ivf.rerank = match rerank {
                Json::Null => None,
                other => Some(
                    other
                        .as_i64()
                        .filter(|v| *v >= 0)
                        .ok_or_else(|| {
                            ApiError::BadRequest(
                                "field \"rerank\" must be a non-negative integer or null"
                                    .to_string(),
                            )
                        })? as usize,
                ),
            };
        }
        let index = SearchIndex::new(config).map_err(|e| ApiError::BadRequest(e.to_string()))?;
        let _guard = server
            .search_lock
            .lock()
            .map_err(|_| ApiError::Internal("search lock poisoned".to_string()))?;
        let mut env = open_search_env(server)?;
        let path = search_snapshot_path(&name);
        if env.file_exists(&path) {
            return Err(ApiError::Conflict(format!(
                "search index \"{name}\" already exists"
            )));
        }
        save_search_index(&mut env, &name, &index)?;
        if let Err(err) = sync_mirror_now(server, false) {
            return Err(ApiError::Internal(format!("sync mirror error: {err}")));
        }
        let mut response = BTreeMap::new();
        response.insert("ok".to_string(), Json::Bool(true));
        response.insert("index".to_string(), Json::Str(name));
        Ok(Json::Obj(response))
    })();
    match result {
        Ok(value) => respond_json(stream, value),
        Err(err) => respond_api_error(stream, err),
    }
}

fn handle_search_upsert<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let result = (|| -> Result<Json, ApiError> {
        let map = parse_body_object(body)?;
        let name = request_index(&map)?;
        let id = require_document_id(&map)?;
        let text = match map.get("text") {
            None | Some(Json::Null) => None,
            Some(Json::Str(text)) => Some(text.clone()),
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "field \"text\" must be a string or null".to_string(),
                ))
            }
        };
        let vector = match map.get("vector") {
            None | Some(Json::Null) => None,
            Some(value) => Some(parse_json_vector(value, "vector")?),
        };
        let mut attributes = BTreeMap::new();
        match map.get("attributes") {
            None | Some(Json::Null) => {}
            Some(Json::Obj(attrs)) => {
                for (key, value) in attrs {
                    attributes.insert(key.clone(), parse_json_attribute(value)?);
                }
            }
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "field \"attributes\" must be an object".to_string(),
                ))
            }
        }
        let _guard = server
            .search_lock
            .lock()
            .map_err(|_| ApiError::Internal("search lock poisoned".to_string()))?;
        let mut env = open_search_env(server)?;
        let mut index = load_search_index(&mut env, &name)?;
        index
            .upsert(Document {
                id,
                text,
                vector,
                attributes,
            })
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;
        save_search_index(&mut env, &name, &index)?;
        if let Err(err) = sync_mirror_now(server, false) {
            return Err(ApiError::Internal(format!("sync mirror error: {err}")));
        }
        let mut response = BTreeMap::new();
        response.insert("ok".to_string(), Json::Bool(true));
        response.insert("documents".to_string(), Json::Int(index.len() as i64));
        Ok(Json::Obj(response))
    })();
    match result {
        Ok(value) => respond_json(stream, value),
        Err(err) => respond_api_error(stream, err),
    }
}

fn handle_search_delete<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let result = (|| -> Result<Json, ApiError> {
        let map = parse_body_object(body)?;
        let name = request_index(&map)?;
        let id = require_document_id(&map)?;
        let _guard = server
            .search_lock
            .lock()
            .map_err(|_| ApiError::Internal("search lock poisoned".to_string()))?;
        let mut env = open_search_env(server)?;
        let mut index = load_search_index(&mut env, &name)?;
        if !index.delete(&id) {
            return Err(ApiError::NotFound(format!(
                "document \"{id}\" not found in search index \"{name}\""
            )));
        }
        save_search_index(&mut env, &name, &index)?;
        if let Err(err) = sync_mirror_now(server, false) {
            return Err(ApiError::Internal(format!("sync mirror error: {err}")));
        }
        let mut response = BTreeMap::new();
        response.insert("ok".to_string(), Json::Bool(true));
        response.insert("documents".to_string(), Json::Int(index.len() as i64));
        Ok(Json::Obj(response))
    })();
    match result {
        Ok(value) => respond_json(stream, value),
        Err(err) => respond_api_error(stream, err),
    }
}

fn handle_search_query<W: Write>(stream: &mut W, server: &Server, body: &[u8]) {
    let result = (|| -> Result<Json, ApiError> {
        let map = parse_body_object(body)?;
        let name = request_index(&map)?;
        let text = match map.get("text") {
            None | Some(Json::Null) => None,
            Some(Json::Str(text)) => Some(text.clone()),
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "field \"text\" must be a string or null".to_string(),
                ))
            }
        };
        let vector = match map.get("vector") {
            None | Some(Json::Null) => None,
            Some(value) => Some(parse_json_vector(value, "vector")?),
        };
        if text.is_none() && vector.is_none() {
            return Err(ApiError::BadRequest(
                "query requires a \"text\" or \"vector\" field".to_string(),
            ));
        }
        let filter = match map.get("filter") {
            None | Some(Json::Null) => None,
            Some(Json::Str(expr)) => {
                Some(parse_filter_expression(expr).map_err(|e| ApiError::BadRequest(e.to_string()))?)
            }
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "field \"filter\" must be a string expression or null".to_string(),
                ))
            }
        };
        let limit = match map.get("limit") {
            None | Some(Json::Null) => 10usize,
            Some(value) => value
                .as_i64()
                .filter(|v| *v >= 0)
                .ok_or_else(|| {
                    ApiError::BadRequest(
                        "field \"limit\" must be a non-negative integer".to_string(),
                    )
                })? as usize,
        };
        let mut hybrid = HybridMethod::default();
        if let Some(value) = map.get("hybrid") {
            hybrid = match value {
                Json::Str(method) => parse_hybrid_fields(&map, method, false)?,
                Json::Obj(obj) => {
                    let method = obj
                        .get("method")
                        .and_then(Json::as_str)
                        .ok_or_else(|| {
                            ApiError::BadRequest(
                                "field \"hybrid\" object requires string \"method\"".to_string(),
                            )
                        })?;
                    parse_hybrid_fields(obj, method, true)?
                }
                _ => {
                    return Err(ApiError::BadRequest(
                        "field \"hybrid\" must be a string or object".to_string(),
                    ))
                }
            };
        } else if map.contains_key("vector_weight") || map.contains_key("text_weight") {
            hybrid = parse_hybrid_fields(&map, "weighted", false)?;
        }
        let _guard = server
            .search_lock
            .lock()
            .map_err(|_| ApiError::Internal("search lock poisoned".to_string()))?;
        let mut env = open_search_env(server)?;
        let mut index = load_search_index(&mut env, &name)?;
        let mut query = SearchQuery::new().limit(limit).hybrid(hybrid);
        query.text = text;
        query.vector = vector;
        query.filter = filter;
        let hits = index.search(&query).map_err(|e| match e {
            SearchError::Io(_) | SearchError::CorruptSnapshot(_) => {
                ApiError::Internal(e.to_string())
            }
            other => ApiError::BadRequest(other.to_string()),
        })?;
        let mut hit_values = Vec::with_capacity(hits.len());
        for hit in hits {
            let mut obj = BTreeMap::new();
            obj.insert("id".to_string(), Json::Str(hit.id.clone()));
            obj.insert("score".to_string(), Json::Float(hit.score));
            obj.insert(
                "vector_score".to_string(),
                hit.vector_score
                    .map(Json::Float)
                    .unwrap_or(Json::Null),
            );
            obj.insert(
                "text_score".to_string(),
                hit.text_score.map(Json::Float).unwrap_or(Json::Null),
            );
            let text = index
                .document(&hit.id)
                .and_then(|doc| doc.text.clone())
                .map(Json::Str)
                .unwrap_or(Json::Null);
            obj.insert("text".to_string(), text);
            hit_values.push(Json::Obj(obj));
        }
        let mut response = BTreeMap::new();
        response.insert("hits".to_string(), Json::Arr(hit_values));
        Ok(Json::Obj(response))
    })();
    match result {
        Ok(value) => respond_json(stream, value),
        Err(err) => respond_api_error(stream, err),
    }
}

fn parse_hybrid_fields(
    map: &BTreeMap<String, Json>,
    method: &str,
    _nested: bool,
) -> Result<HybridMethod, ApiError> {
    match method.to_ascii_lowercase().as_str() {
        "rrf" => {
            let k = map
                .get("k")
                .or_else(|| map.get("rrf_k"))
                .map(|v| {
                    v.as_f64().ok_or_else(|| {
                        ApiError::BadRequest("RRF \"k\" must be a number".to_string())
                    })
                })
                .transpose()?
                .unwrap_or(60.0);
            Ok(HybridMethod::Rrf { k })
        }
        "weighted" => {
            let vector_weight = map
                .get("vector_weight")
                .map(|v| {
                    v.as_f64().ok_or_else(|| {
                        ApiError::BadRequest(
                            "\"vector_weight\" must be a number".to_string(),
                        )
                    })
                })
                .transpose()?
                .unwrap_or(0.5);
            let text_weight = map
                .get("text_weight")
                .map(|v| {
                    v.as_f64().ok_or_else(|| {
                        ApiError::BadRequest("\"text_weight\" must be a number".to_string())
                    })
                })
                .transpose()?
                .unwrap_or(0.5);
            Ok(HybridMethod::Weighted {
                vector_weight,
                text_weight,
            })
        }
        other => Err(ApiError::BadRequest(format!(
            "unknown hybrid method \"{other}\" (expected rrf or weighted)"
        ))),
    }
}

fn handle_search_indexes<W: Write>(stream: &mut W, server: &Server) {
    let result = (|| -> Result<Json, ApiError> {
        let env = open_search_env(server)?;
        let mut names = Vec::new();
        for name in env.list_files() {
            if let Some(rest) = name.strip_prefix("search_") {
                if let Some(index_name) = rest.strip_suffix(".snap") {
                    if validate_index_name(index_name).is_ok() {
                        names.push(index_name.to_string());
                    }
                }
            }
        }
        names.sort();
        let mut response = BTreeMap::new();
        response.insert(
            "indexes".to_string(),
            Json::Arr(names.into_iter().map(Json::Str).collect()),
        );
        Ok(Json::Obj(response))
    })();
    match result {
        Ok(value) => respond_json(stream, value),
        Err(err) => respond_api_error(stream, err),
    }
}

fn handle_health<W: Write>(stream: &mut W, server: &Server) {
    let _ = try_recover_mirror(server);
    let seq = server
        .authority
        .lock()
        .map(|auth| auth.seq())
        .unwrap_or(0);
    if let Some(err) = server.mirror_degraded() {
        let mut map = BTreeMap::new();
        map.insert("ok".to_string(), Json::Bool(false));
        map.insert("seq".to_string(), Json::Int(seq as i64));
        map.insert("error".to_string(), Json::Str(format!("sync mirror degraded: {err}")));
        let body = Json::Obj(map).render();
        respond(
            stream,
            "503 Service Unavailable",
            "application/json",
            body.as_bytes(),
            &[],
        );
        return;
    }
    let body = format!("{{\"ok\":true,\"seq\":{seq}}}");
    respond(stream, "200 OK", "application/json", body.as_bytes(), &[]);
}

fn handle_static<W: Write>(stream: &mut W, root: &Path, url_path: &str) {
    let decoded = percent_decode(url_path);
    let mut relative = decoded.trim_start_matches('/').to_string();
    if relative.is_empty() || relative.ends_with('/') {
        relative.push_str("index.html");
    }
    let mut path = root.to_path_buf();
    for segment in relative.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." || segment.contains('\\') {
            respond(stream, "400 Bad Request", "text/plain", b"bad path", &[]);
            return;
        }
        path.push(segment);
    }
    let Ok(root_canon) = fs::canonicalize(root) else {
        respond(stream, "404 Not Found", "text/plain", b"not found", &[]);
        return;
    };
    let Ok(resolved) = fs::canonicalize(&path) else {
        respond(stream, "404 Not Found", "text/plain", b"not found", &[]);
        return;
    };
    // Reject symlinks or other resolution escapes outside the static root.
    if !resolved.starts_with(&root_canon) || !resolved.is_file() {
        respond(stream, "404 Not Found", "text/plain", b"not found", &[]);
        return;
    }
    match fs::read(&resolved) {
        Ok(bytes) => {
            let content_type = content_type_for(&resolved);
            respond(stream, "200 OK", content_type, &bytes, &[]);
        }
        Err(_) => respond(stream, "404 Not Found", "text/plain", b"not found", &[]),
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        _ => "application/octet-stream",
    }
}

fn respond<W: Write>(
    stream: &mut W,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra_headers: &[(&str, &str)],
) {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: content-type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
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

    #[test]
    fn frame_batch_roundtrip_and_errors() {
        let batch = encode_batch(&[b"hello".to_vec(), vec![0, 1, 2, 255]]);
        assert_eq!(
            decode_batch(&batch).unwrap(),
            vec![b"hello".to_vec(), vec![0, 1, 2, 255]]
        );
        assert!(decode_batch(&[1, 2]).is_err());
        assert!(decode_batch(&[5, 0, 0, 0, 1]).is_err());
        assert!(decode_batch(&[]).unwrap().is_empty());
    }

    #[test]
    fn chunked_endpoint_streams_partial_and_reassembles() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_chunk_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = ServerEnv::open(&dir, None, CryptoAlgorithm::XChaCha20Poly1305).unwrap();
        let authority = SyncAuthority::open(&mut env, "chunk_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
            data_dir: dir.clone(),
            search_lock: Mutex::new(()),
            shutdown: Arc::new(AtomicBool::new(false)),
            active: Mutex::new(0),
            active_cv: Condvar::new(),
            tls: RwLock::new(None),
            auth_limiter: Arc::new(SyncAuthLimiter::new(0, 60, 20)),
            mirror_sync_lock: Mutex::new(()),
            auth_hash: None,
            data_key: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            mirror: None,
            mirror_error: Mutex::new(None),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                if let Ok(stream) = stream {
                    let srv = Arc::clone(&srv);
                    thread::spawn(move || handle_connection(stream, srv));
                }
            }
        });
        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let chunks = axion_sync::encode_chunked_pokes(42, &wire, 3).unwrap();
        assert!(chunks.len() > 2);
        let post = |body: &[u8]| -> (String, Vec<u8>) {
            let mut stream = TcpStream::connect(addr).unwrap();
            let req = format!(
                "POST /sync/chunked HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            stream.write_all(req.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
            let mut response = Vec::new();
            stream.read_to_end(&mut response).unwrap();
            let text = String::from_utf8_lossy(&response).into_owned();
            let split = response
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .unwrap()
                + 4;
            (text[..split].to_string(), response[split..].to_vec())
        };
        let first = encode_batch(&chunks[..2]);
        let (headers, body) = post(&first);
        assert!(headers.starts_with("HTTP/1.1 202 Accepted"), "{headers}");
        assert!(body.is_empty());

        let rest = encode_batch(&chunks[2..]);
        let (headers, body) = post(&rest);
        assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
        let replies = decode_batch(&body).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(handle);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn websocket_transport_streams_sync_batches() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_ws_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = ServerEnv::open(&dir, None, CryptoAlgorithm::XChaCha20Poly1305).unwrap();
        let authority = SyncAuthority::open(&mut env, "ws_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
            data_dir: dir.clone(),
            search_lock: Mutex::new(()),
            shutdown: Arc::new(AtomicBool::new(false)),
            active: Mutex::new(0),
            active_cv: Condvar::new(),
            tls: RwLock::new(None),
            auth_limiter: Arc::new(SyncAuthLimiter::new(0, 60, 20)),
            mirror_sync_lock: Mutex::new(()),
            auth_hash: None,
            data_key: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            mirror: None,
            mirror_error: Mutex::new(None),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                handle_connection(stream, srv);
            }
        });
        let mut stream = TcpStream::connect(addr).unwrap();
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let request = format!(
            "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut response_buf = [0u8; 512];
        let n = stream.read(&mut response_buf).unwrap();
        let response = String::from_utf8_lossy(&response_buf[..n]);
        assert!(response.contains("101 Switching Protocols"), "{response}");
        assert!(response.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), "{response}");

        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let body = encode_batch(&[wire]);
        let mask = [1u8, 2, 3, 4];
        let mut frame = vec![0x82];
        assert!(body.len() < 126);
        frame.push(0x80 | body.len() as u8);
        frame.extend_from_slice(&mask);
        for (i, byte) in body.iter().enumerate() {
            frame.push(byte ^ mask[i % 4]);
        }
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();

        let mut hdr = [0u8; 2];
        stream.read_exact(&mut hdr).unwrap();
        assert_eq!(hdr[0], 0x82);
        let mut len = (hdr[1] & 0x7F) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).unwrap();
            len = u16::from_be_bytes(ext) as usize;
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).unwrap();
        let replies = decode_batch(&payload).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(stream);
        let _ = handle.join();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sse_endpoint_streams_sync_reply_events() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_sse_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut env = ServerEnv::open(&dir, None, CryptoAlgorithm::XChaCha20Poly1305).unwrap();
        let authority = SyncAuthority::open(&mut env, "sse_auth").unwrap();
        let server = Arc::new(Server {
            authority: Arc::new(Mutex::new(authority)),
            chunks: Mutex::new(ChunkAssembler::new()),
            sse_subscribers: Mutex::new(Vec::new()),
            static_root: PathBuf::from("."),
            data_dir: dir.clone(),
            search_lock: Mutex::new(()),
            shutdown: Arc::new(AtomicBool::new(false)),
            active: Mutex::new(0),
            active_cv: Condvar::new(),
            tls: RwLock::new(None),
            auth_limiter: Arc::new(SyncAuthLimiter::new(0, 60, 20)),
            mirror_sync_lock: Mutex::new(()),
            auth_hash: None,
            data_key: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            mirror: None,
            mirror_error: Mutex::new(None),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                if let Ok(stream) = stream {
                    let srv = Arc::clone(&srv);
                    thread::spawn(move || handle_connection(stream, srv));
                }
            }
        });
        let mut sse = TcpStream::connect(addr).unwrap();
        sse.write_all(b"GET /sync/sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut headers = Vec::new();
        let mut byte = [0u8; 1];
        while !headers.ends_with(b"\r\n\r\n") {
            sse.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&headers).contains("text/event-stream"));

        let wire = axion_sync::encode_message(&axion_sync::SyncMessage::GetPolicies);
        let body = encode_batch(&[wire]);
        let mut client = TcpStream::connect(addr).unwrap();
        let req = format!(
            "POST /sync HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).unwrap();
        client.write_all(&body).unwrap();
        let mut post_reply = Vec::new();
        client.read_to_end(&mut post_reply).unwrap();
        assert!(String::from_utf8_lossy(&post_reply).starts_with("HTTP/1.1 200 OK"));

        let mut sse_buf = [0u8; 4096];
        let n = sse.read(&mut sse_buf).unwrap();
        let event = String::from_utf8_lossy(&sse_buf[..n]).into_owned();
        assert!(event.contains("event: sync\ndata: "), "{event}");
        let hex = event
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let decoded: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let replies = decode_batch(&decoded).unwrap();
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        drop(sse);
        drop(client);
        let _ = handle.join();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn percent_decode_and_static_path_checks() {
        assert_eq!(percent_decode("/a%20b/c.js"), "/a b/c.js");
        assert_eq!(percent_decode("/bad%2"), "/bad%2");

        let base = std::env::temp_dir().join(format!(
            "axion_sync_static_sec_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        let root = base.join("root");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("ok.txt"), b"inside").unwrap();
        fs::write(base.join("outside.txt"), b"secret").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(base.join("outside.txt"), root.join("link.txt")).unwrap();

        let read_static = |url: &str| -> (String, Vec<u8>) {
            let server = Arc::new(Server {
                authority: Arc::new(Mutex::new({
                    let mut env = ServerEnv::open(
                        &base.join("data"),
                        None,
                        CryptoAlgorithm::XChaCha20Poly1305,
                    )
                    .unwrap();
                    SyncAuthority::open(&mut env, "static_auth").unwrap()
                })),
                chunks: Mutex::new(ChunkAssembler::new()),
                sse_subscribers: Mutex::new(Vec::new()),
                static_root: root.clone(),
                data_dir: base.join("data"),
                search_lock: Mutex::new(()),
                shutdown: Arc::new(AtomicBool::new(false)),
                active: Mutex::new(0),
                active_cv: Condvar::new(),
                tls: RwLock::new(None),
            auth_limiter: Arc::new(SyncAuthLimiter::new(0, 60, 20)),
            mirror_sync_lock: Mutex::new(()),
                auth_hash: None,
                data_key: None,
                data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
                mirror: None,
                mirror_error: Mutex::new(None),
            });
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = Arc::clone(&server);
            let handle = thread::spawn(move || {
                if let Ok((stream, _)) = listener.accept() {
                    handle_connection(stream, srv);
                }
            });
            let mut stream = TcpStream::connect(addr).unwrap();
            let req = format!("GET {url} HTTP/1.1\r\nHost: localhost\r\n\r\n");
            stream.write_all(req.as_bytes()).unwrap();
            let mut response = Vec::new();
            stream.read_to_end(&mut response).unwrap();
            handle.join().unwrap();
            let text = String::from_utf8_lossy(&response).into_owned();
            let split = response
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .unwrap()
                + 4;
            (text[..split].to_string(), response[split..].to_vec())
        };
        let (head, body) = read_static("/ok.txt");
        assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
        assert_eq!(body, b"inside");
        let (head, body) = read_static("/../outside.txt");
        assert!(head.starts_with("HTTP/1.1 400 Bad Request"), "{head}");
        assert!(body != b"secret");
        #[cfg(unix)]
        {
            let (head, body) = read_static("/link.txt");
            assert!(head.starts_with("HTTP/1.1 404 Not Found"), "{head}");
            assert!(body != b"secret");
        }
        let _ = fs::remove_dir_all(&base);
    }

    fn library_config(_tag: &str, dir: &Path) -> SyncServerConfig {
        SyncServerConfig {
            addr: "127.0.0.1:0".to_string(),
            data_dir: dir.join("data"),
            static_root: dir.to_path_buf(),
            ..SyncServerConfig::default()
        }
    }

    fn http_exchange(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (String, Vec<u8>) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(req.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        let split = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap()
            + 4;
        (
            String::from_utf8_lossy(&response[..split]).into_owned(),
            response[split..].to_vec(),
        )
    }

    #[test]
    fn library_bind_serves_health_sync_and_stops() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_lib_bind_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut server = SyncServer::bind(library_config("bind", &dir)).unwrap();
        let addr = server.local_addr();
        assert!(addr.port() != 0);
        assert!(server.is_ready());
        let flag = server.shutdown_flag();
        assert!(!flag.load(Ordering::SeqCst));

        let (head, body) = http_exchange(addr, "GET", "/health", &[]);
        assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
        assert_eq!(body, br#"{"ok":true,"seq":0}"#);

        let wire = encode_message(&axion_sync::SyncMessage::GetPolicies);
        let (head, body) = http_exchange(addr, "POST", "/sync", &encode_batch(&[wire]));
        assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
        let replies = decode_batch(&body).unwrap();
        assert_eq!(replies.len(), 1);
        assert!(matches!(
            decode_message(&replies[0]).unwrap(),
            axion_sync::SyncMessage::Policies { .. }
        ));
        assert!(dir.join("data").exists());

        server.stop().unwrap();
        assert!(!server.is_ready());
        assert!(flag.load(Ordering::SeqCst));
        server.stop().unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while TcpStream::connect(addr).is_ok() {
            assert!(Instant::now() < deadline, "listener did not stop");
            thread::sleep(Duration::from_millis(5));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn library_shared_shutdown_flag_stops_accept_and_sse() {
        let dir = std::env::temp_dir().join(format!(
            "axion_sync_server_lib_shared_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut server =
            SyncServer::bind_shared(library_config("shared", &dir), Arc::clone(&shutdown)).unwrap();
        let addr = server.local_addr();

        let mut sse = TcpStream::connect(addr).unwrap();
        sse.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        sse.write_all(b"GET /sync/sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut headers = Vec::new();
        let mut byte = [0u8; 1];
        while !headers.ends_with(b"\r\n\r\n") {
            sse.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&headers).contains("text/event-stream"));

        shutdown.store(true, Ordering::SeqCst);
        let mut rest = Vec::new();
        sse.read_to_end(&mut rest).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while TcpStream::connect(addr).is_ok() {
            assert!(Instant::now() < deadline, "shared shutdown did not stop listener");
            thread::sleep(Duration::from_millis(5));
        }
        server.stop().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
}
