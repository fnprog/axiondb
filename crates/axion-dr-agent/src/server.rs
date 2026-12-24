//! Read-only backup-repository primary service over authenticated framed TCP.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_hal::{crc32c, Crc32c};
use rustls::ServerConfig;

use crate::tls::{accept_tls, build_server_config, plain_server, ServerStream};
use crate::{
    constant_time_eq, default_fence_path, encode_error, manifest_file_name, parse_manifest_id,
    put_str, put_u16, put_u32, put_u64, read_fence, read_frame, valid_blob_name, write_fence,
    write_frame, AgentError, Cursor, FenceRecord, LeaseLock, PrimaryTlsConfig, DEFAULT_EPOCH,
    ERR_BAD_MAGIC, ERR_BAD_REQUEST, ERR_BUSY, ERR_FENCED, ERR_INTERNAL, ERR_NOT_FOUND,
    ERR_TOO_LARGE, ERR_UNAUTHORIZED, ERR_VERSION, MAX_CHUNK_LEN, MAX_FRAME_LEN, MAX_MANIFEST_BYTES,
    MAX_MANIFEST_COUNT, MAX_TOKEN_LEN, MSG_BLOB_START, MSG_CHUNK, MSG_END, MSG_ERROR, MSG_GET_BLOB,
    MSG_GET_MANIFEST, MSG_HEALTH, MSG_HEALTH_OK, MSG_HELLO, MSG_HELLO_OK, MSG_LIST_MANIFESTS,
    MSG_LIST_MANIFESTS_OK, MSG_MANIFEST_START, PROTOCOL_VERSION,
};

#[derive(Clone)]
pub struct PrimaryConfig {
    pub repo_dir: PathBuf,
    pub listen: String,
    pub token: String,
    pub max_clients: usize,
    pub io_timeout: Duration,
    pub max_manifest_bytes: u64,
    pub tls: Option<PrimaryTlsConfig>,
    pub fence_file: Option<PathBuf>,
    pub lease_file: Option<PathBuf>,
}

impl std::fmt::Debug for PrimaryConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrimaryConfig")
            .field("repo_dir", &self.repo_dir)
            .field("listen", &self.listen)
            .field("token", &"<redacted>")
            .field("max_clients", &self.max_clients)
            .field("io_timeout", &self.io_timeout)
            .field("max_manifest_bytes", &self.max_manifest_bytes)
            .field("tls", &self.tls)
            .field("fence_file", &self.fence_file)
            .field("lease_file", &self.lease_file)
            .finish()
    }
}

impl PrimaryConfig {
    pub fn new(
        repo_dir: impl Into<PathBuf>,
        listen: impl Into<String>,
        token: impl Into<String>,
    ) -> Self {
        Self {
            repo_dir: repo_dir.into(),
            listen: listen.into(),
            token: token.into(),
            max_clients: 16,
            io_timeout: Duration::from_secs(30),
            max_manifest_bytes: MAX_MANIFEST_BYTES,
            tls: None,
            fence_file: None,
            lease_file: None,
        }
    }
}

#[derive(Clone, Copy)]
struct FenceState {
    epoch: u64,
    fenced: bool,
}

struct ServerState {
    repo_dir: PathBuf,
    token: String,
    max_manifest_bytes: u64,
    io_timeout: Duration,
    started: Instant,
    tls: Option<Arc<ServerConfig>>,
    fence_path: PathBuf,
    fence: Mutex<FenceState>,
}

impl ServerState {
    fn current_fence(&self) -> FenceState {
        let mut f = self.fence.lock().unwrap();
        match read_fence(&self.fence_path) {
            Ok(Some(rec)) => {
                if rec.promoted || rec.epoch > f.epoch {
                    f.fenced = true;
                    if rec.epoch > f.epoch {
                        f.epoch = rec.epoch;
                        if !rec.promoted {
                            let persisted = FenceRecord {
                                epoch: f.epoch,
                                promoted: true,
                            };
                            if let Err(err) = write_fence(&self.fence_path, &persisted) {
                                eprintln!(
                                    "axion-dr-agent primary: failed to persist fence file {}: {err}",
                                    self.fence_path.display()
                                );
                            }
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(_) => f.fenced = true,
        }
        *f
    }

    fn fence_by_epoch(&self, client_epoch: u64) {
        let mut f = self.fence.lock().unwrap();
        let new_epoch = f.epoch.max(client_epoch);
        f.epoch = new_epoch;
        f.fenced = true;
        let rec = FenceRecord {
            epoch: new_epoch,
            promoted: true,
        };
        if let Err(err) = write_fence(&self.fence_path, &rec) {
            eprintln!(
                "axion-dr-agent primary: failed to persist fence file {}: {err}",
                self.fence_path.display()
            );
        }
    }
}

struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct PrimaryServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    active: Arc<AtomicUsize>,
    epoch: u64,
    _lease: Option<LeaseLock>,
}

impl PrimaryServer {
    pub fn start(config: PrimaryConfig) -> Result<Self, AgentError> {
        if config.token.is_empty() {
            return Err(AgentError::InvalidArgument(
                "primary --token must not be empty".to_string(),
            ));
        }
        if config.token.len() > MAX_TOKEN_LEN {
            return Err(AgentError::InvalidArgument(format!(
                "token exceeds {MAX_TOKEN_LEN} bytes"
            )));
        }
        if config.max_clients == 0 {
            return Err(AgentError::InvalidArgument(
                "--max-clients must be >= 1".to_string(),
            ));
        }
        if config.io_timeout.is_zero() {
            return Err(AgentError::InvalidArgument(
                "io timeout must be > 0".to_string(),
            ));
        }
        if config.max_manifest_bytes == 0 || config.max_manifest_bytes > MAX_MANIFEST_BYTES {
            return Err(AgentError::InvalidArgument(format!(
                "max manifest bytes must be in 1..={MAX_MANIFEST_BYTES}"
            )));
        }
        fs::create_dir_all(&config.repo_dir)?;
        if !fs::metadata(&config.repo_dir)?.is_dir() {
            return Err(AgentError::InvalidArgument(format!(
                "repository {} is not a directory",
                config.repo_dir.display()
            )));
        }
        let tls = match &config.tls {
            Some(settings) => Some(build_server_config(settings)?),
            None => None,
        };
        let fence_path = config
            .fence_file
            .clone()
            .unwrap_or_else(|| default_fence_path(&config.repo_dir));
        let epoch = match read_fence(&fence_path)? {
            Some(rec) if rec.promoted => {
                return Err(AgentError::Conflict(format!(
                    "primary repository is fenced/promoted at epoch {} ({}); refusing to serve",
                    rec.epoch,
                    fence_path.display()
                )))
            }
            Some(rec) => rec.epoch.max(DEFAULT_EPOCH),
            None => {
                let rec = FenceRecord {
                    epoch: DEFAULT_EPOCH,
                    promoted: false,
                };
                write_fence(&fence_path, &rec)?;
                DEFAULT_EPOCH
            }
        };
        let lease = match &config.lease_file {
            Some(path) => Some(LeaseLock::acquire(path)?),
            None => None,
        };
        let listener = TcpListener::bind(&config.listen)?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let state = Arc::new(ServerState {
            repo_dir: config.repo_dir,
            token: config.token,
            max_manifest_bytes: config.max_manifest_bytes,
            io_timeout: config.io_timeout,
            started: Instant::now(),
            tls,
            fence_path,
            fence: Mutex::new(FenceState {
                epoch,
                fenced: false,
            }),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let max_clients = config.max_clients;
        let shutdown_thread = Arc::clone(&shutdown);
        let active_thread = Arc::clone(&active);
        let accept_thread = thread::spawn(move || {
            accept_loop(listener, state, max_clients, shutdown_thread, active_thread);
        });
        Ok(Self {
            addr,
            shutdown,
            accept_thread: Some(accept_thread),
            active,
            epoch,
            _lease: lease,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn active_clients(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for PrimaryServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn accept_loop(
    listener: TcpListener,
    state: Arc<ServerState>,
    max_clients: usize,
    shutdown: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _peer)) => {
                let _ = stream.set_nonblocking(false);
                if active.load(Ordering::SeqCst) >= max_clients {
                    if state.tls.is_none() {
                        let mut stream = stream;
                        let _ = stream.set_write_timeout(Some(state.io_timeout));
                        let _ = write_frame(
                            &mut stream,
                            MSG_ERROR,
                            &encode_error(ERR_BUSY, "too many clients"),
                        );
                    }
                    continue;
                }
                active.fetch_add(1, Ordering::SeqCst);
                let guard = ActiveGuard(Arc::clone(&active));
                let state = Arc::clone(&state);
                thread::spawn(move || {
                    let _guard = guard;
                    let _ = stream.set_read_timeout(Some(state.io_timeout));
                    let _ = stream.set_write_timeout(Some(state.io_timeout));
                    let mut stream = match state.tls.as_ref() {
                        Some(tls) => match accept_tls(stream, Arc::clone(tls)) {
                            Ok(stream) => stream,
                            Err(_) => return,
                        },
                        None => plain_server(stream),
                    };
                    let _ = handle_connection(&mut stream, state);
                });
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn handle_connection(stream: &mut ServerStream, state: Arc<ServerState>) -> Result<(), AgentError> {
    // Handshake must be the first frame and must arrive before the read timeout.
    let hello = match read_frame(stream) {
        Ok((MSG_HELLO, payload)) => payload,
        Ok(_) => {
            let _ = send_error(stream, ERR_BAD_REQUEST, "expected hello");
            return Ok(());
        }
        Err(err) => {
            let _ = send_error(stream, ERR_BAD_REQUEST, &format!("bad hello: {err}"));
            return Err(err);
        }
    };
    let mut c = Cursor::new(&hello);
    let magic = c.raw(4)?;
    if magic != b"AXDR" {
        let _ = send_error(stream, ERR_BAD_MAGIC, "bad protocol magic");
        return Ok(());
    }
    let version = c.u16()?;
    if version != PROTOCOL_VERSION {
        let _ = send_error(
            stream,
            ERR_VERSION,
            &format!("unsupported protocol version {version}"),
        );
        return Ok(());
    }
    let token = c.bytes(MAX_TOKEN_LEN)?;
    let client_epoch = c.u64()?;
    c.finish()?;
    if !constant_time_eq(&token, state.token.as_bytes()) {
        let _ = send_error(stream, ERR_UNAUTHORIZED, "invalid token");
        return Ok(());
    }
    let current = state.current_fence();
    if client_epoch > current.epoch {
        state.fence_by_epoch(client_epoch);
        let _ = send_error(
            stream,
            ERR_FENCED,
            &format!("primary fenced by higher epoch {client_epoch}"),
        );
        return Ok(());
    }
    if current.fenced {
        let _ = send_error(
            stream,
            ERR_FENCED,
            &format!("primary fenced at epoch {}", current.epoch),
        );
        return Ok(());
    }
    {
        let mut out = Vec::new();
        put_u16(&mut out, PROTOCOL_VERSION);
        put_u32(&mut out, MAX_CHUNK_LEN as u32);
        put_u64(&mut out, state.max_manifest_bytes);
        put_u64(&mut out, current.epoch);
        write_frame(stream, MSG_HELLO_OK, &out)?;
    }

    loop {
        let current = state.current_fence();
        if current.fenced {
            let _ = send_error(
                stream,
                ERR_FENCED,
                &format!("primary fenced at epoch {}", current.epoch),
            );
            return Ok(());
        }
        let (msg_type, payload) = match read_frame(stream) {
            Ok(frame) => frame,
            Err(err) => {
                if !is_normal_disconnect(&err) {
                    let _ = send_error(stream, ERR_BAD_REQUEST, &format!("bad frame: {err}"));
                }
                return Ok(());
            }
        };
        match msg_type {
            MSG_HEALTH => {
                if Cursor::new(&payload).finish().is_err() {
                    let _ = send_error(stream, ERR_BAD_REQUEST, "health payload must be empty");
                    continue;
                }
                let mut out = Vec::new();
                put_u16(&mut out, PROTOCOL_VERSION);
                out.push(1); // read-only
                put_str(&mut out, env!("CARGO_PKG_VERSION"))?;
                put_u64(&mut out, state.started.elapsed().as_secs());
                put_u64(&mut out, current.epoch);
                write_frame(stream, MSG_HEALTH_OK, &out)?;
            }
            MSG_LIST_MANIFESTS => {
                if Cursor::new(&payload).finish().is_err() {
                    let _ = send_error(
                        stream,
                        ERR_BAD_REQUEST,
                        "list manifests payload must be empty",
                    );
                    continue;
                }
                match list_manifests(&state) {
                    Ok(out) => {
                        if out.len() + 1 > MAX_FRAME_LEN {
                            let _ = send_error(
                                stream,
                                ERR_TOO_LARGE,
                                "manifest list exceeds frame limit",
                            );
                        } else {
                            write_frame(stream, MSG_LIST_MANIFESTS_OK, &out)?;
                        }
                    }
                    Err(err) => {
                        let _ = send_error_to_stream(stream, err);
                    }
                }
            }
            MSG_GET_MANIFEST => {
                let mut c = Cursor::new(&payload);
                let Ok(id) = c.u64() else {
                    let _ = send_error(stream, ERR_BAD_REQUEST, "bad manifest id");
                    continue;
                };
                if c.finish().is_err() {
                    let _ = send_error(stream, ERR_BAD_REQUEST, "trailing manifest request");
                    continue;
                }
                if let Err(err) = send_manifest(stream, &state, id) {
                    let _ = send_error_to_stream(stream, err);
                }
            }
            MSG_GET_BLOB => {
                let mut c = Cursor::new(&payload);
                let Ok(name) = c.string(128) else {
                    let _ = send_error(stream, ERR_BAD_REQUEST, "bad blob name");
                    continue;
                };
                if c.finish().is_err() || !valid_blob_name(&name) {
                    let _ = send_error(stream, ERR_BAD_REQUEST, "invalid blob name");
                    continue;
                }
                if let Err(err) = send_blob(stream, &state, &name) {
                    let _ = send_error_to_stream(stream, err);
                }
            }
            _ => {
                let _ = send_error(
                    stream,
                    ERR_BAD_REQUEST,
                    "unsupported request (primary is read-only)",
                );
            }
        }
    }
}

fn is_normal_disconnect(err: &AgentError) -> bool {
    match err {
        AgentError::Io(io) => matches!(
            io.kind(),
            std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::WouldBlock
        ),
        _ => false,
    }
}

enum ServerOpError {
    NotFound(String),
    TooLarge(String),
    Internal(String),
}

fn send_error_to_stream(stream: &mut ServerStream, err: ServerOpError) -> Result<(), AgentError> {
    match err {
        ServerOpError::NotFound(msg) => send_error(stream, ERR_NOT_FOUND, &msg),
        ServerOpError::TooLarge(msg) => send_error(stream, ERR_TOO_LARGE, &msg),
        ServerOpError::Internal(msg) => send_error(stream, ERR_INTERNAL, &msg),
    }
}

fn send_error(stream: &mut ServerStream, code: u16, msg: &str) -> Result<(), AgentError> {
    write_frame(stream, MSG_ERROR, &encode_error(code, msg))
}

fn list_manifests(state: &ServerState) -> Result<Vec<u8>, ServerOpError> {
    let dir = state.repo_dir.join("manifests");
    let mut entries = Vec::new();
    match fs::read_dir(&dir) {
        Ok(read_dir) => {
            for entry in read_dir {
                let entry = entry.map_err(|e| ServerOpError::Internal(e.to_string()))?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let Some(id) = parse_manifest_id(name) else {
                    continue;
                };
                let meta = match fs::metadata(entry.path()) {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(ServerOpError::Internal(err.to_string())),
                };
                if !meta.is_file() {
                    continue;
                }
                if meta.len() > state.max_manifest_bytes {
                    return Err(ServerOpError::TooLarge(format!(
                        "manifest {name} exceeds max manifest size"
                    )));
                }
                let bytes = match fs::read(entry.path()) {
                    Ok(bytes) => bytes,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(ServerOpError::Internal(err.to_string())),
                };
                if bytes.len() as u64 > state.max_manifest_bytes {
                    return Err(ServerOpError::TooLarge(format!(
                        "manifest {name} exceeds max manifest size"
                    )));
                }
                entries.push((id, bytes.len() as u64, crc32c(&bytes)));
                if entries.len() > MAX_MANIFEST_COUNT {
                    return Err(ServerOpError::TooLarge("too many manifests".to_string()));
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(ServerOpError::Internal(err.to_string())),
    }
    entries.sort_by_key(|(id, _, _)| *id);
    if entries.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(ServerOpError::Internal(
            "duplicate manifest ids in repository".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(4 + entries.len() * 20);
    put_u32(&mut out, entries.len() as u32);
    for (id, size, crc) in entries {
        put_u64(&mut out, id);
        put_u64(&mut out, size);
        put_u32(&mut out, crc);
    }
    Ok(out)
}

fn send_manifest(
    stream: &mut ServerStream,
    state: &ServerState,
    id: u64,
) -> Result<(), ServerOpError> {
    if id == 0 {
        return Err(ServerOpError::NotFound("manifest id 0".to_string()));
    }
    let path = state
        .repo_dir
        .join("manifests")
        .join(manifest_file_name(id));
    let meta = match fs::metadata(&path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(ServerOpError::NotFound(format!("manifest {id}")));
        }
        Err(err) => return Err(ServerOpError::Internal(err.to_string())),
    };
    if !meta.is_file() {
        return Err(ServerOpError::NotFound(format!("manifest {id}")));
    }
    if meta.len() > state.max_manifest_bytes {
        return Err(ServerOpError::TooLarge(format!(
            "manifest {id} exceeds max manifest size"
        )));
    }
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(ServerOpError::NotFound(format!("manifest {id}")));
        }
        Err(err) => return Err(ServerOpError::Internal(err.to_string())),
    };
    let crc = crc32c(&bytes);
    let mut start = Vec::new();
    put_u64(&mut start, bytes.len() as u64);
    put_u32(&mut start, crc);
    write_frame(stream, MSG_MANIFEST_START, &start)
        .map_err(|e| ServerOpError::Internal(e.to_string()))?;
    for chunk in bytes.chunks(MAX_CHUNK_LEN) {
        write_frame(stream, MSG_CHUNK, chunk)
            .map_err(|e| ServerOpError::Internal(e.to_string()))?;
    }
    write_frame(stream, MSG_END, &[]).map_err(|e| ServerOpError::Internal(e.to_string()))?;
    Ok(())
}

fn send_blob(
    stream: &mut ServerStream,
    state: &ServerState,
    name: &str,
) -> Result<(), ServerOpError> {
    let path = state.repo_dir.join("blobs").join(name);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(ServerOpError::NotFound(format!("blob {name}")));
        }
        Err(err) => return Err(ServerOpError::Internal(err.to_string())),
    };
    let meta = file
        .metadata()
        .map_err(|e| ServerOpError::Internal(e.to_string()))?;
    if !meta.is_file() {
        return Err(ServerOpError::NotFound(format!("blob {name}")));
    }
    // Content-addressed blobs are immutable; hash the opened handle, then stream it.
    let mut buf = vec![0u8; MAX_CHUNK_LEN];
    let mut hasher = Crc32c::new();
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| ServerOpError::Internal(e.to_string()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let crc = hasher.finalize();
    file.seek(SeekFrom::Start(0))
        .map_err(|e| ServerOpError::Internal(e.to_string()))?;
    let mut start = Vec::new();
    put_u64(&mut start, total);
    put_u32(&mut start, crc);
    write_frame(stream, MSG_BLOB_START, &start)
        .map_err(|e| ServerOpError::Internal(e.to_string()))?;
    let mut sent = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| ServerOpError::Internal(e.to_string()))?;
        if n == 0 {
            break;
        }
        write_frame(stream, MSG_CHUNK, &buf[..n])
            .map_err(|e| ServerOpError::Internal(e.to_string()))?;
        sent += n as u64;
    }
    if sent != total {
        return Err(ServerOpError::Internal(format!(
            "blob {name} changed size while streaming"
        )));
    }
    write_frame(stream, MSG_END, &[]).map_err(|e| ServerOpError::Internal(e.to_string()))?;
    Ok(())
}
