//! Bounded synchronous shard replication over framed TCP.
//!
//! A primary [`SqlShardCluster`](crate::SqlShardCluster) can attach a
//! [`ShardReplication`] sink. After each mutation it captures exact WAL frames
//! from every shard `TableEngine`, ships them synchronously to the configured
//! replicas, and only then returns success. Replicas run an owned
//! `TableEngine<OsEnv>` (<data_dir>, prefix `axion_shard_replica`), apply raw
//! WAL frames idempotently, verify LSN continuity, and bootstrap from an
//! exported CRC32C snapshot when they are behind. A majority of the configured
//! replicas (counted together with the primary: `(n + 1) / 2` replica acks for
//! `n` replicas) must acknowledge before the SQL result is returned.
//!
//! Bounded limits (documented in `docs/facade.md`): replicas are synchronous
//! durability/failover copies promoted by pointing a new primary's shard dirs
//! at replica data dirs while the replica is stopped; replicas do not serve SQL
//! reads in this mode, and replication failure fails closed after the local
//! engine may already have applied the mutation (operator repair / snapshot
//! catch-up is required). The wire protocol has an optional shared token and
//! rejects non-loopback addrs without a token. With the optional `tls` feature,
//! configuring a rustls config makes the replica listener and replicator
//! transport TLS-only (no plaintext fallback).

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_storage::{StorageEngine, WalFrame};
#[cfg(feature = "tls")]
use rustls::{ClientConfig, ServerConfig};

#[cfg(feature = "tls")]
use crate::stream::server_name_for;
use crate::stream::Stream;

const MAGIC: &[u8; 4] = b"AXSR";
const VERSION: u8 = 1;
const MAX_BODY: usize = 32 * 1024 * 1024;
const MAX_TOKEN: usize = 512;
const TAG_FRAMES: u8 = 1;
const TAG_SNAPSHOT: u8 = 2;
const TAG_STATUS: u8 = 3;
const REPLY_ACK: u8 = 0;
const REPLY_NEED_SNAPSHOT: u8 = 1;
const REPLY_ERROR: u8 = 2;

/// Shard replication sink invoked synchronously after mutations.
pub trait ShardReplication: Send + Sync {
    /// Replicate captured WAL `frames` for `shard`. `snapshot` can be called to
    /// export a full CRC32C snapshot `(lsn, bytes)` when a replica is behind.
    fn replicate_frames(
        &self,
        shard: usize,
        frames: &[WalFrame],
        snapshot: &mut dyn FnMut() -> Result<(u64, Vec<u8>), String>,
    ) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardReplicaStatus {
    pub shard_index: usize,
    pub latest_lsn: u64,
    pub state_checksum: u64,
}

#[derive(Clone)]
pub struct ShardReplicaConfig {
    pub shard_index: usize,
    pub listen_addr: String,
    pub data_dir: PathBuf,
    pub token: Option<String>,
    /// Optional rustls server identity; when set the listener is TLS-only.
    #[cfg(feature = "tls")]
    pub tls_server: Option<Arc<ServerConfig>>,
}

impl std::fmt::Debug for ShardReplicaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardReplicaConfig")
            .field("shard_index", &self.shard_index)
            .field("listen_addr", &self.listen_addr)
            .field("data_dir", &self.data_dir)
            .field("token_configured", &self.token.is_some())
            .field("tls_configured", &self.tls_configured())
            .finish()
    }
}

impl ShardReplicaConfig {
    fn tls_configured(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            self.tls_server.is_some()
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }
}

impl ShardReplicaConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.listen_addr.trim().is_empty() {
            return Err("shard replica listen_addr must not be empty".to_string());
        }
        if self.data_dir.as_os_str().is_empty() {
            return Err("shard replica data_dir must not be empty".to_string());
        }
        if let Some(token) = &self.token {
            if token.is_empty() || token.len() > MAX_TOKEN {
                return Err(format!("shard replica token must be 1..={MAX_TOKEN} bytes"));
            }
        }
        if !is_loopback_addr(&self.listen_addr) && self.token.is_none() {
            return Err(format!(
                "refusing non-loopback shard replica listener {} without a token (no TLS)",
                self.listen_addr
            ));
        }
        Ok(())
    }
}

fn is_loopback_addr(addr: &str) -> bool {
    let host = if let Some(rest) = addr.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else {
        addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr)
    };
    host.eq_ignore_ascii_case("localhost")
        || host == "::1"
        || host.parse::<std::net::IpAddr>().map_or(false, |ip| ip.is_loopback())
}

fn const_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let len = a.len().max(b.len());
    for i in 0..len {
        diff |= (a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0)) as usize;
    }
    diff == 0
}

fn write_frame<W: Write>(stream: &mut W, token: &[u8], body: &[u8]) -> io::Result<()> {
    if token.len() > MAX_TOKEN || body.len() > MAX_BODY {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "replica frame too large"));
    }
    let mut header = [0u8; 12];
    header[..4].copy_from_slice(MAGIC);
    header[4] = VERSION;
    header[5] = 0;
    header[6..8].copy_from_slice(&(token.len() as u16).to_le_bytes());
    header[8..12].copy_from_slice(&(body.len() as u32).to_le_bytes());
    stream.write_all(&header)?;
    if !token.is_empty() {
        stream.write_all(token)?;
    }
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn read_frame<R: Read>(stream: &mut R) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let mut header = [0u8; 12];
    let mut got = 0usize;
    while got < header.len() {
        match stream.read(&mut header[got..]) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated replica frame")),
            Ok(n) => got += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    if &header[..4] != MAGIC || header[4] != VERSION {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad shard replica frame header"));
    }
    let token_len = u16::from_le_bytes(header[6..8].try_into().unwrap()) as usize;
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if token_len > MAX_TOKEN || body_len > MAX_BODY {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "shard replica frame too large"));
    }
    let mut token = vec![0u8; token_len];
    if token_len > 0 {
        stream.read_exact(&mut token)?;
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        stream.read_exact(&mut body)?;
    }
    Ok(Some((token, body)))
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn get_bytes<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], String> {
    if *pos + 4 > bytes.len() {
        return Err("truncated replica request".to_string());
    }
    let len = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().unwrap()) as usize;
    *pos += 4;
    if len > MAX_BODY || *pos + len > bytes.len() {
        return Err("invalid replica request length".to_string());
    }
    let slice = &bytes[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

fn encode_ack(lsn: u64, checksum: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(21);
    out.push(REPLY_ACK);
    out.extend_from_slice(&lsn.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

fn encode_need_snapshot(lsn: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(REPLY_NEED_SNAPSHOT);
    out.extend_from_slice(&lsn.to_le_bytes());
    out
}

fn encode_error(msg: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + msg.len());
    out.push(REPLY_ERROR);
    put_bytes(&mut out, msg.as_bytes());
    out
}

#[derive(Debug)]
enum ReplicaReply {
    Ack { lsn: u64, checksum: u64 },
    NeedSnapshot { lsn: u64 },
    Error(String),
}

fn decode_reply(body: &[u8]) -> Result<ReplicaReply, String> {
    if body.is_empty() {
        return Err("empty replica reply".to_string());
    }
    let tag = body[0];
    let mut pos = 1usize;
    match tag {
        REPLY_ACK => {
            if body.len() != 17 {
                return Err("invalid replica ack size".to_string());
            }
            let lsn = u64::from_le_bytes(body[1..9].try_into().unwrap());
            let checksum = u64::from_le_bytes(body[9..17].try_into().unwrap());
            Ok(ReplicaReply::Ack { lsn, checksum })
        }
        REPLY_NEED_SNAPSHOT => {
            if body.len() != 9 {
                return Err("invalid need-snapshot reply size".to_string());
            }
            let lsn = u64::from_le_bytes(body[1..9].try_into().unwrap());
            Ok(ReplicaReply::NeedSnapshot { lsn })
        }
        REPLY_ERROR => {
            let msg = get_bytes(body, &mut pos)
                .map_err(|_| "malformed replica error reply".to_string())?;
            if pos != body.len() {
                return Err("trailing bytes in replica error reply".to_string());
            }
            Ok(ReplicaReply::Error(
                String::from_utf8_lossy(msg).into_owned(),
            ))
        }
        other => Err(format!("unknown replica reply tag {other}")),
    }
}

fn connect_addr(addr: &str, timeout: Duration) -> Result<TcpStream, String> {
    let addrs = addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve replica {addr}: {e}"))?;
    let mut last = format!("no address for replica {addr}");
    for sock in addrs {
        match TcpStream::connect_timeout(&sock, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last = format!("connect replica {addr}: {err}"),
        }
    }
    Err(last)
}

fn send_request(
    addr: &str,
    token: Option<&str>,
    body: &[u8],
    timeout: Duration,
    #[cfg(feature = "tls")] tls_client: Option<&Arc<ClientConfig>>,
    #[cfg(feature = "tls")] tls_server_name: Option<&str>,
) -> Result<ReplicaReply, String> {
    let tcp = connect_addr(addr, timeout)?;
    let _ = tcp.set_read_timeout(Some(timeout));
    let _ = tcp.set_write_timeout(Some(timeout));
    #[cfg(feature = "tls")]
    let mut stream = match tls_client {
        Some(tls) => Stream::client(tcp, tls, server_name_for(addr, tls_server_name))?,
        None => Stream::plain(tcp),
    };
    #[cfg(not(feature = "tls"))]
    let mut stream = Stream::plain(tcp);
    write_frame(&mut stream, token.unwrap_or("").as_bytes(), body)
        .map_err(|e| format!("send replica request: {e}"))?;
    let Some((_reply_token, reply_body)) =
        read_frame(&mut stream).map_err(|e| format!("read replica reply: {e}"))?
    else {
        return Err("replica closed connection without reply".to_string());
    };
    decode_reply(&reply_body)
}

/// SYNCHRONOUS shard-replication client implementing [`ShardReplication`].
pub struct TcpShardReplicator {
    shard_addrs: Vec<Vec<String>>,
    token: Option<String>,
    timeout: Duration,
    #[cfg(feature = "tls")]
    tls_client: Option<Arc<ClientConfig>>,
    #[cfg(feature = "tls")]
    tls_server_name: Option<String>,
}

impl std::fmt::Debug for TcpShardReplicator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpShardReplicator")
            .field("shard_addrs", &self.shard_addrs)
            .field("token_configured", &self.token.is_some())
            .field("tls_configured", &self.tls_configured())
            .field("timeout_ms", &self.timeout.as_millis())
            .finish()
    }
}

impl TcpShardReplicator {
    pub fn new(
        shard_addrs: Vec<Vec<String>>,
        token: Option<String>,
        timeout: Duration,
    ) -> Result<Self, String> {
        if timeout.is_zero() {
            return Err("shard replicator timeout must be > 0".to_string());
        }
        for addr in shard_addrs.iter().flatten() {
            if addr.trim().is_empty() {
                return Err("shard replica address must not be empty".to_string());
            }
            if !is_loopback_addr(addr) && token.is_none() {
                return Err(format!(
                    "refusing non-loopback shard replica {addr} without a token (no TLS)"
                ));
            }
        }
        if let Some(token) = &token {
            if token.is_empty() || token.len() > MAX_TOKEN {
                return Err(format!("shard replication token must be 1..={MAX_TOKEN} bytes"));
            }
        }
        Ok(Self {
            shard_addrs,
            token,
            timeout,
            #[cfg(feature = "tls")]
            tls_client: None,
            #[cfg(feature = "tls")]
            tls_server_name: None,
        })
    }

    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, client: Arc<ClientConfig>, server_name: Option<String>) -> Self {
        self.tls_client = Some(client);
        self.tls_server_name = server_name;
        self
    }

    fn tls_configured(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            self.tls_client.is_some()
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }

    pub fn shard_count(&self) -> usize {
        self.shard_addrs.len()
    }

    fn replicate_to(
        &self,
        addr: &str,
        frames: &[WalFrame],
        snapshot: &mut dyn FnMut() -> Result<(u64, Vec<u8>), String>,
    ) -> Result<ShardReplicaStatus, String> {
        let mut body = Vec::new();
        body.push(TAG_FRAMES);
        body.extend_from_slice(&(frames.len() as u32).to_le_bytes());
        for frame in frames {
            body.extend_from_slice(&frame.lsn.to_le_bytes());
            put_bytes(&mut body, &frame.payload);
        }
        let reply = send_request(
            addr,
            self.token.as_deref(),
            &body,
            self.timeout,
            #[cfg(feature = "tls")]
            self.tls_client.as_ref(),
            #[cfg(feature = "tls")]
            self.tls_server_name.as_deref(),
        )?;
        match reply {
            ReplicaReply::Ack { lsn, checksum } => Ok(ShardReplicaStatus {
                shard_index: 0,
                latest_lsn: lsn,
                state_checksum: checksum,
            }),
            ReplicaReply::NeedSnapshot { .. } => {
                let (lsn, snap) = snapshot()?;
                let mut body = Vec::new();
                body.push(TAG_SNAPSHOT);
                body.extend_from_slice(&lsn.to_le_bytes());
                put_bytes(&mut body, &snap);
                match send_request(
                    addr,
                    self.token.as_deref(),
                    &body,
                    self.timeout,
                    #[cfg(feature = "tls")]
                    self.tls_client.as_ref(),
                    #[cfg(feature = "tls")]
                    self.tls_server_name.as_deref(),
                )? {
                    ReplicaReply::Ack { lsn, checksum } => Ok(ShardReplicaStatus {
                        shard_index: 0,
                        latest_lsn: lsn,
                        state_checksum: checksum,
                    }),
                    ReplicaReply::NeedSnapshot { lsn } => Err(format!(
                        "replica {addr} still needs snapshot after install at lsn {lsn}"
                    )),
                    ReplicaReply::Error(msg) => Err(msg),
                }
            }
            ReplicaReply::Error(msg) => Err(msg),
        }
    }
}

impl ShardReplication for TcpShardReplicator {
    fn replicate_frames(
        &self,
        shard: usize,
        frames: &[WalFrame],
        snapshot: &mut dyn FnMut() -> Result<(u64, Vec<u8>), String>,
    ) -> Result<(), String> {
        let Some(addrs) = self.shard_addrs.get(shard) else {
            return Ok(());
        };
        if addrs.is_empty() || frames.is_empty() {
            return Ok(());
        }
        let need = (addrs.len() + 1) / 2;
        let mut acks = 0usize;
        let mut errors = Vec::new();
        for addr in addrs {
            match self.replicate_to(addr, frames, snapshot) {
                Ok(status) => {
                    let primary_lsn = frames.last().map(|f| f.lsn).unwrap_or(status.latest_lsn);
                    if status.latest_lsn < primary_lsn {
                        errors.push(format!(
                            "replica {addr} acked lsn {} < primary lsn {primary_lsn}",
                            status.latest_lsn
                        ));
                    } else {
                        acks += 1;
                    }
                }
                Err(err) => errors.push(format!("replica {addr}: {err}")),
            }
        }
        if acks < need {
            return Err(format!(
                "shard {shard} replication quorum unavailable ({acks}/{} acks, need {need}): {}",
                addrs.len(),
                errors.join("; ")
            ));
        }
        Ok(())
    }
}

/// Query one shard replica's local applied LSN/checksum.
pub fn shard_replica_status(
    addr: &str,
    token: Option<&str>,
    timeout: Duration,
) -> Result<(u64, u64), String> {
    let reply = send_request(
        addr,
        token,
        &[TAG_STATUS],
        timeout,
        #[cfg(feature = "tls")]
        None,
        #[cfg(feature = "tls")]
        None,
    )?;
    decode_status_reply(reply)
}

/// Query one TLS-enabled shard replica's local applied LSN/checksum.
#[cfg(feature = "tls")]
pub fn shard_replica_status_with_tls(
    addr: &str,
    token: Option<&str>,
    timeout: Duration,
    tls_client: Option<&Arc<ClientConfig>>,
    tls_server_name: Option<&str>,
) -> Result<(u64, u64), String> {
    let reply = send_request(
        addr,
        token,
        &[TAG_STATUS],
        timeout,
        tls_client,
        tls_server_name,
    )?;
    decode_status_reply(reply)
}

fn decode_status_reply(reply: ReplicaReply) -> Result<(u64, u64), String> {
    match reply {
        ReplicaReply::Ack { lsn, checksum } => Ok((lsn, checksum)),
        ReplicaReply::NeedSnapshot { lsn } => Err(format!("replica needs snapshot at lsn {lsn}")),
        ReplicaReply::Error(msg) => Err(msg),
    }
}

struct ReplicaState {
    engine: TableEngine<OsEnv>,
    shard_index: usize,
}

/// Running TCP shard replica server owning an independent `TableEngine<OsEnv>`.
pub struct ShardReplicaServer {
    addr: SocketAddr,
    shard_index: usize,
    shutdown: Arc<AtomicBool>,
    state: Arc<Mutex<ReplicaState>>,
    accept_thread: Option<JoinHandle<()>>,
    stopped: bool,
}

impl std::fmt::Debug for ShardReplicaServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardReplicaServer")
            .field("addr", &self.addr)
            .field("shard_index", &self.shard_index)
            .field("status", &self.status())
            .finish()
    }
}

impl ShardReplicaServer {
    pub fn start(config: ShardReplicaConfig) -> Result<Self, String> {
        Self::start_with_shutdown(config, Arc::new(AtomicBool::new(false)))
    }

    pub fn start_with_shutdown(
        config: ShardReplicaConfig,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, String> {
        config.validate()?;
        let env = OsEnv::new(config.data_dir.clone()).map_err(|e| {
            format!(
                "open shard replica data dir {}: {e}",
                config.data_dir.display()
            )
        })?;
        // Same engine prefix as `SqlShardCluster::open_disk_dirs` shard N, so a
        // stopped replica data directory can be promoted directly to a primary
        // shard directory without rewriting storage files.
        let engine = TableEngine::open_owned(env, &format!("axion_sql_shard_{}", config.shard_index))
            .map_err(|e| format!("open shard replica engine: {e}"))?;
        let listener = TcpListener::bind(&config.listen_addr)
            .map_err(|e| format!("bind shard replica {}: {e}", config.listen_addr))?;
        let addr = listener
            .local_addr()
            .map_err(|e| format!("shard replica local_addr: {e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("shard replica nonblocking: {e}"))?;
        let state = Arc::new(Mutex::new(ReplicaState {
            engine,
            shard_index: config.shard_index,
        }));
        let worker_state = Arc::clone(&state);
        let worker_shutdown = Arc::clone(&shutdown);
        let token = config.token.clone();
        #[cfg(feature = "tls")]
        let tls_server = config.tls_server.clone();
        let accept_thread = thread::Builder::new()
            .name("axion-shard-replica".to_string())
            .spawn(move || {
                replica_accept_loop(
                    listener,
                    worker_state,
                    token,
                    #[cfg(feature = "tls")]
                    tls_server,
                    worker_shutdown,
                )
            })
            .map_err(|e| format!("spawn shard replica listener: {e}"))?;
        Ok(Self {
            addr,
            shard_index: config.shard_index,
            shutdown,
            state,
            accept_thread: Some(accept_thread),
            stopped: false,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shard_index(&self) -> usize {
        self.shard_index
    }

    pub fn status(&self) -> Option<ShardReplicaStatus> {
        let guard = self.state.lock().ok()?;
        let checksum = guard.engine.store().committed_state_checksum().ok()?;
        Some(ShardReplicaStatus {
            shard_index: guard.shard_index,
            latest_lsn: guard.engine.store().latest_lsn(),
            state_checksum: checksum,
        })
    }

    pub fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(100));
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        self.stopped = true;
    }
}

impl Drop for ShardReplicaServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn replica_accept_loop(
    listener: TcpListener,
    state: Arc<Mutex<ReplicaState>>,
    token: Option<String>,
    #[cfg(feature = "tls")] tls_server: Option<Arc<ServerConfig>>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let state = Arc::clone(&state);
                let token = token.clone();
                #[cfg(feature = "tls")]
                let tls_server = tls_server.clone();
                let _ = thread::Builder::new()
                    .name("axion-shard-replica-conn".to_string())
                    .spawn(move || {
                        let _ = handle_replica_connection(
                            stream,
                            state,
                            token,
                            #[cfg(feature = "tls")]
                            tls_server,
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

fn handle_replica_connection(
    stream: TcpStream,
    state: Arc<Mutex<ReplicaState>>,
    token: Option<String>,
    #[cfg(feature = "tls")] tls_server: Option<Arc<ServerConfig>>,
) -> Result<(), String> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    #[cfg(feature = "tls")]
    let mut stream = match tls_server.as_ref() {
        Some(tls) => Stream::server(stream, tls).map_err(|e| e.to_string())?,
        None => Stream::plain(stream),
    };
    #[cfg(not(feature = "tls"))]
    let mut stream = Stream::plain(stream);
    let Some((supplied, body)) = read_frame(&mut stream).map_err(|e| format!("read frame: {e}"))?
    else {
        return Ok(());
    };
    if let Some(expected) = token.as_deref() {
        if !const_eq(&supplied, expected.as_bytes()) {
            let reply = encode_error("shard replica authentication failed");
            let _ = write_frame(&mut stream, b"", &reply);
            return Ok(());
        }
    }
    let reply = match handle_replica_request(&state, &body) {
        Ok(reply) => reply,
        Err(err) => encode_error(&err),
    };
    write_frame(&mut stream, b"", &reply).map_err(|e| format!("write reply: {e}"))
}

fn handle_replica_request(state: &Arc<Mutex<ReplicaState>>, body: &[u8]) -> Result<Vec<u8>, String> {
    if body.is_empty() {
        return Err("empty shard replica request".to_string());
    }
    let tag = body[0];
    let mut pos = 1usize;
    let mut guard = state
        .lock()
        .map_err(|_| "shard replica engine lock poisoned".to_string())?;
    match tag {
        TAG_STATUS => {
            if !guard.engine.owns_env() {
                return Err("replica engine lost owned environment".to_string());
            }
            let checksum = guard
                .engine
                .store()
                .committed_state_checksum()
                .map_err(|e| format!("replica checksum: {e}"))?;
            Ok(encode_ack(guard.engine.store().latest_lsn(), checksum))
        }
        TAG_FRAMES => {
            if pos + 4 > body.len() {
                return Err("truncated frames count".to_string());
            }
            let count = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if count > 100_000 {
                return Err("too many frames in replica request".to_string());
            }
            let mut frames = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                if pos + 8 > body.len() {
                    return Err("truncated frame lsn".to_string());
                }
                let lsn = u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap());
                pos += 8;
                let payload = get_bytes(body, &mut pos)?.to_vec();
                frames.push((lsn, payload));
            }
            if pos != body.len() {
                return Err("trailing bytes in frames request".to_string());
            }
            let mut latest = guard.engine.store().latest_lsn();
            for (lsn, payload) in frames {
                if lsn <= latest {
                    continue;
                }
                if lsn != latest.saturating_add(1) {
                    return Ok(encode_need_snapshot(latest));
                }
                let applied = guard
                    .engine
                    .store_mut()
                    .apply_replicated_wal_frame(&payload)
                    .map_err(|e| format!("apply replicated WAL frame: {e}"))?;
                if applied != lsn {
                    return Err(format!(
                        "replica applied lsn {applied} != expected frame lsn {lsn}"
                    ));
                }
                guard
                    .engine
                    .store_mut()
                    .flush()
                    .map_err(|e| format!("flush replicated WAL: {e}"))?;
                latest = applied;
            }
            let checksum = guard
                .engine
                .store()
                .committed_state_checksum()
                .map_err(|e| format!("replica checksum: {e}"))?;
            Ok(encode_ack(guard.engine.store().latest_lsn(), checksum))
        }
        TAG_SNAPSHOT => {
            if pos + 8 > body.len() {
                return Err("truncated snapshot lsn".to_string());
            }
            let lsn = u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let snapshot = get_bytes(body, &mut pos)?;
            if pos != body.len() {
                return Err("trailing bytes in snapshot request".to_string());
            }
            guard
                .engine
                .install_snapshot_owned(lsn, snapshot)
                .map_err(|e| format!("install shard snapshot at lsn {lsn}: {e}"))?;
            let checksum = guard
                .engine
                .store()
                .committed_state_checksum()
                .map_err(|e| format!("replica checksum: {e}"))?;
            Ok(encode_ack(guard.engine.store().latest_lsn(), checksum))
        }
        other => Err(format!("unknown shard replica request tag {other}")),
    }
}
