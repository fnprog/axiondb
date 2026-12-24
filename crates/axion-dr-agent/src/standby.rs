//! Standby puller: fetch manifests/blobs over the framed protocol, verify and
//! commit them atomically into a local backup repository, and persist resume state.

use std::fs;
use std::io::Write;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::Duration;

use axion_backup::{
    backup_chain, backup_chain_with_provider, list_backups, list_backups_with_provider,
    verify_backup, verify_backup_with_provider, BackupManifest,
};
use axion_hal::{crc32c, Crc32c, OsEnv};

use crate::{
    decode_error, manifest_file_name, map_server_error, persist_state, put_bytes, put_u16, put_u64,
    read_frame, valid_blob_name, write_atomic, AgentError, BackupKeys, Cursor, StandbyState,
    MAX_MANIFEST_BYTES, MAX_MANIFEST_COUNT, MAX_TOKEN_LEN, MSG_BLOB_START, MSG_CHUNK, MSG_END,
    MSG_ERROR, MSG_GET_BLOB, MSG_GET_MANIFEST, MSG_HEALTH, MSG_HEALTH_OK, MSG_HELLO, MSG_HELLO_OK,
    MSG_LIST_MANIFESTS, MSG_LIST_MANIFESTS_OK, MSG_MANIFEST_START, PROTOCOL_VERSION,
};

const MAX_CHUNK_RECEIVE: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct StandbyConfig {
    pub primary: String,
    pub token: String,
    pub repo_dir: PathBuf,
    pub state_path: PathBuf,
    pub keys: BackupKeys,
    pub interval: Duration,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
}

impl StandbyConfig {
    pub fn new(
        primary: impl Into<String>,
        token: impl Into<String>,
        repo_dir: impl Into<PathBuf>,
        state_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            primary: primary.into(),
            token: token.into(),
            repo_dir: repo_dir.into(),
            state_path: state_path.into(),
            keys: BackupKeys::default(),
            interval: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(30),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncReport {
    pub manifests_seen: usize,
    pub manifests_transferred: usize,
    pub blobs_fetched: usize,
    pub blobs_skipped_valid: usize,
    pub bytes_fetched: u64,
    pub last_backup_id: u64,
    pub latest_verified: Option<u64>,
    pub resumed_pending: bool,
}

#[derive(Debug, Clone)]
pub struct HealthInfo {
    pub protocol_version: u16,
    pub read_only: bool,
    pub agent_version: String,
    pub uptime_secs: u64,
}

struct Connection {
    stream: TcpStream,
}

impl Connection {
    fn connect(config: &StandbyConfig) -> Result<Self, AgentError> {
        if config.primary.is_empty() {
            return Err(AgentError::InvalidArgument(
                "--primary must not be empty".to_string(),
            ));
        }
        let addrs: Vec<SocketAddr> = config
            .primary
            .to_socket_addrs()
            .map_err(|e| AgentError::InvalidArgument(format!("invalid --primary address: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(AgentError::InvalidArgument(
                "primary address resolved to no endpoints".to_string(),
            ));
        }
        let mut last_err = None;
        let mut stream_opt = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, config.connect_timeout) {
                Ok(stream) => {
                    stream_opt = Some(stream);
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }
        let mut stream = stream_opt.ok_or_else(|| {
            AgentError::Io(last_err.unwrap_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::Other, "connect failed")
            }))
        })?;
        stream.set_read_timeout(Some(config.io_timeout))?;
        stream.set_write_timeout(Some(config.io_timeout))?;

        let mut hello = Vec::new();
        hello.extend_from_slice(b"AXDR");
        put_u16(&mut hello, PROTOCOL_VERSION);
        put_bytes(&mut hello, config.token.as_bytes())?;
        crate::write_frame(&mut stream, MSG_HELLO, &hello)?;
        let (msg_type, payload) = read_frame(&mut stream)?;
        if msg_type == MSG_ERROR {
            let (code, msg) = decode_error(&payload);
            return Err(map_server_error(code, msg));
        }
        if msg_type != MSG_HELLO_OK {
            return Err(AgentError::Protocol(
                "expected server hello response".to_string(),
            ));
        }
        let mut c = Cursor::new(&payload);
        let version = c.u16()?;
        let _max_chunk = c.u32()?;
        let _max_manifest = c.u64()?;
        c.finish()?;
        if version != PROTOCOL_VERSION {
            return Err(AgentError::Protocol(format!(
                "server speaks unsupported protocol version {version}"
            )));
        }
        Ok(Self { stream })
    }

    fn request(&mut self, msg_type: u8, payload: &[u8]) -> Result<(), AgentError> {
        crate::write_frame(&mut self.stream, msg_type, payload)
    }

    fn health(&mut self) -> Result<HealthInfo, AgentError> {
        self.request(MSG_HEALTH, &[])?;
        let (msg_type, payload) = read_frame(&mut self.stream)?;
        if msg_type == MSG_ERROR {
            let (code, msg) = decode_error(&payload);
            return Err(map_server_error(code, msg));
        }
        if msg_type != MSG_HEALTH_OK {
            return Err(AgentError::Protocol("expected health response".to_string()));
        }
        let mut c = Cursor::new(&payload);
        let protocol_version = c.u16()?;
        let read_only = c.u8()? != 0;
        let agent_version = c.string(128)?;
        let uptime_secs = c.u64()?;
        c.finish()?;
        Ok(HealthInfo {
            protocol_version,
            read_only,
            agent_version,
            uptime_secs,
        })
    }

    fn list_manifests(&mut self) -> Result<Vec<RemoteManifest>, AgentError> {
        self.request(MSG_LIST_MANIFESTS, &[])?;
        let (msg_type, payload) = read_frame(&mut self.stream)?;
        if msg_type == MSG_ERROR {
            let (code, msg) = decode_error(&payload);
            return Err(map_server_error(code, msg));
        }
        if msg_type != MSG_LIST_MANIFESTS_OK {
            return Err(AgentError::Protocol(
                "expected list manifests response".to_string(),
            ));
        }
        let mut c = Cursor::new(&payload);
        let count = c.u32()? as usize;
        if count > MAX_MANIFEST_COUNT {
            return Err(AgentError::Protocol(format!(
                "manifest count {count} exceeds limit"
            )));
        }
        let mut out = Vec::with_capacity(count);
        let mut prev = 0u64;
        for _ in 0..count {
            let id = c.u64()?;
            let size = c.u64()?;
            let crc = c.u32()?;
            if id == 0 || (prev != 0 && id <= prev) {
                return Err(AgentError::Protocol(
                    "manifest list is not strictly ordered by id".to_string(),
                ));
            }
            if size > MAX_MANIFEST_BYTES {
                return Err(AgentError::Protocol(format!(
                    "manifest {id} size {size} exceeds limit"
                )));
            }
            prev = id;
            out.push(RemoteManifest { id, size, crc });
        }
        c.finish()?;
        Ok(out)
    }

    fn get_manifest_bytes(&mut self, meta: &RemoteManifest) -> Result<Vec<u8>, AgentError> {
        let mut req = Vec::new();
        put_u64(&mut req, meta.id);
        self.request(MSG_GET_MANIFEST, &req)?;
        let (msg_type, payload) = read_frame(&mut self.stream)?;
        if msg_type == MSG_ERROR {
            let (code, msg) = decode_error(&payload);
            return Err(map_server_error(code, msg));
        }
        if msg_type != MSG_MANIFEST_START {
            return Err(AgentError::Protocol(
                "expected manifest start frame".to_string(),
            ));
        }
        let mut c = Cursor::new(&payload);
        let size = c.u64()?;
        let crc = c.u32()?;
        c.finish()?;
        if size > MAX_MANIFEST_BYTES {
            return Err(AgentError::Protocol(format!(
                "manifest {} size {size} exceeds limit",
                meta.id
            )));
        }
        if size != meta.size || crc != meta.crc {
            return Err(AgentError::Protocol(format!(
                "manifest {} metadata changed between list and fetch",
                meta.id
            )));
        }
        let capacity = usize::try_from(size)
            .map_err(|_| AgentError::Protocol("manifest size overflow".to_string()))?;
        let mut out = Vec::with_capacity(capacity);
        let mut hasher = Crc32c::new();
        loop {
            let (msg_type, payload) = read_frame(&mut self.stream)?;
            match msg_type {
                MSG_CHUNK => {
                    if out.len() + payload.len() > capacity {
                        return Err(AgentError::Protocol(format!(
                            "manifest {} exceeded declared size",
                            meta.id
                        )));
                    }
                    hasher.update(&payload);
                    out.extend_from_slice(&payload);
                }
                MSG_END => {
                    if payload.len() != 0 {
                        return Err(AgentError::Protocol(
                            "manifest end frame has payload".to_string(),
                        ));
                    }
                    break;
                }
                MSG_ERROR => {
                    let (code, msg) = decode_error(&payload);
                    return Err(map_server_error(code, msg));
                }
                _ => {
                    return Err(AgentError::Protocol(
                        "unexpected frame while receiving manifest".to_string(),
                    ));
                }
            }
        }
        if out.len() != capacity || hasher.finalize() != crc {
            return Err(AgentError::Protocol(format!(
                "manifest {} transfer CRC/size mismatch",
                meta.id
            )));
        }
        Ok(out)
    }

    fn get_blob_to_file(&mut self, blob: &str, path: &Path) -> Result<u64, AgentError> {
        if !valid_blob_name(blob) {
            return Err(AgentError::InvalidArgument(format!(
                "invalid blob name {blob:?}"
            )));
        }
        let mut req = Vec::new();
        put_bytes(&mut req, blob.as_bytes())?;
        self.request(MSG_GET_BLOB, &req)?;
        let (msg_type, payload) = read_frame(&mut self.stream)?;
        if msg_type == MSG_ERROR {
            let (code, msg) = decode_error(&payload);
            return Err(map_server_error(code, msg));
        }
        if msg_type != MSG_BLOB_START {
            return Err(AgentError::Protocol(
                "expected blob start frame".to_string(),
            ));
        }
        let mut c = Cursor::new(&payload);
        let size = c.u64()?;
        let crc = c.u32()?;
        c.finish()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = fs::File::create(path)?;
        let mut hasher = Crc32c::new();
        let mut received = 0u64;
        let result = (|| -> Result<(), AgentError> {
            loop {
                let (msg_type, payload) = read_frame(&mut self.stream)?;
                match msg_type {
                    MSG_CHUNK => {
                        if payload.len() > MAX_CHUNK_RECEIVE {
                            return Err(AgentError::Protocol("chunk too large".to_string()));
                        }
                        if received + payload.len() as u64 > size {
                            return Err(AgentError::Protocol(format!(
                                "blob {blob} exceeded declared size {size}"
                            )));
                        }
                        hasher.update(&payload);
                        file.write_all(&payload)?;
                        received += payload.len() as u64;
                    }
                    MSG_END => {
                        if payload.len() != 0 {
                            return Err(AgentError::Protocol(
                                "blob end frame has payload".to_string(),
                            ));
                        }
                        break;
                    }
                    MSG_ERROR => {
                        let (code, msg) = decode_error(&payload);
                        return Err(map_server_error(code, msg));
                    }
                    _ => {
                        return Err(AgentError::Protocol(
                            "unexpected frame while receiving blob".to_string(),
                        ));
                    }
                }
            }
            if received != size || hasher.finalize() != crc {
                return Err(AgentError::Protocol(format!(
                    "blob {blob} transfer CRC/size mismatch (expected {size} bytes, got {received})"
                )));
            }
            file.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            drop(file);
            let _ = fs::remove_file(path);
        }
        result?;
        Ok(size)
    }
}

#[derive(Debug, Clone, Copy)]
struct RemoteManifest {
    id: u64,
    size: u64,
    crc: u32,
}

pub fn health_check(
    primary: &str,
    token: &str,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> Result<HealthInfo, AgentError> {
    let config = StandbyConfig {
        primary: primary.to_string(),
        token: token.to_string(),
        repo_dir: PathBuf::new(),
        state_path: PathBuf::new(),
        keys: BackupKeys::default(),
        interval: Duration::from_secs(1),
        connect_timeout,
        io_timeout,
        backoff_base: Duration::from_secs(1),
        backoff_max: Duration::from_secs(1),
    };
    let mut conn = Connection::connect(&config)?;
    conn.health()
}

pub struct Standby {
    config: StandbyConfig,
}

impl Standby {
    pub fn new(config: StandbyConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &StandbyConfig {
        &self.config
    }

    pub fn sync_once(&self) -> Result<SyncReport, AgentError> {
        self.validate()?;
        fs::create_dir_all(&self.config.repo_dir)?;
        if !fs::metadata(&self.config.repo_dir)?.is_dir() {
            return Err(AgentError::InvalidArgument(format!(
                "repository {} is not a directory",
                self.config.repo_dir.display()
            )));
        }
        fs::create_dir_all(self.config.repo_dir.join("manifests"))?;
        fs::create_dir_all(self.config.repo_dir.join("blobs"))?;

        let mut state = crate::load_state(&self.config.state_path)?;
        let mut report = SyncReport::default();
        let mut conn = Connection::connect(&self.config)?;
        let remote = conn.list_manifests()?;
        report.manifests_seen = remote.len();
        let mut env = OsEnv::new(self.config.repo_dir.clone())?;
        let pid = std::process::id();

        for meta in &remote {
            let manifest_path = self
                .config
                .repo_dir
                .join("manifests")
                .join(manifest_file_name(meta.id));
            let existing = match fs::read(&manifest_path) {
                Ok(bytes) => Some(bytes),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
                Err(err) => return Err(err.into()),
            };
            let existing_manifest = existing
                .as_ref()
                .and_then(|raw| self.config.keys.validate_manifest_raw(&mut env, raw).ok());
            if let Some(manifest) = existing_manifest {
                let raw = existing.as_ref().unwrap();
                if raw.len() as u64 != meta.size || crc32c(raw) != meta.crc {
                    return Err(AgentError::Conflict(format!(
                        "local manifest {} differs from primary; refusing to overwrite valid local manifest",
                        meta.id
                    )));
                }
                // Compare bytes too: a hash coincidence must not hide a different valid manifest.
                let remote_raw = conn.get_manifest_bytes(meta)?;
                if remote_raw != *raw {
                    return Err(AgentError::Conflict(format!(
                        "local manifest {} differs from primary; refusing to overwrite valid local manifest",
                        meta.id
                    )));
                }
                self.ensure_manifest_blobs(
                    &mut conn,
                    &mut env,
                    &manifest,
                    meta.id,
                    &mut state,
                    &mut report,
                    pid,
                    false,
                )?;
                if state.last_backup_id < meta.id {
                    state.last_backup_id = meta.id;
                    state.pending_backup_id = 0;
                    state.next_file_index = 0;
                    persist_state(&self.config.state_path, &state)?;
                }
                continue;
            }
            if existing.is_some() {
                // Corrupt local manifest: remove before repairing so it can never be
                // mistaken for a committed backup if we crash mid-repair.
                match fs::remove_file(&manifest_path) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }

            let raw_bytes = conn.get_manifest_bytes(meta)?;
            let manifest = self
                .config
                .keys
                .validate_manifest_raw(&mut env, &raw_bytes)
                .map_err(|err| {
                    AgentError::InvalidArgument(format!(
                        "tampered/invalid manifest {} rejected: {err}",
                        meta.id
                    ))
                })?;

            let resumed_pending = state.pending_backup_id == meta.id && state.next_file_index > 0;
            if resumed_pending {
                report.resumed_pending = true;
            } else {
                state.pending_backup_id = meta.id;
                state.next_file_index = 0;
            }
            persist_state(&self.config.state_path, &state)?;

            self.ensure_manifest_blobs(
                &mut conn,
                &mut env,
                &manifest,
                meta.id,
                &mut state,
                &mut report,
                pid,
                true,
            )?;

            // All blobs are verified locally: commit the manifest last, atomically.
            write_atomic(&manifest_path, &raw_bytes)?;
            report.manifests_transferred += 1;
            state.last_backup_id = state.last_backup_id.max(meta.id);
            state.pending_backup_id = 0;
            state.next_file_index = 0;
            persist_state(&self.config.state_path, &state)?;
        }

        let latest = verify_local_repo(&self.config.repo_dir, &self.config.keys, None)?;
        report.latest_verified = latest;
        persist_state(&self.config.state_path, &state)?;
        report.last_backup_id = state.last_backup_id;
        Ok(report)
    }

    #[allow(clippy::too_many_arguments)]
    fn ensure_manifest_blobs(
        &self,
        conn: &mut Connection,
        env: &mut OsEnv,
        manifest: &BackupManifest,
        backup_id: u64,
        state: &mut StandbyState,
        report: &mut SyncReport,
        pid: u32,
        track_pending: bool,
    ) -> Result<(), AgentError> {
        for (idx, entry) in manifest.files.iter().enumerate() {
            let blob_path = self.config.repo_dir.join("blobs").join(&entry.blob);
            let mut need_fetch = true;
            match fs::read(&blob_path) {
                Ok(raw) => {
                    if self.config.keys.verify_blob_bytes(env, entry, &raw).is_ok() {
                        need_fetch = false;
                        report.blobs_skipped_valid += 1;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
            if need_fetch {
                let tmp = self
                    .config
                    .repo_dir
                    .join("blobs")
                    .join(format!(".rx-{}.{}.tmp", entry.blob, pid));
                let _ = fs::remove_file(&tmp);
                let fetch = (|| -> Result<(), AgentError> {
                    let raw_size = conn.get_blob_to_file(&entry.blob, &tmp)?;
                    let raw = fs::read(&tmp)?;
                    if raw.len() as u64 != raw_size {
                        return Err(AgentError::Protocol(format!(
                            "blob {} temp file size mismatch",
                            entry.blob
                        )));
                    }
                    self.config
                        .keys
                        .verify_blob_bytes(env, entry, &raw)
                        .map_err(|err| {
                            AgentError::InvalidArgument(format!(
                                "blob {} rejected: {err}",
                                entry.blob
                            ))
                        })?;
                    fs::rename(&tmp, &blob_path)?;
                    report.blobs_fetched += 1;
                    report.bytes_fetched += raw_size;
                    Ok(())
                })();
                if let Err(err) = fetch {
                    let _ = fs::remove_file(&tmp);
                    return Err(err);
                }
            }
            if track_pending {
                let next = idx as u64 + 1;
                if state.pending_backup_id != backup_id || state.next_file_index != next {
                    state.pending_backup_id = backup_id;
                    state.next_file_index = next;
                    persist_state(&self.config.state_path, state)?;
                }
            }
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), AgentError> {
        if self.config.token.is_empty() {
            return Err(AgentError::InvalidArgument(
                "--token must not be empty".to_string(),
            ));
        }
        if self.config.token.len() > MAX_TOKEN_LEN {
            return Err(AgentError::InvalidArgument(format!(
                "token exceeds {MAX_TOKEN_LEN} bytes"
            )));
        }
        if self.config.repo_dir.as_os_str().is_empty() {
            return Err(AgentError::InvalidArgument(
                "--repo must not be empty".to_string(),
            ));
        }
        if self.config.state_path.as_os_str().is_empty() {
            return Err(AgentError::InvalidArgument(
                "--state must not be empty".to_string(),
            ));
        }
        if self.config.interval.is_zero()
            || self.config.connect_timeout.is_zero()
            || self.config.io_timeout.is_zero()
            || self.config.backoff_base.is_zero()
            || self.config.backoff_max.is_zero()
        {
            return Err(AgentError::InvalidArgument(
                "interval/timeouts/backoff must be > 0".to_string(),
            ));
        }
        Ok(())
    }

    pub fn run_forever(&self) -> ! {
        let mut backoff = self.config.backoff_base;
        loop {
            match self.sync_once() {
                Ok(report) => {
                    println!(
                        "sync ok: manifests_seen={} transferred={} blobs_fetched={} skipped_valid={} bytes_fetched={} last_backup_id={} verified={:?}",
                        report.manifests_seen,
                        report.manifests_transferred,
                        report.blobs_fetched,
                        report.blobs_skipped_valid,
                        report.bytes_fetched,
                        report.last_backup_id,
                        report.latest_verified
                    );
                    backoff = self.config.backoff_base;
                    std::thread::sleep(self.config.interval);
                }
                Err(err) => {
                    eprintln!(
                        "sync failed ({err}); retrying in {} ms",
                        backoff.as_millis()
                    );
                    std::thread::sleep(backoff);
                    backoff = backoff.saturating_mul(2).min(self.config.backoff_max);
                }
            }
        }
    }
}

/// Verifies that all manifests decode (with the configured keys), that the parent
/// chain is consistent, and that the selected/latest backup's blobs pass size/CRC/
/// FNV/envelope verification locally.
pub fn verify_local_repo(
    repo_dir: &Path,
    keys: &BackupKeys,
    backup_id: Option<u64>,
) -> Result<Option<u64>, AgentError> {
    let mut env = OsEnv::new(repo_dir.to_path_buf())?;
    let backups = match keys.provider.as_ref() {
        Some(provider) => list_backups_with_provider(&mut env, "", provider.as_ref())?,
        None => list_backups(&mut env, "", keys.key.as_ref())?,
    };
    if backups.is_empty() {
        if backup_id.is_some() {
            return Err(AgentError::NotFound(
                "repository contains no backups".to_string(),
            ));
        }
        return Ok(None);
    }
    let selected = match backup_id {
        Some(id) => {
            if !backups.iter().any(|m| m.backup_id == id) {
                return Err(AgentError::NotFound(format!(
                    "backup manifest {id} not found"
                )));
            }
            id
        }
        None => backups.last().unwrap().backup_id,
    };
    match keys.provider.as_ref() {
        Some(provider) => {
            backup_chain_with_provider(&mut env, "", Some(selected), provider.as_ref())?;
            verify_backup_with_provider(&mut env, "", Some(selected), provider.as_ref())?;
        }
        None => {
            backup_chain(&mut env, "", Some(selected), keys.key.as_ref())?;
            verify_backup(&mut env, "", Some(selected), keys.key.as_ref())?;
        }
    }
    Ok(Some(selected))
}
