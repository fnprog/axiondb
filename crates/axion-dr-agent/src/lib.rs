//! Std-only network DR replication agent for AxionDB backup repositories.
//!
//! The primary agent serves a backup repository read-only over an authenticated
//! framed TCP protocol. The standby agent polls the primary, copies missing
//! manifests/blobs into a local repository atomically, persists resume state,
//! and verifies manifests/blobs/chain locally using `axion-backup`. Promotion
//! verifies a standby repository and restores a selected/latest backup into a
//! new empty data directory under the `.axion.lock` guard.

use std::fmt;
use std::io::{Read, Write};
use std::path::Path;

use axion_backup::{BackupError, BackupFileEntry, BackupManifest};
use axion_crypto::{
    envelope_open, open_bytes, CryptoKey, EnvKeyProvider, FileKeyProvider, KeyProvider,
    ENVELOPE_KEY_MAGIC, ENVELOPE_KEY_VERSION, ENVELOPE_MAGIC, ENVELOPE_VERSION,
};
use axion_hal::{crc32c, OsEnv};
use axion_schema::TableSchema;

mod promote;
mod server;
mod standby;
mod tls;

pub use promote::{promote, PromoteConfig, PromoteReport};
pub use server::{PrimaryConfig, PrimaryServer};
pub use standby::{
    health_check, verify_local_repo, HealthInfo, Standby, StandbyConfig, StandbyRun, SyncReport,
};
pub use tls::{load_client_config, load_server_config, PrimaryTlsConfig, StandbyTlsConfig};

/// Stable on-wire protocol version.
pub const PROTOCOL_VERSION: u16 = 2;
/// Default primary epoch for a fresh repository.
pub const DEFAULT_EPOCH: u64 = 1;
pub const FENCE_FILE_NAME: &str = ".axion-fence";
/// Maximum framed control/chunk payload (including the 1-byte message type).
pub const MAX_FRAME_LEN: usize = 1024 * 1024;
/// Maximum blob/manifest data bytes per chunk frame.
pub const MAX_CHUNK_LEN: usize = 64 * 1024;
pub const MAX_TOKEN_LEN: usize = 512;
pub const MAX_STRING_LEN: usize = 512;
pub const MAX_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_MANIFEST_COUNT: usize = 50_000;

pub(crate) const BACKUP_ENVELOPE_AAD: &[u8] = b"axion-backup-v1";

// Client -> server message types.
pub(crate) const MSG_HELLO: u8 = 0x01;
pub(crate) const MSG_HEALTH: u8 = 0x02;
pub(crate) const MSG_LIST_MANIFESTS: u8 = 0x03;
pub(crate) const MSG_GET_MANIFEST: u8 = 0x04;
pub(crate) const MSG_GET_BLOB: u8 = 0x05;
pub(crate) const MSG_CHUNK: u8 = 0x06;
pub(crate) const MSG_END: u8 = 0x07;
// Server -> client message types.
pub(crate) const MSG_HELLO_OK: u8 = 0x81;
pub(crate) const MSG_HEALTH_OK: u8 = 0x82;
pub(crate) const MSG_LIST_MANIFESTS_OK: u8 = 0x83;
pub(crate) const MSG_MANIFEST_START: u8 = 0x84;
pub(crate) const MSG_BLOB_START: u8 = 0x85;
pub(crate) const MSG_ERROR: u8 = 0x7f;

// Error codes carried in MSG_ERROR payloads.
pub(crate) const ERR_BAD_MAGIC: u16 = 1;
pub(crate) const ERR_VERSION: u16 = 2;
pub(crate) const ERR_UNAUTHORIZED: u16 = 3;
pub(crate) const ERR_BAD_REQUEST: u16 = 4;
pub(crate) const ERR_NOT_FOUND: u16 = 5;
pub(crate) const ERR_TOO_LARGE: u16 = 6;
pub(crate) const ERR_BUSY: u16 = 7;
pub(crate) const ERR_INTERNAL: u16 = 8;
pub(crate) const ERR_FENCED: u16 = 9;

#[derive(Debug)]
pub enum AgentError {
    Io(std::io::Error),
    Protocol(String),
    Auth(String),
    NotFound(String),
    Conflict(String),
    Fenced(String),
    Backup(BackupError),
    Hal(axion_hal::IoError),
    InvalidArgument(String),
}

impl fmt::Display for AgentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AgentError::Io(err) => write!(f, "I/O error: {err}"),
            AgentError::Protocol(msg) => write!(f, "protocol error: {msg}"),
            AgentError::Auth(msg) => write!(f, "authentication failed: {msg}"),
            AgentError::NotFound(msg) => write!(f, "not found: {msg}"),
            AgentError::Conflict(msg) => write!(f, "conflict: {msg}"),
            AgentError::Fenced(msg) => write!(f, "fenced: {msg}"),
            AgentError::Backup(err) => write!(f, "backup error: {err}"),
            AgentError::Hal(err) => write!(f, "storage environment error: {err}"),
            AgentError::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
        }
    }
}

impl std::error::Error for AgentError {}

impl From<std::io::Error> for AgentError {
    fn from(err: std::io::Error) -> Self {
        AgentError::Io(err)
    }
}

impl From<BackupError> for AgentError {
    fn from(err: BackupError) -> Self {
        AgentError::Backup(err)
    }
}

impl From<axion_hal::IoError> for AgentError {
    fn from(err: axion_hal::IoError) -> Self {
        AgentError::Hal(err)
    }
}

/// Constant-time comparison independent of input lengths: both sides are hashed
/// with SHA-256 before comparing the fixed 32-byte digests.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let digest_a = ring::digest::digest(&ring::digest::SHA256, a);
    let digest_b = ring::digest::digest(&ring::digest::SHA256, b);
    let a = digest_a.as_ref();
    let b = digest_b.as_ref();
    let mut diff = 0u8;
    for idx in 0..a.len() {
        diff |= a[idx] ^ b[idx];
    }
    diff == 0
}

/// Refuses group/world-accessible regular files for secret/key material on Unix.
pub(crate) fn check_private_file_permissions(path: &Path, what: &str) -> Result<(), AgentError> {
    let meta = std::fs::metadata(path).map_err(|e| {
        AgentError::InvalidArgument(format!("failed to stat {what} {}: {e}", path.display()))
    })?;
    if !meta.is_file() {
        return Err(AgentError::InvalidArgument(format!(
            "{what} {} is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(AgentError::InvalidArgument(format!(
                "{what} {} has insecure mode {mode:o}; require 0600 or stricter (group/other bits must be clear)",
                path.display()
            )));
        }
    }
    Ok(())
}

fn validate_token(token: String, source: &str) -> Result<String, AgentError> {
    if token.is_empty() {
        return Err(AgentError::InvalidArgument(format!(
            "{source} token must not be empty"
        )));
    }
    if token.len() > MAX_TOKEN_LEN {
        return Err(AgentError::InvalidArgument(format!(
            "{source} token exceeds {MAX_TOKEN_LEN} bytes"
        )));
    }
    Ok(token)
}

/// Reads a shared token from a file. On Unix, group/other permission bits must be clear
/// (mode & 0o077 == 0) and the file must be a regular file. Trailing CR/LF is stripped.
pub fn token_from_file(path: &Path) -> Result<String, AgentError> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| {
        AgentError::InvalidArgument(format!("failed to stat token file {}: {e}", path.display()))
    })?;
    let meta = if meta.file_type().is_symlink() {
        std::fs::metadata(path).map_err(|e| {
            AgentError::InvalidArgument(format!(
                "failed to stat token file {}: {e}",
                path.display()
            ))
        })?
    } else {
        meta
    };
    if !meta.is_file() {
        return Err(AgentError::InvalidArgument(format!(
            "token file {} is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(AgentError::InvalidArgument(format!(
                "token file {} has insecure mode {mode:o}; require 0600 or stricter (group/other bits must be clear)",
                path.display()
            )));
        }
    }
    let raw = std::fs::read_to_string(path).map_err(|e| {
        AgentError::InvalidArgument(format!("failed to read token file {}: {e}", path.display()))
    })?;
    let token = raw.trim_end_matches(['\r', '\n']).to_string();
    validate_token(token, "--token-file")
}

/// Reads a shared token from an environment variable (never from argv).
pub fn token_from_env(var: &str) -> Result<String, AgentError> {
    if var.is_empty() {
        return Err(AgentError::InvalidArgument(
            "--token-env variable name must not be empty".to_string(),
        ));
    }
    let raw = std::env::var(var).map_err(|_| {
        AgentError::InvalidArgument(format!(
            "environment variable {var} for --token-env is not set"
        ))
    })?;
    let token = raw.trim_end_matches(['\r', '\n']).to_string();
    validate_token(token, "--token-env")
}

/// Fencing/epoch record persisted in `<repo>/.axion-fence` (or `--fence-file`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FenceRecord {
    pub epoch: u64,
    pub promoted: bool,
}

const FENCE_MAGIC: &[u8; 8] = b"AXFENCE1";
const FENCE_VERSION: u32 = 1;

pub fn encode_fence(record: &FenceRecord) -> Vec<u8> {
    let mut body = Vec::with_capacity(13);
    put_u32(&mut body, FENCE_VERSION);
    put_u64(&mut body, record.epoch);
    body.push(u8::from(record.promoted));
    let mut out = Vec::with_capacity(8 + body.len() + 4);
    out.extend_from_slice(FENCE_MAGIC);
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc32c(&body).to_le_bytes());
    out
}

pub fn decode_fence(bytes: &[u8]) -> Result<FenceRecord, AgentError> {
    if bytes.len() != 8 + 13 + 4 || &bytes[..8] != FENCE_MAGIC {
        return Err(AgentError::InvalidArgument(
            "invalid fence file (bad magic/length)".to_string(),
        ));
    }
    let body = &bytes[8..8 + 13];
    let stored = u32::from_le_bytes(bytes[8 + 13..].try_into().unwrap());
    if crc32c(body) != stored {
        return Err(AgentError::InvalidArgument(
            "corrupt fence file (CRC mismatch)".to_string(),
        ));
    }
    let mut c = Cursor::new(body);
    let version = c.u32()?;
    if version != FENCE_VERSION {
        return Err(AgentError::InvalidArgument(format!(
            "unsupported fence file version {version}"
        )));
    }
    let epoch = c.u64()?;
    let promoted = c.u8()? != 0;
    Ok(FenceRecord { epoch, promoted })
}

pub fn read_fence(path: &Path) -> Result<Option<FenceRecord>, AgentError> {
    match std::fs::read(path) {
        Ok(bytes) => decode_fence(&bytes).map(Some),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(AgentError::Io(err)),
    }
}

pub fn write_fence(path: &Path, record: &FenceRecord) -> Result<(), AgentError> {
    write_atomic(path, &encode_fence(record))
}

pub fn default_fence_path(repo_dir: &Path) -> std::path::PathBuf {
    repo_dir.join(FENCE_FILE_NAME)
}

/// Marks a repository as promoted, incrementing the durable epoch by one.
pub fn mark_repository_promoted(
    fence_path: &Path,
    minimum_epoch: u64,
) -> Result<FenceRecord, AgentError> {
    let existing = read_fence(fence_path)?;
    let base = existing
        .map(|rec| rec.epoch)
        .unwrap_or(0)
        .max(minimum_epoch)
        .max(DEFAULT_EPOCH);
    let next = FenceRecord {
        epoch: base + 1,
        promoted: true,
    };
    write_fence(fence_path, &next)?;
    Ok(next)
}

/// Optional backup-repository encryption key key-source selection.
#[derive(Clone, Default)]
pub struct BackupKeys {
    pub key: Option<CryptoKey>,
    pub provider: Option<std::sync::Arc<dyn KeyProvider>>,
}

impl fmt::Debug for BackupKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackupKeys")
            .field("raw_key", &self.key.is_some())
            .field("provider", &self.provider.is_some())
            .finish()
    }
}

impl BackupKeys {
    pub fn is_empty(&self) -> bool {
        self.key.is_none() && self.provider.is_none()
    }

    pub fn from_sources(
        raw: Option<&str>,
        file: Option<&Path>,
        env: Option<&str>,
    ) -> Result<Self, String> {
        let count =
            usize::from(raw.is_some()) + usize::from(file.is_some()) + usize::from(env.is_some());
        if count > 1 {
            return Err("specify only one of --key, --key-file, or --key-env".to_string());
        }
        if let Some(raw) = raw {
            return Ok(Self {
                key: Some(parse_hex_key(raw)?),
                provider: None,
            });
        }
        if let Some(path) = file {
            check_private_file_permissions(path, "--key-file")
                .map_err(|err| err.to_string())?;
            let provider = FileKeyProvider::from_path(path.to_string_lossy())
                .map_err(|e| format!("failed to load key file {}: {e}", path.display()))?;
            return Ok(Self {
                key: None,
                provider: Some(std::sync::Arc::new(provider)),
            });
        }
        if let Some(var) = env {
            let provider = EnvKeyProvider::from_env(var.to_string())
                .map_err(|e| format!("failed to load key env {var}: {e}"))?;
            return Ok(Self {
                key: None,
                provider: Some(std::sync::Arc::new(provider)),
            });
        }
        Ok(Self::default())
    }

    /// Decrypts an optional AXCE/AXEK envelope and returns manifest plaintext.
    pub fn decrypt_bytes(&self, env: &mut OsEnv, raw: &[u8]) -> Result<Vec<u8>, AgentError> {
        if raw.len() >= 8 {
            let magic = u32::from_le_bytes(raw[0..4].try_into().unwrap());
            let version = u32::from_le_bytes(raw[4..8].try_into().unwrap());
            if magic == ENVELOPE_MAGIC && version == ENVELOPE_VERSION {
                let Some(key) = self.key else {
                    return Err(AgentError::InvalidArgument(
                        "encrypted manifest/blob requires --key".to_string(),
                    ));
                };
                if raw.len() < 8 + axion_crypto::NONCE_SIZE + 16 {
                    return Err(AgentError::InvalidArgument(
                        "truncated encrypted envelope".to_string(),
                    ));
                }
                let header_len = 8 + axion_crypto::NONCE_SIZE;
                let mut nonce = [0u8; axion_crypto::NONCE_SIZE];
                nonce.copy_from_slice(&raw[8..header_len]);
                return open_bytes(&key, &nonce, &raw[..header_len], &raw[header_len..])
                    .map_err(|e| AgentError::InvalidArgument(format!("decryption failed: {e}")));
            }
            if magic == ENVELOPE_KEY_MAGIC && version == ENVELOPE_KEY_VERSION {
                let Some(provider) = self.provider.as_ref() else {
                    return Err(AgentError::InvalidArgument(
                        "key-envelope manifest/blob requires --key-file or --key-env".to_string(),
                    ));
                };
                return envelope_open(env, provider.as_ref(), BACKUP_AAD, raw)
                    .map_err(|e| AgentError::InvalidArgument(format!("decryption failed: {e}")));
            }
        }
        Ok(raw.to_vec())
    }

    /// Decrypts (when needed), decodes, and validates a manifest's fields/schemas.
    pub fn validate_manifest_raw(
        &self,
        env: &mut OsEnv,
        raw: &[u8],
    ) -> Result<BackupManifest, AgentError> {
        let plain = self.decrypt_bytes(env, raw)?;
        let manifest = axion_backup::decode_manifest_bytes(&plain)?;
        for schema in &manifest.schemas {
            TableSchema::decode(&schema.encoded).map_err(|err| {
                AgentError::InvalidArgument(format!(
                    "manifest schema {:?} is invalid: {err}",
                    schema.name
                ))
            })?;
        }
        for entry in &manifest.files {
            let expected = expected_blob_name(entry);
            if expected != entry.blob {
                return Err(AgentError::InvalidArgument(format!(
                    "manifest blob reference {} does not match checksum metadata (expected {expected})",
                    entry.blob
                )));
            }
        }
        Ok(manifest)
    }

    /// Validates backup blob bytes against a manifest entry (size, CRC32C, FNV-64).
    pub fn verify_blob_bytes(
        &self,
        env: &mut OsEnv,
        entry: &BackupFileEntry,
        raw: &[u8],
    ) -> Result<(), AgentError> {
        let expected = expected_blob_name(entry);
        if expected != entry.blob {
            return Err(AgentError::InvalidArgument(format!(
                "blob {} does not match manifest checksum metadata",
                entry.blob
            )));
        }
        let plain = if entry.encrypted {
            self.decrypt_bytes(env, raw)?
        } else {
            raw.to_vec()
        };
        if plain.len() as u64 != entry.size {
            return Err(AgentError::InvalidArgument(format!(
                "blob {} size mismatch: expected {}, got {}",
                entry.blob,
                entry.size,
                plain.len()
            )));
        }
        if crc32c(&plain) != entry.crc32c {
            return Err(AgentError::InvalidArgument(format!(
                "blob {} CRC32C mismatch",
                entry.blob
            )));
        }
        if fnv64(&plain) != entry.fnv64 {
            return Err(AgentError::InvalidArgument(format!(
                "blob {} FNV64 mismatch",
                entry.blob
            )));
        }
        Ok(())
    }
}

// Keep the backup crate's AAD literal in one place for key-envelope decryption.
const BACKUP_AAD: &[u8] = BACKUP_ENVELOPE_AAD;

pub(crate) fn expected_blob_name(entry: &BackupFileEntry) -> String {
    format!(
        "{}-{:016x}-{:08x}-{:016x}",
        if entry.encrypted { 'e' } else { 'p' },
        entry.size,
        entry.crc32c,
        entry.fnv64
    )
}

pub(crate) fn fnv64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

pub fn parse_hex_key(raw: &str) -> Result<CryptoKey, String> {
    let raw = raw.trim();
    if raw.len() != 64 {
        return Err(format!(
            "key must be exactly 64 hex characters (got {})",
            raw.len()
        ));
    }
    if !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("key contains non-hex characters".to_string());
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16)
            .map_err(|_| "invalid hex in key".to_string())?;
    }
    Ok(key)
}

pub(crate) fn valid_blob_name(blob: &str) -> bool {
    !blob.is_empty()
        && blob.len() <= 128
        && !blob.contains("..")
        && blob
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn manifest_file_name(id: u64) -> String {
    format!("{id:016}.manifest")
}

pub(crate) fn parse_manifest_id(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".manifest")?;
    if stem.len() != 16 || !stem.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(stem, 16).ok().filter(|id| *id > 0)
}

// ---- Framing (stable protocol v1) ----
// Every frame: u32 BE payload length followed by payload.
// Payload byte 0 is the message type; the rest is type-specific.
// All integers are big-endian; strings are u32 BE length + UTF-8 bytes.

pub(crate) fn encode_frame(msg_type: u8, payload: &[u8]) -> Result<Vec<u8>, AgentError> {
    let len = payload.len() + 1;
    if len > MAX_FRAME_LEN {
        return Err(AgentError::Protocol(format!(
            "frame payload too large ({len} > {MAX_FRAME_LEN})"
        )));
    }
    let mut out = Vec::with_capacity(4 + len);
    out.extend_from_slice(&(len as u32).to_be_bytes());
    out.push(msg_type);
    out.extend_from_slice(payload);
    Ok(out)
}

pub(crate) fn write_frame<W: Write + ?Sized>(
    stream: &mut W,
    msg_type: u8,
    payload: &[u8],
) -> Result<(), AgentError> {
    let frame = encode_frame(msg_type, payload)?;
    stream.write_all(&frame)?;
    Ok(())
}

pub(crate) fn read_frame<R: Read + ?Sized>(stream: &mut R) -> Result<(u8, Vec<u8>), AgentError> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_LEN {
        return Err(AgentError::Protocol(format!(
            "invalid frame length {len} (max {MAX_FRAME_LEN})"
        )));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    let msg_type = payload[0];
    payload.remove(0);
    Ok((msg_type, payload))
}

pub(crate) fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_be_bytes());
}
pub(crate) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}
pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_be_bytes());
}
pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), AgentError> {
    if bytes.len() > MAX_FRAME_LEN {
        return Err(AgentError::Protocol("string too long".to_string()));
    }
    put_u32(
        out,
        u32::try_from(bytes.len())
            .map_err(|_| AgentError::Protocol("string length overflow".to_string()))?,
    );
    out.extend_from_slice(bytes);
    Ok(())
}
pub(crate) fn put_str(out: &mut Vec<u8>, value: &str) -> Result<(), AgentError> {
    put_bytes(out, value.as_bytes())
}

pub(crate) struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }
    pub(crate) fn raw(&mut self, len: usize) -> Result<&'a [u8], AgentError> {
        self.take(len)
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], AgentError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| AgentError::Protocol("length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(AgentError::Protocol("truncated payload".to_string()));
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    pub(crate) fn u8(&mut self) -> Result<u8, AgentError> {
        Ok(self.take(1)?[0])
    }
    pub(crate) fn u16(&mut self) -> Result<u16, AgentError> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub(crate) fn u32(&mut self) -> Result<u32, AgentError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub(crate) fn u64(&mut self) -> Result<u64, AgentError> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub(crate) fn string(&mut self, max_len: usize) -> Result<String, AgentError> {
        let len = self.u32()? as usize;
        if len > max_len {
            return Err(AgentError::Protocol(format!(
                "string length {len} exceeds limit {max_len}"
            )));
        }
        let raw = self.take(len)?;
        String::from_utf8(raw.to_vec())
            .map_err(|_| AgentError::Protocol("invalid UTF-8 string".to_string()))
    }
    pub(crate) fn bytes(&mut self, max_len: usize) -> Result<Vec<u8>, AgentError> {
        let len = self.u32()? as usize;
        if len > max_len {
            return Err(AgentError::Protocol(format!(
                "byte length {len} exceeds limit {max_len}"
            )));
        }
        Ok(self.take(len)?.to_vec())
    }
    pub(crate) fn finish(self) -> Result<(), AgentError> {
        if self.remaining() != 0 {
            return Err(AgentError::Protocol("trailing payload bytes".to_string()));
        }
        Ok(())
    }
}

pub(crate) fn encode_error(code: u16, msg: &str) -> Vec<u8> {
    let mut out = Vec::new();
    put_u16(&mut out, code);
    let trimmed: String = msg.chars().take(512).collect();
    put_str(&mut out, &trimmed).unwrap_or_default();
    out
}

pub(crate) fn decode_error(payload: &[u8]) -> (u16, String) {
    let mut c = Cursor::new(payload);
    let code = c.u16().unwrap_or(ERR_INTERNAL);
    let msg = c
        .string(1024)
        .unwrap_or_else(|_| "server error".to_string());
    (code, msg)
}

pub(crate) fn map_server_error(code: u16, msg: String) -> AgentError {
    match code {
        ERR_UNAUTHORIZED => AgentError::Auth(msg),
        ERR_NOT_FOUND => AgentError::NotFound(msg),
        ERR_FENCED => AgentError::Fenced(msg),
        ERR_BAD_REQUEST | ERR_TOO_LARGE | ERR_VERSION | ERR_BAD_MAGIC => {
            AgentError::Protocol(format!("server error {code}: {msg}"))
        }
        _ => AgentError::Protocol(format!("server error {code}: {msg}")),
    }
}

// ---- Standby checkpoint state ----

const STATE_MAGIC: &[u8; 8] = b"AXDRST01";
const STATE_VERSION: u32 = 2;
const STATE_V1_BODY_LEN: usize = 28;
const STATE_V2_BODY_LEN: usize = 37;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StandbyState {
    pub last_backup_id: u64,
    pub pending_backup_id: u64,
    pub next_file_index: u64,
    pub epoch: u64,
    pub promoted: bool,
}

pub(crate) fn encode_state(state: &StandbyState) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + STATE_V2_BODY_LEN + 4);
    out.extend_from_slice(STATE_MAGIC);
    let mut body = Vec::with_capacity(STATE_V2_BODY_LEN);
    put_u32(&mut body, STATE_VERSION);
    put_u64(&mut body, state.last_backup_id);
    put_u64(&mut body, state.pending_backup_id);
    put_u64(&mut body, state.next_file_index);
    put_u64(&mut body, state.epoch);
    body.push(u8::from(state.promoted));
    let crc = crc32c(&body);
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

pub(crate) fn decode_state(bytes: &[u8]) -> Result<StandbyState, AgentError> {
    if &bytes.get(..8).unwrap_or_default() != STATE_MAGIC {
        return Err(AgentError::InvalidArgument(
            "invalid DR standby state file (bad magic/length)".to_string(),
        ));
    }
    let body_len = match bytes.len() {
        n if n == 8 + STATE_V1_BODY_LEN + 4 => STATE_V1_BODY_LEN,
        n if n == 8 + STATE_V2_BODY_LEN + 4 => STATE_V2_BODY_LEN,
        _ => {
            return Err(AgentError::InvalidArgument(
                "invalid DR standby state file (bad magic/length)".to_string(),
            ))
        }
    };
    let body = &bytes[8..8 + body_len];
    let stored_crc = u32::from_le_bytes(bytes[8 + body_len..].try_into().unwrap());
    if crc32c(body) != stored_crc {
        return Err(AgentError::InvalidArgument(
            "corrupt DR standby state file (CRC mismatch)".to_string(),
        ));
    }
    let mut c = Cursor::new(body);
    let version = c.u32()?;
    if version != 1 && version != STATE_VERSION {
        return Err(AgentError::InvalidArgument(format!(
            "unsupported DR standby state version {version}"
        )));
    }
    let last_backup_id = c.u64()?;
    let pending_backup_id = c.u64()?;
    let next_file_index = c.u64()?;
    let (epoch, promoted) = if version == 1 {
        (0, false)
    } else {
        (c.u64()?, c.u8()? != 0)
    };
    Ok(StandbyState {
        last_backup_id,
        pending_backup_id,
        next_file_index,
        epoch,
        promoted,
    })
}

pub(crate) fn load_state(path: &Path) -> Result<StandbyState, AgentError> {
    if !path.exists() {
        return Ok(StandbyState::default());
    }
    let bytes = std::fs::read(path)?;
    decode_state(&bytes)
}

pub(crate) fn persist_state(path: &Path, state: &StandbyState) -> Result<(), AgentError> {
    write_atomic(path, &encode_state(state))
}

pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), AgentError> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| AgentError::InvalidArgument("invalid target path".to_string()))?;
    let tmp = path.with_file_name(format!(".{file_name}.{}.tmp", std::process::id()));
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(AgentError::Io(err));
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    Ok(())
}

/// Exclusive advisory lock on a shared lease file (no-op on non-Unix).
pub struct LeaseLock {
    #[cfg(unix)]
    file: std::fs::File,
    #[cfg(not(unix))]
    _private: (),
}

impl LeaseLock {
    /// Tries to acquire the lease without blocking; `Conflict` means another holder owns it.
    pub fn acquire(path: &Path) -> Result<Self, AgentError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        #[cfg(unix)]
        {
            use std::io;
            use std::os::unix::io::AsRawFd;
            let file = std::fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(path)?;
            let rc = unsafe { unix::flock(file.as_raw_fd(), unix::LOCK_EX | unix::LOCK_NB) };
            if rc == 0 {
                return Ok(Self { file });
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Err(AgentError::Conflict(format!(
                    "lease file {} is held by another process",
                    path.display()
                )));
            }
            return Err(AgentError::Io(err));
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Ok(Self { _private: () })
        }
    }
}

impl Drop for LeaseLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let _ = unix::flock(self.file.as_raw_fd(), unix::LOCK_UN);
            }
        }
    }
}

/// Advisory exclusive flock on `<data_dir>/.axion.lock` (no-op on non-Unix).
pub struct DataDirLock {
    #[cfg(unix)]
    file: std::fs::File,
    #[cfg(not(unix))]
    _private: (),
}

pub const LOCK_FILE_NAME: &str = ".axion.lock";

impl DataDirLock {
    pub fn acquire(data_dir: &Path) -> Result<Self, AgentError> {
        std::fs::create_dir_all(data_dir)?;
        let lock_path = data_dir.join(LOCK_FILE_NAME);
        #[cfg(unix)]
        {
            use std::io;
            use std::os::unix::io::AsRawFd;
            let file = std::fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&lock_path)?;
            loop {
                let rc = unsafe { unix::flock(file.as_raw_fd(), unix::LOCK_EX | unix::LOCK_NB) };
                if rc == 0 {
                    return Ok(Self { file });
                }
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    return Err(AgentError::Conflict(format!(
                        "data directory {} is locked by another AxionDB process",
                        data_dir.display()
                    )));
                }
                return Err(AgentError::Io(err));
            }
        }
        #[cfg(not(unix))]
        {
            let _ = lock_path;
            Ok(Self { _private: () })
        }
    }
}

impl Drop for DataDirLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let _ = unix::flock(self.file.as_raw_fd(), unix::LOCK_UN);
            }
        }
    }
}

#[cfg(unix)]
mod unix {
    extern "C" {
        pub fn flock(fd: i32, operation: i32) -> i32;
    }
    pub const LOCK_EX: i32 = 2;
    pub const LOCK_NB: i32 = 4;
    pub const LOCK_UN: i32 = 8;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secre"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"secret", b"secret-with-longer-length"));
        assert!(!constant_time_eq(b"secret-with-longer-length", b"secret"));
    }

    #[test]
    fn state_roundtrip_and_corruption_rejected() {
        let state = StandbyState {
            last_backup_id: 7,
            pending_backup_id: 8,
            next_file_index: 3,
            epoch: 5,
            promoted: true,
        };
        let bytes = encode_state(&state);
        assert_eq!(decode_state(&bytes).unwrap(), state);
        let mut bad = bytes.clone();
        bad[12] ^= 0x01;
        assert!(decode_state(&bad).is_err());
        let mut short = bytes;
        short.pop();
        assert!(decode_state(&short).is_err());
    }

    #[test]
    fn frame_roundtrip_limits() {
        let frame = encode_frame(MSG_HEALTH, b"abc").unwrap();
        assert_eq!(frame[0..4], [0, 0, 0, 4]);
        assert_eq!(frame[4], MSG_HEALTH);
        assert!(encode_frame(MSG_HEALTH, &vec![0u8; MAX_FRAME_LEN]).is_err());
    }

    #[test]
    fn blob_name_validation() {
        assert!(valid_blob_name(
            "p-0000000000000010-12345678-0000000000000001"
        ));
        assert!(valid_blob_name("e-10-12345678-1"));
        assert!(!valid_blob_name("../x"));
        assert!(!valid_blob_name("a/b"));
        assert!(!valid_blob_name(""));
    }

    #[test]
    fn manifest_ids() {
        assert_eq!(parse_manifest_id("0000000000000001.manifest"), Some(1));
        assert_eq!(parse_manifest_id("0000000000000000.manifest"), None);
        assert_eq!(parse_manifest_id("foo.manifest"), None);
        assert_eq!(parse_manifest_id("0000000000000001.manifest.tmp"), None);
    }
}
