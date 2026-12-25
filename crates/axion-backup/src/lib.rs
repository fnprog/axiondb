//! Full/incremental backup, restore, PITR, retention, and optional envelope encryption
//! for AxionDB storage engines over the `Environment` abstraction.
//!
//! A repository stores content-addressed blobs and self-contained manifests:
//! - `{repo}/blobs/{blob_key}` holds file bytes (optionally `axion-crypto` encrypted).
//! - `{repo}/manifests/{id:016}.manifest` is the atomic commit point for a backup.
//!
//! Incremental backups reuse blobs from earlier backups in the same repository while
//! each manifest remains independently restorable. Physical files are copied with
//! checksum verification, and restore writes staged `.tmp` files before renaming.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axion_crypto::{
    decrypt_file, decrypt_file_envelope, encrypt_file_envelope_with_algorithm,
    encrypt_file_with_algorithm, is_key_envelope, is_raw_envelope, CryptoAlgorithm, CryptoKey,
    EncryptedEnv, KeyProvider,
};
use axion_hal::{crc32c, Environment, IoError, IoResult, OsEnv, StorageFile, VirtualTimestamp};
use axion_schema::{SchemaError, TableEngine, TableSchema};
use axion_storage::{RowStore, StorageEngine};
use axion_wal::Wal;

pub mod dr;
mod rewrap;

pub use dr::{
    DrCheckpoint, DrConfig, DrReplicator, PendingBackup, PromotionReport, ReplicationStep,
};
pub use rewrap::{rewrap_repository, rewrap_repository_with_options, RewrapOptions, RewrapReport};

pub const MANIFEST_MAGIC: u32 = 0x4158_424B; // "AXBK"
pub const MANIFEST_VERSION: u32 = 1;
const MANIFEST_FIXED_HEADER: usize = 8;
const MAX_RETRIES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupError {
    Io(IoError),
    MalformedManifest(String),
    UnsupportedVersion(u32),
    CorruptBackup(String),
    NotFound(String),
    Encryption(String),
    Schema(String),
    InvalidArgument(String),
    Cancelled,
}

impl fmt::Display for BackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackupError::Io(err) => write!(f, "backup I/O error: {err}"),
            BackupError::MalformedManifest(msg) => write!(f, "malformed backup manifest: {msg}"),
            BackupError::UnsupportedVersion(v) => {
                write!(f, "unsupported backup manifest version {v}")
            }
            BackupError::CorruptBackup(msg) => write!(f, "corrupt backup: {msg}"),
            BackupError::NotFound(msg) => write!(f, "backup not found: {msg}"),
            BackupError::Encryption(msg) => write!(f, "backup encryption error: {msg}"),
            BackupError::Schema(msg) => write!(f, "backup schema error: {msg}"),
            BackupError::InvalidArgument(msg) => write!(f, "invalid backup argument: {msg}"),
            BackupError::Cancelled => write!(f, "backup cancelled"),
        }
    }
}

impl std::error::Error for BackupError {}

impl From<IoError> for BackupError {
    fn from(err: IoError) -> Self {
        BackupError::Io(err)
    }
}

impl From<SchemaError> for BackupError {
    fn from(err: SchemaError) -> Self {
        match err {
            SchemaError::Io(io) => BackupError::Io(io),
            other => BackupError::Schema(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupKind {
    Full,
    Incremental,
}

impl BackupKind {
    fn tag(self) -> u8 {
        match self {
            BackupKind::Full => 0,
            BackupKind::Incremental => 1,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, BackupError> {
        match tag {
            0 => Ok(BackupKind::Full),
            1 => Ok(BackupKind::Incremental),
            other => Err(BackupError::MalformedManifest(format!(
                "unknown backup kind tag {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupFileKind {
    Manifest,
    Sst,
    Wal,
    Snapshot,
    Other,
    /// Data-directory sidecar (for example deterministic graph snapshot/WAL files).
    Sidecar,
}

impl BackupFileKind {
    fn tag(self) -> u8 {
        match self {
            BackupFileKind::Manifest => 0,
            BackupFileKind::Sst => 1,
            BackupFileKind::Wal => 2,
            BackupFileKind::Snapshot => 3,
            BackupFileKind::Other => 4,
            BackupFileKind::Sidecar => 5,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, BackupError> {
        match tag {
            0 => Ok(BackupFileKind::Manifest),
            1 => Ok(BackupFileKind::Sst),
            2 => Ok(BackupFileKind::Wal),
            3 => Ok(BackupFileKind::Snapshot),
            4 => Ok(BackupFileKind::Other),
            5 => Ok(BackupFileKind::Sidecar),
            other => Err(BackupError::MalformedManifest(format!(
                "unknown backup file kind tag {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupSchema {
    pub name: String,
    pub encoded: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupFileEntry {
    pub suffix: String,
    pub kind: BackupFileKind,
    /// Plaintext size in bytes.
    pub size: u64,
    pub crc32c: u32,
    pub fnv64: u64,
    pub blob: String,
    pub encrypted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupManifest {
    pub format_version: u32,
    pub backup_id: u64,
    pub parent_id: Option<u64>,
    pub chain_id: u64,
    pub kind: BackupKind,
    pub checkpoint_lsn: u64,
    pub backup_lsn: u64,
    pub wal_generation: u64,
    pub created_at_tick: u64,
    pub catalog_format_version: u32,
    pub schema_version: u64,
    pub catalog_fingerprint: u64,
    pub schemas: Vec<BackupSchema>,
    pub files: Vec<BackupFileEntry>,
}

#[derive(Clone)]
pub struct BackupOptions {
    /// Reuse unchanged blobs from the latest backup in the repository when possible.
    pub incremental: bool,
    pub key: Option<CryptoKey>,
    /// Optional envelope-encryption key provider (takes precedence over `key`).
    pub key_provider: Option<Arc<dyn KeyProvider>>,
    /// Cipher for newly written backup objects. `None` preserves the legacy default
    /// (XChaCha20-Poly1305 for raw keys, the provider's configured default for providers).
    pub algorithm: Option<CryptoAlgorithm>,
}

impl Default for BackupOptions {
    fn default() -> Self {
        Self {
            incremental: false,
            key: None,
            key_provider: None,
            algorithm: None,
        }
    }
}

impl fmt::Debug for BackupOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackupOptions")
            .field("incremental", &self.incremental)
            .field("key", &self.key.is_some())
            .field(
                "key_provider",
                &self.key_provider.as_ref().map(|p| p.active_key_id().ok()),
            )
            .field("algorithm", &self.algorithm)
            .finish()
    }
}

impl PartialEq for BackupOptions {
    fn eq(&self, other: &Self) -> bool {
        self.incremental == other.incremental
            && self.key == other.key
            && self.algorithm == other.algorithm
            && match (&self.key_provider, &other.key_provider) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.active_key_id().ok() == b.active_key_id().ok() && a.key_ids() == b.key_ids()
                }
                _ => false,
            }
    }
}

impl Eq for BackupOptions {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupResult {
    pub manifest: BackupManifest,
    pub blobs_written: usize,
    pub blobs_reused: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupPhase {
    Preparing,
    Staging,
    Copying,
    Committing,
    Complete,
}

impl BackupPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            BackupPhase::Preparing => "preparing",
            BackupPhase::Staging => "staging",
            BackupPhase::Copying => "copying",
            BackupPhase::Committing => "committing",
            BackupPhase::Complete => "complete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupProgress {
    pub phase: BackupPhase,
    /// Files processed so far.
    pub files: usize,
    /// Plaintext bytes processed so far.
    pub bytes: u64,
    pub blobs_written: usize,
    pub blobs_reused: usize,
}

#[derive(Clone, Default)]
pub struct RestoreOptions {
    pub backup_id: Option<u64>,
    /// Restore to this WAL LSN (truncates the restored WAL segment if needed).
    pub target_lsn: Option<u64>,
    pub key: Option<CryptoKey>,
    /// Optional envelope-decryption key provider (takes precedence over `key`).
    pub key_provider: Option<Arc<dyn KeyProvider>>,
}

impl fmt::Debug for RestoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestoreOptions")
            .field("backup_id", &self.backup_id)
            .field("target_lsn", &self.target_lsn)
            .field("key", &self.key.is_some())
            .field(
                "key_provider",
                &self.key_provider.as_ref().map(|p| p.active_key_id().ok()),
            )
            .finish()
    }
}

impl PartialEq for RestoreOptions {
    fn eq(&self, other: &Self) -> bool {
        self.backup_id == other.backup_id
            && self.target_lsn == other.target_lsn
            && self.key == other.key
            && match (&self.key_provider, &other.key_provider) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.active_key_id().ok() == b.active_key_id().ok() && a.key_ids() == b.key_ids()
                }
                _ => false,
            }
    }
}

impl Eq for RestoreOptions {}

/// Internal encryption source resolved from backup options or legacy raw keys.
#[derive(Clone, Copy)]
enum KeyRef<'a> {
    None,
    Raw(&'a CryptoKey),
    Provider(&'a dyn KeyProvider),
}

impl<'a> KeyRef<'a> {
    fn from_key(key: Option<&'a CryptoKey>) -> Self {
        match key {
            Some(key) => KeyRef::Raw(key),
            None => KeyRef::None,
        }
    }
}

const BACKUP_ENVELOPE_AAD: &[u8] = b"axion-backup-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub backup_id: u64,
    pub target_prefix: String,
    pub files_written: usize,
    pub bytes_written: u64,
    pub restored_lsn: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationReport {
    pub backup_id: u64,
    pub files: usize,
    pub bytes: u64,
    pub encrypted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneReport {
    pub removed_backups: Vec<u64>,
    pub removed_blobs: usize,
    pub removed_temp_files: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub keep_last: usize,
}

impl RetentionPolicy {
    pub fn new(keep_last: usize) -> Self {
        Self { keep_last }
    }

    pub fn prune<R: Environment>(
        &self,
        repo_env: &mut R,
        repo_prefix: &str,
        key: Option<&CryptoKey>,
    ) -> Result<PruneReport, BackupError> {
        prune_backups(repo_env, repo_prefix, self.keep_last, key)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackupSchedule {
    pub interval_ticks: u64,
    pub next_due_tick: u64,
    pub retention: RetentionPolicy,
}

impl BackupSchedule {
    pub fn new(
        now: VirtualTimestamp,
        interval_ticks: u64,
        retention: RetentionPolicy,
    ) -> Result<Self, BackupError> {
        if interval_ticks == 0 {
            return Err(BackupError::InvalidArgument(
                "backup schedule interval_ticks must be >= 1".to_string(),
            ));
        }
        Ok(Self {
            interval_ticks,
            next_due_tick: now.as_ticks().saturating_add(interval_ticks),
            retention,
        })
    }

    pub fn due_at(&self, now: VirtualTimestamp) -> bool {
        now.as_ticks() >= self.next_due_tick
    }

    /// Advances the next due tick past `now` after a backup run.
    pub fn record_run(&mut self, now: VirtualTimestamp) {
        let interval = self.interval_ticks.max(1);
        let mut next = self.next_due_tick;
        while next <= now.as_ticks() {
            match next.checked_add(interval) {
                Some(v) => next = v,
                None => {
                    next = u64::MAX;
                    break;
                }
            }
        }
        self.next_due_tick = next;
    }
}

fn retry_interrupted<T, F: FnMut() -> IoResult<T>>(mut f: F) -> IoResult<T> {
    for _ in 0..MAX_RETRIES {
        match f() {
            Err(IoError::Interrupted) => continue,
            other => return other,
        }
    }
    Err(IoError::Interrupted)
}

fn read_storage_file<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    if !env.file_exists(path) {
        return Err(IoError::NotFound);
    }
    retry_interrupted(|| {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len_usize = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("file too large".to_string()))?;
        let mut bytes = vec![0u8; len_usize];
        if len_usize > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        Ok(bytes)
    })
}

fn write_synced_file<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    retry_interrupted(|| {
        let mut file = env.open_file(path)?;
        file.set_len(0)?;
        file.write_all_at(0, bytes)?;
        file.sync_all()?;
        Ok(())
    })
}

fn rename_retry<E: Environment>(env: &mut E, from: &str, to: &str) -> IoResult<()> {
    retry_interrupted(|| match env.rename_file(from, to) {
        Err(IoError::NotFound) if env.file_exists(to) && !env.file_exists(from) => Ok(()),
        other => other,
    })
}

fn write_file_atomic<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    let tmp = format!("{path}.tmp");
    retry_interrupted(|| {
        write_synced_file(env, &tmp, bytes)?;
        rename_retry(env, &tmp, path)
    })
}

fn is_envelope(bytes: &[u8]) -> bool {
    is_raw_envelope(bytes) || is_key_envelope(bytes)
}

fn write_maybe_encrypted<E: Environment>(
    env: &mut E,
    path: &str,
    key: KeyRef<'_>,
    algorithm: CryptoAlgorithm,
    plaintext: &[u8],
) -> IoResult<()> {
    match key {
        KeyRef::Raw(key) => {
            let key = *key;
            retry_interrupted(|| {
                encrypt_file_with_algorithm(env, path, &key, algorithm, plaintext).map(|_| ())
            })
        }
        KeyRef::Provider(provider) => retry_interrupted(|| {
            encrypt_file_envelope_with_algorithm(
                env,
                path,
                provider,
                algorithm,
                BACKUP_ENVELOPE_AAD,
                plaintext,
            )
            .map(|_| ())
        }),
        KeyRef::None => write_file_atomic(env, path, plaintext),
    }
}

fn fnv64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn blob_key(size: u64, crc: u32, fnv: u64, encrypted: bool) -> String {
    format!(
        "{}-{:016x}-{:08x}-{:016x}",
        if encrypted { 'e' } else { 'p' },
        size,
        crc,
        fnv
    )
}

fn clean_prefix(prefix: &str) -> &str {
    prefix.trim_end_matches('/')
}

/// Storage prefixes are repository file-name prefixes; reject path traversal and
/// separators. Empty is allowed for a repository rooted at the environment root.
pub(crate) fn validate_prefix(prefix: &str) -> Result<(), BackupError> {
    if prefix.is_empty() {
        return Ok(());
    }
    if prefix.len() > 256 {
        return Err(BackupError::InvalidArgument(
            "backup prefix exceeds 256 bytes".to_string(),
        ));
    }
    if prefix == "." || prefix == ".." {
        return Err(BackupError::InvalidArgument(format!(
            "invalid backup prefix {prefix:?}"
        )));
    }
    if prefix
        .bytes()
        .any(|b| b == b'/' || b == b'\\' || b == 0 || b.is_ascii_control())
    {
        return Err(BackupError::InvalidArgument(format!(
            "invalid backup prefix {prefix:?}: path separators and control characters are not allowed"
        )));
    }
    Ok(())
}

fn join_repo(prefix: &str, rel: &str) -> String {
    let prefix = clean_prefix(prefix);
    if prefix.is_empty() {
        rel.to_string()
    } else {
        format!("{prefix}/{rel}")
    }
}

fn manifests_dir(repo_prefix: &str) -> String {
    join_repo(repo_prefix, "manifests")
}

fn blobs_dir(repo_prefix: &str) -> String {
    join_repo(repo_prefix, "blobs")
}

fn manifest_path(repo_prefix: &str, id: u64) -> String {
    format!("{}/{:016}.manifest", manifests_dir(repo_prefix), id)
}

fn blob_path(repo_prefix: &str, blob: &str) -> String {
    format!("{}/{}", blobs_dir(repo_prefix), blob)
}

fn put_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), BackupError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| BackupError::InvalidArgument("field exceeds u32::MAX bytes".to_string()))?;
    put_u32(out, len);
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_str(out: &mut Vec<u8>, value: &str) -> Result<(), BackupError> {
    put_bytes(out, value.as_bytes())
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], BackupError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| BackupError::MalformedManifest("length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(BackupError::MalformedManifest(
                "truncated manifest".to_string(),
            ));
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, BackupError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, BackupError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, BackupError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn bytes(&mut self) -> Result<Vec<u8>, BackupError> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn string(&mut self) -> Result<String, BackupError> {
        let raw = self.bytes()?;
        String::from_utf8(raw)
            .map_err(|_| BackupError::MalformedManifest("invalid UTF-8 string".to_string()))
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }
}

fn valid_suffix(suffix: &str) -> bool {
    suffix.len() > 1
        && suffix.len() <= 256
        && (suffix.starts_with('.') || suffix.starts_with("graph."))
        && !suffix.contains("..")
        && suffix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn valid_blob_name(blob: &str) -> bool {
    !blob.is_empty()
        && blob.len() <= 128
        && !blob.contains("..")
        && blob
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn validate_manifest_fields(m: &BackupManifest) -> Result<(), BackupError> {
    if m.format_version != MANIFEST_VERSION {
        return Err(BackupError::UnsupportedVersion(m.format_version));
    }
    if m.backup_id == 0 || m.chain_id == 0 || m.wal_generation == 0 {
        return Err(BackupError::MalformedManifest(
            "backup id, chain id, and WAL generation must be >= 1".to_string(),
        ));
    }
    match (m.kind, m.parent_id) {
        (BackupKind::Full, None) => {}
        (BackupKind::Incremental, Some(parent)) if parent >= 1 && parent < m.backup_id => {}
        _ => {
            return Err(BackupError::MalformedManifest(
                "backup kind and parent id are inconsistent".to_string(),
            ))
        }
    }
    if m.backup_lsn < m.checkpoint_lsn {
        return Err(BackupError::MalformedManifest(
            "backup_lsn precedes checkpoint_lsn".to_string(),
        ));
    }
    let mut suffixes = BTreeSet::new();
    for entry in &m.files {
        if !valid_suffix(&entry.suffix) {
            return Err(BackupError::MalformedManifest(format!(
                "invalid file suffix {:?}",
                entry.suffix
            )));
        }
        if !suffixes.insert(entry.suffix.clone()) {
            return Err(BackupError::MalformedManifest(format!(
                "duplicate file suffix {:?}",
                entry.suffix
            )));
        }
        if !valid_blob_name(&entry.blob) {
            return Err(BackupError::MalformedManifest(format!(
                "invalid blob name {:?}",
                entry.blob
            )));
        }
        let kind_ok = match entry.kind {
            BackupFileKind::Manifest => entry.suffix == ".manifest",
            BackupFileKind::Sst => entry.suffix.starts_with(".sst."),
            BackupFileKind::Wal => entry.suffix.starts_with(".wal."),
            BackupFileKind::Snapshot => entry.suffix.starts_with(".snap."),
            BackupFileKind::Other => true,
            BackupFileKind::Sidecar => {
                entry.suffix.starts_with("graph.") && !entry.suffix.contains('/')
            }
        };
        if !kind_ok {
            return Err(BackupError::MalformedManifest(format!(
                "file kind {:?} does not match suffix {:?}",
                entry.kind, entry.suffix
            )));
        }
    }
    Ok(())
}

pub fn encode_manifest_bytes(manifest: &BackupManifest) -> Result<Vec<u8>, BackupError> {
    validate_manifest_fields(manifest)?;
    let mut out = Vec::with_capacity(256);
    put_u32(&mut out, MANIFEST_MAGIC);
    put_u32(&mut out, manifest.format_version);
    put_u64(&mut out, manifest.backup_id);
    put_u64(&mut out, manifest.parent_id.unwrap_or(0));
    put_u64(&mut out, manifest.chain_id);
    put_u8(&mut out, manifest.kind.tag());
    put_u64(&mut out, manifest.checkpoint_lsn);
    put_u64(&mut out, manifest.backup_lsn);
    put_u64(&mut out, manifest.wal_generation);
    put_u64(&mut out, manifest.created_at_tick);
    put_u32(&mut out, manifest.catalog_format_version);
    put_u64(&mut out, manifest.schema_version);
    put_u64(&mut out, manifest.catalog_fingerprint);
    put_u32(
        &mut out,
        u32::try_from(manifest.schemas.len())
            .map_err(|_| BackupError::InvalidArgument("too many schemas".to_string()))?,
    );
    for schema in &manifest.schemas {
        put_str(&mut out, &schema.name)?;
        put_bytes(&mut out, &schema.encoded)?;
    }
    put_u32(
        &mut out,
        u32::try_from(manifest.files.len())
            .map_err(|_| BackupError::InvalidArgument("too many files".to_string()))?,
    );
    for entry in &manifest.files {
        put_str(&mut out, &entry.suffix)?;
        put_u8(&mut out, entry.kind.tag());
        put_u64(&mut out, entry.size);
        put_u32(&mut out, entry.crc32c);
        put_u64(&mut out, entry.fnv64);
        put_str(&mut out, &entry.blob)?;
        put_u8(&mut out, u8::from(entry.encrypted));
    }
    let crc = crc32c(&out);
    put_u32(&mut out, crc);
    Ok(out)
}

pub fn decode_manifest_bytes(bytes: &[u8]) -> Result<BackupManifest, BackupError> {
    if bytes.len() < MANIFEST_FIXED_HEADER + 4 {
        return Err(BackupError::MalformedManifest(
            "backup manifest too small".to_string(),
        ));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if crc32c(&bytes[..body_len]) != stored_crc {
        return Err(BackupError::MalformedManifest(
            "manifest CRC32C mismatch".to_string(),
        ));
    }
    let mut cursor = Cursor::new(&bytes[..body_len]);
    let magic = cursor.u32()?;
    if magic != MANIFEST_MAGIC {
        return Err(BackupError::MalformedManifest(
            "invalid backup manifest magic".to_string(),
        ));
    }
    let format_version = cursor.u32()?;
    if format_version != MANIFEST_VERSION {
        return Err(BackupError::UnsupportedVersion(format_version));
    }
    let backup_id = cursor.u64()?;
    let parent_raw = cursor.u64()?;
    let parent_id = if parent_raw == 0 {
        None
    } else {
        Some(parent_raw)
    };
    let chain_id = cursor.u64()?;
    let kind = BackupKind::from_tag(cursor.u8()?)?;
    let checkpoint_lsn = cursor.u64()?;
    let backup_lsn = cursor.u64()?;
    let wal_generation = cursor.u64()?;
    let created_at_tick = cursor.u64()?;
    let catalog_format_version = cursor.u32()?;
    let schema_version = cursor.u64()?;
    let catalog_fingerprint = cursor.u64()?;
    let schema_count = cursor.u32()? as usize;
    if schema_count > 1_000_000 {
        return Err(BackupError::MalformedManifest(
            "unreasonable schema count".to_string(),
        ));
    }
    let mut schemas = Vec::with_capacity(schema_count.min(1024));
    for _ in 0..schema_count {
        schemas.push(BackupSchema {
            name: cursor.string()?,
            encoded: cursor.bytes()?,
        });
    }
    let file_count = cursor.u32()? as usize;
    if file_count > 1_000_000 {
        return Err(BackupError::MalformedManifest(
            "unreasonable file count".to_string(),
        ));
    }
    let mut files = Vec::with_capacity(file_count.min(1024));
    for _ in 0..file_count {
        let suffix = cursor.string()?;
        let kind = BackupFileKind::from_tag(cursor.u8()?)?;
        let size = cursor.u64()?;
        let crc = cursor.u32()?;
        let fnv = cursor.u64()?;
        let blob = cursor.string()?;
        let encrypted = match cursor.u8()? {
            0 => false,
            1 => true,
            other => {
                return Err(BackupError::MalformedManifest(format!(
                    "invalid encrypted flag {other}"
                )))
            }
        };
        files.push(BackupFileEntry {
            suffix,
            kind,
            size,
            crc32c: crc,
            fnv64: fnv,
            blob,
            encrypted,
        });
    }
    if cursor.remaining() != 0 {
        return Err(BackupError::MalformedManifest(
            "trailing bytes in backup manifest".to_string(),
        ));
    }
    let manifest = BackupManifest {
        format_version,
        backup_id,
        parent_id,
        chain_id,
        kind,
        checkpoint_lsn,
        backup_lsn,
        wal_generation,
        created_at_tick,
        catalog_format_version,
        schema_version,
        catalog_fingerprint,
        schemas,
        files,
    };
    validate_manifest_fields(&manifest)?;
    Ok(manifest)
}

fn load_manifest_at<R: Environment>(
    repo_env: &mut R,
    path: &str,
    key: KeyRef<'_>,
) -> Result<BackupManifest, BackupError> {
    if !repo_env.file_exists(path) {
        return Err(BackupError::NotFound(path.to_string()));
    }
    let bytes = match key {
        KeyRef::Raw(key) => {
            let raw = read_storage_file(repo_env, path)?;
            if is_envelope(&raw) {
                decrypt_file(repo_env, path, key).map_err(|err| {
                    BackupError::Encryption(format!("failed to decrypt manifest {path}: {err}"))
                })?
            } else {
                raw
            }
        }
        KeyRef::Provider(provider) => {
            let raw = read_storage_file(repo_env, path)?;
            if is_envelope(&raw) {
                decrypt_file_envelope(repo_env, path, provider, BACKUP_ENVELOPE_AAD).map_err(
                    |err| {
                        BackupError::Encryption(format!("failed to decrypt manifest {path}: {err}"))
                    },
                )?
            } else {
                raw
            }
        }
        KeyRef::None => {
            let raw = read_storage_file(repo_env, path)?;
            if is_envelope(&raw) {
                return Err(BackupError::Encryption(format!(
                    "manifest {path} is encrypted; provide decryption key"
                )));
            }
            raw
        }
    };
    decode_manifest_bytes(&bytes)
}

fn read_blob_plain<R: Environment>(
    repo_env: &mut R,
    blob_file: &str,
    encrypted: bool,
    key: KeyRef<'_>,
) -> Result<Vec<u8>, BackupError> {
    if !repo_env.file_exists(blob_file) {
        return Err(BackupError::CorruptBackup(format!(
            "missing blob {blob_file}"
        )));
    }
    if encrypted {
        match key {
            KeyRef::Raw(key) => decrypt_file(repo_env, blob_file, key).map_err(|err| {
                BackupError::CorruptBackup(format!(
                    "encrypted blob {blob_file} failed authentication: {err}"
                ))
            }),
            KeyRef::Provider(provider) => {
                decrypt_file_envelope(repo_env, blob_file, provider, BACKUP_ENVELOPE_AAD).map_err(
                    |err| {
                        BackupError::CorruptBackup(format!(
                            "encrypted blob {blob_file} failed authentication: {err}"
                        ))
                    },
                )
            }
            KeyRef::None => Err(BackupError::Encryption(format!(
                "blob {blob_file} is encrypted; provide key"
            ))),
        }
    } else {
        read_storage_file(repo_env, blob_file).map_err(BackupError::Io)
    }
}

fn load_blob_entry<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    entry: &BackupFileEntry,
    key: KeyRef<'_>,
) -> Result<Vec<u8>, BackupError> {
    let expected_blob = blob_key(entry.size, entry.crc32c, entry.fnv64, entry.encrypted);
    if expected_blob != entry.blob {
        return Err(BackupError::CorruptBackup(format!(
            "blob reference {} does not match checksum metadata",
            entry.blob
        )));
    }
    let path = blob_path(repo_prefix, &entry.blob);
    let plain = read_blob_plain(repo_env, &path, entry.encrypted, key)?;
    if plain.len() as u64 != entry.size {
        return Err(BackupError::CorruptBackup(format!(
            "blob {} size mismatch: expected {}, got {}",
            entry.blob,
            entry.size,
            plain.len()
        )));
    }
    if crc32c(&plain) != entry.crc32c {
        return Err(BackupError::CorruptBackup(format!(
            "blob {} CRC32C mismatch",
            entry.blob
        )));
    }
    if fnv64(&plain) != entry.fnv64 {
        return Err(BackupError::CorruptBackup(format!(
            "blob {} FNV64 mismatch",
            entry.blob
        )));
    }
    Ok(plain)
}

fn validate_manifest_schemas(manifest: &BackupManifest) -> Result<(), BackupError> {
    for schema in &manifest.schemas {
        TableSchema::decode(&schema.encoded).map_err(|err| {
            BackupError::CorruptBackup(format!(
                "manifest schema {:?} is invalid: {err}",
                schema.name
            ))
        })?;
    }
    Ok(())
}

pub fn list_backups<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    key: Option<&CryptoKey>,
) -> Result<Vec<BackupManifest>, BackupError> {
    list_backups_keyed(repo_env, repo_prefix, KeyRef::from_key(key))
}

/// Lists manifests decrypting envelope-encrypted manifests through `provider`.
pub fn list_backups_with_provider<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    provider: &dyn KeyProvider,
) -> Result<Vec<BackupManifest>, BackupError> {
    list_backups_keyed(repo_env, repo_prefix, KeyRef::Provider(provider))
}

/// Lists manifests using the same key/key-provider selection as a backup operation.
pub fn list_backups_with_options<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
) -> Result<Vec<BackupManifest>, BackupError> {
    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    list_backups_keyed(repo_env, repo_prefix, key_ref)
}

fn list_backups_keyed<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    key: KeyRef<'_>,
) -> Result<Vec<BackupManifest>, BackupError> {
    validate_prefix(repo_prefix)?;
    let dir = manifests_dir(repo_prefix);
    let dir_prefix = format!("{dir}/");
    let mut paths: Vec<String> = repo_env
        .list_files()
        .into_iter()
        .filter(|path| path.starts_with(&dir_prefix) && path.ends_with(".manifest"))
        .collect();
    paths.sort();
    let mut out = Vec::with_capacity(paths.len());
    let mut seen_ids = BTreeSet::new();
    for path in paths {
        let manifest = load_manifest_at(repo_env, &path, key)?;
        if !seen_ids.insert(manifest.backup_id) {
            return Err(BackupError::CorruptBackup(format!(
                "duplicate backup id {} in repository",
                manifest.backup_id
            )));
        }
        out.push(manifest);
    }
    out.sort_by_key(|m| m.backup_id);
    Ok(out)
}

#[derive(Clone)]
struct SourceFileSpec {
    suffix: String,
    kind: BackupFileKind,
    path: String,
}

/// Snapshot metadata captured under the engine lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupMetadata {
    pub checkpoint_lsn: u64,
    pub backup_lsn: u64,
    pub wal_generation: u64,
    pub created_at_tick: u64,
    pub catalog_format_version: u32,
    pub schema_version: u64,
    pub catalog_fingerprint: u64,
    pub schemas: Vec<BackupSchema>,
}

fn report_progress(
    progress: &mut dyn FnMut(&BackupProgress) -> bool,
    phase: BackupPhase,
    files: usize,
    bytes: u64,
    blobs_written: usize,
    blobs_reused: usize,
) -> Result<(), BackupError> {
    let update = BackupProgress {
        phase,
        files,
        bytes,
        blobs_written,
        blobs_reused,
    };
    if progress(&update) {
        Ok(())
    } else {
        Err(BackupError::Cancelled)
    }
}

fn create_backup<S: Environment, R: Environment>(
    source_env: &mut S,
    repo_env: &mut R,
    repo_prefix: &str,
    metadata: BackupMetadata,
    mut source_files: Vec<SourceFileSpec>,
    options: &BackupOptions,
    progress: &mut dyn FnMut(&BackupProgress) -> bool,
    emit_preparing: bool,
) -> Result<BackupResult, BackupError> {
    validate_prefix(repo_prefix)?;
    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    let encryption_algorithm = options
        .algorithm
        .unwrap_or_else(|| match &options.key_provider {
            Some(provider) => provider.algorithm(),
            None => CryptoAlgorithm::XChaCha20Poly1305,
        });
    let existing = list_backups_keyed(repo_env, repo_prefix, key_ref)?;
    let latest = existing.last();
    let next_id = match latest {
        Some(m) => m
            .backup_id
            .checked_add(1)
            .ok_or_else(|| BackupError::InvalidArgument("backup id overflow".to_string()))?,
        None => 1,
    };
    let (parent_id, chain_id, kind) = if options.incremental {
        match latest {
            Some(parent) => (
                Some(parent.backup_id),
                parent.chain_id,
                BackupKind::Incremental,
            ),
            None => (None, next_id, BackupKind::Full),
        }
    } else {
        (None, next_id, BackupKind::Full)
    };
    let reuse_existing = kind == BackupKind::Incremental;
    let encrypted = options.key.is_some() || options.key_provider.is_some();

    source_files.sort_by(|a, b| a.suffix.cmp(&b.suffix));
    let mut entries = Vec::with_capacity(source_files.len());
    let mut blobs_written = 0usize;
    let mut blobs_reused = 0usize;
    let mut processed_files = 0usize;
    let mut processed_bytes = 0u64;
    if emit_preparing {
        report_progress(progress, BackupPhase::Preparing, 0, 0, 0, 0)?;
    }
    for spec in source_files {
        if !valid_suffix(&spec.suffix) {
            return Err(BackupError::InvalidArgument(format!(
                "invalid source suffix {:?}",
                spec.suffix
            )));
        }
        let data = read_storage_file(source_env, &spec.path).map_err(|err| {
            BackupError::CorruptBackup(format!("failed to read source file {}: {err}", spec.path))
        })?;
        let size = data.len() as u64;
        let crc = crc32c(&data);
        let fnv = fnv64(&data);
        let key_name = blob_key(size, crc, fnv, encrypted);
        let dest = blob_path(repo_prefix, &key_name);
        let mut write = true;
        if reuse_existing && repo_env.file_exists(&dest) {
            if let Ok(existing_data) = read_blob_plain(repo_env, &dest, encrypted, key_ref) {
                if existing_data == data {
                    write = false;
                }
            }
        }
        if write {
            write_maybe_encrypted(repo_env, &dest, key_ref, encryption_algorithm, &data)?;
            blobs_written += 1;
        } else {
            blobs_reused += 1;
        }
        entries.push(BackupFileEntry {
            suffix: spec.suffix,
            kind: spec.kind,
            size,
            crc32c: crc,
            fnv64: fnv,
            blob: key_name,
            encrypted,
        });
        processed_files += 1;
        processed_bytes = processed_bytes.saturating_add(size);
        report_progress(
            progress,
            BackupPhase::Copying,
            processed_files,
            processed_bytes,
            blobs_written,
            blobs_reused,
        )?;
    }
    // A cancelled backup must never commit a manifest; unreferenced blobs may remain.
    report_progress(
        progress,
        BackupPhase::Committing,
        processed_files,
        processed_bytes,
        blobs_written,
        blobs_reused,
    )?;
    let manifest = BackupManifest {
        format_version: MANIFEST_VERSION,
        backup_id: next_id,
        parent_id,
        chain_id,
        kind,
        checkpoint_lsn: metadata.checkpoint_lsn,
        backup_lsn: metadata.backup_lsn,
        wal_generation: metadata.wal_generation,
        created_at_tick: metadata.created_at_tick,
        catalog_format_version: metadata.catalog_format_version,
        schema_version: metadata.schema_version,
        catalog_fingerprint: metadata.catalog_fingerprint,
        schemas: metadata.schemas,
        files: entries,
    };
    let encoded = encode_manifest_bytes(&manifest)?;
    let path = manifest_path(repo_prefix, next_id);
    write_maybe_encrypted(repo_env, &path, key_ref, encryption_algorithm, &encoded)?;
    let _ = progress(&BackupProgress {
        phase: BackupPhase::Complete,
        files: processed_files,
        bytes: processed_bytes,
        blobs_written,
        blobs_reused,
    });
    Ok(BackupResult {
        manifest,
        blobs_written,
        blobs_reused,
    })
}

/// Creates a consistent online backup of an open `TableEngine`. The engine's WAL is synced
/// and its physical LSM manifest/SST/WAL files plus catalog schemas are captured while the
/// engine remains open; no shutdown or exclusive dump is required.
///
/// `source_env` may be a distinct read environment (plaintext or `EncryptedEnv`) rooted at
/// the same data directory as `engine`; only physical file reads use it.
pub fn backup_table_engine<S: Environment, E: Environment, R: Environment>(
    source_env: &mut S,
    engine: &mut TableEngine<E>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
) -> Result<BackupResult, BackupError> {
    backup_table_engine_with_progress(source_env, engine, repo_env, repo_prefix, options, |_| true)
}

/// Same as `backup_table_engine`, reporting progress and supporting cooperative
/// cancellation: returning `false` from `progress` stops between files/blobs with
/// `BackupError::Cancelled` before any manifest is committed.
pub fn backup_table_engine_with_progress<S: Environment, E: Environment, R: Environment, F>(
    source_env: &mut S,
    engine: &mut TableEngine<E>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
    mut progress: F,
) -> Result<BackupResult, BackupError>
where
    F: FnMut(&BackupProgress) -> bool,
{
    if engine.any_transaction_active() {
        return Err(BackupError::InvalidArgument(
            "cannot create a backup while a transaction is active".to_string(),
        ));
    }
    engine.store_mut().flush()?;
    let checkpoint_lsn = engine.store().checkpoint_lsn();
    let backup_lsn = engine.store().latest_lsn();
    let wal_generation = engine.store().wal_generation();
    let catalog = engine.catalog_info()?;
    let mut schemas = Vec::new();
    for name in engine.list_tables()? {
        let schema = engine.get_table(&name)?;
        schemas.push(BackupSchema {
            name,
            encoded: schema.encode(),
        });
    }
    schemas.sort_by(|a, b| a.name.cmp(&b.name));

    // Caller prefix path construction; `prefix` is not stored in the manifest, only suffixes.
    let prefix = table_engine_prefix(engine);
    let mut files = Vec::new();
    let manifest_suffix = ".manifest";
    let manifest_source = format!("{prefix}{manifest_suffix}");
    if source_env.file_exists(&manifest_source) {
        files.push(SourceFileSpec {
            suffix: manifest_suffix.to_string(),
            kind: BackupFileKind::Manifest,
            path: manifest_source,
        });
    }
    for id in engine.store().active_sst_ids() {
        let suffix = format!(".sst.{id:016x}");
        let path = format!("{prefix}{suffix}");
        files.push(SourceFileSpec {
            suffix,
            kind: BackupFileKind::Sst,
            path,
        });
    }
    let wal_suffix = format!(".wal.{wal_generation:016x}");
    files.push(SourceFileSpec {
        suffix: wal_suffix.clone(),
        kind: BackupFileKind::Wal,
        path: format!("{prefix}{wal_suffix}"),
    });
    for sidecar in ["graph.snap", "graph.wal"] {
        if source_env.file_exists(sidecar) {
            files.push(SourceFileSpec {
                suffix: sidecar.to_string(),
                kind: BackupFileKind::Sidecar,
                path: sidecar.to_string(),
            });
        }
    }
    let metadata = BackupMetadata {
        checkpoint_lsn,
        backup_lsn,
        wal_generation,
        created_at_tick: source_env.now().as_ticks(),
        catalog_format_version: catalog.format_version,
        schema_version: catalog.schema_version,
        catalog_fingerprint: catalog.fingerprint,
        schemas,
    };
    create_backup(
        source_env,
        repo_env,
        repo_prefix,
        metadata,
        files,
        options,
        &mut progress,
        true,
    )
}

static STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn fs_error(context: &str, err: std::io::Error) -> BackupError {
    BackupError::Io(IoError::Other(format!("{context}: {err}")))
}

struct StageDir {
    path: PathBuf,
}

impl StageDir {
    fn create(source_root: &Path) -> Result<Self, BackupError> {
        let mut candidates = Vec::new();
        if let Some(parent) = source_root.parent().filter(|p| !p.as_os_str().is_empty()) {
            candidates.push(parent.to_path_buf());
        }
        candidates.push(std::env::temp_dir());
        let name_root = source_root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("axion");
        for attempt in 0..32 {
            let seq = STAGE_COUNTER.fetch_add(1, Ordering::SeqCst);
            let parent = &candidates[(attempt as usize) % candidates.len()];
            let candidate = parent.join(format!(
                ".{name_root}.backup-stage-{}-{seq}",
                std::process::id()
            ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&candidate) {
                Ok(()) => return Ok(Self { path: candidate }),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => continue,
            }
        }
        Err(fs_error(
            "failed to create backup staging directory",
            std::io::Error::new(std::io::ErrorKind::Other, "no writable staging location"),
        ))
    }
}

impl StageDir {
    fn into_path(mut self) -> PathBuf {
        std::mem::take(&mut self.path)
    }
}

impl Drop for StageDir {
    fn drop(&mut self) {
        if !self.path.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

/// A consistent, staged on-disk snapshot of an engine's active files and metadata.
///
/// Created under the engine lock by [`prepare_table_engine_backup`]; the staging
/// directory is removed automatically when this value is dropped (including on
/// cancellation or failed commit).
pub struct PreparedBackup {
    metadata: BackupMetadata,
    files: Vec<SourceFileSpec>,
    staging_dir: PathBuf,
    data_key: Option<CryptoKey>,
}

impl fmt::Debug for PreparedBackup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedBackup")
            .field("metadata", &self.metadata)
            .field("files", &self.files.len())
            .field("staging_dir", &self.staging_dir)
            .field("data_key_configured", &self.data_key.is_some())
            .finish()
    }
}

impl PreparedBackup {
    pub fn metadata(&self) -> &BackupMetadata {
        &self.metadata
    }

    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    pub fn file_count(&self) -> usize {
        self.files.len()
    }
}

impl Drop for PreparedBackup {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.staging_dir);
    }
}

fn stage_engine_file(
    source_root: &Path,
    staging_root: &Path,
    spec: &SourceFileSpec,
    immutable: bool,
) -> Result<u64, BackupError> {
    let src = source_root.join(&spec.path);
    let dst = staging_root.join(&spec.path);
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            fs_error(
                &format!("failed to create staging directory {}", parent.display()),
                err,
            )
        })?;
    }
    let meta = fs::metadata(&src).map_err(|err| {
        BackupError::CorruptBackup(format!(
            "failed to stat source file {}: {err}",
            src.display()
        ))
    })?;
    if immutable {
        match fs::hard_link(&src, &dst) {
            Ok(()) => return Ok(meta.len()),
            Err(_) => {}
        }
    }
    fs::copy(&src, &dst).map_err(|err| {
        BackupError::CorruptBackup(format!(
            "failed to stage source file {}: {err}",
            src.display()
        ))
    })?;
    // Mutable files (WAL/manifest) and copy fallbacks are self-contained staged copies.
    if !immutable {
        if let Ok(file) = fs::OpenOptions::new().write(true).open(&dst) {
            let _ = file.sync_all();
        }
    }
    Ok(meta.len())
}

/// Captures a consistent snapshot of an engine's active physical files while the caller
/// holds the engine exclusive lock, without copying blob contents into the repository.
///
/// The engine WAL is flushed/synced, metadata/catalog are captured, immutable SSTs are
/// hardlinked (or copied on cross-device/permission fallback) and mutable manifest/WAL
/// files are copied into a per-job staging directory. For an encrypted data directory
/// (`data_key = Some`), raw encrypted file bytes are preserved untouched and read back
/// through an `EncryptedEnv` using the same key at commit time.
pub fn prepare_table_engine_backup<E: Environment>(
    engine: &mut TableEngine<E>,
    source_root: &Path,
    data_key: Option<CryptoKey>,
    progress: &mut dyn FnMut(&BackupProgress) -> bool,
) -> Result<PreparedBackup, BackupError> {
    if engine.any_transaction_active() {
        return Err(BackupError::InvalidArgument(
            "cannot create a backup while a transaction is active".to_string(),
        ));
    }
    if !source_root.is_dir() {
        return Err(BackupError::InvalidArgument(format!(
            "backup source directory {} is not a directory",
            source_root.display()
        )));
    }
    report_progress(progress, BackupPhase::Preparing, 0, 0, 0, 0)?;
    engine.store_mut().flush()?;
    let checkpoint_lsn = engine.store().checkpoint_lsn();
    let backup_lsn = engine.store().latest_lsn();
    let wal_generation = engine.store().wal_generation();
    let catalog = engine.catalog_info()?;
    let mut schemas = Vec::new();
    for name in engine.list_tables()? {
        let schema = engine.get_table(&name)?;
        schemas.push(BackupSchema {
            name,
            encoded: schema.encode(),
        });
    }
    schemas.sort_by(|a, b| a.name.cmp(&b.name));
    let prefix = table_engine_prefix(engine);
    let mut files = Vec::new();
    let manifest_suffix = ".manifest";
    let manifest_source = format!("{prefix}{manifest_suffix}");
    if source_root.join(&manifest_source).is_file() {
        files.push(SourceFileSpec {
            suffix: manifest_suffix.to_string(),
            kind: BackupFileKind::Manifest,
            path: manifest_source,
        });
    }
    for id in engine.store().active_sst_ids() {
        let suffix = format!(".sst.{id:016x}");
        let path = format!("{prefix}{suffix}");
        files.push(SourceFileSpec {
            suffix,
            kind: BackupFileKind::Sst,
            path,
        });
    }
    let wal_suffix = format!(".wal.{wal_generation:016x}");
    files.push(SourceFileSpec {
        suffix: wal_suffix.clone(),
        kind: BackupFileKind::Wal,
        path: format!("{prefix}{wal_suffix}"),
    });
    for sidecar in ["graph.snap", "graph.wal"] {
        if source_root.join(sidecar).is_file() {
            files.push(SourceFileSpec {
                suffix: sidecar.to_string(),
                kind: BackupFileKind::Sidecar,
                path: sidecar.to_string(),
            });
        }
    }
    let metadata = BackupMetadata {
        checkpoint_lsn,
        backup_lsn,
        wal_generation,
        created_at_tick: 0,
        catalog_format_version: catalog.format_version,
        schema_version: catalog.schema_version,
        catalog_fingerprint: catalog.fingerprint,
        schemas,
    };
    let stage_dir = StageDir::create(source_root)?;
    let total = files.len();
    let mut staged_bytes = 0u64;
    for (idx, spec) in files.iter().enumerate() {
        let immutable = spec.kind == BackupFileKind::Sst;
        staged_bytes = staged_bytes.saturating_add(stage_engine_file(
            source_root,
            &stage_dir.path,
            spec,
            immutable,
        )?);
        report_progress(progress, BackupPhase::Staging, idx + 1, staged_bytes, 0, 0)?;
    }
    if total == 0 {
        report_progress(progress, BackupPhase::Staging, 0, 0, 0, 0)?;
    }
    // Disarm the guard: PreparedBackup now owns staging cleanup.
    let staging_dir = stage_dir.into_path();
    Ok(PreparedBackup {
        metadata,
        files,
        staging_dir,
        data_key,
    })
}

/// Copies a [`PreparedBackup`] into the backup repository outside the engine lock.
///
/// Progress reports `copying`, `committing`, and `complete`; cancellation returns
/// `BackupError::Cancelled` without committing a manifest. The staged snapshot is
/// always removed before returning.
pub fn commit_prepared_backup<R: Environment, F>(
    prepared: PreparedBackup,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
    mut progress: F,
) -> Result<BackupResult, BackupError>
where
    F: FnMut(&BackupProgress) -> bool,
{
    let metadata = prepared.metadata.clone();
    let files = prepared.files.clone();
    let staging_dir = prepared.staging_dir.clone();
    let data_key = prepared.data_key;
    let result = if let Some(key) = data_key {
        let os = OsEnv::new(staging_dir.clone())?;
        let mut staged_env = EncryptedEnv::new(os, key);
        create_backup(
            &mut staged_env,
            repo_env,
            repo_prefix,
            metadata,
            files,
            options,
            &mut progress,
            false,
        )
    } else {
        let mut staged_env = OsEnv::new(staging_dir.clone())?;
        create_backup(
            &mut staged_env,
            repo_env,
            repo_prefix,
            metadata,
            files,
            options,
            &mut progress,
            false,
        )
    };
    drop(prepared);
    result
}

// Prefixes are not exposed on TableEngine; keep the path built in one place via an
// environment-level wrapper added below.
fn table_engine_prefix<E: Environment>(engine: &TableEngine<E>) -> String {
    engine.store().storage_prefix().to_string()
}

/// Online backup for a `TableEngine` opened with `open_owned*`: temporarily borrows the
/// engine's own (possibly encrypted) environment for consistent file reads and always
/// restores it before returning.
pub fn backup_table_engine_owned<E: Environment, R: Environment>(
    engine: &mut TableEngine<E>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
) -> Result<BackupResult, BackupError> {
    backup_table_engine_owned_with_progress(engine, repo_env, repo_prefix, options, |_| true)
}

/// Progress/cancellation variant of `backup_table_engine_owned`.
pub fn backup_table_engine_owned_with_progress<E: Environment, R: Environment, F>(
    engine: &mut TableEngine<E>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
    mut progress: F,
) -> Result<BackupResult, BackupError>
where
    F: FnMut(&BackupProgress) -> bool,
{
    let mut source_env = engine.take_owned_env().ok_or_else(|| {
        BackupError::InvalidArgument(
            "engine does not own an Environment; provide a read source Environment".to_string(),
        )
    })?;
    let result = backup_table_engine_with_progress(
        &mut source_env,
        engine,
        repo_env,
        repo_prefix,
        options,
        &mut progress,
    );
    engine.restore_owned_env(source_env);
    result
}

/// Creates a consistent backup of an open `RowStore` including its current snapshot
/// (`{prefix}.snap.{lsn}`), manifest, and active WAL segment.
pub fn backup_row_store<S: Environment, R: Environment>(
    source_env: &mut S,
    store: &mut RowStore<S>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
) -> Result<BackupResult, BackupError> {
    backup_row_store_with_progress(source_env, store, repo_env, repo_prefix, options, |_| true)
}

/// Progress/cancellation variant of `backup_row_store`.
pub fn backup_row_store_with_progress<S: Environment, R: Environment, F>(
    source_env: &mut S,
    store: &mut RowStore<S>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
    mut progress: F,
) -> Result<BackupResult, BackupError>
where
    F: FnMut(&BackupProgress) -> bool,
{
    store.flush()?;
    let checkpoint_lsn = store.checkpoint_lsn();
    let wal_generation = store.wal_generation();
    let backup_lsn = store.latest_lsn();
    let prefix = store.storage_prefix().to_string();
    let mut files = Vec::new();
    let manifest_suffix = ".manifest";
    let manifest_source = format!("{prefix}{manifest_suffix}");
    if source_env.file_exists(&manifest_source) {
        files.push(SourceFileSpec {
            suffix: manifest_suffix.to_string(),
            kind: BackupFileKind::Manifest,
            path: manifest_source,
        });
    }
    if checkpoint_lsn > 0 {
        let suffix = format!(".snap.{checkpoint_lsn:016x}");
        files.push(SourceFileSpec {
            path: format!("{prefix}{suffix}"),
            suffix,
            kind: BackupFileKind::Snapshot,
        });
    }
    let wal_suffix = format!(".wal.{wal_generation:016x}");
    files.push(SourceFileSpec {
        path: format!("{prefix}{wal_suffix}"),
        suffix: wal_suffix,
        kind: BackupFileKind::Wal,
    });
    let metadata = BackupMetadata {
        checkpoint_lsn,
        backup_lsn,
        wal_generation,
        created_at_tick: source_env.now().as_ticks(),
        catalog_format_version: 0,
        schema_version: 0,
        catalog_fingerprint: 0,
        schemas: Vec::new(),
    };
    create_backup(
        source_env,
        repo_env,
        repo_prefix,
        metadata,
        files,
        options,
        &mut progress,
        true,
    )
}

fn select_manifest_for_restore<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    options: &RestoreOptions,
) -> Result<BackupManifest, BackupError> {
    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    select_manifest_for_restore_keyed(
        repo_env,
        repo_prefix,
        options.backup_id,
        options.target_lsn,
        key_ref,
    )
}

fn select_manifest_for_restore_keyed<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    target_lsn: Option<u64>,
    key_ref: KeyRef<'_>,
) -> Result<BackupManifest, BackupError> {
    validate_prefix(repo_prefix)?;
    if let Some(backup_id) = backup_id {
        let manifest = load_manifest_at(repo_env, &manifest_path(repo_prefix, backup_id), key_ref)?;
        if let Some(target_lsn) = target_lsn {
            if target_lsn < manifest.checkpoint_lsn || target_lsn > manifest.backup_lsn {
                return Err(BackupError::InvalidArgument(format!(
                    "target LSN {target_lsn} is outside backup {} range [{}..={}]",
                    manifest.backup_id, manifest.checkpoint_lsn, manifest.backup_lsn
                )));
            }
        }
        return Ok(manifest);
    }
    if let Some(target_lsn) = target_lsn {
        let all = list_backups_keyed(repo_env, repo_prefix, key_ref)?;
        let mut best: Option<BackupManifest> = None;
        for manifest in all {
            if manifest.checkpoint_lsn <= target_lsn && target_lsn <= manifest.backup_lsn {
                if best
                    .as_ref()
                    .map_or(true, |m| manifest.backup_id > m.backup_id)
                {
                    best = Some(manifest);
                }
            }
        }
        return best.ok_or_else(|| {
            BackupError::NotFound(format!(
                "no backup in repository covers target LSN {target_lsn}"
            ))
        });
    }
    let mut all = list_backups_keyed(repo_env, repo_prefix, key_ref)?;
    all.pop()
        .ok_or_else(|| BackupError::NotFound("repository contains no backups".to_string()))
}

fn restored_entry_path(target_prefix: &str, entry: &BackupFileEntry) -> String {
    if entry.kind == BackupFileKind::Sidecar {
        entry.suffix.clone()
    } else {
        format!("{target_prefix}{}", entry.suffix)
    }
}

/// Restores a backup (or selected PITR LSN) into `target_prefix` on `target_env`.
/// All blobs are verified before staged files are renamed into place, and stale files
/// belonging to the target prefix are removed after the restore commits.
fn restore_manifest_payload<T: Environment>(
    target_env: &mut T,
    target_prefix: &str,
    manifest: &BackupManifest,
    loaded: Vec<(String, BackupFileKind, Vec<u8>)>,
    target_lsn: Option<u64>,
) -> Result<RestoreReport, BackupError> {
    let total_bytes: u64 = loaded.iter().map(|(_, _, data)| data.len() as u64).sum();

    let mut staged: Vec<(String, String, BackupFileKind)> = Vec::with_capacity(loaded.len());
    for (final_path, kind, data) in loaded {
        let tmp = format!("{final_path}.tmp");
        if let Err(err) = write_synced_file(target_env, &tmp, &data) {
            let _ = target_env.remove_file(&tmp);
            for (previous_tmp, _, _) in &staged {
                let _ = target_env.remove_file(previous_tmp);
            }
            return Err(BackupError::Io(err));
        }
        staged.push((tmp, final_path, kind));
    }

    let mut order: Vec<usize> = (0..staged.len())
        .filter(|&idx| staged[idx].2 != BackupFileKind::Manifest)
        .collect();
    order.extend((0..staged.len()).filter(|&idx| staged[idx].2 == BackupFileKind::Manifest));
    for idx in order {
        let (tmp, final_path, _) = &staged[idx];
        if let Err(err) = rename_retry(target_env, tmp, final_path) {
            for (remaining_tmp, _, _) in &staged {
                if target_env.file_exists(remaining_tmp) {
                    let _ = target_env.remove_file(remaining_tmp);
                }
            }
            return Err(BackupError::Io(err));
        }
    }

    if let Some(target_lsn) = target_lsn {
        if target_lsn < manifest.backup_lsn {
            let wal_entry = manifest
                .files
                .iter()
                .find(|entry| entry.kind == BackupFileKind::Wal)
                .ok_or_else(|| {
                    BackupError::CorruptBackup(
                        "backup has no WAL segment for point-in-time restore".to_string(),
                    )
                })?;
            let wal_path = format!("{target_prefix}{}", wal_entry.suffix);
            let start_lsn = manifest
                .checkpoint_lsn
                .checked_add(1)
                .ok_or_else(|| BackupError::CorruptBackup("checkpoint LSN overflow".to_string()))?;
            let (mut wal, _records, _stats) = Wal::open_from(target_env, &wal_path, start_lsn)?;
            wal.truncate_after(target_lsn)?;
        }
    }

    let keep_paths: BTreeSet<String> = manifest
        .files
        .iter()
        .map(|entry| restored_entry_path(target_prefix, entry))
        .collect();
    let owned_prefix = format!("{target_prefix}.");
    let stale: Vec<String> = target_env
        .list_files()
        .into_iter()
        .filter(|path| {
            ((path.starts_with(&owned_prefix))
                || ((path == "graph.snap" || path == "graph.wal") && !keep_paths.contains(path)))
                && !keep_paths.contains(path)
        })
        .collect();
    for path in stale {
        match target_env.remove_file(&path) {
            Ok(()) | Err(IoError::NotFound) => {}
            Err(err) => return Err(BackupError::Io(err)),
        }
    }

    Ok(RestoreReport {
        backup_id: manifest.backup_id,
        target_prefix: target_prefix.to_string(),
        files_written: manifest.files.len(),
        bytes_written: total_bytes,
        restored_lsn: target_lsn.unwrap_or(manifest.backup_lsn),
    })
}

pub fn restore_backup<R: Environment, T: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    target_env: &mut T,
    target_prefix: &str,
    options: &RestoreOptions,
) -> Result<RestoreReport, BackupError> {
    if target_prefix.is_empty() {
        return Err(BackupError::InvalidArgument(
            "restore target_prefix must not be empty".to_string(),
        ));
    }
    validate_prefix(target_prefix)?;
    let manifest = select_manifest_for_restore(repo_env, repo_prefix, options)?;
    validate_manifest_schemas(&manifest)?;

    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    let mut loaded: Vec<(String, BackupFileKind, Vec<u8>)> =
        Vec::with_capacity(manifest.files.len());
    for entry in &manifest.files {
        let data = load_blob_entry(repo_env, repo_prefix, entry, key_ref)?;
        loaded.push((restored_entry_path(target_prefix, entry), entry.kind, data));
    }
    restore_manifest_payload(
        target_env,
        target_prefix,
        &manifest,
        loaded,
        options.target_lsn,
    )
}

/// Restores a backup into `target_prefix` when repository and target live in the
/// same `Environment` (for example, standby promotion).
pub fn restore_backup_local<E: Environment>(
    env: &mut E,
    repo_prefix: &str,
    target_prefix: &str,
    options: &RestoreOptions,
) -> Result<RestoreReport, BackupError> {
    if target_prefix.is_empty() {
        return Err(BackupError::InvalidArgument(
            "restore target_prefix must not be empty".to_string(),
        ));
    }
    validate_prefix(target_prefix)?;
    let manifest = select_manifest_for_restore(env, repo_prefix, options)?;
    validate_manifest_schemas(&manifest)?;

    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    let mut loaded: Vec<(String, BackupFileKind, Vec<u8>)> =
        Vec::with_capacity(manifest.files.len());
    for entry in &manifest.files {
        let data = load_blob_entry(env, repo_prefix, entry, key_ref)?;
        loaded.push((restored_entry_path(target_prefix, entry), entry.kind, data));
    }
    restore_manifest_payload(env, target_prefix, &manifest, loaded, options.target_lsn)
}

pub fn verify_backup<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    key: Option<&CryptoKey>,
) -> Result<VerificationReport, BackupError> {
    verify_backup_keyed(repo_env, repo_prefix, backup_id, KeyRef::from_key(key))
}

/// Verifies an envelope-encrypted backup through `provider`.
pub fn verify_backup_with_provider<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    provider: &dyn KeyProvider,
) -> Result<VerificationReport, BackupError> {
    verify_backup_keyed(repo_env, repo_prefix, backup_id, KeyRef::Provider(provider))
}

fn verify_backup_keyed<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    key: KeyRef<'_>,
) -> Result<VerificationReport, BackupError> {
    let manifest = select_manifest_for_restore_keyed(repo_env, repo_prefix, backup_id, None, key)?;
    validate_manifest_schemas(&manifest)?;
    let mut bytes = 0u64;
    let mut any_encrypted = false;
    for entry in &manifest.files {
        let data = load_blob_entry(repo_env, repo_prefix, entry, key)?;
        bytes += data.len() as u64;
        any_encrypted |= entry.encrypted;
    }
    Ok(VerificationReport {
        backup_id: manifest.backup_id,
        files: manifest.files.len(),
        bytes,
        encrypted: any_encrypted,
    })
}

pub fn prune_backups<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    keep_last: usize,
    key: Option<&CryptoKey>,
) -> Result<PruneReport, BackupError> {
    prune_backups_keyed(repo_env, repo_prefix, keep_last, KeyRef::from_key(key))
}

/// Prunes an envelope-encrypted repository through `provider`.
pub fn prune_backups_with_provider<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    keep_last: usize,
    provider: &dyn KeyProvider,
) -> Result<PruneReport, BackupError> {
    prune_backups_keyed(repo_env, repo_prefix, keep_last, KeyRef::Provider(provider))
}

fn prune_backups_keyed<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    keep_last: usize,
    key: KeyRef<'_>,
) -> Result<PruneReport, BackupError> {
    if keep_last == 0 {
        return Err(BackupError::InvalidArgument(
            "retention keep_last must be >= 1".to_string(),
        ));
    }
    let all = list_backups_keyed(repo_env, repo_prefix, key)?;
    let remove_count = all.len().saturating_sub(keep_last);
    let mut removed_backups = Vec::with_capacity(remove_count);
    for manifest in &all[..remove_count] {
        let path = manifest_path(repo_prefix, manifest.backup_id);
        match repo_env.remove_file(&path) {
            Ok(()) | Err(IoError::NotFound) => {}
            Err(err) => return Err(BackupError::Io(err)),
        }
        removed_backups.push(manifest.backup_id);
    }
    let kept = &all[remove_count..];
    let mut referenced: BTreeSet<String> = BTreeSet::new();
    for manifest in kept {
        for entry in &manifest.files {
            referenced.insert(entry.blob.clone());
        }
    }
    let mut removed_blobs = 0usize;
    let mut removed_temp_files = 0usize;
    let manifests_prefix = format!("{}/", manifests_dir(repo_prefix));
    let blobs_prefix = format!("{}/", blobs_dir(repo_prefix));
    let files = repo_env.list_files();
    for path in files {
        if path.starts_with(&manifests_prefix) && path.ends_with(".tmp") {
            match repo_env.remove_file(&path) {
                Ok(()) | Err(IoError::NotFound) => removed_temp_files += 1,
                Err(err) => return Err(BackupError::Io(err)),
            }
        } else if let Some(name) = path.strip_prefix(&blobs_prefix) {
            if name.contains('/') {
                continue;
            }
            if name.ends_with(".tmp") {
                match repo_env.remove_file(&path) {
                    Ok(()) | Err(IoError::NotFound) => removed_temp_files += 1,
                    Err(err) => return Err(BackupError::Io(err)),
                }
            } else if !referenced.contains(name) {
                match repo_env.remove_file(&path) {
                    Ok(()) | Err(IoError::NotFound) => removed_blobs += 1,
                    Err(err) => return Err(BackupError::Io(err)),
                }
            }
        }
    }
    Ok(PruneReport {
        removed_backups,
        removed_blobs,
        removed_temp_files,
    })
}

/// Returns the parent-linked manifest chain for `backup_id` (or the latest backup)
/// in root-to-leaf order.
pub fn backup_chain<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    key: Option<&CryptoKey>,
) -> Result<Vec<BackupManifest>, BackupError> {
    backup_chain_keyed(repo_env, repo_prefix, backup_id, KeyRef::from_key(key))
}

/// Returns the manifest chain for an envelope-encrypted repository via `provider`.
pub fn backup_chain_with_provider<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    provider: &dyn KeyProvider,
) -> Result<Vec<BackupManifest>, BackupError> {
    backup_chain_keyed(repo_env, repo_prefix, backup_id, KeyRef::Provider(provider))
}

fn backup_chain_keyed<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    backup_id: Option<u64>,
    key: KeyRef<'_>,
) -> Result<Vec<BackupManifest>, BackupError> {
    let all = list_backups_keyed(repo_env, repo_prefix, key)?;
    let map: BTreeMap<u64, BackupManifest> = all.into_iter().map(|m| (m.backup_id, m)).collect();
    let start_id = match backup_id {
        Some(id) => id,
        None => *map
            .keys()
            .next_back()
            .ok_or_else(|| BackupError::NotFound("repository contains no backups".to_string()))?,
    };
    if !map.contains_key(&start_id) {
        return Err(BackupError::NotFound(format!(
            "backup manifest {start_id} not found"
        )));
    }
    let mut cursor = Some(start_id);
    let mut chain = Vec::new();
    let mut seen = BTreeSet::new();
    while let Some(id) = cursor {
        if !seen.insert(id) {
            return Err(BackupError::CorruptBackup(format!(
                "cycle detected in backup chain at {id}"
            )));
        }
        // A missing parent means older ancestry was removed by retention; each retained
        // manifest is self-contained, so the retained chain starts at this backup.
        let Some(manifest) = map.get(&id) else {
            break;
        };
        cursor = manifest.parent_id;
        chain.push(manifest.clone());
    }
    chain.reverse();
    Ok(chain)
}

/// Runs a due scheduled backup, applies retention pruning, and advances the schedule.
pub fn scheduled_table_backup<S: Environment, R: Environment>(
    source_env: &mut S,
    engine: &mut TableEngine<S>,
    repo_env: &mut R,
    repo_prefix: &str,
    options: &BackupOptions,
    schedule: &mut BackupSchedule,
) -> Result<Option<(BackupResult, PruneReport)>, BackupError> {
    let now = source_env.now();
    if !schedule.due_at(now) {
        return Ok(None);
    }
    let result = backup_table_engine(source_env, engine, repo_env, repo_prefix, options)?;
    let key_ref = match &options.key_provider {
        Some(provider) => KeyRef::Provider(provider.as_ref()),
        None => KeyRef::from_key(options.key.as_ref()),
    };
    let prune = prune_backups_keyed(repo_env, repo_prefix, schedule.retention.keep_last, key_ref)?;
    schedule.record_run(now);
    Ok(Some((result, prune)))
}
