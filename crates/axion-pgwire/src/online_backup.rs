//! Online backup configuration and execution hook for a live `PgServer`.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axion_backup::{
    backup_table_engine_with_progress, backup_table_engine_owned_with_progress,
    commit_prepared_backup, list_backups_with_options, prepare_table_engine_backup, BackupError,
    BackupKind, BackupManifest, BackupOptions, BackupProgress, BackupResult,
};
use axion_crypto::{CryptoKey, EncryptedEnv, KeyProvider};
use axion_hal::{Environment, OsEnv};
use axion_metrics::Metrics;
use axion_schema::TableEngine;

use crate::admin::json_escape;
use crate::audit::AuditLog;
use crate::auth::PgRole;
use crate::json::{parse_json, JsonValue};
use crate::persist;

pub const DEFAULT_MAX_JOB_HISTORY: usize = 100;

/// Online backup repository/encryption configuration for `PgServerConfig`.
#[derive(Clone)]
pub struct OnlineBackupConfig {
    pub repo_dir: PathBuf,
    /// Storage prefix metadata (default `"axion"`).
    pub prefix: String,
    pub incremental: bool,
    /// Default for `POST /backups` when the request omits `async` (default `false`).
    pub async_default: bool,
    /// Maximum terminal job records retained for `/backups/jobs` (default 100).
    pub max_job_history: usize,
    /// Raw 32-byte XChaCha20-Poly1305 backup key (mutually exclusive with `key_provider`).
    pub key: Option<CryptoKey>,
    /// Envelope backup key provider (takes precedence over `key` when both set).
    pub key_provider: Option<Arc<dyn KeyProvider>>,
    /// Optional data directory for a read source env when the engine does not own its env.
    pub source_data_dir: Option<PathBuf>,
    /// Optional at-rest data key for the fallback encrypted source environment.
    pub source_data_key: Option<CryptoKey>,
    /// Optional durable job history JSON file (loaded at bind, persisted atomically).
    pub jobs_file: Option<PathBuf>,
    /// Optional observer invoked with each backup progress update (tests/telemetry).
    pub progress_hook: Option<Arc<dyn Fn(&BackupProgress) + Send + Sync>>,
}

impl fmt::Debug for OnlineBackupConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnlineBackupConfig")
            .field("repo_dir", &self.repo_dir)
            .field("prefix", &self.prefix)
            .field("incremental", &self.incremental)
            .field("async_default", &self.async_default)
            .field("max_job_history", &self.max_job_history)
            .field("key_configured", &self.key.is_some())
            .field("key_provider", &self.key_provider.is_some())
            .field("source_data_dir", &self.source_data_dir)
            .field("source_data_key_configured", &self.source_data_key.is_some())
            .field("jobs_file", &self.jobs_file)
            .field("progress_hook", &self.progress_hook.is_some())
            .finish()
    }
}

impl OnlineBackupConfig {
    pub fn new(repo_dir: impl Into<PathBuf>) -> Self {
        Self {
            repo_dir: repo_dir.into(),
            prefix: "axion".to_string(),
            incremental: false,
            async_default: false,
            max_job_history: DEFAULT_MAX_JOB_HISTORY,
            key: None,
            key_provider: None,
            source_data_dir: None,
            source_data_key: None,
            jobs_file: None,
            progress_hook: None,
        }
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn with_incremental(mut self, incremental: bool) -> Self {
        self.incremental = incremental;
        self
    }

    pub fn with_async_default(mut self, async_default: bool) -> Self {
        self.async_default = async_default;
        self
    }

    pub fn with_max_job_history(mut self, max_job_history: usize) -> Self {
        self.max_job_history = max_job_history;
        self
    }

    pub fn with_key(mut self, key: CryptoKey) -> Self {
        self.key = Some(key);
        self.key_provider = None;
        self
    }

    pub fn with_key_provider(mut self, provider: Arc<dyn KeyProvider>) -> Self {
        self.key_provider = Some(provider);
        self.key = None;
        self
    }

    pub fn with_source_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Self {
        self.source_data_dir = Some(data_dir.into());
        self
    }

    pub fn with_source_data_key(mut self, key: CryptoKey) -> Self {
        self.source_data_key = Some(key);
        self
    }

    pub fn with_jobs_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.jobs_file = Some(path.into());
        self
    }

    pub fn with_progress_hook(
        mut self,
        hook: Arc<dyn Fn(&BackupProgress) + Send + Sync>,
    ) -> Self {
        self.progress_hook = Some(hook);
        self
    }

    fn backup_options(&self, incremental: bool) -> BackupOptions {
        BackupOptions {
            incremental,
            key: self.key,
            key_provider: self.key_provider.clone(),
            algorithm: None,
        }
    }

    fn location(&self) -> String {
        self.repo_dir.to_string_lossy().into_owned()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineBackupSummary {
    pub backup_id: u64,
    pub kind: BackupKind,
    pub checkpoint_lsn: u64,
    pub backup_lsn: u64,
    pub files: usize,
    pub blobs_written: usize,
    pub blobs_reused: usize,
}

impl OnlineBackupSummary {
    pub fn kind_str(&self) -> &'static str {
        match self.kind {
            BackupKind::Full => "full",
            BackupKind::Incremental => "incremental",
        }
    }

    pub fn to_json(&self) -> String {
        format!(
            "{{\"backup_id\":{},\"kind\":\"{}\",\"checkpoint_lsn\":{},\"backup_lsn\":{},\"files\":{},\"blobs_written\":{},\"blobs_reused\":{}}}",
            self.backup_id,
            self.kind_str(),
            self.checkpoint_lsn,
            self.backup_lsn,
            self.files,
            self.blobs_written,
            self.blobs_reused
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnlineBackupJobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl OnlineBackupJobState {
    pub fn as_str(self) -> &'static str {
        match self {
            OnlineBackupJobState::Queued => "queued",
            OnlineBackupJobState::Running => "running",
            OnlineBackupJobState::Succeeded => "succeeded",
            OnlineBackupJobState::Failed => "failed",
            OnlineBackupJobState::Cancelled => "cancelled",
        }
    }

    fn is_terminal(self) -> bool {
        matches!(
            self,
            OnlineBackupJobState::Succeeded
                | OnlineBackupJobState::Failed
                | OnlineBackupJobState::Cancelled
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineBackupJobProgress {
    pub phase: String,
    pub files: usize,
    pub bytes: u64,
    pub blobs_written: usize,
    pub blobs_reused: usize,
}

impl Default for OnlineBackupJobProgress {
    fn default() -> Self {
        Self {
            phase: "queued".to_string(),
            files: 0,
            bytes: 0,
            blobs_written: 0,
            blobs_reused: 0,
        }
    }
}

impl OnlineBackupJobProgress {
    fn to_json(&self) -> String {
        format!(
            "{{\"phase\":\"{}\",\"files\":{},\"bytes\":{},\"blobs_written\":{},\"blobs_reused\":{}}}",
            json_escape(&self.phase),
            self.files,
            self.bytes,
            self.blobs_written,
            self.blobs_reused
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineBackupJob {
    pub job_id: u64,
    pub state: OnlineBackupJobState,
    pub incremental: bool,
    pub location: String,
    pub progress: OnlineBackupJobProgress,
    pub created_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    pub summary: Option<OnlineBackupSummary>,
    pub error: Option<String>,
}

impl OnlineBackupJob {
    pub fn to_json(&self) -> String {
        let opt_ms = |value: Option<u64>| match value {
            Some(ms) => ms.to_string(),
            None => "null".to_string(),
        };
        let result = match &self.summary {
            Some(summary) => summary.to_json(),
            None => "null".to_string(),
        };
        let error = match &self.error {
            Some(message) => format!("\"{}\"", json_escape(message)),
            None => "null".to_string(),
        };
        format!(
            "{{\"job_id\":{},\"state\":\"{}\",\"incremental\":{},\"location\":\"{}\",\"progress\":{},\"created_at_ms\":{},\"started_at_ms\":{},\"finished_at_ms\":{},\"result\":{},\"error\":{}}}",
            self.job_id,
            self.state.as_str(),
            self.incremental,
            json_escape(&self.location),
            self.progress.to_json(),
            self.created_at_ms,
            opt_ms(self.started_at_ms),
            opt_ms(self.finished_at_ms),
            result,
            error
        )
    }
}

#[derive(Debug)]
pub enum OnlineBackupError {
    NotConfigured,
    ActiveTransaction,
    InvalidRequest(String),
    Engine(String),
    Backup(BackupError),
    JobNotFound(u64),
    JobNotCancellable(u64),
}

impl fmt::Display for OnlineBackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OnlineBackupError::NotConfigured => {
                write!(f, "online backup is not configured")
            }
            OnlineBackupError::ActiveTransaction => {
                write!(f, "cannot create online backup while a transaction is active")
            }
            OnlineBackupError::InvalidRequest(message) => write!(f, "{message}"),
            OnlineBackupError::Engine(message) => write!(f, "{message}"),
            OnlineBackupError::Backup(err) => write!(f, "{err}"),
            OnlineBackupError::JobNotFound(id) => write!(f, "backup job {id} not found"),
            OnlineBackupError::JobNotCancellable(id) => {
                write!(f, "backup job {id} is already finished")
            }
        }
    }
}

impl std::error::Error for OnlineBackupError {}

pub(crate) trait OnlineBackupHook: Send + Sync {
    fn create(&self, incremental: Option<bool>)
        -> Result<OnlineBackupSummary, OnlineBackupError>;
    fn list(&self) -> Result<Vec<BackupManifest>, OnlineBackupError>;
    fn submit(
        &self,
        incremental: Option<bool>,
        actor: &str,
    ) -> Result<OnlineBackupJob, OnlineBackupError>;
    fn jobs(&self) -> Vec<OnlineBackupJob>;
    fn job(&self, id: u64) -> Option<OnlineBackupJob>;
    fn cancel(&self, id: u64, actor: &str) -> Result<OnlineBackupJob, OnlineBackupError>;
    fn async_default(&self) -> bool;
}

struct JobRecord {
    job_id: u64,
    state: OnlineBackupJobState,
    incremental: bool,
    progress: OnlineBackupJobProgress,
    created_at_ms: u64,
    started_at_ms: Option<u64>,
    finished_at_ms: Option<u64>,
    summary: Option<OnlineBackupSummary>,
    error: Option<String>,
    cancel: Arc<AtomicBool>,
}

impl JobRecord {
    fn to_public(&self, location: &str) -> OnlineBackupJob {
        OnlineBackupJob {
            job_id: self.job_id,
            state: self.state,
            incremental: self.incremental,
            location: location.to_string(),
            progress: self.progress.clone(),
            created_at_ms: self.created_at_ms,
            started_at_ms: self.started_at_ms,
            finished_at_ms: self.finished_at_ms,
            summary: self.summary.clone(),
            error: self.error.clone(),
        }
    }
}

const MAX_JOBS_FILE_BYTES: u64 = 16 * 1024 * 1024;
const JOB_INTERRUPTED_ERROR: &str = "backup job interrupted by server restart";

fn jobs_state_json(
    jobs: &BTreeMap<u64, JobRecord>,
    location: &str,
    next_job_id: u64,
) -> String {
    let mut out = format!(
        "{{\"version\":1,\"next_job_id\":{},\"jobs\":[",
        next_job_id.max(1)
    );
    for (idx, record) in jobs.values().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&record.to_public(location).to_json());
    }
    out.push_str("]}");
    out
}

fn persist_jobs_file(
    path: &Path,
    jobs: &BTreeMap<u64, JobRecord>,
    location: &str,
    next_job_id: u64,
) -> io::Result<()> {
    let json = jobs_state_json(jobs, location, next_job_id);
    persist::write_atomic(path, json.as_bytes())
}

fn corrupt_jobs(msg: impl Into<String>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("corrupt online backup job store: {}", msg.into()),
    )
}

fn json_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
) -> Result<&'a JsonValue, io::Error> {
    obj.get(key)
        .ok_or_else(|| corrupt_jobs(format!("missing field {key}")))
}

fn json_u64_field(obj: &BTreeMap<String, JsonValue>, key: &str) -> Result<u64, io::Error> {
    json_field(obj, key)?
        .as_u64()
        .map_err(|err| corrupt_jobs(format!("{key}: {err}")))
}

fn json_bool_field(obj: &BTreeMap<String, JsonValue>, key: &str) -> Result<bool, io::Error> {
    json_field(obj, key)?
        .as_bool()
        .map_err(|err| corrupt_jobs(format!("{key}: {err}")))
}

fn json_string_field(obj: &BTreeMap<String, JsonValue>, key: &str) -> Result<String, io::Error> {
    json_field(obj, key)?
        .as_str()
        .map(String::from)
        .map_err(|err| corrupt_jobs(format!("{key}: {err}")))
}

fn json_opt_u64_field(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
) -> Result<Option<u64>, io::Error> {
    match json_field(obj, key)? {
        JsonValue::Null => Ok(None),
        value => value
            .as_u64()
            .map(Some)
            .map_err(|err| corrupt_jobs(format!("{key}: {err}"))),
    }
}

fn parse_job_state(value: &str) -> Result<OnlineBackupJobState, io::Error> {
    match value {
        "queued" => Ok(OnlineBackupJobState::Queued),
        "running" => Ok(OnlineBackupJobState::Running),
        "succeeded" => Ok(OnlineBackupJobState::Succeeded),
        "failed" => Ok(OnlineBackupJobState::Failed),
        "cancelled" => Ok(OnlineBackupJobState::Cancelled),
        other => Err(corrupt_jobs(format!("unknown job state {other}"))),
    }
}

fn parse_backup_kind(value: &str) -> Result<BackupKind, io::Error> {
    match value {
        "full" => Ok(BackupKind::Full),
        "incremental" => Ok(BackupKind::Incremental),
        other => Err(corrupt_jobs(format!("unknown backup kind {other}"))),
    }
}

fn parse_summary(value: &JsonValue) -> Result<Option<OnlineBackupSummary>, io::Error> {
    if matches!(value, JsonValue::Null) {
        return Ok(None);
    }
    let obj = value
        .as_object()
        .map_err(|err| corrupt_jobs(format!("result: {err}")))?;
    Ok(Some(OnlineBackupSummary {
        backup_id: json_u64_field(obj, "backup_id")?,
        kind: parse_backup_kind(&json_string_field(obj, "kind")?)?,
        checkpoint_lsn: json_u64_field(obj, "checkpoint_lsn")?,
        backup_lsn: json_u64_field(obj, "backup_lsn")?,
        files: usize::try_from(json_u64_field(obj, "files")?)
            .map_err(|_| corrupt_jobs("files too large"))?,
        blobs_written: usize::try_from(json_u64_field(obj, "blobs_written")?)
            .map_err(|_| corrupt_jobs("blobs_written too large"))?,
        blobs_reused: usize::try_from(json_u64_field(obj, "blobs_reused")?)
            .map_err(|_| corrupt_jobs("blobs_reused too large"))?,
    }))
}

fn parse_progress(value: &JsonValue) -> Result<OnlineBackupJobProgress, io::Error> {
    let obj = value
        .as_object()
        .map_err(|err| corrupt_jobs(format!("progress: {err}")))?;
    Ok(OnlineBackupJobProgress {
        phase: json_string_field(obj, "phase")?,
        files: usize::try_from(json_u64_field(obj, "files")?)
            .map_err(|_| corrupt_jobs("progress.files too large"))?,
        bytes: json_u64_field(obj, "bytes")?,
        blobs_written: usize::try_from(json_u64_field(obj, "blobs_written")?)
            .map_err(|_| corrupt_jobs("progress.blobs_written too large"))?,
        blobs_reused: usize::try_from(json_u64_field(obj, "blobs_reused")?)
            .map_err(|_| corrupt_jobs("progress.blobs_reused too large"))?,
    })
}

fn parse_job(value: &JsonValue) -> Result<(JobRecord, bool), io::Error> {
    let obj = value
        .as_object()
        .map_err(|err| corrupt_jobs(format!("job: {err}")))?;
    let job_id = json_u64_field(obj, "job_id")?;
    let mut state = parse_job_state(&json_string_field(obj, "state")?)?;
    let incremental = json_bool_field(obj, "incremental")?;
    let _location = json_string_field(obj, "location")?;
    let progress = parse_progress(json_field(obj, "progress")?)?;
    let created_at_ms = json_u64_field(obj, "created_at_ms")?;
    let mut started_at_ms = json_opt_u64_field(obj, "started_at_ms")?;
    let mut finished_at_ms = json_opt_u64_field(obj, "finished_at_ms")?;
    let mut summary = parse_summary(json_field(obj, "result")?)?;
    let mut error = match json_field(obj, "error")? {
        JsonValue::Null => None,
        value => Some(
            value
                .as_str()
                .map(String::from)
                .map_err(|err| corrupt_jobs(format!("error: {err}")))?,
        ),
    };
    let interrupted = !state.is_terminal();
    if interrupted {
        state = OnlineBackupJobState::Failed;
        error = Some(JOB_INTERRUPTED_ERROR.to_string());
        summary = None;
        if started_at_ms.is_none() {
            started_at_ms = Some(created_at_ms);
        }
        if finished_at_ms.is_none() {
            finished_at_ms = Some(now_millis());
        }
    }
    Ok((
        JobRecord {
            job_id,
            state,
            incremental,
            progress,
            created_at_ms,
            started_at_ms,
            finished_at_ms,
            summary,
            error,
            cancel: Arc::new(AtomicBool::new(false)),
        },
        interrupted,
    ))
}

fn load_jobs_file(
    path: &Path,
    cap: usize,
) -> io::Result<(BTreeMap<u64, JobRecord>, u64, usize)> {
    let meta = fs::metadata(path).map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("online backup job store {}: {err}", path.display()),
        )
    })?;
    if meta.len() > MAX_JOBS_FILE_BYTES {
        return Err(corrupt_jobs("file exceeds size limit"));
    }
    let bytes = fs::read(path).map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("online backup job store {}: {err}", path.display()),
        )
    })?;
    let text = std::str::from_utf8(&bytes).map_err(|_| corrupt_jobs("invalid UTF-8"))?;
    let root = parse_json(text).map_err(corrupt_jobs)?;
    let root = root.as_object().map_err(corrupt_jobs)?;
    let version = json_u64_field(root, "version")?;
    if version != 1 {
        return Err(corrupt_jobs(format!("unsupported version {version}")));
    }
    let persisted_next = json_u64_field(root, "next_job_id")?;
    if persisted_next == 0 {
        return Err(corrupt_jobs("next_job_id must be > 0"));
    }
    let jobs_value = json_field(root, "jobs")?;
    let jobs_array = jobs_value.as_array().map_err(corrupt_jobs)?;
    let mut jobs = BTreeMap::new();
    let mut interrupted = 0usize;
    for value in jobs_array {
        let (record, was_interrupted) = parse_job(value)?;
        if jobs.insert(record.job_id, record).is_some() {
            return Err(corrupt_jobs("duplicate job_id"));
        }
        if was_interrupted {
            interrupted += 1;
        }
    }
    prune_jobs(&mut jobs, cap);
    let max_plus_one = jobs
        .keys()
        .next_back()
        .and_then(|id| id.checked_add(1))
        .unwrap_or(1);
    let next_job_id = persisted_next.max(max_plus_one).max(1);
    Ok((jobs, next_job_id, interrupted))
}

pub(crate) struct EngineOnlineBackup<E: Environment + Send + 'static> {
    engine: Arc<Mutex<TableEngine<E>>>,
    config: OnlineBackupConfig,
    jobs: Arc<Mutex<BTreeMap<u64, JobRecord>>>,
    next_job_id: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
    /// Serializes backup executions so staged commits cannot race on backup ids,
    /// manifests, or repository temp files (engine queries remain unblocked during
    /// the long commit phase when a source data directory is configured).
    run_lock: Arc<Mutex<()>>,
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn prune_jobs(jobs: &mut BTreeMap<u64, JobRecord>, cap: usize) {
    let cap = cap.max(1);
    while jobs.len() > cap {
        let victim = jobs
            .iter()
            .find(|(_, job)| job.state.is_terminal())
            .map(|(id, _)| *id);
        match victim {
            Some(id) => {
                jobs.remove(&id);
            }
            None => break,
        }
    }
}

impl<E: Environment + Send + 'static> EngineOnlineBackup<E>
where
    E::File: Send,
{
    pub(crate) fn new(
        engine: Arc<Mutex<TableEngine<E>>>,
        config: OnlineBackupConfig,
        metrics: Arc<Metrics>,
        audit: Arc<AuditLog>,
    ) -> io::Result<Self> {
        let location = config.location();
        let mut jobs = BTreeMap::new();
        let mut next_job_id = 1u64;
        if let Some(path) = &config.jobs_file {
            if path.exists() {
                let (loaded, loaded_next, interrupted) =
                    load_jobs_file(path, config.max_job_history)?;
                let restored = loaded.len() as u64;
                jobs = loaded;
                next_job_id = loaded_next;
                if interrupted > 0 {
                    persist_jobs_file(path, &jobs, &location, next_job_id).map_err(|err| {
                        io::Error::new(
                            err.kind(),
                            format!(
                                "online backup job store {}: {err}",
                                path.display()
                            ),
                        )
                    })?;
                }
                if restored > 0 {
                    metrics.inc("pgwire_online_backup_jobs_restored_total", &[], restored);
                }
                if interrupted > 0 {
                    metrics.inc(
                        "pgwire_online_backup_jobs_interrupted_total",
                        &[],
                        interrupted as u64,
                    );
                }
            } else {
                persist_jobs_file(path, &jobs, &location, next_job_id).map_err(|err| {
                    io::Error::new(
                        err.kind(),
                        format!("online backup job store {}: {err}", path.display()),
                    )
                })?;
            }
        }
        metrics.set(
            "pgwire_online_backup_jobs_persisted",
            &[],
            jobs.len() as u64,
        );
        Ok(Self {
            engine,
            config,
            jobs: Arc::new(Mutex::new(jobs)),
            next_job_id: Arc::new(AtomicU64::new(next_job_id.max(1))),
            metrics,
            audit,
            run_lock: Arc::new(Mutex::new(())),
        })
    }

    fn backup_options(&self, incremental: bool) -> BackupOptions {
        self.config.backup_options(incremental)
    }

    fn lock_engine(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, TableEngine<E>>, OnlineBackupError> {
        self.engine
            .lock()
            .map_err(|_| OnlineBackupError::Engine("TableEngine mutex poisoned".to_string()))
    }

    fn jobs_lock(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, BTreeMap<u64, JobRecord>>, OnlineBackupError> {
        self.jobs
            .lock()
            .map_err(|_| OnlineBackupError::Engine("backup job store poisoned".to_string()))
    }
}

fn execute_backup_locked<E: Environment>(
    engine: &mut TableEngine<E>,
    config: &OnlineBackupConfig,
    incremental: bool,
    progress: &mut dyn FnMut(&BackupProgress) -> bool,
) -> Result<OnlineBackupSummary, OnlineBackupError> {
    if engine.any_transaction_active() {
        return Err(OnlineBackupError::ActiveTransaction);
    }
    let mut repo_env = OsEnv::new(config.repo_dir.clone()).map_err(|err| {
        OnlineBackupError::Engine(format!(
            "failed to open online backup repository {}: {err}",
            config.repo_dir.display()
        ))
    })?;
    let options = config.backup_options(incremental);
    let result = if engine.owns_env() {
        backup_table_engine_owned_with_progress(
            engine,
            &mut repo_env,
            "",
            &options,
            &mut *progress,
        )
    } else if let Some(data_dir) = &config.source_data_dir {
        let source = OsEnv::new(data_dir.clone()).map_err(|err| {
            OnlineBackupError::Engine(format!(
                "failed to open online backup source {}: {err}",
                data_dir.display()
            ))
        })?;
        match config.source_data_key {
            Some(key) => {
                let mut source_env = EncryptedEnv::new(source, key);
                backup_table_engine_with_progress(
                    &mut source_env,
                    engine,
                    &mut repo_env,
                    "",
                    &options,
                    &mut *progress,
                )
            }
            None => {
                let mut source_env = source;
                backup_table_engine_with_progress(
                    &mut source_env,
                    engine,
                    &mut repo_env,
                    "",
                    &options,
                    &mut *progress,
                )
            }
        }
    } else {
        return Err(OnlineBackupError::Engine(
            "online backup requires an engine opened with an owned Environment or a configured source data directory"
                .to_string(),
        ));
    };
    match result {
        Ok(result) => Ok(summary_from_result(result)),
        Err(BackupError::InvalidArgument(message)) if message.contains("transaction is active") => {
            Err(OnlineBackupError::ActiveTransaction)
        }
        Err(BackupError::InvalidArgument(message)) => {
            Err(OnlineBackupError::InvalidRequest(message))
        }
        Err(err) => Err(OnlineBackupError::Backup(err)),
    }
}

fn map_backup_error(err: BackupError) -> OnlineBackupError {
    match err {
        BackupError::InvalidArgument(message) if message.contains("transaction is active") => {
            OnlineBackupError::ActiveTransaction
        }
        BackupError::InvalidArgument(message) => OnlineBackupError::InvalidRequest(message),
        other => OnlineBackupError::Backup(other),
    }
}

fn map_backup_result(result: Result<BackupResult, BackupError>) -> Result<OnlineBackupSummary, OnlineBackupError> {
    result
        .map(summary_from_result)
        .map_err(map_backup_error)
}

/// Runs one backup with the engine lock already acquired. When a source data directory
/// is configured, prepare a staged snapshot under the lock and release it before the
/// potentially long repository copy/encryption/commit phase; otherwise keep the legacy
/// lock-held path (and safely fall back to it if staging preparation fails).
fn execute_backup_with_guard<E: Environment + Send + 'static>(
    mut guard: std::sync::MutexGuard<'_, TableEngine<E>>,
    config: &OnlineBackupConfig,
    incremental: bool,
    progress: &mut dyn FnMut(&BackupProgress) -> bool,
) -> Result<OnlineBackupSummary, OnlineBackupError>
where
    E::File: Send,
{
    if let Some(data_dir) = config.source_data_dir.clone() {
        let prepared = match prepare_table_engine_backup(
            &mut *guard,
            &data_dir,
            config.source_data_key,
            progress,
        ) {
            Ok(prepared) => prepared,
            Err(err) => {
                let mapped = map_backup_error(err);
                match &mapped {
                    OnlineBackupError::ActiveTransaction
                    | OnlineBackupError::Backup(BackupError::Cancelled) => return Err(mapped),
                    _ => {
                        // Stage setup unavailable: preserve the legacy lock-held path.
                        return execute_backup_locked(
                            &mut *guard,
                            config,
                            incremental,
                            progress,
                        );
                    }
                }
            }
        };
        drop(guard);
        let mut repo_env = OsEnv::new(config.repo_dir.clone()).map_err(|err| {
            OnlineBackupError::Engine(format!(
                "failed to open online backup repository {}: {err}",
                config.repo_dir.display()
            ))
        })?;
        let options = config.backup_options(incremental);
        let result = commit_prepared_backup(
            prepared,
            &mut repo_env,
            "",
            &options,
            &mut *progress,
        );
        return map_backup_result(result);
    }
    execute_backup_locked(&mut *guard, config, incremental, progress)
}

fn lock_engine_cancellable<'a, E: Environment + Send + 'static>(
    engine: &'a Mutex<TableEngine<E>>,
    cancel: &AtomicBool,
) -> Result<std::sync::MutexGuard<'a, TableEngine<E>>, OnlineBackupError>
where
    E::File: Send,
{
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(OnlineBackupError::Backup(BackupError::Cancelled));
        }
        match engine.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(TryLockError::Poisoned(_)) => {
                return Err(OnlineBackupError::Engine(
                    "TableEngine mutex poisoned".to_string(),
                ))
            }
            Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(2)),
        }
    }
}

fn lock_run_cancellable<'a>(
    run_lock: &'a Mutex<()>,
    cancel: &AtomicBool,
) -> Result<std::sync::MutexGuard<'a, ()>, OnlineBackupError> {
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(OnlineBackupError::Backup(BackupError::Cancelled));
        }
        match run_lock.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(TryLockError::Poisoned(_)) => {
                return Err(OnlineBackupError::Engine(
                    "online backup serialization lock poisoned".to_string(),
                ))
            }
            Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(2)),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_backup_job<E: Environment + Send + 'static>(
    engine: Arc<Mutex<TableEngine<E>>>,
    config: OnlineBackupConfig,
    jobs: Arc<Mutex<BTreeMap<u64, JobRecord>>>,
    next_job_id: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
    run_lock: Arc<Mutex<()>>,
    job_id: u64,
    incremental: bool,
    cancel: Arc<AtomicBool>,
    actor: String,
) where
    E::File: Send,
{
    let cancelled_early = cancel.load(Ordering::SeqCst);
    if let Ok(mut map) = jobs.lock() {
        if let Some(record) = map.get_mut(&job_id) {
            if !cancelled_early {
                record.state = OnlineBackupJobState::Running;
                record.started_at_ms = Some(now_millis());
            }
        }
        if let Some(path) = &config.jobs_file {
            let _ = persist_jobs_file(
                path,
                &map,
                &config.location(),
                next_job_id.load(Ordering::SeqCst),
            );
        }
    }

    let result = if cancelled_early {
        Err(OnlineBackupError::Backup(BackupError::Cancelled))
    } else {
        match lock_run_cancellable(&run_lock, &cancel) {
            Ok(_run_guard) => match lock_engine_cancellable(&engine, &cancel) {
                Ok(guard) => {
                    if cancel.load(Ordering::SeqCst) {
                        Err(OnlineBackupError::Backup(BackupError::Cancelled))
                    } else {
                        let mut last_persisted_phase: Option<String> = None;
                        let mut on_progress = |progress: &BackupProgress| {
                            let phase_name = progress.phase.as_str();
                            let phase_changed =
                                last_persisted_phase.as_deref() != Some(phase_name);
                            if phase_changed {
                                last_persisted_phase = Some(phase_name.to_string());
                            }
                            if let Ok(mut map) = jobs.lock() {
                                if let Some(record) = map.get_mut(&job_id) {
                                    record.progress = OnlineBackupJobProgress {
                                        phase: phase_name.to_string(),
                                        files: progress.files,
                                        bytes: progress.bytes,
                                        blobs_written: progress.blobs_written,
                                        blobs_reused: progress.blobs_reused,
                                    };
                                }
                                if phase_changed {
                                    if let Some(path) = &config.jobs_file {
                                        let _ = persist_jobs_file(
                                            path,
                                            &map,
                                            &config.location(),
                                            next_job_id.load(Ordering::SeqCst),
                                        );
                                    }
                                }
                            }
                            if let Some(hook) = &config.progress_hook {
                                hook(progress);
                            }
                            !cancel.load(Ordering::SeqCst)
                        };
                        execute_backup_with_guard(guard, &config, incremental, &mut on_progress)
                    }
                }
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        }
    };

    let finished_at = now_millis();
    let state = match &result {
        Ok(_) => OnlineBackupJobState::Succeeded,
        Err(OnlineBackupError::Backup(BackupError::Cancelled)) => {
            OnlineBackupJobState::Cancelled
        }
        Err(_) => OnlineBackupJobState::Failed,
    };
    let error_message = match &result {
        Ok(_) | Err(OnlineBackupError::Backup(BackupError::Cancelled)) => None,
        Err(err) => Some(err.to_string()),
    };
    let cap = config.max_job_history;
    {
        let mut map = match jobs.lock() {
            Ok(map) => map,
            Err(_) => return,
        };
        if let Some(record) = map.get_mut(&job_id) {
            record.state = state;
            record.finished_at_ms = Some(finished_at);
            record.error = error_message.clone();
            if let Ok(summary) = &result {
                record.summary = Some(summary.clone());
                record.progress.phase = "complete".to_string();
            }
        }
        prune_jobs(&mut map, cap);
        if let Some(path) = &config.jobs_file {
            let _ = persist_jobs_file(
                path,
                &map,
                &config.location(),
                next_job_id.load(Ordering::SeqCst),
            );
        }
        metrics.set("pgwire_online_backup_jobs_persisted", &[], map.len() as u64);
    }

    match &result {
        Ok(summary) => {
            metrics.inc("pgwire_online_backups_total", &[], 1);
            metrics.inc(
                "pgwire_online_backups_by_kind_total",
                &[("kind", summary.kind_str())],
                1,
            );
            metrics.inc(
                "pgwire_online_backup_jobs_completed_total",
                &[("state", "succeeded")],
                1,
            );
            audit.record(
                &actor,
                PgRole::Admin,
                "POST /backups",
                true,
                format!(
                    "online backup job {} succeeded backup_id={} kind={} files={} blobs_written={} blobs_reused={}",
                    job_id,
                    summary.backup_id,
                    summary.kind_str(),
                    summary.files,
                    summary.blobs_written,
                    summary.blobs_reused
                ),
            );
        }
        Err(OnlineBackupError::Backup(BackupError::Cancelled)) => {
            metrics.inc(
                "pgwire_online_backup_jobs_completed_total",
                &[("state", "cancelled")],
                1,
            );
            audit.record(
                &actor,
                PgRole::Admin,
                "POST /backups",
                false,
                format!("online backup job {job_id} cancelled"),
            );
        }
        Err(err) => {
            let message = err.to_string();
            metrics.inc("pgwire_online_backup_failures_total", &[], 1);
            metrics.inc(
                "pgwire_online_backup_jobs_completed_total",
                &[("state", "failed")],
                1,
            );
            audit.record(
                &actor,
                PgRole::Admin,
                "POST /backups",
                false,
                format!("online backup job {job_id} failed: {message}"),
            );
        }
    }
}

impl<E: Environment + Send + 'static> OnlineBackupHook for EngineOnlineBackup<E>
where
    E::File: Send,
{
    fn create(
        &self,
        incremental: Option<bool>,
    ) -> Result<OnlineBackupSummary, OnlineBackupError> {
        let incremental = incremental.unwrap_or(self.config.incremental);
        let _run_guard = self.run_lock.lock().map_err(|_| {
            OnlineBackupError::Engine("online backup serialization lock poisoned".to_string())
        })?;
        let guard = self.lock_engine()?;
        let mut on_progress = |progress: &BackupProgress| {
            if let Some(hook) = &self.config.progress_hook {
                hook(progress);
            }
            true
        };
        execute_backup_with_guard(guard, &self.config, incremental, &mut on_progress)
    }

    fn list(&self) -> Result<Vec<BackupManifest>, OnlineBackupError> {
        let mut repo_env = OsEnv::new(self.config.repo_dir.clone()).map_err(|err| {
            OnlineBackupError::Engine(format!(
                "failed to open online backup repository {}: {err}",
                self.config.repo_dir.display()
            ))
        })?;
        let options = self.backup_options(self.config.incremental);
        list_backups_with_options(&mut repo_env, "", &options).map_err(|err| match err {
            BackupError::InvalidArgument(message) => {
                OnlineBackupError::InvalidRequest(message)
            }
            other => OnlineBackupError::Backup(other),
        })
    }

    fn submit(
        &self,
        incremental: Option<bool>,
        actor: &str,
    ) -> Result<OnlineBackupJob, OnlineBackupError> {
        let incremental = incremental.unwrap_or(self.config.incremental);
        let job_id = self.next_job_id.fetch_add(1, Ordering::SeqCst);
        let cancel = Arc::new(AtomicBool::new(false));
        let record = JobRecord {
            job_id,
            state: OnlineBackupJobState::Queued,
            incremental,
            progress: OnlineBackupJobProgress::default(),
            created_at_ms: now_millis(),
            started_at_ms: None,
            finished_at_ms: None,
            summary: None,
            error: None,
            cancel: Arc::clone(&cancel),
        };
        let job = record.to_public(&self.config.location());
        {
            let mut map = self.jobs_lock()?;
            map.insert(job_id, record);
            prune_jobs(&mut map, self.config.max_job_history);
            if let Some(path) = &self.config.jobs_file {
                persist_jobs_file(
                    path,
                    &map,
                    &self.config.location(),
                    self.next_job_id.load(Ordering::SeqCst),
                )
                .map_err(|err| {
                    map.remove(&job_id);
                    OnlineBackupError::Engine(format!(
                        "failed to persist online backup job store {}: {err}",
                        path.display()
                    ))
                })?;
            }
            self.metrics.set(
                "pgwire_online_backup_jobs_persisted",
                &[],
                map.len() as u64,
            );
        }
        self.metrics
            .inc("pgwire_online_backup_jobs_created_total", &[], 1);
        self.audit.record(
            actor,
            PgRole::Admin,
            "POST /backups",
            true,
            format!(
                "submitted online backup job {} kind={}",
                job_id,
                if incremental { "incremental" } else { "full" }
            ),
        );
        let engine = Arc::clone(&self.engine);
        let config = self.config.clone();
        let jobs = Arc::clone(&self.jobs);
        let next_job_id = Arc::clone(&self.next_job_id);
        let metrics = Arc::clone(&self.metrics);
        let audit = Arc::clone(&self.audit);
        let run_lock = Arc::clone(&self.run_lock);
        let job_actor = actor.to_string();
        let spawned = thread::Builder::new()
            .name(format!("axion-backup-job-{job_id}"))
            .spawn(move || {
                run_backup_job(
                    engine,
                    config,
                    jobs,
                    next_job_id,
                    metrics,
                    audit,
                    run_lock,
                    job_id,
                    incremental,
                    cancel,
                    job_actor,
                );
            });
        if spawned.is_err() {
            let mut map = self.jobs_lock()?;
            if let Some(record) = map.get_mut(&job_id) {
                record.state = OnlineBackupJobState::Failed;
                record.finished_at_ms = Some(now_millis());
                record.error = Some("failed to spawn backup worker thread".to_string());
            }
            if let Some(path) = &self.config.jobs_file {
                let _ = persist_jobs_file(
                    path,
                    &map,
                    &self.config.location(),
                    self.next_job_id.load(Ordering::SeqCst),
                );
            }
            self.metrics.inc("pgwire_online_backup_failures_total", &[], 1);
            self.metrics.inc(
                "pgwire_online_backup_jobs_completed_total",
                &[("state", "failed")],
                1,
            );
            return Err(OnlineBackupError::Engine(
                "failed to spawn backup worker thread".to_string(),
            ));
        }
        Ok(job)
    }

    fn jobs(&self) -> Vec<OnlineBackupJob> {
        let location = self.config.location();
        match self.jobs.lock() {
            Ok(map) => map.values().map(|job| job.to_public(&location)).collect(),
            Err(_) => Vec::new(),
        }
    }

    fn job(&self, id: u64) -> Option<OnlineBackupJob> {
        let location = self.config.location();
        self.jobs
            .lock()
            .ok()
            .and_then(|map| map.get(&id).map(|record| record.to_public(&location)))
    }

    fn cancel(&self, id: u64, actor: &str) -> Result<OnlineBackupJob, OnlineBackupError> {
        let location = self.config.location();
        let job = {
            let mut map = self.jobs_lock()?;
            let Some(record) = map.get_mut(&id) else {
                return Err(OnlineBackupError::JobNotFound(id));
            };
            if record.state.is_terminal() {
                return Err(OnlineBackupError::JobNotCancellable(id));
            }
            record.cancel.store(true, Ordering::SeqCst);
            record.to_public(&location)
        };
        self.metrics.inc(
            "pgwire_online_backup_jobs_cancel_requests_total",
            &[],
            1,
        );
        self.audit.record(
            actor,
            PgRole::Admin,
            "POST /backups/jobs/cancel",
            true,
            format!("requested cancel of online backup job {id}"),
        );
        Ok(job)
    }

    fn async_default(&self) -> bool {
        self.config.async_default
    }
}

fn summary_from_result(result: BackupResult) -> OnlineBackupSummary {
    OnlineBackupSummary {
        backup_id: result.manifest.backup_id,
        kind: result.manifest.kind,
        checkpoint_lsn: result.manifest.checkpoint_lsn,
        backup_lsn: result.manifest.backup_lsn,
        files: result.manifest.files.len(),
        blobs_written: result.blobs_written,
        blobs_reused: result.blobs_reused,
    }
}
