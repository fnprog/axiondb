//! Online backup configuration and execution hook for a live `PgServer`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axion_backup::{
    backup_table_engine_with_progress, backup_table_engine_owned_with_progress,
    list_backups_with_options, BackupError, BackupKind, BackupManifest, BackupOptions,
    BackupProgress, BackupResult,
};
use axion_crypto::{CryptoKey, EncryptedEnv, KeyProvider};
use axion_hal::{Environment, OsEnv};
use axion_metrics::Metrics;
use axion_schema::TableEngine;

use crate::admin::json_escape;
use crate::audit::AuditLog;
use crate::auth::PgRole;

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

pub(crate) struct EngineOnlineBackup<E: Environment + Send + 'static> {
    engine: Arc<Mutex<TableEngine<E>>>,
    config: OnlineBackupConfig,
    jobs: Arc<Mutex<BTreeMap<u64, JobRecord>>>,
    next_job_id: AtomicU64,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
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
    ) -> Self {
        Self {
            engine,
            config,
            jobs: Arc::new(Mutex::new(BTreeMap::new())),
            next_job_id: AtomicU64::new(1),
            metrics,
            audit,
        }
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

#[allow(clippy::too_many_arguments)]
fn run_backup_job<E: Environment + Send + 'static>(
    engine: Arc<Mutex<TableEngine<E>>>,
    config: OnlineBackupConfig,
    jobs: Arc<Mutex<BTreeMap<u64, JobRecord>>>,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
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
    }

    let result = if cancelled_early {
        Err(OnlineBackupError::Backup(BackupError::Cancelled))
    } else {
        match lock_engine_cancellable(&engine, &cancel) {
            Ok(mut guard) => {
                if cancel.load(Ordering::SeqCst) {
                    Err(OnlineBackupError::Backup(BackupError::Cancelled))
                } else {
                    let mut on_progress = |progress: &BackupProgress| {
                        if let Ok(mut map) = jobs.lock() {
                            if let Some(record) = map.get_mut(&job_id) {
                                record.progress = OnlineBackupJobProgress {
                                    phase: progress.phase.as_str().to_string(),
                                    files: progress.files,
                                    bytes: progress.bytes,
                                    blobs_written: progress.blobs_written,
                                    blobs_reused: progress.blobs_reused,
                                };
                            }
                        }
                        if let Some(hook) = &config.progress_hook {
                            hook(progress);
                        }
                        !cancel.load(Ordering::SeqCst)
                    };
                    execute_backup_locked(&mut guard, &config, incremental, &mut on_progress)
                }
            }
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
        let mut engine = self.lock_engine()?;
        execute_backup_locked(&mut engine, &self.config, incremental, &mut |_| true)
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
        let metrics = Arc::clone(&self.metrics);
        let audit = Arc::clone(&self.audit);
        let job_actor = actor.to_string();
        let spawned = thread::Builder::new()
            .name(format!("axion-backup-job-{job_id}"))
            .spawn(move || {
                run_backup_job(
                    engine,
                    config,
                    jobs,
                    metrics,
                    audit,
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
