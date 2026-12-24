//! Online backup configuration and execution hook for a live `PgServer`.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axion_backup::{
    backup_table_engine, backup_table_engine_owned, list_backups_with_options, BackupError,
    BackupKind, BackupManifest, BackupOptions, BackupResult,
};
use axion_crypto::{CryptoKey, EncryptedEnv, KeyProvider};
use axion_hal::{Environment, OsEnv};
use axion_schema::TableEngine;

/// Online backup repository/encryption configuration for `PgServerConfig`.
#[derive(Clone)]
pub struct OnlineBackupConfig {
    pub repo_dir: PathBuf,
    /// Storage prefix metadata (default `"axion"`).
    pub prefix: String,
    pub incremental: bool,
    /// Raw 32-byte XChaCha20-Poly1305 backup key (mutually exclusive with `key_provider`).
    pub key: Option<CryptoKey>,
    /// Envelope backup key provider (takes precedence over `key` when both set).
    pub key_provider: Option<Arc<dyn KeyProvider>>,
    /// Optional data directory for a read source env when the engine does not own its env.
    pub source_data_dir: Option<PathBuf>,
    /// Optional at-rest data key for the fallback encrypted source environment.
    pub source_data_key: Option<CryptoKey>,
}

impl fmt::Debug for OnlineBackupConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnlineBackupConfig")
            .field("repo_dir", &self.repo_dir)
            .field("prefix", &self.prefix)
            .field("incremental", &self.incremental)
            .field("key_configured", &self.key.is_some())
            .field("key_provider", &self.key_provider.is_some())
            .field("source_data_dir", &self.source_data_dir)
            .field("source_data_key_configured", &self.source_data_key.is_some())
            .finish()
    }
}

impl OnlineBackupConfig {
    pub fn new(repo_dir: impl Into<PathBuf>) -> Self {
        Self {
            repo_dir: repo_dir.into(),
            prefix: "axion".to_string(),
            incremental: false,
            key: None,
            key_provider: None,
            source_data_dir: None,
            source_data_key: None,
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

    fn backup_options(&self, incremental: bool) -> BackupOptions {
        BackupOptions {
            incremental,
            key: self.key,
            key_provider: self.key_provider.clone(),
        }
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

#[derive(Debug)]
pub enum OnlineBackupError {
    NotConfigured,
    ActiveTransaction,
    InvalidRequest(String),
    Engine(String),
    Backup(BackupError),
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
        }
    }
}

impl std::error::Error for OnlineBackupError {}

pub(crate) trait OnlineBackupHook: Send + Sync {
    fn create(&self, incremental: Option<bool>)
        -> Result<OnlineBackupSummary, OnlineBackupError>;
    fn list(&self) -> Result<Vec<BackupManifest>, OnlineBackupError>;
}

pub(crate) struct EngineOnlineBackup<E: Environment + Send + 'static> {
    engine: Arc<Mutex<TableEngine<E>>>,
    config: OnlineBackupConfig,
}

impl<E: Environment + Send + 'static> EngineOnlineBackup<E>
where
    E::File: Send,
{
    pub(crate) fn new(engine: Arc<Mutex<TableEngine<E>>>, config: OnlineBackupConfig) -> Self {
        Self { engine, config }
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
        if engine.any_transaction_active() {
            return Err(OnlineBackupError::ActiveTransaction);
        }
        let mut repo_env = OsEnv::new(self.config.repo_dir.clone()).map_err(|err| {
            OnlineBackupError::Engine(format!(
                "failed to open online backup repository {}: {err}",
                self.config.repo_dir.display()
            ))
        })?;
        let options = self.backup_options(incremental);
        let result = if engine.owns_env() {
            backup_table_engine_owned(&mut engine, &mut repo_env, "", &options)
        } else if let Some(data_dir) = &self.config.source_data_dir {
            let source = OsEnv::new(data_dir.clone()).map_err(|err| {
                OnlineBackupError::Engine(format!(
                    "failed to open online backup source {}: {err}",
                    data_dir.display()
                ))
            })?;
            match self.config.source_data_key {
                Some(key) => {
                    let mut source_env = EncryptedEnv::new(source, key);
                    backup_table_engine(&mut source_env, &mut engine, &mut repo_env, "", &options)
                }
                None => {
                    let mut source_env = source;
                    backup_table_engine(&mut source_env, &mut engine, &mut repo_env, "", &options)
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
            Err(BackupError::InvalidArgument(message))
                if message.contains("transaction is active") =>
            {
                Err(OnlineBackupError::ActiveTransaction)
            }
            Err(BackupError::InvalidArgument(message)) => {
                Err(OnlineBackupError::InvalidRequest(message))
            }
            Err(err) => Err(OnlineBackupError::Backup(err)),
        }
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
