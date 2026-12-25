//! Offline standby promotion: verify a standby backup repository and restore a
//! selected/latest backup into a new empty data directory under the data-dir lock.

use std::path::PathBuf;

use axion_backup::{restore_backup, RestoreOptions, RestoreReport};
use axion_crypto::{CryptoKey, EncryptedEnv};
use axion_hal::{Environment, OsEnv};
use axion_schema::TableEngine;

use crate::standby::verify_local_repo;
use crate::{
    default_fence_path, mark_repository_promoted, AgentError, BackupKeys, DataDirLock,
    LOCK_FILE_NAME,
};

#[derive(Clone)]
pub struct PromoteConfig {
    pub repo_dir: PathBuf,
    pub data_dir: PathBuf,
    pub prefix: String,
    pub backup_id: Option<u64>,
    pub keys: BackupKeys,
    pub data_key: Option<CryptoKey>,
}

impl std::fmt::Debug for PromoteConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromoteConfig")
            .field("repo_dir", &self.repo_dir)
            .field("data_dir", &self.data_dir)
            .field("prefix", &self.prefix)
            .field("backup_id", &self.backup_id)
            .field("keys", &self.keys)
            .field("data_key_configured", &self.data_key.is_some())
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct PromoteReport {
    pub restore: RestoreReport,
    pub tables: Vec<String>,
    pub epoch: u64,
}

pub fn promote(config: &PromoteConfig) -> Result<PromoteReport, AgentError> {
    if config.prefix.is_empty() {
        return Err(AgentError::InvalidArgument(
            "promote --prefix must not be empty".to_string(),
        ));
    }
    if config.repo_dir.as_os_str().is_empty() || config.data_dir.as_os_str().is_empty() {
        return Err(AgentError::InvalidArgument(
            "promote --repo and --data-dir must not be empty".to_string(),
        ));
    }
    if !config.repo_dir.is_dir() {
        return Err(AgentError::NotFound(format!(
            "backup repository {} does not exist",
            config.repo_dir.display()
        )));
    }

    // Hold the same exclusive lock as axion serve/restore while checking the target.
    let _lock = DataDirLock::acquire(&config.data_dir)?;
    {
        let env = OsEnv::new(config.data_dir.clone())?;
        let existing: Vec<String> = env
            .list_files()
            .into_iter()
            .filter(|path| path != LOCK_FILE_NAME)
            .collect();
        if !existing.is_empty() {
            let sample = existing
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            return Err(AgentError::Conflict(format!(
                "promote target data directory {} is not empty ({} existing file(s), e.g. {})",
                config.data_dir.display(),
                existing.len(),
                sample
            )));
        }
    }

    let selected = verify_local_repo(&config.repo_dir, &config.keys, config.backup_id)?
        .ok_or_else(|| AgentError::NotFound("backup repository contains no backups".to_string()))?;
    let options = RestoreOptions {
        backup_id: Some(selected),
        target_lsn: None,
        key: config.keys.key,
        key_provider: config.keys.provider.clone(),
    };

    let (restore, tables) = match config.data_key {
        Some(key) => {
            let env = OsEnv::new(config.data_dir.clone())?;
            let mut data_env = EncryptedEnv::new(env, key);
            restore_and_validate(&config.repo_dir, &mut data_env, &config.prefix, &options)?
        }
        None => {
            let mut data_env = OsEnv::new(config.data_dir.clone())?;
            restore_and_validate(&config.repo_dir, &mut data_env, &config.prefix, &options)?
        }
    };
    let fence = mark_repository_promoted(&default_fence_path(&config.repo_dir), 0)?;
    Ok(PromoteReport {
        restore,
        tables,
        epoch: fence.epoch,
    })
}

fn restore_and_validate<E: Environment>(
    repo_dir: &std::path::Path,
    data_env: &mut E,
    prefix: &str,
    options: &RestoreOptions,
) -> Result<(RestoreReport, Vec<String>), AgentError> {
    let mut repo_env = OsEnv::new(repo_dir.to_path_buf())?;
    let report = restore_backup(&mut repo_env, "", data_env, prefix, options)?;
    let engine = TableEngine::open(data_env, prefix).map_err(|err| {
        AgentError::InvalidArgument(format!("restored files failed to open: {err}"))
    })?;
    let tables = engine
        .list_tables()
        .map_err(|err| AgentError::InvalidArgument(format!("failed to list tables: {err}")))?;
    drop(engine);
    Ok((report, tables))
}
