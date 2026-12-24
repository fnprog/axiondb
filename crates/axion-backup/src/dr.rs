//! Deterministic disaster-recovery replication between a primary and standby
//! `Environment`: backup repository blobs/manifests plus an incremental log stream,
//! with persisted checkpoint/resume tokens and failover promotion.

use std::fmt;
use std::sync::Arc;

use axion_crypto::{CryptoKey, KeyProvider};
use axion_hal::{crc32c, Crc32c, Environment, IoError, IoResult, StorageFile};

use super::{
    blob_path, encode_manifest_bytes, load_blob_entry, load_manifest_at, manifest_path,
    prune_backups_keyed, read_storage_file, restore_backup_local, verify_backup_keyed,
    write_file_atomic, BackupError, BackupFileKind, KeyRef, RestoreOptions, RestoreReport,
    VerificationReport,
};

const DR_STATE_MAGIC: u32 = 0x4158_4452; // "AXDR"
const DR_STATE_VERSION: u32 = 1;
const READ_CHUNK: usize = 64 * 1024;

#[derive(Clone)]
pub struct DrConfig {
    pub primary_repo_prefix: String,
    pub standby_repo_prefix: String,
    pub primary_log_path: String,
    pub standby_log_path: String,
    pub state_path: String,
    pub key: Option<CryptoKey>,
    /// Optional envelope key provider (takes precedence over `key`).
    pub key_provider: Option<Arc<dyn KeyProvider>>,
}

impl fmt::Debug for DrConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DrConfig")
            .field("primary_repo_prefix", &self.primary_repo_prefix)
            .field("standby_repo_prefix", &self.standby_repo_prefix)
            .field("primary_log_path", &self.primary_log_path)
            .field("standby_log_path", &self.standby_log_path)
            .field("state_path", &self.state_path)
            .field("key", &self.key.is_some())
            .field(
                "key_provider",
                &self.key_provider.as_ref().map(|p| p.active_key_id().ok()),
            )
            .finish()
    }
}

impl PartialEq for DrConfig {
    fn eq(&self, other: &Self) -> bool {
        self.primary_repo_prefix == other.primary_repo_prefix
            && self.standby_repo_prefix == other.standby_repo_prefix
            && self.primary_log_path == other.primary_log_path
            && self.standby_log_path == other.standby_log_path
            && self.state_path == other.state_path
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

impl Eq for DrConfig {}

impl DrConfig {
    pub fn new(
        primary_repo_prefix: impl Into<String>,
        standby_repo_prefix: impl Into<String>,
        primary_log_path: impl Into<String>,
        standby_log_path: impl Into<String>,
        state_path: impl Into<String>,
    ) -> Self {
        Self {
            primary_repo_prefix: primary_repo_prefix.into(),
            standby_repo_prefix: standby_repo_prefix.into(),
            primary_log_path: primary_log_path.into(),
            standby_log_path: standby_log_path.into(),
            state_path: state_path.into(),
            key: None,
            key_provider: None,
        }
    }

    pub fn with_key(mut self, key: CryptoKey) -> Self {
        self.key = Some(key);
        self
    }

    pub fn with_key_provider(mut self, provider: Arc<dyn KeyProvider>) -> Self {
        self.key_provider = Some(provider);
        self
    }

    fn key_ref(&self) -> KeyRef<'_> {
        match &self.key_provider {
            Some(provider) => KeyRef::Provider(provider.as_ref()),
            None => KeyRef::from_key(self.key.as_ref()),
        }
    }

    fn restore_key_ref<'a>(&'a self, options: &'a RestoreOptions) -> KeyRef<'a> {
        if let Some(provider) = options.key_provider.as_deref() {
            KeyRef::Provider(provider)
        } else if options.key.is_some() {
            KeyRef::from_key(options.key.as_ref())
        } else {
            self.key_ref()
        }
    }

    fn validate(&self) -> Result<(), BackupError> {
        if self.primary_log_path.is_empty()
            || self.standby_log_path.is_empty()
            || self.state_path.is_empty()
        {
            return Err(BackupError::InvalidArgument(
                "DR log and state paths must not be empty".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingBackup {
    pub backup_id: u64,
    pub next_file_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DrCheckpoint {
    /// Last backup manifest durably committed on the standby.
    pub backup_id: u64,
    pub pending_backup: Option<PendingBackup>,
    pub log_offset: u64,
    pub log_prefix_crc: u32,
    pub promotion_epoch: u64,
    pub promoted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicationStep {
    pub partitioned: bool,
    pub log_bytes_copied: usize,
    pub log_tail_repaired: bool,
    pub blobs_copied: usize,
    pub manifest_committed: Option<u64>,
    pub checkpoint_updated: bool,
}

impl ReplicationStep {
    pub fn made_progress(&self) -> bool {
        self.log_bytes_copied > 0
            || self.log_tail_repaired
            || self.blobs_copied > 0
            || self.manifest_committed.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromotionReport {
    pub restore: RestoreReport,
    pub promotion_epoch: u64,
    pub replicated_backup_id: u64,
    pub replicated_log_offset: u64,
}

#[derive(Debug)]
pub struct DrReplicator {
    config: DrConfig,
    checkpoint: DrCheckpoint,
    link_available: bool,
    steps: u64,
    bytes_replicated: u64,
}

enum BackupUnit {
    BlobCopied { bytes: u64 },
    ManifestCommitted(u64),
    Idle,
}

impl DrReplicator {
    pub fn open<S: Environment>(
        standby_env: &mut S,
        config: DrConfig,
    ) -> Result<Self, BackupError> {
        config.validate()?;
        let checkpoint = if standby_env.file_exists(&config.state_path) {
            let bytes = read_storage_file(standby_env, &config.state_path)?;
            decode_checkpoint(&bytes)?
        } else {
            DrCheckpoint::default()
        };
        Ok(Self {
            config,
            checkpoint,
            link_available: true,
            steps: 0,
            bytes_replicated: 0,
        })
    }

    pub fn config(&self) -> &DrConfig {
        &self.config
    }

    pub fn checkpoint(&self) -> &DrCheckpoint {
        &self.checkpoint
    }

    pub fn link_available(&self) -> bool {
        self.link_available
    }

    pub fn steps(&self) -> u64 {
        self.steps
    }

    pub fn bytes_replicated(&self) -> u64 {
        self.bytes_replicated
    }

    pub fn set_link_available(&mut self, available: bool) {
        self.link_available = available;
    }

    fn persist_checkpoint<S: Environment>(
        &self,
        standby_env: &mut S,
    ) -> Result<(), BackupError> {
        let bytes = encode_checkpoint(&self.checkpoint);
        write_file_atomic(standby_env, &self.config.state_path, &bytes)?;
        Ok(())
    }

    fn replicate_log_inner<P: Environment, S: Environment>(
        &mut self,
        primary_env: &mut P,
        standby_env: &mut S,
        max_log_bytes: usize,
    ) -> Result<(usize, bool, bool), BackupError> {
        let primary_path = self.config.primary_log_path.clone();
        let standby_path = self.config.standby_log_path.clone();
        let primary_len = if primary_env.file_exists(&primary_path) {
            let file = primary_env.open_file(&primary_path)?;
            file.len()?
        } else {
            0
        };
        if self.checkpoint.log_offset > primary_len {
            return Err(BackupError::CorruptBackup(format!(
                "primary log length {primary_len} is behind checkpoint offset {}",
                self.checkpoint.log_offset
            )));
        }
        if self.checkpoint.log_offset > 0 {
            let prefix_crc = crc_range(
                primary_env,
                &primary_path,
                0,
                self.checkpoint.log_offset,
            )?;
            if prefix_crc != self.checkpoint.log_prefix_crc {
                return Err(BackupError::CorruptBackup(
                    "primary log prefix diverged from replicated checkpoint".to_string(),
                ));
            }
        }
        let standby_len = if standby_env.file_exists(&standby_path) {
            let file = standby_env.open_file(&standby_path)?;
            Some(file.len()?)
        } else {
            None
        };
        if self.checkpoint.log_offset > 0 {
            match standby_len {
                Some(len) if len >= self.checkpoint.log_offset => {}
                _ => {
                    return Err(BackupError::CorruptBackup(
                        "standby log is missing or shorter than replicated checkpoint"
                            .to_string(),
                    ))
                }
            }
        }
        let remaining = primary_len - self.checkpoint.log_offset;
        let to_copy = remaining.min(max_log_bytes as u64) as usize;
        let mut tail_repaired = false;
        if let Some(len) = standby_len {
            if len > self.checkpoint.log_offset && to_copy == 0 {
                let mut file = standby_env.open_file(&standby_path)?;
                file.set_len(self.checkpoint.log_offset)?;
                file.sync_all()?;
                tail_repaired = true;
            }
        }
        if to_copy == 0 {
            return Ok((0, tail_repaired, false));
        }
        let chunk = read_range(
            primary_env,
            &primary_path,
            self.checkpoint.log_offset,
            to_copy,
        )?;
        write_log_chunk(
            standby_env,
            &standby_path,
            self.checkpoint.log_offset,
            &chunk,
            self.checkpoint.log_offset > 0,
        )?;
        let new_end = self.checkpoint.log_offset + to_copy as u64;
        let new_crc = crc_range(primary_env, &primary_path, 0, new_end)?;
        self.checkpoint.log_offset = new_end;
        self.checkpoint.log_prefix_crc = new_crc;
        self.persist_checkpoint(standby_env)?;
        Ok((to_copy, tail_repaired, true))
    }

    fn replicate_backup_unit<P: Environment, S: Environment>(
        &mut self,
        primary_env: &mut P,
        standby_env: &mut S,
    ) -> Result<BackupUnit, BackupError> {
        let pending = match self.checkpoint.pending_backup.clone() {
            Some(pending) => pending,
            None => {
                let backups = super::list_backups_keyed(
                    primary_env,
                    &self.config.primary_repo_prefix,
                    self.config.key_ref(),
                )?;
                let next = backups
                    .into_iter()
                    .find(|manifest| manifest.backup_id > self.checkpoint.backup_id)
                    .map(|manifest| manifest.backup_id);
                let Some(backup_id) = next else {
                    return Ok(BackupUnit::Idle);
                };
                let pending = PendingBackup {
                    backup_id,
                    next_file_index: 0,
                };
                self.checkpoint.pending_backup = Some(pending.clone());
                self.persist_checkpoint(standby_env)?;
                pending
            }
        };
        let manifest = load_manifest_at(
            primary_env,
            &manifest_path(&self.config.primary_repo_prefix, pending.backup_id),
            self.config.key_ref(),
        )?;
        if pending.next_file_index < manifest.files.len() {
            let entry = &manifest.files[pending.next_file_index];
            // Verify the source blob against manifest metadata before copying raw bytes.
            let _ = load_blob_entry(
                primary_env,
                &self.config.primary_repo_prefix,
                entry,
                self.config.key_ref(),
            )?;
            let src = blob_path(&self.config.primary_repo_prefix, &entry.blob);
            let dst = blob_path(&self.config.standby_repo_prefix, &entry.blob);
            let raw = read_storage_file(primary_env, &src)?;
            if entry.kind == BackupFileKind::Manifest && entry.suffix != ".manifest" {
                return Err(BackupError::CorruptBackup(
                    "invalid manifest file kind in backup entry".to_string(),
                ));
            }
            write_file_atomic(standby_env, &dst, &raw)?;
            let bytes = raw.len() as u64;
            let updated = PendingBackup {
                backup_id: pending.backup_id,
                next_file_index: pending.next_file_index + 1,
            };
            self.checkpoint.pending_backup = Some(updated);
            self.persist_checkpoint(standby_env)?;
            return Ok(BackupUnit::BlobCopied { bytes });
        }
        // All blobs are durable on the standby: commit the manifest last.
        let stand_path = manifest_path(&self.config.standby_repo_prefix, pending.backup_id);
        let encoded = encode_manifest_bytes(&manifest)?;
        write_file_atomic(standby_env, &stand_path, &encoded)?;
        self.checkpoint.backup_id = pending.backup_id;
        self.checkpoint.pending_backup = None;
        self.persist_checkpoint(standby_env)?;
        Ok(BackupUnit::ManifestCommitted(pending.backup_id))
    }

    /// Advances replication by up to `max_log_bytes` of log and `max_blobs` backup
    /// blob copies (plus a manifest commit when a backup's blobs are complete).
    pub fn replicate_step<P: Environment, S: Environment>(
        &mut self,
        primary_env: &mut P,
        standby_env: &mut S,
        max_log_bytes: usize,
        max_blobs: usize,
    ) -> Result<ReplicationStep, BackupError> {
        if self.checkpoint.promoted {
            return Err(BackupError::InvalidArgument(
                "standby has been promoted; refusing replication from old primary".to_string(),
            ));
        }
        if !self.link_available {
            return Ok(ReplicationStep {
                partitioned: true,
                ..ReplicationStep::default()
            });
        }
        let mut step = ReplicationStep::default();
        let (log_bytes, tail_repaired, log_persisted) =
            self.replicate_log_inner(primary_env, standby_env, max_log_bytes)?;
        step.log_bytes_copied = log_bytes;
        step.log_tail_repaired = tail_repaired;
        step.checkpoint_updated |= log_persisted || tail_repaired;
        let mut blobs_copied = 0usize;
        while blobs_copied < max_blobs {
            match self.replicate_backup_unit(primary_env, standby_env)? {
                BackupUnit::Idle => break,
                BackupUnit::BlobCopied { bytes } => {
                    blobs_copied += 1;
                    step.blobs_copied += 1;
                    step.checkpoint_updated = true;
                    self.bytes_replicated += bytes;
                }
                BackupUnit::ManifestCommitted(id) => {
                    step.manifest_committed = Some(id);
                    step.checkpoint_updated = true;
                    break;
                }
            }
        }
        self.bytes_replicated += log_bytes as u64;
        self.steps += 1;
        Ok(step)
    }

    /// Repeats `replicate_step` until no further progress is possible.
    pub fn replicate_until_caught_up<P: Environment, S: Environment>(
        &mut self,
        primary_env: &mut P,
        standby_env: &mut S,
        max_rounds: usize,
    ) -> Result<ReplicationStep, BackupError> {
        let mut total = ReplicationStep::default();
        for _ in 0..max_rounds {
            let step = self.replicate_step(primary_env, standby_env, 1 << 20, 64)?;
            if step.partitioned {
                total.partitioned = true;
                break;
            }
            total.log_bytes_copied += step.log_bytes_copied;
            total.log_tail_repaired |= step.log_tail_repaired;
            total.blobs_copied += step.blobs_copied;
            total.checkpoint_updated |= step.checkpoint_updated;
            if let Some(id) = step.manifest_committed {
                total.manifest_committed = Some(id);
            }
            if !step.made_progress() {
                break;
            }
        }
        Ok(total)
    }

    pub fn verify_standby<S: Environment>(
        &self,
        standby_env: &mut S,
        backup_id: Option<u64>,
    ) -> Result<VerificationReport, BackupError> {
        verify_backup_keyed(
            standby_env,
            &self.config.standby_repo_prefix,
            backup_id,
            self.config.key_ref(),
        )
    }

    /// Verifies a standby repository through an explicit key provider.
    pub fn verify_standby_with_provider<S: Environment>(
        &self,
        standby_env: &mut S,
        backup_id: Option<u64>,
        provider: &dyn KeyProvider,
    ) -> Result<VerificationReport, BackupError> {
        verify_backup_keyed(
            standby_env,
            &self.config.standby_repo_prefix,
            backup_id,
            KeyRef::Provider(provider),
        )
    }

    /// Prunes retained backups on the standby repository using the DR key configuration.
    pub fn prune_standby<S: Environment>(
        &self,
        standby_env: &mut S,
        keep_last: usize,
    ) -> Result<super::PruneReport, BackupError> {
        prune_backups_keyed(
            standby_env,
            &self.config.standby_repo_prefix,
            keep_last,
            self.config.key_ref(),
        )
    }

    /// Promotes the standby by verifying and restoring the last committed backup
    /// into `target_prefix` on the standby environment.
    pub fn promote_standby<S: Environment>(
        &mut self,
        standby_env: &mut S,
        target_prefix: &str,
        options: &RestoreOptions,
    ) -> Result<PromotionReport, BackupError> {
        if self.checkpoint.promoted {
            return Err(BackupError::InvalidArgument(
                "standby has already been promoted".to_string(),
            ));
        }
        let backup_id = options.backup_id.unwrap_or(self.checkpoint.backup_id);
        if backup_id == 0 {
            return Err(BackupError::NotFound(
                "no replicated backup is available on standby".to_string(),
            ));
        }
        let mut effective = options.clone();
        effective.backup_id = Some(backup_id);
        if effective.key_provider.is_none() && effective.key.is_none() {
            if self.config.key_provider.is_some() {
                effective.key_provider = self.config.key_provider.clone();
            } else {
                effective.key = self.config.key;
            }
        }
        verify_backup_keyed(
            standby_env,
            &self.config.standby_repo_prefix,
            Some(backup_id),
            self.config.restore_key_ref(&effective),
        )?;
        let restore = restore_backup_local(
            standby_env,
            &self.config.standby_repo_prefix,
            target_prefix,
            &effective,
        )?;
        self.checkpoint.promoted = true;
        self.checkpoint.promotion_epoch += 1;
        let promotion_epoch = self.checkpoint.promotion_epoch;
        let replicated_backup_id = self.checkpoint.backup_id;
        let replicated_log_offset = self.checkpoint.log_offset;
        self.persist_checkpoint(standby_env)?;
        Ok(PromotionReport {
            restore,
            promotion_epoch,
            replicated_backup_id,
            replicated_log_offset,
        })
    }
}

fn read_range<E: Environment>(
    env: &mut E,
    path: &str,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, BackupError> {
    if !env.file_exists(path) {
        return Err(BackupError::Io(IoError::NotFound));
    }
    let file = env.open_file(path)?;
    let mut bytes = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(offset, &mut bytes)?;
    }
    Ok(bytes)
}

fn crc_range<E: Environment>(
    env: &mut E,
    path: &str,
    offset: u64,
    len: u64,
) -> Result<u32, BackupError> {
    let file = env.open_file(path)?;
    let mut hasher = Crc32c::new();
    let mut pos = offset;
    let end = offset
        .checked_add(len)
        .ok_or_else(|| BackupError::InvalidArgument("DR log range overflow".to_string()))?;
    while pos < end {
        let chunk_len = (end - pos).min(READ_CHUNK as u64) as usize;
        let mut buf = vec![0u8; chunk_len];
        file.read_exact_at(pos, &mut buf)?;
        hasher.update(&buf);
        pos += chunk_len as u64;
    }
    Ok(hasher.finalize())
}

fn write_log_chunk<E: Environment>(
    env: &mut E,
    path: &str,
    offset: u64,
    chunk: &[u8],
    must_exist: bool,
) -> Result<(), BackupError> {
    if must_exist && !env.file_exists(path) {
        return Err(BackupError::CorruptBackup(
            "standby log missing behind checkpoint".to_string(),
        ));
    }
    let mut last_err = None;
    for _ in 0..128 {
        let attempt = (|| -> IoResult<()> {
            let mut file = env.open_file(path)?;
            file.set_len(offset)?;
            file.write_all_at(offset, chunk)?;
            file.sync_all()?;
            Ok(())
        })();
        match attempt {
            Ok(()) => return Ok(()),
            Err(IoError::Interrupted) => continue,
            Err(err) => {
                last_err = Some(err);
                break;
            }
        }
    }
    Err(BackupError::Io(last_err.unwrap_or(IoError::Interrupted)))
}

fn encode_checkpoint(checkpoint: &DrCheckpoint) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&DR_STATE_MAGIC.to_le_bytes());
    out.extend_from_slice(&DR_STATE_VERSION.to_le_bytes());
    out.extend_from_slice(&checkpoint.backup_id.to_le_bytes());
    match &checkpoint.pending_backup {
        Some(pending) => {
            out.push(1);
            out.extend_from_slice(&pending.backup_id.to_le_bytes());
            out.extend_from_slice(&(pending.next_file_index as u64).to_le_bytes());
        }
        None => out.push(0),
    }
    out.extend_from_slice(&checkpoint.log_offset.to_le_bytes());
    out.extend_from_slice(&checkpoint.log_prefix_crc.to_le_bytes());
    out.extend_from_slice(&checkpoint.promotion_epoch.to_le_bytes());
    out.push(u8::from(checkpoint.promoted));
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn decode_checkpoint(bytes: &[u8]) -> Result<DrCheckpoint, BackupError> {
    if bytes.len() < 8 + 4 {
        return Err(BackupError::CorruptBackup(
            "DR checkpoint state too small".to_string(),
        ));
    }
    let body_len = bytes.len() - 4;
    let stored = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if crc32c(&bytes[..body_len]) != stored {
        return Err(BackupError::CorruptBackup(
            "DR checkpoint CRC32C mismatch".to_string(),
        ));
    }
    let mut pos = 0usize;
    let magic = read_u32(bytes, &mut pos, body_len)?;
    if magic != DR_STATE_MAGIC {
        return Err(BackupError::CorruptBackup(
            "invalid DR checkpoint magic".to_string(),
        ));
    }
    let version = read_u32(bytes, &mut pos, body_len)?;
    if version != DR_STATE_VERSION {
        return Err(BackupError::UnsupportedVersion(version));
    }
    let backup_id = read_u64(bytes, &mut pos, body_len)?;
    let pending_flag = read_u8(bytes, &mut pos, body_len)?;
    let pending_backup = match pending_flag {
        0 => None,
        1 => {
            let id = read_u64(bytes, &mut pos, body_len)?;
            let next_file_index = read_u64(bytes, &mut pos, body_len)? as usize;
            Some(PendingBackup {
                backup_id: id,
                next_file_index,
            })
        }
        other => {
            return Err(BackupError::CorruptBackup(format!(
                "invalid DR pending flag {other}"
            )))
        }
    };
    let log_offset = read_u64(bytes, &mut pos, body_len)?;
    let log_prefix_crc = read_u32(bytes, &mut pos, body_len)?;
    let promotion_epoch = read_u64(bytes, &mut pos, body_len)?;
    let promoted = match read_u8(bytes, &mut pos, body_len)? {
        0 => false,
        1 => true,
        other => {
            return Err(BackupError::CorruptBackup(format!(
                "invalid DR promoted flag {other}"
            )))
        }
    };
    if pos != body_len {
        return Err(BackupError::CorruptBackup(
            "trailing bytes in DR checkpoint".to_string(),
        ));
    }
    Ok(DrCheckpoint {
        backup_id,
        pending_backup,
        log_offset,
        log_prefix_crc,
        promotion_epoch,
        promoted,
    })
}

fn read_u8(bytes: &[u8], pos: &mut usize, limit: usize) -> Result<u8, BackupError> {
    if *pos >= limit {
        return Err(BackupError::CorruptBackup(
            "truncated DR checkpoint".to_string(),
        ));
    }
    let value = bytes[*pos];
    *pos += 1;
    Ok(value)
}

fn read_u32(bytes: &[u8], pos: &mut usize, limit: usize) -> Result<u32, BackupError> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| BackupError::CorruptBackup("DR checkpoint read overflow".to_string()))?;
    if end > limit {
        return Err(BackupError::CorruptBackup(
            "truncated DR checkpoint".to_string(),
        ));
    }
    let value = u32::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}

fn read_u64(bytes: &[u8], pos: &mut usize, limit: usize) -> Result<u64, BackupError> {
    let end = pos
        .checked_add(8)
        .ok_or_else(|| BackupError::CorruptBackup("DR checkpoint read overflow".to_string()))?;
    if end > limit {
        return Err(BackupError::CorruptBackup(
            "truncated DR checkpoint".to_string(),
        ));
    }
    let value = u64::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}
