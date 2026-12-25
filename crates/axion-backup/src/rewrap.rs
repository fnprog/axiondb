//! Repository-wide backup rewrap/key rotation.
//!
//! Rotation verifies every blob and manifest before touching the repository, rewrites
//! encrypted objects atomically under the new active key, and verifies the whole
//! repository again using only the new key. Plaintext objects are preserved untouched.
//! Objects already protected by the new key are skipped, so interrupted runs resume
//! idempotently.

use std::fmt;
use std::sync::Arc;

use axion_crypto::{
    encrypt_file_with_algorithm, envelope_key_algorithm, envelope_key_id, envelope_open,
    envelope_seal_with_algorithm, is_key_envelope, is_raw_envelope, raw_envelope_algorithm,
    CryptoAlgorithm, CryptoKey, KeyProvider,
};
use axion_hal::{crc32c, Environment, IoError, IoResult};

use super::{
    blobs_dir, decode_manifest_bytes, fnv64, manifests_dir, read_storage_file, retry_interrupted,
    validate_manifest_schemas, validate_prefix, write_file_atomic, BackupError, BACKUP_ENVELOPE_AAD,
};

/// Options for repository rewrap. Old sources may include both a provider and a legacy
/// raw key so repositories with mixed envelope formats can be migrated.
#[derive(Clone, Default)]
pub struct RewrapOptions {
    pub old_provider: Option<Arc<dyn KeyProvider>>,
    pub new_provider: Option<Arc<dyn KeyProvider>>,
    pub old_key: Option<CryptoKey>,
    pub new_key: Option<CryptoKey>,
    /// Cipher for rewritten objects. `None` uses the new provider's configured default
    /// (or preserves the existing cipher for raw-key rotation).
    pub new_algorithm: Option<CryptoAlgorithm>,
}

impl RewrapOptions {
    pub fn with_providers(
        old_provider: Arc<dyn KeyProvider>,
        new_provider: Arc<dyn KeyProvider>,
    ) -> Self {
        Self {
            old_provider: Some(old_provider),
            new_provider: Some(new_provider),
            ..Self::default()
        }
    }

    pub fn with_keys(old_key: CryptoKey, new_key: CryptoKey) -> Self {
        Self {
            old_key: Some(old_key),
            new_key: Some(new_key),
            ..Self::default()
        }
    }

    pub fn with_new_algorithm(mut self, algorithm: CryptoAlgorithm) -> Self {
        self.new_algorithm = Some(algorithm);
        self
    }
}

impl fmt::Debug for RewrapOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RewrapOptions")
            .field("old_key", &self.old_key.is_some())
            .field("new_key", &self.new_key.is_some())
            .field(
                "old_provider",
                &self.old_provider.as_ref().map(|p| p.active_key_id().ok()),
            )
            .field(
                "new_provider",
                &self.new_provider.as_ref().map(|p| p.active_key_id().ok()),
            )
            .field("new_algorithm", &self.new_algorithm)
            .finish()
    }
}

/// Counts for a completed repository rewrap. `skipped_*` includes plaintext objects and
/// encrypted objects already under the new active key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RewrapReport {
    pub rotated_blobs: usize,
    pub rotated_manifests: usize,
    pub skipped_blobs: usize,
    pub skipped_manifests: usize,
    pub plaintext_blobs: usize,
    pub plaintext_manifests: usize,
    pub already_active_blobs: usize,
    pub already_active_manifests: usize,
    pub failed_blobs: usize,
    pub failed_manifests: usize,
}

impl RewrapReport {
    pub fn rotated(&self) -> usize {
        self.rotated_blobs + self.rotated_manifests
    }

    pub fn skipped(&self) -> usize {
        self.skipped_blobs + self.skipped_manifests
    }

    pub fn failed(&self) -> usize {
        self.failed_blobs + self.failed_manifests
    }
}

#[derive(Clone, Copy)]
struct KeySource<'a> {
    raw: Option<&'a CryptoKey>,
    provider: Option<&'a dyn KeyProvider>,
}

impl<'a> KeySource<'a> {
    fn new(raw: Option<&'a CryptoKey>, provider: Option<&'a dyn KeyProvider>) -> Self {
        Self { raw, provider }
    }

    fn is_some(self) -> bool {
        self.raw.is_some() || self.provider.is_some()
    }
}

struct RewrapKeys<'a> {
    old: KeySource<'a>,
    new: KeySource<'a>,
    new_algorithm: Option<CryptoAlgorithm>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObjectEncryption {
    Plaintext,
    KeyEnvelope,
    RawEnvelope,
}

fn encryption_kind(bytes: &[u8]) -> ObjectEncryption {
    if is_key_envelope(bytes) {
        ObjectEncryption::KeyEnvelope
    } else if is_raw_envelope(bytes) {
        ObjectEncryption::RawEnvelope
    } else {
        ObjectEncryption::Plaintext
    }
}

fn object_algorithm(kind: ObjectEncryption, raw: &[u8]) -> Option<CryptoAlgorithm> {
    match kind {
        ObjectEncryption::KeyEnvelope => envelope_key_algorithm(raw).ok(),
        ObjectEncryption::RawEnvelope => raw_envelope_algorithm(raw).ok(),
        ObjectEncryption::Plaintext => None,
    }
}

fn desired_algorithm(
    kind: ObjectEncryption,
    raw: &[u8],
    keys: &RewrapKeys<'_>,
) -> CryptoAlgorithm {
    if let Some(algorithm) = keys.new_algorithm {
        return algorithm;
    }
    if let Some(provider) = keys.new.provider {
        return provider.algorithm();
    }
    object_algorithm(kind, raw).unwrap_or(CryptoAlgorithm::XChaCha20Poly1305)
}

enum DecryptOutcome {
    AlreadyActive(Vec<u8>),
    NeedsRotation(Vec<u8>),
}

fn decrypt_object<E: Environment>(
    env: &mut E,
    path: &str,
    raw: &[u8],
    kind: ObjectEncryption,
    keys: &RewrapKeys<'_>,
) -> Result<DecryptOutcome, BackupError> {
    match kind {
        ObjectEncryption::Plaintext => Err(BackupError::CorruptBackup(format!(
            "object {path} is not encrypted"
        ))),
        ObjectEncryption::KeyEnvelope => {
            let key_id = envelope_key_id(raw).map_err(|err| {
                BackupError::Encryption(format!("failed to parse envelope {path}: {err}"))
            })?;
            let current_algorithm = envelope_key_algorithm(raw).map_err(|err| {
                BackupError::Encryption(format!("failed to parse envelope {path}: {err}"))
            })?;
            let target_algorithm = desired_algorithm(kind, raw, keys);
            let mut last_err: Option<IoError> = None;
            if let Some(new_provider) = keys.new.provider {
                match envelope_open(env, new_provider, BACKUP_ENVELOPE_AAD, raw) {
                    Ok(plain) => {
                        let active = new_provider.active_key_id()?;
                        return Ok(if key_id == active && current_algorithm == target_algorithm {
                            DecryptOutcome::AlreadyActive(plain)
                        } else {
                            DecryptOutcome::NeedsRotation(plain)
                        });
                    }
                    Err(err) => last_err = Some(err),
                }
            }
            if let Some(old_provider) = keys.old.provider {
                match envelope_open(env, old_provider, BACKUP_ENVELOPE_AAD, raw) {
                    Ok(plain) => return Ok(DecryptOutcome::NeedsRotation(plain)),
                    Err(err) => last_err = last_err.or(Some(err)),
                }
            }
            Err(BackupError::Encryption(format!(
                "failed to decrypt envelope {path} with key id {key_id:?}: {}",
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no matching key provider configured".to_string())
            )))
        }
        ObjectEncryption::RawEnvelope => {
            let current_algorithm = raw_envelope_algorithm(raw).map_err(|err| {
                BackupError::Encryption(format!("failed to parse envelope {path}: {err}"))
            })?;
            let target_algorithm = desired_algorithm(kind, raw, keys);
            let mut last_err: Option<IoError> = None;
            if let Some(new_key) = keys.new.raw {
                match decrypt_file_raw(env, path, new_key) {
                    Ok(plain) => {
                        return Ok(if current_algorithm == target_algorithm {
                            DecryptOutcome::AlreadyActive(plain)
                        } else {
                            DecryptOutcome::NeedsRotation(plain)
                        })
                    }
                    Err(err) => last_err = Some(err),
                }
            }
            if let Some(old_key) = keys.old.raw {
                match decrypt_file_raw(env, path, old_key) {
                    Ok(plain) => return Ok(DecryptOutcome::NeedsRotation(plain)),
                    Err(err) => last_err = last_err.or(Some(err)),
                }
            }
            Err(BackupError::Encryption(format!(
                "failed to decrypt raw envelope {path}: {}",
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no matching raw key configured".to_string())
            )))
        }
    }
}

fn decrypt_file_raw<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
) -> IoResult<Vec<u8>> {
    retry_interrupted(|| axion_crypto::decrypt_file(env, path, key))
}

fn write_encrypted_object<E: Environment>(
    env: &mut E,
    path: &str,
    plaintext: &[u8],
    target: KeySource<'_>,
    algorithm: CryptoAlgorithm,
) -> Result<(), BackupError> {
    if let Some(provider) = target.provider {
        let (_, bytes) = envelope_seal_with_algorithm(
            env,
            provider,
            algorithm,
            BACKUP_ENVELOPE_AAD,
            plaintext,
        )?;
        write_file_atomic(env, path, &bytes)?;
        Ok(())
    } else if let Some(key) = target.raw {
        let key = *key;
        retry_interrupted(|| {
            encrypt_file_with_algorithm(env, path, &key, algorithm, plaintext).map(|_| ())
        })?;
        Ok(())
    } else {
        Err(BackupError::InvalidArgument(
            "rewrap requires a new key or key provider".to_string(),
        ))
    }
}

#[derive(Debug, Clone, Copy)]
struct BlobMeta {
    encrypted: bool,
    size: u64,
    crc: u32,
    fnv: u64,
}

fn parse_blob_name(name: &str) -> Result<Option<BlobMeta>, BackupError> {
    let mut parts = name.split('-');
    let flag = parts.next().unwrap_or("");
    if flag != "e" && flag != "p" {
        return Ok(None);
    }
    let (Some(size), Some(crc), Some(fnv), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(BackupError::CorruptBackup(format!(
            "malformed blob name {name:?}"
        )));
    };
    let size = u64::from_str_radix(size, 16).map_err(|_| {
        BackupError::CorruptBackup(format!("invalid blob size in name {name:?}"))
    })?;
    let crc = u32::from_str_radix(crc, 16).map_err(|_| {
        BackupError::CorruptBackup(format!("invalid blob CRC in name {name:?}"))
    })?;
    let fnv = u64::from_str_radix(fnv, 16).map_err(|_| {
        BackupError::CorruptBackup(format!("invalid blob FNV in name {name:?}"))
    })?;
    Ok(Some(BlobMeta {
        encrypted: flag == "e",
        size,
        crc,
        fnv,
    }))
}

fn verify_plaintext_blob(name: &str, meta: BlobMeta, plain: &[u8]) -> Result<(), BackupError> {
    if plain.len() as u64 != meta.size {
        return Err(BackupError::CorruptBackup(format!(
            "blob {name} size mismatch: expected {}, got {}",
            meta.size,
            plain.len()
        )));
    }
    if crc32c(plain) != meta.crc {
        return Err(BackupError::CorruptBackup(format!(
            "blob {name} CRC32C mismatch"
        )));
    }
    if fnv64(plain) != meta.fnv {
        return Err(BackupError::CorruptBackup(format!(
            "blob {name} FNV64 mismatch"
        )));
    }
    Ok(())
}

fn list_repo_files<E: Environment>(
    env: &mut E,
    repo_prefix: &str,
) -> Result<(Vec<(String, String)>, Vec<String>), BackupError> {
    let blobs_prefix = format!("{}/", blobs_dir(repo_prefix));
    let manifests_prefix = format!("{}/", manifests_dir(repo_prefix));
    let mut blobs = Vec::new();
    let mut manifests = Vec::new();
    let mut paths = env.list_files();
    paths.sort();
    for path in paths {
        if let Some(name) = path.strip_prefix(&blobs_prefix) {
            if !name.is_empty() && !name.contains('/') && !name.ends_with(".tmp") {
                blobs.push((path.clone(), name.to_string()));
            }
        } else if let Some(name) = path.strip_prefix(&manifests_prefix) {
            if !name.is_empty() && !name.contains('/') && name.ends_with(".manifest") {
                manifests.push(path.clone());
            }
        }
    }
    Ok((blobs, manifests))
}

struct ScanResult {
    blob_paths: Vec<(String, String, BlobMeta)>,
    manifest_paths: Vec<String>,
    pending_blobs: Vec<(String, BlobMeta)>,
    pending_manifests: Vec<String>,
    report: RewrapReport,
}

fn verify_manifest_entries(
    manifest_path: &str,
    manifest: &super::BackupManifest,
    blob_metas: &std::collections::BTreeMap<String, BlobMeta>,
) -> Result<(), BackupError> {
    for entry in &manifest.files {
        let Some(meta) = blob_metas.get(&entry.blob) else {
            return Err(BackupError::CorruptBackup(format!(
                "manifest {manifest_path} references missing blob {}",
                entry.blob
            )));
        };
        let expected = super::blob_key(entry.size, entry.crc32c, entry.fnv64, entry.encrypted);
        if expected != entry.blob {
            return Err(BackupError::CorruptBackup(format!(
                "manifest {manifest_path} blob reference {} does not match checksum metadata",
                entry.blob
            )));
        }
        if entry.encrypted != meta.encrypted
            || entry.size != meta.size
            || entry.crc32c != meta.crc
            || entry.fnv64 != meta.fnv
        {
            return Err(BackupError::CorruptBackup(format!(
                "manifest {manifest_path} metadata disagrees with blob {}",
                entry.blob
            )));
        }
    }
    Ok(())
}

/// Preflight or postflight verification pass. When `new_only` is true, encrypted objects
/// must decrypt with the new target alone and (for providers) carry its active key id.
fn scan_and_verify<E: Environment>(
    env: &mut E,
    repo_prefix: &str,
    keys: &RewrapKeys<'_>,
    new_only: bool,
) -> Result<ScanResult, BackupError> {
    let (blob_paths, manifest_paths) = list_repo_files(env, repo_prefix)?;
    let mut result = ScanResult {
        blob_paths: Vec::new(),
        manifest_paths: Vec::new(),
        pending_blobs: Vec::new(),
        pending_manifests: Vec::new(),
        report: RewrapReport::default(),
    };
    let mut blob_metas = std::collections::BTreeMap::new();
    for (path, name) in blob_paths {
        let raw = read_storage_file(env, &path)?;
        let parsed = parse_blob_name(&name)?;
        let meta = match parsed {
            Some(meta) => meta,
            None => {
                // Unknown non-content-addressed file: preserve as plaintext.
                result.report.plaintext_blobs += 1;
                result.report.skipped_blobs += 1;
                continue;
            }
        };
        result.blob_paths.push((path.clone(), name.clone(), meta));
        blob_metas.insert(name.clone(), meta);
        if !meta.encrypted {
            // A plaintext-named blob may coincidentally start with envelope magic; the
            // manifest flag is authoritative, so treat it as plaintext bytes.
            verify_plaintext_blob(&name, meta, &raw)?;
            result.report.plaintext_blobs += 1;
            result.report.skipped_blobs += 1;
            continue;
        }
        let kind = encryption_kind(&raw);
        if kind == ObjectEncryption::Plaintext {
            return Err(BackupError::CorruptBackup(format!(
                "encrypted blob {path} does not contain a valid envelope"
            )));
        }
        let effective_keys = if new_only {
            RewrapKeys {
                old: KeySource::new(None, None),
                new: keys.new,
                new_algorithm: keys.new_algorithm,
            }
        } else {
            RewrapKeys {
                old: keys.old,
                new: keys.new,
                new_algorithm: keys.new_algorithm,
            }
        };
        if new_only {
            if let Some(provider) = keys.new.provider {
                if kind != ObjectEncryption::KeyEnvelope {
                    return Err(BackupError::CorruptBackup(format!(
                        "blob {path} is not a key envelope after rotation"
                    )));
                }
                let key_id = envelope_key_id(&raw)?;
                let active = provider.active_key_id()?;
                if key_id != active {
                    return Err(BackupError::Encryption(format!(
                        "blob {path} still references key id {key_id:?}, expected {active:?}"
                    )));
                }
                let actual_algorithm = envelope_key_algorithm(&raw)?;
                let target_algorithm = desired_algorithm(kind, &raw, keys);
                if actual_algorithm != target_algorithm {
                    return Err(BackupError::Encryption(format!(
                        "blob {path} uses {}, expected {}",
                        actual_algorithm.as_str(),
                        target_algorithm.as_str()
                    )));
                }
            } else if keys.new.raw.is_some() {
                if kind != ObjectEncryption::RawEnvelope {
                    return Err(BackupError::CorruptBackup(format!(
                        "blob {path} is not a raw key envelope after rotation"
                    )));
                }
                let actual_algorithm = raw_envelope_algorithm(&raw)?;
                let target_algorithm = desired_algorithm(kind, &raw, keys);
                if actual_algorithm != target_algorithm {
                    return Err(BackupError::Encryption(format!(
                        "blob {path} uses {}, expected {}",
                        actual_algorithm.as_str(),
                        target_algorithm.as_str()
                    )));
                }
            }
        }
        let (plain, already_active) =
            match decrypt_object(env, &path, &raw, kind, &effective_keys)? {
                DecryptOutcome::AlreadyActive(p) => (p, true),
                DecryptOutcome::NeedsRotation(p) => {
                    if new_only {
                        return Err(BackupError::Encryption(format!(
                            "blob {path} still requires the old key after rotation"
                        )));
                    }
                    (p, false)
                }
            };
        verify_plaintext_blob(&name, meta, &plain)?;
        if !new_only {
            if already_active {
                result.report.already_active_blobs += 1;
                result.report.skipped_blobs += 1;
            } else {
                result.pending_blobs.push((path, meta));
            }
        }
    }

    for path in manifest_paths {
        let raw = read_storage_file(env, &path)?;
        let kind = encryption_kind(&raw);
        let manifest_bytes = match kind {
            ObjectEncryption::Plaintext => {
                result.report.plaintext_manifests += 1;
                result.report.skipped_manifests += 1;
                raw
            }
            _ => {
                let effective_keys = if new_only {
                    RewrapKeys {
                        old: KeySource::new(None, None),
                        new: keys.new,
                        new_algorithm: keys.new_algorithm,
                    }
                } else {
                    RewrapKeys {
                        old: keys.old,
                        new: keys.new,
                        new_algorithm: keys.new_algorithm,
                    }
                };
                if new_only {
                    if let Some(provider) = keys.new.provider {
                        if kind != ObjectEncryption::KeyEnvelope {
                            return Err(BackupError::CorruptBackup(format!(
                                "manifest {path} is not a key envelope after rotation"
                            )));
                        }
                        let key_id = envelope_key_id(&raw)?;
                        let active = provider.active_key_id()?;
                        if key_id != active {
                            return Err(BackupError::Encryption(format!(
                                "manifest {path} still references key id {key_id:?}, expected {active:?}"
                            )));
                        }
                        let actual_algorithm = envelope_key_algorithm(&raw)?;
                        let target_algorithm = desired_algorithm(kind, &raw, keys);
                        if actual_algorithm != target_algorithm {
                            return Err(BackupError::Encryption(format!(
                                "manifest {path} uses {}, expected {}",
                                actual_algorithm.as_str(),
                                target_algorithm.as_str()
                            )));
                        }
                    } else if keys.new.raw.is_some() {
                        if kind != ObjectEncryption::RawEnvelope {
                            return Err(BackupError::CorruptBackup(format!(
                                "manifest {path} is not a raw key envelope after rotation"
                            )));
                        }
                        let actual_algorithm = raw_envelope_algorithm(&raw)?;
                        let target_algorithm = desired_algorithm(kind, &raw, keys);
                        if actual_algorithm != target_algorithm {
                            return Err(BackupError::Encryption(format!(
                                "manifest {path} uses {}, expected {}",
                                actual_algorithm.as_str(),
                                target_algorithm.as_str()
                            )));
                        }
                    }
                }
                let (plain, already_active) =
                    match decrypt_object(env, &path, &raw, kind, &effective_keys)? {
                        DecryptOutcome::AlreadyActive(p) => (p, true),
                        DecryptOutcome::NeedsRotation(p) => {
                            if new_only {
                                return Err(BackupError::Encryption(format!(
                                    "manifest {path} still requires the old key after rotation"
                                )));
                            }
                            (p, false)
                        }
                    };
                if !new_only {
                    if already_active {
                        result.report.already_active_manifests += 1;
                        result.report.skipped_manifests += 1;
                    } else {
                        result.pending_manifests.push(path.clone());
                    }
                }
                plain
            }
        };
        let manifest = decode_manifest_bytes(&manifest_bytes).map_err(|err| {
            BackupError::CorruptBackup(format!("manifest {path} failed verification: {err}"))
        })?;
        validate_manifest_schemas(&manifest)?;
        verify_manifest_entries(&path, &manifest, &blob_metas)?;
        result.manifest_paths.push(path);
    }
    Ok(result)
}

fn validate_options(keys: &RewrapKeys<'_>) -> Result<(), BackupError> {
    if keys.new.provider.is_some() && keys.new.raw.is_some() {
        return Err(BackupError::InvalidArgument(
            "rewrap new_provider and new_key are mutually exclusive".to_string(),
        ));
    }
    if !keys.new.is_some() {
        return Err(BackupError::InvalidArgument(
            "rewrap requires a new key or key provider".to_string(),
        ));
    }
    Ok(())
}

fn rewrap_impl<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    keys: RewrapKeys<'_>,
) -> Result<RewrapReport, BackupError> {
    validate_prefix(repo_prefix)?;
    validate_options(&keys)?;
    // Preflight: verify every blob and manifest with old/new sources before mutating.
    let scan = scan_and_verify(repo_env, repo_prefix, &keys, false)?;
    let mut report = scan.report.clone();
    // Rotate blobs before manifests so the manifest remains the authoritative record.
    for (path, meta) in &scan.pending_blobs {
        let raw = read_storage_file(repo_env, path)?;
        let kind = encryption_kind(&raw);
        let plain = match decrypt_object(repo_env, path, &raw, kind, &keys)? {
            DecryptOutcome::NeedsRotation(p) => p,
            DecryptOutcome::AlreadyActive(_) => {
                report.skipped_blobs += 1;
                report.already_active_blobs += 1;
                continue;
            }
        };
        verify_plaintext_blob(path, *meta, &plain)?;
        let algorithm = desired_algorithm(kind, &raw, &keys);
        write_encrypted_object(repo_env, path, &plain, keys.new, algorithm)?;
        report.rotated_blobs += 1;
    }
    for path in &scan.pending_manifests {
        let raw = read_storage_file(repo_env, path)?;
        let kind = encryption_kind(&raw);
        let plain = match decrypt_object(repo_env, path, &raw, kind, &keys)? {
            DecryptOutcome::NeedsRotation(p) => p,
            DecryptOutcome::AlreadyActive(_) => {
                report.skipped_manifests += 1;
                report.already_active_manifests += 1;
                continue;
            }
        };
        // Re-validate the decoded manifest before rewriting its envelope.
        let manifest = decode_manifest_bytes(&plain)?;
        validate_manifest_schemas(&manifest)?;
        let algorithm = desired_algorithm(kind, &raw, &keys);
        write_encrypted_object(repo_env, path, &plain, keys.new, algorithm)?;
        report.rotated_manifests += 1;
    }
    // Postflight: verify everything with only the new key, even for a no-op resume. This
    // also confirms no object
    // was left on an old key id after rotation.
    scan_and_verify(repo_env, repo_prefix, &keys, true)?;
    Ok(report)
}

/// Rewraps all encrypted blob and manifest envelopes in a repository under
/// `new_provider`'s active key. `old_provider` supplies any retired/previous key material.
/// Uses provider key ids; for legacy raw keys use `rewrap_repository_with_options`.
pub fn rewrap_repository<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    old_provider: &dyn KeyProvider,
    new_provider: &dyn KeyProvider,
) -> Result<RewrapReport, BackupError> {
    let keys = RewrapKeys {
        old: KeySource::new(None, Some(old_provider)),
        new: KeySource::new(None, Some(new_provider)),
        new_algorithm: None,
    };
    rewrap_impl(repo_env, repo_prefix, keys)
}

/// Rewraps all encrypted blob and manifest envelopes using explicit old/new key sources.
pub fn rewrap_repository_with_options<R: Environment>(
    repo_env: &mut R,
    repo_prefix: &str,
    options: &RewrapOptions,
) -> Result<RewrapReport, BackupError> {
    let keys = RewrapKeys {
        old: KeySource::new(
            options.old_key.as_ref(),
            options.old_provider.as_deref(),
        ),
        new: KeySource::new(
            options.new_key.as_ref(),
            options.new_provider.as_deref(),
        ),
        new_algorithm: options.new_algorithm,
    };
    rewrap_impl(repo_env, repo_prefix, keys)
}
