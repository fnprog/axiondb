//! Offline at-rest data-directory key rotation.
//!
//! Copies an `EncryptedEnv` data directory encrypted under one key into a new
//! `EncryptedEnv` directory under a fresh key without touching the source.

use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

use axion_crypto::{validate_encrypted_file_header, CryptoAlgorithm, CryptoKey, EncryptedEnv};
use axion_ha::{state as ha_state, HaEncryption};
use axion_hal::{Environment, OsEnv, StorageFile};
use axion_schema::TableEngine;
use axion_search::SearchIndex;
use axion_storage::verify_store;

use crate::lock::{DataDirLock, LOCK_FILE_NAME};

const STATE_FILE: &str = ".axion-rekey.state";
const TMP_SUFFIX: &str = ".rekey.tmp";
const SYNC_SUBTREE: &str = "sync/";
const SYNC_ENCRYPTED_MARKER: &str = "sync/.axion-sync-encrypted";

struct RekeyArgs {
    data_dir: PathBuf,
    out: PathBuf,
    old_data_key_file: Option<PathBuf>,
    old_data_key_env: Option<String>,
    new_data_key_file: Option<PathBuf>,
    new_data_key_env: Option<String>,
    old_ha_key_file: Option<PathBuf>,
    old_ha_key_env: Option<String>,
    new_ha_key_file: Option<PathBuf>,
    new_ha_key_env: Option<String>,
    prefix: String,
    data_cipher: Option<CryptoAlgorithm>,
    force: bool,
}

fn parse_rekey_args(args: &[String]) -> Result<RekeyArgs, String> {
    let mut data_dir = None;
    let mut out = None;
    let mut old_data_key_file = None;
    let mut old_data_key_env = None;
    let mut new_data_key_file = None;
    let mut new_data_key_env = None;
    let mut old_ha_key_file = None;
    let mut old_ha_key_env = None;
    let mut new_ha_key_file = None;
    let mut new_ha_key_env = None;
    let mut prefix = "axion".to_string();
    let mut data_cipher = None;
    let mut force = false;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                data_dir = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-dir".to_string())?,
                ));
            }
            "--out" => {
                i += 1;
                out = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --out".to_string())?,
                ));
            }
            "--old-data-key-file" => {
                i += 1;
                old_data_key_file =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        "missing value for --old-data-key-file".to_string()
                    })?));
            }
            "--old-data-key-env" => {
                i += 1;
                old_data_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --old-data-key-env".to_string())?
                        .clone(),
                );
            }
            "--new-data-key-file" => {
                i += 1;
                new_data_key_file =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        "missing value for --new-data-key-file".to_string()
                    })?));
            }
            "--new-data-key-env" => {
                i += 1;
                new_data_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --new-data-key-env".to_string())?
                        .clone(),
                );
            }
            "--old-ha-key-file" => {
                i += 1;
                old_ha_key_file = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    "missing value for --old-ha-key-file".to_string()
                })?));
            }
            "--old-ha-key-env" => {
                i += 1;
                old_ha_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --old-ha-key-env".to_string())?
                        .clone(),
                );
            }
            "--new-ha-key-file" => {
                i += 1;
                new_ha_key_file = Some(PathBuf::from(args.get(i).ok_or_else(|| {
                    "missing value for --new-ha-key-file".to_string()
                })?));
            }
            "--new-ha-key-env" => {
                i += 1;
                new_ha_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --new-ha-key-env".to_string())?
                        .clone(),
                );
            }
            "--prefix" => {
                i += 1;
                prefix = args
                    .get(i)
                    .ok_or_else(|| "missing value for --prefix".to_string())?
                    .clone();
                if prefix.is_empty() {
                    return Err("--prefix must not be empty".to_string());
                }
            }
            "--data-cipher" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --data-cipher".to_string())?;
                data_cipher = Some(CryptoAlgorithm::parse(val).map_err(|e| e.to_string())?);
            }
            "--fips-mode" => {
                return Err(
                    "--fips-mode is not supported by rekey: raw data keys are not FIPS-attested; use AES-256-GCM with --data-cipher and an attested provider-backed deployment"
                        .to_string(),
                );
            }
            "--force" => force = true,
            "-h" | "--help" => {
                crate::print_usage();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok(RekeyArgs {
        data_dir: data_dir.ok_or_else(|| "rekey requires --data-dir <src>".to_string())?,
        out: out.ok_or_else(|| "rekey requires --out <new-dir>".to_string())?,
        old_data_key_file,
        old_data_key_env,
        new_data_key_file,
        new_data_key_env,
        old_ha_key_file,
        old_ha_key_env,
        new_ha_key_file,
        new_ha_key_env,
        prefix,
        data_cipher,
        force,
    })
}

fn canonical_target_path(path: &Path) -> Result<PathBuf, String> {
    if path.exists() {
        return fs::canonicalize(path)
            .map_err(|e| format!("failed to resolve {}: {e}", path.display()));
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("failed to resolve current directory: {e}"))?
            .join(path)
    };
    let mut existing = absolute.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            break;
        };
        existing = parent;
    }
    let mut base = fs::canonicalize(existing)
        .map_err(|e| format!("failed to resolve {}: {e}", path.display()))?;
    for name in tail.iter().rev() {
        base.push(name);
    }
    Ok(base)
}

fn list_files_under(root: &Path) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    collect_files(root, root, &mut out)?;
    out.sort();
    Ok(out)
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), String> {
    let entries =
        fs::read_dir(dir).map_err(|e| format!("failed to list {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("failed to list {}: {e}", dir.display()))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|e| format!("failed to stat {}: {e}", path.display()))?;
        if file_type.is_dir() {
            collect_files(root, &path, out)?;
        } else {
            let rel = path
                .strip_prefix(root)
                .map_err(|_| format!("failed to relativize {}", path.display()))?;
            let normalized = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push(normalized);
        }
    }
    Ok(())
}

fn safe_rel_path(path: &str) -> bool {
    if path.is_empty() {
        return false;
    }
    let p = Path::new(path);
    !p.is_absolute()
        && p.components()
            .all(|component| matches!(component, Component::Normal(_)))
}

struct RekeyState {
    files: Vec<String>,
}

fn read_state(out: &Path) -> Result<Option<RekeyState>, String> {
    let path = out.join(STATE_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let raw =
        fs::read_to_string(&path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let mut status = None;
    let mut files = Vec::new();
    for line in raw.lines() {
        if let Some(value) = line.strip_prefix("status=") {
            status = Some(value.to_string());
        } else if line.starts_with("reason=") || line.is_empty() {
        } else if let Some(value) = line.strip_prefix("file=") {
            if !safe_rel_path(value) {
                return Err(format!(
                    "invalid file entry in {}: {value:?}",
                    path.display()
                ));
            }
            files.push(value.to_string());
        } else {
            return Err(format!("malformed state file {}", path.display()));
        }
    }
    if status.is_none() {
        return Err(format!(
            "malformed state file {}: missing status",
            path.display()
        ));
    }
    Ok(Some(RekeyState { files }))
}

fn state_allowed_entries(state: &RekeyState) -> BTreeSet<String> {
    let mut allowed = BTreeSet::new();
    for file in &state.files {
        allowed.insert(file.clone());
        allowed.insert(format!("{file}{TMP_SUFFIX}"));
    }
    allowed
}

fn marker_side_entries() -> BTreeSet<String> {
    let mut entries = BTreeSet::new();
    entries.insert(STATE_FILE.to_string());
    entries.insert(format!("{STATE_FILE}.tmp"));
    entries
}

/// Returns `Some(state)` when `--force` should clean a prior marked rekey output,
/// or `None` when the target is absent/empty (only the lock file).
fn check_target(out: &Path, force: bool) -> Result<Option<RekeyState>, String> {
    if !out.exists() {
        return Ok(None);
    }
    if !out.is_dir() {
        return Err(format!(
            "output path {} exists and is not a directory",
            out.display()
        ));
    }
    let entries: Vec<String> = list_files_under(out)?
        .into_iter()
        .filter(|p| p != LOCK_FILE_NAME)
        .collect();
    if entries.is_empty() {
        return Ok(None);
    }
    match read_state(out)? {
        Some(state) => {
            let mut allowed = state_allowed_entries(&state);
            allowed.extend(marker_side_entries());
            let unexpected: Vec<&String> = entries
                .iter()
                .filter(|entry| !allowed.contains(entry.as_str()))
                .collect();
            if !unexpected.is_empty() {
                let sample = unexpected
                    .iter()
                    .take(3)
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "output directory {} is not empty and contains files not owned by a previous axion rekey run (e.g. {sample}); choose a new/empty directory",
                    out.display()
                ));
            }
            if !force {
                return Err(format!(
                    "output directory {} is not empty (contains prior rekey staging/failed output); pass --force to clean only files owned by that marked rekey run",
                    out.display()
                ));
            }
            Ok(Some(state))
        }
        None => {
            let sample = entries
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            if !force {
                Err(format!(
                    "output directory {} is not empty ({} existing file(s), e.g. {sample}); choose a new/empty directory",
                    out.display(),
                    entries.len()
                ))
            } else {
                Err(format!(
                    "output directory {} is not empty and has no axion rekey state marker; --force only cleans files owned by a prior marked rekey run",
                    out.display()
                ))
            }
        }
    }
}

fn clean_marked_target(out: &Path, state: &RekeyState) -> Result<(), String> {
    for file in &state.files {
        for candidate in [file.clone(), format!("{file}{TMP_SUFFIX}")] {
            let path = out.join(&candidate);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(format!("failed to remove {}: {err}", path.display()));
                }
            }
        }
    }
    for marker in marker_side_entries() {
        let path = out.join(marker);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!("failed to remove {}: {err}", path.display()));
            }
        }
    }
    Ok(())
}

fn write_state(
    out: &Path,
    status: &str,
    reason: Option<&str>,
    files: &[String],
) -> Result<(), String> {
    let mut content = format!("status={status}\n");
    if let Some(reason) = reason {
        let reason = reason.replace(['\r', '\n'], " ");
        content.push_str(&format!("reason={reason}\n"));
    }
    for file in files {
        content.push_str(&format!("file={file}\n"));
    }
    let tmp = out.join(format!("{STATE_FILE}.tmp"));
    {
        let mut file = fs::File::create(&tmp)
            .map_err(|e| format!("failed to create {}: {e}", tmp.display()))?;
        file.write_all(content.as_bytes())
            .map_err(|e| format!("failed to write {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync {}: {e}", tmp.display()))?;
    }
    fs::rename(&tmp, out.join(STATE_FILE)).map_err(|e| {
        format!(
            "failed to publish rekey state marker {}: {e}",
            out.join(STATE_FILE).display()
        )
    })?;
    Ok(())
}

fn read_encrypted_file<E: Environment>(env: &mut E, path: &str) -> Result<Vec<u8>, String> {
    let file = env
        .open_file(path)
        .map_err(|e| format!("failed to open source file {path}: {e}"))?;
    let len = file
        .len()
        .map_err(|e| format!("failed to stat source file {path}: {e}"))?;
    let len_usize = usize::try_from(len)
        .map_err(|_| format!("source file {path} is too large: {len} bytes"))?;
    let mut buf = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut buf)
            .map_err(|e| format!("failed to decrypt source file {path}: {e}"))?;
    }
    Ok(buf)
}

fn copy_one_encrypted<E: Environment>(
    source: &mut E,
    target: &mut E,
    path: &str,
) -> Result<u64, String> {
    let plaintext = read_encrypted_file(source, path)?;
    let tmp = format!("{path}{TMP_SUFFIX}");
    let mut file = target
        .open_file(&tmp)
        .map_err(|e| format!("failed to create staging file {tmp}: {e}"))?;
    file.set_len(0)
        .map_err(|e| format!("failed to reset staging file {tmp}: {e}"))?;
    file.write_all_at(0, &plaintext)
        .map_err(|e| format!("failed to encrypt output file {tmp}: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("failed to sync staging file {tmp}: {e}"))?;
    drop(file);
    target
        .rename_file(&tmp, path)
        .map_err(|e| format!("failed to atomically rename {tmp} to {path}: {e}"))?;
    Ok(plaintext.len() as u64)
}

fn copy_one_ha(
    src: &Path,
    out: &Path,
    path: &str,
    old_ha: &HaEncryption,
    new_ha: &HaEncryption,
) -> Result<u64, String> {
    let raw = fs::read(src.join(path))
        .map_err(|e| format!("failed to read source HA file {path}: {e}"))?;
    let bytes = ha_state::reencrypt_ha_file_bytes(path, &raw, Some(old_ha), Some(new_ha))
        .map_err(|e| format!("failed to rekey HA file {path}: {e}"))?;
    let target = out.join(path);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }
    let tmp = out.join(format!("{path}{TMP_SUFFIX}"));
    {
        let mut file = fs::File::create(&tmp)
            .map_err(|e| format!("failed to create staging file {}: {e}", tmp.display()))?;
        file.write_all(&bytes)
            .map_err(|e| format!("failed to write staging file {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync staging file {}: {e}", tmp.display()))?;
    }
    fs::rename(&tmp, &target)
        .map_err(|e| format!("failed to rename {} to {}: {e}", tmp.display(), target.display()))?;
    Ok(bytes.len() as u64)
}

fn is_sync_marker(path: &str) -> bool {
    path == SYNC_ENCRYPTED_MARKER
}

fn is_sync_subtree_file(path: &str) -> bool {
    path.starts_with(SYNC_SUBTREE)
}

fn validate_sync_marker_bytes(bytes: &[u8]) -> Result<(), String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| "sync encrypted marker is not valid UTF-8".to_string())?;
    if !text.starts_with("axion-sync-encrypted v1") {
        return Err(format!(
            "unsupported or corrupt sync encrypted marker content: {text:?}"
        ));
    }
    Ok(())
}

fn copy_one_marker(src: &Path, out: &Path, path: &str) -> Result<u64, String> {
    let bytes = fs::read(src.join(path))
        .map_err(|e| format!("failed to read source sync marker {path}: {e}"))?;
    validate_sync_marker_bytes(&bytes)?;
    let target = out.join(path);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }
    let tmp = out.join(format!("{path}{TMP_SUFFIX}"));
    {
        let mut file = fs::File::create(&tmp)
            .map_err(|e| format!("failed to create staging file {}: {e}", tmp.display()))?;
        file.write_all(&bytes)
            .map_err(|e| format!("failed to write staging file {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync staging file {}: {e}", tmp.display()))?;
    }
    fs::rename(&tmp, &target)
        .map_err(|e| format!("failed to rename {} to {}: {e}", tmp.display(), target.display()))?;
    Ok(bytes.len() as u64)
}

fn verify_sync_output(
    out: &Path,
    new_key: CryptoKey,
    data_cipher: CryptoAlgorithm,
) -> Result<(), String> {
    let sync_dir = out.join("sync");
    if !sync_dir.exists() {
        return Ok(());
    }
    let marker = sync_dir.join(".axion-sync-encrypted");
    let marker_bytes = fs::read(&marker).map_err(|e| {
        format!(
            "rekeyed sync subtree is missing its encrypted marker {}: {e}",
            marker.display()
        )
    })?;
    validate_sync_marker_bytes(&marker_bytes)?;
    let raw = OsEnv::new(sync_dir.clone())
        .map_err(|e| format!("failed to reopen rekeyed sync dir: {e}"))?;
    let mut env = EncryptedEnv::new_with_algorithm(raw, new_key, data_cipher);
    let names = env.list_files();
    if names
        .iter()
        .any(|name| name.starts_with("sync_auth."))
    {
        let report = verify_store(&mut env, "sync_auth")
            .map_err(|e| format!("sync authority verify failed with new data key: {e}"))?;
        if !report.is_ok() {
            let detail = report
                .issues
                .first()
                .map(|issue| format!("[{}] {}: {}", issue.kind, issue.file, issue.detail))
                .unwrap_or_else(|| "unknown structural issue".to_string());
            return Err(format!(
                "sync authority verify with new data key found {} issue(s) (first: {detail})",
                report.issues.len()
            ));
        }
    }
    for name in names {
        if let Some(rest) = name.strip_prefix("search_") {
            if rest.ends_with(".snap") {
                SearchIndex::load(&mut env, &name).map_err(|e| {
                    format!("rekeyed search snapshot {name} failed verification with new data key: {e}")
                })?;
            }
        }
    }
    Ok(())
}

fn verify_output(
    out: &Path,
    new_key: CryptoKey,
    prefix: &str,
    data_cipher: CryptoAlgorithm,
) -> Result<Vec<String>, String> {
    let raw = OsEnv::new(out.to_path_buf())
        .map_err(|e| format!("failed to reopen output {}: {e}", out.display()))?;
    let mut env = EncryptedEnv::new_with_algorithm(raw, new_key, data_cipher);
    let report = verify_store(&mut env, prefix)
        .map_err(|e| format!("structural verify failed with new data key: {e}"))?;
    if !report.is_ok() {
        let detail = report
            .issues
            .first()
            .map(|issue| format!("[{}] {}: {}", issue.kind, issue.file, issue.detail))
            .unwrap_or_else(|| "unknown structural issue".to_string());
        return Err(format!(
            "structural verify with new data key found {} issue(s) for prefix \"{prefix}\" (first: {detail})",
            report.issues.len()
        ));
    }
    let engine = TableEngine::open(&mut env, prefix)
        .map_err(|e| format!("failed to open TableEngine with new data key: {e}"))?;
    let tables = engine
        .list_tables()
        .map_err(|e| format!("failed to list tables with new data key: {e}"))?;
    if env.file_exists("graph.snap") || env.file_exists("graph.wal") {
        axion::graph::Graph::load_persistent(&mut env, "graph.snap", "graph.wal").map_err(
            |e| format!("rekeyed graph sidecar/WAL failed verification with new data key: {e}"),
        )?;
    }
    verify_sync_output(out, new_key, data_cipher)?;
    Ok(tables)
}

pub(crate) fn run(args: &[String]) -> Result<(), String> {
    let parsed = parse_rekey_args(args)?;
    let old_key = crate::serve::load_key_sources(
        parsed.old_data_key_file.as_deref(),
        parsed.old_data_key_env.as_deref(),
        "--old-data-key-file",
        "--old-data-key-env",
    )?
    .ok_or_else(|| {
        "rekey requires --old-data-key-file <path> or --old-data-key-env <var>".to_string()
    })?;
    let new_key = crate::serve::load_key_sources(
        parsed.new_data_key_file.as_deref(),
        parsed.new_data_key_env.as_deref(),
        "--new-data-key-file",
        "--new-data-key-env",
    )?
    .ok_or_else(|| {
        "rekey requires --new-data-key-file <path> or --new-data-key-env <var>".to_string()
    })?;
    let old_ha_key = crate::serve::load_key_sources(
        parsed.old_ha_key_file.as_deref(),
        parsed.old_ha_key_env.as_deref(),
        "--old-ha-key-file",
        "--old-ha-key-env",
    )?
    .unwrap_or(old_key);
    let new_ha_key = crate::serve::load_key_sources(
        parsed.new_ha_key_file.as_deref(),
        parsed.new_ha_key_env.as_deref(),
        "--new-ha-key-file",
        "--new-ha-key-env",
    )?
    .unwrap_or(new_key);
    let data_cipher = parsed
        .data_cipher
        .unwrap_or(CryptoAlgorithm::XChaCha20Poly1305);
    let old_ha = HaEncryption::new(old_ha_key, CryptoAlgorithm::XChaCha20Poly1305);
    let new_ha = HaEncryption::new(new_ha_key, data_cipher);

    let src = parsed.data_dir.clone();
    let out = parsed.out.clone();
    if !src.exists() {
        return Err(format!(
            "source data directory {} does not exist",
            src.display()
        ));
    }
    if !src.is_dir() {
        return Err(format!(
            "source data directory {} is not a directory",
            src.display()
        ));
    }
    let src_canon = fs::canonicalize(&src)
        .map_err(|e| format!("failed to resolve source {}: {e}", src.display()))?;
    let out_canon = canonical_target_path(&out)?;
    if out_canon == src_canon
        || out_canon.starts_with(&src_canon)
        || src_canon.starts_with(&out_canon)
    {
        return Err(format!(
            "source data directory {} and output {} must be separate, non-nested directories",
            src.display(),
            out.display()
        ));
    }

    // Preflight without creating the output so obvious failures leave it untouched.
    let _ = check_target(&out, parsed.force)?;

    let _src_lock = DataDirLock::acquire(&src)?;
    let mut raw_src = OsEnv::new(src.clone()).map_err(|e| {
        format!(
            "failed to open source data directory {}: {e}",
            src.display()
        )
    })?;
    let mut files: Vec<String> = list_files_under(&src)?
        .into_iter()
        .filter(|path| path != LOCK_FILE_NAME)
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(format!(
            "source data directory {} contains no engine files to rekey",
            src.display()
        ));
    }
    let sync_files: Vec<&String> = files
        .iter()
        .filter(|path| is_sync_subtree_file(path) && !is_sync_marker(path))
        .collect();
    let has_sync_marker = files.iter().any(|path| is_sync_marker(path));
    if !sync_files.is_empty() && !has_sync_marker {
        return Err(format!(
            "source data directory {} has sync subtree files without {SYNC_ENCRYPTED_MARKER}; refusing to rekey an unmarked/plaintext sync subtree or perform an encryption downgrade",
            src.display()
        ));
    }
    for path in &files {
        if path == STATE_FILE {
            return Err(format!(
                "source data directory {} contains reserved rekey marker {STATE_FILE}",
                src.display()
            ));
        }
        let meta = fs::symlink_metadata(src.join(path))
            .map_err(|e| format!("failed to stat source file {path}: {e}"))?;
        if !meta.file_type().is_file() {
            return Err(format!("source entry {path} is not a regular file"));
        }
        if is_sync_marker(path) {
            let bytes = fs::read(src.join(path))
                .map_err(|e| format!("failed to read source sync marker {path}: {e}"))?;
            validate_sync_marker_bytes(&bytes)?;
        } else if ha_state::is_ha_file_name(path) {
            let raw = fs::read(src.join(path))
                .map_err(|e| format!("failed to read source HA file {path}: {e}"))?;
            ha_state::reencrypt_ha_file_bytes(path, &raw, Some(&old_ha), None).map_err(|e| {
                format!("source HA file {path} is not encrypted with the old HA key or is corrupt: {e}")
            })?;
        } else {
            validate_encrypted_file_header(&mut raw_src, path, &old_key).map_err(|e| {
                format!("source file {path} is not encrypted with the old data key or is corrupt: {e}")
            })?;
        }
    }

    let _out_lock = DataDirLock::acquire(&out)?;
    if let Some(state) = check_target(&out, parsed.force)? {
        clean_marked_target(&out, &state)?;
    }
    let leftover: Vec<String> = list_files_under(&out)?
        .into_iter()
        .filter(|path| path != LOCK_FILE_NAME)
        .collect();
    if !leftover.is_empty() {
        return Err(format!(
            "output directory {} is still not empty after cleanup ({} file(s))",
            out.display(),
            leftover.len()
        ));
    }

    let mut old_env = EncryptedEnv::new(raw_src, old_key);
    let target_os = OsEnv::new(out.clone())
        .map_err(|e| format!("failed to open output directory {}: {e}", out.display()))?;
    let mut new_env = EncryptedEnv::new_with_algorithm(target_os, new_key, data_cipher);

    let mut copied = 0usize;
    let mut bytes = 0u64;
    let copy_result = (|| -> Result<(), String> {
        write_state(&out, "in-progress", None, &files)?;
        for path in &files {
            if is_sync_marker(path) {
                bytes += copy_one_marker(&src, &out, path)?;
            } else if ha_state::is_ha_file_name(path) {
                bytes += copy_one_ha(&src, &out, path, &old_ha, &new_ha)?;
            } else {
                if let Some(parent) = Path::new(path).parent() {
                    if !parent.as_os_str().is_empty() {
                        let dir = out.join(parent);
                        fs::create_dir_all(&dir)
                            .map_err(|e| format!("failed to create {}: {e}", dir.display()))?;
                    }
                }
                bytes += copy_one_encrypted(&mut old_env, &mut new_env, path)?;
            }
            copied += 1;
        }
        Ok(())
    })();
    drop(old_env);
    drop(new_env);
    if let Err(err) = copy_result {
        let _ = write_state(&out, "failed", Some(&err), &files);
        return Err(format!(
            "rekey failed while copying ({err}); output {} left with {} for inspection/cleanup",
            out.display(),
            STATE_FILE
        ));
    }

    match verify_output(&out, new_key, &parsed.prefix, data_cipher) {
        Ok(tables) => {
            fs::remove_file(out.join(STATE_FILE)).map_err(|e| {
                format!(
                    "rekey verified output but failed to remove state marker {}: {e}",
                    out.join(STATE_FILE).display()
                )
            })?;
            println!(
                "Rekeyed {} files ({} plaintext bytes) from {} to {} (prefix \"{}\"); verified with new data key; tables: {}",
                copied,
                bytes,
                src.display(),
                out.display(),
                parsed.prefix,
                if tables.is_empty() {
                    "<none>".to_string()
                } else {
                    tables.join(", ")
                }
            );
            Ok(())
        }
        Err(err) => {
            let _ = write_state(&out, "failed", Some(&err), &files);
            Err(format!(
                "rekey verification failed: {err}; output {} left with {} for inspection/cleanup",
                out.display(),
                STATE_FILE
            ))
        }
    }
}
