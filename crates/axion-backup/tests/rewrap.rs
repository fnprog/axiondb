use std::collections::BTreeMap;
use std::sync::Arc;

use axion_backup::{
    backup_chain_with_provider, backup_table_engine, list_backups_with_provider,
    prune_backups_with_provider, restore_backup, rewrap_repository, rewrap_repository_with_options,
    verify_backup, verify_backup_with_provider, BackupError, BackupOptions, DrConfig,
    DrReplicator, RestoreOptions, RewrapOptions,
};
use axion_crypto::{
    envelope_key_id, envelope_open, envelope_seal, EnvKeyProvider, FileKeyProvider,
    InMemoryKeyProvider, KeyProvider,
};
use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

const AAD: &[u8] = b"axion-backup-v1";

fn table_engine<E: Environment>(env: &mut E, prefix: &str) -> TableEngine<E> {
    let mut engine = TableEngine::open(env, prefix).unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
}

fn insert_item<E: Environment>(engine: &mut TableEngine<E>, id: i64, name: &str) {
    engine
        .execute_sql(&format!(
            "INSERT INTO items (id, name) VALUES ({id}, '{name}');"
        ))
        .unwrap();
}

fn item_ids<E: Environment>(engine: &mut TableEngine<E>) -> Vec<i64> {
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(v) => v,
                other => panic!("unexpected id {other:?}"),
            })
            .collect(),
        _ => panic!("expected rows"),
    }
}

fn read_bytes<E: Environment>(env: &mut E, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut buf).unwrap();
    }
    buf
}

fn write_bytes<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

fn snapshot<E: Environment>(env: &mut E) -> BTreeMap<String, Vec<u8>> {
    env.list_files()
        .into_iter()
        .map(|path| {
            let bytes = read_bytes(env, &path);
            (path, bytes)
        })
        .collect()
}

fn encrypted_blob_paths<E: Environment>(env: &mut E, prefix: &str) -> Vec<String> {
    let mut paths: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|path| {
            path.starts_with(&format!("{prefix}/blobs/e-")) && !path.ends_with(".tmp")
        })
        .collect();
    paths.sort();
    paths
}

fn manifest_paths<E: Environment>(env: &mut E, prefix: &str) -> Vec<String> {
    let mut paths: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|path| path.starts_with(&format!("{prefix}/manifests/")) && path.ends_with(".manifest"))
        .collect();
    paths.sort();
    paths
}

fn provider_opts(provider: &Arc<dyn KeyProvider>, incremental: bool) -> BackupOptions {
    BackupOptions {
        incremental,
        key: None,
        key_provider: Some(Arc::clone(provider)),
        algorithm: None,
    }
}

fn provider_restore(provider: &Arc<dyn KeyProvider>, backup_id: Option<u64>) -> RestoreOptions {
    RestoreOptions {
        backup_id,
        target_lsn: None,
        key: None,
        key_provider: Some(Arc::clone(provider)),
    }
}

#[test]
fn rewrap_in_memory_provider_rotation_is_idempotent_and_allows_old_key_removal() {
    let provider = Arc::new(InMemoryKeyProvider::new("k1", [0x51; 32]));
    let dyn_provider: Arc<dyn KeyProvider> = provider.clone();
    let mut source = SimEnv::new(6101, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    insert_item(&mut engine, 2, "beta");
    let mut repo = SimEnv::new(6102, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&dyn_provider, false),
    )
    .unwrap();
    insert_item(&mut engine, 3, "gamma");
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&dyn_provider, true),
    )
    .unwrap();

    let encrypted_blobs = encrypted_blob_paths(&mut repo, "repo");
    let manifests = manifest_paths(&mut repo, "repo");
    assert_eq!(manifests.len(), 2);
    assert!(!encrypted_blobs.is_empty());
    for path in manifests.iter().chain(encrypted_blobs.iter()) {
        assert_eq!(envelope_key_id(&read_bytes(&mut repo, path)).unwrap(), "k1");
    }

    provider.rotate("k2", [0x62; 32]).unwrap();
    let report = rewrap_repository(&mut repo, "repo", provider.as_ref(), provider.as_ref()).unwrap();
    assert_eq!(report.rotated_manifests, 2);
    assert_eq!(report.rotated_blobs, encrypted_blobs.len());
    assert_eq!(report.skipped(), 0);
    assert_eq!(report.failed(), 0);
    for path in manifests.iter().chain(encrypted_blobs.iter()) {
        assert_eq!(envelope_key_id(&read_bytes(&mut repo, path)).unwrap(), "k2");
    }

    let again = rewrap_repository(&mut repo, "repo", provider.as_ref(), provider.as_ref()).unwrap();
    assert_eq!(again.rotated(), 0);
    assert_eq!(again.skipped_manifests, 2);
    assert_eq!(again.skipped_blobs, encrypted_blobs.len());
    assert_eq!(again.already_active_manifests, 2);
    assert_eq!(again.already_active_blobs, encrypted_blobs.len());

    assert!(provider.remove_key("k1").unwrap());
    let backups = list_backups_with_provider(&mut repo, "repo", provider.as_ref()).unwrap();
    assert_eq!(backups.len(), 2);
    let chain = backup_chain_with_provider(&mut repo, "repo", Some(2), provider.as_ref()).unwrap();
    assert_eq!(chain.len(), 2);
    let verify = verify_backup_with_provider(&mut repo, "repo", Some(1), provider.as_ref()).unwrap();
    assert!(verify.encrypted);

    let mut target = SimEnv::new(6103, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored1",
        &provider_restore(&dyn_provider, Some(1)),
    )
    .unwrap();
    let mut restored1 = TableEngine::open(&mut target, "restored1").unwrap();
    assert_eq!(item_ids(&mut restored1), vec![1, 2]);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored2",
        &provider_restore(&dyn_provider, Some(2)),
    )
    .unwrap();
    let mut restored2 = TableEngine::open(&mut target, "restored2").unwrap();
    assert_eq!(item_ids(&mut restored2), vec![1, 2, 3]);

    let prune =
        prune_backups_with_provider(&mut repo, "repo", 1, provider.as_ref()).unwrap();
    assert_eq!(prune.removed_backups, vec![1]);
    let verify2 = verify_backup_with_provider(&mut repo, "repo", Some(2), provider.as_ref()).unwrap();
    assert_eq!(verify2.backup_id, 2);

    let wrong = InMemoryKeyProvider::new("wrong", [0u8; 32]);
    assert!(matches!(
        list_backups_with_provider(&mut repo, "repo", &wrong),
        Err(BackupError::Encryption(_))
    ));
}

#[test]
fn rewrap_file_and_env_providers_with_separate_old_and_new_rings() {
    let hex1 = "11".repeat(32);
    let hex2 = "22".repeat(32);
    let dir = std::env::temp_dir().join(format!("axion_rewrap_keys_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let old_path = dir.join("old.keys");
    let new_path = dir.join("new.keys");
    std::fs::write(&old_path, format!("active=k1\nk1={hex1}\n")).unwrap();
    std::fs::write(&new_path, format!("active=k2\nk2={hex2}\n")).unwrap();

    let old_file = Arc::new(FileKeyProvider::from_path(old_path.to_string_lossy()).unwrap());
    let new_file = Arc::new(FileKeyProvider::from_path(new_path.to_string_lossy()).unwrap());
    let old_file_dyn: Arc<dyn KeyProvider> = old_file.clone();
    let new_file_dyn: Arc<dyn KeyProvider> = new_file.clone();

    let mut source = SimEnv::new(6201, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "file");
    engine.checkpoint(&mut source).unwrap();
    insert_item(&mut engine, 2, "wal");
    let mut repo = SimEnv::new(6202, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&old_file_dyn, false),
    )
    .unwrap();
    let report = rewrap_repository(&mut repo, "repo", old_file.as_ref(), new_file.as_ref()).unwrap();
    assert_eq!(report.rotated_manifests, 1);
    assert!(report.rotated_blobs >= 2);
    let mut target = SimEnv::new(6203, FaultConfig::lossless());
    verify_backup_with_provider(&mut repo, "repo", None, new_file.as_ref()).unwrap();
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &provider_restore(&new_file_dyn, None),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
    assert!(list_backups_with_provider(&mut repo, "repo", old_file.as_ref()).is_err());

    // EnvKeyProvider old/new rings.
    let old_var = format!("AXION_REWRAP_OLD_{}", std::process::id());
    let new_var = format!("AXION_REWRAP_NEW_{}", std::process::id());
    std::env::set_var(&old_var, format!("active=k1;k1={hex1}"));
    std::env::set_var(&new_var, format!("active=k2;k2={hex2}"));
    let old_env = EnvKeyProvider::from_env(&old_var).unwrap();
    let new_env = EnvKeyProvider::from_env(&new_var).unwrap();
    let old_env_dyn: Arc<dyn KeyProvider> = Arc::new(EnvKeyProvider::from_env(&old_var).unwrap());
    let new_env_dyn: Arc<dyn KeyProvider> = Arc::new(EnvKeyProvider::from_env(&new_var).unwrap());
    let mut env_repo = SimEnv::new(6204, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut env_repo,
        "repo",
        &provider_opts(&old_env_dyn, false),
    )
    .unwrap();
    let env_report = rewrap_repository(&mut env_repo, "repo", &old_env, &new_env).unwrap();
    assert_eq!(env_report.rotated_manifests, 1);
    verify_backup_with_provider(&mut env_repo, "repo", None, &new_env).unwrap();
    let mut env_target = SimEnv::new(6205, FaultConfig::lossless());
    restore_backup(
        &mut env_repo,
        "repo",
        &mut env_target,
        "restored_env",
        &provider_restore(&new_env_dyn, None),
    )
    .unwrap();
    let mut restored_env = TableEngine::open(&mut env_target, "restored_env").unwrap();
    assert_eq!(item_ids(&mut restored_env), vec![1, 2]);
    assert!(list_backups_with_provider(&mut env_repo, "repo", &old_env).is_err());
    std::env::remove_var(&old_var);
    std::env::remove_var(&new_var);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rewrap_resumes_after_partial_rotation_and_ignores_stale_temp_files() {
    let old = Arc::new(InMemoryKeyProvider::new("k1", [0x71; 32]));
    let new = Arc::new(InMemoryKeyProvider::new("k2", [0x82; 32]));
    let old_dyn: Arc<dyn KeyProvider> = old.clone();
    let new_dyn: Arc<dyn KeyProvider> = new.clone();

    let mut source = SimEnv::new(6301, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "resume");
    engine.checkpoint(&mut source).unwrap();
    insert_item(&mut engine, 2, "wal");
    let mut repo = SimEnv::new(6302, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&old_dyn, false),
    )
    .unwrap();

    let blobs = encrypted_blob_paths(&mut repo, "repo");
    let manifests = manifest_paths(&mut repo, "repo");
    assert!(blobs.len() >= 2);
    // Simulate a crash after one blob and the manifest were already rotated to k2.
    for path in [blobs[0].clone(), manifests[0].clone()] {
        let raw = read_bytes(&mut repo, &path);
        let plain = envelope_open(&mut repo, old.as_ref(), AAD, &raw).unwrap();
        let (_, rewrapped) = envelope_seal(&mut repo, new.as_ref(), AAD, &plain).unwrap();
        write_bytes(&mut repo, &path, &rewrapped);
    }
    // Stale temp left by an interrupted write for an object still on k1.
    let stale_tmp = format!("{}.tmp", blobs[1]);
    write_bytes(&mut repo, &stale_tmp, b"partial-crash-write");

    let report = rewrap_repository(&mut repo, "repo", old.as_ref(), new.as_ref()).unwrap();
    assert_eq!(report.rotated_manifests, 0);
    assert_eq!(report.rotated_blobs, blobs.len() - 1);
    assert_eq!(report.already_active_manifests, 1);
    assert_eq!(report.already_active_blobs, 1);
    assert_eq!(report.skipped_manifests, 1);
    assert_eq!(report.skipped_blobs, 1);
    assert!(!repo.file_exists(&stale_tmp));

    // Resuming with old key removed (new key only) is a clean no-op.
    let report2 = rewrap_repository(&mut repo, "repo", new.as_ref(), new.as_ref()).unwrap();
    assert_eq!(report2.rotated(), 0);
    assert_eq!(report2.skipped_blobs, blobs.len());
    assert_eq!(report2.skipped_manifests, 1);
    assert_eq!(report2.failed(), 0);

    verify_backup_with_provider(&mut repo, "repo", None, new.as_ref()).unwrap();
    let mut target = SimEnv::new(6303, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &provider_restore(&new_dyn, None),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
}

#[test]
fn rewrap_detects_tamper_and_wrong_key_before_mutating_repository() {
    let old = Arc::new(InMemoryKeyProvider::new("k1", [0x91; 32]));
    let new = Arc::new(InMemoryKeyProvider::new("k2", [0xa2; 32]));
    let wrong = InMemoryKeyProvider::new("wrong", [0xbb; 32]);
    let old_dyn: Arc<dyn KeyProvider> = old.clone();

    let mut source = SimEnv::new(6401, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "tamper");
    let mut repo = SimEnv::new(6402, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&old_dyn, false),
    )
    .unwrap();
    let before = snapshot(&mut repo);

    // Wrong old key fails preflight without mutating anything.
    let err = rewrap_repository(&mut repo, "repo", &wrong, new.as_ref()).unwrap_err();
    assert!(matches!(err, BackupError::Encryption(_)), "got {err:?}");
    assert_eq!(snapshot(&mut repo), before);

    // Corrupt manifest byte fails preflight.
    let manifest = manifest_paths(&mut repo, "repo").remove(0);
    let original_manifest = read_bytes(&mut repo, &manifest);
    let mut bad_manifest = original_manifest.clone();
    let last = bad_manifest.len() - 1;
    bad_manifest[last] ^= 0xff;
    write_bytes(&mut repo, &manifest, &bad_manifest);
    let err = rewrap_repository(&mut repo, "repo", old.as_ref(), new.as_ref()).unwrap_err();
    assert!(matches!(err, BackupError::Encryption(_)), "got {err:?}");
    assert_eq!(read_bytes(&mut repo, &manifest), bad_manifest);
    write_bytes(&mut repo, &manifest, &original_manifest);

    // Corrupt encrypted blob fails preflight.
    let blob = encrypted_blob_paths(&mut repo, "repo").remove(0);
    let original_blob = read_bytes(&mut repo, &blob);
    let mut bad_blob = original_blob.clone();
    bad_blob[20] ^= 0x55;
    write_bytes(&mut repo, &blob, &bad_blob);
    let err = rewrap_repository(&mut repo, "repo", old.as_ref(), new.as_ref()).unwrap_err();
    assert!(matches!(err, BackupError::Encryption(_)), "got {err:?}");
    assert_eq!(read_bytes(&mut repo, &blob), bad_blob);
    write_bytes(&mut repo, &blob, &original_blob);

    // Repository still opens with the old key after failed attempts.
    verify_backup_with_provider(&mut repo, "repo", None, old.as_ref()).unwrap();
}

#[test]
fn rewrap_preserves_plaintext_objects_in_mixed_repository() {
    let old = Arc::new(InMemoryKeyProvider::new("k1", [0xc1; 32]));
    let new = Arc::new(InMemoryKeyProvider::new("k2", [0xd2; 32]));
    let old_dyn: Arc<dyn KeyProvider> = old.clone();
    let new_dyn: Arc<dyn KeyProvider> = new.clone();

    let mut source = SimEnv::new(6501, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "plain");
    let mut repo = SimEnv::new(6502, FaultConfig::lossless());
    let plain = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert!(plain.manifest.files.iter().all(|entry| !entry.encrypted));
    let plaintext_files: BTreeMap<String, Vec<u8>> = snapshot(&mut repo)
        .into_iter()
        .filter(|(path, _)| {
            path.contains("/manifests/") || path.contains("/blobs/p-")
        })
        .collect();
    assert!(!plaintext_files.is_empty());

    insert_item(&mut engine, 2, "cipher");
    let encrypted = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &provider_opts(&old_dyn, true),
    )
    .unwrap();
    assert_eq!(encrypted.manifest.backup_id, 2);
    assert_eq!(encrypted.manifest.parent_id, Some(1));
    assert!(encrypted.manifest.files.iter().all(|entry| entry.encrypted));

    let encrypted_blobs = encrypted_blob_paths(&mut repo, "repo");
    let report = rewrap_repository(&mut repo, "repo", old.as_ref(), new.as_ref()).unwrap();
    assert_eq!(report.rotated_manifests, 1);
    assert_eq!(report.rotated_blobs, encrypted_blobs.len());
    assert_eq!(report.plaintext_manifests, 1);
    assert_eq!(
        report.plaintext_blobs,
        plaintext_files
            .keys()
            .filter(|p| p.contains("/blobs/p-"))
            .count()
    );
    assert!(report.skipped_manifests >= 1);
    assert!(report.skipped_blobs >= report.plaintext_blobs);

    for (path, bytes) in &plaintext_files {
        assert_eq!(&read_bytes(&mut repo, path), bytes, "plaintext file {path} changed");
    }
    assert_eq!(
        envelope_key_id(&read_bytes(
            &mut repo,
            "repo/manifests/0000000000000002.manifest"
        ))
        .unwrap(),
        "k2"
    );

    let backups = list_backups_with_provider(&mut repo, "repo", new.as_ref()).unwrap();
    assert_eq!(backups.len(), 2);
    let chain = backup_chain_with_provider(&mut repo, "repo", Some(2), new.as_ref()).unwrap();
    assert_eq!(chain.iter().map(|m| m.backup_id).collect::<Vec<_>>(), vec![1, 2]);

    let mut target = SimEnv::new(6503, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_plain",
        &provider_restore(&new_dyn, Some(1)),
    )
    .unwrap();
    let mut restored_plain = TableEngine::open(&mut target, "restored_plain").unwrap();
    assert_eq!(item_ids(&mut restored_plain), vec![1]);

    // Plaintext backup remains restorable without any key even in a mixed repo.
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_nokey",
        &RestoreOptions {
            backup_id: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored_nokey = TableEngine::open(&mut target, "restored_nokey").unwrap();
    assert_eq!(item_ids(&mut restored_nokey), vec![1]);
    assert_eq!(verify_backup(&mut repo, "repo", Some(1), None).unwrap().backup_id, 1);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_cipher",
        &provider_restore(&new_dyn, Some(2)),
    )
    .unwrap();
    let mut restored_cipher = TableEngine::open(&mut target, "restored_cipher").unwrap();
    assert_eq!(item_ids(&mut restored_cipher), vec![1, 2]);

    let prune = prune_backups_with_provider(&mut repo, "repo", 1, new.as_ref()).unwrap();
    assert_eq!(prune.removed_backups, vec![1]);
    verify_backup_with_provider(&mut repo, "repo", Some(2), new.as_ref()).unwrap();
}

#[test]
fn rewrap_raw_key_repository_and_dr_replication_use_new_key_only() {
    let old_key = [0x31; 32];
    let new_key = [0x42; 32];
    let mut source = SimEnv::new(6601, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "primary");
    for id in 1..=3 {
        insert_item(&mut engine, id, &format!("item-{id}"));
    }
    engine.checkpoint(&mut source).unwrap();
    insert_item(&mut engine, 4, "wal");
    let mut primary_repo = SimEnv::new(6602, FaultConfig::lossless());
    let backup = backup_table_engine(
        &mut source,
        &mut engine,
        &mut primary_repo,
        "repo",
        &BackupOptions {
            incremental: false,
            key: Some(old_key),
            key_provider: None,
            algorithm: None,
        },
    )
    .unwrap();
    assert_eq!(backup.manifest.backup_id, 1);

    let report = rewrap_repository_with_options(
        &mut primary_repo,
        "repo",
        &RewrapOptions::with_keys(old_key, new_key),
    )
    .unwrap();
    assert_eq!(report.rotated_manifests, 1);
    assert!(report.rotated_blobs >= 2);
    verify_backup(&mut primary_repo, "repo", Some(1), Some(&new_key)).unwrap();
    assert!(verify_backup(&mut primary_repo, "repo", Some(1), Some(&old_key)).is_err());

    let log = b"dr-log-record\n".to_vec();
    write_bytes(&mut primary_repo, "wal.log", &log);
    let mut standby = SimEnv::new(6603, FaultConfig::lossless());
    let cfg = DrConfig::new("repo", "repo", "wal.log", "wal.log", "dr/state.bin")
        .with_key(new_key);
    let mut replicator = DrReplicator::open(&mut standby, cfg).unwrap();
    replicator
        .replicate_until_caught_up(&mut primary_repo, &mut standby, 64)
        .unwrap();
    assert_eq!(replicator.checkpoint().backup_id, 1);
    assert_eq!(replicator.checkpoint().log_offset, log.len() as u64);
    assert_eq!(
        replicator.verify_standby(&mut standby, Some(1)).unwrap().backup_id,
        1
    );
    let promotion = replicator
        .promote_standby(&mut standby, "promoted", &RestoreOptions::default())
        .unwrap();
    assert_eq!(promotion.restore.backup_id, 1);
    let mut promoted = TableEngine::open(&mut standby, "promoted").unwrap();
    assert_eq!(item_ids(&mut promoted), vec![1, 2, 3, 4]);
}

#[test]
fn rewrap_provider_repository_and_dr_replication_with_provider() {
    let old = Arc::new(InMemoryKeyProvider::new("k1", [0x21; 32]));
    let new = Arc::new(InMemoryKeyProvider::new("k2", [0x32; 32]));
    let old_dyn: Arc<dyn KeyProvider> = old.clone();
    let new_dyn: Arc<dyn KeyProvider> = new.clone();

    let mut source = SimEnv::new(6701, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "primary");
    insert_item(&mut engine, 7, "seven");
    let mut primary_repo = SimEnv::new(6702, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut primary_repo,
        "repo",
        &provider_opts(&old_dyn, false),
    )
    .unwrap();
    rewrap_repository(&mut primary_repo, "repo", old.as_ref(), new.as_ref()).unwrap();

    let mut standby = SimEnv::new(6703, FaultConfig::lossless());
    let cfg = DrConfig::new("repo", "repo", "wal.log", "wal.log", "dr/state.bin")
        .with_key_provider(new_dyn.clone());
    let mut replicator = DrReplicator::open(&mut standby, cfg).unwrap();
    replicator
        .replicate_until_caught_up(&mut primary_repo, &mut standby, 64)
        .unwrap();
    assert_eq!(replicator.checkpoint().backup_id, 1);
    assert_eq!(
        replicator
            .verify_standby_with_provider(&mut standby, Some(1), new.as_ref())
            .unwrap()
            .backup_id,
        1
    );
    let promotion = replicator
        .promote_standby(&mut standby, "promoted", &RestoreOptions::default())
        .unwrap();
    assert_eq!(promotion.restore.backup_id, 1);
    let mut promoted = TableEngine::open(&mut standby, "promoted").unwrap();
    assert_eq!(item_ids(&mut promoted), vec![7]);
    let prune = replicator.prune_standby(&mut standby, 1).unwrap();
    assert!(prune.removed_backups.is_empty());
}
