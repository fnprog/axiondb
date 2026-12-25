use std::path::PathBuf;

use axion_backup::{
    commit_prepared_backup, prepare_table_engine_backup, restore_backup, BackupError,
    BackupOptions, BackupPhase, BackupProgress, RestoreOptions,
};
use axion_crypto::{CryptoKey, EncryptedEnv, ENCRYPTED_FILE_MAGIC};
use axion_hal::{Environment, OsEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

fn temp_base(tag: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "axiondb_prepared_backup_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    base
}

fn ids<E: Environment>(engine: &mut TableEngine<E>) -> Vec<i64> {
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(id) => id,
                other => panic!("unexpected id {other:?}"),
            })
            .collect(),
        _ => panic!("expected rows"),
    }
}

fn seed<E: Environment>(engine: &mut TableEngine<E>) {
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
        .unwrap();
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

#[test]
fn prepare_then_commit_snapshots_before_concurrent_writes_and_cleans_staging() {
    let base = temp_base("os");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let mut engine = TableEngine::open_owned(OsEnv::new(data_dir.clone()).unwrap(), "axion").unwrap();
    seed(&mut engine);
    engine.checkpoint_owned().unwrap();

    let mut phases = Vec::new();
    let mut on_prepare = |progress: &BackupProgress| {
        phases.push(progress.phase);
        true
    };
    let prepared = prepare_table_engine_backup(
        &mut engine,
        &data_dir,
        None,
        &mut on_prepare,
    )
    .unwrap();
    assert_eq!(prepared.metadata().backup_lsn, prepared.metadata().backup_lsn);
    assert!(prepared.file_count() >= 2);
    let staging_dir = prepared.staging_dir().to_path_buf();
    assert!(staging_dir.exists());
    assert!(phases.contains(&BackupPhase::Staging));

    // Post-stage writes happen after the snapshot is staged and must not affect it.
    engine
        .execute_sql("INSERT INTO items VALUES (3, 'gamma');")
        .unwrap();
    assert_eq!(ids(&mut engine), vec![1, 2, 3]);

    let mut repo = OsEnv::new(repo_dir.clone()).unwrap();
    let mut phases_commit = Vec::new();
    let result = commit_prepared_backup(
        prepared,
        &mut repo,
        "",
        &BackupOptions::default(),
        |progress| {
            phases_commit.push(progress.phase);
            true
        },
    )
    .unwrap();
    assert!(!staging_dir.exists(), "staging dir must be cleaned after commit");
    assert!(phases_commit.contains(&BackupPhase::Copying));
    assert!(phases_commit.contains(&BackupPhase::Committing));
    assert_eq!(phases_commit.last().copied(), Some(BackupPhase::Complete));

    let mut restore_env = OsEnv::new(base.join("restore")).unwrap();
    restore_backup(
        &mut repo,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions {
            backup_id: Some(result.manifest.backup_id),
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(ids(&mut restored), vec![1, 2]);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn prepare_and_commit_cancellation_clean_staging_without_manifest() {
    let base = temp_base("cancel");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let mut engine = TableEngine::open_owned(OsEnv::new(data_dir.clone()).unwrap(), "axion").unwrap();
    seed(&mut engine);

    let err = prepare_table_engine_backup(
        &mut engine,
        &data_dir,
        None,
        &mut |progress| !(progress.phase == BackupPhase::Staging && progress.files >= 1),
    )
    .unwrap_err();
    assert_eq!(err, BackupError::Cancelled);
    let leftovers: Vec<_> = std::fs::read_dir(&base)
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".backup-stage-"))
        .collect();
    assert!(leftovers.is_empty(), "prepare cancel leaked staging: {leftovers:?}");

    let prepared = prepare_table_engine_backup(
        &mut engine,
        &data_dir,
        None,
        &mut |_| true,
    )
    .unwrap();
    let staging_dir = prepared.staging_dir().to_path_buf();
    let mut repo = OsEnv::new(repo_dir.clone()).unwrap();
    let err = commit_prepared_backup(
        prepared,
        &mut repo,
        "",
        &BackupOptions::default(),
        |progress| !(progress.phase == BackupPhase::Copying && progress.files >= 1),
    )
    .unwrap_err();
    assert_eq!(err, BackupError::Cancelled);
    assert!(!staging_dir.exists(), "commit cancel leaked staging");
    assert!(axion_backup::list_backups(&mut repo, "", None).unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn encrypted_env_staging_preserves_raw_encrypted_bytes() {
    let base = temp_base("encrypted");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let data_key: CryptoKey = [0x11; 32];
    let backup_key: CryptoKey = [0x22; 32];
    let mut engine = TableEngine::open_owned(
        EncryptedEnv::new(OsEnv::new(data_dir.clone()).unwrap(), data_key),
        "axion",
    )
    .unwrap();
    seed(&mut engine);
    engine.checkpoint_owned().unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (3, 'gamma');")
        .unwrap();

    let prepared = prepare_table_engine_backup(
        &mut engine,
        &data_dir,
        Some(data_key),
        &mut |_| true,
    )
    .unwrap();
    let staging_dir = prepared.staging_dir().to_path_buf();
    let staged_files: Vec<String> = std::fs::read_dir(&staging_dir)
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(staged_files.iter().any(|name| name.contains(".sst.")), "{staged_files:?}");
    assert!(staged_files.iter().any(|name| name.contains(".wal.")), "{staged_files:?}");
    for name in &staged_files {
        let raw = std::fs::read(data_dir.join(name)).unwrap();
        let staged_raw = std::fs::read(staging_dir.join(name)).unwrap();
        assert_eq!(raw, staged_raw, "raw encrypted bytes changed for {name}");
        assert_eq!(
            &raw[0..4],
            &ENCRYPTED_FILE_MAGIC.to_le_bytes(),
            "{name} is not an AXEF encrypted file"
        );
    }
    // A staged EncryptedEnv opened with the same key can read the staged files.
    let mut staged_env = EncryptedEnv::new(OsEnv::new(staging_dir.clone()).unwrap(), data_key);
    let mut source_env = EncryptedEnv::new(OsEnv::new(data_dir.clone()).unwrap(), data_key);
    for name in &staged_files {
        assert_eq!(
            read_bytes(&mut source_env, name),
            read_bytes(&mut staged_env, name),
            "staged logical bytes mismatch for {name}"
        );
    }

    let mut repo = OsEnv::new(repo_dir.clone()).unwrap();
    commit_prepared_backup(
        prepared,
        &mut repo,
        "",
        &BackupOptions {
            incremental: false,
            key: Some(backup_key),
            key_provider: None,
            algorithm: None,
        },
        |_| true,
    )
    .unwrap();
    assert!(!staging_dir.exists());

    let mut restore_env = EncryptedEnv::new(
        OsEnv::new(base.join("restore")).unwrap(),
        data_key,
    );
    restore_backup(
        &mut repo,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions {
            key: Some(backup_key),
            key_provider: None,
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(ids(&mut restored), vec![1, 2, 3]);
    let _ = std::fs::remove_dir_all(&base);
}
