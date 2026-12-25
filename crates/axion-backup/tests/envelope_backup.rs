use std::sync::Arc;

use axion_backup::{
    backup_chain_with_provider, backup_table_engine, list_backups_with_provider, restore_backup,
    verify_backup_with_provider, BackupError, BackupOptions, RestoreOptions,
};
use axion_crypto::{
    envelope_key_id, FipsPolicy, InMemoryKeyProvider, KeyProvider, ENVELOPE_KEY_MAGIC,
};
use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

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
    file.read_exact_at(0, &mut buf).unwrap();
    buf
}

#[test]
fn backup_envelope_encryption_key_rotation_and_fips_policy() {
    let provider = Arc::new(InMemoryKeyProvider::new("k1", [0x51; 32]));
    let dyn_provider: Arc<dyn KeyProvider> = provider.clone();
    let mut source = SimEnv::new(71, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    insert_item(&mut engine, 2, "beta");
    let mut repo = SimEnv::new(72, FaultConfig::lossless());
    let opts_k1 = BackupOptions {
        incremental: false,
        key: None,
        key_provider: Some(Arc::clone(&dyn_provider)),
        algorithm: None,
    };
    let first = backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &opts_k1).unwrap();
    assert_eq!(first.manifest.backup_id, 1);
    assert!(first.manifest.files.iter().all(|entry| entry.encrypted));

    let manifest_path = "repo/manifests/0000000000000001.manifest";
    let raw_manifest = read_bytes(&mut repo, manifest_path);
    assert_eq!(
        u32::from_le_bytes(raw_manifest[0..4].try_into().unwrap()),
        ENVELOPE_KEY_MAGIC
    );
    assert_eq!(envelope_key_id(&raw_manifest).unwrap(), "k1");

    // Rotate active key to k2 and create an incremental backup.
    provider.rotate("k2", [0x62; 32]).unwrap();
    insert_item(&mut engine, 3, "gamma");
    let opts_k2 = BackupOptions {
        incremental: true,
        key: None,
        key_provider: Some(Arc::clone(&dyn_provider)),
        algorithm: None,
    };
    let second =
        backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &opts_k2).unwrap();
    assert_eq!(second.manifest.backup_id, 2);
    let raw_manifest2 = read_bytes(&mut repo, "repo/manifests/0000000000000002.manifest");
    assert_eq!(envelope_key_id(&raw_manifest2).unwrap(), "k2");

    let backups = list_backups_with_provider(&mut repo, "repo", provider.as_ref()).unwrap();
    assert_eq!(backups.len(), 2);
    let chain = backup_chain_with_provider(&mut repo, "repo", Some(2), provider.as_ref()).unwrap();
    assert_eq!(chain.len(), 2);
    let report =
        verify_backup_with_provider(&mut repo, "repo", Some(1), provider.as_ref()).unwrap();
    assert!(report.encrypted);
    assert_eq!(report.files, first.manifest.files.len());

    let mut target = SimEnv::new(73, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_k1",
        &RestoreOptions {
            backup_id: Some(1),
            target_lsn: None,
            key: None,
            key_provider: Some(Arc::clone(&dyn_provider)),
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored_k1").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_k2",
        &RestoreOptions {
            backup_id: Some(2),
            target_lsn: None,
            key: None,
            key_provider: Some(Arc::clone(&dyn_provider)),
        },
    )
    .unwrap();
    let mut restored_latest = TableEngine::open(&mut target, "restored_k2").unwrap();
    assert_eq!(item_ids(&mut restored_latest), vec![1, 2, 3]);

    // Without envelope provider the encrypted repository refuses to open.
    assert!(matches!(
        list_backups_with_provider(
            &mut repo,
            "repo",
            &InMemoryKeyProvider::new("wrong", [0; 32])
        ),
        Err(BackupError::Encryption(_))
    ));

    // Removing retired k1 fails closed for manifests/retained blobs still on k1.
    assert!(provider.remove_key("k1").unwrap());
    let err = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_fail",
        &RestoreOptions {
            backup_id: Some(1),
            target_lsn: None,
            key: None,
            key_provider: Some(Arc::clone(&dyn_provider)),
        },
    )
    .unwrap_err();
    assert!(matches!(err, BackupError::Encryption(_)), "got {err:?}");

    // FIPS strict provider fails closed.
    let strict =
        Arc::new(InMemoryKeyProvider::new("fk", [0x77; 32]).with_policy(FipsPolicy::fips_strict()));
    let strict_dyn: Arc<dyn KeyProvider> = strict;
    let mut fips_repo = SimEnv::new(74, FaultConfig::lossless());
    let err = backup_table_engine(
        &mut source,
        &mut engine,
        &mut fips_repo,
        "repo",
        &BackupOptions {
            incremental: false,
            key: None,
            key_provider: Some(strict_dyn),
            algorithm: None,
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("FIPS mode"), "got {err}");
}
