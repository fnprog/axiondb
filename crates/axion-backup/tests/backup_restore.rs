use std::collections::BTreeMap;
use std::path::PathBuf;

use axion_backup::{
    backup_chain, backup_row_store, backup_table_engine, decode_manifest_bytes,
    encode_manifest_bytes, list_backups, prune_backups, restore_backup, scheduled_table_backup,
    verify_backup, BackupError, BackupFileKind, BackupKind, BackupOptions, BackupSchedule,
    RestoreOptions, RetentionPolicy,
};
use axion_hal::{Environment, FaultConfig, OsEnv, SimEnv, StorageFile, VirtualTimestamp};
use axion_schema::{QueryResult, TableEngine, TextCollation, Value};
use axion_storage::{RowStore, StorageEngine};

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

fn query_rows<E: Environment>(engine: &mut TableEngine<E>, sql: &str) -> Vec<Vec<Value>> {
    let mut results = engine.execute_sql(sql).unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows,
        _ => panic!("expected row result"),
    }
}

fn item_ids<E: Environment>(engine: &mut TableEngine<E>) -> Vec<i64> {
    query_rows(engine, "SELECT id FROM items ORDER BY id;")
        .into_iter()
        .map(|mut row| match row.remove(0) {
            Value::Int(v) => v,
            other => panic!("unexpected id value {other:?}"),
        })
        .collect()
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
    for _ in 0..256 {
        let mut file = env.open_file(path).unwrap();
        if file.set_len(0).is_err() {
            continue;
        }
        match file.write_all_at(0, bytes).and_then(|()| file.sync_all()) {
            Ok(()) => return,
            Err(axion_hal::IoError::Interrupted) => continue,
            Err(err) => panic!("write_bytes failed: {err}"),
        }
    }
    panic!("write_bytes exceeded retries");
}

fn repo_snapshot<E: Environment>(env: &mut E) -> BTreeMap<String, Vec<u8>> {
    env.list_files()
        .into_iter()
        .map(|path| {
            let bytes = read_bytes(env, &path);
            (path, bytes)
        })
        .collect()
}

#[test]
fn table_engine_full_backup_restore_and_online_use() {
    let mut source = SimEnv::new(11, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    insert_item(&mut engine, 2, "beta");

    let mut repo = SimEnv::new(22, FaultConfig::lossless());
    let result = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(result.manifest.kind, BackupKind::Full);
    assert_eq!(result.manifest.parent_id, None);
    assert_eq!(result.manifest.backup_id, 1);
    assert_eq!(result.manifest.schemas.len(), 1);
    assert_eq!(result.manifest.schemas[0].name, "items");
    assert!(result.manifest.backup_lsn >= 1);
    assert_eq!(result.blobs_written, result.manifest.files.len());
    assert_eq!(result.blobs_reused, 0);

    // The source engine remains open and writable after an online backup.
    insert_item(&mut engine, 3, "gamma");
    assert_eq!(item_ids(&mut engine), vec![1, 2, 3]);

    let verification = verify_backup(&mut repo, "repo", None, None).unwrap();
    assert_eq!(verification.backup_id, 1);
    assert_eq!(verification.files, result.manifest.files.len());
    assert!(verification.bytes > 0);
    assert!(!verification.encrypted);

    let mut target = SimEnv::new(33, FaultConfig::lossless());
    let restored = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions::default(),
    )
    .unwrap();
    assert_eq!(restored.backup_id, 1);
    assert_eq!(restored.restored_lsn, result.manifest.backup_lsn);

    let mut restored_engine = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored_engine), vec![1, 2]);
    let rows = query_rows(&mut restored_engine, "SELECT name FROM items WHERE id = 2;");
    assert_eq!(rows, vec![vec![Value::Text("beta".to_string())]]);
}

#[test]
fn incremental_chain_reuses_blobs_and_prunes_retention() {
    let mut source = SimEnv::new(101, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "one");
    engine.checkpoint(&mut source).unwrap();
    insert_item(&mut engine, 2, "two");

    let mut repo = SimEnv::new(202, FaultConfig::lossless());
    let first = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(first.manifest.kind, BackupKind::Full);
    assert!(first
        .manifest
        .files
        .iter()
        .any(|f| f.kind == BackupFileKind::Sst));
    assert!(first
        .manifest
        .files
        .iter()
        .any(|f| f.kind == BackupFileKind::Manifest));
    assert!(first
        .manifest
        .files
        .iter()
        .any(|f| f.kind == BackupFileKind::Wal));

    insert_item(&mut engine, 3, "three");
    let incremental_opts = BackupOptions {
        incremental: true,
        key: None,
        key_provider: None,
        algorithm: None,
    };
    let second = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &incremental_opts,
    )
    .unwrap();
    assert_eq!(second.manifest.kind, BackupKind::Incremental);
    assert_eq!(second.manifest.parent_id, Some(1));
    assert_eq!(second.manifest.chain_id, 1);
    assert_eq!(second.manifest.backup_id, 2);
    assert_eq!(second.manifest.files.len(), first.manifest.files.len());
    assert_eq!(second.blobs_reused, 2);
    assert_eq!(second.blobs_written, 1);

    let chain = backup_chain(&mut repo, "repo", Some(2), None).unwrap();
    let chain_ids: Vec<u64> = chain.iter().map(|m| m.backup_id).collect();
    assert_eq!(chain_ids, vec![1, 2]);
    assert_eq!(chain[0].checkpoint_lsn, first.manifest.checkpoint_lsn);
    assert!(chain[1].backup_lsn >= chain[0].backup_lsn);

    let mut target = SimEnv::new(303, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "latest",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut latest = TableEngine::open(&mut target, "latest").unwrap();
    assert_eq!(item_ids(&mut latest), vec![1, 2, 3]);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "first",
        &RestoreOptions {
            backup_id: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut old = TableEngine::open(&mut target, "first").unwrap();
    assert_eq!(item_ids(&mut old), vec![1, 2]);

    let pruned = prune_backups(&mut repo, "repo", 1, None).unwrap();
    assert_eq!(pruned.removed_backups, vec![1]);
    assert_eq!(pruned.removed_blobs, 1);
    assert_eq!(pruned.removed_temp_files, 0);
    let remaining = list_backups(&mut repo, "repo", None).unwrap();
    assert_eq!(
        remaining.iter().map(|m| m.backup_id).collect::<Vec<_>>(),
        vec![2]
    );
    let missing = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "gone",
        &RestoreOptions {
            backup_id: Some(1),
            ..Default::default()
        },
    );
    assert!(matches!(missing, Err(BackupError::NotFound(_))));

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "after_prune",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut after_prune = TableEngine::open(&mut target, "after_prune").unwrap();
    assert_eq!(item_ids(&mut after_prune), vec![1, 2, 3]);
}

#[test]
fn point_in_time_restore_and_chain_selection() {
    let mut source = SimEnv::new(501, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "first");
    let lsn1 = engine.store().latest_lsn();
    let mut repo = SimEnv::new(502, FaultConfig::lossless());
    let first_backup = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(first_backup.manifest.backup_lsn, lsn1);
    assert_eq!(first_backup.manifest.checkpoint_lsn, 0);

    insert_item(&mut engine, 2, "second");
    let lsn2 = engine.store().latest_lsn();
    assert!(lsn2 > lsn1);
    engine.checkpoint(&mut source).unwrap();
    let second_backup = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions {
            incremental: true,
            key: None,
            key_provider: None,
            algorithm: None,
        },
    )
    .unwrap();
    assert_eq!(second_backup.manifest.checkpoint_lsn, lsn2);
    assert_eq!(second_backup.manifest.backup_lsn, lsn2);

    let mut target = SimEnv::new(503, FaultConfig::lossless());
    // lsn1 is covered by backup 1 only because backup 2's checkpoint is lsn2.
    let report = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "at_lsn1",
        &RestoreOptions {
            target_lsn: Some(lsn1),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(report.backup_id, 1);
    assert_eq!(report.restored_lsn, lsn1);
    let mut engine_at_lsn1 = TableEngine::open(&mut target, "at_lsn1").unwrap();
    assert_eq!(item_ids(&mut engine_at_lsn1), vec![1]);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "at_lsn2",
        &RestoreOptions {
            target_lsn: Some(lsn2),
            ..Default::default()
        },
    )
    .unwrap();
    let mut engine_at_lsn2 = TableEngine::open(&mut target, "at_lsn2").unwrap();
    assert_eq!(item_ids(&mut engine_at_lsn2), vec![1, 2]);

    let beyond = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "beyond",
        &RestoreOptions {
            backup_id: Some(2),
            target_lsn: Some(lsn2 + 10),
            ..Default::default()
        },
    );
    assert!(matches!(beyond, Err(BackupError::InvalidArgument(_))));
    assert!(!target.file_exists("beyond.manifest"));
    assert!(!target.file_exists("beyond.wal.0000000000000003"));

    let no_cover = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "no_cover",
        &RestoreOptions {
            target_lsn: Some(lsn2 + 10),
            ..Default::default()
        },
    );
    assert!(matches!(no_cover, Err(BackupError::NotFound(_))));
}

#[test]
fn wal_only_pitr_between_checkpoints() {
    let mut source = SimEnv::new(601, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "one");
    let lsn1 = engine.store().latest_lsn();
    insert_item(&mut engine, 2, "two");
    let lsn2 = engine.store().latest_lsn();
    assert!(lsn2 > lsn1);

    let mut repo = SimEnv::new(602, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();

    let mut target = SimEnv::new(603, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "pitr",
        &RestoreOptions {
            target_lsn: Some(lsn1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut at_lsn1 = TableEngine::open(&mut target, "pitr").unwrap();
    assert_eq!(item_ids(&mut at_lsn1), vec![1]);

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "latest",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut latest = TableEngine::open(&mut target, "latest").unwrap();
    assert_eq!(item_ids(&mut latest), vec![1, 2]);
}

#[test]
fn corrupt_blob_manifest_and_missing_blob_detected() {
    let mut source = SimEnv::new(701, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    let mut repo = SimEnv::new(702, FaultConfig::lossless());
    let result = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();

    let manifest_path = "repo/manifests/0000000000000001.manifest";
    let manifest_bytes = read_bytes(&mut repo, manifest_path);
    assert_eq!(
        decode_manifest_bytes(&manifest_bytes).unwrap(),
        result.manifest
    );
    assert!(decode_manifest_bytes(b"").is_err());
    assert!(decode_manifest_bytes(b"not-a-manifest").is_err());
    assert!(decode_manifest_bytes(&manifest_bytes[..manifest_bytes.len() - 1]).is_err());
    let mut bad_crc = manifest_bytes.clone();
    let mid = bad_crc.len() / 2;
    bad_crc[mid] ^= 0x5A;
    assert!(matches!(
        decode_manifest_bytes(&bad_crc),
        Err(BackupError::MalformedManifest(_))
    ));

    let wal_entry = result
        .manifest
        .files
        .iter()
        .find(|f| f.kind == BackupFileKind::Wal)
        .unwrap();
    let blob_path = format!("repo/blobs/{}", wal_entry.blob);
    repo.corrupt_byte(&blob_path, 0).unwrap();
    let verify = verify_backup(&mut repo, "repo", None, None);
    assert!(matches!(verify, Err(BackupError::CorruptBackup(_))));
    let mut target = SimEnv::new(703, FaultConfig::lossless());
    let restore = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "untouched",
        &RestoreOptions::default(),
    );
    assert!(matches!(restore, Err(BackupError::CorruptBackup(_))));
    assert!(target.list_files().is_empty());

    // Missing blob on another repository copy.
    let mut source2 = SimEnv::new(711, FaultConfig::lossless());
    let mut engine2 = table_engine(&mut source2, "data");
    insert_item(&mut engine2, 1, "alpha");
    let mut repo2 = SimEnv::new(712, FaultConfig::lossless());
    let result2 = backup_table_engine(
        &mut source2,
        &mut engine2,
        &mut repo2,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    let entry = &result2.manifest.files[0];
    repo2
        .remove_file(&format!("repo/blobs/{}", entry.blob))
        .unwrap();
    let missing = verify_backup(&mut repo2, "repo", None, None);
    assert!(matches!(missing, Err(BackupError::CorruptBackup(_))));

    // Malformed manifest on disk is rejected by listing/restoring.
    write_bytes(&mut repo2, manifest_path, &bad_crc);
    let listed = list_backups(&mut repo2, "repo", None);
    assert!(matches!(listed, Err(BackupError::MalformedManifest(_))));
    let bad_restore = restore_backup(
        &mut repo2,
        "repo",
        &mut target,
        "bad",
        &RestoreOptions::default(),
    );
    assert!(matches!(
        bad_restore,
        Err(BackupError::MalformedManifest(_))
    ));

    // Manifest with invalid catalog schema payload is rejected by verification.
    write_bytes(&mut repo2, manifest_path, &manifest_bytes);
    let mut bad_schema_manifest = result.manifest.clone();
    bad_schema_manifest.schemas[0].encoded.push(0xFF);
    let encoded = encode_manifest_bytes(&bad_schema_manifest).unwrap();
    write_bytes(&mut repo2, manifest_path, &encoded);
    let bad_schema = verify_backup(&mut repo2, "repo", None, None);
    assert!(matches!(bad_schema, Err(BackupError::CorruptBackup(_))));
}

#[test]
fn encrypted_backups_require_matching_key() {
    let key1 = [0x11u8; 32];
    let key2 = [0x22u8; 32];
    let mut source = SimEnv::new(801, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "secret");
    engine.checkpoint(&mut source).unwrap();
    let mut repo = SimEnv::new(802, FaultConfig::lossless());
    let opts = BackupOptions {
        incremental: false,
        key: Some(key1),
        key_provider: None,
        algorithm: None,
    };
    let first = backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &opts).unwrap();
    assert!(first.manifest.files.iter().all(|f| f.encrypted));

    let manifest_bytes = read_bytes(&mut repo, "repo/manifests/0000000000000001.manifest");
    assert!(manifest_bytes.len() >= 8);
    assert_eq!(
        u32::from_le_bytes(manifest_bytes[0..4].try_into().unwrap()),
        axion_crypto::ENVELOPE_MAGIC
    );
    assert!(matches!(
        list_backups(&mut repo, "repo", None),
        Err(BackupError::Encryption(_))
    ));
    assert!(matches!(
        list_backups(&mut repo, "repo", Some(&key2)),
        Err(BackupError::Encryption(_))
    ));

    let mut target = SimEnv::new(803, FaultConfig::lossless());
    let no_key = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions::default(),
    );
    assert!(matches!(no_key, Err(BackupError::Encryption(_))));
    assert!(target.list_files().is_empty());
    let wrong_key = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions {
            key: Some(key2),
            ..Default::default()
        },
    );
    assert!(matches!(wrong_key, Err(BackupError::Encryption(_))));

    insert_item(&mut engine, 2, "more");
    let second = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions {
            incremental: true,
            key: Some(key1),
            key_provider: None,
            algorithm: None,
        },
    )
    .unwrap();
    assert_eq!(second.manifest.kind, BackupKind::Incremental);
    assert!(second.blobs_reused > 0);
    assert!(second.blobs_written >= 1);

    let verification = verify_backup(&mut repo, "repo", None, Some(&key1)).unwrap();
    assert!(verification.encrypted);
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions {
            key: Some(key1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);

    // Corrupt ciphertext is rejected even with the right key.
    let entry = second
        .manifest
        .files
        .iter()
        .find(|f| f.kind == BackupFileKind::Wal)
        .unwrap();
    let blob_path = format!("repo/blobs/{}", entry.blob);
    let mut raw = read_bytes(&mut repo, &blob_path);
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    write_bytes(&mut repo, &blob_path, &raw);
    let corrupt = restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "corrupt_target",
        &RestoreOptions {
            key: Some(key1),
            ..Default::default()
        },
    );
    assert!(matches!(corrupt, Err(BackupError::CorruptBackup(_))));
    assert!(!target.file_exists("corrupt_target.manifest"));
}

#[test]
fn interrupted_backup_restore_and_crash_recovery() {
    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        write_error_prob_pct: 25,
        sync_error_prob_pct: 20,
        corrupt_torn_tail_prob_pct: 0,
        ..FaultConfig::lossless()
    };
    let mut source = SimEnv::new(901, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    insert_item(&mut engine, 2, "beta");

    let mut repo = SimEnv::new(902, faults);
    let backup = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(backup.manifest.backup_id, 1);
    // Crash after a synced backup: durable objects remain restorable.
    repo.crash();
    let mut target = SimEnv::new(903, faults);
    // Simulate stale staging files from an interrupted earlier restore.
    write_bytes(&mut target, "restored.sst.00000000000000ff.tmp", b"partial");
    write_bytes(&mut target, "restored.manifest.tmp", b"partial");
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions::default(),
    )
    .unwrap();
    assert!(!target.file_exists("restored.sst.00000000000000ff.tmp"));
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);

    // Leftover temp files and orphan blobs from an uncommitted/crashed backup are ignored
    // and cleaned by retention pruning.
    let mut scratch_source = SimEnv::new(911, FaultConfig::lossless());
    let mut scratch_engine = table_engine(&mut scratch_source, "data");
    insert_item(&mut scratch_engine, 1, "alpha");
    let mut scratch_repo = SimEnv::new(912, FaultConfig::lossless());
    backup_table_engine(
        &mut scratch_source,
        &mut scratch_engine,
        &mut scratch_repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    write_bytes(
        &mut scratch_repo,
        "repo/manifests/0000000000000002.manifest.tmp",
        b"incomplete",
    );
    write_bytes(&mut scratch_repo, "repo/blobs/stale.tmp", b"partial");
    write_bytes(
        &mut scratch_repo,
        "repo/blobs/p-0000000000000001-00000000-0000000000000000",
        b"orphan",
    );
    let listed = list_backups(&mut scratch_repo, "repo", None).unwrap();
    assert_eq!(listed.len(), 1);
    let pruned = prune_backups(&mut scratch_repo, "repo", 1, None).unwrap();
    assert_eq!(pruned.removed_backups, Vec::<u64>::new());
    assert_eq!(pruned.removed_temp_files, 2);
    assert_eq!(pruned.removed_blobs, 1);
    let verification = verify_backup(&mut scratch_repo, "repo", None, None).unwrap();
    assert_eq!(verification.backup_id, 1);
}

#[test]
fn row_store_snapshot_backup_restore_and_incremental() {
    let mut source = SimEnv::new(1001, FaultConfig::lossless());
    let mut store = RowStore::open(&mut source, "kv").unwrap();
    store.put(b"k1", b"v1").unwrap();
    store.checkpoint(&mut source).unwrap();
    store.put(b"k2", b"v2").unwrap();
    store.flush().unwrap();

    let mut repo = SimEnv::new(1002, FaultConfig::lossless());
    let first = backup_row_store(
        &mut source,
        &mut store,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert!(first
        .manifest
        .files
        .iter()
        .any(|f| f.kind == BackupFileKind::Snapshot));
    assert!(first.manifest.schemas.is_empty());

    store.put(b"k3", b"v3").unwrap();
    store.flush().unwrap();
    let second = backup_row_store(
        &mut source,
        &mut store,
        &mut repo,
        "repo",
        &BackupOptions {
            incremental: true,
            key: None,
            key_provider: None,
            algorithm: None,
        },
    )
    .unwrap();
    assert_eq!(second.manifest.kind, BackupKind::Incremental);
    assert_eq!(second.blobs_reused, 2);
    assert_eq!(second.blobs_written, 1);

    let mut target = SimEnv::new(1003, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions::default(),
    )
    .unwrap();
    let restored = RowStore::open(&mut target, "restored").unwrap();
    assert_eq!(restored.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(restored.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(restored.get(b"k3").unwrap(), Some(b"v3".to_vec()));

    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "first",
        &RestoreOptions {
            backup_id: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let old = RowStore::open(&mut target, "first").unwrap();
    assert_eq!(old.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(old.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(old.get(b"k3").unwrap(), None);
}

#[test]
fn deterministic_backup_bytes_with_fixed_seed_and_key() {
    fn run(seed: u64) -> BTreeMap<String, Vec<u8>> {
        let key = [0x5Au8; 32];
        let mut source = SimEnv::new(seed, FaultConfig::lossless());
        let mut engine = table_engine(&mut source, "data");
        insert_item(&mut engine, 1, "alpha");
        insert_item(&mut engine, 2, "beta");
        engine.checkpoint(&mut source).unwrap();
        insert_item(&mut engine, 3, "gamma");
        source.advance_time(123);
        let mut repo = SimEnv::new(seed + 1, FaultConfig::lossless());
        backup_table_engine(
            &mut source,
            &mut engine,
            &mut repo,
            "repo",
            &BackupOptions {
                incremental: false,
                key: Some(key),
                key_provider: None,
                algorithm: None,
            },
        )
        .unwrap();
        repo_snapshot(&mut repo)
    }

    let a = run(42);
    let b = run(42);
    assert!(!a.is_empty());
    assert_eq!(a, b);
}

#[test]
fn schedule_runs_due_backups_and_retains_latest() {
    let mut source = SimEnv::new(1101, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    let mut repo = SimEnv::new(1102, FaultConfig::lossless());
    let mut schedule =
        BackupSchedule::new(VirtualTimestamp::ZERO, 10, RetentionPolicy::new(2)).unwrap();
    assert_eq!(schedule.next_due_tick, 10);

    source.advance_time(5);
    let not_due = scheduled_table_backup(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
        &mut schedule,
    )
    .unwrap();
    assert!(not_due.is_none());

    source.advance_time(5);
    let first = scheduled_table_backup(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
        &mut schedule,
    )
    .unwrap()
    .unwrap();
    assert_eq!(first.0.manifest.backup_id, 1);
    assert_eq!(schedule.next_due_tick, 20);
    insert_item(&mut engine, 2, "beta");

    source.advance_time(10);
    let second = scheduled_table_backup(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions {
            incremental: true,
            key: None,
            key_provider: None,
            algorithm: None,
        },
        &mut schedule,
    )
    .unwrap()
    .unwrap();
    assert_eq!(second.0.manifest.backup_id, 2);
    assert_eq!(schedule.next_due_tick, 30);

    source.advance_time(10);
    let third = scheduled_table_backup(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions {
            incremental: true,
            key: None,
            key_provider: None,
            algorithm: None,
        },
        &mut schedule,
    )
    .unwrap()
    .unwrap();
    assert_eq!(third.0.manifest.backup_id, 3);
    assert_eq!(third.1.removed_backups, vec![1]);
    assert_eq!(schedule.next_due_tick, 40);
    let remaining: Vec<u64> = list_backups(&mut repo, "repo", None)
        .unwrap()
        .into_iter()
        .map(|m| m.backup_id)
        .collect();
    assert_eq!(remaining, vec![2, 3]);
    // Retention may prune ancestry; the retained chain starts at the oldest present manifest.
    let chain = backup_chain(&mut repo, "repo", Some(3), None).unwrap();
    assert_eq!(
        chain.iter().map(|m| m.backup_id).collect::<Vec<_>>(),
        vec![2, 3]
    );
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn os_env_full_and_incremental_restore_roundtrip() {
    let base = std::env::temp_dir().join(format!(
        "axion-backup-os-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&base);
    let guard = TempDirGuard(base.clone());
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let restored_dir = base.join("restored");

    let mut data_env = OsEnv::new(data_dir).unwrap();
    let mut engine = table_engine(&mut data_env, "axion");
    insert_item(&mut engine, 1, "one");
    insert_item(&mut engine, 2, "two");
    engine.checkpoint(&mut data_env).unwrap();
    let mut repo_env = OsEnv::new(repo_dir).unwrap();
    let first = backup_table_engine(
        &mut data_env,
        &mut engine,
        &mut repo_env,
        "",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(first.manifest.backup_id, 1);
    insert_item(&mut engine, 3, "three");
    let second = backup_table_engine(
        &mut data_env,
        &mut engine,
        &mut repo_env,
        "",
        &BackupOptions {
            incremental: true,
            key: None,
            key_provider: None,
            algorithm: None,
        },
    )
    .unwrap();
    assert_eq!(second.manifest.backup_id, 2);
    assert!(second.blobs_reused > 0);
    drop(engine);

    let listed = list_backups(&mut repo_env, "", None).unwrap();
    assert_eq!(listed.len(), 2);
    let verification = verify_backup(&mut repo_env, "", None, None).unwrap();
    assert_eq!(verification.backup_id, 2);

    let mut restored_env = OsEnv::new(restored_dir).unwrap();
    restore_backup(
        &mut repo_env,
        "",
        &mut restored_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut restored_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2, 3]);
    drop(guard);
}

#[test]
fn backup_restore_preserves_collated_schema_unique_storage_and_lookups() {
    let mut source = SimEnv::new(121, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut source, "collate_data").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE accounts (
                id TEXT PRIMARY KEY COLLATE NOCASE,
                email TEXT COLLATE NOCASE UNIQUE
            );
            CREATE INDEX idx_accounts_email ON accounts (email COLLATE NOCASE);
            INSERT INTO accounts VALUES ('Acct1', 'One@Example');",
        )
        .unwrap();
    let mut repo = SimEnv::new(222, FaultConfig::lossless());
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    let mut target = SimEnv::new(333, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    let schema = restored.get_table("accounts").unwrap();
    assert_eq!(schema.columns[0].collation, TextCollation::NoCase);
    assert_eq!(schema.columns[1].collation, TextCollation::NoCase);
    assert_eq!(
        schema
            .indexes
            .iter()
            .find(|idx| idx.name == "idx_accounts_email")
            .unwrap()
            .collation,
        Some(TextCollation::NoCase)
    );
    assert!(restored
        .execute_sql("INSERT INTO accounts VALUES ('acct1', 'x@y');")
        .is_err());
    assert!(restored
        .execute_sql("INSERT INTO accounts VALUES ('Acct2', 'one@example');")
        .is_err());
    assert_eq!(
        query_rows(
            &mut restored,
            "SELECT id FROM accounts WHERE email = 'ONE@EXAMPLE';"
        ),
        vec![vec![Value::Text("Acct1".into())]]
    );
    restored
        .execute_sql("INSERT INTO accounts VALUES ('Acct2', 'Two@Example');")
        .unwrap();
    assert_eq!(
        query_rows(
            &mut restored,
            "SELECT id FROM accounts WHERE id = 'acct2';"
        ),
        vec![vec![Value::Text("Acct2".into())]]
    );
}
