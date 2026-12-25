use axion_backup::{
    backup_table_engine, list_backups, restore_backup, rewrap_repository_with_options,
    verify_backup, BackupOptions, DrConfig, DrReplicator, RestoreOptions, RewrapOptions,
};
use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

fn table_engine(env: &mut SimEnv, prefix: &str) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, prefix).unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
}

fn insert_item(engine: &mut TableEngine<SimEnv>, id: i64, name: &str) {
    engine
        .execute_sql(&format!(
            "INSERT INTO items (id, name) VALUES ({id}, '{name}');"
        ))
        .unwrap();
}

fn item_ids(engine: &mut TableEngine<SimEnv>) -> Vec<i64> {
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    let rows = match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    };
    rows.into_iter()
        .map(|mut row| match row.remove(0) {
            Value::Int(v) => v,
            other => panic!("unexpected value {other:?}"),
        })
        .collect()
}

fn read_bytes(env: &mut SimEnv, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut buf).unwrap();
    }
    buf
}

fn write_bytes(env: &mut SimEnv, path: &str, bytes: &[u8]) {
    for _ in 0..512 {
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
    panic!("write_bytes exhausted retries");
}

#[test]
fn backup_restore_and_verify_multi_seed_fault_dst() {
    for seed in [1u64, 2, 7, 42, 1337] {
        let mut source = SimEnv::new(seed, FaultConfig::lossless());
        let mut engine = table_engine(&mut source, "data");
        for id in 1..=6 {
            insert_item(&mut engine, id, &format!("item-{id}"));
        }
        let mut repo = SimEnv::new(seed ^ 0xA5A5, FaultConfig::default());
        let full = backup_table_engine(
            &mut source,
            &mut engine,
            &mut repo,
            "repo",
            &BackupOptions::default(),
        )
        .unwrap();
        assert_eq!(full.manifest.backup_id, 1);
        insert_item(&mut engine, 7, "item-7");
        let inc = backup_table_engine(
            &mut source,
            &mut engine,
            &mut repo,
            "repo",
            &BackupOptions {
                incremental: true,
                ..BackupOptions::default()
            },
        )
        .unwrap();
        assert_eq!(inc.manifest.backup_id, 2);

        // Simulated power loss of the repository after both manifests committed.
        repo.crash();
        let listed = list_backups(&mut repo, "repo", None).unwrap();
        assert_eq!(
            listed.iter().map(|m| m.backup_id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        verify_backup(&mut repo, "repo", Some(2), None).unwrap();

        let mut target = SimEnv::new(seed ^ 0x5A5A, FaultConfig::default());
        restore_backup(
            &mut repo,
            "repo",
            &mut target,
            "restored",
            &RestoreOptions::default(),
        )
        .unwrap();
        target.crash();
        let mut restored = TableEngine::open(&mut target, "restored").unwrap();
        assert_eq!(item_ids(&mut restored), (1..=7).collect::<Vec<_>>());

        // Random single-byte corruption of a referenced blob must fail verification.
        let manifest = &listed[1];
        let blob_name = &manifest.files[0].blob;
        let blob_path = format!("repo/blobs/{blob_name}");
        let raw = read_bytes(&mut repo, &blob_path);
        repo.corrupt_byte(&blob_path, raw.len() / 2).unwrap();
        let corrupted = verify_backup(&mut repo, "repo", Some(2), None);
        assert!(
            corrupted.is_err(),
            "seed {seed}: corrupted blob verified successfully"
        );
        // Repair the blob bytes so the next seed starts clean (separate env anyway).
        write_bytes(&mut repo, &blob_path, &raw);
        verify_backup(&mut repo, "repo", Some(2), None).unwrap();
    }
}

#[test]
fn pitr_restore_under_fault_injection() {
    for seed in [3u64, 11, 99, 2026, 31_337] {
        let mut source = SimEnv::new(seed, FaultConfig::lossless());
        let mut engine = table_engine(&mut source, "data");
        insert_item(&mut engine, 1, "one");
        let lsn1 = engine.store().latest_lsn();
        insert_item(&mut engine, 2, "two");
        let lsn2 = engine.store().latest_lsn();
        assert!(lsn2 > lsn1);
        let mut repo = SimEnv::new(seed ^ 0x1234, FaultConfig::default());
        backup_table_engine(
            &mut source,
            &mut engine,
            &mut repo,
            "repo",
            &BackupOptions::default(),
        )
        .unwrap();
        repo.crash();

        for (attempt, target_lsn) in [(1u64, lsn1), (2u64, lsn2)] {
            let mut target =
                SimEnv::new(seed ^ (attempt * 0x9E37) ^ 0x7777, FaultConfig::default());
            let report = restore_backup(
                &mut repo,
                "repo",
                &mut target,
                "pitr",
                &RestoreOptions {
                    target_lsn: Some(target_lsn),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|err| {
                panic!("seed {seed} attempt {attempt}: PITR restore failed under faults: {err}")
            });
            assert_eq!(report.restored_lsn, target_lsn);
            target.crash();
            let mut restored = TableEngine::open(&mut target, "pitr").unwrap();
            let expected = if target_lsn == lsn1 {
                vec![1]
            } else {
                vec![1, 2]
            };
            assert_eq!(item_ids(&mut restored), expected);
        }
    }
}

#[test]
fn dr_replication_survives_faults_crashes_and_dirty_tails() {
    for seed in [5u64, 17, 42, 404, 9001] {
        let mut source = SimEnv::new(seed, FaultConfig::lossless());
        let mut engine = table_engine(&mut source, "data");
        insert_item(&mut engine, 1, "one");
        let mut primary_repo = SimEnv::new(seed ^ 0x1001, FaultConfig::lossless());
        backup_table_engine(
            &mut source,
            &mut engine,
            &mut primary_repo,
            "repo",
            &BackupOptions::default(),
        )
        .unwrap();
        insert_item(&mut engine, 2, "two");
        backup_table_engine(
            &mut source,
            &mut engine,
            &mut primary_repo,
            "repo",
            &BackupOptions {
                incremental: true,
                ..BackupOptions::default()
            },
        )
        .unwrap();
        let log = b"log-0001\nlog-0002\nlog-0003\n".to_vec();
        write_bytes(&mut primary_repo, "wal.log", &log);

        let mut standby = SimEnv::new(seed ^ 0x2002, FaultConfig::default());
        let cfg = DrConfig::new("repo", "repo", "wal.log", "wal.log", "dr/state.bin");
        let mut replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
        for round in 0..60 {
            let _step = replicator
                .replicate_step(&mut primary_repo, &mut standby, 64, 2)
                .unwrap_or_else(|err| {
                    panic!("seed {seed} round {round}: replication failed under faults: {err}")
                });
            // Crash standby after every step; replication must be idempotent on resume.
            drop(replicator);
            standby.crash();
            // Occasionally append uncheckpointed garbage to the standby log to mimic a torn write.
            if round % 3 == 1 && standby.file_exists("wal.log") {
                let mut dirty = read_bytes(&mut standby, "wal.log");
                dirty.extend_from_slice(b"JUNK-TAIL");
                write_bytes(&mut standby, "wal.log", &dirty);
                standby.crash();
            }
            replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
            if replicator.checkpoint().backup_id == 2
                && replicator.checkpoint().log_offset == log.len() as u64
            {
                break;
            }
        }
        // A zero-byte step repairs any uncheckpointed standby tail after a crash.
        let _ = replicator
            .replicate_step(&mut primary_repo, &mut standby, 0, 0)
            .unwrap();
        assert_eq!(replicator.checkpoint().backup_id, 2, "seed {seed}");
        assert_eq!(
            replicator.checkpoint().log_offset,
            log.len() as u64,
            "seed {seed}"
        );
        assert_eq!(read_bytes(&mut standby, "wal.log"), log);
        replicator
            .verify_standby(&mut standby, Some(2))
            .unwrap_or_else(|err| panic!("seed {seed}: standby verify failed: {err}"));
        let promotion = replicator
            .promote_standby(&mut standby, "promoted", &RestoreOptions::default())
            .unwrap_or_else(|err| panic!("seed {seed}: promotion failed: {err}"));
        assert_eq!(promotion.restore.backup_id, 2);
        standby.crash();
        let mut restored = TableEngine::open(&mut standby, "promoted").unwrap();
        assert_eq!(item_ids(&mut restored), vec![1, 2]);
    }
}

#[test]
fn encrypted_backup_rewrap_and_restore_under_faults() {
    let old_key = [0x11u8; 32];
    let new_key = [0x22u8; 32];
    for seed in [4u64, 21, 88, 1234] {
        let mut source = SimEnv::new(seed, FaultConfig::lossless());
        let mut engine = table_engine(&mut source, "data");
        insert_item(&mut engine, 1, "alpha");
        insert_item(&mut engine, 2, "beta");
        let mut repo = SimEnv::new(seed ^ 0x3333, FaultConfig::default());
        backup_table_engine(
            &mut source,
            &mut engine,
            &mut repo,
            "repo",
            &BackupOptions {
                key: Some(old_key),
                ..BackupOptions::default()
            },
        )
        .unwrap();
        repo.crash();
        verify_backup(&mut repo, "repo", Some(1), Some(&old_key)).unwrap();
        assert!(verify_backup(&mut repo, "repo", Some(1), Some(&new_key)).is_err());

        let report = rewrap_repository_with_options(
            &mut repo,
            "repo",
            &RewrapOptions {
                old_key: Some(old_key),
                new_key: Some(new_key),
                ..RewrapOptions::default()
            },
        )
        .unwrap_or_else(|err| panic!("seed {seed}: rewrap failed under faults: {err}"));
        assert!(report.rotated() > 0);
        repo.crash();
        verify_backup(&mut repo, "repo", Some(1), Some(&new_key)).unwrap();
        assert!(verify_backup(&mut repo, "repo", Some(1), Some(&old_key)).is_err());

        let mut target = SimEnv::new(seed ^ 0x7777, FaultConfig::default());
        restore_backup(
            &mut repo,
            "repo",
            &mut target,
            "restored",
            &RestoreOptions {
                key: Some(new_key),
                ..RestoreOptions::default()
            },
        )
        .unwrap();
        target.crash();
        let mut restored = TableEngine::open(&mut target, "restored").unwrap();
        assert_eq!(item_ids(&mut restored), vec![1, 2]);
    }
}
