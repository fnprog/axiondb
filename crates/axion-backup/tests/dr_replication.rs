use axion_backup::{
    backup_table_engine, BackupError, BackupOptions, DrConfig, DrReplicator, RestoreOptions,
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
        _ => panic!("expected row result"),
    };
    rows.into_iter()
        .map(|mut row| match row.remove(0) {
            Value::Int(v) => v,
            other => panic!("unexpected id value {other:?}"),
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
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

fn append_bytes(env: &mut SimEnv, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    let len = file.len().unwrap();
    file.write_all_at(len, bytes).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn test_dr_backup_and_log_replication_crash_resume_partition_and_failover() {
    let mut primary_source = SimEnv::new(5101, FaultConfig::lossless());
    let mut primary_repo = SimEnv::new(5102, FaultConfig::lossless());
    let mut standby = SimEnv::new(5103, FaultConfig::lossless());
    let mut engine = table_engine(&mut primary_source, "primary");
    for id in 1..=5 {
        insert_item(&mut engine, id, &format!("item-{id}"));
    }
    let b1 = backup_table_engine(
        &mut primary_source,
        &mut engine,
        &mut primary_repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(b1.manifest.backup_id, 1);

    let log1 = b"log-record-0001\nlog-record-0002\nlog-record-0003\n".to_vec();
    append_bytes(&mut primary_repo, "wal.log", &log1);
    let cfg = DrConfig::new(
        "repo",
        "repo",
        "wal.log",
        "wal.log",
        "standby_dr/state.bin",
    );
    let mut replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
    assert_eq!(replicator.checkpoint().backup_id, 0);
    assert_eq!(replicator.checkpoint().log_offset, 0);

    // Partial log replication, then crash/restart of replicator and standby env.
    let step = replicator
        .replicate_step(&mut primary_repo, &mut standby, 10, 0)
        .unwrap();
    assert_eq!(step.log_bytes_copied, 10);
    assert_eq!(replicator.checkpoint().log_offset, 10);
    assert_eq!(replicator.checkpoint().backup_id, 0);
    drop(replicator);
    standby.crash();
    let mut replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
    assert_eq!(replicator.checkpoint().log_offset, 10);

    // Simulate a crash after writing standby log bytes but before checkpoint persist:
    // append uncheckpointed garbage; resume must truncate and rewrite from offset.
    let mut dirty = read_bytes(&mut standby, "wal.log");
    dirty.extend_from_slice(b"UNCHECKPOINTED-CRASH-TAIL");
    write_bytes(&mut standby, "wal.log", &dirty);
    let step = replicator
        .replicate_step(&mut primary_repo, &mut standby, 8, 0)
        .unwrap();
    assert_eq!(step.log_bytes_copied, 8);
    assert_eq!(replicator.checkpoint().log_offset, 18);
    assert_eq!(
        read_bytes(&mut standby, "wal.log"),
        log1[..18].to_vec(),
        "uncheckpointed standby tail must be repaired on resume"
    );
    let _ = replicator
        .replicate_step(&mut primary_repo, &mut standby, 1000, 0)
        .unwrap();
    assert_eq!(replicator.checkpoint().log_offset, log1.len() as u64);
    assert_eq!(read_bytes(&mut standby, "wal.log"), log1);

    // Replicate backup 1 one blob at a time, crashing after the first blob.
    let mut crashed_mid_backup = false;
    loop {
        let step = replicator
            .replicate_step(&mut primary_repo, &mut standby, 0, 1)
            .unwrap();
        if step.manifest_committed == Some(1) {
            break;
        }
        if !crashed_mid_backup {
            if let Some(pending) = replicator.checkpoint().pending_backup.clone() {
                assert_eq!(pending.backup_id, 1);
                assert!(pending.next_file_index >= 1);
                assert_eq!(replicator.checkpoint().backup_id, 0);
                crashed_mid_backup = true;
                drop(replicator);
                standby.crash();
                replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
                assert_eq!(
                    replicator.checkpoint().pending_backup.as_ref().map(|p| p.backup_id),
                    Some(1)
                );
            }
        }
    }
    assert!(crashed_mid_backup);
    assert_eq!(replicator.checkpoint().backup_id, 1);
    assert!(replicator.checkpoint().pending_backup.is_none());
    let verify = replicator.verify_standby(&mut standby, Some(1)).unwrap();
    assert_eq!(verify.backup_id, 1);

    // New writes/backup/log while partitioned: replication must stall with no mutation.
    for id in 6..=8 {
        insert_item(&mut engine, id, &format!("item-{id}"));
    }
    let b2 = backup_table_engine(
        &mut primary_source,
        &mut engine,
        &mut primary_repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(b2.manifest.backup_id, 2);
    let log2 = b"log-record-0004\nlog-record-0005\n";
    append_bytes(&mut primary_repo, "wal.log", log2);
    let total_log = log1.len() + log2.len();
    replicator.set_link_available(false);
    let blocked = replicator
        .replicate_step(&mut primary_repo, &mut standby, 1024, 16)
        .unwrap();
    assert!(blocked.partitioned);
    assert!(!blocked.made_progress());
    assert_eq!(replicator.checkpoint().backup_id, 1);
    assert_eq!(replicator.checkpoint().log_offset, log1.len() as u64);
    assert!(!standby.file_exists("repo/manifests/0000000000000002.manifest"));

    replicator.set_link_available(true);
    replicator
        .replicate_until_caught_up(&mut primary_repo, &mut standby, 64)
        .unwrap();
    assert_eq!(replicator.checkpoint().backup_id, 2);
    assert!(replicator.checkpoint().pending_backup.is_none());
    assert_eq!(replicator.checkpoint().log_offset, total_log as u64);
    assert_eq!(read_bytes(&mut standby, "wal.log"), {
        let mut all = log1.clone();
        all.extend_from_slice(log2);
        all
    });
    assert_eq!(
        replicator
            .verify_standby(&mut standby, Some(2))
            .unwrap()
            .backup_id,
        2
    );

    // Promotion works even while the primary link is partitioned; restores latest backup.
    replicator.set_link_available(false);
    let promotion = replicator
        .promote_standby(&mut standby, "promoted", &RestoreOptions::default())
        .unwrap();
    assert_eq!(promotion.restore.backup_id, 2);
    assert_eq!(promotion.promotion_epoch, 1);
    assert_eq!(promotion.replicated_backup_id, 2);
    assert_eq!(promotion.replicated_log_offset, total_log as u64);
    let mut promoted = TableEngine::open(&mut standby, "promoted").unwrap();
    assert_eq!(item_ids(&mut promoted), vec![1, 2, 3, 4, 5, 6, 7, 8]);

    let err = replicator
        .replicate_step(&mut primary_repo, &mut standby, 16, 1)
        .unwrap_err();
    assert!(matches!(err, BackupError::InvalidArgument(_)));

    // Promotion checkpoint survives crash/reopen.
    drop(promoted);
    drop(replicator);
    standby.crash();
    let reopened = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
    assert!(reopened.checkpoint().promoted);
    assert_eq!(reopened.checkpoint().promotion_epoch, 1);
    assert_eq!(reopened.checkpoint().backup_id, 2);
    assert_eq!(reopened.checkpoint().log_offset, total_log as u64);
}

#[test]
fn test_dr_detects_primary_log_divergence_and_corrupt_checkpoint() {
    let mut primary_repo = SimEnv::new(5201, FaultConfig::lossless());
    let mut standby = SimEnv::new(5202, FaultConfig::lossless());
    append_bytes(&mut primary_repo, "wal.log", b"abcdefghij");
    let cfg = DrConfig::new(
        "repo",
        "repo",
        "wal.log",
        "wal.log",
        "dr/state.bin",
    );
    let mut replicator = DrReplicator::open(&mut standby, cfg.clone()).unwrap();
    let step = replicator
        .replicate_step(&mut primary_repo, &mut standby, 4, 0)
        .unwrap();
    assert_eq!(step.log_bytes_copied, 4);
    assert_eq!(read_bytes(&mut standby, "wal.log"), b"abcd".to_vec());

    // Rewrite the already-replicated primary prefix: resume must refuse divergence.
    write_bytes(&mut primary_repo, "wal.log", b"Xbcdefghij");
    let err = replicator
        .replicate_step(&mut primary_repo, &mut standby, 4, 0)
        .unwrap_err();
    assert!(
        matches!(err, BackupError::CorruptBackup(_)),
        "unexpected error: {err}"
    );
    assert!(err.to_string().contains("diverged"));

    // Corrupt checkpoint file CRC is rejected on open.
    let mut state = read_bytes(&mut standby, "dr/state.bin");
    let last = state.len() - 1;
    state[last] ^= 0xFF;
    write_bytes(&mut standby, "dr/state.bin", &state);
    drop(replicator);
    let err = DrReplicator::open(&mut standby, cfg).unwrap_err();
    assert!(matches!(err, BackupError::CorruptBackup(_)));
}
