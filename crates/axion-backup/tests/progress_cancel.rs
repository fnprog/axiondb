use axion_backup::{
    backup_table_engine, backup_table_engine_with_progress, list_backups, BackupError, BackupPhase,
    BackupProgress, BackupOptions,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::TableEngine;

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "data").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
        .unwrap();
    engine
}

#[test]
fn progress_reports_files_bytes_and_blob_counters() {
    let mut source = SimEnv::new(11, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut source);
    let mut repo = SimEnv::new(22, FaultConfig::lossless());
    let mut updates = Vec::<BackupProgress>::new();
    let result = backup_table_engine_with_progress(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
        |progress| {
            updates.push(progress.clone());
            true
        },
    )
    .unwrap();
    assert_eq!(updates.first().unwrap().phase, BackupPhase::Preparing);
    assert!(updates.iter().any(|p| p.phase == BackupPhase::Copying));
    assert!(updates.iter().any(|p| p.phase == BackupPhase::Committing));
    let last = updates.last().unwrap();
    assert_eq!(last.phase, BackupPhase::Complete);
    assert_eq!(last.files, result.manifest.files.len());
    let expected_bytes: u64 = result.manifest.files.iter().map(|f| f.size).sum();
    assert_eq!(last.bytes, expected_bytes);
    assert_eq!(last.blobs_written, result.blobs_written);
    assert_eq!(last.blobs_reused, result.blobs_reused);
    assert_eq!(last.blobs_written, result.manifest.files.len());
}

#[test]
fn cancel_stops_between_files_without_committing_manifest() {
    let mut source = SimEnv::new(31, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut source);
    let mut repo = SimEnv::new(32, FaultConfig::lossless());
    let mut updates = Vec::new();
    let err = backup_table_engine_with_progress(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
        |progress| {
            updates.push(progress.clone());
            !(progress.phase == BackupPhase::Copying && progress.files >= 1)
        },
    )
    .unwrap_err();
    assert_eq!(err, BackupError::Cancelled);
    assert!(updates
        .iter()
        .any(|p| p.phase == BackupPhase::Copying && p.files == 1));
    assert!(!updates.iter().any(|p| p.phase == BackupPhase::Committing));
    let listed = list_backups(&mut repo, "repo", None).unwrap();
    assert!(listed.is_empty(), "cancelled backup must not commit a manifest");
    // Existing non-cancelling signature remains compatible.
    let ok = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(ok.manifest.backup_id, 1);
}
