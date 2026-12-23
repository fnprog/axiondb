use axion_backup::{backup_table_engine, BackupError, BackupOptions};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::TableEngine;

#[test]
fn backup_rejects_active_transaction_and_succeeds_after_rollback_or_commit() {
    let mut source = SimEnv::new(4101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut source, "data").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY);")
        .unwrap();
    engine.execute_sql("BEGIN;").unwrap();
    engine.execute_sql("INSERT INTO items VALUES (1);").unwrap();
    let mut repo = SimEnv::new(4102, FaultConfig::lossless());
    let err = backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap_err();
    assert!(matches!(err, BackupError::InvalidArgument(_)));
    engine.execute_sql("ROLLBACK;").unwrap();
    backup_table_engine(
        &mut source,
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
}
