use axion_backup::{backup_table_engine, backup_table_engine_owned, BackupError, BackupOptions};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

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

#[test]
fn backup_owned_engine_uses_and_restores_owned_env() {
    let source = SimEnv::new(4103, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned(source, "data").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY);")
        .unwrap();
    engine.execute_sql("INSERT INTO items VALUES (1);").unwrap();
    let mut repo = SimEnv::new(4104, FaultConfig::lossless());
    let result = backup_table_engine_owned(
        &mut engine,
        &mut repo,
        "repo",
        &BackupOptions::default(),
    )
    .unwrap();
    assert_eq!(result.manifest.backup_id, 1);
    assert!(engine.owns_env());
    engine.execute_sql("INSERT INTO items VALUES (2);").unwrap();
    let mut results = engine.execute_sql("SELECT id FROM items ORDER BY id;").unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => {
            let ids: Vec<i64> = rows
                .into_iter()
                .map(|mut row| match row.remove(0) {
                    Value::Int(id) => id,
                    other => panic!("unexpected id {other:?}"),
                })
                .collect();
            assert_eq!(ids, vec![1, 2]);
        }
        _ => panic!("expected rows"),
    }
}
