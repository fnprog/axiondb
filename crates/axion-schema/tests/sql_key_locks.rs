use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(results: &[QueryResult]) -> Vec<Vec<Value>> {
    match &results[0] {
        QueryResult::Rows { rows, .. } => rows.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, session: u64, sql: &str) {
    engine
        .execute_sql_for_session(session, sql, &[])
        .unwrap_or_else(|e| panic!("session {session}: {sql}: {e:?}"));
}

fn exec_err(
    engine: &mut TableEngine<SimEnv>,
    session: u64,
    sql: &str,
) -> SchemaError {
    engine
        .execute_sql_for_session(session, sql, &[])
        .expect_err(&format!("session {session}: {sql}"))
}

#[test]
fn transaction_row_locks_block_conflicting_sessions_until_commit_or_rollback() {
    let mut env = SimEnv::new(5353, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_key_locks").unwrap();
    exec(
        &mut engine,
        0,
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);
         INSERT INTO accounts VALUES (1, 0), (2, 0), (3, 0);",
    );

    exec(&mut engine, 1, "BEGIN;");
    exec(&mut engine, 2, "BEGIN;");
    exec(&mut engine, 1, "INSERT INTO accounts VALUES (10, 100);");
    // Session 2 writes a different key: allowed concurrently.
    exec(&mut engine, 2, "INSERT INTO accounts VALUES (11, 200);");
    // Same row key: blocked by the row lock with SQLSTATE 40001.
    let err = exec_err(&mut engine, 2, "INSERT INTO accounts VALUES (10, 300);");
    assert!(
        matches!(err, SchemaError::SerializationFailure(_)),
        "expected serialization failure, got {err:?}"
    );
    assert_eq!(err.sqlstate(), "40001");
    // Session 2 is aborted; rollback releases its locks.
    exec(&mut engine, 2, "ROLLBACK;");

    // Update/delete conflict on an existing row.
    exec(&mut engine, 1, "UPDATE accounts SET balance = 5 WHERE id = 1;");
    exec(&mut engine, 2, "BEGIN;");
    let err = exec_err(&mut engine, 2, "DELETE FROM accounts WHERE id = 1;");
    assert!(matches!(err, SchemaError::SerializationFailure(_)));
    exec(&mut engine, 2, "ROLLBACK;");

    // Commit session 1, then session 2 can lock and write the same key.
    exec(&mut engine, 1, "COMMIT;");
    exec(&mut engine, 2, "BEGIN;");
    exec(&mut engine, 2, "UPDATE accounts SET balance = 301 WHERE id = 10;");
    exec(&mut engine, 2, "COMMIT;");

    // Rollback also releases locks.
    exec(&mut engine, 1, "BEGIN;");
    exec(&mut engine, 1, "INSERT INTO accounts VALUES (20, 1);");
    exec(&mut engine, 2, "BEGIN;");
    let err = exec_err(&mut engine, 2, "INSERT INTO accounts VALUES (20, 9);");
    assert!(matches!(err, SchemaError::SerializationFailure(_)));
    exec(&mut engine, 2, "ROLLBACK;");
    exec(&mut engine, 1, "ROLLBACK;");
    exec(&mut engine, 2, "BEGIN;");
    exec(&mut engine, 2, "INSERT INTO accounts VALUES (20, 2);");
    exec(&mut engine, 2, "COMMIT;");

    let result = engine
        .execute_sql_for_session(0, "SELECT id, balance FROM accounts ORDER BY id;", &[])
        .unwrap();
    assert_eq!(
        rows(&result),
        vec![
            vec![Value::Int(1), Value::Int(5)],
            vec![Value::Int(2), Value::Int(0)],
            vec![Value::Int(3), Value::Int(0)],
            vec![Value::Int(10), Value::Int(301)],
            vec![Value::Int(20), Value::Int(2)],
        ]
    );
}
