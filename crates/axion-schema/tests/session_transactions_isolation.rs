use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{IsolationLevel, QueryResult, SchemaError, TableEngine, Value};

fn rows(results: &[QueryResult]) -> Vec<Vec<Value>> {
    match &results[0] {
        QueryResult::Rows { rows, .. } => rows.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn command(results: &[QueryResult]) -> String {
    match &results[0] {
        QueryResult::Command { tag } => tag.clone(),
        other => panic!("expected command, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, session: u64, sql: &str) -> Vec<QueryResult> {
    engine
        .execute_sql_for_session(session, sql, &[])
        .unwrap_or_else(|e| panic!("session {session}: {sql}: {e:?}"))
}

fn exec_err(engine: &mut TableEngine<SimEnv>, session: u64, sql: &str) -> SchemaError {
    engine
        .execute_sql_for_session(session, sql, &[])
        .expect_err(&format!("session {session}: {sql}"))
}

fn ids(engine: &mut TableEngine<SimEnv>, session: u64, table: &str) -> Vec<i64> {
    rows(&exec(
        engine,
        session,
        &format!("SELECT id FROM {table} ORDER BY id;"),
    ))
    .into_iter()
    .map(|row| match &row[0] {
        Value::Int(id) => *id,
        other => panic!("expected int id, got {other:?}"),
    })
    .collect()
}

#[test]
fn concurrent_sessions_have_independent_transactions_savepoints_and_aborts() {
    let mut env = SimEnv::new(3301, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "session_independent").unwrap();
    exec(
        &mut engine,
        0,
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);",
    );

    assert_eq!(command(&exec(&mut engine, 1, "BEGIN;")), "BEGIN");
    assert_eq!(command(&exec(&mut engine, 2, "BEGIN;")), "BEGIN");
    exec(&mut engine, 1, "INSERT INTO accounts VALUES (1, 100);");
    exec(&mut engine, 1, "SAVEPOINT s;");
    exec(&mut engine, 1, "INSERT INTO accounts VALUES (2, 200);");
    exec(&mut engine, 1, "ROLLBACK TO SAVEPOINT s;");
    exec(&mut engine, 1, "INSERT INTO accounts VALUES (3, 300);");

    exec(&mut engine, 2, "INSERT INTO accounts VALUES (4, 400);");
    exec(&mut engine, 2, "SAVEPOINT s;");
    exec(&mut engine, 2, "INSERT INTO accounts VALUES (5, 500);");
    exec(&mut engine, 2, "ROLLBACK TO SAVEPOINT s;");
    exec(&mut engine, 2, "INSERT INTO accounts VALUES (6, 600);");

    assert_eq!(ids(&mut engine, 1, "accounts"), vec![1, 3]);
    assert_eq!(ids(&mut engine, 2, "accounts"), vec![4, 6]);
    assert_eq!(ids(&mut engine, 3, "accounts"), Vec::<i64>::new());

    let err = exec_err(&mut engine, 1, "INSERT INTO accounts VALUES (1, 999);");
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    assert_eq!(engine.execute_sql_for_session(1, "SELECT 1;", &[]).unwrap_err(), SchemaError::TransactionAborted);
    assert_eq!(engine.transaction_status_for(1), b'E');
    assert_eq!(engine.transaction_status_for(2), b'T');

    // Session 1's abort must not affect session 2.
    exec(&mut engine, 2, "INSERT INTO accounts VALUES (7, 700);");
    assert_eq!(command(&exec(&mut engine, 2, "COMMIT;")), "COMMIT");
    assert_eq!(command(&exec(&mut engine, 1, "ROLLBACK;")), "ROLLBACK");
    assert_eq!(ids(&mut engine, 1, "accounts"), vec![4, 6, 7]);

    // Independent commits can be ordered arbitrarily without leaking overlays.
    exec(&mut engine, 1, "BEGIN; INSERT INTO accounts VALUES (8, 800);");
    exec(&mut engine, 2, "BEGIN; INSERT INTO accounts VALUES (9, 900);");
    assert_eq!(command(&exec(&mut engine, 2, "COMMIT;")), "COMMIT");
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");
    assert_eq!(
        ids(&mut engine, 0, "accounts"),
        vec![4, 6, 7, 8, 9]
    );
}

#[test]
fn isolation_levels_snapshot_conflicts_and_status_syntax() {
    let mut env = SimEnv::new(3302, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "session_isolation").unwrap();
    exec(
        &mut engine,
        0,
        "CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL);
         INSERT INTO items VALUES (1, 10);",
    );

    // READ COMMITTED sees commits made by other sessions between statements.
    exec(&mut engine, 1, "BEGIN ISOLATION LEVEL READ COMMITTED;");
    let shown = exec(&mut engine, 1, "SHOW TRANSACTION ISOLATION LEVEL;");
    assert_eq!(
        rows(&shown),
        vec![vec![Value::Text("read committed".into())]]
    );
    assert_eq!(rows(&exec(&mut engine, 1, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(10)]]);
    exec(&mut engine, 2, "UPDATE items SET val = 20 WHERE id = 1;");
    assert_eq!(rows(&exec(&mut engine, 1, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(20)]]);
    exec(&mut engine, 1, "UPDATE items SET val = 30 WHERE id = 1;");
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");
    assert_eq!(rows(&exec(&mut engine, 0, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(30)]]);

    // REPEATABLE READ freezes the snapshot at BEGIN/START TRANSACTION time.
    exec(&mut engine, 1, "START TRANSACTION ISOLATION LEVEL REPEATABLE READ;");
    assert_eq!(
        engine.transaction_isolation_for(1),
        IsolationLevel::RepeatableRead
    );
    let shown = exec(&mut engine, 1, "SHOW TRANSACTION ISOLATION LEVEL;");
    assert_eq!(
        rows(&shown),
        vec![vec![Value::Text("repeatable read".into())]]
    );
    assert_eq!(rows(&exec(&mut engine, 1, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(30)]]);
    exec(&mut engine, 2, "UPDATE items SET val = 40 WHERE id = 1;");
    assert_eq!(rows(&exec(&mut engine, 1, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(30)]]);
    assert_eq!(rows(&exec(&mut engine, 2, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(40)]]);
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");

    // Write-write conflict under REPEATABLE READ returns 40001 and aborts that session only.
    exec(&mut engine, 1, "BEGIN ISOLATION LEVEL REPEATABLE READ;");
    exec(&mut engine, 1, "UPDATE items SET val = 50 WHERE id = 1;");
    exec(&mut engine, 2, "UPDATE items SET val = 60 WHERE id = 1;");
    let err = exec_err(&mut engine, 1, "COMMIT;");
    assert!(matches!(err, SchemaError::SerializationFailure(_)));
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(engine.transaction_status_for(1), b'E');
    assert_eq!(rows(&exec(&mut engine, 2, "SELECT val FROM items WHERE id = 1;")), vec![vec![Value::Int(60)]]);
    assert_eq!(command(&exec(&mut engine, 1, "ROLLBACK;")), "ROLLBACK");

    // Non-conflicting row writes still commit under SERIALIZABLE, with rebased history/CDC.
    exec(&mut engine, 1, "BEGIN ISOLATION LEVEL SERIALIZABLE;");
    exec(&mut engine, 1, "INSERT INTO items VALUES (2, 200);");
    exec(&mut engine, 2, "INSERT INTO items VALUES (3, 300);");
    assert_eq!(ids(&mut engine, 1, "items"), vec![1, 2]);
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");
    assert_eq!(ids(&mut engine, 0, "items"), vec![1, 2, 3]);
    assert_eq!(engine.table_row_count("items").unwrap(), 3);

    // SET TRANSACTION must run before any query/write in the transaction.
    exec(&mut engine, 1, "BEGIN;");
    let shown = exec(&mut engine, 1, "SHOW TRANSACTION ISOLATION LEVEL;");
    assert_eq!(rows(&shown), vec![vec![Value::Text("read committed".into())]]);
    exec(&mut engine, 1, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;");
    let shown = exec(&mut engine, 1, "SHOW TRANSACTION ISOLATION LEVEL;");
    assert_eq!(rows(&shown), vec![vec![Value::Text("serializable".into())]]);
    exec(&mut engine, 1, "SELECT id FROM items WHERE id = 1;");
    let err = exec_err(
        &mut engine,
        1,
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;",
    );
    assert!(matches!(err, SchemaError::InvalidTransactionState(_)));
    assert_eq!(err.sqlstate(), "25001");
    assert_eq!(command(&exec(&mut engine, 1, "ROLLBACK;")), "ROLLBACK");
    let err = exec_err(&mut engine, 1, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;");
    assert_eq!(err.sqlstate(), "25P01");
    let status = exec(&mut engine, 1, "SHOW TRANSACTION STATUS;");
    assert_eq!(rows(&status), vec![vec![Value::Text("idle".into())]]);
}

#[test]
fn commit_order_determines_history_and_cdc_sequence_order() {
    let mut env = SimEnv::new(3303, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "session_commit_order").unwrap();
    exec(
        &mut engine,
        0,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, WITH SYSTEM_TIME);
         INSERT INTO items VALUES (1, 'base');",
    );
    let base_seq = engine.current_history_seq().unwrap();
    let base_cursor = engine.cdc_current_cursor().unwrap();

    exec(&mut engine, 1, "BEGIN; INSERT INTO items VALUES (2, 'tx1');");
    exec(&mut engine, 2, "BEGIN; INSERT INTO items VALUES (3, 'tx2');");
    // Commit session 2 first, then session 1.
    assert_eq!(command(&exec(&mut engine, 2, "COMMIT;")), "COMMIT");
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");

    assert_eq!(engine.current_history_seq().unwrap(), base_seq + 2);
    assert_eq!(engine.cdc_current_cursor().unwrap(), base_cursor + 2);

    let events = engine
        .changes_since(None, Some(base_cursor), None)
        .unwrap()
        .events;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].seq, base_cursor + 1);
    assert_eq!(events[1].seq, base_cursor + 2);
    assert_eq!(
        events[0].new_row.as_ref().unwrap()[0],
        Value::Int(3),
        "commit order must be reflected in CDC"
    );
    assert_eq!(events[1].new_row.as_ref().unwrap()[0], Value::Int(2));

    // History AS OF follows commit order as well.
    let at_first = engine.scan_table_as_of("items", base_seq + 1).unwrap();
    let first_ids: Vec<i64> = at_first
        .iter()
        .map(|r| match r[0] {
            Value::Int(v) => v,
            _ => panic!("expected int"),
        })
        .collect();
    assert_eq!(first_ids, vec![1, 3]);
    let at_second = engine.scan_table_as_of("items", base_seq + 2).unwrap();
    let second_ids: Vec<i64> = at_second
        .iter()
        .map(|r| match r[0] {
            Value::Int(v) => v,
            _ => panic!("expected int"),
        })
        .collect();
    assert_eq!(second_ids, vec![1, 2, 3]);
}

#[test]
fn session_ddl_views_functions_and_reopen_crash_semantics() {
    let mut env = SimEnv::new(3304, FaultConfig::lossless());
    let prefix = "session_ddl_crash";
    let mut engine = TableEngine::open(&mut env, prefix).unwrap();
    exec(
        &mut engine,
        0,
        "CREATE TABLE base (id INT PRIMARY KEY, name TEXT NOT NULL);
         INSERT INTO base VALUES (1, 'alice');",
    );

    // Uncommitted DDL/UDF/view is visible only in its own session until commit.
    exec(&mut engine, 1, "BEGIN;");
    exec(
        &mut engine,
        1,
        "CREATE TABLE extra (id INT PRIMARY KEY, note TEXT);
         CREATE VIEW v_extra AS SELECT id, note FROM extra;
         CREATE FUNCTION shout(v TEXT) RETURNS TEXT AS 'UPPER($1)';
         INSERT INTO extra VALUES (10, 'hidden');",
    );
    assert_eq!(
        rows(&exec(&mut engine, 1, "SELECT shout(note) FROM v_extra;")),
        vec![vec![Value::Text("HIDDEN".into())]]
    );
    assert!(engine.execute_sql_for_session(2, "SELECT * FROM v_extra;", &[]).is_err());
    assert_eq!(command(&exec(&mut engine, 1, "COMMIT;")), "COMMIT");
    assert_eq!(
        rows(&exec(&mut engine, 2, "SELECT shout(note) FROM v_extra;")),
        vec![vec![Value::Text("HIDDEN".into())]]
    );

    // Uncommitted work in one session is discarded on crash; committed work survives.
    exec(&mut engine, 1, "BEGIN; INSERT INTO base VALUES (2, 'uncommitted');");
    exec(&mut engine, 2, "BEGIN; INSERT INTO base VALUES (3, 'committed');");
    assert_eq!(command(&exec(&mut engine, 2, "COMMIT;")), "COMMIT");
    env.crash();
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, prefix).unwrap();
    assert_eq!(ids(&mut reopened, 0, "base"), vec![1, 3]);
    assert_eq!(
        rows(&exec(&mut reopened, 0, "SELECT shout(note) FROM v_extra;")),
        vec![vec![Value::Text("HIDDEN".into())]]
    );
    assert!(reopened.get_table("extra").is_ok());
    assert_eq!(reopened.transaction_status_for(1), b'I');
}
