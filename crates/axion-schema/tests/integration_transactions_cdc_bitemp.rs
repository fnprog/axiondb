use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{TableEngine, Value};

fn rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    match &results[0] {
        axion_schema::QueryResult::Rows { rows, .. } => rows.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn transaction_overlay_reverts_and_commits_cdc_and_history_atomically() {
    let mut env = SimEnv::new(3150, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "txn_cdc_bitemp").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, WITH SYSTEM_TIME);
             INSERT INTO items VALUES (1, 'base');",
        )
        .unwrap();
    let base_seq = engine.current_history_seq().unwrap();
    let base_cursor = engine.cdc_current_cursor().unwrap();

    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (2, 'txn');")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), base_seq + 1);
    assert_eq!(engine.cdc_current_cursor().unwrap(), base_cursor + 1);
    assert_eq!(
        rows(&mut engine, "SELECT id FROM items AS OF 1 ORDER BY id;"),
        vec![vec![Value::Int(1)]]
    );
    engine.execute_sql("ROLLBACK;").unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), base_seq);
    assert_eq!(engine.cdc_current_cursor().unwrap(), base_cursor);
    assert!(engine
        .changes_since(None, Some(base_cursor), None)
        .unwrap()
        .events
        .is_empty());

    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (2, 'txn');")
        .unwrap();
    engine.execute_sql("SAVEPOINT s;").unwrap();
    engine
        .execute_sql("UPDATE items SET name = 'changed' WHERE id = 2;")
        .unwrap();
    engine.execute_sql("ROLLBACK TO SAVEPOINT s;").unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT name FROM items WHERE id = 2;"),
        vec![vec![Value::Text("txn".into())]]
    );
    engine.execute_sql("COMMIT;").unwrap();
    assert_eq!(
        engine.changes_since(None, Some(base_cursor), None).unwrap().events.len(),
        1
    );
    let seq = engine.current_history_seq().unwrap();
    assert_eq!(
        rows(&mut engine, &format!("SELECT id FROM items AS OF {seq} ORDER BY id;")),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
}
