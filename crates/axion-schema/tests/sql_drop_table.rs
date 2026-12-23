use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn drop_table_clears_schema_rows_indexes_and_allows_recreate() {
    let mut env = SimEnv::new(2011, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_drop_table").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, email TEXT UNIQUE, team TEXT);
             INSERT INTO t VALUES (1, 'a@x', 'eng'), (2, 'b@x', 'sales');
             CREATE VIEW v AS SELECT id, email FROM t;
             CREATE TABLE keep (id INT PRIMARY KEY);",
        )
        .unwrap();

    let before = engine.catalog_info().unwrap();
    engine.execute_sql("DROP TABLE t;").unwrap();
    let after = engine.catalog_info().unwrap();
    assert_eq!(after.schema_version, before.schema_version + 1);
    assert_eq!(engine.list_tables().unwrap(), vec!["keep".to_string()]);
    let err = engine.get_table("t").unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));

    // Old view now fails because the underlying table is gone.
    let err = engine.execute_sql("SELECT * FROM v;").unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));

    // Recreate with a different shape and reuse the old unique values.
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, email TEXT UNIQUE, score INT);
             INSERT INTO t VALUES (1, 'a@x', 10), (2, 'b@x', 20);",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id, email, score FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Text("a@x".into()), Value::Int(10)],
            vec![Value::Int(2), Value::Text("b@x".into()), Value::Int(20)],
        ]
    );

    // IF EXISTS on missing table is a no-op; missing without it errors.
    engine.execute_sql("DROP TABLE IF EXISTS missing;").unwrap();
    let err = engine.execute_sql("DROP TABLE missing;").unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));

    // Dropping a view with DROP TABLE does not match views.
    let err = engine.execute_sql("DROP TABLE v;").unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));
    engine.execute_sql("DROP VIEW v;").unwrap();

    // Persistence across reopen.
    engine.execute_sql("DROP TABLE keep;").unwrap();
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_drop_table").unwrap();
    assert_eq!(reopened.list_tables().unwrap(), vec!["t".to_string()]);
    let persisted = reopened.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&persisted[0]), &vec![vec![Value::Int(2)]]);
}
