use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn drop_column_rewrites_rows_adjusts_pk_and_drops_dependent_indexes() {
    let mut env = SimEnv::new(3011, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_drop_column").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (extra TEXT, id INT PRIMARY KEY, name TEXT, score INT UNIQUE);
             CREATE INDEX name_idx ON t (name);
             INSERT INTO t VALUES ('e1', 1, 'a', 10), ('e2', 2, 'b', 20);",
        )
        .unwrap();

    engine.execute_sql("ALTER TABLE t DROP COLUMN extra;").unwrap();
    let schema = engine.get_table("t").unwrap();
    assert_eq!(schema.pk_idx, 0);
    assert_eq!(schema.column_index("extra"), None);
    assert!(schema.indexes.iter().all(|idx| idx.column_idx < schema.columns.len()));

    let result = engine
        .execute_sql("SELECT id, name, score FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Text("a".into()), Value::Int(10)],
            vec![Value::Int(2), Value::Text("b".into()), Value::Int(20)],
        ]
    );

    // Dropping score removes its unique index and rewrites rows.
    engine.execute_sql("ALTER TABLE t DROP score;").unwrap();
    let schema = engine.get_table("t").unwrap();
    assert!(schema.indexes.iter().all(|idx| idx.name != "__uniq_t_score"));
    let result = engine
        .execute_sql("SELECT id, name FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Text("a".into())],
            vec![Value::Int(2), Value::Text("b".into())],
        ]
    );
    // Remaining name index still works.
    let by_name = engine
        .execute_sql("SELECT id FROM t WHERE name = 'b';")
        .unwrap();
    assert_eq!(rows(&by_name[0]), &vec![vec![Value::Int(2)]]);

    // Persistence across reopen.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_drop_column").unwrap();
    let schema = reopened.get_table("t").unwrap();
    assert_eq!(schema.columns.len(), 2);
    let result = reopened.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
}

#[test]
fn drop_column_rejects_pk_checks_fks_and_missing_columns() {
    let mut env = SimEnv::new(3012, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_drop_column_err").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY, code TEXT UNIQUE, checked INT CHECK (checked > 0));
             CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id));
             CREATE TABLE c2 (id INT PRIMARY KEY, code TEXT REFERENCES p(code));
             INSERT INTO p VALUES (1, 'a', 5);",
        )
        .unwrap();

    assert!(matches!(
        engine.execute_sql("ALTER TABLE p DROP COLUMN id;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("ALTER TABLE p DROP COLUMN checked;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("ALTER TABLE p DROP COLUMN code;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("ALTER TABLE p DROP COLUMN missing;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    // Dropping the child FK column is also rejected.
    assert!(matches!(
        engine.execute_sql("ALTER TABLE c DROP COLUMN pid;"),
        Err(SchemaError::ParseError(_))
    ));
}
