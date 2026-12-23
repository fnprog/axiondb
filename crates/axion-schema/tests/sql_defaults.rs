use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn column_defaults_apply_to_create_insert_select_and_reopen() {
    let mut env = SimEnv::new(3311, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_defaults").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE tasks (
                id INT PRIMARY KEY,
                title TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'open',
                priority INT DEFAULT 3,
                active BOOL DEFAULT true
             );
             INSERT INTO tasks (id, title) VALUES (1, 'first');
             INSERT INTO tasks (id, title, status, priority) VALUES (2, 'second', 'done', 1);",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id, title, status, priority, active FROM tasks ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Text("first".into()),
                Value::Text("open".into()),
                Value::Int(3),
                Value::Bool(true),
            ],
            vec![
                Value::Int(2),
                Value::Text("second".into()),
                Value::Text("done".into()),
                Value::Int(1),
                Value::Bool(true),
            ],
        ]
    );

    // Defaults in INSERT ... SELECT.
    engine
        .execute_sql(
            "CREATE TABLE incoming (id INT PRIMARY KEY, title TEXT);
             INSERT INTO incoming VALUES (3, 'third');
             INSERT INTO tasks (id, title) SELECT id, title FROM incoming;",
        )
        .unwrap();
    let third = engine
        .execute_sql("SELECT status, priority FROM tasks WHERE id = 3;")
        .unwrap();
    assert_eq!(
        rows(&third[0]),
        &vec![vec![Value::Text("open".into()), Value::Int(3)]]
    );

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_defaults").unwrap();
    let schema = reopened.get_table("tasks").unwrap();
    assert_eq!(
        schema.columns[2].default,
        Some(Value::Text("open".into()))
    );
    reopened
        .execute_sql("INSERT INTO tasks (id, title) VALUES (4, 'fourth');")
        .unwrap();
    let status = reopened
        .execute_sql("SELECT status FROM tasks WHERE id = 4;")
        .unwrap();
    assert_eq!(rows(&status[0]), &vec![vec![Value::Text("open".into())]]);
}

#[test]
fn defaults_validate_types_nulls_and_duplicate_clauses() {
    let mut env = SimEnv::new(3312, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_defaults_err").unwrap();
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, n INT DEFAULT 'x');"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL);"),
        Err(SchemaError::NotNullViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, n INT DEFAULT 1 DEFAULT 2);"),
        Err(SchemaError::ParseError(_))
    ));
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, n INT DEFAULT 1);")
        .unwrap();
    engine.execute_sql("INSERT INTO t (id) VALUES (1);").unwrap();
    // Explicit NULL overrides a default when the column is nullable.
    engine
        .execute_sql("INSERT INTO t (id, n) VALUES (2, NULL);")
        .unwrap();
    let result = engine
        .execute_sql("SELECT id, n FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Null],
        ]
    );
}

#[test]
fn alter_add_column_default_rewrites_existing_rows_and_allows_not_null() {
    let mut env = SimEnv::new(3313, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_alter_defaults").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE alerts (id INT PRIMARY KEY, msg TEXT);
             INSERT INTO alerts VALUES (1, 'a'), (2, 'b');",
        )
        .unwrap();

    // NOT NULL without default is rejected.
    assert!(matches!(
        engine.execute_sql("ALTER TABLE alerts ADD COLUMN severity INT NOT NULL;"),
        Err(SchemaError::ParseError(_))
    ));
    engine
        .execute_sql("ALTER TABLE alerts ADD COLUMN severity INT NOT NULL DEFAULT 2;")
        .unwrap();
    engine
        .execute_sql("ALTER TABLE alerts ADD COLUMN note TEXT DEFAULT 'none';")
        .unwrap();

    let result = engine
        .execute_sql("SELECT id, severity, note FROM alerts ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Text("none".into()),
            ],
            vec![
                Value::Int(2),
                Value::Int(2),
                Value::Text("none".into()),
            ],
        ]
    );
    engine
        .execute_sql("INSERT INTO alerts (id, msg) VALUES (3, 'c');")
        .unwrap();
    let inserted = engine
        .execute_sql("SELECT severity, note FROM alerts WHERE id = 3;")
        .unwrap();
    assert_eq!(
        rows(&inserted[0]),
        &vec![vec![Value::Int(2), Value::Text("none".into())]]
    );

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_alter_defaults").unwrap();
    let result = reopened
        .execute_sql("SELECT COUNT(*) FROM alerts WHERE note = 'none';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(3)]]);
}
