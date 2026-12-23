use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_alter_truncate").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL UNIQUE);
             INSERT INTO items VALUES (1, 'one'), (2, 'two');
             CREATE VIEW item_view AS SELECT * FROM items;",
        )
        .unwrap();
    engine
}

#[test]
fn alter_table_add_column_pads_old_rows_and_persists() {
    let mut env = SimEnv::new(1711, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    engine
        .execute_sql("ALTER TABLE items ADD COLUMN score INT;")
        .unwrap();
    let after_first = engine
        .execute_sql("SELECT id, label, score FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&after_first[0]),
        &vec![
            vec![Value::Int(1), Value::Text("one".into()), Value::Null],
            vec![Value::Int(2), Value::Text("two".into()), Value::Null],
        ]
    );

    engine
        .execute_sql("ALTER TABLE items ADD COLUMN note TEXT;")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items (id, label, score, note) VALUES (3, 'three', 30, 'ok');")
        .unwrap();
    engine
        .execute_sql("UPDATE items SET score = 10, note = 'updated' WHERE id = 1;")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id, score, note FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&updated[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10), Value::Text("updated".into())],
            vec![Value::Int(2), Value::Null, Value::Null],
            vec![Value::Int(3), Value::Int(30), Value::Text("ok".into())],
        ]
    );

    // Existing unique index still rejects duplicates after schema evolution.
    let err = engine
        .execute_sql("INSERT INTO items (id, label) VALUES (4, 'one');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));

    // Existing views see the new table shape (SELECT * expands at read time).
    let view = engine
        .execute_sql("SELECT * FROM item_view ORDER BY id;")
        .unwrap();
    match &view[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns.len(), 4);
            assert_eq!(rows.len(), 3);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Reopen preserves the altered schema and padded rows.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_alter_truncate").unwrap();
    let persisted = reopened
        .execute_sql("SELECT id, score, note FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10), Value::Text("updated".into())],
            vec![Value::Int(2), Value::Null, Value::Null],
            vec![Value::Int(3), Value::Int(30), Value::Text("ok".into())],
        ]
    );
}

#[test]
fn alter_table_add_column_validation_errors() {
    let mut env = SimEnv::new(1712, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    for sql in [
        "ALTER TABLE items ADD COLUMN label TEXT;",
        "ALTER TABLE items ADD COLUMN x INT NOT NULL;",
        "ALTER TABLE items ADD COLUMN x INT PRIMARY KEY;",
        "ALTER TABLE items ADD COLUMN x INT UNIQUE;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::DuplicateColumn(_) | SchemaError::ParseError(_)
            ),
            "sql: {sql}"
        );
    }
    let err = engine
        .execute_sql("ALTER TABLE missing ADD COLUMN x INT;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));
    let err = engine
        .execute_sql("ALTER TABLE items DROP COLUMN label;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}

#[test]
fn truncate_table_clears_rows_indexes_stats_and_views() {
    let mut env = SimEnv::new(1713, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    engine
        .execute_sql("ALTER TABLE items ADD COLUMN score INT;")
        .unwrap();

    engine.execute_sql("TRUNCATE TABLE items;").unwrap();
    assert_eq!(engine.table_row_count("items").unwrap(), 0);
    let empty = engine.execute_sql("SELECT * FROM items;").unwrap();
    assert!(rows(&empty[0]).is_empty());
    let view = engine.execute_sql("SELECT * FROM item_view;").unwrap();
    assert!(rows(&view[0]).is_empty());

    // Primary key and unique index values are free to reuse after truncation.
    engine
        .execute_sql("INSERT INTO items (id, label, score) VALUES (1, 'one', 99);")
        .unwrap();
    let again = engine.execute_sql("SELECT id, label, score FROM items;").unwrap();
    assert_eq!(
        rows(&again[0]),
        &vec![vec![
            Value::Int(1),
            Value::Text("one".into()),
            Value::Int(99)
        ]]
    );

    // Truncate without TABLE keyword and on already-empty table.
    engine.execute_sql("TRUNCATE items;").unwrap();
    engine.execute_sql("TRUNCATE TABLE items;").unwrap();
    assert_eq!(engine.table_row_count("items").unwrap(), 0);

    let err = engine.execute_sql("TRUNCATE TABLE missing;").unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)));
}
