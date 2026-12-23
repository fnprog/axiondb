use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn rename_column_preserves_data_indexes_checks_and_foreign_keys() {
    let mut env = SimEnv::new(2711, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_rename_column").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (id INT PRIMARY KEY, code TEXT UNIQUE);
             INSERT INTO parents VALUES (1, 'a');
             CREATE TABLE children (
                id INT PRIMARY KEY,
                parent_id INT REFERENCES parents(id) CHECK (parent_id > 0),
                parent_code TEXT REFERENCES parents(code)
             );
             INSERT INTO children VALUES (10, 1, 'a');",
        )
        .unwrap();

    engine
        .execute_sql("ALTER TABLE children RENAME COLUMN parent_id TO p_id;")
        .unwrap();
    let renamed = engine
        .execute_sql("SELECT id, p_id FROM children;")
        .unwrap();
    assert_eq!(
        rows(&renamed[0]),
        &vec![vec![Value::Int(10), Value::Int(1)]]
    );
    assert!(matches!(
        engine.execute_sql("SELECT parent_id FROM children;"),
        Err(SchemaError::ColumnNotFound(_))
    ));

    let schema = engine.get_table("children").unwrap();
    assert!(schema.checks.iter().any(|c| c.column == "p_id"));
    assert!(schema
        .foreign_keys
        .iter()
        .any(|fk| fk.column == "p_id" && fk.ref_table == "parents"));

    // Renamed FK still enforces.
    let err = engine
        .execute_sql("INSERT INTO children VALUES (11, 9, 'a');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    // Renaming the parent's referenced column updates child FK metadata.
    engine
        .execute_sql("ALTER TABLE parents RENAME COLUMN code TO code_name;")
        .unwrap();
    let child_schema = engine.get_table("children").unwrap();
    assert!(child_schema
        .foreign_keys
        .iter()
        .any(|fk| fk.ref_table == "parents" && fk.ref_column == "code_name"));
    let err = engine
        .execute_sql("INSERT INTO children VALUES (12, 1, 'missing');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine
        .execute_sql("INSERT INTO children VALUES (12, 1, 'a');")
        .unwrap();

    // Validation errors.
    assert!(matches!(
        engine.execute_sql("ALTER TABLE children RENAME COLUMN id TO p_id;"),
        Err(SchemaError::DuplicateColumn(_))
    ));
    assert!(matches!(
        engine.execute_sql("ALTER TABLE children RENAME COLUMN missing TO x;"),
        Err(SchemaError::ColumnNotFound(_))
    ));

    // Reopen persistence.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_rename_column").unwrap();
    let schema = reopened.get_table("children").unwrap();
    assert!(schema.column_index("p_id").is_some());
    assert!(schema.column_index("parent_id").is_none());
    let result = reopened
        .execute_sql("SELECT COUNT(*) FROM children;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
}
