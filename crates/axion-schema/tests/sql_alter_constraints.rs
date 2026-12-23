use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{SchemaError, TableEngine, Value};

#[test]
fn alter_table_add_check_validates_existing_and_future_rows() {
    let mut env = SimEnv::new(2611, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_alter_constraints").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE scores (id INT PRIMARY KEY, score INT);
             INSERT INTO scores VALUES (1, 10), (2, 20), (3, -5);",
        )
        .unwrap();
    // Existing violating row rejects adding the constraint atomically.
    let err = engine
        .execute_sql("ALTER TABLE scores ADD CHECK (score >= 0);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert!(engine.get_table("scores").unwrap().checks.is_empty());

    engine.execute_sql("DELETE FROM scores WHERE id = 3;").unwrap();
    engine
        .execute_sql("ALTER TABLE scores ADD CHECK (score >= 0);")
        .unwrap();
    engine
        .execute_sql("ALTER TABLE scores ADD CONSTRAINT under_limit CHECK (score < 100);")
        .unwrap();
    let schema = engine.get_table("scores").unwrap();
    assert_eq!(schema.checks.len(), 2);
    assert!(schema.checks.iter().any(|c| c.name == "under_limit"));

    let err = engine
        .execute_sql("ALTER TABLE scores ADD CONSTRAINT under_limit CHECK (score > 0);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO scores VALUES (4, -1);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    let err = engine
        .execute_sql("INSERT INTO scores VALUES (4, 100);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_alter_constraints").unwrap();
    assert_eq!(reopened.get_table("scores").unwrap().checks.len(), 2);
    let err = reopened
        .execute_sql("UPDATE scores SET score = -2 WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
}

#[test]
fn alter_table_add_foreign_key_validates_existing_and_future_rows() {
    let mut env = SimEnv::new(2612, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_alter_fk").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (id INT PRIMARY KEY);
             INSERT INTO parents VALUES (1), (2);
             CREATE TABLE children (id INT PRIMARY KEY, pid INT);
             INSERT INTO children VALUES (10, 1), (11, 99);",
        )
        .unwrap();

    let err = engine
        .execute_sql(
            "ALTER TABLE children ADD CONSTRAINT children_pid_fk
             FOREIGN KEY (pid) REFERENCES parents(id);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert!(engine.get_table("children").unwrap().foreign_keys.is_empty());

    engine.execute_sql("DELETE FROM children WHERE id = 11;").unwrap();
    engine
        .execute_sql(
            "ALTER TABLE children ADD CONSTRAINT children_pid_fk
             FOREIGN KEY (pid) REFERENCES parents(id);",
        )
        .unwrap();
    let schema = engine.get_table("children").unwrap();
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].name, "children_pid_fk");

    let err = engine
        .execute_sql(
            "ALTER TABLE children ADD CONSTRAINT children_pid_fk
             FOREIGN KEY (pid) REFERENCES parents(id);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO children VALUES (12, 3);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    let err = engine
        .execute_sql("DELETE FROM parents WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_alter_fk").unwrap();
    assert_eq!(reopened.get_table("children").unwrap().foreign_keys.len(), 1);
    let err = reopened
        .execute_sql("INSERT INTO children VALUES (12, 3);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
}

// Ensure the exact existing rows remain queryable after failed ALTERs.
#[test]
fn failed_alter_constraints_leave_data_intact() {
    let mut env = SimEnv::new(2613, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_alter_fk_intact").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE c (id INT PRIMARY KEY, pid INT);
             INSERT INTO c VALUES (1, 2);",
        )
        .unwrap();
    assert!(engine
        .execute_sql("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id);")
        .is_err());
    let rows = engine.execute_sql("SELECT id, pid FROM c;").unwrap();
    match &rows[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, &vec![vec![Value::Int(1), Value::Int(2)]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }
}
