use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn check_constraints_enforced_on_insert_update_and_reopen() {
    let mut env = SimEnv::new(2111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_checks").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE accounts (
                id INT PRIMARY KEY,
                balance INT CHECK (balance >= 0),
                status TEXT CHECK (status != 'deleted'),
                CHECK (age >= 18),
                age INT
            );
             INSERT INTO accounts VALUES (1, 100, 'active', 30), (2, NULL, 'active', 18);",
        )
        .unwrap();

    // NULL cell passes nullable CHECK constraints.
    let ok = engine
        .execute_sql("SELECT id, balance FROM accounts ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&ok[0]).len(), 2);

    let err = engine
        .execute_sql("INSERT INTO accounts VALUES (3, -1, 'active', 20);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(err.sqlstate(), "23514");

    let err = engine
        .execute_sql("INSERT INTO accounts VALUES (3, 10, 'deleted', 20);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));

    let err = engine
        .execute_sql("INSERT INTO accounts VALUES (3, 10, 'active', 17);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));

    let err = engine
        .execute_sql("UPDATE accounts SET balance = -5 WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    let err = engine
        .execute_sql("UPDATE accounts SET status = 'deleted' WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));

    // Valid inserts/updates continue to work.
    engine
        .execute_sql("UPDATE accounts SET balance = 0, status = 'closed' WHERE id = 1;")
        .unwrap();
    engine
        .execute_sql("INSERT INTO accounts VALUES (3, 50, 'active', 21);")
        .unwrap();

    // Reopen keeps constraints and data.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_checks").unwrap();
    let schema = reopened.get_table("accounts").unwrap();
    assert_eq!(schema.checks.len(), 3);
    let err = reopened
        .execute_sql("INSERT INTO accounts VALUES (4, 1, 'active', 10);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    let ok = reopened
        .execute_sql("SELECT COUNT(*) FROM accounts;")
        .unwrap();
    assert_eq!(rows(&ok[0]), &vec![vec![Value::Int(3)]]);
}

#[test]
fn check_constraint_definition_errors_are_rejected() {
    let mut env = SimEnv::new(2112, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_checks_err").unwrap();
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT CHECK (v > NULL));"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT CHECK (missing > 0));"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT CHECK (v > 'x'));"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT CHECK (v > 0));"),
        Ok(_)
    ));
    // Duplicate column-level and table-level CHECK names are generated uniquely.
    engine
        .execute_sql("CREATE TABLE t2 (id INT PRIMARY KEY, v INT CHECK (v > 0));")
        .unwrap();
    let t2 = engine.get_table("t2").unwrap();
    assert_eq!(t2.checks.len(), 1);
    assert_eq!(t2.checks[0].column, "v");
}
