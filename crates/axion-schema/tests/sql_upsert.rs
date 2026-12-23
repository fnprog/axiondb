use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, RowFilter, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(3111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_upsert").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, email TEXT UNIQUE NOT NULL, qty INT CHECK (qty >= 0));
             INSERT INTO items VALUES (1, 'a@x', 10), (2, 'b@x', 20);",
        )
        .unwrap();
    engine
}

#[test]
fn on_conflict_do_nothing_and_do_update_by_pk_and_unique() {
    let mut engine = seeded_engine();

    let result = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'ignored@x', 99), (3, 'c@x', 30)
             ON CONFLICT DO NOTHING;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Command { tag } => assert_eq!(tag, "INSERT 0 1"),
        other => panic!("unexpected result: {other:?}"),
    }
    let all = engine
        .execute_sql("SELECT id, email, qty FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![Value::Int(1), Value::Text("a@x".into()), Value::Int(10)],
            vec![Value::Int(2), Value::Text("b@x".into()), Value::Int(20)],
            vec![Value::Int(3), Value::Text("c@x".into()), Value::Int(30)],
        ]
    );

    // Update by primary key target.
    engine
        .execute_sql(
            "INSERT INTO items VALUES (2, 'new@x', 99)
             ON CONFLICT (id) DO UPDATE SET qty = 77;",
        )
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id, email, qty FROM items WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&updated[0]),
        &vec![vec![Value::Int(2), Value::Text("b@x".into()), Value::Int(77)]]
    );

    // Update by unique email target (incoming id differs but email conflicts).
    engine
        .execute_sql(
            "INSERT INTO items VALUES (99, 'c@x', 1)
             ON CONFLICT (email) DO UPDATE SET qty = 55;",
        )
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id, qty FROM items WHERE email = 'c@x';")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Int(3), Value::Int(55)]]);

    // Default target uses primary key.
    engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'x@x', 0)
             ON CONFLICT DO UPDATE SET qty = 5;",
        )
        .unwrap();
    let updated = engine
        .execute_sql("SELECT qty FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Int(5)]]);

    // INSERT ... SELECT with ON CONFLICT.
    engine
        .execute_sql(
            "INSERT INTO items SELECT id, email, qty FROM items WHERE id = 1
             ON CONFLICT (id) DO UPDATE SET qty = 6;",
        )
        .unwrap();
    let updated = engine
        .execute_sql("SELECT qty FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Int(6)]]);
}

#[test]
fn on_conflict_validation_errors_and_rls() {
    let mut engine = seeded_engine();

    // Update violating CHECK constraint propagates.
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'x@x', 0)
             ON CONFLICT (id) DO UPDATE SET qty = -1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));

    // Non-unique target is rejected.
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'x@x', 0)
             ON CONFLICT (qty) DO UPDATE SET qty = 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // Unknown target column.
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'x@x', 0)
             ON CONFLICT (missing) DO UPDATE SET qty = 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));

    // Malformed ON CONFLICT syntax.
    let err = engine
        .execute_sql("INSERT INTO items VALUES (1, 'x@x', 0) ON CONFLICT DO;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // RLS validation applies to the updated row.
    let filters = vec![RowFilter {
        table: "items".to_string(),
        column: "email".to_string(),
        value: Value::Text("a@x".to_string()),
    }];
    let err = engine
        .execute_sql_with_row_filters(
            "INSERT INTO items VALUES (1, 'x@x', 0)
             ON CONFLICT (id) DO UPDATE SET email = 'other@x';",
            &filters,
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::PermissionDenied(_)));
}
