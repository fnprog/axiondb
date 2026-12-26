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
#[test]
fn on_conflict_do_update_expressions_and_excluded_references() {
    let mut env = SimEnv::new(3120, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_upsert_expr").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                qty INT CHECK (qty >= 0)
             );
             INSERT INTO items VALUES (1, 'a@x', 10), (2, 'b@x', 20);",
        )
        .unwrap();

    // excluded.<col>, target table qualifier, arithmetic, CAST/COALESCE/CASE.
    engine
        .execute_sql(
            "INSERT INTO items (id, email, qty) VALUES (1, 'new@x', 5)
             ON CONFLICT (id) DO UPDATE SET
                qty = excluded.qty + items.qty,
                email = CONCAT(UPPER(excluded.email), '-', CAST(qty AS TEXT));",
        )
        .unwrap();
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, email, qty FROM items WHERE id = 1;")
            .unwrap()[0]),
        &vec![vec![
            Value::Int(1),
            Value::Text("NEW@X-10".into()),
            Value::Int(15),
        ]]
    );

    // CASE/COALESCE expressions and updates via a unique column target.
    engine
        .execute_sql(
            "INSERT INTO items (id, email, qty) VALUES (2, 'ignored@x', 7)
             ON CONFLICT (id) DO UPDATE SET
                qty = CASE WHEN excluded.qty IS NULL THEN qty ELSE excluded.qty + qty END,
                email = COALESCE(email, excluded.email);
             INSERT INTO items (id, email, qty) VALUES (99, 'b@x', 3)
             ON CONFLICT (email) DO UPDATE SET
                qty = items.qty + excluded.qty;",
        )
        .unwrap();
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, email, qty FROM items ORDER BY id;")
            .unwrap()[0]),
        &vec![
            vec![Value::Int(1), Value::Text("NEW@X-10".into()), Value::Int(15)],
            vec![Value::Int(2), Value::Text("b@x".into()), Value::Int(30)],
        ]
    );

    // All SET expressions observe the pre-update target row snapshot.
    engine
        .execute_sql(
            "INSERT INTO items VALUES (2, 'ignored@x', 1)
             ON CONFLICT (id) DO UPDATE SET qty = qty + 1, email = CONCAT('q', CAST(qty AS TEXT));",
        )
        .unwrap();
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT email, qty FROM items WHERE id = 2;")
            .unwrap()[0]),
        &vec![vec![Value::Text("q30".into()), Value::Int(31)]]
    );

    // A target column literally named `excluded` does not shadow the pseudo-row.
    engine
        .execute_sql(
            "CREATE TABLE coll (id INT PRIMARY KEY, excluded INT, tag TEXT);
             INSERT INTO coll VALUES (1, 10, 'x');
             INSERT INTO coll VALUES (1, 5, 'y')
             ON CONFLICT (id) DO UPDATE SET
                excluded = excluded + excluded.excluded,
                tag = UPPER(excluded.tag);",
        )
        .unwrap();
    assert_eq!(
        rows(&engine.execute_sql("SELECT id, excluded, tag FROM coll;").unwrap()[0]),
        &vec![vec![
            Value::Int(1),
            Value::Int(15),
            Value::Text("Y".into())
        ]]
    );

    // Errors stay fail-closed.
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'z@x', 1)
             ON CONFLICT (id) DO UPDATE SET qty = excluded.missing + 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'z@x', 1)
             ON CONFLICT (id) DO UPDATE SET qty = COUNT(*);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'z@x', 1)
             ON CONFLICT (id) DO UPDATE SET qty = excluded.qty - 100;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT qty FROM items WHERE id = 1;")
            .unwrap()[0]),
        &vec![vec![Value::Int(15)]]
    );
}

#[test]
fn on_conflict_expressions_preserve_triggers_history_cdc_indexes_rls_txn() {
    let mut env = SimEnv::new(3121, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_upsert_invariants").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                qty INT NOT NULL CHECK (qty >= 0),
                tag TEXT NOT NULL,
                doubled INT GENERATED ALWAYS AS (qty * 2) STORED,
                WITH SYSTEM_TIME
             );
             CREATE INDEX idx_items_qty ON items (qty);
             CREATE TABLE audit (id INT PRIMARY KEY, old_qty INT NOT NULL, new_qty INT NOT NULL);
             CREATE TRIGGER audit_items AFTER UPDATE ON items FOR EACH ROW
                EXECUTE 'INSERT INTO audit (id, old_qty, new_qty)
                         VALUES (:NEW.id, :OLD.qty, :NEW.qty)';
             INSERT INTO items (id, qty, tag) VALUES (1, 5, 'a');",
        )
        .unwrap();

    let cursor = engine.cdc_current_cursor().unwrap();
    engine
        .execute_sql(
            "INSERT INTO items (id, qty, tag) VALUES (1, 3, 'b')
             ON CONFLICT (id) DO UPDATE SET
                qty = items.qty + excluded.qty,
                tag = UPPER(excluded.tag);",
        )
        .unwrap();
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, qty, tag, doubled FROM items WHERE id = 1;")
            .unwrap()[0]),
        &vec![vec![
            Value::Int(1),
            Value::Int(8),
            Value::Text("B".into()),
            Value::Int(16)
        ]]
    );
    assert_eq!(
        rows(&engine.execute_sql("SELECT id, old_qty, new_qty FROM audit;").unwrap()[0]),
        &vec![vec![Value::Int(1), Value::Int(5), Value::Int(8)]]
    );
    engine.execute_sql("DROP TRIGGER audit_items;").unwrap();
    let events = engine
        .changes_since(Some("items"), Some(cursor), None)
        .unwrap()
        .events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].old_row.as_ref().unwrap()[1], Value::Int(5));
    assert_eq!(events[0].new_row.as_ref().unwrap()[1], Value::Int(8));
    let history = engine.row_history("items", &Value::Int(1)).unwrap();
    assert_eq!(
        history.last().unwrap().row,
        vec![
            Value::Int(1),
            Value::Int(8),
            Value::Text("B".into()),
            Value::Int(16)
        ]
    );
    assert_eq!(
        rows(&engine.execute_sql("SELECT id FROM items WHERE qty = 8;").unwrap()[0]),
        &vec![vec![Value::Int(1)]]
    );

    let filters = vec![RowFilter {
        table: "items".to_string(),
        column: "tag".to_string(),
        value: Value::Text("B".to_string()),
    }];
    let denied = engine
        .execute_sql_with_row_filters(
            "INSERT INTO items (id, qty, tag) VALUES (1, 1, 'C')
             ON CONFLICT (id) DO UPDATE SET tag = excluded.tag;",
            &filters,
        )
        .unwrap_err();
    assert!(matches!(denied, SchemaError::PermissionDenied(_)));

    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql(
            "INSERT INTO items (id, qty, tag) VALUES (1, 100, 'T')
             ON CONFLICT (id) DO UPDATE SET qty = excluded.qty;",
        )
        .unwrap();
    engine.execute_sql("ROLLBACK;").unwrap();
    assert_eq!(
        rows(&engine.execute_sql("SELECT qty FROM items WHERE id = 1;").unwrap()[0]),
        &vec![vec![Value::Int(8)]]
    );
    assert_eq!(
        rows(&engine.execute_sql("SELECT id FROM items WHERE qty = 100;").unwrap()[0]),
        &Vec::<Vec<Value>>::new()
    );

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_upsert_invariants").unwrap();
    reopened
        .execute_sql(
            "INSERT INTO items (id, qty, tag) VALUES (1, 2, 'r')
             ON CONFLICT (id) DO UPDATE SET qty = excluded.qty;",
        )
        .unwrap();
    assert_eq!(
        rows(&reopened.execute_sql("SELECT qty, tag FROM items WHERE id = 1;").unwrap()[0]),
        &vec![vec![Value::Int(2), Value::Text("B".into())]]
    );
}

