use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_foreign_keys").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE NOT NULL);
             INSERT INTO users VALUES (1, 'a@x'), (2, 'b@x');
             CREATE TABLE orders (
                id INT PRIMARY KEY,
                user_id INT REFERENCES users(id),
                owner_email TEXT,
                FOREIGN KEY (owner_email) REFERENCES users(email)
             );
             INSERT INTO orders VALUES (10, 1, 'a@x'), (11, NULL, NULL);",
        )
        .unwrap();
    engine
}

#[test]
fn foreign_keys_enforced_on_child_writes_and_parent_deletes() {
    let mut env = SimEnv::new(2211, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    let err = engine
        .execute_sql("INSERT INTO orders VALUES (12, 999, NULL);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(err.sqlstate(), "23503");

    let err = engine
        .execute_sql("INSERT INTO orders VALUES (12, 1, 'missing@x');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    engine
        .execute_sql("INSERT INTO orders VALUES (12, 2, 'b@x');")
        .unwrap();

    let err = engine
        .execute_sql("UPDATE orders SET user_id = 3 WHERE id = 10;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    let err = engine
        .execute_sql("UPDATE orders SET owner_email = 'missing@x' WHERE id = 10;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine
        .execute_sql("UPDATE orders SET user_id = 2, owner_email = 'b@x' WHERE id = 10;")
        .unwrap();

    // Deleting a referenced parent row is restricted.
    let err = engine
        .execute_sql("DELETE FROM users WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    // Unreferenced parent rows can be deleted.
    engine
        .execute_sql("DELETE FROM users WHERE id = 1;")
        .unwrap();

    // Updating a referenced unique key is restricted.
    let err = engine
        .execute_sql("UPDATE users SET email = 'new@x' WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    // Remove children, then parent operations succeed.
    engine.execute_sql("DELETE FROM orders WHERE id = 10;").unwrap();
    engine.execute_sql("DELETE FROM orders WHERE id = 12;").unwrap();
    engine.execute_sql("DELETE FROM users WHERE id = 2;").unwrap();
    let left = engine.execute_sql("SELECT COUNT(*) FROM users;").unwrap();
    assert_eq!(rows(&left[0]), &vec![vec![Value::Int(0)]]);
}

#[test]
fn foreign_keys_block_truncate_and_drop_while_referenced() {
    let mut env = SimEnv::new(2212, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    let err = engine.execute_sql("TRUNCATE TABLE users;").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    let err = engine.execute_sql("DROP TABLE users;").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    engine.execute_sql("TRUNCATE TABLE orders;").unwrap();
    engine.execute_sql("TRUNCATE TABLE users;").unwrap();
    // Still cannot drop a referenced parent even when both are empty.
    let err = engine.execute_sql("DROP TABLE users;").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine.execute_sql("DROP TABLE orders;").unwrap();
    engine.execute_sql("DROP TABLE users;").unwrap();
}

#[test]
fn foreign_key_definition_errors_and_reopen_persistence() {
    let mut env = SimEnv::new(2213, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_fk_errors").unwrap();
    engine
        .execute_sql("CREATE TABLE p (id INT PRIMARY KEY, code TEXT NOT NULL);")
        .unwrap();

    for sql in [
        "CREATE TABLE c1 (id INT PRIMARY KEY, pid INT REFERENCES missing(id));",
        "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT REFERENCES p(missing));",
        "CREATE TABLE c3 (id INT PRIMARY KEY, code TEXT REFERENCES p(code));",
        "CREATE TABLE c4 (id INT PRIMARY KEY, code INT REFERENCES p(code));",
        "CREATE TABLE c5 (id INT PRIMARY KEY, pid INT REFERENCES c5(id));",
        "CREATE TABLE c6 (id INT PRIMARY KEY, pid INT NOT NULL REFERENCES p(id) ON DELETE SET NULL);",
        "CREATE TABLE c7 (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE BANANA);",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::ParseError(_)
                    | SchemaError::TableNotFound(_)
                    | SchemaError::ColumnNotFound(_)
            ),
            "sql: {sql}, err: {err:?}"
        );
    }

    engine
        .execute_sql(
            "CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES p(id));
             INSERT INTO p VALUES (1, 'x');
             INSERT INTO child VALUES (1, 1);",
        )
        .unwrap();
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_fk_errors").unwrap();
    let schema = reopened.get_table("child").unwrap();
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].ref_table, "p");
    let err = reopened
        .execute_sql("INSERT INTO child VALUES (2, 99);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    let ok = reopened
        .execute_sql("SELECT COUNT(*) FROM child;")
        .unwrap();
    assert_eq!(rows(&ok[0]), &vec![vec![Value::Int(1)]]);
}

#[test]
fn on_delete_cascade_and_set_null_apply_recursively() {
    let mut env = SimEnv::new(2214, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_fk_actions").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parent (id INT PRIMARY KEY, name TEXT);
             INSERT INTO parent VALUES (1, 'one'), (2, 'two');
             CREATE TABLE child_cascade (
                id INT PRIMARY KEY,
                pid INT REFERENCES parent(id) ON DELETE CASCADE
             );
             INSERT INTO child_cascade VALUES (10, 1), (11, 2);
             CREATE TABLE grandchild (
                id INT PRIMARY KEY,
                cid INT REFERENCES child_cascade(id) ON DELETE CASCADE
             );
             INSERT INTO grandchild VALUES (20, 10), (21, 11);
             CREATE TABLE child_set_null (
                id INT PRIMARY KEY,
                pid INT REFERENCES parent(id) ON DELETE SET NULL
             );
             INSERT INTO child_set_null VALUES (30, 1), (31, 2);",
        )
        .unwrap();

    engine.execute_sql("DELETE FROM parent WHERE id = 1;").unwrap();
    let parents = engine.execute_sql("SELECT id FROM parent ORDER BY id;").unwrap();
    assert_eq!(rows(&parents[0]), &vec![vec![Value::Int(2)]]);
    let cascaded = engine
        .execute_sql("SELECT id FROM child_cascade ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&cascaded[0]), &vec![vec![Value::Int(11)]]);
    let grandchildren = engine
        .execute_sql("SELECT id FROM grandchild ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&grandchildren[0]), &vec![vec![Value::Int(21)]]);
    let set_null = engine
        .execute_sql("SELECT id, pid FROM child_set_null ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&set_null[0]),
        &vec![
            vec![Value::Int(30), Value::Null],
            vec![Value::Int(31), Value::Int(2)],
        ]
    );

    // Schema definitions survive reopen and cascades still work.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_fk_actions").unwrap();
    reopened.execute_sql("DELETE FROM parent WHERE id = 2;").unwrap();
    let all = reopened
        .execute_sql("SELECT COUNT(*) FROM child_cascade;")
        .unwrap();
    assert_eq!(rows(&all[0]), &vec![vec![Value::Int(0)]]);
    let all_gc = reopened
        .execute_sql("SELECT COUNT(*) FROM grandchild;")
        .unwrap();
    assert_eq!(rows(&all_gc[0]), &vec![vec![Value::Int(0)]]);
    let set_null = reopened
        .execute_sql("SELECT id, pid FROM child_set_null ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&set_null[0]),
        &vec![
            vec![Value::Int(30), Value::Null],
            vec![Value::Int(31), Value::Null],
        ]
    );
}
