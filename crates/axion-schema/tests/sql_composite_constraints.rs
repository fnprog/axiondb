use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn composite_unique_enforces_semantics_and_null_skips() {
    let mut env = SimEnv::new(3211, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_unique").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b));
             INSERT INTO items VALUES
                (1, 1, 1), (2, 1, 2),
                (3, NULL, 1), (4, NULL, 1),
                (5, 1, NULL), (6, 1, NULL);",
        )
        .unwrap();

    let schema = engine.get_table("items").unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|idx| idx.name == "__uniq_items_a_b")
        .unwrap();
    assert!(idx.unique);
    assert_eq!(idx.column_idx, 1);
    assert_eq!(idx.extra_column_indices, vec![2]);

    let err = engine
        .execute_sql("INSERT INTO items VALUES (7, 1, 2);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));
    assert_eq!(err.sqlstate(), "23505");

    let err = engine
        .execute_sql("UPDATE items SET b = 1 WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));

    // A row with NULL in either column does not participate in uniqueness.
    let err = engine
        .execute_sql("UPDATE items SET a = 1, b = 1 WHERE id = 3;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));

    engine
        .execute_sql("UPDATE items SET a = 2, b = 2 WHERE id = 2;")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (7, 1, 2);")
        .unwrap();

    // Reopen preserves the composite index and its enforcement.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_composite_unique").unwrap();
    let schema = reopened.get_table("items").unwrap();
    assert!(schema
        .indexes
        .iter()
        .any(|idx| idx.name == "__uniq_items_a_b"
            && idx.column_idx == 1
            && idx.extra_column_indices == vec![2]));
    let err = reopened
        .execute_sql("INSERT INTO items VALUES (8, 1, 2);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));

    // Dropping the composite index removes the uniqueness constraint.
    reopened
        .execute_sql("DROP INDEX __uniq_items_a_b;")
        .unwrap();
    reopened
        .execute_sql("INSERT INTO items VALUES (8, 1, 2);")
        .unwrap();
    let count = reopened
        .execute_sql("SELECT COUNT(*) FROM items WHERE a = 1 AND b = 2;")
        .unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(2)]]);
}

#[test]
fn composite_unique_validation_rejects_duplicate_and_unknown_columns() {
    let mut env = SimEnv::new(3212, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_unique_errs").unwrap();

    for sql in [
        "CREATE TABLE bad1 (id INT PRIMARY KEY, a INT, UNIQUE (a, a));",
        "CREATE TABLE bad2 (id INT PRIMARY KEY, a INT, UNIQUE (missing, a));",
        "CREATE TABLE bad3 (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b), UNIQUE (b, a));",
        "CREATE TABLE bad4 (id INT PRIMARY KEY, a INT UNIQUE, UNIQUE (a));",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::ParseError(_) | SchemaError::ColumnNotFound(_)
            ),
            "sql: {sql}, err: {err:?}"
        );
    }
    assert!(engine.get_table("bad1").is_err());
    assert!(engine.get_table("bad2").is_err());
    assert!(engine.get_table("bad3").is_err());
    assert!(engine.get_table("bad4").is_err());

    // Different orderings of different column sets are fine.
    engine
        .execute_sql(
            "CREATE TABLE ok (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b));
             INSERT INTO ok VALUES (1, 1, 2);
             DROP TABLE ok;
             CREATE TABLE ok (id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b));
             INSERT INTO ok VALUES (1, 1, 2), (2, 2, 1);",
        )
        .unwrap();
}

#[test]
fn composite_foreign_key_enforced_on_insert_update_delete_and_update_parent() {
    let mut env = SimEnv::new(3213, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_fk").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (
                id INT PRIMARY KEY,
                a INT NOT NULL,
                b INT NOT NULL,
                UNIQUE (a, b)
             );
             INSERT INTO parents VALUES (1, 10, 20), (2, 10, 30);
             CREATE TABLE children (
                id INT PRIMARY KEY,
                a INT,
                b INT,
                FOREIGN KEY (a, b) REFERENCES parents(a, b) ON DELETE NO ACTION
             );
             INSERT INTO children VALUES
                (100, 10, 20),
                (101, NULL, 20),
                (102, 10, NULL),
                (103, NULL, NULL);",
        )
        .unwrap();

    let schema = engine.get_table("children").unwrap();
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].column, "a");
    assert_eq!(schema.foreign_keys[0].extra_columns, vec!["b"]);
    assert_eq!(schema.foreign_keys[0].ref_column, "a");
    assert_eq!(schema.foreign_keys[0].extra_ref_columns, vec!["b"]);

    let err = engine
        .execute_sql("INSERT INTO children VALUES (104, 10, 99);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(err.sqlstate(), "23503");

    // Any NULL in the child tuple skips the FK check.
    engine
        .execute_sql("INSERT INTO children VALUES (104, NULL, 99), (105, 99, NULL);")
        .unwrap();

    let err = engine
        .execute_sql("UPDATE children SET b = 99 WHERE id = 100;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine
        .execute_sql("UPDATE children SET b = 30 WHERE id = 100;")
        .unwrap();

    // Parent key update is restricted while referenced.
    let err = engine
        .execute_sql("UPDATE parents SET a = 11 WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    // Updating an unreferenced parent key is allowed.
    engine
        .execute_sql("UPDATE parents SET a = 11 WHERE id = 1;")
        .unwrap();

    // Parent delete is restricted while referenced.
    let err = engine
        .execute_sql("DELETE FROM parents WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    // Parent row with only NULL-skipping children can be deleted.
    engine
        .execute_sql("DELETE FROM parents WHERE id = 1;")
        .unwrap();

    // Reopen preserves composite FK metadata and enforcement.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_composite_fk").unwrap();
    let schema = reopened.get_table("children").unwrap();
    assert_eq!(schema.foreign_keys[0].extra_columns, vec!["b"]);
    let err = reopened
        .execute_sql("INSERT INTO children VALUES (106, 10, 20);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    reopened
        .execute_sql("DELETE FROM children WHERE id = 100;")
        .unwrap();
    reopened
        .execute_sql("DELETE FROM parents WHERE id = 2;")
        .unwrap();
}

#[test]
fn composite_foreign_key_validation_and_alter_add() {
    let mut env = SimEnv::new(3214, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_fk_errors").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (
                id INT PRIMARY KEY,
                a INT,
                b INT,
                c INT,
                UNIQUE (a, b)
             );
             CREATE TABLE p_nonunique (id INT PRIMARY KEY, x INT, y INT);
             INSERT INTO p VALUES (1, 10, 20, 30);",
        )
        .unwrap();

    for sql in [
        "CREATE TABLE c1 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p(a));",
        "CREATE TABLE c2 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, a) REFERENCES p(a, b));",
        "CREATE TABLE c3 (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES p(a));",
        "CREATE TABLE c4 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p(id, c));",
        "CREATE TABLE c5 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p(a, missing));",
        "CREATE TABLE c6 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (missing, b) REFERENCES p(a, b));",
        "CREATE TABLE c7 (id INT PRIMARY KEY, a TEXT, b INT, FOREIGN KEY (a, b) REFERENCES p(a, b));",
        "CREATE TABLE c8 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p(a, a));",
        "CREATE TABLE c9 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p_nonunique(x, y));",
        "CREATE TABLE c10 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES missing(a, b));",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::ParseError(_)
                    | SchemaError::ColumnNotFound(_)
                    | SchemaError::TableNotFound(_)
            ),
            "sql: {sql}, err: {err:?}"
        );
    }

    engine
        .execute_sql(
            "CREATE TABLE child (id INT PRIMARY KEY, a INT, b INT);
             INSERT INTO child VALUES (1, 10, 20), (2, 10, 99);",
        )
        .unwrap();
    let err = engine
        .execute_sql(
            "ALTER TABLE child ADD CONSTRAINT child_ab_fk
             FOREIGN KEY (a, b) REFERENCES p(a, b);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    engine
        .execute_sql("DELETE FROM child WHERE id = 2;")
        .unwrap();
    engine
        .execute_sql(
            "ALTER TABLE child ADD CONSTRAINT child_ab_fk
             FOREIGN KEY (a, b) REFERENCES p(a, b) ON DELETE RESTRICT;",
        )
        .unwrap();
    let err = engine
        .execute_sql("INSERT INTO child VALUES (3, 10, 99);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    // Reopening after ALTER preserves the composite FK.
    drop(engine);
    let reopened = TableEngine::open(&mut env, "sql_composite_fk_errors").unwrap();
    let schema = reopened.get_table("child").unwrap();
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].extra_columns, vec!["b"]);
    assert_eq!(schema.foreign_keys[0].extra_ref_columns, vec!["b"]);
}

#[test]
fn composite_constraints_actions_truncate_drop_and_column_ddl() {
    let mut env = SimEnv::new(3215, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_fk_actions").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (
                id INT PRIMARY KEY,
                a INT NOT NULL,
                b INT NOT NULL,
                UNIQUE (a, b)
             );
             INSERT INTO p VALUES (1, 10, 20), (2, 11, 21);
             CREATE TABLE c_cascade (
                id INT PRIMARY KEY,
                a INT,
                b INT,
                FOREIGN KEY (a, b) REFERENCES p(a, b) ON DELETE CASCADE
             );
             CREATE TABLE c_set_null (
                id INT PRIMARY KEY,
                a INT,
                b INT,
                FOREIGN KEY (a, b) REFERENCES p(a, b) ON DELETE SET NULL
             );
             CREATE TABLE c_restrict (
                id INT PRIMARY KEY,
                a INT,
                b INT,
                FOREIGN KEY (a, b) REFERENCES p(a, b)
             );
             INSERT INTO c_cascade VALUES (100, 10, 20), (101, 11, 21);
             INSERT INTO c_set_null VALUES (200, 10, 20), (201, 11, 21);
             INSERT INTO c_restrict VALUES (300, 11, 21);",
        )
        .unwrap();

    engine
        .execute_sql("DELETE FROM p WHERE id = 1;")
        .unwrap();
    let cascade = engine
        .execute_sql("SELECT id FROM c_cascade ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&cascade[0]), &vec![vec![Value::Int(101)]]);
    let set_null = engine
        .execute_sql("SELECT id, a, b FROM c_set_null ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&set_null[0]),
        &vec![
            vec![Value::Int(200), Value::Null, Value::Null],
            vec![Value::Int(201), Value::Int(11), Value::Int(21)],
        ]
    );

    // Truncate parent is blocked while a child row references it.
    let err = engine.execute_sql("TRUNCATE TABLE p;").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    // Drop parent is blocked while any FK references it.
    let err = engine.execute_sql("DROP TABLE p;").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    // Composite FK columns cannot be dropped individually.
    let err = engine
        .execute_sql("ALTER TABLE c_cascade DROP COLUMN b;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    // Parent column referenced by composite FK cannot be dropped.
    let err = engine
        .execute_sql("ALTER TABLE p DROP COLUMN b;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // Renaming parent and child FK columns keeps enforcement working.
    engine
        .execute_sql("ALTER TABLE p RENAME COLUMN b TO bb;")
        .unwrap();
    engine
        .execute_sql("ALTER TABLE c_cascade RENAME COLUMN b TO bb;")
        .unwrap();
    let err = engine
        .execute_sql("INSERT INTO c_cascade VALUES (102, 11, 99);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    engine
        .execute_sql(
            "TRUNCATE TABLE c_cascade;
             TRUNCATE TABLE c_set_null;
             TRUNCATE TABLE c_restrict;
             TRUNCATE TABLE p;",
        )
        .unwrap();
    engine.execute_sql("DROP TABLE c_cascade;").unwrap();
    engine.execute_sql("DROP TABLE c_set_null;").unwrap();
    engine.execute_sql("DROP TABLE c_restrict;").unwrap();
    engine.execute_sql("DROP TABLE p;").unwrap();
}

#[test]
fn composite_unique_tracks_column_index_shifts_and_column_drop() {
    let mut env = SimEnv::new(3216, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_composite_unique_columns").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (
                id INT PRIMARY KEY,
                extra TEXT,
                a INT,
                b INT,
                UNIQUE (a, b)
             );
             INSERT INTO t VALUES (1, 'x', 10, 20), (2, 'y', 10, 21);",
        )
        .unwrap();

    engine
        .execute_sql("ALTER TABLE t DROP COLUMN extra;")
        .unwrap();
    let schema = engine.get_table("t").unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|idx| idx.name == "__uniq_t_a_b")
        .unwrap();
    assert_eq!(idx.column_idx, 1);
    assert_eq!(idx.extra_column_indices, vec![2]);
    let err = engine
        .execute_sql("INSERT INTO t VALUES (3, 10, 20);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));

    // Dropping one of the indexed columns drops the whole composite index.
    engine.execute_sql("ALTER TABLE t DROP COLUMN b;").unwrap();
    let schema = engine.get_table("t").unwrap();
    assert!(schema.indexes.iter().all(|idx| idx.name != "__uniq_t_a_b"));
    engine
        .execute_sql("INSERT INTO t VALUES (3, 10);")
        .unwrap();
}
