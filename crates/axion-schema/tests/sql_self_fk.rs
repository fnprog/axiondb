use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let result = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&result[0]).clone()
}

fn int(v: i64) -> Value {
    Value::Int(v)
}

#[test]
fn self_referential_foreign_key_ddl_validation_and_alter() {
    let mut env = SimEnv::new(9501, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "self_fk_ddl").unwrap();
    // Valid: references own PRIMARY KEY / UNIQUE column.
    engine
        .execute_sql(
            "CREATE TABLE tree (id INT PRIMARY KEY, code TEXT UNIQUE, parent_id INT REFERENCES tree(id));
             CREATE TABLE tree2 (id INT PRIMARY KEY, parent_id INT REFERENCES tree2(id) ON DELETE CASCADE);
             CREATE TABLE t3 (id INT PRIMARY KEY, parent_id INT, UNIQUE (id, parent_id));",
        )
        .unwrap();

    for sql in [
        "CREATE TABLE bad2 (id INT PRIMARY KEY, code INT, parent_id INT REFERENCES bad2(code));",
        "CREATE TABLE bad3 (id INT PRIMARY KEY, parent_id TEXT REFERENCES bad3(id));",
        "CREATE TABLE bad4 (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES bad4(id) ON DELETE SET NULL);",
        "CREATE TABLE bad5 (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES bad5(id) ON UPDATE SET NULL);",
        "CREATE TABLE bad6 (id INT PRIMARY KEY, parent_id INT REFERENCES nope(id));",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::ParseError(_) | SchemaError::TableNotFound(_)
            ),
            "{sql}: {err:?}"
        );
    }
    engine
        .execute_sql("CREATE TABLE ok_self (id INT PRIMARY KEY, parent_id INT REFERENCES ok_self(id));")
        .unwrap();

    // ALTER TABLE ADD self-referential FK validates existing rows.
    engine
        .execute_sql(
            "CREATE TABLE emp (id INT PRIMARY KEY, manager_id INT);
             INSERT INTO emp VALUES (1, NULL), (2, 1);",
        )
        .unwrap();
    engine
        .execute_sql(
            "ALTER TABLE emp ADD CONSTRAINT emp_mgr FOREIGN KEY (manager_id) REFERENCES emp(id) ON DELETE SET NULL;",
        )
        .unwrap();
    engine.execute_sql("DELETE FROM emp WHERE id = 1;").unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, manager_id FROM emp ORDER BY id;"),
        vec![vec![int(2), Value::Null]]
    );

    // Adding an FK that existing rows violate is atomic.
    engine
        .execute_sql("CREATE TABLE emp_bad (id INT PRIMARY KEY, manager_id INT); INSERT INTO emp_bad VALUES (1, NULL), (2, 99);")
        .unwrap();
    let err = engine
        .execute_sql("ALTER TABLE emp_bad ADD FOREIGN KEY (manager_id) REFERENCES emp_bad(id);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM emp_bad;"),
        vec![vec![int(2)]]
    );
}

#[test]
fn self_referential_inserts_updates_and_batch_cycles() {
    let mut env = SimEnv::new(9502, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "self_fk_dml").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE tree (id INT PRIMARY KEY, parent_id INT REFERENCES tree(id));",
        )
        .unwrap();
    // Single self-referencing row accepts itself.
    engine.execute_sql("INSERT INTO tree VALUES (1, 1);").unwrap();
    // Batch parent+child and cycle accepted atomically.
    engine
        .execute_sql("INSERT INTO tree VALUES (2, NULL), (3, 2);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO tree VALUES (4, 5), (5, 4);")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM tree ORDER BY id;"),
        vec![
            vec![int(1), int(1)],
            vec![int(2), Value::Null],
            vec![int(3), int(2)],
            vec![int(4), int(5)],
            vec![int(5), int(4)],
        ]
    );
    // Missing parent rejected and insert batch rolled back atomically.
    let err = engine
        .execute_sql("INSERT INTO tree VALUES (6, 2), (7, 999);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM tree WHERE id = 6;"),
        vec![vec![int(0)]]
    );
    // Update to missing parent rejected; update to NULL/valid parent works.
    let err = engine
        .execute_sql("UPDATE tree SET parent_id = 999 WHERE id = 3;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine
        .execute_sql("UPDATE tree SET parent_id = parent_id + 0 WHERE id = 3;")
        .unwrap();
    engine
        .execute_sql("UPDATE tree SET parent_id = NULL WHERE id = 3;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT parent_id FROM tree WHERE id = 3;"),
        vec![vec![Value::Null]]
    );
    // Updating an unreferenced leaf id succeeds; updating a referenced key
    // under default RESTRICT fails and leaves the cycle intact.
    engine.execute_sql("UPDATE tree SET id = 103 WHERE id = 3;").unwrap();
    let err = engine
        .execute_sql("UPDATE tree SET id = id + 100 WHERE id IN (4, 5);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM tree WHERE id IN (4, 5) ORDER BY id;"),
        vec![vec![int(4), int(5)], vec![int(5), int(4)]]
    );
}

#[test]
fn self_referential_on_delete_restrict_cascade_set_null_and_cycles() {
    let mut env = SimEnv::new(9503, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "self_fk_delete").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE nodes_restrict (id INT PRIMARY KEY, parent_id INT REFERENCES nodes_restrict(id));
             INSERT INTO nodes_restrict VALUES (1, NULL), (2, 1);",
        )
        .unwrap();
    let err = engine
        .execute_sql("DELETE FROM nodes_restrict WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    // Deleting a leaf is allowed.
    engine
        .execute_sql("DELETE FROM nodes_restrict WHERE id = 2;")
        .unwrap();
    engine
        .execute_sql("DELETE FROM nodes_restrict WHERE id = 1;")
        .unwrap();

    engine
        .execute_sql(
            "CREATE TABLE nodes_cascade (id INT PRIMARY KEY, parent_id INT REFERENCES nodes_cascade(id) ON DELETE CASCADE);
             INSERT INTO nodes_cascade VALUES
                (1, NULL), (2, 1), (3, 2), (4, 3), (10, NULL), (11, 10);",
        )
        .unwrap();
    engine
        .execute_sql("DELETE FROM nodes_cascade WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id FROM nodes_cascade ORDER BY id;"),
        vec![vec![int(10)], vec![int(11)]]
    );
    // Self-cycle deletion terminates and removes the whole component.
    engine
        .execute_sql(
            "INSERT INTO nodes_cascade VALUES (20, 21), (21, 22), (22, 20);",
        )
        .unwrap();
    engine
        .execute_sql("DELETE FROM nodes_cascade WHERE id = 20;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id FROM nodes_cascade ORDER BY id;"),
        vec![vec![int(10)], vec![int(11)]]
    );

    engine
        .execute_sql(
            "CREATE TABLE nodes_null (id INT PRIMARY KEY, parent_id INT REFERENCES nodes_null(id) ON DELETE SET NULL);
             INSERT INTO nodes_null VALUES
                (1, NULL), (2, 1), (3, 2), (4, 1);",
        )
        .unwrap();
    engine
        .execute_sql("DELETE FROM nodes_null WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM nodes_null ORDER BY id;"),
        vec![
            vec![int(2), Value::Null],
            vec![int(3), int(2)],
            vec![int(4), Value::Null],
        ]
    );

    // Restrict/truncate/drop behavior on a self-referential table.
    engine
        .execute_sql(
            "CREATE TABLE nodes_restrict2 (id INT PRIMARY KEY, parent_id INT REFERENCES nodes_restrict2(id));
             INSERT INTO nodes_restrict2 VALUES (1, NULL), (2, 1);",
        )
        .unwrap();
    engine
        .execute_sql("TRUNCATE TABLE nodes_restrict2;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM nodes_restrict2;"),
        vec![vec![int(0)]]
    );
    engine.execute_sql("DROP TABLE nodes_restrict2;").unwrap();
}

#[test]
fn self_referential_on_update_actions_and_persistence() {
    let mut env = SimEnv::new(9504, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "self_fk_update").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE nodes (id INT PRIMARY KEY, parent_id INT REFERENCES nodes(id) ON UPDATE CASCADE ON DELETE CASCADE);
             INSERT INTO nodes VALUES (1, NULL), (2, 1), (3, 2), (10, NULL);",
        )
        .unwrap();
    engine
        .execute_sql("UPDATE nodes SET id = id + 100 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM nodes ORDER BY id;"),
        vec![
            vec![int(2), int(101)],
            vec![int(3), int(2)],
            vec![int(10), Value::Null],
            vec![int(101), Value::Null],
        ]
    );
    // Cycle ON UPDATE CASCADE remains finite and consistent.
    engine
        .execute_sql("CREATE TABLE cycle (id INT PRIMARY KEY, parent_id INT REFERENCES cycle(id) ON UPDATE CASCADE); INSERT INTO cycle VALUES (1, 2), (2, 1);")
        .unwrap();
    engine.execute_sql("UPDATE cycle SET id = 101 WHERE id = 1;").unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM cycle ORDER BY id;"),
        vec![vec![int(2), int(101)], vec![int(101), int(2)]]
    );
    engine
        .execute_sql(
            "CREATE TABLE nodes_set_null (id INT PRIMARY KEY, parent_id INT REFERENCES nodes_set_null(id) ON UPDATE SET NULL);
             INSERT INTO nodes_set_null VALUES (1, NULL), (2, 1);",
        )
        .unwrap();
    engine
        .execute_sql("UPDATE nodes_set_null SET id = 100 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, parent_id FROM nodes_set_null ORDER BY id;"),
        vec![
            vec![int(2), Value::Null],
            vec![int(100), Value::Null],
        ]
    );

    // Persistence across reopen keeps self FK actions and metadata.
    let schema = engine.get_table("nodes").unwrap();
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].ref_table, "nodes");
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "self_fk_update").unwrap();
    reopened
        .execute_sql("DELETE FROM nodes WHERE id = 2;")
        .unwrap();
    assert_eq!(
        query(&mut reopened, "SELECT id FROM nodes ORDER BY id;"),
        vec![vec![int(10)], vec![int(101)]]
    );
    let err = reopened
        .execute_sql("INSERT INTO nodes VALUES (200, 999);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    reopened
        .execute_sql("DROP TABLE nodes;")
        .unwrap();
}
