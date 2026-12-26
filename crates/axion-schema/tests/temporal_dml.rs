use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) -> String {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    match &results[0] {
        QueryResult::Command { tag } => tag.clone(),
        other => panic!("expected command, got {other:?}"),
    }
}

fn ts(s: &str) -> Value {
    axion_schema::parse_timestamp(s)
        .map(Value::Timestamp)
        .expect("timestamp")
}

#[test]
fn update_for_portion_splits_rows_and_reconstructs_bitemporal_views() {
    let mut env = SimEnv::new(8801, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_update").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL CHECK (price > 0),
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt),
            WITH SYSTEM_TIME
         );
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');",
    );
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             SET price = 20
             WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    // One logical entity id=1 now has three stored valid-time versions.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), ts("2024-01-01 00:00:00"), ts("2024-03-01 00:00:00")],
            vec![Value::Int(1), Value::Int(20), ts("2024-03-01 00:00:00"), ts("2024-06-01 00:00:00")],
            vec![Value::Int(1), Value::Int(10), ts("2024-06-01 00:00:00"), ts("2024-12-01 00:00:00")],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-04-01 00:00:00';"
        ),
        vec![vec![Value::Int(20)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-02-01 00:00:00';"
        ),
        vec![vec![Value::Int(10)]]
    );
    // System time before the correction has the original single closed row.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, vf, vt FROM rates AS OF 1 FOR VALID_TIME ALL;"
        ),
        vec![vec![
            Value::Int(1),
            Value::Int(10),
            ts("2024-01-01 00:00:00"),
            ts("2024-12-01 00:00:00")
        ]]
    );
    // System time after correction composes with valid-time pointing at the edit.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates AS OF 2
             FOR VALID_TIME AS OF TIMESTAMP '2024-04-01 00:00:00';"
        ),
        vec![vec![Value::Int(20)]]
    );

    // Repeated partial correction splits only the overlapping middle version.
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-04-01 00:00:00'
                TO   TIMESTAMP '2024-05-01 00:00:00'
             SET price = 30 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    let all = rows(
        &mut engine,
        "SELECT price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;",
    );
    assert_eq!(all.len(), 5);
    assert_eq!(
        all.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::Int(10),
            Value::Int(20),
            Value::Int(30),
            Value::Int(20),
            Value::Int(10)
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-04-15 00:00:00';"
        ),
        vec![vec![Value::Int(30)]]
    );

    // Failed CHECK validation leaves all fragments and history untouched.
    let before = rows(
        &mut engine,
        "SELECT price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;",
    );
    let err = engine
        .execute_sql(
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-04-10 00:00:00'
                TO   TIMESTAMP '2024-04-20 00:00:00'
             SET price = -1 WHERE id = 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;"
        ),
        before
    );
    // Reject period-column assignments in portion updates.
    assert!(matches!(
        engine.execute_sql(
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-04-01 00:00:00'
                TO   TIMESTAMP '2024-05-01 00:00:00'
             SET vt = NULL WHERE id = 1;"
        ),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql(
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-05-01 00:00:00'
                TO   TIMESTAMP '2024-04-01 00:00:00'
             SET price = 5 WHERE id = 1;"
        ),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn delete_for_portion_splits_edges_and_handles_open_intervals() {
    let mut env = SimEnv::new(8802, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_delete").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt),
            WITH SYSTEM_TIME
         );
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00'),
            (2, 20, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );
    // Delete a middle hole from id=1 and a middle hole from open-ended id=2.
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             WHERE id = 1;"
        ),
        "DELETE 1"
    );
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             WHERE id = 2;"
        ),
        "DELETE 1"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY id, vf;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), ts("2024-01-01 00:00:00"), ts("2024-03-01 00:00:00")],
            vec![Value::Int(1), Value::Int(10), ts("2024-06-01 00:00:00"), ts("2024-12-01 00:00:00")],
            vec![Value::Int(2), Value::Int(20), ts("2024-01-01 00:00:00"), ts("2024-03-01 00:00:00")],
            vec![Value::Int(2), Value::Int(20), ts("2024-06-01 00:00:00"), Value::Null],
        ]
    );
    assert!(rows(
        &mut engine,
        "SELECT id FROM rates
         FOR VALID_TIME AS OF TIMESTAMP '2024-04-01 00:00:00';"
    )
    .is_empty());
    // Open-ended remainder is still CURRENT.
    assert_eq!(
        rows(&mut engine, "SELECT id, price FROM rates ORDER BY id;"),
        vec![vec![Value::Int(2), Value::Int(20)]]
    );
    // A finite delete portion on an open-ended interval leaves the suffix
    // [TO, infinity) stored and current.
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2025-01-01 00:00:00';"
        ),
        "DELETE 4"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;"
        ),
        vec![vec![
            Value::Int(2),
            Value::Int(20),
            ts("2025-01-01 00:00:00"),
            Value::Null
        ]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT id FROM rates;"),
        vec![vec![Value::Int(2)]]
    );
    exec(&mut engine, "DELETE FROM rates WHERE id = 2;");
    assert_eq!(rows(&mut engine, "SELECT id FROM rates;"), Vec::<Vec<Value>>::new());

    // Out-of-range portion affects nothing; missing valid-time table rejects.
    exec(
        &mut engine,
        "INSERT INTO rates VALUES
            (3, 30, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-02-01 00:00:00');",
    );
    let before = rows(&mut engine, "SELECT id FROM rates FOR VALID_TIME ALL;");
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-06-01 00:00:00'
                TO   TIMESTAMP '2024-07-01 00:00:00' WHERE id = 3;"
        ),
        "DELETE 0"
    );
    assert_eq!(rows(&mut engine, "SELECT id FROM rates FOR VALID_TIME ALL;"), before);
    exec(
        &mut engine,
        "CREATE TABLE plain (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL, vt TIMESTAMP);",
    );
    assert!(matches!(
        engine.execute_sql(
            "DELETE FROM plain FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2024-02-01 00:00:00';"
        ),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn update_for_portion_whole_open_row_and_generated_columns() {
    let mut env = SimEnv::new(8803, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_misc").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE prices (
            id INT PRIMARY KEY,
            base INT NOT NULL,
            doubled INT GENERATED ALWAYS AS (base * 2) STORED,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt)
         );
         INSERT INTO prices (id, base, vf, vt) VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE prices FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             SET base = 15 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT base, doubled, vf, vt FROM prices FOR VALID_TIME ALL ORDER BY vf;"
        ),
        vec![
            vec![Value::Int(15), Value::Int(30), ts("2024-01-01 00:00:00"), ts("2024-06-01 00:00:00")],
            vec![Value::Int(10), Value::Int(20), ts("2024-06-01 00:00:00"), Value::Null],
        ]
    );
    // Update covers whole open-ended row and keeps it open-ended at TO.
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE prices FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-06-01 00:00:00'
                TO   TIMESTAMP '2024-09-01 00:00:00'
             SET base = 12 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT base, doubled, vf, vt FROM prices FOR VALID_TIME ALL ORDER BY vf;"
        ),
        vec![
            vec![Value::Int(15), Value::Int(30), ts("2024-01-01 00:00:00"), ts("2024-06-01 00:00:00")],
            vec![Value::Int(12), Value::Int(24), ts("2024-06-01 00:00:00"), ts("2024-09-01 00:00:00")],
            vec![Value::Int(10), Value::Int(20), ts("2024-09-01 00:00:00"), Value::Null],
        ]
    );
}

#[test]
fn temporal_dml_fires_triggers_and_preserves_history() {
    let mut env = SimEnv::new(8804, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_triggers").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt),
            WITH SYSTEM_TIME
         );
         CREATE TABLE audit (id INT PRIMARY KEY, old_price INT NOT NULL, new_price INT NOT NULL);
         CREATE TRIGGER rates_audit AFTER UPDATE ON rates FOR EACH ROW
            EXECUTE 'INSERT INTO audit VALUES (:NEW.id, :OLD.price, :NEW.price)';
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');",
    );
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             SET price = 20 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, old_price, new_price FROM audit;"),
        vec![vec![Value::Int(1), Value::Int(10), Value::Int(20)]]
    );
    // System history has a distinct snapshot for the split statement.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates AS OF 1
             FOR VALID_TIME AS OF TIMESTAMP '2024-04-01 00:00:00';"
        ),
        vec![vec![Value::Int(10)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT price FROM rates AS OF 2
             FOR VALID_TIME AS OF TIMESTAMP '2024-04-01 00:00:00';"
        ),
        vec![vec![Value::Int(20)]]
    );
    let history = engine.row_history("rates", &Value::Int(1)).unwrap();
    assert!(!history.is_empty());
}

#[test]
fn no_op_portion_update_coalesces_back_to_single_row() {
    let mut env = SimEnv::new(8805, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_coalesce").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt),
            WITH SYSTEM_TIME
         );
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');",
    );
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             SET price = 10 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, vf, vt FROM rates FOR VALID_TIME ALL;"
        ),
        vec![vec![
            Value::Int(1),
            Value::Int(10),
            ts("2024-01-01 00:00:00"),
            ts("2024-12-01 00:00:00")
        ]]
    );
}

#[test]
fn temporal_dml_enforces_parent_foreign_keys_and_actions_atomically() {
    let mut env = SimEnv::new(8806, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_fk").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt),
            WITH SYSTEM_TIME
         );
         CREATE TABLE restrict_child (
            id INT PRIMARY KEY,
            rate_id INT NOT NULL REFERENCES rates(id)
         );
         CREATE TABLE cascade_child (
            id INT PRIMARY KEY,
            rate_id INT NOT NULL REFERENCES rates(id) ON DELETE CASCADE
         );
         CREATE TABLE setnull_child (
            id INT PRIMARY KEY,
            rate_id INT REFERENCES rates(id) ON DELETE SET NULL
         );
         CREATE TABLE update_child (
            id INT PRIMARY KEY,
            rate_id INT NOT NULL REFERENCES rates(id) ON UPDATE CASCADE
         );
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');
         INSERT INTO restrict_child VALUES (1, 1);
         INSERT INTO cascade_child VALUES (1, 1);
         INSERT INTO setnull_child VALUES (1, 1);",
    );

    // Partial split keeps the referenced primary key alive, so no FK action fires.
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             WHERE id = 1;"
        ),
        "DELETE 1"
    );
    assert_eq!(rows(&mut engine, "SELECT id FROM restrict_child;"), vec![vec![Value::Int(1)]]);
    assert_eq!(rows(&mut engine, "SELECT id FROM cascade_child;"), vec![vec![Value::Int(1)]]);
    assert_eq!(rows(&mut engine, "SELECT id, rate_id FROM setnull_child;"), vec![vec![Value::Int(1), Value::Int(1)]]);

    // Complete removal hits RESTRICT first and fails atomically.
    let before_rates = rows(
        &mut engine,
        "SELECT id, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;",
    );
    assert!(matches!(
        engine.execute_sql(
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2024-12-01 00:00:00';"
        ),
        Err(SchemaError::ForeignKeyViolation { .. })
    ));
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;"
        ),
        before_rates
    );

    // Remove the restrict child, then complete removal cascades/deletes and nulls
    // all referencing rows in the same statement.
    exec(&mut engine, "DELETE FROM restrict_child WHERE id = 1;");
    assert_eq!(
        exec(
            &mut engine,
            "DELETE FROM rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2024-12-01 00:00:00';"
        ),
        "DELETE 2"
    );
    assert!(rows(&mut engine, "SELECT id FROM rates FOR VALID_TIME ALL;").is_empty());
    assert!(rows(&mut engine, "SELECT id FROM cascade_child;").is_empty());
    assert_eq!(
        rows(&mut engine, "SELECT id, rate_id FROM setnull_child;"),
        vec![vec![Value::Int(1), Value::Null]]
    );

    // ON UPDATE CASCADE acts when a period replacement removes the old key.
    exec(
        &mut engine,
        "INSERT INTO rates VALUES
            (2, 20, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-03-01 00:00:00');
         INSERT INTO update_child VALUES (1, 2);",
    );
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-01-01 00:00:00'
                TO   TIMESTAMP '2024-03-01 00:00:00'
             SET id = 5 WHERE id = 2;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, price FROM rates FOR VALID_TIME ALL ORDER BY vf;"),
        vec![vec![Value::Int(5), Value::Int(20)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, rate_id FROM update_child;"),
        vec![vec![Value::Int(1), Value::Int(5)]]
    );

    // Child-side FK validation rejects an insert that does not reference a parent.
    assert!(matches!(
        engine.execute_sql("INSERT INTO setnull_child VALUES (2, 99);"),
        Err(SchemaError::ForeignKeyViolation { .. })
    ));
}

#[test]
fn split_safe_temporal_unique_columns_allow_versions_but_block_other_entities() {
    let mut env = SimEnv::new(8807, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_dml_unique").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            code TEXT UNIQUE NOT NULL,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt)
         );
         INSERT INTO rates VALUES
            (1, 'A', 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');",
    );
    // Splitting one entity into multiple versions with the same unique value is allowed.
    assert_eq!(
        exec(
            &mut engine,
            "UPDATE rates FOR PORTION OF VALID_TIME
                FROM TIMESTAMP '2024-03-01 00:00:00'
                TO   TIMESTAMP '2024-06-01 00:00:00'
             SET price = 20 WHERE id = 1;"
        ),
        "UPDATE 1"
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, price, vf, vt FROM rates FOR VALID_TIME ALL ORDER BY vf;"),
        vec![
            vec![Value::Int(1), Value::Int(10), ts("2024-01-01 00:00:00"), ts("2024-03-01 00:00:00")],
            vec![Value::Int(1), Value::Int(20), ts("2024-03-01 00:00:00"), ts("2024-06-01 00:00:00")],
            vec![Value::Int(1), Value::Int(10), ts("2024-06-01 00:00:00"), ts("2024-12-01 00:00:00")],
        ]
    );
    // Another logical entity cannot reuse the unique value.
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO rates VALUES
                (2, 'A', 30, TIMESTAMP '2024-01-01 00:00:00', NULL);"
        ),
        Err(SchemaError::UniqueViolation { .. })
    ));
    // Deleting all versions frees the value for another entity.
    exec(&mut engine, "DELETE FROM rates WHERE id = 1;");
    exec(
        &mut engine,
        "INSERT INTO rates VALUES
            (2, 'A', 30, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );
    // Updating a version to a conflicting unique value is rejected atomically.
    exec(
        &mut engine,
        "INSERT INTO rates VALUES
            (3, 'B', 40, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );
    assert!(matches!(
        engine.execute_sql(
            "UPDATE rates SET code = 'A' WHERE id = 3;"
        ),
        Err(SchemaError::UniqueViolation { .. })
    ));
    // A temporal unique index created after versions already share a value works.
    exec(
        &mut engine,
        "CREATE TABLE later (
            id INT PRIMARY KEY,
            tag TEXT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt)
         );
         INSERT INTO later VALUES
            (1, 'x', TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-02-01 00:00:00'),
            (1, 'x', TIMESTAMP '2024-02-01 00:00:00', TIMESTAMP '2024-03-01 00:00:00');",
    );
    exec(&mut engine, "CREATE UNIQUE INDEX uq_later_tag ON later (tag);");
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO later VALUES
                (2, 'x', TIMESTAMP '2024-01-01 00:00:00', NULL);"
        ),
        Err(SchemaError::UniqueViolation { .. })
    ));
}
