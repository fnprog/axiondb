use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{format_timestamp, parse_timestamp, ColumnType, QueryResult, SchemaError, TableEngine, Value};

fn result(engine: &mut TableEngine<SimEnv>, sql: &str) -> QueryResult {
    engine
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .next()
        .unwrap()
}

fn rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    match result(engine, sql) {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn columns(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<(String, ColumnType)> {
    match result(engine, sql) {
        QueryResult::Rows { columns, .. } => columns,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn ts(s: &str) -> Value {
    Value::Timestamp(parse_timestamp(s).unwrap())
}

#[test]
fn system_hidden_period_columns_on_current_as_of_all_and_between() {
    let mut env = SimEnv::new(9910, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_system").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
             INSERT INTO items VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let t1 = engine.history_commit_time(1).unwrap().unwrap();
    engine
        .execute_sql("UPDATE items SET v = 11 WHERE id = 1;")
        .unwrap();
    let t2 = engine.history_commit_time(2).unwrap().unwrap();
    engine
        .execute_sql("DELETE FROM items WHERE id = 2;")
        .unwrap();
    let t3 = engine.history_commit_time(3).unwrap().unwrap();
    let t = |us: i64| Value::Timestamp(us);

    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v, _system_from, _system_to FROM items ORDER BY id;"
        ),
        vec![vec![Value::Int(1), Value::Int(11), t(t2), Value::Null]]
    );
    // SELECT * never exposes hidden columns; explicit mixed star keeps them out.
    assert_eq!(
        columns(&mut engine, "SELECT * FROM items;"),
        vec![
            ("id".to_string(), ColumnType::Int),
            ("v".to_string(), ColumnType::Int),
        ]
    );
    assert_eq!(
        columns(
            &mut engine,
            "SELECT * FROM items WHERE _system_from IS NOT NULL ORDER BY id;"
        ),
        vec![
            ("id".to_string(), ColumnType::Int),
            ("v".to_string(), ColumnType::Int),
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v, _system_from, _system_to FROM items AS OF 1 ORDER BY id;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), t(t1), t(t2)],
            vec![Value::Int(2), Value::Int(20), t(t1), t(t3)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v, _system_from, _system_to FROM items FOR SYSTEM_TIME ONLY AS OF 2 ORDER BY id;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(11), t(t2), Value::Null],
            vec![Value::Int(2), Value::Int(20), t(t1), t(t3)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v, _system_from, _system_to FROM items FOR SYSTEM_TIME ALL ORDER BY id, v;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), t(t1), t(t2)],
            vec![Value::Int(1), Value::Int(11), t(t2), Value::Null],
            vec![Value::Int(2), Value::Int(20), t(t1), t(t3)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v, _system_from, _system_to FROM items FOR SYSTEM_TIME BETWEEN 1 AND 2 ORDER BY id, v;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), t(t1), t(t2)],
            vec![Value::Int(1), Value::Int(11), t(t2), Value::Null],
            vec![Value::Int(2), Value::Int(20), t(t1), t(t3)],
        ]
    );
    // Hidden names are reserved at DDL time and absent on non-temporal tables.
    assert!(matches!(
        engine.execute_sql("CREATE TABLE bad (id INT PRIMARY KEY, _system_from INT);"),
        Err(SchemaError::ParseError(_))
    ));
    engine
        .execute_sql("CREATE TABLE plain (id INT PRIMARY KEY);")
        .unwrap();
    assert!(matches!(
        engine.execute_sql("SELECT _system_from FROM plain;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
}

#[test]
fn valid_hidden_aliases_and_for_valid_time_only_clamp_projection() {
    let mut env = SimEnv::new(9911, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_valid").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE rates (
                id INT PRIMARY KEY,
                price INT NOT NULL,
                vf TIMESTAMP NOT NULL,
                vt TIMESTAMP,
                WITH VALID TIME (vf, vt)
             );
             INSERT INTO rates VALUES
                (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-06-01 00:00:00'),
                (2, 20, TIMESTAMP '2024-03-01 00:00:00', NULL),
                (3, 30, TIMESTAMP '2023-01-01 00:00:00', TIMESTAMP '2023-12-01 00:00:00');",
        )
        .unwrap();
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, _valid_from, _valid_to FROM rates ORDER BY id;"
        ),
        vec![vec![Value::Int(2), ts("2024-03-01 00:00:00"), Value::Null]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, _valid_from, _valid_to FROM rates FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![
            vec![Value::Int(1), ts("2024-01-01 00:00:00"), ts("2024-06-01 00:00:00")],
            vec![Value::Int(2), ts("2024-03-01 00:00:00"), Value::Null],
            vec![Value::Int(3), ts("2023-01-01 00:00:00"), ts("2023-12-01 00:00:00")],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price, _valid_from, _valid_to FROM rates
             FOR VALID_TIME ONLY FROM TIMESTAMP '2024-02-01 00:00:00'
                                 TO   TIMESTAMP '2024-04-01 00:00:00'
             ORDER BY id;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), ts("2024-02-01 00:00:00"), ts("2024-04-01 00:00:00")],
            vec![Value::Int(2), Value::Int(20), ts("2024-03-01 00:00:00"), ts("2024-04-01 00:00:00")],
        ]
    );
    // Declared period columns remain the stored values; hidden aliases are clamped.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, vf, vt, _valid_from, _valid_to FROM rates
             FOR VALID_TIME ONLY FROM TIMESTAMP '2024-02-01 00:00:00'
                                 TO   TIMESTAMP '2024-04-01 00:00:00'
             WHERE id = 1;"
        ),
        vec![vec![
            Value::Int(1),
            ts("2024-01-01 00:00:00"),
            ts("2024-06-01 00:00:00"),
            ts("2024-02-01 00:00:00"),
            ts("2024-04-01 00:00:00"),
        ]]
    );
    assert!(matches!(
        engine.execute_sql(
            "SELECT * FROM rates FOR VALID_TIME ONLY FROM TIMESTAMP '2024-04-01 00:00:00'
                                 TO TIMESTAMP '2024-02-01 00:00:00';"
        ),
        Err(SchemaError::ParseError(_))
    ));
    // FOR PORTION DML also supports hidden valid aliases and hidden system columns.
    engine
        .execute_sql("DELETE FROM rates FOR PORTION OF VALID_TIME FROM TIMESTAMP '2024-04-01 00:00:00' TO TIMESTAMP '2024-05-01 00:00:00' WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT id FROM rates FOR VALID_TIME ONLY FROM TIMESTAMP '2024-04-15 00:00:00' TO TIMESTAMP '2024-04-16 00:00:00' WHERE id = 1;"),
        Vec::<Vec<Value>>::new()
    );
}

#[test]
fn parameterized_temporal_tokens_bind_in_as_of_and_portion_dml() {
    let mut env = SimEnv::new(9912, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_params").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
             INSERT INTO items VALUES (1, 10);
             UPDATE items SET v = 20 WHERE id = 1;",
        )
        .unwrap();
    let out = engine
        .execute_sql_with_params(
            "SELECT v FROM items AS OF $1;",
            &[Value::Int(1)],
        )
        .unwrap();
    match &out[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(10)]]),
        other => panic!("expected rows, got {other:?}"),
    }
    let out = engine
        .execute_sql_with_params(
            "SELECT v FROM items FOR SYSTEM_TIME AS OF $1;",
            &[Value::Int(2)],
        )
        .unwrap();
    match &out[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(20)]]),
        other => panic!("expected rows, got {other:?}"),
    }

    engine
        .execute_sql(
            "CREATE TABLE rates (
                id INT PRIMARY KEY, price INT NOT NULL,
                vf TIMESTAMP NOT NULL, vt TIMESTAMP,
                WITH VALID TIME (vf, vt)
             );
             INSERT INTO rates VALUES
                (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-12-01 00:00:00');",
        )
        .unwrap();
    engine
        .execute_sql_with_params(
            "UPDATE rates FOR PORTION OF VALID_TIME FROM $1 TO $2 SET price = 25 WHERE id = $3;",
            &[
                ts("2024-03-01 00:00:00"),
                ts("2024-06-01 00:00:00"),
                Value::Int(1),
            ],
        )
        .unwrap();
    let out = engine
        .execute_sql_with_params(
            "SELECT price FROM rates FOR VALID_TIME ONLY FROM $1 TO $2;",
            &[
                ts("2024-04-01 00:00:00"),
                ts("2024-05-01 00:00:00"),
            ],
        )
        .unwrap();
    match &out[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(25)]]),
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(engine
        .execute_sql_with_params("SELECT * FROM items AS OF $1;", &[])
        .is_err());
    // Plain string placeholder formatting sanity for timestamp round-tripping.
    let formatted = format_timestamp(parse_timestamp("2024-03-01 00:00:00").unwrap());
    assert_eq!(formatted, "2024-03-01 00:00:00");
}

#[test]
fn hidden_columns_work_in_update_delete_and_erase_predicates() {
    let mut env = SimEnv::new(9913, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_dml").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
             INSERT INTO items VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let t1 = engine.history_commit_time(1).unwrap().unwrap();
    engine
        .execute_sql("UPDATE items SET v = 11 WHERE id = 1;")
        .unwrap();
    let t2 = engine.history_commit_time(2).unwrap().unwrap();

    engine
        .execute_sql(&format!(
            "UPDATE items SET v = 42 WHERE _system_from = TIMESTAMP '{}';",
            format_timestamp(t2)
        ))
        .unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT id, v FROM items ORDER BY id;"),
        vec![
            vec![Value::Int(1), Value::Int(42)],
            vec![Value::Int(2), Value::Int(20)]
        ]
    );
    engine
        .execute_sql(&format!(
            "DELETE FROM items WHERE _system_from = TIMESTAMP '{}';",
            format_timestamp(t1)
        ))
        .unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT id, v FROM items ORDER BY id;"),
        vec![vec![Value::Int(1), Value::Int(42)]]
    );
    engine
        .execute_sql("ERASE FROM items WHERE _system_from IS NOT NULL;")
        .unwrap();
    assert!(rows(&mut engine, "SELECT id FROM items;").is_empty());

    engine
        .execute_sql(
            "CREATE TABLE rates (
                id INT PRIMARY KEY, price INT NOT NULL,
                vf TIMESTAMP NOT NULL, vt TIMESTAMP,
                WITH VALID TIME (vf, vt)
             );
             INSERT INTO rates VALUES
                (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-06-01 00:00:00'),
                (2, 20, TIMESTAMP '2024-03-01 00:00:00', NULL);",
        )
        .unwrap();
    engine
        .execute_sql(
            "DELETE FROM rates
             WHERE _valid_from = TIMESTAMP '2024-01-01 00:00:00';",
        )
        .unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT id FROM rates FOR VALID_TIME ALL ORDER BY id;"),
        vec![vec![Value::Int(2)]]
    );
    engine
        .execute_sql(
            "UPDATE rates SET price = 25
             WHERE _valid_to IS NULL AND _valid_from = TIMESTAMP '2024-03-01 00:00:00';",
        )
        .unwrap();
    assert_eq!(
        rows(&mut engine, "SELECT id, price FROM rates ORDER BY id;"),
        vec![vec![Value::Int(2), Value::Int(25)]]
    );
}

#[test]
fn system_time_only_from_to_clamps_system_periods() {
    let mut env = SimEnv::new(9914, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_only").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
             INSERT INTO items VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let t1 = engine.history_commit_time(1).unwrap().unwrap();
    engine
        .execute_sql("UPDATE items SET v = 11 WHERE id = 1;")
        .unwrap();
    let t2 = engine.history_commit_time(2).unwrap().unwrap();
    engine
        .execute_sql("DELETE FROM items WHERE id = 2;")
        .unwrap();
    let t3 = engine.history_commit_time(3).unwrap().unwrap();
    let t = |us: i64| Value::Timestamp(us);

    assert_eq!(
        rows(
            &mut engine,
            &format!(
                "SELECT id, v, _system_from, _system_to FROM items
                 FOR SYSTEM_TIME ONLY FROM TIMESTAMP '{}' TO TIMESTAMP '{}'
                 ORDER BY id, v;",
                format_timestamp(t1),
                format_timestamp(t2)
            )
        ),
        vec![
            vec![Value::Int(1), Value::Int(10), t(t1), t(t2)],
            vec![Value::Int(2), Value::Int(20), t(t1), t(t2)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            &format!(
                "SELECT id, v, _system_from, _system_to FROM items
                 FOR SYSTEM_TIME ONLY FROM TIMESTAMP '{}' TO TIMESTAMP '{}'
                 ORDER BY id, v;",
                format_timestamp(t2),
                format_timestamp(t3)
            )
        ),
        vec![
            vec![Value::Int(1), Value::Int(11), t(t2), t(t3)],
            vec![Value::Int(2), Value::Int(20), t(t2), t(t3)],
        ]
    );
    assert!(matches!(
        engine.execute_sql(&format!(
            "SELECT * FROM items FOR SYSTEM_TIME ONLY FROM TIMESTAMP '{}' TO TIMESTAMP '{}';",
            format_timestamp(t2),
            format_timestamp(t1)
        )),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn blob_parameters_render_and_bind() {
    let mut env = SimEnv::new(9915, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "hidden_blob_params").unwrap();
    engine
        .execute_sql("CREATE TABLE blobs (id INT PRIMARY KEY, payload BLOB);")
        .unwrap();
    let bytes = vec![0u8, 255, 16, 171];
    engine
        .execute_sql_with_params(
            "INSERT INTO blobs VALUES ($1, $2);",
            &[Value::Int(1), Value::Blob(bytes.clone())],
        )
        .unwrap();
    let out = engine
        .execute_sql_with_params(
            "SELECT id FROM blobs WHERE payload = $1;",
            &[Value::Blob(bytes.clone())],
        )
        .unwrap();
    match &out[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(1)]]),
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(matches!(
        engine.execute_sql("SELECT BLOB 'xyz' FROM blobs;"),
        Err(SchemaError::ParseError(_))
    ));
}
