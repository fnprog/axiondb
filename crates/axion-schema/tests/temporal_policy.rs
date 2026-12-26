use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_schema::{format_timestamp, QueryResult, SchemaError, TableEngine, Value};

fn rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine.execute_sql(sql).unwrap();
}

#[test]
fn non_temporal_tables_pay_no_history_cost_and_reject_time_travel() {
    let mut env = SimEnv::new(9901, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_off").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE plain (id INT PRIMARY KEY, v INT);
         INSERT INTO plain VALUES (1, 10);
         UPDATE plain SET v = 20 WHERE id = 1;
         DELETE FROM plain WHERE id = 1;",
    );
    assert_eq!(engine.current_history_seq().unwrap(), 0);
    assert_eq!(engine.history_pruned_through("plain").unwrap(), 0);
    assert!(matches!(
        engine.scan_table_as_of("plain", 1),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.row_history("plain", &Value::Int(1)),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT * FROM plain AS OF 1;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT * FROM plain FOR SYSTEM_TIME AS OF 1;"),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn opt_in_system_time_retention_prunes_with_baseline_and_watermark() {
    let mut env = SimEnv::new(9902, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_retention").unwrap();
    assert!(matches!(
        engine.execute_sql(
            "CREATE TABLE bad (id INT PRIMARY KEY, WITH SYSTEM_TIME RETENTION 0);"
        ),
        Err(SchemaError::ParseError(_))
    ));
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME RETENTION 2);
         INSERT INTO items VALUES (1, 10);
         UPDATE items SET v = 20 WHERE id = 1;
         UPDATE items SET v = 30 WHERE id = 1;
         UPDATE items SET v = 40 WHERE id = 1;",
    );
    assert_eq!(engine.current_history_seq().unwrap(), 4);
    assert_eq!(engine.history_pruned_through("items").unwrap(), 2);
    assert!(matches!(
        engine.scan_table_as_of("items", 1),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT * FROM items AS OF 1;"),
        Err(SchemaError::ParseError(_))
    ));
    assert_eq!(
        engine.scan_table_as_of("items", 2).unwrap(),
        vec![vec![Value::Int(1), Value::Int(20)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT v FROM items AS OF 4;"),
        vec![vec![Value::Int(40)]]
    );
    // Baseline at the prune boundary plus newer versions remain queryable.
    let hist = engine.row_history("items", &Value::Int(1)).unwrap();
    assert_eq!(hist.len(), 3);
    assert!(hist.iter().all(|r| r.seq >= 2));

    // A second row advances pruning while preserving each primary key baseline.
    exec(&mut engine, "INSERT INTO items VALUES (2, 99);");
    assert_eq!(engine.current_history_seq().unwrap(), 5);
    assert_eq!(engine.history_pruned_through("items").unwrap(), 3);
    assert_eq!(
        rows(&mut engine, "SELECT id, v FROM items AS OF 3 ORDER BY id;"),
        vec![vec![Value::Int(1), Value::Int(30)]]
    );
    assert!(matches!(
        engine.scan_table_as_of("items", 2),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn erase_removes_current_rows_history_and_cdc_events() {
    let mut env = SimEnv::new(9903, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_erase").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
         INSERT INTO items VALUES (1, 10), (2, 20);
         UPDATE items SET v = 11 WHERE id = 1;
         DELETE FROM items WHERE id = 2;",
    );
    assert!(!engine.row_history("items", &Value::Int(1)).unwrap().is_empty());
    assert_eq!(engine.changes_since(None, None, None).unwrap().events.len(), 4);

    assert_eq!(
        engine.execute_sql("ERASE FROM items WHERE id = 1;").unwrap()[0],
        QueryResult::Command { tag: "ERASE 1".to_string() }
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, v FROM items ORDER BY id;"),
        Vec::<Vec<Value>>::new()
    );
    assert!(engine.row_history("items", &Value::Int(1)).unwrap().is_empty());
    let events = engine.changes_since(None, None, None).unwrap().events;
    assert!(!events.is_empty());
    assert!(events.iter().all(|event| {
        let mut touched = vec![event.row_key.clone()];
        if let Some(k) = &event.new_row_key {
            touched.push(k.clone());
        }
        let id1 = axion_schema::codec::encode_key_value(&Value::Int(1));
        !touched.contains(&id1)
    }));
    // Erased row is absent even from historical snapshots.
    let latest = engine.current_history_seq().unwrap();
    assert_eq!(
        engine.scan_table_as_of("items", latest).unwrap(),
        Vec::<Vec<Value>>::new()
    );
    // Row 2 was deleted (not erased), so its historical presence remains visible.
    assert_eq!(
        rows(&mut engine, "SELECT id FROM items AS OF 1 ORDER BY id;"),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn timestamp_and_for_system_time_basis_queries_resolve_to_sequences() {
    let mut env = SimEnv::new(9904, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_time").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
         INSERT INTO items VALUES (1, 10);
         UPDATE items SET v = 20 WHERE id = 1;
         UPDATE items SET v = 30 WHERE id = 1;",
    );
    let t2 = engine.history_commit_time(2).unwrap().unwrap();
    let t3 = engine.history_commit_time(3).unwrap().unwrap();
    assert!(t3 > t2);
    assert_eq!(
        rows(
            &mut engine,
            &format!(
                "SELECT v FROM items AS OF TIMESTAMP '{}';",
                format_timestamp(t2)
            )
        ),
        vec![vec![Value::Int(20)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            &format!(
                "SELECT v FROM items FOR SYSTEM_TIME AS OF TIMESTAMP '{}';",
                format_timestamp(t2)
            )
        ),
        vec![vec![Value::Int(20)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT v FROM items FOR SYSTEM_TIME AS OF 1;"),
        vec![vec![Value::Int(10)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT v FROM items FOR SYSTEM_TIME AS OF 99;"),
        vec![vec![Value::Int(30)]]
    );
}

#[test]
fn point_as_of_lookup_uses_version_index_and_handles_deletes() {
    let mut env = SimEnv::new(9905, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_point").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
         INSERT INTO items VALUES (1, 10), (2, 20);
         UPDATE items SET v = 11 WHERE id = 1;
         DELETE FROM items WHERE id = 2;",
    );
    assert_eq!(
        engine.get_by_pk_as_of("items", &Value::Int(1), 0).unwrap(),
        None
    );
    assert_eq!(
        engine.get_by_pk_as_of("items", &Value::Int(1), 1).unwrap(),
        Some(vec![Value::Int(1), Value::Int(10)])
    );
    assert_eq!(
        engine.get_by_pk_as_of("items", &Value::Int(1), 2).unwrap(),
        Some(vec![Value::Int(1), Value::Int(11)])
    );
    assert_eq!(
        engine.get_by_pk_as_of("items", &Value::Int(2), 1).unwrap(),
        Some(vec![Value::Int(2), Value::Int(20)])
    );
    assert_eq!(
        engine.get_by_pk_as_of("items", &Value::Int(2), 3).unwrap(),
        None
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, v FROM items AS OF 2 WHERE id IN (1, 2) ORDER BY id;"),
        vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
}

#[test]
fn valid_time_explicit_current_timestamp_uses_engine_clock() {
    let mut env = SimEnv::new(9906, FaultConfig::lossless());
    // 2023-11-14 22:13:20 UTC in micros == ticks/1000.
    env.advance_time(1_700_000_000_000_000 * 1000);
    let mut engine = TableEngine::open(&mut env, "temporal_now").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt)
         );
         INSERT INTO rates VALUES
            (1, 10, TIMESTAMP '2023-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00'),
            (2, 20, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME AS OF CURRENT_TIMESTAMP ORDER BY id;"
        ),
        vec![vec![Value::Int(1)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates AS OF VALID TIME NOW ORDER BY id;"
        ),
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn system_time_all_and_between_return_version_streams() {
    let mut env = SimEnv::new(9907, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "temporal_all_between").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
         INSERT INTO items VALUES (1, 10), (2, 20);
         UPDATE items SET v = 11 WHERE id = 1;
         DELETE FROM items WHERE id = 2;
         UPDATE items SET v = 12 WHERE id = 1;",
    );
    assert_eq!(engine.current_history_seq().unwrap(), 4);
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v FROM items FOR SYSTEM_TIME ALL ORDER BY id, v;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(1), Value::Int(12)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v FROM items FOR ALL SYSTEM_TIME ORDER BY id, v;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(1), Value::Int(12)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, v FROM items FOR SYSTEM_TIME BETWEEN 1 AND 2 ORDER BY id, v;"
        ),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    let t1 = engine.history_commit_time(1).unwrap().unwrap();
    let t2 = engine.history_commit_time(2).unwrap().unwrap();
    assert_eq!(
        rows(
            &mut engine,
            &format!(
                "SELECT id, v FROM items FOR SYSTEM_TIME BETWEEN TIMESTAMP '{}' AND TIMESTAMP '{}' ORDER BY id, v;",
                format_timestamp(t1),
                format_timestamp(t2)
            )
        ),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    // Invalid bounds are rejected deterministically.
    assert!(matches!(
        engine.execute_sql("SELECT * FROM items FOR SYSTEM_TIME BETWEEN 3 AND 1;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT * FROM items FOR SYSTEM_TIME AS OF;"),
        Err(SchemaError::ParseError(_))
    ));
}
