use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine.execute_sql(sql).unwrap();
}

#[test]
fn range_list_hash_partition_routing_and_parent_queries() {
    let mut env = SimEnv::new(5151, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_partitions").unwrap();

    exec(
        &mut engine,
        "CREATE TABLE events (id INT PRIMARY KEY, ts INT NOT NULL) PARTITION BY RANGE (ts);
         CREATE TABLE events_early PARTITION OF events FOR VALUES FROM (0) TO (100);
         CREATE TABLE events_late PARTITION OF events FOR VALUES FROM (100) TO (MAXVALUE);
         INSERT INTO events VALUES (1, 10), (2, 50), (3, 150), (4, 100);",
    );
    let result = engine
        .execute_sql("SELECT id, ts FROM events WHERE ts >= 50 ORDER BY ts;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(2), Value::Int(50)],
            vec![Value::Int(4), Value::Int(100)],
            vec![Value::Int(3), Value::Int(150)],
        ]
    );
    let result = engine
        .execute_sql("SELECT id FROM events ORDER BY id LIMIT 2;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM events_early;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    assert!(engine
        .execute_sql("INSERT INTO events VALUES (5, -1);")
        .is_err());

    // UPDATE/DELETE route through partitions and preserve pruning.
    exec(
        &mut engine,
        "UPDATE events SET ts = 60 WHERE id = 2;
         DELETE FROM events WHERE ts >= 150;",
    );
    let result = engine
        .execute_sql("SELECT id, ts FROM events ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(60)],
            vec![Value::Int(4), Value::Int(100)],
        ]
    );
    // Sanity: aggregate pushdown reflects deletes/updates too.
    let result = engine
        .execute_sql("SELECT COUNT(*), SUM(ts) FROM events;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(3), Value::Int(170)]]
    );

    // DETACH / ATTACH partition.
    exec(
        &mut engine,
        "ALTER TABLE events DETACH PARTITION events_early;
         ALTER TABLE events ATTACH PARTITION events_early FOR VALUES FROM (0) TO (100);
         INSERT INTO events VALUES (6, 5);",
    );
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM events_early;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(3)]]);

    // Aggregate pushdown over partitioned parents.
    let result = engine
        .execute_sql("SELECT COUNT(*), SUM(ts), MIN(ts), MAX(ts), AVG(ts) FROM events;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![
            Value::Int(4),
            Value::Int(175),
            Value::Int(5),
            Value::Int(100),
            Value::Float(43.75),
        ]]
    );
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM events WHERE ts > 1000;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(0)]]);
    let result = engine
        .execute_sql("SELECT SUM(ts), MIN(ts) FROM events WHERE ts > 1000;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Null, Value::Null]]);

    exec(
        &mut engine,
        "CREATE TABLE users (id INT PRIMARY KEY, region TEXT) PARTITION BY LIST (region);
         CREATE TABLE users_us PARTITION OF users FOR VALUES IN ('us', 'ca');
         CREATE TABLE users_eu PARTITION OF users FOR VALUES IN ('eu');
         INSERT INTO users VALUES (1, 'us'), (2, 'eu'), (3, 'ca');",
    );
    let result = engine
        .execute_sql("SELECT id FROM users WHERE region = 'eu';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    assert!(engine
        .execute_sql("INSERT INTO users VALUES (4, 'ap');")
        .is_err());

    exec(
        &mut engine,
        "CREATE TABLE buckets (id INT PRIMARY KEY) PARTITION BY HASH (id);
         CREATE TABLE buckets_0 PARTITION OF buckets FOR VALUES WITH (MODULUS 2, REMAINDER 0);
         CREATE TABLE buckets_1 PARTITION OF buckets FOR VALUES WITH (MODULUS 2, REMAINDER 1);
         INSERT INTO buckets VALUES (1), (2), (3), (4);",
    );
    let result = engine
        .execute_sql("SELECT id FROM buckets ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
        ]
    );
    let result = engine
        .execute_sql("SELECT id FROM buckets WHERE id = 3;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(3)]]);
    let c0 = rows(&engine.execute_sql("SELECT COUNT(*) FROM buckets_0;").unwrap()[0])
        .clone();
    let c1 = rows(&engine.execute_sql("SELECT COUNT(*) FROM buckets_1;").unwrap()[0])
        .clone();
    let n0 = match c0[0][0] { Value::Int(n) => n, _ => panic!() };
    let n1 = match c1[0][0] { Value::Int(n) => n, _ => panic!() };
    assert_eq!(n0 + n1, 4);
    assert!(n0 > 0 && n1 > 0);
}

#[test]
fn multi_column_range_list_hash_keys_route_and_prune() {
    let mut env = SimEnv::new(5252, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_multicol_partitions").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE visits (id INT PRIMARY KEY, year INT NOT NULL, month INT NOT NULL)
         PARTITION BY RANGE (year, month);
         CREATE TABLE visits_h1 PARTITION OF visits FOR VALUES FROM (2024, 1) TO (2024, 7);
         CREATE TABLE visits_h2 PARTITION OF visits FOR VALUES FROM (2024, 7) TO (2025, 1);
         INSERT INTO visits VALUES (1, 2024, 2), (2, 2024, 8), (3, 2024, 12);",
    );
    let result = engine
        .execute_sql("SELECT id FROM visits WHERE year = 2024 AND month >= 7 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM visits_h1;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);
    assert!(engine
        .execute_sql("INSERT INTO visits VALUES (4, 2025, 2);")
        .is_err());
    exec(
        &mut engine,
        "UPDATE visits SET month = 9 WHERE id = 1;
         DELETE FROM visits WHERE id = 2;",
    );
    let result = engine
        .execute_sql("SELECT id, year, month FROM visits ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(1), Value::Int(2024), Value::Int(9)],
            vec![Value::Int(3), Value::Int(2024), Value::Int(12)],
        ]
    );
    let result = engine
        .execute_sql("SELECT COUNT(*), MIN(month), MAX(month) FROM visits;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(2), Value::Int(9), Value::Int(12)]]
    );

    // Multi-column LIST partitions using tuple rows.
    exec(
        &mut engine,
        "CREATE TABLE customers (id INT PRIMARY KEY, region TEXT, tier TEXT) PARTITION BY LIST (region, tier);
         CREATE TABLE customers_gold_us PARTITION OF customers FOR VALUES IN (('us', 'gold'));
         CREATE TABLE customers_gold_eu PARTITION OF customers FOR VALUES IN (('eu', 'gold'), ('eu', 'silver'));
         INSERT INTO customers VALUES (1, 'us', 'gold'), (2, 'eu', 'silver'), (3, 'eu', 'gold');",
    );
    let result = engine
        .execute_sql("SELECT id FROM customers WHERE region = 'eu' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert!(engine
        .execute_sql("INSERT INTO customers VALUES (4, 'us', 'silver');")
        .is_err());
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM customers_gold_us;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);

    // Multi-column HASH partitions.
    exec(
        &mut engine,
        "CREATE TABLE pairs (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL) PARTITION BY HASH (a, b);
         CREATE TABLE pairs_0 PARTITION OF pairs FOR VALUES WITH (MODULUS 2, REMAINDER 0);
         CREATE TABLE pairs_1 PARTITION OF pairs FOR VALUES WITH (MODULUS 2, REMAINDER 1);
         INSERT INTO pairs VALUES (1, 1, 2), (2, 1, 3), (3, 2, 2), (4, 3, 4);",
    );
    let result = engine
        .execute_sql("SELECT COUNT(*) FROM pairs;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(4)]]);
    let c0 = rows(&engine.execute_sql("SELECT COUNT(*) FROM pairs_0;").unwrap()[0]).clone();
    let c1 = rows(&engine.execute_sql("SELECT COUNT(*) FROM pairs_1;").unwrap()[0]).clone();
    let n0 = match c0[0][0] { Value::Int(n) => n, _ => panic!() };
    let n1 = match c1[0][0] { Value::Int(n) => n, _ => panic!() };
    assert_eq!(n0 + n1, 4);
}
