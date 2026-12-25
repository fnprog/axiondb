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
