use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn multi_key_join_handles_null_keys_duplicates_and_join_chains() {
    let mut env = SimEnv::new(1911, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_hash_join").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, k1 INT, k2 TEXT);
             INSERT INTO a VALUES (1, 1, 'x'), (2, 1, 'x'), (3, 2, 'y'), (4, NULL, 'x'), (5, 1, NULL);
             CREATE TABLE b (id INT PRIMARY KEY, k1 INT, k2 TEXT, v INT);
             INSERT INTO b VALUES (10, 1, 'x', 100), (11, 1, 'x', 200), (12, 2, 'y', 300), (13, NULL, 'x', 400), (14, 1, NULL, 500);
             CREATE TABLE c (id INT PRIMARY KEY, bid INT, tag TEXT);
             INSERT INTO c VALUES (20, 10, 't1'), (21, 11, 't2'), (22, 12, 't3'), (23, 10, 't4');",
        )
        .unwrap();

    let joined = engine
        .execute_sql(
            "SELECT a.id, b.id, b.v FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2
             ORDER BY a.id, b.id;",
        )
        .unwrap();
    // Nulls never match; duplicate keys produce all ordered pairs.
    assert_eq!(
        rows(&joined[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10), Value::Int(100)],
            vec![Value::Int(1), Value::Int(11), Value::Int(200)],
            vec![Value::Int(2), Value::Int(10), Value::Int(100)],
            vec![Value::Int(2), Value::Int(11), Value::Int(200)],
            vec![Value::Int(3), Value::Int(12), Value::Int(300)],
        ]
    );

    let left = engine
        .execute_sql(
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2
             ORDER BY a.id, b.id;",
        )
        .unwrap();
    assert_eq!(rows(&left[0]).len(), 7);
    assert_eq!(rows(&left[0])[5], vec![Value::Int(4), Value::Null]);
    assert_eq!(rows(&left[0])[6], vec![Value::Int(5), Value::Null]);

    let chained = engine
        .execute_sql(
            "SELECT a.id, b.id, c.tag
             FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2
             JOIN c ON c.bid = b.id
             WHERE c.tag = 't1' ORDER BY a.id;",
        )
        .unwrap();
    assert_eq!(
        rows(&chained[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10), Value::Text("t1".into())],
            vec![Value::Int(2), Value::Int(10), Value::Text("t1".into())],
        ]
    );
}
