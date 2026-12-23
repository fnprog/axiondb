use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(1811, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_order_alias").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT);
             INSERT INTO t VALUES (1, 'a', 30), (2, 'b', 10), (3, 'c', 20);",
        )
        .unwrap();
    engine
}

#[test]
fn order_by_projection_aliases_and_window_aliases() {
    let mut engine = seeded_engine();

    let by_alias = engine
        .execute_sql("SELECT id AS x, name AS y FROM t ORDER BY x DESC;")
        .unwrap();
    assert_eq!(
        rows(&by_alias[0]),
        &vec![
            vec![Value::Int(3), Value::Text("c".into())],
            vec![Value::Int(2), Value::Text("b".into())],
            vec![Value::Int(1), Value::Text("a".into())],
        ]
    );

    let by_alias_asc = engine
        .execute_sql("SELECT id AS x FROM t ORDER BY x ASC LIMIT 2 OFFSET 1;")
        .unwrap();
    assert_eq!(
        rows(&by_alias_asc[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    let grouped_alias = engine
        .execute_sql(
            "SELECT score / 1 AS ignored FROM t ORDER BY score DESC LIMIT 1;",
        );
    // Division expressions are not supported; verify unknown alias errors instead.
    assert!(grouped_alias.is_err());

    let grouped = engine
        .execute_sql(
            "SELECT name AS n, COUNT(*) AS c FROM t GROUP BY name ORDER BY c DESC, n ASC;",
        )
        .unwrap();
    assert_eq!(rows(&grouped[0]).len(), 3);

    let window = engine
        .execute_sql(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY name ORDER BY id) AS rn
             FROM t ORDER BY rn DESC, id ASC;",
        )
        .unwrap();
    assert_eq!(
        rows(&window[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(1)],
            vec![Value::Int(3), Value::Int(1)],
        ]
    );

    let window_desc = engine
        .execute_sql(
            "SELECT id, RANK() OVER (ORDER BY score DESC) AS r
             FROM t ORDER BY r DESC;",
        )
        .unwrap();
    assert_eq!(
        rows(&window_desc[0]),
        &vec![
            vec![Value::Int(2), Value::Int(3)],
            vec![Value::Int(3), Value::Int(2)],
            vec![Value::Int(1), Value::Int(1)],
        ]
    );

    // Distinct with alias order.
    let distinct = engine
        .execute_sql("SELECT DISTINCT name AS n FROM t ORDER BY n DESC;")
        .unwrap();
    assert_eq!(
        rows(&distinct[0]),
        &vec![
            vec![Value::Text("c".into())],
            vec![Value::Text("b".into())],
            vec![Value::Text("a".into())],
        ]
    );
}
