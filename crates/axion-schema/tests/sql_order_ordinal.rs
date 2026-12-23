use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(3411, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_order_ordinal").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT);
             INSERT INTO t VALUES (1, 'c', 20), (2, 'a', 30), (3, 'b', 10);",
        )
        .unwrap();
    engine
}

#[test]
fn order_by_ordinals_work_across_projection_paths() {
    let mut engine = seeded_engine();

    let by_name = engine
        .execute_sql("SELECT id, name FROM t ORDER BY 2 ASC;")
        .unwrap();
    assert_eq!(
        rows(&by_name[0]),
        &vec![
            vec![Value::Int(2), Value::Text("a".into())],
            vec![Value::Int(3), Value::Text("b".into())],
            vec![Value::Int(1), Value::Text("c".into())],
        ]
    );

    let all_cols = engine
        .execute_sql("SELECT * FROM t ORDER BY 3 DESC;")
        .unwrap();
    assert_eq!(
        rows(&all_cols[0])
            .iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(2), Value::Int(1), Value::Int(3)]
    );

    let aliased = engine
        .execute_sql("SELECT name AS n, score AS s FROM t ORDER BY 2 DESC, 1 ASC;")
        .unwrap();
    assert_eq!(rows(&aliased[0])[0][0], Value::Text("a".into()));
    assert_eq!(rows(&aliased[0])[2][0], Value::Text("b".into()));

    let grouped = engine
        .execute_sql(
            "SELECT score, COUNT(*) AS n FROM t GROUP BY score ORDER BY 1 DESC;",
        )
        .unwrap();
    assert_eq!(rows(&grouped[0])[0][0], Value::Int(30));

    let window = engine
        .execute_sql(
            "SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS r
             FROM t ORDER BY 2 DESC;",
        )
        .unwrap();
    assert_eq!(rows(&window[0])[0][0], Value::Int(3));

    let distinct = engine
        .execute_sql("SELECT DISTINCT name FROM t ORDER BY 1 DESC;")
        .unwrap();
    assert_eq!(rows(&distinct[0])[0][0], Value::Text("c".into()));

    engine
        .execute_sql(
            "CREATE TABLE u (id INT PRIMARY KEY, tid INT NOT NULL);
             INSERT INTO u VALUES (10, 1), (11, 2), (12, 3);",
        )
        .unwrap();
    let joined = engine
        .execute_sql(
            "SELECT t.id, u.id FROM t JOIN u ON t.id = u.tid ORDER BY 2 DESC;",
        )
        .unwrap();
    assert_eq!(rows(&joined[0])[0][1], Value::Int(12));
}

#[test]
fn order_by_invalid_ordinals_are_rejected() {
    let mut engine = seeded_engine();
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY 0;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY 2;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id, name FROM t ORDER BY 3;"),
        Err(SchemaError::ParseError(_))
    ));
}
