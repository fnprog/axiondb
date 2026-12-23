use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(3211, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_explain_limit_all").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, v INT);
             INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);
             CREATE TABLE b (id INT PRIMARY KEY, aid INT NOT NULL);
             INSERT INTO b VALUES (10, 1), (11, 2);",
        )
        .unwrap();
    engine
}

#[test]
fn explain_reports_plans_and_dml_summaries() {
    let mut engine = seeded_engine();
    let pk = engine
        .execute_sql("EXPLAIN SELECT id FROM a WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&pk[0]),
        &vec![vec![Value::Text("PrimaryKeyLookup".into())]]
    );
    match &pk[0] {
        QueryResult::Rows { columns, .. } => assert_eq!(columns[0].0, "plan"),
        other => panic!("unexpected result: {other:?}"),
    }

    let join = engine
        .execute_sql("EXPLAIN SELECT a.id FROM a JOIN b ON a.id = b.aid;")
        .unwrap();
    assert_eq!(
        rows(&join[0]),
        &vec![vec![Value::Text("IndexJoinScan".into())]]
    );

    let literal = engine.execute_sql("EXPLAIN SELECT 42;").unwrap();
    assert_eq!(
        rows(&literal[0]),
        &vec![vec![Value::Text("Literal".into())]]
    );

    let insert = engine
        .execute_sql("EXPLAIN INSERT INTO a VALUES (9, 90);")
        .unwrap();
    assert_eq!(
        rows(&insert[0]),
        &vec![vec![Value::Text("Insert".into())]]
    );
    let unchanged = engine
        .execute_sql("SELECT id FROM a ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&unchanged[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
}

#[test]
fn limit_all_and_offset_pagination_work_modifiers() {
    let mut engine = seeded_engine();
    let all = engine
        .execute_sql("SELECT id FROM a ORDER BY id LIMIT ALL;")
        .unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
    let all_offset = engine
        .execute_sql("SELECT id FROM a ORDER BY id LIMIT ALL OFFSET 1;")
        .unwrap();
    assert_eq!(
        rows(&all_offset[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert!(matches!(
        engine.execute_sql("SELECT id FROM a LIMIT ALL LIMIT 1;"),
        Err(SchemaError::ParseError(_))
    ));
}
