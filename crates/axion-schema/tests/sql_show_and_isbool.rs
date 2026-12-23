use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn is_true_false_predicates_handle_nulls_and_errors() {
    let mut env = SimEnv::new(2911, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_is_bool").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE flags (id INT PRIMARY KEY, flag BOOL);
             INSERT INTO flags VALUES (1, true), (2, false), (3, NULL);",
        )
        .unwrap();

    let is_true = engine
        .execute_sql("SELECT id FROM flags WHERE flag IS TRUE;")
        .unwrap();
    assert_eq!(rows(&is_true[0]), &vec![vec![Value::Int(1)]]);

    let is_not_true = engine
        .execute_sql("SELECT id FROM flags WHERE flag IS NOT TRUE ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&is_not_true[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    let is_false = engine
        .execute_sql("SELECT id FROM flags WHERE flag IS FALSE;")
        .unwrap();
    assert_eq!(rows(&is_false[0]), &vec![vec![Value::Int(2)]]);

    let is_not_false = engine
        .execute_sql("SELECT id FROM flags WHERE flag IS NOT FALSE ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&is_not_false[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)]]
    );

    let err = engine
        .execute_sql("SELECT id FROM flags WHERE id IS TRUE;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TypeMismatch { .. }));
}

#[test]
fn show_views_and_show_indexes_report_catalog_metadata() {
    let mut env = SimEnv::new(2912, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_show").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, email TEXT UNIQUE, team TEXT);
             CREATE INDEX team_idx ON a (team);
             CREATE TABLE b (id INT PRIMARY KEY, code TEXT UNIQUE);
             CREATE VIEW a_view AS SELECT id, email FROM a;
             CREATE VIEW b_view AS SELECT id FROM b;",
        )
        .unwrap();

    let views = engine.execute_sql("SHOW VIEWS;").unwrap();
    assert_eq!(
        rows(&views[0]),
        &vec![
            vec![Value::Text("a_view".into())],
            vec![Value::Text("b_view".into())],
        ]
    );

    let indexes = engine.execute_sql("SHOW INDEXES;").unwrap();
    let index_rows = rows(&indexes[0]);
    assert_eq!(index_rows.len(), 3);
    assert!(index_rows.iter().any(|row| {
        row[0] == Value::Text("a".into())
            && row[1] == Value::Text("team_idx".into())
            && row[2] == Value::Text("team".into())
            && row[3] == Value::Bool(false)
    }));
    assert!(index_rows.iter().any(|row| {
        row[0] == Value::Text("b".into())
            && row[1] == Value::Text("__uniq_b_code".into())
            && row[3] == Value::Bool(true)
    }));

    let filtered = engine.execute_sql("SHOW INDEXES FROM a;").unwrap();
    assert_eq!(rows(&filtered[0]).len(), 2);
    assert!(rows(&filtered[0])
        .iter()
        .all(|row| row[0] == Value::Text("a".into())));

    let err = engine.execute_sql("SHOW BANANAS;").unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}
