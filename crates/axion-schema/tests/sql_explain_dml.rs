use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, ScanPlan, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(4331, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_explain_dml").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT);
             INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20);
             CREATE TABLE src (id INT PRIMARY KEY, name TEXT, score INT);
             INSERT INTO src VALUES (3, 'c', 30);",
        )
        .unwrap();
    engine
}

fn table_rows(engine: &mut TableEngine<SimEnv>, table: &str) -> Vec<Vec<Value>> {
    rows(
        &engine
            .execute_sql(&format!("SELECT * FROM {table} ORDER BY id;"))
            .unwrap()[0],
    )
    .clone()
}

#[test]
fn explain_dml_returns_deterministic_plans_without_executing() {
    let mut engine = seeded_engine();
    let before_t = table_rows(&mut engine, "t");
    let before_src = table_rows(&mut engine, "src");

    let insert = engine
        .execute_sql("EXPLAIN INSERT INTO t VALUES (9, 'z', 90);")
        .unwrap();
    assert_eq!(
        rows(&insert[0]),
        &vec![vec![Value::Text("Insert".into())]]
    );
    match &insert[0] {
        QueryResult::Rows { columns, plan, .. } => {
            assert_eq!(columns, &vec![("plan".to_string(), ColumnType::Text)]);
            assert_eq!(*plan, ScanPlan::Literal);
        }
        other => panic!("unexpected result: {other:?}"),
    }
    assert_eq!(
        engine
            .execute_sql("EXPLAIN INSERT INTO t VALUES (9, 'z', 90);")
            .unwrap(),
        insert
    );

    let insert_select = engine
        .execute_sql("EXPLAIN INSERT INTO t (id, name, score) SELECT id, name, score FROM src;")
        .unwrap();
    assert_eq!(
        rows(&insert_select[0]),
        &vec![vec![Value::Text("InsertSelect".into())]]
    );
    assert_eq!(
        engine
            .execute_sql(
                "EXPLAIN INSERT INTO t (id, name, score) SELECT id, name, score FROM src;"
            )
            .unwrap(),
        insert_select
    );

    let update = engine
        .execute_sql("EXPLAIN UPDATE t SET score = 99 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&update[0]),
        &vec![vec![Value::Text("Update".into())]]
    );

    let delete = engine
        .execute_sql("EXPLAIN DELETE FROM t WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&delete[0]),
        &vec![vec![Value::Text("Delete".into())]]
    );
    assert_eq!(
        engine
            .execute_sql("EXPLAIN DELETE FROM t WHERE id = 2;")
            .unwrap(),
        delete
    );

    // None of the explained DML statements actually modified any table.
    assert_eq!(table_rows(&mut engine, "t"), before_t);
    assert_eq!(table_rows(&mut engine, "src"), before_src);
}

#[test]
fn explain_dml_validates_targets_and_predicates() {
    let mut engine = seeded_engine();
    let before = table_rows(&mut engine, "t");

    assert!(matches!(
        engine.execute_sql("EXPLAIN INSERT INTO t (nope) VALUES (1);"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(matches!(
        engine.execute_sql("EXPLAIN UPDATE t SET nope = 1 WHERE id = 1;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(matches!(
        engine.execute_sql("EXPLAIN DELETE FROM t WHERE nope = 1;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(engine
        .execute_sql("EXPLAIN DELETE FROM no_such_table WHERE id = 1;")
        .is_err());
    assert_eq!(table_rows(&mut engine, "t"), before);
}
