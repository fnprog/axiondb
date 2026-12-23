use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn columns(result: &QueryResult) -> &Vec<(String, ColumnType)> {
    match result {
        QueryResult::Rows { columns, .. } => columns,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(1411, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_set_ops").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t1 (id INT PRIMARY KEY, name TEXT);
             INSERT INTO t1 VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, NULL);
             CREATE TABLE t2 (id INT PRIMARY KEY, name TEXT);
             INSERT INTO t2 VALUES (2, 'b'), (3, NULL), (4, 'd');
             CREATE TABLE t3 (id INT PRIMARY KEY, name TEXT);
             INSERT INTO t3 VALUES (4, 'd'), (5, 'e');
             CREATE TABLE other (id INT PRIMARY KEY, label TEXT);
             INSERT INTO other VALUES (2, 'b');",
        )
        .unwrap();
    engine
}

#[test]
fn union_intersect_except_distinct_and_all() {
    let mut engine = seeded_engine();

    let union = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT id FROM t2 ORDER BY id;")
        .unwrap();
    assert_eq!(columns(&union[0])[0].0, "id");
    assert_eq!(
        rows(&union[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
        ]
    );

    let union_all = engine
        .execute_sql("SELECT id FROM t1 UNION ALL SELECT id FROM t2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&union_all[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
            vec![Value::Int(4)],
        ]
    );

    let union_names = engine
        .execute_sql("SELECT name FROM t1 UNION SELECT name FROM t2 ORDER BY name;")
        .unwrap();
    assert_eq!(
        rows(&union_names[0]),
        &vec![
            vec![Value::Null],
            vec![Value::Text("a".to_string())],
            vec![Value::Text("b".to_string())],
            vec![Value::Text("d".to_string())],
        ]
    );

    let union_names_all = engine
        .execute_sql("SELECT name FROM t1 UNION ALL SELECT name FROM t2 ORDER BY name;")
        .unwrap();
    assert_eq!(rows(&union_names_all[0]).len(), 7);

    let intersect = engine
        .execute_sql("SELECT id FROM t1 INTERSECT SELECT id FROM t2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&intersect[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)], vec![Value::Int(4)]]
    );

    let intersect_all = engine
        .execute_sql("SELECT name FROM t1 INTERSECT ALL SELECT name FROM t2 ORDER BY name;")
        .unwrap();
    assert_eq!(
        rows(&intersect_all[0]),
        &vec![vec![Value::Null], vec![Value::Text("b".to_string())]]
    );

    let except = engine
        .execute_sql("SELECT id FROM t1 EXCEPT SELECT id FROM t2 ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&except[0]), &vec![vec![Value::Int(1)]]);

    let except_all = engine
        .execute_sql("SELECT name FROM t1 EXCEPT ALL SELECT name FROM t2 ORDER BY name;")
        .unwrap();
    assert_eq!(
        rows(&except_all[0]),
        &vec![
            vec![Value::Text("a".to_string())],
            vec![Value::Text("b".to_string())],
        ]
    );

    let nulls = engine
        .execute_sql("SELECT name FROM t1 EXCEPT SELECT name FROM t2 ORDER BY name;")
        .unwrap();
    assert_eq!(
        rows(&nulls[0]),
        &vec![vec![Value::Text("a".to_string())]]
    );
}

#[test]
fn set_operation_precedence_pagination_and_tails() {
    let mut engine = seeded_engine();

    // INTERSECT binds tighter than UNION.
    let precedence = engine
        .execute_sql(
            "SELECT id FROM t1
             UNION SELECT id FROM t2
             INTERSECT SELECT id FROM t2
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&precedence[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
        ]
    );

    let paged = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT id FROM t2 ORDER BY id OFFSET 1 LIMIT 2;")
        .unwrap();
    assert_eq!(
        rows(&paged[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    let desc = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT id FROM t2 ORDER BY id DESC LIMIT 2;")
        .unwrap();
    assert_eq!(
        rows(&desc[0]),
        &vec![vec![Value::Int(4)], vec![Value::Int(3)]]
    );

    let qualified = engine
        .execute_sql("SELECT a.id FROM t1 a UNION SELECT b.id FROM t2 b ORDER BY a.id;")
        .unwrap();
    assert_eq!(rows(&qualified[0]).len(), 4);
}

#[test]
fn set_operations_work_in_ctes_and_subqueries() {
    let mut engine = seeded_engine();

    let cte_body = engine
        .execute_sql(
            "WITH u AS (
                SELECT id FROM t1 UNION SELECT id FROM t2
             )
             SELECT id FROM u ORDER BY id;",
        )
        .unwrap();
    assert_eq!(rows(&cte_body[0]).len(), 4);

    let outer_set = engine
        .execute_sql(
            "WITH x AS (SELECT id FROM t3)
             SELECT id FROM t1 UNION SELECT id FROM x ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&outer_set[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
            vec![Value::Int(5)],
        ]
    );

    let subquery = engine
        .execute_sql(
            "SELECT id FROM t1
             WHERE id IN (SELECT id FROM t2 UNION SELECT id FROM t3)
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&subquery[0]),
        &vec![
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
        ]
    );
}

#[test]
fn set_operation_compatibility_errors() {
    let mut engine = seeded_engine();
    let err = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT id, name FROM t2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT label FROM other;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT id FROM t1 UNION SELECT id FROM t2 ORDER BY missing;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));
}
