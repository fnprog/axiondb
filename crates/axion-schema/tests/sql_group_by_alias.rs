use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn group_by_aliases_and_ordinals_resolve_projection_columns() {
    let mut env = SimEnv::new(3511, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_group_by_alias").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, region TEXT, amount INT);
             INSERT INTO sales VALUES
                (1, 'eng', 'eu', 10), (2, 'eng', 'us', 20),
                (3, 'sales', 'eu', 5), (4, 'sales', 'eu', 7),
                (5, 'ops', 'us', 1);",
        )
        .unwrap();

    let by_alias = engine
        .execute_sql(
            "SELECT dept AS d, SUM(amount) AS total
             FROM sales GROUP BY d ORDER BY d;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_alias[0]),
        &vec![
            vec![Value::Text("eng".into()), Value::Int(30)],
            vec![Value::Text("ops".into()), Value::Int(1)],
            vec![Value::Text("sales".into()), Value::Int(12)],
        ]
    );

    let by_ordinal = engine
        .execute_sql(
            "SELECT region, COUNT(*) AS n
             FROM sales GROUP BY 1 ORDER BY 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_ordinal[0]),
        &vec![
            vec![Value::Text("eu".into()), Value::Int(3)],
            vec![Value::Text("us".into()), Value::Int(2)],
        ]
    );

    let multi = engine
        .execute_sql(
            "SELECT dept AS d, region AS r, SUM(amount) AS total
             FROM sales GROUP BY 1, r ORDER BY 1, 2;",
        )
        .unwrap();
    assert_eq!(rows(&multi[0]).len(), 4);
    assert_eq!(
        rows(&multi[0])[0],
        vec![Value::Text("eng".into()), Value::Text("eu".into()), Value::Int(10)]
    );

    let qualified_alias = engine
        .execute_sql(
            "SELECT s.dept AS d, SUM(s.amount) AS total
             FROM sales s GROUP BY d ORDER BY 2 DESC LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&qualified_alias[0]),
        &vec![vec![Value::Text("eng".into()), Value::Int(30)]]
    );

    assert!(matches!(
        engine.execute_sql("SELECT dept AS d, COUNT(*) FROM sales GROUP BY 2;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT dept AS d, COUNT(*) FROM sales GROUP BY 0;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT dept AS d, COUNT(*) FROM sales GROUP BY missing;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
}
