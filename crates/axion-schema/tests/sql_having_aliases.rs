use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(4221, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_having_aliases").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, region TEXT, amount INT);
             INSERT INTO sales VALUES
                (1, 'eng', 'eu', 10), (2, 'eng', 'us', 20),
                (3, 'sales', 'eu', 5), (4, 'sales', 'eu', 7),
                (5, 'ops', 'us', 1), (6, 'empty', 'us', NULL);",
        )
        .unwrap();
    engine
}

#[test]
fn having_resolves_aggregate_and_column_aliases() {
    let mut engine = seeded_engine();

    let by_count_alias = engine
        .execute_sql(
            "SELECT dept, COUNT(*) AS n
             FROM sales GROUP BY dept HAVING n > 1 ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_count_alias[0]),
        &vec![
            vec![Value::Text("eng".into()), Value::Int(2)],
            vec![Value::Text("sales".into()), Value::Int(2)],
        ]
    );

    let by_agg_alias = engine
        .execute_sql(
            "SELECT dept, SUM(amount) AS total
             FROM sales GROUP BY dept HAVING total >= 15;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_agg_alias[0]),
        &vec![vec![Value::Text("eng".into()), Value::Int(30)]]
    );

    let is_null_alias = engine
        .execute_sql(
            "SELECT dept, SUM(amount) AS total
             FROM sales GROUP BY dept HAVING total IS NULL;",
        )
        .unwrap();
    assert_eq!(
        rows(&is_null_alias[0]),
        &vec![vec![Value::Text("empty".into()), Value::Null]]
    );

    let column_alias = engine
        .execute_sql(
            "SELECT dept AS d, COUNT(*) AS n
             FROM sales GROUP BY dept HAVING d = 'eng';",
        )
        .unwrap();
    assert_eq!(
        rows(&column_alias[0]),
        &vec![vec![Value::Text("eng".into()), Value::Int(2)]]
    );

    let scalar_alias = engine
        .execute_sql(
            "SELECT dept, LOWER(dept) AS ld, COUNT(*) AS n
             FROM sales GROUP BY dept HAVING ld = 'eng';",
        )
        .unwrap();
    assert_eq!(rows(&scalar_alias[0]).len(), 1);
    assert_eq!(rows(&scalar_alias[0])[0][0], Value::Text("eng".into()));

    let min_alias_like = engine
        .execute_sql(
            "SELECT dept, MIN(dept) AS m
             FROM sales GROUP BY dept HAVING m LIKE 'e%' ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&min_alias_like[0]),
        &vec![
            vec![Value::Text("empty".into()), Value::Text("empty".into())],
            vec![Value::Text("eng".into()), Value::Text("eng".into())],
        ]
    );

    let combined = engine
        .execute_sql(
            "SELECT dept, COUNT(*) AS n, SUM(amount) AS total
             FROM sales GROUP BY dept
             HAVING n > 1 AND total > 20;",
        )
        .unwrap();
    assert_eq!(
        rows(&combined[0]),
        &vec![vec![
            Value::Text("eng".into()),
            Value::Int(2),
            Value::Int(30)
        ]]
    );

    assert!(matches!(
        engine.execute_sql(
            "SELECT dept, COUNT(*) AS n FROM sales GROUP BY dept HAVING missing > 1;"
        ),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(matches!(
        engine.execute_sql(
            "SELECT dept, COUNT(*) AS n FROM sales GROUP BY dept HAVING id > 1;"
        ),
        Err(SchemaError::ParseError(_))
    ));
}
