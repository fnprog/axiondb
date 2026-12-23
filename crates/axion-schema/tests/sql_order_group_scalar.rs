use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(4111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_order_group_scalar").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, dept TEXT, score INT);
             INSERT INTO t VALUES
                (1, 'Bob', 'eng', 20),
                (2, 'alice', 'sales', 30),
                (3, 'carolina', 'eng', 10),
                (4, '  xxxxx  ', 'sales', 40);",
        )
        .unwrap();
    engine
}

#[test]
fn order_by_scalar_expressions_work_on_projection_paths() {
    let mut engine = seeded_engine();

    let by_lower = engine
        .execute_sql("SELECT id FROM t ORDER BY LOWER(name);")
        .unwrap();
    assert_eq!(
        rows(&by_lower[0]),
        &vec![
            vec![Value::Int(4)],
            vec![Value::Int(2)],
            vec![Value::Int(1)],
            vec![Value::Int(3)],
        ]
    );

    let by_length = engine
        .execute_sql("SELECT id FROM t ORDER BY LENGTH(name) DESC LIMIT 3;")
        .unwrap();
    assert_eq!(
        rows(&by_length[0]),
        &vec![
            vec![Value::Int(4)],
            vec![Value::Int(3)],
            vec![Value::Int(2)],
        ]
    );

    let nested = engine
        .execute_sql("SELECT id, name FROM t ORDER BY UPPER(TRIM(name)) ASC;")
        .unwrap();
    assert_eq!(
        rows(&nested[0]),
        &vec![
            vec![Value::Int(2), Value::Text("alice".into())],
            vec![Value::Int(1), Value::Text("Bob".into())],
            vec![Value::Int(3), Value::Text("carolina".into())],
            vec![Value::Int(4), Value::Text("  xxxxx  ".into())],
        ]
    );

    let item_path = engine
        .execute_sql(
            "SELECT id, LOWER(name) AS l FROM t
             ORDER BY LENGTH(name) DESC, id ASC LIMIT 2;",
        )
        .unwrap();
    assert_eq!(
        rows(&item_path[0]),
        &vec![
            vec![Value::Int(4), Value::Text("  xxxxx  ".into())],
            vec![Value::Int(3), Value::Text("carolina".into())],
        ]
    );

    let star = engine
        .execute_sql("SELECT * FROM t ORDER BY LENGTH(TRIM(name)) ASC, id ASC;")
        .unwrap();
    assert_eq!(rows(&star[0])[0][0], Value::Int(1));

    // Scalar ORDER BY still preserves index-aware single-table plans.
    let indexed = engine
        .execute_sql("SELECT id FROM t WHERE id = 2 ORDER BY LOWER(name);")
        .unwrap();
    match &indexed[0] {
        QueryResult::Rows { plan, rows, .. } => {
            assert_eq!(*plan, axion_schema::ScanPlan::PrimaryKeyLookup);
            assert_eq!(rows, &vec![vec![Value::Int(2)]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let join = engine
        .execute_sql(
            "CREATE TABLE j (id INT PRIMARY KEY, tid INT NOT NULL);
             INSERT INTO j VALUES (10, 1), (11, 2);
             SELECT j.id FROM j JOIN t ON j.tid = t.id
             ORDER BY LOWER(t.name) ASC;",
        )
        .unwrap();
    assert_eq!(
        rows(&join[2]),
        &vec![vec![Value::Int(11)], vec![Value::Int(10)]]
    );
}

#[test]
fn group_by_and_order_by_resolve_scalar_expressions_and_aliases() {
    let mut engine = seeded_engine();

    let grouped = engine
        .execute_sql(
            "SELECT LOWER(dept) AS d, COUNT(*) AS n, SUM(score) AS total
             FROM t GROUP BY LOWER(dept) ORDER BY d;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![Value::Text("eng".into()), Value::Int(2), Value::Int(30)],
            vec![Value::Text("sales".into()), Value::Int(2), Value::Int(70)],
        ]
    );

    let nested = engine
        .execute_sql(
            "SELECT UPPER(LOWER(dept)) AS d, COUNT(*) AS n
             FROM t GROUP BY LOWER(dept) ORDER BY LOWER(dept) DESC;",
        )
        .unwrap();
    assert_eq!(
        rows(&nested[0]),
        &vec![
            vec![Value::Text("SALES".into()), Value::Int(2)],
            vec![Value::Text("ENG".into()), Value::Int(2)],
        ]
    );

    let by_alias = engine
        .execute_sql(
            "SELECT LOWER(dept) AS d, COUNT(*) AS n
             FROM t GROUP BY d ORDER BY LOWER(dept) ASC;",
        )
        .unwrap();
    assert_eq!(rows(&by_alias[0]).len(), 2);

    let order_by_grouped_column = engine
        .execute_sql(
            "SELECT LENGTH(name) AS len, COUNT(*) AS n
             FROM t GROUP BY LENGTH(name) ORDER BY LENGTH(name) DESC LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&order_by_grouped_column[0]),
        &vec![vec![Value::Int(9), Value::Int(1)]]
    );

    let grouped_by_scalar_ordinal = engine
        .execute_sql(
            "SELECT LENGTH(name) AS len, COUNT(*) AS n
             FROM t GROUP BY 1 ORDER BY 1 DESC LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped_by_scalar_ordinal[0]),
        &vec![vec![Value::Int(9), Value::Int(1)]]
    );

    let function_over_grouped_column = engine
        .execute_sql(
            "SELECT dept, LOWER(dept) AS d, COUNT(*) AS n
             FROM t GROUP BY dept ORDER BY LOWER(dept) DESC;",
        )
        .unwrap();
    assert_eq!(rows(&function_over_grouped_column[0])[0][0], Value::Text("sales".into()));
    assert_eq!(rows(&function_over_grouped_column[0])[1][0], Value::Text("eng".into()));

    // Validation for scalar ORDER BY/GROUP BY.
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY LOWER(score);"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY UNKNOWN(name);"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY LOWER(name, name);"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t ORDER BY 0;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t GROUP BY LENGTH(score);"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "SELECT dept, COUNT(*) FROM t GROUP BY LOWER(dept);"
        ),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM t GROUP BY missing;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
}
