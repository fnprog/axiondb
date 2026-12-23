use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, RowFilter, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(1611, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_insert_select").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE src (id INT PRIMARY KEY, name TEXT, team TEXT, amount INT);
             INSERT INTO src VALUES (1, 'a', 'eng', 10), (2, 'b', 'eng', 20), (3, 'c', 'sales', 30);
             CREATE TABLE dst (id INT PRIMARY KEY, label TEXT, total INT);
             CREATE TABLE src2 (id INT PRIMARY KEY, name TEXT, team TEXT, amount INT);
             INSERT INTO src2 VALUES (11, 'x', 'eng', 50), (12, 'y', 'eng', 20), (13, 'z', 'sales', 30);
             CREATE TABLE totals (team TEXT PRIMARY KEY, n INT, total INT);
             CREATE TABLE dst_cte (id INT PRIMARY KEY, label TEXT, total INT);
             CREATE TABLE dst_set (id INT PRIMARY KEY, label TEXT, total INT);",
        )
        .unwrap();
    engine
}

#[test]
fn insert_select_all_projected_and_computed_sources() {
    let mut engine = seeded_engine();

    engine
        .execute_sql("INSERT INTO dst SELECT id, name, amount FROM src;")
        .unwrap();
    let all = engine
        .execute_sql("SELECT id, label, total FROM dst ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&all[0]).len(), 3);
    assert_eq!(
        rows(&all[0])[1],
        vec![Value::Int(2), Value::Text("b".into()), Value::Int(20)]
    );

    // Column list + filtered/ordered select with limit.
    engine
        .execute_sql(
            "INSERT INTO dst (id, label, total)
             SELECT id, name, amount FROM src2
             WHERE amount >= 20 ORDER BY amount DESC LIMIT 1 OFFSET 0;",
        )
        .unwrap();
    let extra = engine
        .execute_sql("SELECT id, total FROM dst WHERE id >= 10;")
        .unwrap();
    assert_eq!(rows(&extra[0]), &vec![vec![Value::Int(11), Value::Int(50)]]);

    // Grouped aggregate source and skipped target column defaulting to NULL.
    engine
        .execute_sql(
            "INSERT INTO totals (team, n)
             SELECT team, COUNT(*) FROM src GROUP BY team ORDER BY team;",
        )
        .unwrap();
    let totals = engine
        .execute_sql("SELECT * FROM totals ORDER BY team;")
        .unwrap();
    assert_eq!(
        rows(&totals[0]),
        &vec![
            vec![Value::Text("eng".into()), Value::Int(2), Value::Null],
            vec![Value::Text("sales".into()), Value::Int(1), Value::Null],
        ]
    );

    // CTE / set operation sources.
    engine
        .execute_sql(
            "INSERT INTO dst_cte
             WITH filtered AS (SELECT id, name, amount FROM src WHERE id <= 2)
             SELECT id, name, amount FROM filtered;",
        )
        .unwrap();
    let cte_rows = engine
        .execute_sql("SELECT id FROM dst_cte ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&cte_rows[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    engine
        .execute_sql(
            "INSERT INTO dst_set
             SELECT id, name, amount FROM src WHERE id = 1
             UNION ALL
             SELECT id, name, amount FROM src2 WHERE id = 12;",
        )
        .unwrap();
    let set_rows = engine
        .execute_sql("SELECT id FROM dst_set ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&set_rows[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(12)]]
    );
}

#[test]
fn insert_select_validates_constraints_and_row_filters() {
    let mut engine = seeded_engine();

    // Duplicate primary key rejects the whole statement atomically.
    engine
        .execute_sql("INSERT INTO dst VALUES (2, 'existing', 0);")
        .unwrap();
    let err = engine
        .execute_sql("INSERT INTO dst SELECT id, name, amount FROM src;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    let count = engine.execute_sql("SELECT id FROM dst;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(2)]]);

    // Column count mismatch and unknown column errors.
    let err = engine
        .execute_sql("INSERT INTO dst SELECT id, name FROM src;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO dst (nope) SELECT id FROM src;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));
    let err = engine
        .execute_sql("INSERT INTO dst;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // RLS filters on the source query and target validation.
    let filters = vec![RowFilter {
        table: "src".to_string(),
        column: "team".to_string(),
        value: Value::Text("sales".to_string()),
    }];
    engine
        .execute_sql_with_row_filters("INSERT INTO dst SELECT id, name, amount FROM src;", &filters)
        .unwrap();
    let inserted = engine.execute_sql("SELECT id FROM dst ORDER BY id;").unwrap();
    assert_eq!(
        rows(&inserted[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    let target_filters = vec![RowFilter {
        table: "dst".to_string(),
        column: "label".to_string(),
        value: Value::Text("c".to_string()),
    }];
    let err = engine
        .execute_sql_with_row_filters(
            "INSERT INTO dst SELECT id, name, amount FROM src2;",
            &target_filters,
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::PermissionDenied(_)));
}
