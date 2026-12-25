use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(2311, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_in_between").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, score INT, code TEXT, opt INT);
             INSERT INTO items VALUES
                (1, 10, 'alpha', 1), (2, 20, 'beta', NULL),
                (3, 30, 'gamma', 2), (4, NULL, 'delta', 3);
             CREATE TABLE refs (id INT PRIMARY KEY, item_id INT NOT NULL);
             INSERT INTO refs VALUES (100, 1), (101, 3);",
        )
        .unwrap();
    engine
}

#[test]
fn in_list_and_not_in_lists_with_null_and_types() {
    let mut engine = seeded_engine();

    let in_int = engine
        .execute_sql("SELECT id FROM items WHERE score IN (10, 30, 99) ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&in_int[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)]]
    );

    let in_text = engine
        .execute_sql("SELECT id FROM items WHERE code IN ('beta', 'delta') ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&in_text[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(4)]]
    );

    // NULL never matches IN or NOT IN; NULL list entries never match.
    let not_in = engine
        .execute_sql("SELECT id FROM items WHERE score NOT IN (10, NULL) ORDER BY id;")
        .unwrap();
    assert!(rows(&not_in[0]).is_empty());
    let not_in_ok = engine
        .execute_sql("SELECT id FROM items WHERE opt NOT IN (1, 3) ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&not_in_ok[0]), &vec![vec![Value::Int(3)]]);

    // Subquery IN still works.
    let in_subquery = engine
        .execute_sql(
            "SELECT id FROM items WHERE id IN (SELECT item_id FROM refs) ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&in_subquery[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)]]
    );
    let not_in_subquery = engine
        .execute_sql(
            "SELECT id FROM items WHERE id NOT IN (SELECT item_id FROM refs) ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&not_in_subquery[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(4)]]
    );

    // IN list flows through joins, CTEs, UPDATE, and DELETE.
    let joined = engine
        .execute_sql(
            "SELECT r.id FROM refs r JOIN items i ON r.item_id = i.id
             WHERE i.code IN ('gamma') ORDER BY r.id;",
        )
        .unwrap();
    assert_eq!(rows(&joined[0]), &vec![vec![Value::Int(101)]]);

    engine
        .execute_sql("UPDATE items SET opt = 9 WHERE id IN (1, 4);")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id FROM items WHERE opt = 9 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&updated[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(4)]]
    );
    engine
        .execute_sql("DELETE FROM items WHERE id IN (4);")
        .unwrap();
    let remaining = engine
        .execute_sql("SELECT COUNT(*) FROM items;")
        .unwrap();
    assert_eq!(rows(&remaining[0]), &vec![vec![Value::Int(3)]]);

    let err = engine
        .execute_sql("SELECT id FROM items WHERE id IN ();")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}

#[test]
fn between_and_not_between_inclusive_bounds_and_joins() {
    let mut engine = seeded_engine();

    let range = engine
        .execute_sql("SELECT id FROM items WHERE score BETWEEN 10 AND 20 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&range[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let outside = engine
        .execute_sql("SELECT id FROM items WHERE score NOT BETWEEN 10 AND 30 ORDER BY id;")
        .unwrap();
    assert!(rows(&outside[0]).is_empty());

    let text_range = engine
        .execute_sql("SELECT id FROM items WHERE code BETWEEN 'beta' AND 'delta' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&text_range[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(4)]]
    );

    // NULL score never matches BETWEEN or NOT BETWEEN.
    let null_between = engine
        .execute_sql("SELECT id FROM items WHERE score NOT BETWEEN 0 AND 100;")
        .unwrap();
    assert!(rows(&null_between[0]).is_empty());

    let joined = engine
        .execute_sql(
            "SELECT r.id FROM refs r JOIN items i ON r.item_id = i.id
             WHERE i.score BETWEEN 20 AND 30 ORDER BY r.id;",
        )
        .unwrap();
    assert_eq!(rows(&joined[0]), &vec![vec![Value::Int(101)]]);

    let combined = engine
        .execute_sql(
            "SELECT id FROM items WHERE score BETWEEN 10 AND 30 AND code NOT IN ('beta')
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&combined[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)]]
    );
}

#[test]
fn between_with_null_bounds_follows_three_valued_logic() {
    let mut engine = seeded_engine();

    // x BETWEEN NULL AND 5 is (unknown AND x <= 5): false when x > 5,
    // unknown otherwise. NOT BETWEEN is therefore true for x > 5.
    let between_null_low = engine
        .execute_sql(
            "SELECT id, score BETWEEN NULL AND 20 AS b, score NOT BETWEEN NULL AND 20 AS nb
             FROM items ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&between_null_low[0]),
        &vec![
            vec![Value::Int(1), Value::Null, Value::Null],
            vec![Value::Int(2), Value::Null, Value::Null],
            vec![Value::Int(3), Value::Bool(false), Value::Bool(true)],
            vec![Value::Int(4), Value::Null, Value::Null],
        ]
    );

    let filtered = engine
        .execute_sql(
            "SELECT id FROM items WHERE score NOT BETWEEN NULL AND 20 ORDER BY id;",
        )
        .unwrap();
    assert_eq!(rows(&filtered[0]), &vec![vec![Value::Int(3)]]);

    // Null high bound: x BETWEEN 20 AND NULL is false when x < 20.
    let filtered_high = engine
        .execute_sql(
            "SELECT id FROM items WHERE score NOT BETWEEN 20 AND NULL ORDER BY id;",
        )
        .unwrap();
    assert_eq!(rows(&filtered_high[0]), &vec![vec![Value::Int(1)]]);

    // Both bounds NULL stays unknown for BETWEEN and NOT BETWEEN.
    let both_null = engine
        .execute_sql(
            "SELECT id FROM items WHERE score BETWEEN NULL AND NULL
             OR score NOT BETWEEN NULL AND NULL;",
        )
        .unwrap();
    assert!(rows(&both_null[0]).is_empty());

    // Same semantics through scalar CASE expressions and evaluator paths.
    let case_expr = engine
        .execute_sql(
            "SELECT id, CASE WHEN score BETWEEN NULL AND 20 THEN 'in'
                             WHEN score NOT BETWEEN NULL AND 20 THEN 'out'
                             ELSE 'unknown' END AS tag
             FROM items ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&case_expr[0]),
        &vec![
            vec![Value::Int(1), Value::Text("unknown".into())],
            vec![Value::Int(2), Value::Text("unknown".into())],
            vec![Value::Int(3), Value::Text("out".into())],
            vec![Value::Int(4), Value::Text("unknown".into())],
        ]
    );
}
