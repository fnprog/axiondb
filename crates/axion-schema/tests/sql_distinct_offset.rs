use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(1311, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_distinct_offset").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, category TEXT, price INT);
             INSERT INTO items VALUES
                (1, 'fruit', 10), (2, 'fruit', 10), (3, 'fruit', 20),
                (4, 'veg', 15), (5, 'veg', 15), (6, NULL, 5), (7, NULL, 5);
             CREATE TABLE orders (id INT PRIMARY KEY, item_id INT NOT NULL);
             INSERT INTO orders VALUES (100, 1), (101, 1), (102, 4);",
        )
        .unwrap();
    engine
}

#[test]
fn distinct_projects_unique_rows_across_query_paths() {
    let mut engine = seeded_engine();

    let single = engine
        .execute_sql("SELECT DISTINCT category FROM items ORDER BY category;")
        .unwrap();
    assert_eq!(
        rows(&single[0]),
        &vec![
            vec![Value::Null],
            vec![Value::Text("fruit".to_string())],
            vec![Value::Text("veg".to_string())],
        ]
    );

    let multi = engine
        .execute_sql("SELECT DISTINCT category, price FROM items ORDER BY category, price;")
        .unwrap();
    assert_eq!(rows(&multi[0]).len(), 4);
    assert_eq!(
        rows(&multi[0])[0],
        vec![Value::Null, Value::Int(5)]
    );

    let count = engine
        .execute_sql("SELECT DISTINCT COUNT(*) AS n FROM items;")
        .unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(7)]]);

    // DISTINCT over grouped output (fruit appears twice if not distinct).
    let grouped = engine
        .execute_sql(
            "SELECT DISTINCT category FROM items GROUP BY category, price ORDER BY category;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![Value::Null],
            vec![Value::Text("fruit".to_string())],
            vec![Value::Text("veg".to_string())],
        ]
    );

    let joined = engine
        .execute_sql(
            "SELECT DISTINCT i.category FROM items i JOIN orders o ON o.item_id = i.id
             ORDER BY i.category;",
        )
        .unwrap();
    assert_eq!(
        rows(&joined[0]),
        &vec![
            vec![Value::Text("fruit".to_string())],
            vec![Value::Text("veg".to_string())],
        ]
    );

    let window = engine
        .execute_sql(
            "SELECT DISTINCT category, ROW_NUMBER() OVER (PARTITION BY category ORDER BY id) AS rn
             FROM items ORDER BY category, id LIMIT 2;",
        )
        .unwrap();
    assert_eq!(rows(&window[0]).len(), 2);
}

#[test]
fn offset_and_limit_apply_in_either_order_and_in_subqueries() {
    let mut engine = seeded_engine();

    let page = engine
        .execute_sql("SELECT id FROM items ORDER BY id LIMIT 2 OFFSET 1;")
        .unwrap();
    assert_eq!(
        rows(&page[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    let reversed = engine
        .execute_sql("SELECT id FROM items ORDER BY id OFFSET 2 LIMIT 3;")
        .unwrap();
    assert_eq!(
        rows(&reversed[0]),
        &vec![
            vec![Value::Int(3)],
            vec![Value::Int(4)],
            vec![Value::Int(5)],
        ]
    );

    let beyond = engine
        .execute_sql("SELECT id FROM items ORDER BY id OFFSET 100;")
        .unwrap();
    assert!(rows(&beyond[0]).is_empty());

    let zero = engine
        .execute_sql("SELECT id FROM items ORDER BY id OFFSET 0 LIMIT 1;")
        .unwrap();
    assert_eq!(rows(&zero[0]), &vec![vec![Value::Int(1)]]);

    let grouped = engine
        .execute_sql(
            "SELECT category FROM items GROUP BY category ORDER BY category LIMIT 1 OFFSET 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![vec![Value::Text("fruit".to_string())]]
    );

    let distinct_page = engine
        .execute_sql(
            "SELECT DISTINCT category FROM items ORDER BY category OFFSET 1 LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&distinct_page[0]),
        &vec![vec![Value::Text("fruit".to_string())]]
    );

    let cte = engine
        .execute_sql(
            "WITH page AS (SELECT id FROM items ORDER BY id OFFSET 4 LIMIT 2)
             SELECT id FROM page ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&cte[0]),
        &vec![vec![Value::Int(5)], vec![Value::Int(6)]]
    );
}

#[test]
fn invalid_limit_offset_clauses_are_rejected() {
    let mut engine = seeded_engine();
    for sql in [
        "SELECT id FROM items LIMIT -1;",
        "SELECT id FROM items OFFSET -1;",
        "SELECT id FROM items LIMIT 1 LIMIT 2;",
        "SELECT id FROM items OFFSET 1 OFFSET 2;",
        "SELECT id FROM items LIMIT 1 OFFSET 2 OFFSET 3;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(matches!(err, SchemaError::ParseError(_)), "sql: {sql}");
    }
}
