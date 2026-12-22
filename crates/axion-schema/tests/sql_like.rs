use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn ids(result: &QueryResult) -> Vec<i64> {
    match result {
        QueryResult::Rows { rows, .. } => rows
            .iter()
            .map(|row| match row[0] {
                Value::Int(id) => id,
                ref other => panic!("expected int id, got {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(991, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_like").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE people (id INT PRIMARY KEY, name TEXT);
             INSERT INTO people VALUES
                (1, 'Alice'), (2, 'ALICE'), (3, 'alice cooper'),
                (4, 'bob'), (5, '100%'), (6, 'a_b'), (7, 'ab'),
                (8, NULL), (9, 'Émile');
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL);
             INSERT INTO orders VALUES (100, 1), (101, 3), (102, 4);",
        )
        .unwrap();
    engine
}

#[test]
fn like_wildcards_case_and_escapes() {
    let mut engine = seeded_engine();

    let lower = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 'al%' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&lower[0]), vec![3]);

    let ilike = engine
        .execute_sql("SELECT id FROM people WHERE name ILIKE 'al%' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&ilike[0]), vec![1, 2, 3]);

    let unicode_ilike = engine
        .execute_sql("SELECT id FROM people WHERE name ILIKE 'é%' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&unicode_ilike[0]), vec![9]);

    let single = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 'a_b' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&single[0]), vec![6]);

    let escaped_underscore = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 'a\\_b' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&escaped_underscore[0]), vec![6]);

    let escaped_percent = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE '100\\%' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&escaped_percent[0]), vec![5]);

    let literal_no_wildcard = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 'bob' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&literal_no_wildcard[0]), vec![4]);
}

#[test]
fn not_like_and_null_semantics() {
    let mut engine = seeded_engine();
    let rows = engine
        .execute_sql(
            "SELECT id FROM people WHERE name NOT LIKE '%o%' AND name NOT ILIKE 'é%' ORDER BY id;",
        )
        .unwrap();
    // NULL never matches LIKE or NOT LIKE.
    assert_eq!(ids(&rows[0]), vec![1, 2, 5, 6, 7]);

    let not_ilike = engine
        .execute_sql("SELECT id FROM people WHERE name NOT ILIKE 'a%' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&not_ilike[0]), vec![4, 5, 9]);
}

#[test]
fn like_works_in_joins_ctes_updates_and_deletes() {
    let mut engine = seeded_engine();

    let joined = engine
        .execute_sql(
            "SELECT u.id FROM people u JOIN orders o ON u.id = o.user_id
             WHERE u.name ILIKE 'al%' ORDER BY u.id;",
        )
        .unwrap();
    assert_eq!(ids(&joined[0]), vec![1, 3]);

    let cte = engine
        .execute_sql(
            "WITH filtered AS (SELECT id, name FROM people WHERE name LIKE 'a%')
             SELECT id FROM filtered WHERE name ILIKE 'alice%' ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&cte[0]), vec![3]);

    engine
        .execute_sql("UPDATE people SET name = 'Bobby' WHERE name LIKE 'b_b';")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 'Bobby';")
        .unwrap();
    assert_eq!(ids(&updated[0]), vec![4]);

    engine
        .execute_sql("DELETE FROM people WHERE name LIKE '100\\%';")
        .unwrap();
    let remaining = engine
        .execute_sql("SELECT id FROM people WHERE id = 5;")
        .unwrap();
    assert_eq!(ids(&remaining[0]), Vec::<i64>::new());
}

#[test]
fn like_rejects_non_text_columns_and_missing_patterns() {
    let mut engine = seeded_engine();
    let err = engine
        .execute_sql("SELECT id FROM people WHERE id LIKE '1%';")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT id FROM people WHERE name LIKE 123;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}
