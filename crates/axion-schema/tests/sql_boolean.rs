use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn ids(result: &QueryResult) -> Vec<i64> {
    rows(result)
        .iter()
        .map(|row| match row[0] {
            Value::Int(v) => v,
            ref other => panic!("expected int id, got {other:?}"),
        })
        .collect()
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(2811, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_boolean").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);
             INSERT INTO t VALUES
                (1, 1, 'x'), (2, 2, 'y'), (3, NULL, 'x'), (4, 1, NULL);
             CREATE TABLE u (id INT PRIMARY KEY, tid INT NOT NULL);
             INSERT INTO u VALUES (10, 1), (11, 2), (12, 4);",
        )
        .unwrap();
    engine
}

#[test]
fn or_and_not_precedence_parentheses_and_three_valued_logic() {
    let mut engine = seeded_engine();

    let precedence = engine
        .execute_sql("SELECT id FROM t WHERE id = 1 OR id = 2 AND b = 'y' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&precedence[0]), vec![1, 2]);

    let parens = engine
        .execute_sql("SELECT id FROM t WHERE (id = 1 OR id = 2) AND b = 'y' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&parens[0]), vec![2]);

    let not_group = engine
        .execute_sql("SELECT id FROM t WHERE NOT (id = 1 OR b = 'y') ORDER BY id;")
        .unwrap();
    // id=4 has b=NULL -> unknown, so it must not pass NOT(...).
    assert_eq!(ids(&not_group[0]), vec![3]);

    let not_cmp = engine
        .execute_sql("SELECT id FROM t WHERE NOT (a = 1) ORDER BY id;")
        .unwrap();
    // NULL a (id=3) stays unknown; id=1/4 have a=1.
    assert_eq!(ids(&not_cmp[0]), vec![2]);

    let or_null = engine
        .execute_sql("SELECT id FROM t WHERE a = 1 OR a IS NULL ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&or_null[0]), vec![1, 3, 4]);

    let not_and = engine
        .execute_sql(
            "SELECT id FROM t WHERE NOT (id < 3 AND b IS NOT NULL) ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&not_and[0]), vec![3, 4]);

    let double_not = engine
        .execute_sql("SELECT id FROM t WHERE NOT NOT (a = 1) ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&double_not[0]), vec![1, 4]);

    let grouped = engine
        .execute_sql(
            "SELECT id FROM t WHERE (id = 1 OR id = 2) OR (id = 4 AND a = 1) ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&grouped[0]), vec![1, 2, 4]);
}

#[test]
fn boolean_predicates_compose_with_functions_joins_ctes_and_subqueries() {
    let mut engine = seeded_engine();

    let with_like_in_between = engine
        .execute_sql(
            "SELECT id FROM t
             WHERE (b LIKE 'x%' AND id BETWEEN 1 AND 4)
                OR (a IN (2, 99) AND id <> 4)
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&with_like_in_between[0]), vec![1, 2, 3]);

    let with_scalar = engine
        .execute_sql(
            "SELECT id FROM t WHERE LOWER(b) = 'x' OR ABS(a) = 2 ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&with_scalar[0]), vec![1, 2, 3]);

    let joined = engine
        .execute_sql(
            "SELECT t.id FROM t JOIN u ON u.tid = t.id
             WHERE (t.id = 1 AND u.id = 10) OR t.id = 4 ORDER BY t.id;",
        )
        .unwrap();
    assert_eq!(ids(&joined[0]), vec![1, 4]);

    let cte = engine
        .execute_sql(
            "WITH picked AS (SELECT id FROM t WHERE (a = 1 OR a = 2) AND id > 1)
             SELECT id FROM picked ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&cte[0]), vec![2, 4]);

    let subquery = engine
        .execute_sql(
            "SELECT id FROM t
             WHERE id IN (SELECT tid FROM u) AND NOT (id = 2)
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&subquery[0]), vec![1, 4]);

    let not_exists = engine
        .execute_sql(
            "SELECT id FROM t
             WHERE NOT EXISTS (SELECT tid FROM u WHERE u.tid = t.id)
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(ids(&not_exists[0]), vec![3]);

    // UPDATE/DELETE use bound complex predicates.
    engine
        .execute_sql(
            "UPDATE t SET b = 'z' WHERE id = 1 OR (a = 2 AND b = 'y');",
        )
        .unwrap();
    let updated = engine
        .execute_sql("SELECT id FROM t WHERE b = 'z' ORDER BY id;")
        .unwrap();
    assert_eq!(ids(&updated[0]), vec![1, 2]);

    engine
        .execute_sql("DELETE FROM t WHERE (id = 3 OR id = 4) AND b IS NULL OR id = 3;")
        .unwrap();
    let remaining = engine
        .execute_sql("SELECT id FROM t ORDER BY id;")
        .unwrap();
    // Precedence: ((id=3 OR id=4) AND b IS NULL) OR id=3 -> deletes 3 and 4.
    assert_eq!(ids(&remaining[0]), vec![1, 2]);
}
