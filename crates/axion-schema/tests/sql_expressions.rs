use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_expr").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                dept TEXT,
                qty INT,
                price FLOAT,
                discount INT,
                active BOOL
             );
             INSERT INTO items VALUES
                (1, 'apple', 'eng', 10, 2.5, 1, true),
                (2, 'banana', 'eng', 3, 4.0, 0, true),
                (3, 'cherry', 'sales', NULL, 1.5, 2, false),
                (4, 'date', 'sales', 8, 10.0, 5, true),
                (5, 'elder', 'ops', 0, 3.0, 0, false);",
        )
        .unwrap();
    engine
}

#[test]
fn arithmetic_expressions_projection_where_order_and_null_propagation() {
    let mut env = SimEnv::new(1801, FaultConfig::lossless());
    let mut engine = seeded(&mut env);

    let result = engine
        .execute_sql(
            "SELECT id, qty + 2 AS plus, qty - 1 AS minus, qty * 2 AS doubled,
                    qty / 2 AS half, price * qty AS total, price / 2 AS half_price
             FROM items
             WHERE qty * price >= 12
             ORDER BY qty * price DESC;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].1, ColumnType::Int);
            assert_eq!(columns[1].1, ColumnType::Int);
            assert_eq!(columns[4].1, ColumnType::Int);
            assert_eq!(columns[5].1, ColumnType::Float);
            assert_eq!(columns[6].1, ColumnType::Float);
            // id 4: 80, id 1: 25, id 2: 12
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0][0], Value::Int(4));
            assert_eq!(rows[0][1], Value::Int(10));
            assert_eq!(rows[0][2], Value::Int(7));
            assert_eq!(rows[0][3], Value::Int(16));
            assert_eq!(rows[0][4], Value::Int(4));
            assert_eq!(rows[0][5], Value::Float(80.0));
            assert_eq!(rows[0][6], Value::Float(5.0));
            assert_eq!(rows[1][0], Value::Int(1));
            assert_eq!(rows[1][4], Value::Int(5));
            assert_eq!(rows[1][5], Value::Float(25.0));
            // id 5: qty 0, price 3 => 0 not > 12
            assert_eq!(rows[2][0], Value::Int(2));
            assert_eq!(rows[2][4], Value::Int(1));
            assert_eq!(rows[2][5], Value::Float(12.0));
        }
        other => panic!("unexpected: {other:?}"),
    }

    // NULL operands propagate through arithmetic; WHERE comparisons exclude NULL.
    let nulls = engine
        .execute_sql(
            "SELECT id, qty + 1 AS a, qty * price AS b, qty / 2 AS c
             FROM items WHERE id = 3;",
        )
        .unwrap();
    assert_eq!(
        rows(&nulls[0]),
        &vec![vec![
            Value::Int(3),
            Value::Null,
            Value::Null,
            Value::Null
        ]]
    );
    let literal_null = engine
        .execute_sql("SELECT qty + NULL AS n FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&literal_null[0]), &vec![vec![Value::Null]]);
    let filtered_null = engine
        .execute_sql("SELECT id FROM items WHERE qty * price > 0 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&filtered_null[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(4)]
        ]
    );

    // ORDER BY arithmetic without projection aliases (fast path).
    let ordered = engine
        .execute_sql("SELECT id FROM items WHERE qty IS NOT NULL ORDER BY qty + id DESC;")
        .unwrap();
    assert_eq!(
        rows(&ordered[0]),
        &vec![
            vec![Value::Int(4)],
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(5)],
        ]
    );

    // Parenthesized arithmetic preserves precedence.
    let precedence = engine
        .execute_sql("SELECT (2 + 3) * 4 AS a, 2 + 3 * 4 AS b FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&precedence[0]),
        &vec![vec![Value::Int(20), Value::Int(14)]]
    );

    // Nested scalar calls and unary minus.
    let nested = engine
        .execute_sql(
            "SELECT ABS(qty - 12) + 1 AS x, -price AS neg FROM items WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&nested[0]),
        &vec![vec![Value::Int(3), Value::Float(-2.5)]]
    );
}

#[test]
fn division_by_zero_and_invalid_arithmetic_errors() {
    let mut env = SimEnv::new(1802, FaultConfig::lossless());
    let mut engine = seeded(&mut env);

    for sql in [
        "SELECT qty / 0 FROM items WHERE id = 1;",
        "SELECT price / 0.0 FROM items WHERE id = 1;",
        "SELECT id FROM items WHERE qty / 0 > 1;",
        "SELECT qty / 0 FROM items WHERE id = 5;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(&err, SchemaError::ParseError(msg) if msg.contains("division by zero")),
            "unexpected error for {sql}: {err:?}"
        );
    }
    // NULL short-circuits division so null propagates instead of erroring.
    let null_div = engine
        .execute_sql("SELECT NULL / 0 AS x FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&null_div[0]), &vec![vec![Value::Null]]);

    // Invalid operand types are rejected at bind/validation time.
    assert!(engine
        .execute_sql("SELECT name + 1 FROM items;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT id FROM items WHERE name * 2 > 1;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT -name FROM items;")
        .is_err());
}

#[test]
fn case_expressions_searched_simple_nested_and_lazy() {
    let mut env = SimEnv::new(1803, FaultConfig::lossless());
    let mut engine = seeded(&mut env);

    let searched = engine
        .execute_sql(
            "SELECT id,
                CASE
                    WHEN qty IS NULL THEN 'missing'
                    WHEN qty >= 10 THEN 'large'
                    WHEN qty >= 1 THEN 'small'
                    ELSE 'zero'
                END AS bucket
             FROM items ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&searched[0]),
        &vec![
            vec![Value::Int(1), Value::Text("large".into())],
            vec![Value::Int(2), Value::Text("small".into())],
            vec![Value::Int(3), Value::Text("missing".into())],
            vec![Value::Int(4), Value::Text("small".into())],
            vec![Value::Int(5), Value::Text("zero".into())],
        ]
    );

    let simple = engine
        .execute_sql(
            "SELECT id,
                CASE dept
                    WHEN 'eng' THEN 1
                    WHEN 'sales' THEN 2
                END AS code
             FROM items ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&simple[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(1)],
            vec![Value::Int(3), Value::Int(2)],
            vec![Value::Int(4), Value::Int(2)],
            vec![Value::Int(5), Value::Null],
        ]
    );

    // Nested CASE, boolean logic, and CASE in WHERE/ORDER BY.
    let nested = engine
        .execute_sql(
            "SELECT id,
                CASE
                    WHEN active AND (qty IS NULL OR qty > 5) THEN
                        CASE WHEN dept = 'eng' THEN 100 ELSE 200 END
                    WHEN NOT active THEN 0
                    ELSE 50
                END AS score
             FROM items
             WHERE CASE WHEN active THEN 1 ELSE 0 END = 1
             ORDER BY CASE WHEN qty IS NULL THEN 1 ELSE 0 END, score DESC, id;",
        )
        .unwrap();
    assert_eq!(
        rows(&nested[0]),
        &vec![
            vec![Value::Int(4), Value::Int(200)],
            vec![Value::Int(1), Value::Int(100)],
            vec![Value::Int(2), Value::Int(50)],
        ]
    );

    // Only the selected branch is evaluated (no division by zero on qty = 0).
    let lazy = engine
        .execute_sql(
            "SELECT id, CASE WHEN qty = 0 THEN 0 ELSE 100 / qty END AS safe
             FROM items WHERE id IN (1, 5) ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&lazy[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(5), Value::Int(0)],
        ]
    );

    // CASE condition must be boolean.
    assert!(engine
        .execute_sql("SELECT CASE WHEN qty THEN 1 ELSE 0 END FROM items;")
        .is_err());
    // CASE branch type mismatch is rejected.
    assert!(engine
        .execute_sql("SELECT CASE WHEN active THEN 1 ELSE 'x' END FROM items;")
        .is_err());
}

#[test]
fn cast_syntax_types_and_errors() {
    let mut env = SimEnv::new(1804, FaultConfig::lossless());
    let mut engine = seeded(&mut env);

    let result = engine
        .execute_sql(
            "SELECT CAST('42' AS INT) AS a,
                    '3.5'::FLOAT AS b,
                    CAST(price AS INT) AS c,
                    qty::TEXT AS d,
                    CAST(1 AS BOOL) AS e,
                    CAST('2024-02-03' AS DATE) AS f,
                    CAST(TIMESTAMP '2024-02-03 04:05:06' AS TEXT) AS g,
                    '7'::TEXT::INT AS h
             FROM items WHERE id = 1;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].1, ColumnType::Int);
            assert_eq!(columns[1].1, ColumnType::Float);
            assert_eq!(columns[2].1, ColumnType::Int);
            assert_eq!(columns[3].1, ColumnType::Text);
            assert_eq!(columns[4].1, ColumnType::Bool);
            assert_eq!(columns[5].1, ColumnType::Date);
            assert_eq!(columns[6].1, ColumnType::Text);
            assert_eq!(
                rows,
                &vec![vec![
                    Value::Int(42),
                    Value::Float(3.5),
                    Value::Int(2),
                    Value::Text("10".into()),
                    Value::Bool(true),
                    Value::Date(19756),
                    Value::Text("2024-02-03 04:05:06".into()),
                    Value::Int(7),
                ]]
            );
        }
        other => panic!("unexpected: {other:?}"),
    }

    let conversions = engine
        .execute_sql(
            "SELECT CAST('0' AS BOOL) AS f, CAST(0 AS BOOL) AS z,
                    CAST('false' AS BOOL) AS f2, CAST(true AS INT) AS t,
                    CAST(false AS TEXT) AS ft, CAST(NULL AS INT) AS n
             FROM items WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&conversions[0]),
        &vec![vec![
            Value::Bool(false),
            Value::Bool(false),
            Value::Bool(false),
            Value::Int(1),
            Value::Text("false".into()),
            Value::Null,
        ]]
    );

    // CAST in WHERE/ORDER BY.
    let filtered = engine
        .execute_sql("SELECT id FROM items WHERE qty::FLOAT / 2 > 1 ORDER BY CAST(price AS INT) DESC, id;")
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(4)],
            vec![Value::Int(2)],
            vec![Value::Int(1)],
        ]
    );

    // Invalid conversions and unsupported types error.
    assert!(engine
        .execute_sql("SELECT CAST('abc' AS INT) FROM items WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT CAST(name AS INT) FROM items WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT CAST(1 AS NOT_A_TYPE) FROM items WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT CAST(1e300 AS INT) FROM items WHERE id = 1;")
        .is_err());
}

#[test]
fn expressions_in_group_by_joins_and_views() {
    let mut env = SimEnv::new(1805, FaultConfig::lossless());
    let mut engine = seeded(&mut env);
    engine
        .execute_sql(
            "CREATE TABLE depts (code INT PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO depts VALUES (1, 'eng'), (2, 'sales'), (3, 'ops');",
        )
        .unwrap();

    // Grouped projection with CASE bucket and GROUP BY expression.
    let grouped = engine
        .execute_sql(
            "SELECT CASE WHEN qty IS NULL THEN 'missing'
                         WHEN qty >= 5 THEN 'big'
                         ELSE 'little' END AS bucket,
                    COUNT(*) AS n, SUM(qty) AS total
             FROM items
             GROUP BY CASE WHEN qty IS NULL THEN 'missing'
                           WHEN qty >= 5 THEN 'big'
                           ELSE 'little' END
             ORDER BY bucket;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![Value::Text("big".into()), Value::Int(2), Value::Int(18)],
            vec![Value::Text("little".into()), Value::Int(2), Value::Int(3)],
            vec![Value::Text("missing".into()), Value::Int(1), Value::Null],
        ]
    );

    // Arithmetic in a join condition's WHERE and projection.
    let joined = engine
        .execute_sql(
            "SELECT i.id, d.code * 10 + i.qty AS tag
             FROM items i JOIN depts d ON i.dept = d.name
             WHERE d.code > 1 AND (i.qty + 1) * 2 >= 2
             ORDER BY i.id;",
        )
        .unwrap();
    assert_eq!(
        rows(&joined[0]),
        &vec![
            vec![Value::Int(4), Value::Int(28)],
            vec![Value::Int(5), Value::Int(30)],
        ]
    );

    // New expressions work inside persisted views and nested views.
    engine
        .execute_sql(
            "CREATE VIEW expr_view AS
             SELECT id, qty + 1 AS q1, CASE WHEN active THEN 'on' ELSE 'off' END AS state,
                    CAST(price AS INT) AS ip
             FROM items;
             CREATE VIEW expr_view2 AS
             SELECT id, q1 * 2 AS q2 FROM expr_view WHERE state = 'on' ORDER BY id;",
        )
        .unwrap();
    let via_view = engine
        .execute_sql("SELECT id, q2 FROM expr_view2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&via_view[0]),
        &vec![
            vec![Value::Int(1), Value::Int(22)],
            vec![Value::Int(2), Value::Int(8)],
            vec![Value::Int(4), Value::Int(18)],
        ]
    );

    // Set operation ORDER BY expression.
    let set_order = engine
        .execute_sql(
            "SELECT id + 1 AS v FROM items WHERE id = 1
             UNION ALL
             SELECT id + 1 AS v FROM items WHERE id = 4
             ORDER BY v + 1 DESC;",
        )
        .unwrap();
    assert_eq!(
        rows(&set_order[0]),
        &vec![vec![Value::Int(5)], vec![Value::Int(2)]]
    );
}
