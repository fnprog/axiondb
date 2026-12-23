use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn columns(result: &QueryResult) -> &Vec<(String, axion_schema::ColumnType)> {
    match result {
        QueryResult::Rows { columns, .. } => columns,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(2511, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_scalar_functions").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, dept TEXT, balance INT, ratio FLOAT);
             INSERT INTO users VALUES
                (1, 'Alice', 'eng', -25, 3.14159),
                (2, 'Bob', 'sales', 10, 2.5),
                (3, NULL, 'eng', 0, NULL);",
        )
        .unwrap();
    engine
}

#[test]
fn scalar_functions_evaluate_types_nulls_aliases_and_order() {
    let mut engine = seeded_engine();
    let result = engine
        .execute_sql(
            "SELECT id,
                    LOWER(name) AS lower_name,
                    UPPER(name) AS upper_name,
                    LENGTH(name) AS len,
                    ABS(balance) AS absolute,
                    ROUND(ratio, 2) AS rounded,
                    COALESCE(name, 'unknown') AS display
             FROM users ORDER BY id;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 3);
            assert_eq!(
                rows[0],
                vec![
                    Value::Int(1),
                    Value::Text("alice".into()),
                    Value::Text("ALICE".into()),
                    Value::Int(5),
                    Value::Int(25),
                    Value::Float(3.14),
                    Value::Text("Alice".into()),
                ]
            );
            assert_eq!(
                rows[1],
                vec![
                    Value::Int(2),
                    Value::Text("bob".into()),
                    Value::Text("BOB".into()),
                    Value::Int(3),
                    Value::Int(10),
                    Value::Float(2.5),
                    Value::Text("Bob".into()),
                ]
            );
            assert_eq!(rows[2][1], Value::Null);
            assert_eq!(rows[2][2], Value::Null);
            assert_eq!(rows[2][3], Value::Null);
            assert_eq!(rows[2][4], Value::Int(0));
            assert_eq!(rows[2][5], Value::Null);
            assert_eq!(rows[2][6], Value::Text("unknown".into()));
        }
        other => panic!("unexpected result: {other:?}"),
    }
    assert_eq!(columns(&result[0])[1].0, "lower_name");

    // Ordering by scalar alias + limit.
    let ordered = engine
        .execute_sql(
            "SELECT id, UPPER(name) AS un FROM users ORDER BY un DESC LIMIT 2;",
        )
        .unwrap();
    assert_eq!(
        rows(&ordered[0]),
        &vec![
            vec![Value::Int(2), Value::Text("BOB".into())],
            vec![Value::Int(1), Value::Text("ALICE".into())],
        ]
    );

    // Literal arguments and nested scalar expressions as args.
    let literals = engine
        .execute_sql(
            "SELECT LOWER('MiXeD') AS a, LENGTH('héllo') AS b, ABS(-7) AS c,
                    ROUND(-1.236, 1) AS d, COALESCE(NULL, NULL, 'fallback') AS e
             FROM users WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&literals[0]),
        &vec![vec![
            Value::Text("mixed".into()),
            Value::Int(5),
            Value::Int(7),
            Value::Float(-1.2),
            Value::Text("fallback".into()),
        ]]
    );

    // Scalar functions in grouped queries over grouped columns.
    let grouped = engine
        .execute_sql(
            "SELECT UPPER(dept) AS d, COUNT(*) AS n, SUM(balance) AS total
             FROM users GROUP BY dept ORDER BY d;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![
                Value::Text("ENG".into()),
                Value::Int(2),
                Value::Int(-25),
            ],
            vec![
                Value::Text("SALES".into()),
                Value::Int(1),
                Value::Int(10),
            ],
        ]
    );

    // Scalar functions in CTE/INSERT SELECT.
    engine
        .execute_sql(
            "CREATE TABLE cleaned (id INT PRIMARY KEY, label TEXT);
             INSERT INTO cleaned
             SELECT id, COALESCE(LOWER(name), 'unknown') FROM users WHERE id <= 2;",
        )
        .unwrap();
    let cleaned = engine
        .execute_sql("SELECT id, label FROM cleaned ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&cleaned[0]),
        &vec![
            vec![Value::Int(1), Value::Text("alice".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
        ]
    );
}

#[test]
fn scalar_function_errors_for_unknown_names_arity_and_types() {
    let mut engine = seeded_engine();
    assert!(matches!(
        engine.execute_sql("SELECT nope(name) FROM users;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT LOWER(name, name) FROM users;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT LOWER(balance) FROM users;"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT ABS(name) FROM users;"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT LOWER(name) FROM users GROUP BY dept;"),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn scalar_functions_work_in_where_joins_and_dml() {
    let mut engine = seeded_engine();

    let by_lower = engine
        .execute_sql("SELECT id FROM users WHERE LOWER(name) = 'alice';")
        .unwrap();
    assert_eq!(rows(&by_lower[0]), &vec![vec![Value::Int(1)]]);

    let by_length = engine
        .execute_sql("SELECT id FROM users WHERE LENGTH(name) >= 3 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&by_length[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let by_abs = engine
        .execute_sql("SELECT id FROM users WHERE ABS(balance) >= 10 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&by_abs[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let by_round = engine
        .execute_sql("SELECT id FROM users WHERE ROUND(ratio, 1) = 3.1;")
        .unwrap();
    assert_eq!(rows(&by_round[0]), &vec![vec![Value::Int(1)]]);

    // NULL results never match.
    let nulls = engine
        .execute_sql("SELECT id FROM users WHERE LOWER(name) != 'x';")
        .unwrap();
    assert_eq!(rows(&nulls[0]).len(), 2);

    // Join + scalar predicate.
    engine
        .execute_sql(
            "CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL);
             INSERT INTO orders VALUES (10, 1), (11, 2);",
        )
        .unwrap();
    let joined = engine
        .execute_sql(
            "SELECT o.id FROM orders o JOIN users u ON o.user_id = u.id
             WHERE UPPER(u.name) = 'BOB';",
        )
        .unwrap();
    assert_eq!(rows(&joined[0]), &vec![vec![Value::Int(11)]]);

    // UPDATE/DELETE with scalar predicates.
    engine
        .execute_sql("UPDATE users SET dept = 'lead' WHERE UPPER(name) = 'ALICE';")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT dept FROM users WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Text("lead".into())]]);
    engine
        .execute_sql("DELETE FROM users WHERE LENGTH(name) = 3;")
        .unwrap();
    let remaining = engine
        .execute_sql("SELECT id FROM users ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&remaining[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)]]
    );

    assert!(matches!(
        engine.execute_sql("SELECT id FROM users WHERE LOWER(balance) = 'x';"),
        Err(SchemaError::TypeMismatch { .. })
    ));
}
