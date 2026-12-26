use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let result = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&result[0]).clone()
}

fn seeded(seed: u64, name: &str) -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, name).unwrap();
    engine
        .execute_sql(
            "CREATE TABLE accounts (
                id INT PRIMARY KEY,
                balance INT NOT NULL,
                delta INT,
                name TEXT NOT NULL
             );
             INSERT INTO accounts VALUES
                (1, 100, 5, 'alice'),
                (2, 50, -5, 'bob'),
                (3, 0, NULL, 'carol');",
        )
        .unwrap();
    engine
}

#[test]
fn update_set_arithmetic_column_and_scalar_expressions() {
    let mut engine = seeded(9401, "sql_gap_update_expr");
    engine
        .execute_sql(
            "UPDATE accounts SET balance = balance - 1 WHERE id = 1;
             UPDATE accounts SET balance = balance + delta WHERE id = 2;
             UPDATE accounts SET balance = balance * 2 + 1 WHERE id = 3;
             UPDATE accounts SET name = UPPER(name), balance = ABS(balance - 10) WHERE id = 2;",
        )
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, balance, name FROM accounts ORDER BY id;"),
        vec![
            vec![Value::Int(1), Value::Int(99), Value::Text("alice".into())],
            vec![Value::Int(2), Value::Int(35), Value::Text("BOB".into())],
            vec![Value::Int(3), Value::Int(1), Value::Text("carol".into())],
        ]
    );

    // All RHS expressions observe the pre-update row (swap semantics).
    engine
        .execute_sql("UPDATE accounts SET balance = delta, delta = balance WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT balance, delta FROM accounts WHERE id = 1;"),
        vec![vec![Value::Int(5), Value::Int(99)]]
    );

    // NULL propagation and CASE/CAST/COALESCE in UPDATE SET.
    engine
        .execute_sql(
            "UPDATE accounts SET
                balance = CASE WHEN balance > 10 THEN balance + 1 ELSE 0 END,
                name = CAST(id AS TEXT)
             WHERE id = 2;
             UPDATE accounts SET delta = COALESCE(delta, 0) + 10 WHERE id = 3;
             UPDATE accounts SET delta = delta + 1 WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, balance, delta, name FROM accounts ORDER BY id;"),
        vec![
            vec![
                Value::Int(1),
                Value::Int(5),
                Value::Int(100),
                Value::Text("alice".into())
            ],
            vec![
                Value::Int(2),
                Value::Int(36),
                Value::Int(-5),
                Value::Text("2".into())
            ],
            vec![
                Value::Int(3),
                Value::Int(1),
                Value::Int(10),
                Value::Text("carol".into())
            ],
        ]
    );
}

#[test]
fn aggregate_expressions_arithmetic_scalar_cast_case() {
    let mut engine = seeded(9402, "sql_gap_agg_expr");
    let result = query(
        &mut engine,
        "SELECT SUM(balance) + 1,
                COUNT(*) * 2,
                COALESCE(SUM(delta), 0),
                CAST(SUM(balance) AS TEXT),
                SUM(balance) / COUNT(*),
                MIN(balance) + MAX(balance),
                AVG(balance) * 2
         FROM accounts;",
    );
    assert_eq!(
        result,
        vec![vec![
            Value::Int(151),
            Value::Int(6),
            Value::Int(0),
            Value::Text("150".into()),
            Value::Int(50),
            Value::Int(100),
            Value::Float(100.0),
        ]]
    );

    let filtered = query(
        &mut engine,
        "SELECT COUNT(*) + 1, SUM(balance) * 10, COALESCE(AVG(balance), 0)
         FROM accounts WHERE id < 0;",
    );
    assert_eq!(
        filtered,
        vec![vec![Value::Int(1), Value::Null, Value::Float(0.0)]]
    );

    let grouped = query(
        &mut engine,
        "SELECT CASE WHEN id = 2 THEN 'even' ELSE 'odd' END AS parity,
                COUNT(*) + 1 AS n1,
                SUM(balance) + SUM(delta) AS total,
                CASE WHEN SUM(balance) > 100 THEN 'hi' ELSE 'lo' END AS bucket
         FROM accounts GROUP BY CASE WHEN id = 2 THEN 'even' ELSE 'odd' END
         HAVING COALESCE(SUM(balance), 0) >= 0 AND COUNT(*) >= 0
         ORDER BY SUM(balance) DESC;",
    );
    assert_eq!(
        grouped,
        vec![
            vec![
                Value::Text("odd".into()),
                Value::Int(3),
                Value::Int(105),
                Value::Text("lo".into())
            ],
            vec![
                Value::Text("even".into()),
                Value::Int(2),
                Value::Int(45),
                Value::Text("lo".into())
            ],
        ]
    );

    // Aggregate expression in HAVING with alias resolution.
    let having = query(
        &mut engine,
        "SELECT COUNT(*) AS n, SUM(balance) AS total
         FROM accounts
         HAVING n * 2 = 6 AND total + 1 = 151;",
    );
    assert_eq!(having, vec![vec![Value::Int(3), Value::Int(150)]]);

    let order = query(
        &mut engine,
        "SELECT id, balance FROM accounts ORDER BY balance * 2 DESC, id ASC LIMIT 2;",
    );
    assert_eq!(
        order,
        vec![
            vec![Value::Int(1), Value::Int(100)],
            vec![Value::Int(2), Value::Int(50)]
        ]
    );
}

#[test]
fn aggregate_expressions_joins_group_by_and_arguments() {
    let mut env = SimEnv::new(9403, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_gap_agg_join").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE depts (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE emps (id INT PRIMARY KEY, dept_id INT NOT NULL, salary INT, bonus INT);
             INSERT INTO depts VALUES (1, 'eng'), (2, 'ops'), (3, 'empty');
             INSERT INTO emps VALUES
                (1, 1, 100, 10), (2, 1, 200, NULL), (3, 2, 50, 5);",
        )
        .unwrap();

    let joined = query(
        &mut engine,
        "SELECT d.name,
                COUNT(e.id) * 2,
                COALESCE(SUM(e.salary), 0) + 1,
                SUM(CASE WHEN e.bonus IS NULL THEN 0 ELSE e.bonus END),
                SUM(e.salary * 2)
         FROM depts d LEFT JOIN emps e ON d.id = e.dept_id
         GROUP BY d.name
         ORDER BY d.name;",
    );
    assert_eq!(
        joined,
        vec![
            vec![
                Value::Text("empty".into()),
                Value::Int(0),
                Value::Int(1),
                Value::Int(0),
                Value::Null
            ],
            vec![
                Value::Text("eng".into()),
                Value::Int(4),
                Value::Int(301),
                Value::Int(10),
                Value::Int(600)
            ],
            vec![
                Value::Text("ops".into()),
                Value::Int(2),
                Value::Int(51),
                Value::Int(5),
                Value::Int(100)
            ],
        ]
    );
}

#[test]
fn scalar_subqueries_in_projection_uncorrelated_and_correlated() {
    let mut env = SimEnv::new(9404, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_gap_subquery").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');
             INSERT INTO orders VALUES (10, 1, 30), (11, 1, 50), (12, 2, 80);",
        )
        .unwrap();
    let result = query(
        &mut engine,
        "SELECT u.id,
                u.name,
                (SELECT MAX(o.amount) FROM orders o) AS max_all,
                (SELECT SUM(o.amount) FROM orders o WHERE o.user_id = u.id) AS total,
                (SELECT COUNT(*) FROM orders o WHERE o.user_id = u.id) + 1 AS n_plus,
                COALESCE((SELECT MIN(o.amount) FROM orders o WHERE o.user_id = u.id), -1) AS min_or
         FROM users u ORDER BY u.id;",
    );
    assert_eq!(
        result,
        vec![
            vec![
                Value::Int(1),
                Value::Text("alice".into()),
                Value::Int(80),
                Value::Int(80),
                Value::Int(3),
                Value::Int(30)
            ],
            vec![
                Value::Int(2),
                Value::Text("bob".into()),
                Value::Int(80),
                Value::Int(80),
                Value::Int(2),
                Value::Int(80)
            ],
            vec![
                Value::Int(3),
                Value::Text("carol".into()),
                Value::Int(80),
                Value::Null,
                Value::Int(1),
                Value::Int(-1)
            ],
        ]
    );

    // Scalar subquery returning multiple rows is an error; zero rows yields NULL.
    let multi = engine
        .execute_sql("SELECT (SELECT amount FROM orders) FROM users WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(multi, SchemaError::ParseError(_)));
    assert_eq!(
        query(
            &mut engine,
            "SELECT (SELECT amount FROM orders WHERE user_id = 999) FROM users WHERE id = 1;"
        ),
        vec![vec![Value::Null]]
    );
    let multi_col = engine
        .execute_sql("SELECT (SELECT id, amount FROM orders WHERE id = 10) FROM users WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(multi_col, SchemaError::ParseError(_)));
}

#[test]
fn update_set_scalar_subquery_correlated_and_uncorrelated() {
    let mut env = SimEnv::new(9405, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_gap_update_subq").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, total INT);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES (1, 'alice', 0), (2, 'bob', 0), (3, 'carol', 0);
             INSERT INTO orders VALUES (10, 1, 30), (11, 1, 50), (12, 2, 80);",
        )
        .unwrap();
    engine
        .execute_sql(
            "UPDATE users SET total = COALESCE((SELECT SUM(o.amount) FROM orders o WHERE o.user_id = users.id), 0);",
        )
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, total FROM users ORDER BY id;"),
        vec![
            vec![Value::Int(1), Value::Int(80)],
            vec![Value::Int(2), Value::Int(80)],
            vec![Value::Int(3), Value::Int(0)],
        ]
    );
    engine
        .execute_sql("UPDATE users SET total = (SELECT MAX(amount) FROM orders) WHERE id = 3;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT total FROM users WHERE id = 3;"),
        vec![vec![Value::Int(80)]]
    );
}

#[test]
fn update_set_expressions_preserve_constraints_generated_triggers_rls_history_cdc_txn() {
    let mut env = SimEnv::new(9406, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_gap_update_invariants").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                qty INT NOT NULL CHECK (qty >= 0),
                tag TEXT NOT NULL,
                doubled INT GENERATED ALWAYS AS (qty * 2) STORED,
                WITH SYSTEM_TIME
             );
             CREATE INDEX idx_items_qty ON items (qty);
             CREATE TABLE audit (id INT PRIMARY KEY, old_qty INT NOT NULL, new_qty INT NOT NULL);
             CREATE TRIGGER audit_items AFTER UPDATE ON items FOR EACH ROW
                EXECUTE 'INSERT INTO audit (id, old_qty, new_qty)
                         VALUES (:NEW.id, :OLD.qty, :NEW.qty)';
             INSERT INTO items (id, qty, tag) VALUES (1, 5, 'a'), (2, 10, 'b');",
        )
        .unwrap();

    let cursor = engine.cdc_current_cursor().unwrap();
    engine
        .execute_sql("UPDATE items SET qty = qty + 1, tag = LOWER(tag) WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, qty, tag, doubled FROM items WHERE id = 1;"),
        vec![vec![
            Value::Int(1),
            Value::Int(6),
            Value::Text("a".into()),
            Value::Int(12)
        ]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, old_qty, new_qty FROM audit;"),
        vec![vec![Value::Int(1), Value::Int(5), Value::Int(6)]]
    );
    engine.execute_sql("DROP TRIGGER audit_items;").unwrap();
    let events = engine
        .changes_since(Some("items"), Some(cursor), None)
        .unwrap()
        .events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].old_row.as_ref().unwrap()[1], Value::Int(5));
    assert_eq!(events[0].new_row.as_ref().unwrap()[1], Value::Int(6));
    let history = engine.row_history("items", &Value::Int(1)).unwrap();
    assert_eq!(history.last().unwrap().row, vec![
        Value::Int(1),
        Value::Int(6),
        Value::Text("a".into()),
        Value::Int(12)
    ]);
    assert_eq!(
        query(&mut engine, "SELECT id FROM items WHERE qty = 6;"),
        vec![vec![Value::Int(1)]]
    );

    // CHECK constraint violation (qty = qty - 100) is atomic.
    let err = engine
        .execute_sql("UPDATE items SET qty = qty - 100 WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(
        query(&mut engine, "SELECT qty FROM items WHERE id = 2;"),
        vec![vec![Value::Int(10)]]
    );

    // RLS evaluates the recomputed generated column on the new row: row 1
    // currently has qty=6 and doubled=12. An update to qty+1 would make
    // doubled=14, which violates the RLS predicate doubled=12.
    let filters = vec![axion_schema::RowFilter {
        table: "items".to_string(),
        column: "doubled".to_string(),
        value: Value::Int(12),
    }];
    let denied = engine
        .execute_sql_with_row_filters("UPDATE items SET qty = qty + 1 WHERE id = 1;", &filters)
        .unwrap_err();
    assert!(matches!(denied, SchemaError::PermissionDenied(_)));
    assert_eq!(
        query(&mut engine, "SELECT qty FROM items WHERE id = 1;"),
        vec![vec![Value::Int(6)]]
    );
    engine
        .execute_sql_with_row_filters("UPDATE items SET tag = 'a' WHERE id = 1;", &filters)
        .unwrap();

    // Transaction rollback restores rows, indexes, history, triggers, CDC.
    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql("UPDATE items SET qty = qty + 100 WHERE id = 2;")
        .unwrap();
    engine.execute_sql("ROLLBACK;").unwrap();
    assert_eq!(
        query(&mut engine, "SELECT qty FROM items WHERE id = 2;"),
        vec![vec![Value::Int(10)]]
    );
    assert!(query(&mut engine, "SELECT id FROM items WHERE qty = 110;").is_empty());
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM audit WHERE id = 2;"),
        vec![vec![Value::Int(0)]]
    );
}

#[test]
fn update_set_expressions_foreign_key_cascade_and_generated_pk() {
    let mut env = SimEnv::new(9407, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_gap_update_fk").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (id INT PRIMARY KEY, label TEXT NOT NULL);
             CREATE TABLE children (
                id INT PRIMARY KEY,
                pid INT NOT NULL REFERENCES parents(id) ON UPDATE CASCADE
             );
             INSERT INTO parents VALUES (1, 'one');
             INSERT INTO children VALUES (10, 1), (11, 1);",
        )
        .unwrap();
    engine
        .execute_sql("UPDATE parents SET id = id + 99, label = UPPER(label) WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id, label FROM parents;"),
        vec![vec![Value::Int(100), Value::Text("ONE".into())]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, pid FROM children ORDER BY id;"),
        vec![
            vec![Value::Int(10), Value::Int(100)],
            vec![Value::Int(11), Value::Int(100)]
        ]
    );
}

#[test]
fn expression_errors_are_rejected_cleanly() {
    let mut engine = seeded(9408, "sql_gap_expr_errors");
    assert!(matches!(
        engine.execute_sql("UPDATE accounts SET balance = missing + 1 WHERE id = 1;"),
        Err(SchemaError::ColumnNotFound(_))
    ));
    assert!(matches!(
        engine.execute_sql("UPDATE accounts SET balance = SUM(balance) WHERE id = 1;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("UPDATE accounts SET name = balance + 1 WHERE id = 1;"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT SUM(COUNT(*)) FROM accounts;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT COUNT(*) FROM accounts WHERE SUM(balance) > 0;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT balance, COUNT(*) FROM accounts;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT id FROM accounts ORDER BY SUM(balance);"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT SUM((SELECT 1)) FROM accounts;"),
        Err(SchemaError::ParseError(_))
    ));
}
