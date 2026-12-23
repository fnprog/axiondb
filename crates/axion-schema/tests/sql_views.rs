use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_views").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL, active BOOL NOT NULL);
             INSERT INTO users VALUES
                (1, 'alice', 'eng', true), (2, 'bob', 'eng', true),
                (3, 'carol', 'sales', false), (4, 'dave', 'sales', true),
                (5, 'O''Brien', 'ops', true);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO orders VALUES (10, 1, 100), (11, 1, 40), (12, 2, 70), (13, 4, 25);",
        )
        .unwrap();
    engine
}

#[test]
fn create_query_replace_and_drop_views() {
    let mut env = SimEnv::new(1511, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    engine
        .execute_sql(
            "CREATE VIEW active_users AS
             SELECT id, name, dept FROM users WHERE active = true;",
        )
        .unwrap();
    assert_eq!(engine.list_views().unwrap(), vec!["active_users".to_string()]);
    assert!(engine.get_view_sql("active_users").unwrap().is_some());

    let result = engine
        .execute_sql("SELECT * FROM active_users ORDER BY id;")
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].0, "id");
            assert_eq!(columns[1].0, "name");
            assert_eq!(rows.len(), 4);
            assert_eq!(rows[0], vec![Value::Int(1), Value::Text("alice".into()), Value::Text("eng".into())]);
            assert_eq!(rows[3][1], Value::Text("O'Brien".into()));
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Filtering, joins, subqueries, and aliases over a view.
    let filtered = engine
        .execute_sql(
            "SELECT u.name, o.amount
             FROM active_users u JOIN orders o ON u.id = o.user_id
             WHERE o.amount >= 50 ORDER BY o.amount DESC;",
        )
        .unwrap();
    assert_eq!(rows(&filtered[0]).len(), 2);
    assert_eq!(rows(&filtered[0])[0][1], Value::Int(100));

    let subquery = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE id IN (SELECT id FROM active_users WHERE dept = 'eng')
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(rows(&subquery[0]).len(), 2);

    // CREATE OR REPLACE changes the definition.
    engine
        .execute_sql(
            "CREATE OR REPLACE VIEW active_users AS
             SELECT id, name FROM users WHERE dept = 'sales';",
        )
        .unwrap();
    let replaced = engine
        .execute_sql("SELECT * FROM active_users ORDER BY id;")
        .unwrap();
    match &replaced[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns.len(), 2);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][1], Value::Text("carol".into()));
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // IF NOT EXISTS is a no-op; duplicate creation errors.
    engine
        .execute_sql("CREATE VIEW IF NOT EXISTS active_users AS SELECT id FROM users;")
        .unwrap();
    let err = engine
        .execute_sql("CREATE VIEW active_users AS SELECT id FROM users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ViewAlreadyExists(_)));

    // Name conflict with a table.
    let err = engine
        .execute_sql("CREATE VIEW users AS SELECT id FROM users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    engine.execute_sql("DROP VIEW active_users;").unwrap();
    assert!(engine.list_views().unwrap().is_empty());
    let err = engine
        .execute_sql("DROP VIEW active_users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ViewNotFound(_)));
    engine
        .execute_sql("DROP VIEW IF EXISTS active_users;")
        .unwrap();
}

#[test]
fn views_support_aggregates_set_ops_ctes_ordering_and_persistence() {
    let mut env = SimEnv::new(1512, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    engine
        .execute_sql(
            "CREATE VIEW dept_totals AS
             SELECT dept, COUNT(*) AS n, SUM(amount) AS total
             FROM orders o JOIN users u ON o.user_id = u.id
             GROUP BY dept
             ORDER BY total DESC
             LIMIT 2;
             CREATE VIEW ids AS
             SELECT id FROM users WHERE dept = 'eng'
             UNION
             SELECT user_id FROM orders;
             CREATE VIEW with_cte AS
             WITH eng AS (SELECT id FROM users WHERE dept = 'eng')
             SELECT id FROM eng WHERE id > 1;
             CREATE VIEW top_user AS
             SELECT name FROM users ORDER BY id DESC LIMIT 1;",
        )
        .unwrap();

    let totals = engine
        .execute_sql("SELECT * FROM dept_totals ORDER BY dept;")
        .unwrap();
    assert_eq!(
        rows(&totals[0]),
        &vec![
            vec![
                Value::Text("eng".into()),
                Value::Int(3),
                Value::Int(210),
            ],
            vec![
                Value::Text("sales".into()),
                Value::Int(1),
                Value::Int(25),
            ],
        ]
    );

    let ids = engine
        .execute_sql("SELECT id FROM ids ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&ids[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(4)],
        ]
    );

    let with_cte = engine
        .execute_sql("SELECT id FROM with_cte ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&with_cte[0]), &vec![vec![Value::Int(2)]]);

    let top = engine
        .execute_sql("SELECT * FROM top_user;")
        .unwrap();
    assert_eq!(rows(&top[0]), &vec![vec![Value::Text("O'Brien".into())]]);

    // A view referencing another view.
    engine
        .execute_sql(
            "CREATE VIEW v1 AS SELECT id, dept FROM users WHERE active = true;
             CREATE VIEW v2 AS SELECT id FROM v1 WHERE dept = 'eng';",
        )
        .unwrap();
    let nested = engine
        .execute_sql("SELECT id FROM v2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&nested[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    // Views persist across engine reopen (WAL replay).
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_views").unwrap();
    assert!(reopened.list_views().unwrap().contains(&"v2".to_string()));
    let persisted = reopened
        .execute_sql("SELECT id FROM v2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
}

#[test]
fn cyclic_views_are_rejected_without_poisoning_followup_queries() {
    let mut env = SimEnv::new(1513, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    engine
        .execute_sql(
            "CREATE VIEW cycle_a AS SELECT * FROM cycle_b;
             CREATE VIEW cycle_b AS SELECT * FROM cycle_a;",
        )
        .unwrap();
    let err = engine.execute_sql("SELECT * FROM cycle_a;").unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // Depth counter resets after the error.
    engine
        .execute_sql("CREATE VIEW ok_view AS SELECT id FROM users;")
        .unwrap();
    let ok = engine.execute_sql("SELECT id FROM ok_view ORDER BY id LIMIT 1;").unwrap();
    assert_eq!(rows(&ok[0]), &vec![vec![Value::Int(1)]]);
}
