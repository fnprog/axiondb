use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, RowFilter, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_mv").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL, active BOOL NOT NULL);
             INSERT INTO users VALUES
                (1, 'alice', 'eng', true), (2, 'bob', 'eng', true),
                (3, 'carol', 'sales', false), (4, 'dave', 'sales', true);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO orders VALUES (10, 1, 100), (11, 1, 40), (12, 2, 70), (13, 4, 25);",
        )
        .unwrap();
    engine
}

#[test]
fn materialized_view_create_query_join_refresh_and_drop() {
    let mut env = SimEnv::new(1701, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    engine
        .execute_sql(
            "CREATE MATERIALIZED VIEW user_totals AS
             SELECT u.id AS user_id, u.name AS name, SUM(o.amount) AS total
             FROM users u JOIN orders o ON u.id = o.user_id
             GROUP BY u.id, u.name;",
        )
        .unwrap();

    // SHOW MATERIALIZED VIEWS lists sorted names.
    let shown = engine
        .execute_sql("SHOW MATERIALIZED VIEWS;")
        .unwrap();
    match &shown[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns, &vec![("materialized_view_name".to_string(), ColumnType::Text)]);
            assert_eq!(rows, &vec![vec![Value::Text("user_totals".into())]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Stored rows are queryable, joinable, and aggregatable like a table.
    let direct = engine
        .execute_sql("SELECT name, total FROM user_totals ORDER BY total DESC;")
        .unwrap();
    assert_eq!(
        rows(&direct[0]),
        &vec![
            vec![Value::Text("alice".into()), Value::Int(140)],
            vec![Value::Text("bob".into()), Value::Int(70)],
            vec![Value::Text("dave".into()), Value::Int(25)],
        ]
    );

    let joined = engine
        .execute_sql(
            "SELECT t.name, o.amount
             FROM user_totals t JOIN orders o ON t.user_id = o.user_id
             WHERE o.amount >= 50 ORDER BY o.amount DESC;",
        )
        .unwrap();
    assert_eq!(rows(&joined[0]).len(), 2);

    let agg = engine
        .execute_sql("SELECT COUNT(*) AS n, SUM(total) AS grand FROM user_totals;")
        .unwrap();
    assert_eq!(
        rows(&agg[0]),
        &vec![vec![Value::Int(3), Value::Int(235)]]
    );

    // Base-table changes automatically maintain the materialized result atomically.
    engine
        .execute_sql("INSERT INTO orders VALUES (14, 1, 1000);")
        .unwrap();
    let fresh = engine
        .execute_sql("SELECT total FROM user_totals WHERE user_id = 1;")
        .unwrap();
    assert_eq!(rows(&fresh[0]), &vec![vec![Value::Int(1140)]]);

    let refresh = engine
        .execute_sql("REFRESH MATERIALIZED VIEW user_totals;")
        .unwrap();
    assert_eq!(
        refresh[0],
        QueryResult::Command {
            tag: "REFRESH MATERIALIZED VIEW".to_string()
        }
    );
    let fresh = engine
        .execute_sql("SELECT total FROM user_totals WHERE user_id = 1;")
        .unwrap();
    assert_eq!(rows(&fresh[0]), &vec![vec![Value::Int(1140)]]);

    // IF NOT EXISTS is a no-op; duplicate creation and bad names error clearly.
    engine
        .execute_sql("CREATE MATERIALIZED VIEW IF NOT EXISTS user_totals AS SELECT id FROM users;")
        .unwrap();
    let err = engine
        .execute_sql("CREATE MATERIALIZED VIEW user_totals AS SELECT id FROM users;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::MaterializedViewAlreadyExists(_)));
    assert!(engine
        .execute_sql("CREATE MATERIALIZED VIEW users AS SELECT id FROM users;")
        .is_err());
    assert!(engine
        .execute_sql("CREATE MATERIALIZED VIEW orders AS SELECT id FROM orders;")
        .is_err());

    // Unsupported DSL spellings are rejected.
    assert!(engine
        .execute_sql("REFRESH MATERIALIZED VIEW CONCURRENTLY user_totals;")
        .is_err());
    assert!(engine
        .execute_sql("CREATE OR REPLACE MATERIALIZED VIEW m2 AS SELECT id FROM users;")
        .is_err());
    assert!(engine
        .execute_sql("REFRESH MATERIALIZED VIEW missing_mv;")
        .is_err());

    // Views over a materialized view work, and dependency drop is rejected.
    engine
        .execute_sql(
            "CREATE VIEW big_spenders AS SELECT name FROM user_totals WHERE total >= 70;",
        )
        .unwrap();
    let view_rows = engine
        .execute_sql("SELECT name FROM big_spenders ORDER BY name;")
        .unwrap();
    assert_eq!(
        rows(&view_rows[0]),
        &vec![
            vec![Value::Text("alice".into())],
            vec![Value::Text("bob".into())],
        ]
    );
    assert!(engine
        .execute_sql("DROP MATERIALIZED VIEW user_totals;")
        .is_err());
    engine
        .execute_sql("DROP VIEW big_spenders;")
        .unwrap();
    engine
        .execute_sql("DROP MATERIALIZED VIEW user_totals;")
        .unwrap();
    assert!(engine.list_materialized_views().unwrap().is_empty());
    let err = engine
        .execute_sql("DROP MATERIALIZED VIEW user_totals;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::MaterializedViewNotFound(_)));
    engine
        .execute_sql("DROP MATERIALIZED VIEW IF EXISTS user_totals;")
        .unwrap();
}

#[test]
fn materialized_view_persistence_reopen_transactions_and_limit() {
    let mut env = SimEnv::new(1702, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    // CREATE/REFRESH/DROP participate in transaction rollback.
    engine
        .execute_sql(
            "BEGIN;
             CREATE MATERIALIZED VIEW tx_mv AS SELECT id FROM orders ORDER BY id LIMIT 2;",
        )
        .unwrap();
    let in_tx = engine
        .execute_sql("SELECT id FROM tx_mv ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&in_tx[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );
    engine.execute_sql("ROLLBACK;").unwrap();
    assert!(engine
        .execute_sql("SELECT * FROM tx_mv;")
        .is_err());
    assert!(engine.list_materialized_views().unwrap().is_empty());

    engine
        .execute_sql(
            "CREATE MATERIALIZED VIEW limited AS
             SELECT id FROM orders ORDER BY id LIMIT 2;",
        )
        .unwrap();
    let before_fp = engine.catalog_info().unwrap().fingerprint;
    let r = engine
        .execute_sql("SELECT id FROM limited ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&r[0]).len(), 2);

    engine
        .execute_sql("INSERT INTO orders VALUES (20, 2, 5);")
        .unwrap();
    engine
        .execute_sql("BEGIN; REFRESH MATERIALIZED VIEW limited;")
        .unwrap();
    engine.execute_sql("ROLLBACK;").unwrap();
    let after_rollback = engine
        .execute_sql("SELECT id FROM limited ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&after_rollback[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );

    engine
        .execute_sql("REFRESH MATERIALIZED VIEW limited;")
        .unwrap();
    // Refresh changes data only, not the catalog schema fingerprint.
    assert_eq!(
        before_fp,
        engine.catalog_info().unwrap().fingerprint
    );
    engine
        .execute_sql("BEGIN; DROP MATERIALIZED VIEW limited;")
        .unwrap();
    engine.execute_sql("ROLLBACK;").unwrap();
    assert_eq!(
        engine
            .execute_sql("SELECT id FROM limited ORDER BY id;")
            .unwrap()
            .len(),
        1
    );

    // Reopen sees definition, rows, and catalog fingerprint.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_mv").unwrap();
    assert_eq!(reopened.list_materialized_views().unwrap(), vec!["limited".to_string()]);
    let persisted = reopened
        .execute_sql("SELECT id FROM limited ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );
    reopened.execute_sql("REFRESH MATERIALIZED VIEW limited;").unwrap();
    let refreshed = reopened
        .execute_sql("SELECT id FROM limited ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&refreshed[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );
}

#[test]
fn materialized_view_rls_dependencies_schema_change_and_dml_rejection() {
    let mut env = SimEnv::new(1703, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    // DML/DDL against a materialized view is rejected.
    engine
        .execute_sql(
            "CREATE MATERIALIZED VIEW order_amounts AS SELECT id, user_id, amount FROM orders;",
        )
        .unwrap();
    for sql in [
        "INSERT INTO order_amounts VALUES (99, 1, 1);",
        "UPDATE order_amounts SET amount = 1 WHERE id = 10;",
        "DELETE FROM order_amounts WHERE id = 10;",
        "TRUNCATE TABLE order_amounts;",
        "DROP TABLE order_amounts;",
        "ALTER TABLE order_amounts ADD COLUMN x INT;",
        "CREATE INDEX idx_mv ON order_amounts (amount);",
        "SELECT * FROM order_amounts AS OF 1;",
        "SELECT * FROM order_amounts FOR VALID_TIME ALL;",
    ] {
        assert!(engine.execute_sql(sql).is_err(), "expected error for {sql}");
    }

    // RLS filters apply both during materialization and at SELECT time.
    let filters = vec![RowFilter {
        table: "order_amounts".to_string(),
        column: "user_id".to_string(),
        value: Value::Int(1),
    }];
    let filtered = engine
        .execute_sql_with_row_filters(
            "SELECT id FROM order_amounts ORDER BY id;",
            &filters,
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );

    engine
        .execute_sql_with_row_filters(
            "CREATE MATERIALIZED VIEW eng_orders AS
             SELECT id, user_id, amount FROM orders WHERE user_id = 1;",
            &[RowFilter {
                table: "orders".to_string(),
                column: "user_id".to_string(),
                value: Value::Int(1),
            }],
        )
        .unwrap();
    let materialized_with_rls = engine
        .execute_sql("SELECT id FROM eng_orders ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&materialized_with_rls[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );

    // Base-table/view dependencies are protected.
    engine
        .execute_sql("CREATE VIEW order_ids AS SELECT id FROM orders;")
        .unwrap();
    engine
        .execute_sql("CREATE MATERIALIZED VIEW view_mv AS SELECT id FROM order_ids;")
        .unwrap();
    assert!(engine.execute_sql("DROP TABLE orders;").is_err());
    assert!(engine
        .execute_sql("ALTER TABLE orders RENAME COLUMN amount TO amt;")
        .is_err());
    assert!(engine
        .execute_sql("ALTER TABLE orders DROP COLUMN user_id;")
        .is_err());
    assert!(engine.execute_sql("DROP VIEW order_ids;").is_err());
    engine
        .execute_sql("DROP MATERIALIZED VIEW order_amounts;")
        .unwrap();
    engine
        .execute_sql("DROP MATERIALIZED VIEW eng_orders;")
        .unwrap();
    engine
        .execute_sql("DROP MATERIALIZED VIEW view_mv;")
        .unwrap();
    engine.execute_sql("DROP VIEW order_ids;").unwrap();

    // Refresh rejects a changed query output schema until recreated.
    engine
        .execute_sql(
            "CREATE VIEW slim AS SELECT id FROM users;
             CREATE MATERIALIZED VIEW schema_mv AS SELECT * FROM slim;",
        )
        .unwrap();
    engine
        .execute_sql("CREATE OR REPLACE VIEW slim AS SELECT id, name FROM users;")
        .unwrap();
    assert!(engine
        .execute_sql("REFRESH MATERIALIZED VIEW schema_mv;")
        .is_err());
    engine
        .execute_sql(
            "DROP MATERIALIZED VIEW schema_mv;
             CREATE MATERIALIZED VIEW schema_mv AS SELECT * FROM slim;
             REFRESH MATERIALIZED VIEW schema_mv;",
        )
        .unwrap();
    let cols = engine
        .execute_sql("SELECT * FROM schema_mv ORDER BY id LIMIT 1;")
        .unwrap();
    match &cols[0] {
        QueryResult::Rows { columns, .. } => assert_eq!(columns.len(), 2),
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn materialized_views_support_with_set_ops_row_replacement_and_fingerprint() {
    let mut env = SimEnv::new(1704, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    let base_fp = engine.catalog_info().unwrap().fingerprint;

    engine
        .execute_sql(
            "CREATE MATERIALIZED VIEW big_orders AS
             SELECT id FROM orders WHERE amount >= 50
             UNION ALL
             SELECT id FROM orders WHERE amount < 50 AND id = 13
             ORDER BY id;",
        )
        .unwrap();
    assert_ne!(base_fp, engine.catalog_info().unwrap().fingerprint);
    let initial = engine
        .execute_sql("SELECT id FROM big_orders ORDER BY id;")
        .unwrap();
    // rows: 10 (100), 12 (70), 13 (25)
    assert_eq!(
        rows(&initial[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(12)], vec![Value::Int(13)]]
    );

    // Refresh replaces all stored rows atomically, including shrinking the set.
    engine
        .execute_sql("UPDATE orders SET amount = 10 WHERE id = 12;")
        .unwrap();
    engine
        .execute_sql("REFRESH MATERIALIZED VIEW big_orders;")
        .unwrap();
    let shrunk = engine
        .execute_sql("SELECT id FROM big_orders ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&shrunk[0]),
        &vec![vec![Value::Int(10)], vec![Value::Int(13)]]
    );

    // WITH query bodies and row growth on refresh.
    engine
        .execute_sql(
            "CREATE MATERIALIZED VIEW eng_with AS
             WITH eng AS (SELECT id FROM orders WHERE user_id = 1)
             SELECT id FROM eng ORDER BY id;",
        )
        .unwrap();
    engine
        .execute_sql("INSERT INTO orders VALUES (30, 1, 5);")
        .unwrap();
    engine
        .execute_sql("REFRESH MATERIALIZED VIEW eng_with;")
        .unwrap();
    let grown = engine
        .execute_sql("SELECT id FROM eng_with ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&grown[0]),
        &vec![
            vec![Value::Int(10)],
            vec![Value::Int(11)],
            vec![Value::Int(30)],
        ]
    );

    engine.execute_sql("DROP MATERIALIZED VIEW big_orders;").unwrap();
    engine.execute_sql("DROP MATERIALIZED VIEW eng_with;").unwrap();
    assert_eq!(base_fp, engine.catalog_info().unwrap().fingerprint);
}
