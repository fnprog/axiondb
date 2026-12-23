use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{DeterministicRng, FaultConfig, IoError, SimEnv};
use axion_schema::{QueryResult, ScanPlan, SchemaError, TableEngine, Value};

#[test]
fn test_sql_joins_inner_left_aliases_and_qualified_columns() {
    let mut env = SimEnv::new(4243, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_joins").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES (1, 'alice', 'eng'), (2, 'bob', 'eng'), (3, 'carol', 'sales');
             INSERT INTO orders VALUES (10, 1, 100), (11, 1, 25), (12, 2, 40), (13, 3, 70);",
        )
        .unwrap();

    let inner = engine
        .execute_sql(
            "SELECT u.name, o.amount
             FROM users u JOIN orders o ON u.id = o.user_id
             WHERE o.amount >= 40
             ORDER BY o.amount DESC;",
        )
        .unwrap();
    match &inner[0] {
        QueryResult::Rows { rows, plan, columns } => {
            assert_eq!(*plan, ScanPlan::IndexJoinScan);
            assert_eq!(
                columns,
                &vec![
                    ("name".to_string(), axion_schema::ColumnType::Text),
                    ("amount".to_string(), axion_schema::ColumnType::Int)
                ]
            );
            assert_eq!(
                rows,
                &vec![
                    vec![Value::Text("alice".to_string()), Value::Int(100)],
                    vec![Value::Text("carol".to_string()), Value::Int(70)],
                    vec![Value::Text("bob".to_string()), Value::Int(40)],
                ]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let left = engine
        .execute_sql(
            "SELECT u.name, o.amount
             FROM users u LEFT OUTER JOIN orders o ON u.id = o.user_id
             ORDER BY u.id ASC;",
        )
        .unwrap();
    match &left[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::JoinScan);
            assert_eq!(rows.len(), 4);
            assert_eq!(
                rows[0],
                vec![Value::Text("alice".to_string()), Value::Int(100)]
            );
            assert_eq!(
                rows[1],
                vec![Value::Text("alice".to_string()), Value::Int(25)]
            );
            assert_eq!(rows[3][0], Value::Text("carol".to_string()));
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Unqualified unique columns and WHERE predicates across both tables.
    let qualified_where = engine
        .execute_sql(
            "SELECT name, amount
             FROM users INNER JOIN orders ON users.id = orders.user_id
             WHERE users.dept = 'eng' AND amount > 30
             ORDER BY amount ASC;",
        )
        .unwrap();
    match &qualified_where[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("bob".to_string()), Value::Int(40)],
                vec![Value::Text("alice".to_string()), Value::Int(100)],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    // Ambiguous unqualified columns are rejected with a parse error.
    let ambiguous = engine.execute_sql(
        "SELECT id FROM users JOIN orders ON users.id = orders.user_id;",
    );
    assert!(matches!(ambiguous, Err(SchemaError::ParseError(_))));
}

#[test]
fn test_sql_subqueries_in_exists_scalar() {
    let mut env = SimEnv::new(4244, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_subq").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES
                (1, 'alice', 'eng'), (2, 'bob', 'eng'), (3, 'carol', 'sales'),
                (4, 'dave', 'sales'), (5, 'erin', 'eng');
             INSERT INTO orders VALUES (10, 1, 100), (11, 1, 25), (12, 2, 40), (13, 3, 70);",
        )
        .unwrap();

    let in_rows = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE id IN (SELECT user_id FROM orders WHERE amount > 50)
             ORDER BY name ASC;",
        )
        .unwrap();
    match &in_rows[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("alice".to_string())],
                vec![Value::Text("carol".to_string())],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let not_in_rows = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE dept = 'eng' AND id NOT IN (SELECT user_id FROM orders)
             ORDER BY name ASC;",
        )
        .unwrap();
    match &not_in_rows[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![Value::Text("erin".to_string())]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let scalar_rows = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE id = (SELECT user_id FROM orders WHERE amount = 100);",
        )
        .unwrap();
    match &scalar_rows[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![Value::Text("alice".to_string())]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let all_exists = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE EXISTS (SELECT user_id FROM orders WHERE amount > 60)
             ORDER BY id ASC;",
        )
        .unwrap();
    match &all_exists[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows.len(), 5),
        other => panic!("unexpected result: {other:?}"),
    }
    let none_exists = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE NOT EXISTS (SELECT user_id FROM orders WHERE amount > 500)
             ORDER BY id ASC;",
        )
        .unwrap();
    match &none_exists[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows.len(), 5),
        other => panic!("unexpected result: {other:?}"),
    }

    // Subquery with JOIN inside and scalar cardinality error.
    let joined_sub = engine
        .execute_sql(
            "SELECT name FROM users
             WHERE id IN (
                SELECT o.user_id FROM orders o JOIN users u2 ON o.user_id = u2.id
                WHERE o.amount >= 70
             )
             ORDER BY name ASC;",
        )
        .unwrap();
    match &joined_sub[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("alice".to_string())],
                vec![Value::Text("carol".to_string())],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }
    assert!(matches!(
        engine.execute_sql(
            "SELECT name FROM users WHERE id = (SELECT user_id FROM orders);"
        ),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn test_sql_correlated_subqueries_and_column_comparisons() {
    let mut env = SimEnv::new(4248, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_corr").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES
                (1, 'alice'), (2, 'bob'), (3, 'carol'), (4, 'dave'), (5, 'erin');
             INSERT INTO orders VALUES
                (10, 1, 100), (11, 1, 25), (12, 2, 40), (13, 3, 70), (14, 4, 3);",
        )
        .unwrap();

    let exists = engine
        .execute_sql(
            "SELECT u.name FROM users u
             WHERE EXISTS (
                SELECT o.user_id FROM orders o
                WHERE o.user_id = u.id AND o.amount > 50
             )
             ORDER BY u.id ASC;",
        )
        .unwrap();
    match &exists[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("alice".into())],
                vec![Value::Text("carol".into())],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let not_exists = engine
        .execute_sql(
            "SELECT u.name FROM users u
             WHERE NOT EXISTS (
                SELECT o.user_id FROM orders o
                WHERE o.user_id = u.id
             )
             ORDER BY u.id ASC;",
        )
        .unwrap();
    match &not_exists[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![Value::Text("erin".into())]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    // Correlated scalar subquery.
    let scalar = engine
        .execute_sql(
            "SELECT u.name FROM users u
             WHERE u.id = (
                SELECT o.user_id FROM orders o
                WHERE o.amount > 80 AND o.user_id = u.id
             );",
        )
        .unwrap();
    match &scalar[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![Value::Text("alice".into())]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    // Column-to-column comparison in an ordinary WHERE.
    let column_cmp = engine
        .execute_sql(
            "SELECT o.id FROM orders o WHERE o.amount < o.user_id ORDER BY o.id ASC;",
        )
        .unwrap();
    match &column_cmp[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(14)]]),
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn test_sql_ctes_single_chained_and_with_join() {
    let mut env = SimEnv::new(4245, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_cte").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO users VALUES
                (1, 'alice', 'eng'), (2, 'bob', 'eng'), (3, 'carol', 'sales');
             INSERT INTO orders VALUES (10, 1, 100), (11, 2, 40), (12, 3, 70);",
        )
        .unwrap();

    let single = engine
        .execute_sql(
            "WITH eng AS (SELECT id, name FROM users WHERE dept = 'eng')
             SELECT name FROM eng ORDER BY name ASC;",
        )
        .unwrap();
    match &single[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("alice".to_string())],
                vec![Value::Text("bob".to_string())],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let chained = engine
        .execute_sql(
            "WITH base AS (SELECT id, name FROM users WHERE dept = 'eng'),
                  filtered AS (SELECT id, name FROM base WHERE id >= 2)
             SELECT name FROM filtered ORDER BY name;",
        )
        .unwrap();
    match &chained[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![Value::Text("bob".to_string())]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    let joined_cte = engine
        .execute_sql(
            "WITH joined AS (
                SELECT u.name, o.amount
                FROM users u JOIN orders o ON u.id = o.user_id
             )
             SELECT name, amount FROM joined WHERE amount >= 70 ORDER BY amount DESC;",
        )
        .unwrap();
    match &joined_cte[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![
                vec![Value::Text("alice".to_string()), Value::Int(100)],
                vec![Value::Text("carol".to_string()), Value::Int(70)],
            ]
        ),
        other => panic!("unexpected result: {other:?}"),
    }

    // CTE with duplicate alias column names resolves via qualified names and can be joined.
    let cte_join = engine
        .execute_sql(
            "WITH eng AS (SELECT id, name FROM users WHERE dept = 'eng')
             SELECT eng.name, orders.amount
             FROM eng JOIN orders ON eng.id = orders.user_id
             WHERE orders.amount >= 50;",
        )
        .unwrap();
    match &cte_join[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(
            rows,
            &vec![vec![
                Value::Text("alice".to_string()),
                Value::Int(100)
            ]]
        ),
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn test_sql_window_functions_partition_rank_and_aggregates() {
    let mut env = SimEnv::new(4246, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_window").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL, salary INT NOT NULL);
             INSERT INTO emp VALUES
                (1, 'alice', 'eng', 100),
                (2, 'bob', 'eng', 80),
                (3, 'carol', 'sales', 70),
                (4, 'dave', 'sales', 90),
                (5, 'erin', 'eng', 100);",
        )
        .unwrap();

    let result = engine
        .execute_sql(
            "SELECT name, dept,
                    ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC, name ASC) AS rn,
                    RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS rnk,
                    SUM(salary) OVER (PARTITION BY dept) AS dept_total,
                    MIN(salary) OVER (PARTITION BY dept) AS dept_min
             FROM emp
             ORDER BY dept ASC, salary DESC, name ASC;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(
                columns.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
                vec!["name", "dept", "rn", "rnk", "dept_total", "dept_min"]
            );
            assert_eq!(
                rows,
                &vec![
                    vec![
                        Value::Text("alice".into()),
                        Value::Text("eng".into()),
                        Value::Int(1),
                        Value::Int(1),
                        Value::Int(280),
                        Value::Int(80)
                    ],
                    vec![
                        Value::Text("erin".into()),
                        Value::Text("eng".into()),
                        Value::Int(2),
                        Value::Int(1),
                        Value::Int(280),
                        Value::Int(80)
                    ],
                    vec![
                        Value::Text("bob".into()),
                        Value::Text("eng".into()),
                        Value::Int(3),
                        Value::Int(3),
                        Value::Int(280),
                        Value::Int(80)
                    ],
                    vec![
                        Value::Text("dave".into()),
                        Value::Text("sales".into()),
                        Value::Int(1),
                        Value::Int(1),
                        Value::Int(160),
                        Value::Int(70)
                    ],
                    vec![
                        Value::Text("carol".into()),
                        Value::Text("sales".into()),
                        Value::Int(2),
                        Value::Int(2),
                        Value::Int(160),
                        Value::Int(70)
                    ],
                ]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let running = engine
        .execute_sql(
            "SELECT name,
                    SUM(salary) OVER (PARTITION BY dept ORDER BY salary DESC) AS running,
                    COUNT(*) OVER () AS total_rows,
                    AVG(salary) OVER (PARTITION BY dept) AS avg_salary
             FROM emp
             WHERE dept = 'eng'
             ORDER BY name ASC;",
        )
        .unwrap();
    match &running[0] {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(
                rows,
                &vec![
                    vec![
                        Value::Text("alice".into()),
                        Value::Int(200),
                        Value::Int(3),
                        Value::Float(280.0 / 3.0)
                    ],
                    vec![
                        Value::Text("bob".into()),
                        Value::Int(280),
                        Value::Int(3),
                        Value::Float(280.0 / 3.0)
                    ],
                    vec![
                        Value::Text("erin".into()),
                        Value::Int(200),
                        Value::Int(3),
                        Value::Float(280.0 / 3.0)
                    ],
                ]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn test_sql_cost_based_planner_ranges_and_row_stats() {
    let mut env = SimEnv::new(4247, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_cost").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, score INT NOT NULL, tag TEXT UNIQUE NOT NULL);
             CREATE INDEX idx_items_score ON items (score);",
        )
        .unwrap();
    let mut values = String::new();
    for i in 1..=20 {
        if i > 1 {
            values.push(',');
        }
        values.push_str(&format!("({i}, {}, 't{i}')", i * 10));
    }
    engine
        .execute_sql(&format!("INSERT INTO items VALUES {values};"))
        .unwrap();
    // Creating an index after inserts also backfills; exercise it on a second table.
    engine
        .execute_sql(
            "CREATE TABLE tiny (id INT PRIMARY KEY, k INT NOT NULL);
             CREATE INDEX idx_tiny_k ON tiny (k);
             INSERT INTO tiny VALUES (1, 10);",
        )
        .unwrap();

    assert_eq!(engine.table_row_count("items").unwrap(), 20);

    let range = engine
        .execute_sql(
            "SELECT id FROM items WHERE score >= 170 ORDER BY id ASC;",
        )
        .unwrap();
    match &range[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::IndexRangeScan("idx_items_score".to_string()));
            assert_eq!(
                rows,
                &vec![
                    vec![Value::Int(17)],
                    vec![Value::Int(18)],
                    vec![Value::Int(19)],
                    vec![Value::Int(20)],
                ]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let bounded = engine
        .execute_sql(
            "SELECT id FROM items WHERE score > 170 AND score <= 190 ORDER BY id ASC;",
        )
        .unwrap();
    match &bounded[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::IndexRangeScan("idx_items_score".to_string()));
            assert_eq!(
                rows,
                &vec![vec![Value::Int(18)], vec![Value::Int(19)]]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let unique_range = engine
        .execute_sql("SELECT id FROM items WHERE tag >= 't18' ORDER BY id ASC;")
        .unwrap();
    match &unique_range[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(
                *plan,
                ScanPlan::IndexRangeScan("__uniq_items_tag".to_string())
            );
            let expected = [2, 3, 4, 5, 6, 7, 8, 9, 18, 19, 20]
                .into_iter()
                .map(|id| vec![Value::Int(id)])
                .collect::<Vec<_>>();
            assert_eq!(rows, &expected);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let pk_range = engine
        .execute_sql("SELECT id FROM items WHERE id >= 18 AND id <= 20 ORDER BY id ASC;")
        .unwrap();
    match &pk_range[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::PrimaryKeyRangeScan);
            assert_eq!(
                rows,
                &vec![
                    vec![Value::Int(18)],
                    vec![Value::Int(19)],
                    vec![Value::Int(20)],
                ]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // On a one-row table a sequential scan costs less than an index lookup.
    let tiny = engine
        .execute_sql("SELECT id FROM tiny WHERE k = 10;")
        .unwrap();
    match &tiny[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::FullTableScan);
            assert_eq!(rows, &vec![vec![Value::Int(1)]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Row-count stats persist across reopen.
    drop(engine);
    let engine = TableEngine::open(&mut env, "sql_cost").unwrap();
    assert_eq!(engine.table_row_count("items").unwrap(), 20);
    assert_eq!(engine.table_row_count("tiny").unwrap(), 1);
}

#[test]
fn test_catalog_format_version_and_fingerprint() {
    let mut env = SimEnv::new(4242, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cat_ver").unwrap();

    let empty = engine.catalog_info().unwrap();
    assert_eq!(empty.format_version, 1);
    assert_eq!(empty.schema_version, 0);

    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);")
        .unwrap();
    let created = engine.catalog_info().unwrap();
    assert_eq!(created.schema_version, 1);
    assert_ne!(created.fingerprint, empty.fingerprint);

    engine
        .execute_sql("CREATE INDEX idx_t_v ON t (v);")
        .unwrap();
    let indexed = engine.catalog_info().unwrap();
    assert_eq!(indexed.schema_version, 2);
    assert_ne!(indexed.fingerprint, created.fingerprint);

    drop(engine);
    let reopened = TableEngine::open(&mut env, "cat_ver").unwrap();
    assert_eq!(reopened.catalog_info().unwrap(), indexed);
}

#[test]
fn test_owned_engine_auto_flushes_memtable_at_threshold() {
    let env = SimEnv::new(4343, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned_with_threshold(env, "auto_flush", 256).unwrap();
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap();
    for i in 0..40i64 {
        engine
            .execute_sql(&format!(
                "INSERT INTO t VALUES ({i}, 'payload-{i:04}-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx');"
            ))
            .unwrap();
    }
    assert!(
        engine.store().active_sstable_count() >= 1,
        "auto-flush should spill memtable into SSTables without explicit checkpoint"
    );
    assert!(engine.store().memtable_bytes() < 256);

    let mut env = engine.into_env().unwrap();
    env.crash();
    let reopened = TableEngine::open(&mut env, "auto_flush").unwrap();
    assert_eq!(reopened.scan_table("t").unwrap().len(), 40);
}

#[test]
fn test_owned_engine_checkpoint_owned_maintenance() {
    let env = SimEnv::new(4344, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned_with_threshold(env, "owned_ckpt", 1_000_000).unwrap();
    assert!(engine.owns_env());
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO t VALUES (1, 'maintenance');")
        .unwrap();
    assert!(engine.store().memtable_len() > 0);
    let stats = engine.checkpoint_owned().unwrap();
    assert_eq!(stats.wal_generation, 2);
    assert_eq!(engine.store().memtable_len(), 0);
    assert_eq!(engine.store().active_sstable_count(), 1);

    let mut env = engine.into_env().unwrap();
    env.crash();
    let reopened = TableEngine::open(&mut env, "owned_ckpt").unwrap();
    assert_eq!(reopened.scan_table("t").unwrap().len(), 1);
    let mut non_owned = TableEngine::open(&mut env, "owned_ckpt").unwrap();
    assert!(non_owned.checkpoint_owned().is_err());
}

#[test]
fn test_grouped_sql_shares_one_sync_and_survives_crash() {
    let mut env = SimEnv::new(33, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "group_commit").unwrap();
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();

    let syncs_before = env.sync_all_count();
    let results = engine
        .execute_sql_group(&[
            "INSERT INTO t VALUES (1, 10);",
            "INSERT INTO t VALUES (2, 20);",
            "INSERT INTO t VALUES (3, 30);",
        ])
        .unwrap();
    assert_eq!(results.len(), 3);
    for result in results {
        assert_eq!(result.unwrap().len(), 1);
    }
    assert_eq!(env.sync_all_count(), syncs_before + 1);

    drop(engine);
    env.crash();
    let reopened = TableEngine::open(&mut env, "group_commit").unwrap();
    assert_eq!(reopened.scan_table("t").unwrap().len(), 3);
}

#[test]
fn test_sql_crud_constraints_and_plan_selection() {
    let mut env = SimEnv::new(101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_test").unwrap();

    engine
        .execute_sql(
            "CREATE TABLE users (
                id INT PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                dept TEXT,
                age INT NOT NULL
            );",
        )
        .unwrap();

    // Insert initial rows before creating non-unique secondary index to test backfill.
    let res = engine
        .execute_sql(
            "INSERT INTO users (id, email, dept, age) VALUES
                (1, 'alice@axion.dev', 'eng', 30),
                (2, 'bob@axion.dev', 'sales', 25),
                (3, 'carol@axion.dev', 'eng', 35);",
        )
        .unwrap();
    assert_eq!(
        res,
        vec![QueryResult::Command {
            tag: "INSERT 0 3".to_string()
        }]
    );

    engine
        .execute_sql("CREATE INDEX idx_users_dept ON users (dept);")
        .unwrap();

    // Primary key lookup plan
    let pk_res = engine
        .execute_sql("SELECT id, email FROM users WHERE id = 2;")
        .unwrap();
    match &pk_res[0] {
        QueryResult::Rows {
            columns,
            rows,
            plan,
        } => {
            assert_eq!(*plan, ScanPlan::PrimaryKeyLookup);
            assert_eq!(columns.len(), 2);
            assert_eq!(
                rows,
                &vec![vec![
                    Value::Int(2),
                    Value::Text("bob@axion.dev".to_string())
                ]]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Unique secondary index lookup plan
    let uniq_res = engine
        .execute_sql("SELECT id, dept FROM users WHERE email = 'carol@axion.dev';")
        .unwrap();
    match &uniq_res[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert!(matches!(plan, ScanPlan::IndexScan(_)));
            assert_eq!(
                rows,
                &vec![vec![Value::Int(3), Value::Text("eng".to_string())]]
            );
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Non-unique secondary index lookup plan + ORDER BY + LIMIT
    let idx_res = engine
        .execute_sql("SELECT id, age FROM users WHERE dept = 'eng' ORDER BY age DESC LIMIT 1;")
        .unwrap();
    match &idx_res[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::IndexScan("idx_users_dept".to_string()));
            assert_eq!(rows, &vec![vec![Value::Int(3), Value::Int(35)]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Full table scan fallback
    let scan_res = engine
        .execute_sql("SELECT id FROM users WHERE age >= 30 ORDER BY id ASC;")
        .unwrap();
    match &scan_res[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::FullTableScan);
            assert_eq!(rows, &vec![vec![Value::Int(1)], vec![Value::Int(3)]]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    // Update indexed column and verify old index key is removed & new key matches.
    engine
        .execute_sql("UPDATE users SET dept = 'ops', email = 'alice+ops@axion.dev' WHERE id = 1;")
        .unwrap();
    let old_email = engine
        .execute_sql("SELECT id FROM users WHERE email = 'alice@axion.dev';")
        .unwrap();
    match &old_email[0] {
        QueryResult::Rows { rows, .. } => assert!(rows.is_empty()),
        other => panic!("unexpected result: {other:?}"),
    }
    let new_dept = engine
        .execute_sql("SELECT id FROM users WHERE dept = 'ops';")
        .unwrap();
    match &new_dept[0] {
        QueryResult::Rows { rows, .. } => assert_eq!(rows, &vec![vec![Value::Int(1)]]),
        other => panic!("unexpected result: {other:?}"),
    }

    // Delete row and verify index entry disappears.
    engine
        .execute_sql("DELETE FROM users WHERE id = 3;")
        .unwrap();
    let eng_after = engine
        .execute_sql("SELECT id FROM users WHERE dept = 'eng';")
        .unwrap();
    match &eng_after[0] {
        QueryResult::Rows { rows, .. } => assert!(rows.is_empty()),
        other => panic!("unexpected result: {other:?}"),
    }

    // Constraint checks: PK violation, Unique violation, NOT NULL violation
    let pk_err = engine
        .execute_sql("INSERT INTO users VALUES (1, 'dup-pk@axion.dev', 'ops', 40);")
        .unwrap_err();
    assert_eq!(pk_err.sqlstate(), "23505");

    let uniq_err = engine
        .execute_sql("INSERT INTO users VALUES (99, 'alice+ops@axion.dev', 'ops', 40);")
        .unwrap_err();
    assert_eq!(uniq_err.sqlstate(), "23505");

    let nn_err = engine
        .execute_sql("INSERT INTO users VALUES (100, 'nonull@axion.dev', 'ops', NULL);")
        .unwrap_err();
    assert_eq!(nn_err.sqlstate(), "23502");
    assert!(matches!(nn_err, SchemaError::NotNullViolation { .. }));
}

#[test]
fn test_schema_secondary_index_consistency_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_0301);
    let prefix = "schema_dst";

    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x1234_5678);

    let mut engine = TableEngine::open(&mut env, prefix).unwrap();
    loop {
        let res = engine.execute_sql(
            "CREATE TABLE IF NOT EXISTS items (
                id INT PRIMARY KEY,
                sku TEXT UNIQUE NOT NULL,
                category TEXT NOT NULL,
                qty INT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_items_cat ON items (category);",
        );
        match res {
            Ok(_) => break,
            Err(SchemaError::Io(IoError::Interrupted)) => {
                env.crash();
                engine = TableEngine::open(&mut env, prefix).unwrap();
            }
            Err(e) => panic!("unexpected DDL error: {e}"),
        }
    }

    let mut oracle: BTreeMap<i64, (String, String, i64)> = BTreeMap::new();
    let mut pending_oracle: Option<BTreeMap<i64, (String, String, i64)>> = None;
    let mut all_skus_seen: BTreeSet<String> = BTreeSet::new();
    let categories = ["alpha", "beta", "gamma", "delta"];

    fn verify_indexes_match_table(
        eng: &TableEngine<SimEnv>,
        all_skus_seen: &BTreeSet<String>,
        categories: &[&str],
    ) {
        let schema = eng.get_table("items").unwrap();
        let all_rows = eng.scan_table("items").unwrap();

        let sku_idx = schema.indexes.iter().find(|i| i.column_idx == 1).unwrap();
        let cat_idx = schema.indexes.iter().find(|i| i.column_idx == 2).unwrap();

        // Check every known SKU against unique index
        for sku in all_skus_seen {
            let expected: Vec<Vec<Value>> = all_rows
                .iter()
                .filter(|r| r[1] == Value::Text(sku.clone()))
                .cloned()
                .collect();
            let actual = eng
                .lookup_by_index("items", sku_idx.id, &Value::Text(sku.clone()))
                .unwrap();
            assert_eq!(actual, expected, "unique index mismatch for sku={sku}");
        }

        // Check every category against non-unique index
        for &cat in categories {
            let mut expected: Vec<Vec<Value>> = all_rows
                .iter()
                .filter(|r| r[2] == Value::Text(cat.to_string()))
                .cloned()
                .collect();
            let mut actual = eng
                .lookup_by_index("items", cat_idx.id, &Value::Text(cat.to_string()))
                .unwrap();
            expected.sort();
            actual.sort();
            assert_eq!(actual, expected, "non-unique index mismatch for cat={cat}");
        }
    }

    let rows_to_map = |rows: Vec<Vec<Value>>| -> BTreeMap<i64, (String, String, i64)> {
        rows.into_iter()
            .map(|r| {
                let (Value::Int(id), Value::Text(sku), Value::Text(cat), Value::Int(qty)) =
                    (&r[0], &r[1], &r[2], &r[3])
                else {
                    panic!("unexpected row shape");
                };
                (*id, (sku.clone(), cat.clone(), *qty))
            })
            .collect()
    };

    let recover = |env: &mut SimEnv,
                   oracle: &mut BTreeMap<i64, (String, String, i64)>,
                   pending_oracle: &mut Option<BTreeMap<i64, (String, String, i64)>>,
                   all_skus_seen: &BTreeSet<String>|
     -> TableEngine<SimEnv> {
        loop {
            env.crash();
            match TableEngine::open(env, prefix) {
                Ok(reopened) => {
                    let actual_map = rows_to_map(reopened.scan_table("items").unwrap());
                    if actual_map == *oracle {
                        *pending_oracle = None;
                    } else if let Some(cand) = pending_oracle.take() {
                        assert_eq!(
                            actual_map, cand,
                            "recovered table did not match oracle or pending candidate"
                        );
                        *oracle = cand;
                    } else {
                        panic!("recovered table diverged from committed oracle");
                    }
                    verify_indexes_match_table(&reopened, all_skus_seen, &categories);
                    return reopened;
                }
                Err(SchemaError::Io(IoError::Interrupted)) => continue,
                Err(e) => panic!("unexpected recovery error: {e}"),
            }
        }
    };

    let mut sku_seq = 1u64;
    let mut checkpoints = 0u64;
    let mut crashes = 0u64;

    for _ in 0..1_500 {
        let roll = rng.gen_range(100);
        let id = 1 + rng.gen_range(40) as i64;

        if roll < 40 {
            let sku = format!("sku-{sku_seq}");
            sku_seq += 1;
            all_skus_seen.insert(sku.clone());
            let cat = categories[rng.gen_range(categories.len() as u64) as usize].to_string();
            let qty = rng.gen_range(1000) as i64;

            let mut cand = oracle.clone();
            cand.insert(id, (sku.clone(), cat.clone(), qty));
            pending_oracle = Some(cand);
            let res = engine.insert_row(
                "items",
                vec![
                    Value::Int(id),
                    Value::Text(sku),
                    Value::Text(cat),
                    Value::Int(qty),
                ],
            );
            match res {
                Ok(()) => {
                    oracle = pending_oracle.take().unwrap();
                }
                Err(SchemaError::PrimaryKeyViolation { .. }) => {
                    pending_oracle = None;
                    assert!(oracle.contains_key(&id));
                }
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
                    crashes += 1;
                }
                Err(e) => panic!("unexpected insert error: {e}"),
            }
        } else if roll < 70 {
            if let Some((old_sku, old_cat, old_qty)) = oracle.get(&id).cloned() {
                let new_sku = format!("sku-{sku_seq}");
                sku_seq += 1;
                all_skus_seen.insert(new_sku.clone());
                let new_cat =
                    categories[rng.gen_range(categories.len() as u64) as usize].to_string();
                let new_qty = rng.gen_range(1000) as i64;

                let old_row = vec![
                    Value::Int(id),
                    Value::Text(old_sku),
                    Value::Text(old_cat),
                    Value::Int(old_qty),
                ];
                let new_row = vec![
                    Value::Int(id),
                    Value::Text(new_sku.clone()),
                    Value::Text(new_cat.clone()),
                    Value::Int(new_qty),
                ];

                let mut cand = oracle.clone();
                cand.insert(id, (new_sku, new_cat, new_qty));
                pending_oracle = Some(cand);

                match engine.update_rows_by_pk("items", vec![(old_row, new_row)]) {
                    Ok(n) => {
                        assert_eq!(n, 1);
                        oracle = pending_oracle.take().unwrap();
                    }
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine =
                            recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected update error: {e}"),
                }
            }
        } else if roll < 86 {
            if let Some((old_sku, old_cat, old_qty)) = oracle.get(&id).cloned() {
                let old_row = vec![
                    Value::Int(id),
                    Value::Text(old_sku),
                    Value::Text(old_cat),
                    Value::Int(old_qty),
                ];
                let mut cand = oracle.clone();
                cand.remove(&id);
                pending_oracle = Some(cand);

                match engine.delete_rows("items", &[old_row]) {
                    Ok(n) => {
                        assert_eq!(n, 1);
                        oracle = pending_oracle.take().unwrap();
                    }
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine =
                            recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected delete error: {e}"),
                }
            }
        } else if roll < 92 {
            match engine.checkpoint(&mut env) {
                Ok(_) => checkpoints += 1,
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
                    crashes += 1;
                }
                Err(e) => panic!("unexpected checkpoint error: {e}"),
            }
        } else {
            engine = recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
            crashes += 1;
        }
    }

    let final_eng = recover(&mut env, &mut oracle, &mut pending_oracle, &all_skus_seen);
    verify_indexes_match_table(&final_eng, &all_skus_seen, &categories);
    assert!(checkpoints > 0);
    assert!(crashes > 0);
}
