use std::sync::Arc;

use axion_hal::{FaultConfig, IoError, SimEnv};
use axion_storage::{LsmStore, StorageEngine, WriteBatch};
use axion_schema::{
    parse_eqp_json, ColumnType, EqualityIndexMethod, ExecutionHooks, FailureInjector, MemoryVirtualTable,
    QueryResult, RecordingHooks, RowFilter, SchemaError, TableEngine, Value, YieldInjector,
    YieldPoint,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn ivm_auto_maintains_views_transactionally_and_under_rls() {
    let mut env = SimEnv::new(8101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "ivm_test").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL);
             INSERT INTO orders VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5);
             CREATE MATERIALIZED VIEW totals AS
               SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id;
             CREATE MATERIALIZED VIEW big AS
               SELECT id, amount FROM orders WHERE amount >= 15;",
        )
        .unwrap();
    let initial = engine
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(
        rows(&initial[0]),
        &vec![
            vec![Value::Int(1), Value::Int(30)],
            vec![Value::Int(2), Value::Int(5)],
        ]
    );

    // INSERT, UPDATE, DELETE are reflected in the same statement/commit.
    engine
        .execute_sql(
            "INSERT INTO orders VALUES (4, 1, 100);
             UPDATE orders SET amount = 7 WHERE id = 3;
             DELETE FROM orders WHERE id = 2;",
        )
        .unwrap();
    let maintained = engine
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(
        rows(&maintained[0]),
        &vec![
            vec![Value::Int(1), Value::Int(110)],
            vec![Value::Int(2), Value::Int(7)],
        ]
    );
    let big = engine
        .execute_sql("SELECT id FROM big ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&big[0]), &vec![vec![Value::Int(4)]]);
    assert!(
        engine.ivm_incremental_updates() >= 2,
        "simple filter/projection views must use compiled delta path"
    );

    // Explicit transactions and savepoints roll back maintenance atomically.
    engine
        .execute_sql(
            "BEGIN;
             INSERT INTO orders VALUES (5, 2, 1000);
             SAVEPOINT sp;
             UPDATE orders SET amount = 0 WHERE id = 1;
             ROLLBACK TO SAVEPOINT sp;
             DELETE FROM orders WHERE id = 4;",
        )
        .unwrap();
    let in_tx = engine
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(
        rows(&in_tx[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(1007)],
        ]
    );
    engine.execute_sql("ROLLBACK;").unwrap();
    let after_rollback = engine
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(
        rows(&after_rollback[0]),
        &vec![
            vec![Value::Int(1), Value::Int(110)],
            vec![Value::Int(2), Value::Int(7)],
        ]
    );

    // Creation-time row filters are retained across maintenance.
    engine
        .execute_sql_with_row_filters(
            "CREATE MATERIALIZED VIEW user1_orders AS SELECT id, amount FROM orders WHERE user_id = 1;",
            &[RowFilter {
                table: "orders".to_string(),
                column: "user_id".to_string(),
                value: Value::Int(1),
            }],
        )
        .unwrap();
    engine
        .execute_sql("INSERT INTO orders VALUES (6, 2, 99), (7, 1, 3);")
        .unwrap();
    let filtered = engine
        .execute_sql("SELECT id FROM user1_orders ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(4)],
            vec![Value::Int(7)],
        ]
    );

    // Reopen preserves maintained rows; explicit REFRESH remains idempotent.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "ivm_test").unwrap();
    let persisted = reopened
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![
            vec![Value::Int(1), Value::Int(113)],
            vec![Value::Int(2), Value::Int(106)],
        ]
    );
    reopened
        .execute_sql("REFRESH MATERIALIZED VIEW totals;")
        .unwrap();
    let refreshed = reopened
        .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
        .unwrap();
    assert_eq!(rows(&refreshed[0]), rows(&persisted[0]));

    // Equivalence oracle: random DML sequences keep maintained views equal to
    // fresh full-query evaluation.
    let mut seed_state = 0x9e3779b97f4a7c15u64;
    let mut next_rand = || {
        seed_state ^= seed_state << 13;
        seed_state ^= seed_state >> 7;
        seed_state ^= seed_state << 17;
        seed_state
    };
    for step in 0..24 {
        let r = next_rand();
        match r % 3 {
            0 => {
                let id = 100 + step;
                let user = if r & 4 == 0 { 1 } else { 2 };
                let amount = (r % 50) as i64;
                reopened
                    .execute_sql(&format!(
                        "INSERT INTO orders VALUES ({id}, {user}, {amount});"
                    ))
                    .unwrap();
            }
            1 => {
                let id = 100 + ((r >> 8) % (step.max(1) as u64 + 1)) as i64;
                let amount = (r % 90) as i64;
                let _ = reopened.execute_sql(&format!(
                    "UPDATE orders SET amount = {amount} WHERE id = {id};"
                ));
            }
            _ => {
                let id = 100 + ((r >> 16) % (step.max(1) as u64 + 1)) as i64;
                let _ = reopened.execute_sql(&format!(
                    "DELETE FROM orders WHERE id = {id};"
                ));
            }
        }
        let maintained = reopened
            .execute_sql("SELECT user_id, total FROM totals ORDER BY user_id;")
            .unwrap();
        let fresh = reopened
            .execute_sql(
                "SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id ORDER BY user_id;",
            )
            .unwrap();
        assert_eq!(rows(&maintained[0]), rows(&fresh[0]), "step {step}");
        let maintained_big = reopened
            .execute_sql("SELECT id, amount FROM big ORDER BY id;")
            .unwrap();
        let fresh_big = reopened
            .execute_sql("SELECT id, amount FROM orders WHERE amount >= 15 ORDER BY id;")
            .unwrap();
        assert_eq!(
            rows(&maintained_big[0]),
            rows(&fresh_big[0]),
            "big view step {step}"
        );
    }
    assert!(reopened.ivm_incremental_updates() > 0);
}

#[test]
fn bounded_sort_spills_and_preserves_order_nulls_and_collation() {
    let mut env = SimEnv::new(8102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sort_spill").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT, name TEXT COLLATE NOCASE);",
        )
        .unwrap();
    for batch in 0..4 {
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..25 {
            let id = batch * 25 + i;
            let v = if id % 17 == 0 {
                "NULL".to_string()
            } else {
                ((id * 37) % 101).to_string()
            };
            let name = match id % 5 {
                0 => "alpha".to_string(),
                1 => "Bravo".to_string(),
                2 => "charlie".to_string(),
                3 => "DELTA".to_string(),
                _ => "echo".to_string(),
            };
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id},{v},'{name}')"));
        }
        sql.push(';');
        engine.execute_sql(&sql).unwrap();
    }
    let baseline = engine
        .execute_sql("SELECT id, v FROM t ORDER BY v ASC, id DESC;")
        .unwrap();
    let expected = rows(&baseline[0]).clone();
    assert_eq!(expected.len(), 100);

    engine
        .execute_sql(
            "CREATE TABLE t2 (id INT PRIMARY KEY, tag TEXT);
             INSERT INTO t2 VALUES
               (0,'x'),(1,'y'),(2,'z'),(3,'w'),(4,'q'),(5,'x'),(6,'y'),(7,'z'),(8,'w'),(9,'q'),
               (10,'x'),(11,'y'),(12,'z'),(13,'w'),(14,'q'),(15,'x'),(16,'y'),(17,'z'),(18,'w'),(19,'q'),
               (20,'x'),(21,'y'),(22,'z'),(23,'w'),(24,'q'),(25,'x'),(26,'y'),(27,'z'),(28,'w'),(29,'q'),
               (30,'x'),(31,'y'),(32,'z'),(33,'w'),(34,'q'),(35,'x'),(36,'y'),(37,'z'),(38,'w'),(39,'q'),
               (40,'x'),(41,'y'),(42,'z'),(43,'w'),(44,'q'),(45,'x'),(46,'y'),(47,'z'),(48,'w'),(49,'q'),
               (50,'x'),(51,'y'),(52,'z'),(53,'w'),(54,'q'),(55,'x'),(56,'y'),(57,'z'),(58,'w'),(59,'q'),
               (60,'x'),(61,'y'),(62,'z'),(63,'w'),(64,'q'),(65,'x'),(66,'y'),(67,'z'),(68,'w'),(69,'q'),
               (70,'x'),(71,'y'),(72,'z'),(73,'w'),(74,'q'),(75,'x'),(76,'y'),(77,'z'),(78,'w'),(79,'q'),
               (80,'x'),(81,'y'),(82,'z'),(83,'w'),(84,'q'),(85,'x'),(86,'y'),(87,'z'),(88,'w'),(89,'q'),
               (90,'x'),(91,'y'),(92,'z'),(93,'w'),(94,'q'),(95,'x'),(96,'y'),(97,'z'),(98,'w'),(99,'q');",
        )
        .unwrap();
    let baseline_grouped = engine
        .execute_sql(
            "SELECT name, COUNT(*) AS n, SUM(v) AS total FROM t
             WHERE name IS NOT NULL GROUP BY name ORDER BY total DESC, name ASC;",
        )
        .unwrap();
    let expected_grouped = rows(&baseline_grouped[0]).clone();
    let baseline_join = engine
        .execute_sql(
            "SELECT t.id, t.name, t2.tag FROM t JOIN t2 ON t.id = t2.id
             ORDER BY t.name ASC, t.id DESC;",
        )
        .unwrap();
    let expected_join = rows(&baseline_join[0]).clone();
    let baseline_distinct = engine
        .execute_sql("SELECT DISTINCT name FROM t ORDER BY name ASC;")
        .unwrap();
    let expected_distinct = rows(&baseline_distinct[0]).clone();

    engine.set_sort_memory_limit(Some(300));
    let spilled_grouped = engine
        .execute_sql(
            "SELECT name, COUNT(*) AS n, SUM(v) AS total FROM t
             WHERE name IS NOT NULL GROUP BY name ORDER BY total DESC, name ASC;",
        )
        .unwrap();
    assert_eq!(rows(&spilled_grouped[0]), &expected_grouped);
    let spilled_join = engine
        .execute_sql(
            "SELECT t.id, t.name, t2.tag FROM t JOIN t2 ON t.id = t2.id
             ORDER BY t.name ASC, t.id DESC;",
        )
        .unwrap();
    assert_eq!(rows(&spilled_join[0]), &expected_join);
    let spilled_distinct = engine
        .execute_sql("SELECT DISTINCT name FROM t ORDER BY name ASC;")
        .unwrap();
    assert_eq!(rows(&spilled_distinct[0]), &expected_distinct);
    assert!(engine.spill_group_ops() > 0);
    assert!(engine.spill_distinct_ops() > 0);

    // Spill build-side hash join over an unindexed right table.
    engine
        .execute_sql(
            "CREATE TABLE t3 (id INT PRIMARY KEY, tag TEXT, score INT);
             INSERT INTO t3 SELECT id, tag, id * 2 FROM t2;",
        )
        .unwrap();
    engine.set_sort_memory_limit(None);
    let baseline_hash_join = engine
        .execute_sql(
            "SELECT t.id, t3.score FROM t JOIN t3 ON t.name = t3.tag
             ORDER BY t.id DESC, t3.score ASC;",
        )
        .unwrap();
    let expected_hash_join = rows(&baseline_hash_join[0]).clone();
    engine.set_sort_memory_limit(Some(300));
    let spilled_hash_join = engine
        .execute_sql(
            "SELECT t.id, t3.score FROM t JOIN t3 ON t.name = t3.tag
             ORDER BY t.id DESC, t3.score ASC;",
        )
        .unwrap();
    assert_eq!(rows(&spilled_hash_join[0]), &expected_hash_join);
    assert!(
        engine.spill_join_ops() > 0,
        "hash join build side should use bounded spill path"
    );
    let spilled_grouped_join = engine
        .execute_sql(
            "SELECT t2.tag, COUNT(*) AS n, SUM(t.v) AS total FROM t
             JOIN t2 ON t.id = t2.id GROUP BY t2.tag ORDER BY total DESC, t2.tag ASC;",
        )
        .unwrap();
    // Compare against a fresh execution with the limit disabled.
    engine.set_sort_memory_limit(None);
    let in_memory_grouped_join = engine
        .execute_sql(
            "SELECT t2.tag, COUNT(*) AS n, SUM(t.v) AS total FROM t
             JOIN t2 ON t.id = t2.id GROUP BY t2.tag ORDER BY total DESC, t2.tag ASC;",
        )
        .unwrap();
    assert_eq!(rows(&spilled_grouped_join[0]), rows(&in_memory_grouped_join[0]));
    engine.set_sort_memory_limit(Some(300));
    let spilled = engine
        .execute_sql("SELECT id, v FROM t ORDER BY v ASC, id DESC;")
        .unwrap();
    assert_eq!(rows(&spilled[0]), &expected);

    engine.set_sort_memory_limit(Some(250));
    let spilled_nocase = engine
        .execute_sql("SELECT name FROM t ORDER BY name ASC;")
        .unwrap();
    assert_eq!(rows(&spilled_nocase[0]).len(), 100);
    assert_eq!(rows(&spilled_nocase[0])[0], vec![Value::Text("alpha".into())]);
    // Unchanged engine paths still work after spill cleanup.
    let count = engine.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(100)]]);
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sort_spill").unwrap();
    let again = reopened
        .execute_sql("SELECT COUNT(*) FROM t;")
        .unwrap();
    assert_eq!(rows(&again[0]), &vec![vec![Value::Int(100)]]);
    drop(reopened);

    // Simulate a torn spill record left by a crash; the next open removes it.
    let mut store = LsmStore::open(&mut env, "sort_spill").unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"__sort:deadbeef".to_vec(), vec![0xAA, 0xBB]);
    store.apply_batch_owned(batch).unwrap();
    drop(store);
    let engine = TableEngine::open(&mut env, "sort_spill").unwrap();
    drop(engine);
    let store = LsmStore::open(&mut env, "sort_spill").unwrap();
    assert!(store
        .scan(b"__sort:", b"__sort;")
        .unwrap()
        .is_empty());
}

#[cfg(feature = "extensions")]
#[test]
fn extension_virtual_tables_and_custom_index_methods() {
    let mut env = SimEnv::new(8103, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "ext_test").unwrap();
    let template = MemoryVirtualTable::new(
        "people_module",
        vec![
            ("id".to_string(), ColumnType::Int),
            ("name".to_string(), ColumnType::Text),
            ("tenant".to_string(), ColumnType::Int),
        ],
        vec![
            vec![Value::Int(1), Value::Text("alice".into()), Value::Int(7)],
            vec![Value::Int(2), Value::Text("bob".into()), Value::Int(7)],
            vec![Value::Int(3), Value::Text("carol".into()), Value::Int(8)],
        ],
    )
    .unwrap();
    engine
        .extensions_mut()
        .register_virtual_table("people_module", Arc::new(template));
    engine
        .execute_sql("CREATE VIRTUAL TABLE people USING people_module;")
        .unwrap();
    let listed = engine
        .execute_sql("SELECT id, name FROM people WHERE id >= 2 ORDER BY id DESC;")
        .unwrap();
    assert_eq!(
        rows(&listed[0]),
        &vec![
            vec![Value::Int(3), Value::Text("carol".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
        ]
    );
    let filtered = engine
        .execute_sql_with_row_filters(
            "SELECT id FROM people ORDER BY id;",
            &[RowFilter {
                table: "people".to_string(),
                column: "tenant".to_string(),
                value: Value::Int(7),
            }],
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    assert!(engine
        .execute_sql("INSERT INTO people VALUES (9, 'x', 1);")
        .is_err());
    assert!(engine
        .execute_sql("CREATE VIRTUAL TABLE people USING people_module;")
        .is_err());

    // Custom equality index method via the extension registry and SQL DDL.
    engine
        .extensions_mut()
        .register_index_method(Arc::new(EqualityIndexMethod));
    engine
        .execute_sql(
            "CREATE TABLE ext_t (id INT PRIMARY KEY, v INT);
             INSERT INTO ext_t VALUES (1, 10), (2, 20), (3, 20), (4, 30);
             CREATE INDEX ext_v_idx ON ext_t USING equality (v);",
        )
        .unwrap();
    let plan = engine
        .execute_sql("EXPLAIN SELECT id FROM ext_t WHERE v = 20;")
        .unwrap();
    assert_eq!(
        rows(&plan[0]),
        &vec![vec![Value::Text("IndexScan(\"extension:ext_v_idx\")".into())]]
    );
    let hit = engine
        .execute_sql("SELECT id FROM ext_t WHERE v = 20 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&hit[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    // DML marks the runtime custom index dirty and the next query rebuilds it.
    engine
        .execute_sql(
            "INSERT INTO ext_t VALUES (5, 20);
             BEGIN;
             DELETE FROM ext_t WHERE id = 2;
             ROLLBACK;",
        )
        .unwrap();
    let after = engine
        .execute_sql("SELECT id FROM ext_t WHERE v = 20 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&after[0]),
        &vec![
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(5)],
        ]
    );
    engine
        .execute_sql("DROP INDEX ext_v_idx;")
        .unwrap();
    let plain = engine
        .execute_sql("EXPLAIN SELECT id FROM ext_t WHERE v = 20;")
        .unwrap();
    assert_ne!(
        rows(&plain[0]),
        &vec![vec![Value::Text("IndexScan(\"extension:ext_v_idx\")".into())]]
    );

    let registry = engine.extensions();
    let vt = registry.virtual_table("people").unwrap();
    let vt_rows = vt.scan().unwrap();
    assert_eq!(
        registry
            .probe_index("equality", 1, &vt_rows, &Value::Text("bob".into()))
            .unwrap(),
        vec![1]
    );

    engine
        .execute_sql("DROP VIRTUAL TABLE people;")
        .unwrap();
    assert!(engine.execute_sql("SELECT * FROM people;").is_err());
    engine
        .execute_sql("DROP VIRTUAL TABLE IF EXISTS people;")
        .unwrap();
}

struct IvmFailureInjector;

impl YieldInjector for IvmFailureInjector {
    fn should_yield(&self, _: u64, _: u64, _: YieldPoint) -> bool {
        false
    }
}

impl FailureInjector for IvmFailureInjector {
    fn inject_failure(&self, _: u64, _: u64, point: YieldPoint) -> Option<IoError> {
        if point.family == "ivm_view" || point.family == "insert_rows" {
            Some(IoError::Interrupted)
        } else {
            None
        }
    }
}

#[test]
fn injected_faults_keep_durable_state_consistent_after_reopen() {
    let mut env = SimEnv::new(8106, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fault_durable").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT NOT NULL);
             INSERT INTO ledger VALUES (1, 10), (2, 20);
             CREATE MATERIALIZED VIEW ledger_sum AS SELECT SUM(amount) AS total FROM ledger;
             CREATE MATERIALIZED VIEW ledger_count AS SELECT COUNT(*) AS n FROM ledger;",
        )
        .unwrap();

    // Fail mid-IVM maintenance (after base DML + first maintained view update,
    // before the second view update). The implicit transaction must roll back
    // both the base row and the partial view update.
    let hooks = std::rc::Rc::new(ExecutionHooks {
        yield_injector: Some(Arc::new(IvmFailureInjector) as Arc<dyn YieldInjector>),
        failure_injector: Some(Arc::new(IvmFailureInjector) as Arc<dyn FailureInjector>),
    });
    let outcome = axion_schema::with_execution_hooks(hooks, || {
        engine.execute_sql("INSERT INTO ledger VALUES (3, 30);")
    });
    assert!(matches!(
        outcome,
        Err(SchemaError::Io(IoError::Interrupted))
    ));
    let listed = engine
        .execute_sql("SELECT id FROM ledger ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&listed[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let total = engine
        .execute_sql("SELECT total FROM ledger_sum;")
        .unwrap();
    assert_eq!(rows(&total[0]), &vec![vec![Value::Int(30)]]);
    let count = engine
        .execute_sql("SELECT n FROM ledger_count;")
        .unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(2)]]);

    // Fail mid multi-row insert before the WAL batch is applied; table remains
    // unchanged and reopen sees the same durable state.
    let hooks = std::rc::Rc::new(ExecutionHooks {
        yield_injector: Some(Arc::new(IvmFailureInjector) as Arc<dyn YieldInjector>),
        failure_injector: Some(Arc::new(IvmFailureInjector) as Arc<dyn FailureInjector>),
    });
    let outcome = axion_schema::with_execution_hooks(hooks, || {
        engine.execute_sql("INSERT INTO ledger VALUES (10, 1), (11, 2), (12, 3);")
    });
    assert!(matches!(
        outcome,
        Err(SchemaError::Io(IoError::Interrupted))
    ));
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "fault_durable").unwrap();
    let persisted = reopened
        .execute_sql("SELECT id, amount FROM ledger ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    let persisted_sum = reopened
        .execute_sql("SELECT total FROM ledger_sum;")
        .unwrap();
    assert_eq!(rows(&persisted_sum[0]), &vec![vec![Value::Int(30)]]);
}

struct ScanYieldInjector {
    yielded: std::sync::atomic::AtomicU64,
}

impl YieldInjector for ScanYieldInjector {
    fn should_yield(&self, _: u64, _: u64, point: YieldPoint) -> bool {
        point.family == "select_scan" && {
            let n = self.yielded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            n == 1
        }
    }
}

impl FailureInjector for ScanYieldInjector {
    fn inject_failure(&self, _: u64, _: u64, _: PointAlias) -> Option<IoError> {
        None
    }
}

type PointAlias = YieldPoint;

#[test]
fn yield_and_failure_hooks_cancel_long_scans_deterministically() {
    let mut env = SimEnv::new(8104, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "yield_test").unwrap();
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    let mut sql = String::from("INSERT INTO t VALUES ");
    for i in 0..130 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({i},{i})"));
    }
    sql.push(';');
    engine.execute_sql(&sql).unwrap();

    let injector = Arc::new(ScanYieldInjector {
        yielded: std::sync::atomic::AtomicU64::new(0),
    });
    let hooks = std::rc::Rc::new(ExecutionHooks {
        yield_injector: Some(injector.clone() as Arc<dyn YieldInjector>),
        failure_injector: Some(injector.clone() as Arc<dyn FailureInjector>),
    });
    let outcome = axion_schema::with_execution_hooks(hooks, || {
        engine.execute_sql("SELECT id FROM t WHERE id >= 0;")
    });
    assert!(matches!(outcome, Err(SchemaError::Io(IoError::Interrupted))));

    // Without hooks the same query succeeds.
    let ok = engine.execute_sql("SELECT id FROM t WHERE id >= 0;").unwrap();
    assert_eq!(rows(&ok[0]).len(), 130);

    // Generic recording hooks can cancel at statement boundary.
    let recorder = RecordingHooks::new(1, 0);
    let hooks = recorder.as_hooks();
    let outcome = axion_schema::with_execution_hooks(hooks, || {
        engine.execute_sql("SELECT id FROM t;")
    });
    assert!(matches!(outcome, Err(SchemaError::Io(IoError::Interrupted))));
}

#[test]
fn structured_eqp_json_matches_executor_plan_and_parses() {
    let mut env = SimEnv::new(8105, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "eqp_test").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, v INT);
             INSERT INTO a VALUES (1, 10), (2, 20);
             CREATE INDEX a_v_idx ON a (v);",
        )
        .unwrap();
    let plain = engine
        .execute_sql("EXPLAIN SELECT id FROM a WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&plain[0]), &vec![vec![Value::Text("PrimaryKeyLookup".into())]]);

    let json_result = engine
        .execute_sql("EXPLAIN (FORMAT JSON) SELECT id FROM a WHERE id = 1;")
        .unwrap();
    let json = match &json_result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].0, "plan_json");
            match &rows[0][0] {
                Value::Text(s) => s.clone(),
                other => panic!("expected text, got {other:?}"),
            }
        }
        other => panic!("unexpected result: {other:?}"),
    };
    let summary = parse_eqp_json(&json).unwrap();
    assert_eq!(summary.operation, "select");
    assert_eq!(summary.node, "PrimaryKeyLookup");
    assert_eq!(summary.table.as_deref(), Some("a"));
    assert_eq!(summary.estimated_rows, Some(2));
    assert_eq!(summary.plan_tree_len, 2);
    assert!(json.contains("\"optimization\""));
    assert!(json.contains("\"plan_tree\""));

    // Join EQP includes per-source estimates in the plan tree aligned with tables.
    engine
        .execute_sql(
            "CREATE TABLE b (id INT PRIMARY KEY, a_id INT);
             INSERT INTO b VALUES (10, 1), (11, 2), (12, 3);",
        )
        .unwrap();
    let join_json = engine
        .execute_sql("EXPLAIN (FORMAT JSON) SELECT a.id, b.id FROM a JOIN b ON a.id = b.a_id;")
        .unwrap();
    let join_text = match &join_json[0] {
        QueryResult::Rows { rows, .. } => match &rows[0][0] {
            Value::Text(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected result: {other:?}"),
    };
    let join_json_value = axion_json::parse(&join_text).unwrap();
    let tree = join_json_value
        .get("plan_tree")
        .and_then(|v| v.as_array())
        .unwrap();
    assert_eq!(tree.len(), 3);
    assert_eq!(tree[1].get("table").and_then(|v| v.as_str()), Some("a"));
    assert_eq!(tree[1].get("estimated_rows").and_then(|v| v.as_u64()), Some(2));
    assert_eq!(tree[2].get("table").and_then(|v| v.as_str()), Some("b"));
    assert_eq!(tree[2].get("estimated_rows").and_then(|v| v.as_u64()), Some(3));
    let join_summary = parse_eqp_json(&join_text).unwrap();
    assert_eq!(join_summary.estimated_rows, Some(2));
    assert_eq!(join_summary.plan_tree_len, 3);

    let plain_index = engine
        .execute_sql("EXPLAIN SELECT id FROM a WHERE v = 20;")
        .unwrap();
    let plain_plan = match &plain_index[0] {
        QueryResult::Rows { rows, .. } => match &rows[0][0] {
            Value::Text(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected result: {other:?}"),
    };
    let index_json = engine
        .execute_sql("EXPLAIN JSON SELECT id FROM a WHERE v = 20;")
        .unwrap();
    let text = match &index_json[0] {
        QueryResult::Rows { rows, .. } => match &rows[0][0] {
            Value::Text(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected result: {other:?}"),
    };
    assert_eq!(parse_eqp_json(&text).unwrap().node, plain_plan);

    let insert_json = engine
        .execute_sql("EXPLAIN (FORMAT JSON) INSERT INTO a VALUES (9, 90);")
        .unwrap();
    let insert_text = match &insert_json[0] {
        QueryResult::Rows { rows, .. } => match &rows[0][0] {
            Value::Text(s) => s.clone(),
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected result: {other:?}"),
    };
    let insert_summary = parse_eqp_json(&insert_text).unwrap();
    assert_eq!(insert_summary.operation, "insert");
    assert_eq!(insert_summary.node, "Insert");

    // EXPLAIN JSON is non-mutating for DML and rejects unsupported statements.
    assert!(engine.execute_sql("EXPLAIN JSON TRUNCATE TABLE a;").is_err());
    let count = engine.execute_sql("SELECT COUNT(*) FROM a;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(2)]]);
    assert!(engine.execute_sql("EXPLAIN (FORMAT YAML) SELECT 1;").is_err());
}
