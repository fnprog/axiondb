use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    HistoryOp, QueryResult, RowFilter, SchemaError, TableEngine, Value,
};

fn query_rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn rows_as_of(engine: &mut TableEngine<SimEnv>, table: &str, seq: u64) -> Vec<Vec<Value>> {
    query_rows(
        engine,
        &format!("SELECT * FROM {table} AS OF {seq} ORDER BY id;"),
    )
}

fn int(v: i64) -> Value {
    Value::Int(v)
}

fn text(s: &str) -> Value {
    Value::Text(s.to_string())
}

#[test]
fn history_captures_insert_update_delete_and_as_of_queries() {
    let mut env = SimEnv::new(7001, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_basic").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL, WITH SYSTEM_TIME);",
        )
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 0);
    assert!(engine.scan_table_as_of("items", 0).unwrap().is_empty());

    engine
        .execute_sql("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20);")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 1);

    engine
        .execute_sql("UPDATE items SET qty = 11, name = 'a2' WHERE id = 1;")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 2);

    engine
        .execute_sql("DELETE FROM items WHERE id = 2;")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 3);

    let seq0 = engine.scan_table_as_of("items", 0).unwrap();
    assert!(seq0.is_empty());
    let seq1 = engine.scan_table_as_of("items", 1).unwrap();
    assert_eq!(
        seq1,
        vec![
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
        ]
    );
    let seq2 = engine.scan_table_as_of("items", 2).unwrap();
    assert_eq!(
        seq2,
        vec![
            vec![int(1), text("a2"), int(11)],
            vec![int(2), text("b"), int(20)],
        ]
    );
    let seq3 = engine.scan_table_as_of("items", 3).unwrap();
    assert_eq!(seq3, vec![vec![int(1), text("a2"), int(11)]]);
    // A basis token beyond the latest sequence returns the latest state.
    assert_eq!(engine.scan_table_as_of("items", 99).unwrap(), seq3);

    let h1 = engine.row_history("items", &int(1)).unwrap();
    assert_eq!(h1.len(), 2);
    assert_eq!(h1[0].seq, 1);
    assert_eq!(h1[0].op, HistoryOp::Insert);
    assert_eq!(h1[0].row, vec![int(1), text("a"), int(10)]);
    assert_eq!(h1[1].seq, 2);
    assert_eq!(h1[1].op, HistoryOp::Update);
    assert_eq!(h1[1].row, vec![int(1), text("a2"), int(11)]);

    let h2 = engine.row_history("items", &int(2)).unwrap();
    assert_eq!(h2.len(), 2);
    assert_eq!(h2[0].seq, 1);
    assert_eq!(h2[0].op, HistoryOp::Insert);
    assert_eq!(h2[1].seq, 3);
    assert_eq!(h2[1].op, HistoryOp::Delete);
    assert_eq!(h2[1].row, vec![int(2), text("b"), int(20)]);

    // SQL surface: each as-of point is deterministic.
    assert!(rows_as_of(&mut engine, "items", 0).is_empty());
    assert_eq!(
        rows_as_of(&mut engine, "items", 1),
        vec![
            vec![int(1), text("a"), int(10)],
            vec![int(2), text("b"), int(20)],
        ]
    );
    assert_eq!(
        rows_as_of(&mut engine, "items", 2),
        vec![
            vec![int(1), text("a2"), int(11)],
            vec![int(2), text("b"), int(20)],
        ]
    );
    assert_eq!(
        rows_as_of(&mut engine, "items", 3),
        vec![vec![int(1), text("a2"), int(11)]]
    );
    // AS OF reads do not affect current rows.
    assert_eq!(
        engine.scan_table("items").unwrap(),
        vec![vec![int(1), text("a2"), int(11)]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT * FROM items AS OF 1;").len(),
        2
    );
}

#[test]
fn history_survives_checkpoint_wal_and_reopen() {
    let mut env = SimEnv::new(7002, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_reopen").unwrap();
    engine
        .execute_sql("CREATE TABLE kv (id INT PRIMARY KEY, v TEXT NOT NULL, WITH SYSTEM_TIME);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO kv VALUES (1, 'one');")
        .unwrap();
    engine
        .execute_sql("UPDATE kv SET v = 'two' WHERE id = 1;")
        .unwrap();
    let checkpointed_seq = engine.current_history_seq().unwrap();
    assert_eq!(checkpointed_seq, 2);
    engine.checkpoint(&mut env).unwrap();

    engine
        .execute_sql("INSERT INTO kv VALUES (2, 'other');")
        .unwrap();
    engine
        .execute_sql("DELETE FROM kv WHERE id = 1;")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 4);
    let before_reopen: Vec<Vec<Vec<Value>>> = (0..=4)
        .map(|seq| engine.scan_table_as_of("kv", seq).unwrap())
        .collect();
    let h1_before = engine.row_history("kv", &int(1)).unwrap();

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "bitemp_reopen").unwrap();
    assert_eq!(reopened.current_history_seq().unwrap(), 4);
    for (seq, expected) in before_reopen.iter().enumerate() {
        assert_eq!(
            &reopened.scan_table_as_of("kv", seq as u64).unwrap(),
            expected,
            "as-of seq {seq} after reopen"
        );
        assert_eq!(
            &rows_as_of(&mut reopened, "kv", seq as u64),
            expected,
            "SQL as-of seq {seq} after reopen"
        );
    }
    let h1_after = reopened.row_history("kv", &int(1)).unwrap();
    assert_eq!(h1_before, h1_after);
    assert_eq!(h1_after.len(), 3);
    assert_eq!(h1_after[2].op, HistoryOp::Delete);

    // Continue writing after reopen using the persisted sequence.
    reopened
        .execute_sql("INSERT INTO kv VALUES (3, 'three');")
        .unwrap();
    assert_eq!(reopened.current_history_seq().unwrap(), 5);
    assert_eq!(
        reopened.scan_table_as_of("kv", 5).unwrap(),
        vec![vec![int(2), text("other")], vec![int(3), text("three")]]
    );
}

#[test]
fn rls_constraints_triggers_and_indexes_interact_cleanly_with_history() {
    let mut env = SimEnv::new(7003, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_constraints").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE docs (id INT PRIMARY KEY, tenant INT NOT NULL, v INT NOT NULL,
               CHECK (v >= 0), WITH SYSTEM_TIME);
             CREATE TABLE audit (id INT PRIMARY KEY, doc_id INT NOT NULL, WITH SYSTEM_TIME);
             CREATE TRIGGER trg_docs AFTER UPDATE ON docs FOR EACH ROW
               EXECUTE 'INSERT INTO audit (id, doc_id) VALUES (:NEW.v, :NEW.id)';",
        )
        .unwrap();

    engine
        .execute_sql("INSERT INTO docs VALUES (1, 1, 5), (2, 2, 7);")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 1);

    // Failed constraints must not allocate a sequence or append history.
    assert!(matches!(
        engine.execute_sql("INSERT INTO docs VALUES (3, 1, -1);"),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("INSERT INTO docs VALUES (1, 1, 9);"),
        Err(SchemaError::PrimaryKeyViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("UPDATE docs SET v = -4 WHERE id = 1;"),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert_eq!(engine.current_history_seq().unwrap(), 1);
    assert_eq!(engine.row_history("docs", &int(1)).unwrap().len(), 1);

    // Update fires trigger, which captures its own history on the audit table.
    engine
        .execute_sql("UPDATE docs SET v = 6 WHERE id = 1;")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), 3);
    assert_eq!(
        engine.scan_table_as_of("audit", 2).unwrap(),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        engine.scan_table_as_of("audit", 3).unwrap(),
        vec![vec![int(6), int(1)]]
    );

    // RLS filters apply to historical reads with the same semantics as current reads.
    let filters = vec![RowFilter {
        table: "docs".to_string(),
        column: "tenant".to_string(),
        value: int(1),
    }];
    let at_seq1 = engine
        .execute_sql_with_row_filters("SELECT * FROM docs AS OF 1 ORDER BY id;", &filters)
        .unwrap();
    match &at_seq1[0] {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, &vec![vec![int(1), int(1), int(5)]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    let current_filtered = engine
        .execute_sql_with_row_filters("SELECT * FROM docs ORDER BY id;", &filters)
        .unwrap();
    match &current_filtered[0] {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows, &vec![vec![int(1), int(1), int(6)]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Index maintenance and unique reuse after delete still work; history is separate.
    engine
        .execute_sql("CREATE UNIQUE INDEX uq_v ON docs (v);")
        .unwrap();
    engine
        .execute_sql("DELETE FROM docs WHERE id = 2;")
        .unwrap();
    let after_delete = engine.current_history_seq().unwrap();
    assert_eq!(
        engine.scan_table_as_of("docs", after_delete).unwrap(),
        vec![vec![int(1), int(1), int(6)]]
    );
    // Unique value 7 is free after delete; reinserting is allowed and recorded.
    engine
        .execute_sql("INSERT INTO docs VALUES (4, 2, 7);")
        .unwrap();
    assert_eq!(engine.current_history_seq().unwrap(), after_delete + 1);
    assert!(matches!(
        engine.execute_sql("INSERT INTO docs VALUES (5, 2, 7);"),
        Err(SchemaError::UniqueViolation { .. })
    ));
    assert_eq!(engine.current_history_seq().unwrap(), after_delete + 1);
    assert_eq!(
        engine.row_history("docs", &int(4)).unwrap()[0].op,
        HistoryOp::Insert
    );
}

#[test]
fn foreign_key_cascade_delete_records_child_history() {
    let mut env = SimEnv::new(7004, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_fk").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (id INT PRIMARY KEY, WITH SYSTEM_TIME);
             CREATE TABLE children (id INT PRIMARY KEY, parent_id INT NOT NULL
               REFERENCES parents (id) ON DELETE CASCADE, WITH SYSTEM_TIME);
             INSERT INTO parents VALUES (1), (2);
             INSERT INTO children VALUES (10, 1), (11, 1), (12, 2);",
        )
        .unwrap();
    let insert_seq = engine.current_history_seq().unwrap();
    assert_eq!(insert_seq, 2);
    engine
        .execute_sql("DELETE FROM parents WHERE id = 1;")
        .unwrap();
    assert_eq!(engine.scan_table_as_of("children", 2).unwrap().len(), 3);
    let latest = engine.scan_table_as_of("children", 99).unwrap();
    assert_eq!(latest, vec![vec![int(12), int(2)]]);
    let h10 = engine.row_history("children", &int(10)).unwrap();
    assert_eq!(h10.len(), 2);
    assert_eq!(h10[0].op, HistoryOp::Insert);
    assert_eq!(h10[1].op, HistoryOp::Delete);
    assert!(h10[1].seq > 2);
}

#[test]
fn as_of_query_supports_where_joins_aggregates_and_subqueries() {
    let mut env = SimEnv::new(7005, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_query").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, dept TEXT NOT NULL, WITH SYSTEM_TIME);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL, WITH SYSTEM_TIME);
             INSERT INTO users VALUES (1, 'alice', 'eng'), (2, 'bob', 'eng'), (3, 'carol', 'sales');
             INSERT INTO orders VALUES (10, 1, 100), (11, 2, 40);
             UPDATE users SET dept = 'ops' WHERE id = 2;
             INSERT INTO orders VALUES (12, 1, 25);
             DELETE FROM users WHERE id = 3;",
        )
        .unwrap();
    // Seqs: 1 users insert, 2 orders insert, 3 user update, 4 order insert, 5 user delete.
    assert_eq!(engine.current_history_seq().unwrap(), 5);

    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT name FROM users AS OF 1 WHERE dept = 'eng' ORDER BY id;"
        ),
        vec![vec![text("alice")], vec![text("bob")]]
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT u.name, o.amount FROM users AS OF 2 u
             JOIN orders AS OF 2 o ON u.id = o.user_id
             ORDER BY o.amount DESC;"
        ),
        vec![
            vec![text("alice"), int(100)],
            vec![text("bob"), int(40)],
        ]
    );
    // Mix historical base with current join side.
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT u.name, o.amount FROM users AS OF 2 u
             JOIN orders o ON u.id = o.user_id
             ORDER BY o.id;"
        ),
        vec![
            vec![text("alice"), int(100)],
            vec![text("bob"), int(40)],
            vec![text("alice"), int(25)],
        ]
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount)
             FROM orders AS OF 2;"
        ),
        vec![vec![int(2), int(140), int(40), int(100)]]
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT name FROM users AS OF 4 WHERE id IN
               (SELECT user_id FROM orders AS OF 4 WHERE amount >= 50)
             ORDER BY id;"
        ),
        vec![vec![text("alice")]]
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT u.name FROM users AS OF 1 u
             LEFT JOIN orders AS OF 2 o ON u.id = o.user_id
             ORDER BY u.id;"
        ),
        vec![
            vec![text("alice")],
            vec![text("bob")],
            vec![text("carol")],
        ]
    );
    // Current table is unchanged by time-travel reads.
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM users ORDER BY id;"),
        vec![vec![int(1)], vec![int(2)]]
    );
}

#[test]
fn as_of_syntax_and_errors_are_deterministic() {
    let mut env = SimEnv::new(7006, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "bitemp_syntax").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, WITH SYSTEM_TIME);
             INSERT INTO t VALUES (1);
             CREATE VIEW v AS SELECT * FROM t;",
        )
        .unwrap();

    for bad in [
        "SELECT * FROM t AS OF;",
        "SELECT * FROM t AS OF 'x';",
        "SELECT * FROM t AS OF -1;",
        "SELECT * FROM t AS OF 1.5;",
        "SELECT * FROM t AS OF abc;",
        "SELECT * FROM t AS OF 1 AS OF 2;",
        "SELECT * FROM t AS OF 1 WHERE;",
        "SELECT * FROM v AS OF 1;",
        "WITH c AS (SELECT * FROM t) SELECT * FROM c AS OF 1;",
    ] {
        let err = engine.execute_sql(bad).unwrap_err();
        assert!(
            matches!(err, SchemaError::ParseError(_)),
            "SQL `{bad}` should fail with ParseError, got {err:?}"
        );
    }

    // Case-insensitive keyword and sequence zero are valid.
    assert!(query_rows(&mut engine, "select * from t as of 0;").is_empty());
    assert_eq!(
        query_rows(&mut engine, "select * from t as of 1;"),
        vec![vec![int(1)]]
    );
    // Failed parses did not mutate state or history sequence.
    assert_eq!(engine.current_history_seq().unwrap(), 1);
    assert_eq!(engine.scan_table("t").unwrap(), vec![vec![int(1)]]);
}
