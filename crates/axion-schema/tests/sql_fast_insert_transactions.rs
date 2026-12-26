use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ChangeOp, QueryResult, RowFilter, SchemaError, TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn command(engine: &mut TableEngine<SimEnv>, sql: &str) -> String {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    match &results[0] {
        QueryResult::Command { tag } => tag.clone(),
        other => panic!("expected command, got {other:?}"),
    }
}

#[test]
fn single_row_literal_and_column_list_fast_paths_preserve_semantics() {
    let mut env = SimEnv::new(8801, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fast_insert").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                qty INT CHECK (qty > 0),
                note TEXT DEFAULT 'dflt',
                WITH SYSTEM_TIME
             );
             CREATE INDEX idx_items_grp ON items (grp);
             CREATE TABLE audit (id INT PRIMARY KEY, msg TEXT NOT NULL, WITH SYSTEM_TIME);
             CREATE TRIGGER trg_items AFTER INSERT ON items FOR EACH ROW
                 EXECUTE 'INSERT INTO audit VALUES (:NEW.id, :NEW.note)';
             CREATE TABLE gen (id INT PRIMARY KEY, a INT, b INT GENERATED ALWAYS AS (a * 2) STORED);",
        )
        .unwrap();

    // Single-row literal INSERT, column-list reorder, and omitted column default.
    assert_eq!(
        command(&mut engine, "INSERT INTO items VALUES (1, 1, 10, 'a');"),
        "INSERT 0 1"
    );
    assert_eq!(
        command(&mut engine, "INSERT INTO items (grp, id, qty) VALUES (2, 2, 20);"),
        "INSERT 0 1"
    );
    assert_eq!(
        command(
            &mut engine,
            "INSERT INTO items (note, id, grp, qty) VALUES ('reordered', 3, 2, 30);",
        ),
        "INSERT 0 1"
    );
    assert_eq!(
        command(&mut engine, "INSERT INTO items VALUES (4, 1, 40, 'four');"),
        "INSERT 0 1"
    );
    assert_eq!(
        command(&mut engine, "INSERT INTO items VALUES (7, 3, 70, 'seven');"),
        "INSERT 0 1"
    );
    assert_eq!(
        command(
            &mut engine,
            "INSERT INTO items (id, grp, qty, note) SELECT 8, 3, 80, 'select' FROM items WHERE id = 1;",
        ),
        "INSERT 0 1"
    );
    // Expressions/functions in VALUES are still rejected by the general parser.
    let err = engine
        .execute_sql("INSERT INTO items (id, grp, qty, note) VALUES (5, 1, 50, UPPER('fn'));")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO items VALUES (6, 1, 20 + 30, 'expr');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    assert_eq!(
        command(
            &mut engine,
            "INSERT INTO items VALUES (1, 9, 90, 'upsert') ON CONFLICT (id) DO UPDATE SET grp = 9, qty = 90, note = 'upsert';",
        ),
        "INSERT 0 1"
    );

    let all = engine
        .execute_sql("SELECT id, grp, qty, note FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![Value::Int(1), Value::Int(9), Value::Int(90), Value::Text("upsert".into())],
            vec![Value::Int(2), Value::Int(2), Value::Int(20), Value::Text("dflt".into())],
            vec![Value::Int(3), Value::Int(2), Value::Int(30), Value::Text("reordered".into())],
            vec![Value::Int(4), Value::Int(1), Value::Int(40), Value::Text("four".into())],
            vec![Value::Int(7), Value::Int(3), Value::Int(70), Value::Text("seven".into())],
            vec![Value::Int(8), Value::Int(3), Value::Int(80), Value::Text("select".into())],
        ]
    );

    // Indexed lookup sees rows inserted through both fast shapes.
    let indexed = engine
        .execute_sql("SELECT id FROM items WHERE grp = 2 ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&indexed[0]), &vec![vec![Value::Int(2)], vec![Value::Int(3)]]);

    // Triggers, history, and CDC are updated exactly once per fast insert.
    let audit = engine
        .execute_sql("SELECT id, msg FROM audit ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&audit[0]),
        &vec![
            vec![Value::Int(1), Value::Text("a".into())],
            vec![Value::Int(2), Value::Text("dflt".into())],
            vec![Value::Int(3), Value::Text("reordered".into())],
            vec![Value::Int(4), Value::Text("four".into())],
            vec![Value::Int(7), Value::Text("seven".into())],
            vec![Value::Int(8), Value::Text("select".into())],
        ]
    );
    // 7 item writes plus 6 trigger audit inserts each allocate one history/CDC entry.
    assert_eq!(engine.current_history_seq().unwrap(), 13);
    let events = engine
        .changes_since(Some("items"), None, None)
        .unwrap()
        .events;
    assert_eq!(events.len(), 7);
    assert_eq!(events[6].op, ChangeOp::Update);
    assert_eq!(
        events[6].new_values,
        BTreeMap::from([
            ("grp".to_string(), Value::Int(9)),
            ("note".to_string(), Value::Text("upsert".into())),
            ("qty".to_string(), Value::Int(90)),
        ])
    );

    // Fast-path validation still reports the ordinary errors.
    let err = engine
        .execute_sql("INSERT INTO items VALUES (9, 1, -1, 'bad');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    let err = engine
        .execute_sql("INSERT INTO items VALUES (1, 1, 10, 'dup');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    let err = engine
        .execute_sql("INSERT INTO items (id, id) VALUES (10, 10);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::DuplicateColumn(_)));
    let err = engine
        .execute_sql("INSERT INTO items (missing) VALUES (10);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));
    let err = engine
        .execute_sql("INSERT INTO items VALUES (10, 1);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO gen VALUES (1, 2, 4);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO gen (id, a, b) VALUES (1, 2, 4);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // Foreign-key violations still come from the fast path error surface.
    engine
        .execute_sql(
            "CREATE TABLE parent (id INT PRIMARY KEY);
             CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id));
             INSERT INTO parent VALUES (1);",
        )
        .unwrap();
    engine
        .execute_sql("INSERT INTO child VALUES (1, 1);")
        .unwrap();
    let err = engine
        .execute_sql("INSERT INTO child VALUES (2, 99);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(engine.table_row_count("child").unwrap(), 1);
}

#[test]
fn transaction_fast_inserts_preserve_savepoints_rls_rebases_and_rollback() {
    let mut env = SimEnv::new(8802, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fast_insert_txn").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, note TEXT, WITH SYSTEM_TIME);
             CREATE INDEX idx_items_grp ON items (grp);",
        )
        .unwrap();

    let run = |engine: &mut TableEngine<SimEnv>, session: u64, sql: &str| {
        engine
            .execute_sql_for_session(session, sql, &[])
            .unwrap_or_else(|e| panic!("session {session}: {sql}: {e:?}"))
    };

    run(&mut engine, 0, "BEGIN;");
    run(&mut engine, 0, "INSERT INTO items VALUES (1, 1, 'a');");
    run(&mut engine, 0, "INSERT INTO items (id, grp, note) VALUES (2, 1, 'b');");
    run(&mut engine, 0, "SAVEPOINT s;");
    run(&mut engine, 0, "INSERT INTO items VALUES (3, 2, 'c');");
    run(&mut engine, 0, "ROLLBACK TO SAVEPOINT s;");
    run(&mut engine, 0, "INSERT INTO items VALUES (4, 2, 'd');");
    run(&mut engine, 0, "SAVEPOINT rollback_all;");
    run(&mut engine, 0, "INSERT INTO items VALUES (5, 3, 'e');");
    run(&mut engine, 0, "ROLLBACK TO SAVEPOINT rollback_all;");
    run(&mut engine, 0, "COMMIT;");
    assert_eq!(
        rows(&run(&mut engine, 0, "SELECT id FROM items ORDER BY id;")[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(4)],
        ]
    );
    assert_eq!(engine.table_row_count("items").unwrap(), 3);

    // Row-level security falls back to the checked path and never bypasses filters.
    let filters = vec![RowFilter {
        table: "items".to_string(),
        column: "grp".to_string(),
        value: Value::Int(1),
    }];
    let denied = engine
        .execute_sql_with_row_filters("INSERT INTO items VALUES (10, 2, 'denied');", &filters)
        .unwrap_err();
    assert!(matches!(denied, SchemaError::PermissionDenied(_)));
    engine
        .execute_sql_with_row_filters("INSERT INTO items VALUES (10, 1, 'allowed');", &filters)
        .unwrap();
    assert_eq!(
        rows(&engine.execute_sql("SELECT grp FROM items WHERE id = 10;").unwrap()[0]),
        &vec![vec![Value::Int(1)]]
    );

    // Concurrent sessions commit single-row literal inserts; history/CDC/indexes/stats
    // must follow commit order and keep the deferred first bases correct.
    let base_seq = engine.current_history_seq().unwrap();
    let base_cursor = engine.cdc_current_cursor().unwrap();
    run(&mut engine, 1, "BEGIN ISOLATION LEVEL SERIALIZABLE;");
    run(&mut engine, 1, "INSERT INTO items VALUES (11, 4, 'tx1');");
    run(&mut engine, 2, "BEGIN;");
    run(&mut engine, 2, "INSERT INTO items (id, grp, note) VALUES (12, 4, 'tx2');");
    run(&mut engine, 3, "BEGIN ISOLATION LEVEL REPEATABLE READ;");
    run(&mut engine, 3, "INSERT INTO items VALUES (13, 5, 'tx3');");
    // Session 2 commits first and rebases session 1/3 deferred bases.
    run(&mut engine, 2, "COMMIT;");
    run(&mut engine, 1, "COMMIT;");
    run(&mut engine, 3, "COMMIT;");
    assert_eq!(engine.current_history_seq().unwrap(), base_seq + 3);
    assert_eq!(engine.cdc_current_cursor().unwrap(), base_cursor + 3);
    let events = engine
        .changes_since(None, Some(base_cursor), None)
        .unwrap()
        .events;
    let ids: Vec<i64> = events
        .iter()
        .map(|event| match &event.new_row.as_ref().unwrap()[0] {
            Value::Int(id) => *id,
            other => panic!("expected int id, got {other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![12, 11, 13]);
    assert_eq!(
        rows(&engine.execute_sql("SELECT id FROM items WHERE grp = 4 ORDER BY id;").unwrap()[0]),
        &vec![vec![Value::Int(11)], vec![Value::Int(12)]]
    );

    // Rolled-back fast inserts leave no rows, history/CDC tail, or index entries.
    let before = engine.current_history_seq().unwrap();
    let before_cursor = engine.cdc_current_cursor().unwrap();
    run(&mut engine, 0, "BEGIN; INSERT INTO items VALUES (20, 6, 'tmp');");
    run(&mut engine, 0, "ROLLBACK;");
    assert_eq!(engine.current_history_seq().unwrap(), before);
    assert_eq!(engine.cdc_current_cursor().unwrap(), before_cursor);
    assert!(engine
        .execute_sql("SELECT id FROM items WHERE grp = 6;")
        .unwrap()
        .iter()
        .all(|result| rows(result).is_empty()));
    assert_eq!(engine.table_row_count("items").unwrap(), 7);

    // Reopen verifies the committed fast-insert transaction state persists.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "fast_insert_txn").unwrap();
    let all = reopened
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(4)],
            vec![Value::Int(10)],
            vec![Value::Int(11)],
            vec![Value::Int(12)],
            vec![Value::Int(13)],
        ]
    );
    assert_eq!(reopened.table_row_count("items").unwrap(), 7);
}

#[test]
fn fast_transaction_insert_mixes_with_updates_deletes_savepoints_and_reopen() {
    let mut env = SimEnv::new(8803, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fast_mixed_txn").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, note TEXT, WITH SYSTEM_TIME);
             CREATE INDEX idx_items_grp ON items (grp);
             CREATE UNIQUE INDEX idx_items_val ON items (val);",
        )
        .unwrap();
    let run = |engine: &mut TableEngine<SimEnv>, sql: &str| {
        engine
            .execute_sql(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    };
    run(
        &mut engine,
        "BEGIN;
         INSERT INTO items VALUES (1, 1, 10, 'one');
         INSERT INTO items VALUES (2, 1, 20, 'two');
         UPDATE items SET val = 11 WHERE id = 1;
         INSERT INTO items VALUES (3, 2, 30, 'three');
         SAVEPOINT s;
         INSERT INTO items VALUES (4, 2, 40, 'four');
         INSERT INTO items VALUES (5, 3, 50, 'five');
         ROLLBACK TO SAVEPOINT s;
         INSERT INTO items VALUES (5, 3, 50, 'five');
         DELETE FROM items WHERE id = 2;
         INSERT INTO items VALUES (6, 4, 60, 'six');
         COMMIT;",
    );
    assert_eq!(engine.table_row_count("items").unwrap(), 4);
    let all = engine
        .execute_sql("SELECT id, grp, val, note FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1), Value::Int(11), Value::Text("one".into())],
            vec![Value::Int(3), Value::Int(2), Value::Int(30), Value::Text("three".into())],
            vec![Value::Int(5), Value::Int(3), Value::Int(50), Value::Text("five".into())],
            vec![Value::Int(6), Value::Int(4), Value::Int(60), Value::Text("six".into())],
        ]
    );
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id FROM items WHERE grp = 3 ORDER BY id;")
            .unwrap()[0]),
        &vec![vec![Value::Int(5)]]
    );
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id FROM items WHERE grp = 2 ORDER BY id;")
            .unwrap()[0]),
        &vec![vec![Value::Int(3)]]
    );
    // Deleted and rolled-back rows left no history or CDC events behind.
    let seq = engine.current_history_seq().unwrap();
    assert_eq!(seq, 7);
    let history = engine.row_history("items", &Value::Int(2)).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].op, axion_schema::HistoryOp::Insert);
    assert_eq!(history[1].op, axion_schema::HistoryOp::Delete);
    assert_eq!(engine.row_history("items", &Value::Int(4)).unwrap().len(), 0);
    let events = engine.changes_since(None, None, None).unwrap().events;
    assert_eq!(events.len(), 7);
    assert!(events.iter().all(|event| event.seq >= 1 && event.seq <= 7));

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "fast_mixed_txn").unwrap();
    assert_eq!(reopened.table_row_count("items").unwrap(), 4);
    assert_eq!(reopened.current_history_seq().unwrap(), seq);
    assert_eq!(
        rows(&reopened
            .execute_sql("SELECT id FROM items WHERE grp >= 2 ORDER BY id;")
            .unwrap()[0]),
        &vec![
            vec![Value::Int(3)],
            vec![Value::Int(5)],
            vec![Value::Int(6)],
        ]
    );
}

#[test]
fn fast_transaction_insert_handles_trigger_foreign_key_generated_and_rollback() {
    let mut env = SimEnv::new(8804, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fast_fk_txn").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parent (id INT PRIMARY KEY);
             CREATE TABLE child (
                id INT PRIMARY KEY,
                pid INT NOT NULL REFERENCES parent(id),
                a INT NOT NULL,
                b INT GENERATED ALWAYS AS (a * 2) STORED
             );
             CREATE INDEX idx_child_pid ON child (pid);
             CREATE TABLE audit (id INT PRIMARY KEY, msg INT NOT NULL);
             CREATE TRIGGER trg_child AFTER INSERT ON child FOR EACH ROW
                EXECUTE 'INSERT INTO audit VALUES (:NEW.id, :NEW.a)';",
        )
        .unwrap();
    engine
        .execute_sql(
            "BEGIN;
             INSERT INTO parent VALUES (1);
             SAVEPOINT s;
             INSERT INTO child (id, pid, a) VALUES (10, 1, 5);
             ROLLBACK TO SAVEPOINT s;
             INSERT INTO child (id, pid, a) VALUES (11, 1, 7);
             INSERT INTO child (id, pid, a) VALUES (12, 1, 9);
             COMMIT;",
        )
        .unwrap();
    assert_eq!(engine.table_row_count("child").unwrap(), 2);
    assert_eq!(engine.table_row_count("audit").unwrap(), 2);
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, pid, a, b FROM child ORDER BY id;")
            .unwrap()[0]),
        &vec![
            vec![Value::Int(11), Value::Int(1), Value::Int(7), Value::Int(14)],
            vec![Value::Int(12), Value::Int(1), Value::Int(9), Value::Int(18)],
        ]
    );
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, msg FROM audit ORDER BY id;")
            .unwrap()[0]),
        &vec![
            vec![Value::Int(11), Value::Int(7)],
            vec![Value::Int(12), Value::Int(9)],
        ]
    );
    // FK violation inside a transaction must not poison cached statistics or hseq.
    let err = engine
        .execute_sql(
            "BEGIN; INSERT INTO parent VALUES (2); INSERT INTO child (id, pid, a) VALUES (13, 99, 1);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    engine.execute_sql("ROLLBACK;").unwrap();
    engine
        .execute_sql(
            "BEGIN;
             INSERT INTO parent VALUES (2);
             INSERT INTO child (id, pid, a) VALUES (13, 2, 1);
             COMMIT;",
        )
        .unwrap();
    assert_eq!(engine.table_row_count("parent").unwrap(), 2);
    assert_eq!(engine.table_row_count("child").unwrap(), 3);
    assert_eq!(engine.table_row_count("audit").unwrap(), 3);
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, b FROM child WHERE id = 13;")
            .unwrap()[0]),
        &vec![vec![Value::Int(13), Value::Int(2)]]
    );
}

#[test]
fn schema_cache_tracks_active_session_and_uncommitted_ddl() {
    let mut env = SimEnv::new(8805, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fast_schema_sessions").unwrap();
    engine
        .execute_sql("CREATE TABLE base (id INT PRIMARY KEY, note TEXT);")
        .unwrap();
    let run = |engine: &mut TableEngine<SimEnv>, session: u64, sql: &str| {
        engine
            .execute_sql_for_session(session, sql, &[])
            .unwrap_or_else(|e| panic!("session {session}: {sql}: {e:?}"))
    };
    run(&mut engine, 1, "BEGIN;");
    run(
        &mut engine,
        1,
        "CREATE TABLE hidden (id INT PRIMARY KEY, note TEXT);",
    );
    run(&mut engine, 1, "INSERT INTO hidden VALUES (1, 'uncommitted');");
    // Session 2 must not observe session 1's uncommitted schema through the cache.
    let err = engine
        .execute_sql_for_session(2, "INSERT INTO hidden VALUES (2, 'nope');", &[])
        .unwrap_err();
    assert!(matches!(
        err,
        SchemaError::TableNotFound(_) | SchemaError::ParseError(_)
    ));
    run(&mut engine, 2, "INSERT INTO base VALUES (1, 'b1');");
    run(&mut engine, 1, "ROLLBACK;");
    let err = engine
        .execute_sql("INSERT INTO hidden VALUES (3, 'gone');")
        .unwrap_err();
    assert!(matches!(
        err,
        SchemaError::TableNotFound(_) | SchemaError::ParseError(_)
    ));
    engine
        .execute_sql("BEGIN; INSERT INTO base VALUES (2, 'b2'); COMMIT;")
        .unwrap();
    assert_eq!(
        rows(&engine
            .execute_sql("SELECT id, note FROM base ORDER BY id;")
            .unwrap()[0]),
        &vec![
            vec![Value::Int(1), Value::Text("b1".into())],
            vec![Value::Int(2), Value::Text("b2".into())],
        ]
    );
}
