use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ChangeOp, JsonlSink, MemorySink, QueryResult, SchemaError, TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query_rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    rows(&results[0]).clone()
}

#[test]
fn insert_update_delete_streams_and_row_images() {
    let mut env = SimEnv::new(9101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_streams").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                qty INT NOT NULL,
                abs_qty INT GENERATED ALWAYS AS (ABS(qty)) STORED
             );",
        )
        .unwrap();
    let table_id = engine.get_table("items").unwrap().id;

    engine
        .execute_sql("INSERT INTO items (id, name, qty) VALUES (1, 'apple', 2), (2, 'pear', 3);")
        .unwrap();
    engine
        .execute_sql("UPDATE items SET qty = 5 WHERE id = 1;")
        .unwrap();
    // No-op update must not emit an event.
    engine
        .execute_sql("UPDATE items SET qty = 5 WHERE id = 1;")
        .unwrap();
    engine
        .execute_sql("DELETE FROM items WHERE id = 2;")
        .unwrap();

    let batch = engine.changes_since(None, None, None).unwrap();
    assert_eq!(batch.latest_cursor, 4);
    assert_eq!(batch.next_cursor, 4);
    assert_eq!(batch.pruned_through, 0);
    assert!(!batch.has_more);
    assert_eq!(batch.events.len(), 4);

    let e1 = &batch.events[0];
    assert_eq!((e1.seq, e1.op, e1.table.as_str()), (1, ChangeOp::Insert, "items"));
    assert_eq!(e1.table_id, table_id);
    assert_eq!(e1.old_row, None);
    assert_eq!(
        e1.new_row,
        Some(vec![
            Value::Int(1),
            Value::Text("apple".into()),
            Value::Int(2),
            Value::Int(2),
        ])
    );
    assert!(e1.old_values.is_empty());
    let all_new: BTreeMap<String, Value> = [
        ("id".to_string(), Value::Int(1)),
        ("name".to_string(), Value::Text("apple".into())),
        ("qty".to_string(), Value::Int(2)),
        ("abs_qty".to_string(), Value::Int(2)),
    ]
    .into_iter()
    .collect();
    assert_eq!(e1.new_values, all_new);

    let e2 = &batch.events[1];
    assert_eq!((e2.seq, e2.op), (2, ChangeOp::Insert));
    assert_eq!(e2.new_row.as_ref().unwrap()[2], Value::Int(3));
    assert_eq!(e2.new_row.as_ref().unwrap()[3], Value::Int(3));

    // Update carries before/after images and only changed column values.
    let e3 = &batch.events[2];
    assert_eq!((e3.seq, e3.op), (3, ChangeOp::Update));
    assert_eq!(
        e3.old_row,
        Some(vec![
            Value::Int(1),
            Value::Text("apple".into()),
            Value::Int(2),
            Value::Int(2),
        ])
    );
    assert_eq!(
        e3.new_row,
        Some(vec![
            Value::Int(1),
            Value::Text("apple".into()),
            Value::Int(5),
            Value::Int(5),
        ])
    );
    assert_eq!(
        e3.old_values,
        BTreeMap::from([
            ("qty".to_string(), Value::Int(2)),
            ("abs_qty".to_string(), Value::Int(2)),
        ])
    );
    assert_eq!(
        e3.new_values,
        BTreeMap::from([
            ("qty".to_string(), Value::Int(5)),
            ("abs_qty".to_string(), Value::Int(5)),
        ])
    );
    assert_eq!(e3.row_key, axion_schema::codec::encode_key_value(&Value::Int(1)));

    // Delete carries full old image and no new image.
    let e4 = &batch.events[3];
    assert_eq!((e4.seq, e4.op), (4, ChangeOp::Delete));
    assert_eq!(e4.new_row, None);
    assert_eq!(
        e4.old_row,
        Some(vec![
            Value::Int(2),
            Value::Text("pear".into()),
            Value::Int(3),
            Value::Int(3),
        ])
    );
    assert_eq!(e4.old_values.len(), 4);
    assert!(e4.new_values.is_empty());

    // JSONL sink receives the same deterministic stream.
    let mut jsonl = JsonlSink::new(Vec::new());
    let delivered = engine.deliver_changes(&mut jsonl, None, None, None).unwrap();
    assert_eq!(delivered.events, batch.events);
    let text = String::from_utf8(jsonl.into_inner()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(lines[0].contains("\"seq\":1"));
    assert!(lines[0].contains("\"op\":\"insert\""));
    assert!(lines[0].contains("\"table\":\"items\""));
    assert!(lines[2].contains("\"old_values\":{\"abs_qty\":2,\"qty\":2}"));
    assert!(lines[2].contains("\"new_values\":{\"abs_qty\":5,\"qty\":5}"));
    assert!(lines[3].contains("\"op\":\"delete\""));

    let mut mem = MemorySink::new();
    engine.deliver_changes(&mut mem, None, Some(2), Some(1)).unwrap();
    assert_eq!(mem.events.len(), 1);
    assert_eq!(mem.events[0].seq, 3);
}

#[test]
fn on_conflict_errors_and_noop_do_not_emit_spurious_changes() {
    let mut env = SimEnv::new(9102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_conflict").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, email TEXT UNIQUE NOT NULL, qty INT CHECK (qty >= 0));
             INSERT INTO items VALUES (1, 'a@x', 10), (2, 'b@x', 20);",
        )
        .unwrap();
    let head = engine.cdc_current_cursor().unwrap();
    assert_eq!(head, 2);

    // ON CONFLICT DO NOTHING on existing PK emits nothing for the skipped row,
    // and one insert event for the accepted row.
    engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'ignored@x', 99), (3, 'c@x', 30)
             ON CONFLICT DO NOTHING;",
        )
        .unwrap();
    let events = engine.changes_since(None, Some(head), None).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].op, ChangeOp::Insert);
    assert_eq!(events[0].new_row.as_ref().unwrap()[0], Value::Int(3));

    // ON CONFLICT DO UPDATE is an update event, not insert+delete.
    let cursor = engine.cdc_current_cursor().unwrap();
    engine
        .execute_sql(
            "INSERT INTO items VALUES (2, 'new@x', 99)
             ON CONFLICT (id) DO UPDATE SET qty = 77;",
        )
        .unwrap();
    let events = engine.changes_since(None, Some(cursor), None).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].op, ChangeOp::Update);
    assert_eq!(events[0].old_values["qty"], Value::Int(20));
    assert_eq!(events[0].new_values["qty"], Value::Int(77));

    // Failed inserts/updates/deletes emit nothing.
    let cursor = engine.cdc_current_cursor().unwrap();
    assert!(engine
        .execute_sql("INSERT INTO items VALUES (1, 'dup@x', 1);")
        .is_err());
    assert!(engine
        .execute_sql("INSERT INTO items VALUES (4, 'd@x', -1);")
        .is_err());
    assert!(engine
        .execute_sql("UPDATE items SET qty = -5 WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("DELETE FROM missing WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("DELETE FROM items WHERE qty = 999;")
        .is_ok());
    assert_eq!(engine.cdc_current_cursor().unwrap(), cursor);
    assert!(engine
        .changes_since(None, Some(cursor), None)
        .unwrap()
        .events
        .is_empty());
}

#[test]
fn cursor_pagination_table_filter_and_deterministic_order() {
    fn run() -> (TableEngine<SimEnv>, u64) {
        let mut env = SimEnv::new(9103, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "cdc_cursor").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE a (id INT PRIMARY KEY, v INT);
                 CREATE TABLE b (id INT PRIMARY KEY, v INT);
                 INSERT INTO a VALUES (1, 10), (2, 20);
                 INSERT INTO b VALUES (1, 100);
                 UPDATE a SET v = 11 WHERE id = 1;
                 INSERT INTO b VALUES (2, 200);
                 DELETE FROM a WHERE id = 2;",
            )
            .unwrap();
        let cursor = engine.cdc_current_cursor().unwrap();
        (engine, cursor)
    }

    let (engine, head) = run();
    assert_eq!(head, 6);
    let all = engine.changes_since(None, None, None).unwrap();
    assert_eq!(all.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5, 6]);

    // Page through with limit 2 and a resume token.
    let mut paged = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let batch = engine.changes_since(None, cursor, Some(2)).unwrap();
        paged.extend(batch.events.iter().map(|e| e.seq).collect::<Vec<_>>());
        cursor = Some(batch.next_cursor);
        pages += 1;
        if !batch.has_more {
            assert_eq!(batch.next_cursor, head);
            break;
        }
        assert_eq!(batch.events.len(), 2);
    }
    assert_eq!(pages, 3);
    assert_eq!(paged, vec![1, 2, 3, 4, 5, 6]);

    // Table filter advances the cursor past unrelated events.
    let only_b = engine.changes_since(Some("b"), None, None).unwrap();
    assert_eq!(only_b.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3, 5]);
    assert_eq!(only_b.next_cursor, head);
    assert!(only_b.events.iter().all(|e| e.table == "b"));
    let after = engine
        .changes_since(Some("b"), Some(only_b.next_cursor), None)
        .unwrap();
    assert!(after.events.is_empty());
    assert_eq!(after.next_cursor, head);

    // Filtered pagination marks has_more only when another matching event exists.
    let page1 = engine.changes_since(Some("b"), None, Some(1)).unwrap();
    assert_eq!(page1.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3]);
    assert!(page1.has_more);
    assert_eq!(page1.next_cursor, 3);
    let page2 = engine.changes_since(Some("b"), Some(page1.next_cursor), Some(1)).unwrap();
    assert_eq!(page2.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![5]);
    assert!(!page2.has_more);
    assert_eq!(page2.next_cursor, head);

    // Identical workload produces identical ordered events (except for fresh table ids).
    let (engine2, _) = run();
    let all2 = engine2.changes_since(None, None, None).unwrap();
    let signature = |events: &[axion_schema::ChangeEvent]| {
        events
            .iter()
            .map(|e| (e.seq, e.table.clone(), e.op, e.row_key.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(signature(&all.events), signature(&all2.events));
}

#[test]
fn changefeed_ddl_sql_and_catalog_persistence() {
    let mut env = SimEnv::new(9104, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_feeds").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT);
             CREATE CHANGEFEED feed_a;
             CREATE CHANGEFEED IF NOT EXISTS feed_a ON items;
             CREATE CHANGEFEED feed_b ON items;",
        )
        .unwrap();
    assert_eq!(engine.cdc_current_cursor().unwrap(), 0);
    let feeds = engine.list_changefeeds().unwrap();
    assert_eq!(feeds.len(), 2);
    assert_eq!(feeds[0].name, "feed_a");
    assert_eq!(feeds[0].table, None);
    assert_eq!(feeds[1].name, "feed_b");
    assert_eq!(feeds[1].table.as_deref(), Some("items"));

    let dup = engine
        .execute_sql("CREATE CHANGEFEED feed_a;")
        .unwrap_err();
    assert!(matches!(dup, SchemaError::ChangefeedAlreadyExists(_)));
    assert_eq!(dup.sqlstate(), "42P07");
    let missing_table = engine
        .execute_sql("CREATE CHANGEFEED bad ON nope;")
        .unwrap_err();
    assert!(matches!(missing_table, SchemaError::TableNotFound(_)));

    let shown = query_rows(&mut engine, "SHOW CHANGEFEEDS;");
    assert_eq!(
        shown,
        vec![
            vec![Value::Text("feed_a".into()), Value::Null],
            vec![
                Value::Text("feed_b".into()),
                Value::Text("items".into())
            ],
        ]
    );

    engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 10);
             UPDATE items SET v = 11 WHERE id = 1;
             CREATE CHANGEFEED feed_c ON items;
             DROP CHANGEFEED feed_a;
             DROP CHANGEFEED IF EXISTS missing;",
        )
        .unwrap();
    assert!(engine.get_changefeed("feed_a").unwrap().is_none());
    assert_eq!(engine.list_changefeeds().unwrap().len(), 2);
    let missing = engine.execute_sql("DROP CHANGEFEED nope;").unwrap_err();
    assert!(matches!(missing, SchemaError::ChangefeedNotFound(_)));

    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    env.crash();
    let mut reopened = TableEngine::open(&mut env, "cdc_feeds").unwrap();
    assert_eq!(reopened.list_changefeeds().unwrap().len(), 2);
    assert!(reopened.get_changefeed("feed_b").unwrap().is_some());
    // SQL SHOW CHANGES exposes the stream and supports ON/SINCE/LIMIT.
    let show = reopened
        .execute_sql("SHOW CHANGES ON items SINCE 0 LIMIT 1;")
        .unwrap();
    match &show[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns.len(), 8);
            assert_eq!(columns[0].0, "seq");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Int(1));
            assert_eq!(rows[0][1], Value::Text("items".into()));
            assert_eq!(rows[0][2], Value::Text("insert".into()));
        }
        other => panic!("unexpected result: {other:?}"),
    }
    let show_all = query_rows(&mut reopened, "SHOW CHANGES;");
    assert_eq!(show_all.len(), 2);
    assert_eq!(show_all[1][2], Value::Text("update".into()));
}

#[test]
fn ddl_truncate_and_noop_behavior() {
    let mut env = SimEnv::new(9105, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_ddl").unwrap();
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    assert_eq!(engine.cdc_current_cursor().unwrap(), 0);

    engine
        .execute_sql(
            "INSERT INTO t VALUES (1, 10), (2, 20);
             CREATE INDEX idx_t_v ON t (v);
             ALTER TABLE t ADD COLUMN extra INT;",
        )
        .unwrap();
    let cursor = engine.cdc_current_cursor().unwrap();
    assert_eq!(cursor, 2);

    // No-op DML and failed DML emit no changes.
    engine.execute_sql("UPDATE t SET v = 10 WHERE id = 999;").unwrap();
    engine.execute_sql("DELETE FROM t WHERE id = 999;").unwrap();
    assert!(engine
        .execute_sql("INSERT INTO t VALUES (1, 99, NULL);")
        .is_err());
    assert_eq!(engine.cdc_current_cursor().unwrap(), cursor);

    // TRUNCATE emits one delete per row in ascending primary-key order.
    engine.execute_sql("TRUNCATE TABLE t;").unwrap();
    let events = engine.changes_since(None, Some(cursor), None).unwrap().events;
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e.op == ChangeOp::Delete));
    assert_eq!(events[0].old_row.as_ref().unwrap()[0], Value::Int(1));
    assert_eq!(events[1].old_row.as_ref().unwrap()[0], Value::Int(2));

    // Empty truncate and DROP TABLE emit no row changes.
    let cursor = engine.cdc_current_cursor().unwrap();
    engine.execute_sql("TRUNCATE TABLE t;").unwrap();
    engine.execute_sql("DROP TABLE t;").unwrap();
    assert_eq!(engine.cdc_current_cursor().unwrap(), cursor);
}

#[test]
fn triggers_and_cascades_emit_deterministic_interactions() {
    fn run_trigger() -> Vec<(u64, String, ChangeOp)> {
        let mut env = SimEnv::new(9106, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "cdc_triggers").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE items (id INT PRIMARY KEY, v INT);
                 CREATE TABLE audit (id INT PRIMARY KEY, item_id INT, note TEXT NOT NULL);
                 CREATE TRIGGER trg_ins AFTER INSERT ON items FOR EACH ROW
                 EXECUTE 'INSERT INTO audit (id, item_id, note) VALUES (:NEW.id, :NEW.id, ''ins'')';
                 INSERT INTO items VALUES (1, 10);
                 UPDATE items SET v = 11 WHERE id = 1;
                 DELETE FROM items WHERE id = 1;",
            )
            .unwrap();
        let events = engine.changes_since(None, None, None).unwrap().events;
        for e in &events {
            assert!(e.seq > 0);
        }
        events
            .iter()
            .map(|e| (e.seq, e.table.clone(), e.op))
            .collect()
    }
    let triggered = run_trigger();
    assert_eq!(
        triggered,
        vec![
            (1, "items".to_string(), ChangeOp::Insert),
            (2, "audit".to_string(), ChangeOp::Insert),
            (3, "items".to_string(), ChangeOp::Update),
            (4, "items".to_string(), ChangeOp::Delete),
        ]
    );
    assert_eq!(triggered, run_trigger());

    fn run_cascade() -> Vec<(String, ChangeOp)> {
        let mut env = SimEnv::new(9107, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "cdc_cascade").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE parent (id INT PRIMARY KEY, v INT);
                 CREATE TABLE child_cascade (
                    id INT PRIMARY KEY,
                    pid INT REFERENCES parent(id) ON DELETE CASCADE
                 );
                 CREATE TABLE child_set_null (
                    id INT PRIMARY KEY,
                    pid INT REFERENCES parent(id) ON DELETE SET NULL
                 );
                 INSERT INTO parent VALUES (1, 10);
                 INSERT INTO child_cascade VALUES (10, 1);
                 INSERT INTO child_set_null VALUES (20, 1);",
            )
            .unwrap();
        let cursor = engine.cdc_current_cursor().unwrap();
        engine.execute_sql("DELETE FROM parent WHERE id = 1;").unwrap();
        let events = engine.changes_since(None, Some(cursor), None).unwrap().events;
        let mapped = events
            .iter()
            .map(|e| (e.table.clone(), e.op))
            .collect::<Vec<_>>();
        // SET NULL update runs before the delete batch; delete tables are ordered by name then pk.
        assert_eq!(
            mapped,
            vec![
                ("child_set_null".to_string(), ChangeOp::Update),
                ("child_cascade".to_string(), ChangeOp::Delete),
                ("parent".to_string(), ChangeOp::Delete),
            ]
        );
        let set_null = &events[0];
        assert_eq!(set_null.old_values["pid"], Value::Int(1));
        assert_eq!(set_null.new_values["pid"], Value::Null);
        assert_eq!(set_null.new_row.as_ref().unwrap()[1], Value::Null);
        mapped
    }
    assert_eq!(run_cascade(), run_cascade());
}
