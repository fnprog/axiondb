use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ChangeOp, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn retention_prune_and_changefeeds_survive_reopen_and_checkpoint() {
    let mut env = SimEnv::new(9201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_retention").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             CREATE CHANGEFEED feed_t ON t;
             INSERT INTO t VALUES (1, 10), (2, 20);
             UPDATE t SET v = 11 WHERE id = 1;
             DELETE FROM t WHERE id = 2;",
        )
        .unwrap();
    assert_eq!(engine.cdc_current_cursor().unwrap(), 4);
    assert_eq!(engine.cdc_retained_events().unwrap(), 4);

    // Retention keeps the last 2 events (seq 3 and 4).
    let pruned = engine.set_cdc_retention(Some(2)).unwrap();
    assert_eq!(pruned, 2);
    assert_eq!(engine.cdc_retention().unwrap(), Some(2));
    assert_eq!(engine.cdc_retained_events().unwrap(), 2);
    // Zero retention is rejected.
    assert!(engine.set_cdc_retention(Some(0)).is_err());

    let retained = engine.changes_since(None, None, None).unwrap();
    assert_eq!(retained.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3, 4]);
    assert_eq!(retained.pruned_through, 2);
    assert_eq!(retained.next_cursor, 4);
    let expired = engine.changes_since(None, Some(0), None).unwrap_err();
    assert!(matches!(
        expired,
        SchemaError::ChangeCursorExpired {
            requested: 0,
            earliest_available: 3
        }
    ));
    // A cursor exactly at the prune watermark resumes cleanly.
    assert_eq!(
        engine
            .changes_since(None, Some(2), None)
            .unwrap()
            .events
            .iter()
            .map(|e| e.seq)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );

    // Manual pruning persists across checkpoint and reopen.
    assert_eq!(engine.prune_changes_through(3).unwrap(), 1);
    assert_eq!(engine.prune_changes_through(3).unwrap(), 0);
    assert_eq!(engine.prune_changes_through(999).unwrap(), 1);
    assert_eq!(engine.cdc_retained_events().unwrap(), 0);
    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    env.crash();

    let mut reopened = TableEngine::open(&mut env, "cdc_retention").unwrap();
    assert_eq!(reopened.cdc_current_cursor().unwrap(), 4);
    assert_eq!(reopened.cdc_retention().unwrap(), Some(2));
    assert_eq!(reopened.cdc_retained_events().unwrap(), 0);
    assert!(reopened.changes_since(None, None, None).unwrap().events.is_empty());
    let expired = reopened.changes_since(None, Some(2), None).unwrap_err();
    assert!(matches!(
        expired,
        SchemaError::ChangeCursorExpired {
            requested: 2,
            earliest_available: 5
        }
    ));
    assert!(reopened.get_changefeed("feed_t").unwrap().is_some());

    // New writes continue monotonic sequencing after prune/reopen; retention auto-prunes.
    reopened
        .execute_sql("INSERT INTO t VALUES (3, 30); UPDATE t SET v = 31 WHERE id = 3;")
        .unwrap();
    let batch = reopened.changes_since(None, None, None).unwrap();
    assert_eq!(batch.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![5, 6]);
    assert_eq!(batch.pruned_through, 4);
    assert_eq!(batch.events[0].op, ChangeOp::Insert);
    assert_eq!(batch.events[1].op, ChangeOp::Update);

    // Turning retention off keeps all future events.
    reopened.set_cdc_retention(None).unwrap();
    reopened.execute_sql("INSERT INTO t VALUES (4, 40);").unwrap();
    let batch = reopened.changes_since(None, Some(6), None).unwrap();
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].seq, 7);

    // SQL surfaces cursor expiry too.
    reopened.set_cdc_retention(Some(1)).unwrap();
    let err = reopened
        .execute_sql("SHOW CHANGES SINCE 5;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ChangeCursorExpired { .. }));
    let show = reopened.execute_sql("SHOW CHANGES;").unwrap();
    assert_eq!(rows(&show[0]).len(), 1);
    assert_eq!(rows(&show[0])[0][0], Value::Int(7));
}

#[test]
fn crash_recovery_preserves_checkpoint_and_wal_cdc_entries() {
    let mut env = SimEnv::new(9202, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "cdc_crash").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             CREATE CHANGEFEED feed_t ON t;
             INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);",
        )
        .unwrap();
    // Flush the first three events into an SSTable checkpoint.
    engine.checkpoint(&mut env).unwrap();
    // These two mutations only live in the WAL until crash.
    engine
        .execute_sql(
            "INSERT INTO t (id, v) VALUES (4, 30)
             ON CONFLICT (id) DO UPDATE SET v = 40;
             DELETE FROM t WHERE id = 1;",
        )
        .unwrap();
    let before = engine.changes_since(None, None, None).unwrap();
    assert_eq!(before.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
    assert_eq!(before.events[3].op, ChangeOp::Insert);
    assert_eq!(before.events[4].op, ChangeOp::Delete);

    drop(engine);
    env.crash();
    let mut reopened = TableEngine::open(&mut env, "cdc_crash").unwrap();
    let after = reopened.changes_since(None, None, None).unwrap();
    assert_eq!(after, before);
    assert_eq!(reopened.cdc_current_cursor().unwrap(), 5);
    assert_eq!(reopened.get_changefeed("feed_t").unwrap().unwrap().table.as_deref(), Some("t"));

    // Sequence continues monotonically after WAL recovery without reusing numbers.
    reopened
        .execute_sql("UPDATE t SET v = 21 WHERE id = 2;")
        .unwrap();
    let tail = reopened.changes_since(None, Some(5), None).unwrap();
    assert_eq!(tail.events.len(), 1);
    assert_eq!(tail.events[0].seq, 6);
    assert_eq!(tail.events[0].op, ChangeOp::Update);
    assert_eq!(tail.events[0].row_key, axion_schema::codec::encode_key_value(&Value::Int(2)));
}
