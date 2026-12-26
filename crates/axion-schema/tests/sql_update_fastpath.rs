use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ChangeOp, HistoryOp, QueryResult, RowFilter, SchemaError, TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query_rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&results[0]).clone()
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

fn int(v: i64) -> Value {
    Value::Int(v)
}

fn text(v: &str) -> Value {
    Value::Text(v.to_string())
}

#[test]
fn fast_path_updates_non_indexed_and_indexed_columns() {
    let mut env = SimEnv::new(9301, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_columns").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, note TEXT NOT NULL);
         CREATE INDEX idx_items_grp ON items (grp);
         INSERT INTO items VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b'), (3, 1, 30, 'c');",
    );

    exec(&mut engine, "UPDATE items SET val = 11, note = 'A' WHERE id = 1;");
    assert_eq!(
        query_rows(&mut engine, "SELECT val, note FROM items WHERE id = 1;"),
        vec![vec![int(11), text("A")]]
    );

    // Non-unique index entries move with the indexed column.
    exec(&mut engine, "UPDATE items SET grp = 9 WHERE id = 3;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM items WHERE grp = 1 ORDER BY id;"),
        vec![vec![int(1)]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM items WHERE grp = 9 ORDER BY id;"),
        vec![vec![int(3)]]
    );
    // Updating an already indexed value back to its old value leaves one entry.
    exec(&mut engine, "UPDATE items SET grp = 1 WHERE id = 3;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM items WHERE grp = 1 ORDER BY id;"),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert!(query_rows(&mut engine, "SELECT id FROM items WHERE grp = 9;").is_empty());
}

#[test]
fn fast_path_unique_conflicts_and_batch_swaps() {
    let mut env = SimEnv::new(9302, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_unique").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, note TEXT);
         INSERT INTO users VALUES (1, 'a@x', 'one'), (2, 'b@x', 'two'), (3, 'c@x', 'three');",
    );

    let err = engine
        .execute_sql("UPDATE users SET email = 'a@x' WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));
    assert_eq!(
        query_rows(&mut engine, "SELECT email FROM users WHERE id = 2;"),
        vec![vec![text("b@x")]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM users WHERE email = 'b@x';"),
        vec![vec![int(2)]]
    );

    // Duplicate new keys within one batch fail atomically.
    let old1 = engine.get_by_pk("users", &int(1)).unwrap().unwrap();
    let old2 = engine.get_by_pk("users", &int(2)).unwrap().unwrap();
    let swap_old1 = old1.clone();
    let swap_old2 = old2.clone();
    let mut dup1 = old1.clone();
    dup1[1] = text("z@x");
    let mut dup2 = old2.clone();
    dup2[1] = text("z@x");
    let err = engine
        .update_rows_by_pk("users", vec![(old1.clone(), dup1), (old2.clone(), dup2)])
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));
    assert_eq!(
        query_rows(&mut engine, "SELECT id, email FROM users ORDER BY id;"),
        vec![
            vec![int(1), text("a@x")],
            vec![int(2), text("b@x")],
            vec![int(3), text("c@x")],
        ]
    );

    // Swapping unique keys between rows in one statement is valid.
    let mut swapped1 = swap_old1.clone();
    swapped1[1] = text("b@x");
    let mut swapped2 = swap_old2.clone();
    swapped2[1] = text("a@x");
    engine
        .update_rows_by_pk("users", vec![(swap_old1, swapped1), (swap_old2, swapped2)])
        .unwrap();
    assert_eq!(
        query_rows(&mut engine, "SELECT id, email FROM users ORDER BY id;"),
        vec![
            vec![int(1), text("b@x")],
            vec![int(2), text("a@x")],
            vec![int(3), text("c@x")],
        ]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM users WHERE email = 'a@x';"),
        vec![vec![int(2)]]
    );

    // Changing a unique key to NULL is allowed; moving away frees the old key.
    exec(&mut engine, "UPDATE users SET email = NULL WHERE id = 1;");
    exec(&mut engine, "UPDATE users SET email = 'b@x' WHERE id = 3;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM users WHERE email = 'b@x';"),
        vec![vec![int(3)]]
    );
}

#[test]
fn fast_path_preserves_pk_changes_and_foreign_key_cascades_with_history() {
    let mut env = SimEnv::new(9303, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_pk_fk").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE parents (id INT PRIMARY KEY, label TEXT NOT NULL, WITH SYSTEM_TIME);
         CREATE TABLE children (
            id INT PRIMARY KEY,
            pid INT NOT NULL REFERENCES parents(id) ON UPDATE CASCADE
         );
         INSERT INTO parents VALUES (1, 'one');
         INSERT INTO children VALUES (10, 1), (11, 1);",
    );

    exec(&mut engine, "UPDATE parents SET id = 100 WHERE id = 1;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id, label FROM parents;"),
        vec![vec![int(100), text("one")]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, pid FROM children ORDER BY id;"),
        vec![vec![int(10), int(100)], vec![int(11), int(100)]]
    );

    let old_history = engine.row_history("parents", &int(1)).unwrap();
    assert_eq!(old_history.last().unwrap().op, HistoryOp::Delete);
    assert_eq!(
        old_history.last().unwrap().row,
        vec![int(1), text("one")]
    );
    let new_history = engine.row_history("parents", &int(100)).unwrap();
    assert_eq!(new_history.last().unwrap().op, HistoryOp::Update);
    assert_eq!(
        new_history.last().unwrap().row,
        vec![int(100), text("one")]
    );

    // Non-FK column update on a parent with referencing children still succeeds.
    exec(&mut engine, "UPDATE parents SET label = 'ONE' WHERE id = 100;");
    assert_eq!(
        query_rows(&mut engine, "SELECT label FROM parents WHERE id = 100;"),
        vec![vec![text("ONE")]]
    );
}

#[test]
fn fast_path_fires_triggers_and_records_history_and_cdc() {
    let mut env = SimEnv::new(9304, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_logs").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, val INT NOT NULL, WITH SYSTEM_TIME);
         CREATE TABLE audit (id INT PRIMARY KEY, old_val INT NOT NULL, new_val INT NOT NULL);
         CREATE TRIGGER audit_items AFTER UPDATE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit (id, old_val, new_val)
                      VALUES (:NEW.id, :OLD.val, :NEW.val)';
         INSERT INTO items VALUES (1, 10), (2, 20);",
    );

    let cursor = engine.cdc_current_cursor().unwrap();
    let history_before = engine.current_history_seq().unwrap();
    exec(&mut engine, "UPDATE items SET val = 15 WHERE id = 1;");

    let history = engine.row_history("items", &int(1)).unwrap();
    assert_eq!(history.last().unwrap().op, HistoryOp::Update);
    assert_eq!(history.last().unwrap().row, vec![int(1), int(15)]);
    assert_eq!(
        engine.scan_table_as_of("items", history_before).unwrap(),
        vec![vec![int(1), int(10)], vec![int(2), int(20)]]
    );
    assert_eq!(
        engine.scan_table_as_of("items", history_before + 1).unwrap(),
        vec![vec![int(1), int(15)], vec![int(2), int(20)]]
    );

    let events = engine
        .changes_since(Some("items"), Some(cursor), None)
        .unwrap()
        .events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].op, ChangeOp::Update);
    assert_eq!(events[0].old_row, Some(vec![int(1), int(10)]));
    assert_eq!(events[0].new_row, Some(vec![int(1), int(15)]));
    assert_eq!(
        events[0].old_values,
        BTreeMap::from([("val".to_string(), int(10))])
    );
    assert_eq!(
        events[0].new_values,
        BTreeMap::from([("val".to_string(), int(15))])
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, old_val, new_val FROM audit;"),
        vec![vec![int(1), int(10), int(15)]]
    );

    // A no-op update emits no CDC event (and does not add an audit row without a trigger).
    exec(&mut engine, "DROP TRIGGER audit_items;");
    let cursor = engine.cdc_current_cursor().unwrap();
    exec(&mut engine, "UPDATE items SET val = 15 WHERE id = 1;");
    assert_eq!(engine.cdc_current_cursor().unwrap(), cursor);
    assert_eq!(
        query_rows(&mut engine, "SELECT COUNT(*) FROM audit;"),
        vec![vec![int(1)]]
    );
}

#[test]
fn fast_path_preserves_checks_generated_columns_and_valid_time() {
    let mut env = SimEnv::new(9305, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_constraints").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (
            id INT PRIMARY KEY,
            qty INT NOT NULL,
            status TEXT NOT NULL CHECK (status != 'deleted'),
            abs_qty INT GENERATED ALWAYS AS (ABS(qty)) STORED
         );
         INSERT INTO items (id, qty, status) VALUES (1, 5, 'ok');
         CREATE TABLE rates (
            id INT PRIMARY KEY,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt)
         );
         INSERT INTO rates VALUES (1, 10, TIMESTAMP '2024-01-01 00:00:00', NULL);",
    );

    let err = engine
        .execute_sql("UPDATE items SET status = 'deleted' WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(
        query_rows(&mut engine, "SELECT status FROM items WHERE id = 1;"),
        vec![vec![text("ok")]]
    );

    exec(&mut engine, "UPDATE items SET qty = -7 WHERE id = 1;");
    assert_eq!(
        query_rows(&mut engine, "SELECT qty, abs_qty FROM items WHERE id = 1;"),
        vec![vec![int(-7), int(7)]]
    );

    let err = engine
        .execute_sql(
            "UPDATE rates SET vt = TIMESTAMP '2023-12-01 00:00:00' WHERE id = 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    exec(
        &mut engine,
        "UPDATE rates SET price = 25, vt = TIMESTAMP '2024-06-01 00:00:00' WHERE id = 1;",
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT price FROM rates FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00';"
        ),
        vec![vec![int(25)]]
    );
}

#[test]
fn fast_path_preserves_rls_and_transaction_rollback() {
    let mut env = SimEnv::new(9306, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_rls_txn").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE docs (id INT PRIMARY KEY, owner INT NOT NULL, note TEXT NOT NULL);
         INSERT INTO docs VALUES (1, 1, 'one'), (2, 2, 'two');",
    );
    let filters = vec![RowFilter {
        table: "docs".to_string(),
        column: "owner".to_string(),
        value: int(1),
    }];

    let denied = engine
        .execute_sql_with_row_filters("UPDATE docs SET owner = 2 WHERE id = 1;", &filters)
        .unwrap_err();
    assert!(matches!(denied, SchemaError::PermissionDenied(_)));
    let filtered_out = engine
        .execute_sql_with_row_filters("UPDATE docs SET note = 'hack' WHERE id = 2;", &filters)
        .unwrap();
    assert!(matches!(
        &filtered_out[0],
        QueryResult::Command { tag } if tag == "UPDATE 0"
    ));
    engine
        .execute_sql_with_row_filters("UPDATE docs SET note = 'ONE' WHERE id = 1;", &filters)
        .unwrap();
    assert_eq!(
        query_rows(&mut engine, "SELECT id, owner, note FROM docs ORDER BY id;"),
        vec![
            vec![int(1), int(1), text("ONE")],
            vec![int(2), int(2), text("two")],
        ]
    );

    exec(
        &mut engine,
        "CREATE TABLE t (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL);
         CREATE INDEX idx_t_grp ON t (grp);
         INSERT INTO t VALUES (1, 1, 10), (2, 2, 20);",
    );
    exec(&mut engine, "BEGIN;");
    exec(&mut engine, "UPDATE t SET grp = 9, val = 99 WHERE id = 1;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id, grp, val FROM t ORDER BY id;"),
        vec![vec![int(1), int(9), int(99)], vec![int(2), int(2), int(20)]]
    );
    assert!(query_rows(&mut engine, "SELECT id FROM t WHERE grp = 1;").is_empty());
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM t WHERE grp = 9;"),
        vec![vec![int(1)]]
    );
    exec(&mut engine, "ROLLBACK;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id, grp, val FROM t ORDER BY id;"),
        vec![vec![int(1), int(1), int(10)], vec![int(2), int(2), int(20)]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM t WHERE grp = 1;"),
        vec![vec![int(1)]]
    );
    assert!(query_rows(&mut engine, "SELECT id FROM t WHERE grp = 9;").is_empty());

    // Committed fast-path updates persist and keep index entries consistent after reopen.
    exec(&mut engine, "BEGIN;");
    exec(&mut engine, "UPDATE t SET grp = 9, val = 99 WHERE id = 1;");
    exec(&mut engine, "COMMIT;");
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "update_fastpath_rls_txn").unwrap();
    assert_eq!(
        query_rows(&mut reopened, "SELECT id FROM t WHERE grp = 9;"),
        vec![vec![int(1)]]
    );
    assert!(query_rows(&mut reopened, "SELECT id FROM t WHERE grp = 1;").is_empty());
}

#[test]
fn update_scaling_smoke_on_large_table() {
    let mut env = SimEnv::new(9307, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_fastpath_scale").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL);
         CREATE INDEX idx_items_grp ON items (grp);",
    );
    for batch in 0..10 {
        let mut sql = String::from("INSERT INTO items VALUES ");
        for i in 0..100 {
            let id = batch * 100 + i;
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id}, {}, {id})", id % 7));
        }
        sql.push(';');
        exec(&mut engine, &sql);
    }
    for i in 0..100 {
        let id = (i * 37) % 1000;
        exec(
            &mut engine,
            &format!("UPDATE items SET val = {} WHERE id = {id};", 10_000 + i),
        );
    }
    exec(&mut engine, "UPDATE items SET grp = 99 WHERE id = 5;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM items WHERE grp = 99;"),
        vec![vec![int(5)]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT val FROM items WHERE id = 0;"),
        vec![vec![int(10_000)]]
    );
}

#[test]
fn update_and_delete_accept_column_comparison_predicates() {
    let mut env = SimEnv::new(9309, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "update_column_cmp").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, a INT, b INT, tag TEXT);
         INSERT INTO items VALUES
            (1, 5, 3, 'keep'), (2, 2, 9, 'drop'),
            (3, 4, 4, 'tie'), (4, NULL, 1, 'null');",
    );
    exec(&mut engine, "UPDATE items SET tag = 'gt' WHERE a > b;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id, tag FROM items ORDER BY id;"),
        vec![
            vec![int(1), text("gt")],
            vec![int(2), text("drop")],
            vec![int(3), text("tie")],
            vec![int(4), text("null")],
        ]
    );
    exec(&mut engine, "DELETE FROM items WHERE id > 1 AND a <= b;");
    assert_eq!(
        query_rows(&mut engine, "SELECT id, a, b, tag FROM items ORDER BY id;"),
        vec![
            vec![int(1), int(5), int(3), text("gt")],
            vec![int(4), Value::Null, int(1), text("null")],
        ]
    );
}
