use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, FaultConfig, IoError, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&results[0]).clone()
}

fn command(engine: &mut TableEngine<SimEnv>, sql: &str) -> String {
    let results = engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    match &results[0] {
        QueryResult::Command { tag } => tag.clone(),
        other => panic!("expected command, got {other:?}"),
    }
}

fn script(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

#[test]
fn transaction_commit_rollback_dml_indexes_stats_views_and_triggers() {
    let mut env = SimEnv::new(3101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_dml").unwrap();
    script(
        &mut engine,
        "CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT NOT NULL, balance INT NOT NULL);
         CREATE INDEX idx_owner ON accounts (owner);
         CREATE VIEW v_accounts AS SELECT id, owner, balance FROM accounts WHERE balance >= 0;
         CREATE TABLE audit (id INT PRIMARY KEY, msg TEXT NOT NULL);
         CREATE TRIGGER trg_accounts AFTER INSERT ON accounts FOR EACH ROW
             EXECUTE 'INSERT INTO audit (id, msg) VALUES (:NEW.id, :NEW.owner)';
         INSERT INTO accounts VALUES (1, 'alice', 100), (2, 'bob', 50);
         ANALYZE TABLE accounts;",
    );
    let stats_before = engine.load_table_stats("accounts").unwrap().unwrap();
    let schema_version_before = engine.catalog_info().unwrap().schema_version;

    assert_eq!(command(&mut engine, "BEGIN"), "BEGIN");
    assert!(engine.in_transaction());
    assert_eq!(command(&mut engine, "INSERT INTO accounts VALUES (3, 'charlie', 75)"), "INSERT 0 1");
    assert_eq!(command(&mut engine, "UPDATE accounts SET balance = 120 WHERE id = 1"), "UPDATE 1");
    assert_eq!(command(&mut engine, "DELETE FROM accounts WHERE id = 2"), "DELETE 1");

    // Read-your-writes inside the transaction, including indexes, views, stats, and triggers.
    assert_eq!(
        query(&mut engine, "SELECT id, owner, balance FROM accounts ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into()), Value::Int(120)],
            vec![Value::Int(3), Value::Text("charlie".into()), Value::Int(75)],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM accounts WHERE owner = 'charlie'"),
        vec![vec![Value::Int(3)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, balance FROM v_accounts ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Int(120)],
            vec![Value::Int(3), Value::Int(75)],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, msg FROM audit ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
            vec![Value::Int(3), Value::Text("charlie".into())],
        ]
    );
    assert_eq!(engine.table_row_count("accounts").unwrap(), 2);
    assert!(engine.load_table_stats("accounts").unwrap().is_none());

    assert_eq!(command(&mut engine, "ROLLBACK"), "ROLLBACK");
    assert!(!engine.in_transaction());
    assert_eq!(
        query(&mut engine, "SELECT id, owner, balance FROM accounts ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into()), Value::Int(100)],
            vec![Value::Int(2), Value::Text("bob".into()), Value::Int(50)],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM accounts WHERE owner = 'bob'"),
        vec![vec![Value::Int(2)]]
    );
    assert!(query(&mut engine, "SELECT id FROM accounts WHERE owner = 'charlie'").is_empty());
    assert_eq!(
        query(&mut engine, "SELECT id, msg FROM audit ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
        ]
    );
    assert_eq!(engine.table_row_count("accounts").unwrap(), 2);
    assert_eq!(engine.load_table_stats("accounts").unwrap().unwrap(), stats_before);
    assert_eq!(
        engine.catalog_info().unwrap().schema_version,
        schema_version_before
    );

    // Commit persists data, index entries, triggers, views, and stats invalidation.
    assert_eq!(command(&mut engine, "BEGIN"), "BEGIN");
    script(
        &mut engine,
        "INSERT INTO accounts VALUES (4, 'dave', 20);
         UPDATE accounts SET balance = 130 WHERE id = 1;
         DELETE FROM accounts WHERE id = 2;",
    );
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");
    assert_eq!(command(&mut engine, "BEGIN"), "BEGIN");
    script(&mut engine, "INSERT INTO accounts VALUES (5, 'erin', 5);");
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "sql_txn_dml").unwrap();
    assert_eq!(
        query(&mut reopened, "SELECT id, owner, balance FROM accounts ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into()), Value::Int(130)],
            vec![Value::Int(4), Value::Text("dave".into()), Value::Int(20)],
            vec![Value::Int(5), Value::Text("erin".into()), Value::Int(5)],
        ]
    );
    assert_eq!(
        query(&mut reopened, "SELECT id FROM accounts WHERE owner = 'dave'"),
        vec![vec![Value::Int(4)]]
    );
    assert_eq!(
        query(&mut reopened, "SELECT id, owner FROM v_accounts ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into())],
            vec![Value::Int(4), Value::Text("dave".into())],
            vec![Value::Int(5), Value::Text("erin".into())],
        ]
    );
    assert_eq!(
        query(&mut reopened, "SELECT id, msg FROM audit ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("alice".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
            vec![Value::Int(4), Value::Text("dave".into())],
            vec![Value::Int(5), Value::Text("erin".into())],
        ]
    );
}

#[test]
fn transaction_constraints_abort_and_savepoint_semantics() {
    let mut env = SimEnv::new(3102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_sp").unwrap();
    script(
        &mut engine,
        "CREATE TABLE p (id INT PRIMARY KEY, name TEXT UNIQUE NOT NULL);
         CREATE TABLE c (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE CASCADE,
             val INT CHECK (val > 0)
         );
         INSERT INTO p VALUES (1, 'one'), (2, 'two');
         INSERT INTO c VALUES (10, 1, 5);",
    );

    script(&mut engine, "BEGIN; INSERT INTO p VALUES (3, 'three'); SAVEPOINT a; INSERT INTO c VALUES (11, 3, 7); SAVEPOINT b;");

    // Failed constraint aborts the transaction until rollback or rollback to savepoint.
    let err = engine.execute_sql("INSERT INTO p VALUES (1, 'dup');").unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    assert_eq!(err.sqlstate(), "23505");
    assert!(engine.transaction_aborted());
    assert_eq!(engine.transaction_status(), b'E');

    let err = engine.execute_sql("SELECT COUNT(*) FROM p;").unwrap_err();
    assert_eq!(err, SchemaError::TransactionAborted);
    assert_eq!(err.sqlstate(), "25P02");
    let err = engine.execute_sql("SAVEPOINT c;").unwrap_err();
    assert_eq!(err, SchemaError::TransactionAborted);
    let err = engine.execute_sql("RELEASE SAVEPOINT b;").unwrap_err();
    assert_eq!(err, SchemaError::TransactionAborted);
    let err = engine.execute_sql("BEGIN;").unwrap_err();
    assert_eq!(err, SchemaError::TransactionAborted);

    // Rolling back to a savepoint recovers the transaction and discards later work.
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT b"), "ROLLBACK");
    assert!(!engine.transaction_aborted());
    assert_eq!(engine.transaction_status(), b'T');
    assert_eq!(
        query(&mut engine, "SELECT id FROM p ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, pid FROM c ORDER BY id"),
        vec![
            vec![Value::Int(10), Value::Int(1)],
            vec![Value::Int(11), Value::Int(3)],
        ]
    );

    // FK and CHECK violations also abort; rollback to earlier savepoint restores rows/FKs.
    let err = engine.execute_sql("INSERT INTO c VALUES (12, 999, 4);").unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(err.sqlstate(), "23503");
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT a"), "ROLLBACK");
    assert_eq!(
        query(&mut engine, "SELECT id FROM p ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM c ORDER BY id"),
        vec![vec![Value::Int(10)]]
    );

    let err = engine.execute_sql("INSERT INTO c VALUES (12, 1, -1);").unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(err.sqlstate(), "23514");
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT a"), "ROLLBACK");
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");

    // Missing savepoint errors; commit in an aborted transaction rolls back instead.
    let err = engine.execute_sql("SAVEPOINT idle_sp;").unwrap_err();
    assert_eq!(err.sqlstate(), "25P01");
    let err = engine.execute_sql("ROLLBACK TO SAVEPOINT idle_sp;").unwrap_err();
    assert_eq!(err.sqlstate(), "25P01");
    let err = engine.execute_sql("RELEASE SAVEPOINT idle_sp;").unwrap_err();
    assert_eq!(err.sqlstate(), "25P01");

    script(&mut engine, "BEGIN; INSERT INTO p VALUES (4, 'four');");
    let err = engine.execute_sql("INSERT INTO p VALUES (5, 'four');").unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));
    assert_eq!(command(&mut engine, "COMMIT"), "ROLLBACK");
    assert!(!engine.in_transaction());
    assert_eq!(
        query(&mut engine, "SELECT id FROM p ORDER BY id"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Int(3)]]
    );

    // Missing savepoint aborts an active transaction.
    script(&mut engine, "BEGIN;");
    let err = engine.execute_sql("ROLLBACK TO SAVEPOINT missing;").unwrap_err();
    assert!(matches!(err, SchemaError::SavepointNotFound(_)));
    assert_eq!(err.sqlstate(), "3B001");
    assert!(engine.transaction_aborted());
    assert_eq!(command(&mut engine, "ROLLBACK"), "ROLLBACK");

    // Duplicate savepoint names match the most recent one; RELEASE affects it and later ones.
    script(
        &mut engine,
        "BEGIN;
         INSERT INTO p VALUES (5, 'five');
         SAVEPOINT dup;
         INSERT INTO p VALUES (6, 'six');
         SAVEPOINT dup;
         INSERT INTO p VALUES (7, 'seven');",
    );
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT dup"), "ROLLBACK");
    assert_eq!(
        query(&mut engine, "SELECT id FROM p WHERE id >= 5 ORDER BY id"),
        vec![vec![Value::Int(5)], vec![Value::Int(6)]]
    );
    assert_eq!(command(&mut engine, "RELEASE SAVEPOINT dup"), "RELEASE");
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT dup"), "ROLLBACK");
    assert_eq!(
        query(&mut engine, "SELECT id FROM p WHERE id >= 5 ORDER BY id"),
        vec![vec![Value::Int(5)]]
    );
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");

    // RELEASE drops later savepoints too.
    script(
        &mut engine,
        "BEGIN;
         SAVEPOINT keep;
         INSERT INTO p VALUES (8, 'eight');
         SAVEPOINT later;
         INSERT INTO p VALUES (9, 'nine');",
    );
    assert_eq!(command(&mut engine, "RELEASE SAVEPOINT keep"), "RELEASE");
    let err = engine.execute_sql("ROLLBACK TO SAVEPOINT later;").unwrap_err();
    assert!(matches!(err, SchemaError::SavepointNotFound(_)));
    assert!(engine.transaction_aborted());
    assert_eq!(command(&mut engine, "ROLLBACK"), "ROLLBACK");
    assert_eq!(
        query(&mut engine, "SELECT id FROM p WHERE id >= 5 ORDER BY id"),
        vec![vec![Value::Int(5)]]
    );
}

#[test]
fn transaction_ddl_rollback_commit_and_checkpoint_isolation() {
    let mut env = SimEnv::new(3103, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_ddl").unwrap();
    script(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);
         INSERT INTO items VALUES (1, 'a');",
    );
    let schema_version_before = engine.catalog_info().unwrap().schema_version;
    let tables_before = engine.list_tables().unwrap();

    script(
        &mut engine,
        "BEGIN;
         CREATE TABLE extra (id INT PRIMARY KEY, note TEXT);
         CREATE INDEX idx_extra_note ON extra (note);
         CREATE VIEW v_extra AS SELECT id, note FROM extra;
         ALTER TABLE items ADD COLUMN score INT DEFAULT 7;
         INSERT INTO items (id, name) VALUES (2, 'b');
         INSERT INTO extra VALUES (10, 'x');
         CREATE TRIGGER trg_extra AFTER INSERT ON extra FOR EACH ROW
             EXECUTE 'INSERT INTO items (id, name) VALUES (:NEW.id, :NEW.note)';
         INSERT INTO extra VALUES (11, 'y');",
    );
    assert_eq!(
        query(&mut engine, "SELECT id, note FROM v_extra ORDER BY id"),
        vec![
            vec![Value::Int(10), Value::Text("x".into())],
            vec![Value::Int(11), Value::Text("y".into())],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, name FROM items WHERE id = 11"),
        vec![vec![Value::Int(11), Value::Text("y".into())]]
    );

    // Checkpointing during a transaction must not flush pending writes into the base store.
    engine.checkpoint(&mut env).unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id FROM extra ORDER BY id"),
        vec![vec![Value::Int(10)], vec![Value::Int(11)]]
    );

    assert_eq!(command(&mut engine, "ROLLBACK"), "ROLLBACK");
    assert_eq!(engine.list_tables().unwrap(), tables_before);
    assert!(engine.get_view_sql("v_extra").unwrap().is_none());
    assert!(engine.list_triggers().unwrap().is_empty());
    assert_eq!(engine.catalog_info().unwrap().schema_version, schema_version_before);
    assert_eq!(
        query(&mut engine, "SELECT id, name FROM items ORDER BY id"),
        vec![vec![Value::Int(1), Value::Text("a".into())]]
    );
    assert!(engine.get_table("items").unwrap().column_index("score").is_none());

    // DDL commit persists and survives reopen.
    script(
        &mut engine,
        "BEGIN;
         CREATE TABLE extra (id INT PRIMARY KEY, note TEXT);
         CREATE INDEX idx_extra_note ON extra (note);
         CREATE VIEW v_extra AS SELECT id, note FROM extra;
         CREATE TRIGGER trg_extra AFTER INSERT ON extra FOR EACH ROW
             EXECUTE 'INSERT INTO items (id, name) VALUES (:NEW.id, :NEW.note)';
         INSERT INTO extra VALUES (10, 'x');",
    );
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "sql_txn_ddl").unwrap();
    assert_eq!(
        reopened.list_tables().unwrap(),
        vec!["extra".to_string(), "items".to_string()]
    );
    assert!(reopened.get_view_sql("v_extra").unwrap().is_some());
    assert_eq!(reopened.list_triggers().unwrap().len(), 1);
    assert_eq!(
        query(&mut reopened, "SELECT id, note FROM v_extra ORDER BY id"),
        vec![vec![Value::Int(10), Value::Text("x".into())]]
    );
    script(&mut reopened, "INSERT INTO extra VALUES (11, 'y');");
    assert_eq!(
        query(&mut reopened, "SELECT id, name FROM items WHERE id = 11"),
        vec![vec![Value::Int(11), Value::Text("y".into())]]
    );
}

#[test]
fn table_engine_transaction_api_and_uncommitted_reopen() {
    let mut env = SimEnv::new(3104, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_api").unwrap();
    script(&mut engine, "CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10);");

    engine.begin_transaction().unwrap();
    engine
        .insert_row("t", vec![Value::Int(2), Value::Int(20)])
        .unwrap();
    assert_eq!(
        engine.get_by_pk("t", &Value::Int(2)).unwrap(),
        Some(vec![Value::Int(2), Value::Int(20)])
    );
    engine.savepoint("s").unwrap();
    engine
        .insert_row("t", vec![Value::Int(3), Value::Int(30)])
        .unwrap();
    engine.rollback_to_savepoint("s").unwrap();
    assert_eq!(engine.get_by_pk("t", &Value::Int(3)).unwrap(), None);
    engine.release_savepoint("s").unwrap();
    engine.commit_transaction().unwrap();
    assert!(!engine.in_transaction());
    assert_eq!(engine.scan_table("t").unwrap().len(), 2);

    // Uncommitted changes are not visible after closing/reopening without a commit.
    engine.begin_transaction().unwrap();
    engine
        .update_rows_by_pk(
            "t",
            vec![(
                vec![Value::Int(1), Value::Int(10)],
                vec![Value::Int(1), Value::Int(99)],
            )],
        )
        .unwrap();
    engine
        .delete_rows("t", &[vec![Value::Int(2), Value::Int(20)]])
        .unwrap();
    assert_eq!(engine.scan_table("t").unwrap().len(), 1);
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "sql_txn_api").unwrap();
    assert_eq!(
        reopened.scan_table("t").unwrap(),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );

    // Uncommitted changes also disappear on an abrupt crash.
    reopened.begin_transaction().unwrap();
    reopened
        .insert_row("t", vec![Value::Int(9), Value::Int(90)])
        .unwrap();
    env.crash();
    drop(reopened);
    let reopened = TableEngine::open(&mut env, "sql_txn_api").unwrap();
    assert_eq!(
        reopened.scan_table("t").unwrap(),
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
}

fn open_after_crash(env: &mut SimEnv, prefix: &str) -> TableEngine<SimEnv> {
    loop {
        env.crash();
        match TableEngine::open(env, prefix) {
            Ok(engine) => return engine,
            Err(SchemaError::Io(IoError::Interrupted)) => continue,
            Err(err) => panic!("unexpected reopen error: {err:?}"),
        }
    }
}

fn table_map(engine: &TableEngine<SimEnv>) -> BTreeMap<i64, i64> {
    engine
        .scan_table("items")
        .unwrap()
        .into_iter()
        .map(|row| match (&row[0], &row[1]) {
            (Value::Int(id), Value::Int(val)) => (*id, *val),
            other => panic!("unexpected row {other:?}"),
        })
        .collect()
}

#[test]
fn transaction_crash_dst_atomic_commit_and_uncommitted_loss() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_1223);
    let prefix = "sql_txn_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x7157_4E44);

    let mut engine = open_after_crash(&mut env, prefix);
    loop {
        match engine.execute_sql(
            "CREATE TABLE IF NOT EXISTS items (id INT PRIMARY KEY, val INT NOT NULL);
             CREATE INDEX IF NOT EXISTS idx_val ON items (val);",
        ) {
            Ok(_) => break,
            Err(SchemaError::Io(IoError::Interrupted)) => {
                engine = open_after_crash(&mut env, prefix);
            }
            Err(err) => panic!("unexpected setup error: {err:?}"),
        }
    }
    let mut oracle = BTreeMap::new();
    loop {
        let current = table_map(&engine);
        if !current.is_empty() {
            oracle = current;
            break;
        }
        match engine.execute_sql("INSERT INTO items VALUES (0, 0);") {
            Ok(_) => {
                oracle.insert(0, 0);
                break;
            }
            Err(SchemaError::Io(IoError::Interrupted)) => {
                engine = open_after_crash(&mut env, prefix);
            }
            Err(err) => panic!("unexpected seed error: {err:?}"),
        }
    }

    let mut commits = 0u64;
    let mut rollbacks = 0u64;
    let mut crashes = 0u64;

    for iter in 0..140u64 {
        let mut candidate = oracle.clone();
        let mut sqls = Vec::new();
        let ops = 1 + rng.gen_range(4);
        for _ in 0..ops {
            match rng.gen_range(3) {
                0 => {
                    let id = 1 + rng.gen_range(40) as i64;
                    if candidate.contains_key(&id) {
                        continue;
                    }
                    let val = rng.gen_range(1000) as i64;
                    candidate.insert(id, val);
                    sqls.push(format!("INSERT INTO items VALUES ({id}, {val});"));
                }
                1 => {
                    let ids: Vec<i64> = candidate.keys().copied().collect();
                    let id = ids[rng.gen_range(ids.len() as u64) as usize];
                    let val = rng.gen_range(1000) as i64;
                    candidate.insert(id, val);
                    sqls.push(format!("UPDATE items SET val = {val} WHERE id = {id};"));
                }
                _ => {
                    let ids: Vec<i64> = candidate.keys().copied().filter(|id| *id != 0).collect();
                    if ids.is_empty() {
                        continue;
                    }
                    let id = ids[rng.gen_range(ids.len() as u64) as usize];
                    candidate.remove(&id);
                    sqls.push(format!("DELETE FROM items WHERE id = {id};"));
                }
            }
        }
        if sqls.is_empty() {
            continue;
        }

        script(&mut engine, "BEGIN;");
        script(&mut engine, "SAVEPOINT tx_sp;");
        script(&mut engine, &sqls.join("\n"));
        if iter % 5 == 0 {
            // Roll back a scratch write to exercise savepoint state inside DST as well.
            script(&mut engine, "SAVEPOINT scratch; INSERT INTO items VALUES (999, 1);");
            script(&mut engine, "ROLLBACK TO SAVEPOINT scratch; RELEASE SAVEPOINT scratch;");
        }
        assert_eq!(table_map(&engine), candidate);

        let outcome = rng.gen_range(100);
        if outcome < 25 {
            script(&mut engine, "ROLLBACK;");
            assert_eq!(table_map(&engine), oracle);
            rollbacks += 1;
        } else if outcome < 45 {
            engine = open_after_crash(&mut env, prefix);
            assert_eq!(table_map(&engine), oracle, "uncommitted writes became durable");
            crashes += 1;
        } else {
            match engine.execute_sql("COMMIT;") {
                Ok(_) => {
                    oracle = candidate;
                    commits += 1;
                    if rng.gen_bool(1, 3) {
                        engine = open_after_crash(&mut env, prefix);
                        assert_eq!(table_map(&engine), oracle, "committed transaction was lost");
                        crashes += 1;
                    }
                }
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = open_after_crash(&mut env, prefix);
                    let recovered = table_map(&engine);
                    if recovered == candidate {
                        oracle = candidate;
                        commits += 1;
                    } else {
                        assert_eq!(recovered, oracle, "commit recovery was not atomic");
                        rollbacks += 1;
                    }
                    crashes += 1;
                }
                Err(err) => panic!("unexpected commit error at iter {iter}: {err:?}"),
            }
        }
        assert_eq!(table_map(&engine), oracle);
    }

    engine = open_after_crash(&mut env, prefix);
    assert_eq!(table_map(&engine), oracle);
    assert!(commits > 0);
    assert!(rollbacks > 0);
    assert!(crashes > 0);
    // Index entries agree with recovered rows.
    for (id, val) in &oracle {
        let out = query(
            &mut engine,
            &format!("SELECT id FROM items WHERE val = {val} ORDER BY id;"),
        );
        assert!(out.iter().any(|row| row[0] == Value::Int(*id)));
    }
}

#[test]
fn trigger_error_aborts_transaction_and_savepoint_discards_partial_insert() {
    let mut env = SimEnv::new(3105, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_trigger_err").unwrap();
    script(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE audit (id INT PRIMARY KEY, msg TEXT NOT NULL);
         CREATE TRIGGER trg_items AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit (id, msg) VALUES (1, :NEW.name)';",
    );

    script(
        &mut engine,
        "BEGIN;
         INSERT INTO items VALUES (1, 'first');
         SAVEPOINT before_second;",
    );
    let err = engine.execute_sql("INSERT INTO items VALUES (2, 'second');").unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    assert!(engine.transaction_aborted());
    assert_eq!(command(&mut engine, "ROLLBACK TO SAVEPOINT before_second"), "ROLLBACK");
    assert_eq!(
        query(&mut engine, "SELECT id, name FROM items ORDER BY id"),
        vec![vec![Value::Int(1), Value::Text("first".into())]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id, msg FROM audit ORDER BY id"),
        vec![vec![Value::Int(1), Value::Text("first".into())]]
    );
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "sql_txn_trigger_err").unwrap();
    assert_eq!(
        query(&mut reopened, "SELECT id, name FROM items ORDER BY id"),
        vec![vec![Value::Int(1), Value::Text("first".into())]]
    );
    assert_eq!(
        query(&mut reopened, "SELECT id, msg FROM audit ORDER BY id"),
        vec![vec![Value::Int(1), Value::Text("first".into())]]
    );
}

#[test]
fn savepoint_rollback_restores_updates_deletes_and_indexes() {
    let mut env = SimEnv::new(3106, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_txn_sp_dml").unwrap();
    script(
        &mut engine,
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);
         CREATE INDEX idx_name ON items (name);
         INSERT INTO items VALUES (1, 'a'), (2, 'b');",
    );

    script(
        &mut engine,
        "BEGIN;
         SAVEPOINT s;
         UPDATE items SET name = 'changed' WHERE id = 1;
         DELETE FROM items WHERE id = 2;
         INSERT INTO items VALUES (3, 'c');
         ROLLBACK TO SAVEPOINT s;",
    );
    assert_eq!(
        query(&mut engine, "SELECT id, name FROM items ORDER BY id"),
        vec![
            vec![Value::Int(1), Value::Text("a".into())],
            vec![Value::Int(2), Value::Text("b".into())],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM items WHERE name = 'b'"),
        vec![vec![Value::Int(2)]]
    );
    assert!(query(&mut engine, "SELECT id FROM items WHERE name = 'changed'").is_empty());
    assert_eq!(command(&mut engine, "COMMIT"), "COMMIT");
    assert_eq!(engine.table_row_count("items").unwrap(), 2);
}
