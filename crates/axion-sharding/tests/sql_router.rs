use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};
use axion_sharding::{ReshardOp, RouterError, RoutingTable, SqlShardCluster, TxnFault};

fn ids_on_shard(cluster: &SqlShardCluster, shard: usize, range: std::ops::Range<i64>) -> Vec<i64> {
    range
        .filter(|id| cluster.shard_for_pk(&Value::Int(*id)) == shard)
        .collect()
}

fn rows(result: QueryResult) -> Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query_one(cluster: &mut SqlShardCluster, sql: &str) -> QueryResult {
    let mut results = cluster.execute_sql(sql).expect(sql);
    assert_eq!(results.len(), 1, "{sql}");
    results.remove(0)
}

fn seed_schema_and_rows(cluster: &mut SqlShardCluster, engine: &mut TableEngine<SimEnv>) {
    let ddl =
        "CREATE TABLE items (id INT PRIMARY KEY, grp TEXT NOT NULL, qty INT NOT NULL, note TEXT)";
    cluster.execute_sql(ddl).unwrap();
    engine.execute_sql(ddl).unwrap();
    let rows = [
        (1, "a", 10, None),
        (2, "b", 20, Some("two")),
        (3, "a", 30, None),
        (4, "c", 40, Some("four")),
        (5, "b", 50, None),
        (6, "a", 15, Some("six")),
        (7, "c", 25, None),
        (8, "b", 35, Some("eight")),
        (9, "a", 45, None),
        (10, "c", 55, Some("ten")),
        (11, "b", 65, None),
        (12, "a", 75, Some("twelve")),
        (13, "c", 5, None),
        (14, "b", 85, Some("fourteen")),
        (15, "a", 95, None),
        (16, "c", 105, Some("sixteen")),
        (17, "b", 115, None),
        (18, "a", 125, Some("eighteen")),
        (19, "c", 135, None),
        (20, "b", 145, Some("twenty")),
        (21, "a", 155, None),
        (22, "c", 165, Some("twenty-two")),
    ];
    for (id, grp, qty, note) in rows {
        let note_sql = match note {
            Some(n) => format!("'{}'", n),
            None => "NULL".to_string(),
        };
        let sql = format!("INSERT INTO items VALUES ({id}, '{grp}', {qty}, {note_sql})");
        cluster.execute_sql(&sql).unwrap();
        engine.execute_sql(&sql).unwrap();
    }
}

#[test]
fn deterministic_pk_routing_point_sql_and_ddl_broadcast() {
    let mut cluster = SqlShardCluster::new(42, 3).unwrap();
    cluster
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, grp TEXT NOT NULL, qty INT NOT NULL, note TEXT)")
        .unwrap();
    // DDL is broadcast: every shard has the table.
    for shard in 0..3 {
        assert!(cluster
            .shard_engine(shard)
            .unwrap()
            .get_table("items")
            .is_ok());
    }
    // Every shard receives keys deterministically.
    let mut seen_shards = std::collections::BTreeSet::new();
    for id in 1..=30_i64 {
        let shard = cluster.shard_for_pk(&Value::Int(id));
        assert_eq!(shard, cluster.shard_for_pk(&Value::Int(id)));
        seen_shards.insert(shard);
    }
    assert_eq!(seen_shards.len(), 3);

    // Insert rows across all shards.
    for id in 1..=30_i64 {
        cluster
            .execute_sql(&format!(
                "INSERT INTO items VALUES ({id}, 'g{}', {id}, NULL)",
                id % 3
            ))
            .unwrap();
    }
    // PK point SELECT routes to one shard and returns exactly that row.
    let point = query_one(&mut cluster, "SELECT id, qty FROM items WHERE id = 17");
    assert_eq!(rows(point), vec![vec![Value::Int(17), Value::Int(17)]]);
    // PK-keyed UPDATE/DELETE apply only on the owning shard.
    cluster
        .execute_sql("UPDATE items SET qty = 999 WHERE id = 17")
        .unwrap();
    assert_eq!(
        rows(query_one(
            &mut cluster,
            "SELECT qty FROM items WHERE id = 17"
        )),
        vec![vec![Value::Int(999)]]
    );
    cluster
        .execute_sql("DELETE FROM items WHERE id = 17")
        .unwrap();
    assert!(rows(query_one(
        &mut cluster,
        "SELECT id FROM items WHERE id = 17"
    ))
    .is_empty());

    // Fail closed on non-PK DML predicates and unsupported SQL.
    for (sql, needle) in [
        (
            "UPDATE items SET qty = 1 WHERE grp = 'a'",
            "primary-key equality",
        ),
        ("DELETE FROM items WHERE qty > 5", "primary-key equality"),
        (
            "SELECT * FROM items JOIN items AS b ON items.id = b.id",
            "unexpected token",
        ),
        ("SELECT id FROM items HAVING COUNT(*) > 1", "HAVING"),
        ("BEGIN", "transaction control"),
    ] {
        let err = cluster.execute_sql(sql).unwrap_err();
        assert!(
            matches!(err, RouterError::Unsupported(_) | RouterError::Sql(_)),
            "{sql}: {err:?}"
        );
        assert!(
            err.to_string()
                .to_lowercase()
                .contains(&needle.to_lowercase()),
            "sql={sql} err={err}"
        );
    }
}

#[test]
fn scatter_gather_matches_single_engine_oracle() {
    let mut cluster = SqlShardCluster::new(7, 3).unwrap();
    let mut single =
        TableEngine::open_owned(SimEnv::new(7, FaultConfig::lossless()), "single_oracle").unwrap();
    seed_schema_and_rows(&mut cluster, &mut single);

    let queries = [
        "SELECT id, grp, qty, note FROM items ORDER BY id LIMIT 8 OFFSET 5",
        "SELECT id, grp, qty FROM items WHERE qty >= 40 ORDER BY qty DESC, id ASC LIMIT 10",
        "SELECT DISTINCT grp FROM items ORDER BY grp",
        "SELECT id, note FROM items ORDER BY id DESC LIMIT 4",
        "SELECT COUNT(*) FROM items",
        "SELECT COUNT(note), SUM(qty), MIN(qty), MAX(qty), AVG(qty) FROM items WHERE qty >= 30",
        "SELECT grp, COUNT(*) AS cnt, COUNT(note) AS notes, SUM(qty) AS total, MIN(qty) AS mn, MAX(qty) AS mx, AVG(qty) AS av FROM items GROUP BY grp ORDER BY grp",
    ];
    for sql in &queries {
        let got = query_one(&mut cluster, sql);
        let expected = single.execute_sql(sql).unwrap().remove(0);
        assert_eq!(got, expected, "scatter parity mismatch for: {sql}");
    }
    // ORDER BY can reference a projected alias.
    let got = query_one(
        &mut cluster,
        "SELECT grp, SUM(qty) AS total FROM items GROUP BY grp ORDER BY total DESC",
    );
    let expected = single
        .execute_sql("SELECT grp, SUM(qty) AS total FROM items GROUP BY grp ORDER BY total DESC")
        .unwrap()
        .remove(0);
    assert_eq!(got, expected);

    // Empty-table global aggregate parity.
    let empty_ddl = "CREATE TABLE empty_items (id INT PRIMARY KEY, qty INT NOT NULL)";
    cluster.execute_sql(empty_ddl).unwrap();
    single.execute_sql(empty_ddl).unwrap();
    let sql = "SELECT COUNT(*), SUM(qty), MIN(qty), MAX(qty), AVG(qty) FROM empty_items";
    assert_eq!(
        query_one(&mut cluster, sql),
        single.execute_sql(sql).unwrap().remove(0)
    );

    // NULL ordering parity with DESC.
    let sql = "SELECT id, note FROM items ORDER BY note DESC, id ASC";
    assert_eq!(
        query_one(&mut cluster, sql),
        single.execute_sql(sql).unwrap().remove(0)
    );
}

#[test]
fn scatter_rejects_unsupported_expressions_fail_closed() {
    let mut cluster = SqlShardCluster::new(9, 3).unwrap();
    let mut single = TableEngine::open_owned(
        SimEnv::new(9, FaultConfig::lossless()),
        "single_unsupported",
    )
    .unwrap();
    seed_schema_and_rows(&mut cluster, &mut single);
    for sql in [
        "SELECT SUM(qty) + 1 FROM items",
        "SELECT grp FROM items GROUP BY grp HAVING COUNT(*) > 0",
        "SELECT id FROM items ORDER BY qty + 1",
    ] {
        let err = cluster.execute_sql(sql).unwrap_err();
        assert!(matches!(err, RouterError::Unsupported(_)), "{sql}: {err:?}");
    }
}

#[test]
fn cross_shard_local_and_2pc_commit_abort_and_conflict() {
    let mut cluster = SqlShardCluster::new(23, 3).unwrap();
    cluster
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let ids_s0 = ids_on_shard(&cluster, 0, 0..100);
    let ids_s1 = ids_on_shard(&cluster, 1, 0..100);
    let ids_s2 = ids_on_shard(&cluster, 2, 0..100);
    let (a, b, c) = (ids_s0[0], ids_s1[0], ids_s2[0]);

    // Shard-local transaction: a failing second statement rolls back the first.
    let local_err = cluster
        .execute_transaction(&[
            &format!("INSERT INTO t VALUES ({a}, 1)"),
            &format!("INSERT INTO t VALUES ({a}, 2)"),
        ])
        .unwrap_err();
    assert!(matches!(local_err, RouterError::Sql(_)));
    assert!(rows(query_one(
        &mut cluster,
        &format!("SELECT id FROM t WHERE id = {a}")
    ))
    .is_empty());
    let local_ok = cluster
        .execute_transaction(&[&format!("INSERT INTO t VALUES ({a}, 1)")])
        .unwrap();
    assert_eq!(local_ok.shards, vec![0]);

    // Prepare holds shard write locks and rejects other SQL (conflict).
    let txn = cluster
        .prepare_transaction(&[
            &format!("INSERT INTO t VALUES ({b}, 2)"),
            &format!("INSERT INTO t VALUES ({c}, 3)"),
        ])
        .unwrap();
    assert_eq!(cluster.active_txn_id(), Some(txn));
    assert!(matches!(
        cluster.execute_sql(&format!("INSERT INTO t VALUES ({b}, 9)")),
        Err(RouterError::Conflict(_))
    ));
    assert!(matches!(
        cluster.prepare_transaction(&[&format!("INSERT INTO t VALUES ({b}, 4)")]),
        Err(RouterError::Conflict(_))
    ));
    // Reads are rejected too while the coordinator has an active prepared transaction.
    assert!(matches!(
        cluster.execute_sql(&format!("SELECT id FROM t WHERE id = {b}")),
        Err(RouterError::Conflict(_))
    ));
    let committed = cluster.commit_prepared(txn).unwrap();
    assert_eq!(committed.shards, vec![1, 2]);
    assert_eq!(
        rows(query_one(
            &mut cluster,
            &format!("SELECT v FROM t WHERE id = {b}")
        )),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        rows(query_one(
            &mut cluster,
            &format!("SELECT v FROM t WHERE id = {c}")
        )),
        vec![vec![Value::Int(3)]]
    );

    // Explicit abort rolls back all prepared shards and releases the conflict lock.
    let abort_id = ids_on_shard(&cluster, 0, 100..200)[0];
    let abort_id2 = ids_on_shard(&cluster, 2, 100..200)[0];
    let txn2 = cluster
        .prepare_transaction(&[
            &format!("INSERT INTO t VALUES ({abort_id}, 10)"),
            &format!("INSERT INTO t VALUES ({abort_id2}, 20)"),
        ])
        .unwrap();
    assert!(matches!(cluster.abort_prepared(txn2), Ok(())));
    assert!(cluster.active_txn_id().is_none());
    assert!(rows(query_one(
        &mut cluster,
        &format!("SELECT id FROM t WHERE id = {abort_id}")
    ))
    .is_empty());
    assert!(rows(query_one(
        &mut cluster,
        &format!("SELECT id FROM t WHERE id = {abort_id2}")
    ))
    .is_empty());

    // Injected prepare failure rolls back already-prepared shards.
    let fail_id0 = ids_on_shard(&cluster, 0, 200..300)[0];
    let fail_id2 = ids_on_shard(&cluster, 2, 200..300)[0];
    let err = cluster
        .execute_transaction_with_fault(
            &[
                &format!("INSERT INTO t VALUES ({fail_id0}, 7)"),
                &format!("INSERT INTO t VALUES ({fail_id2}, 8)"),
            ],
            Some(TxnFault::FailPrepareShard(2)),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("injected prepare failure"),
        "{err}"
    );
    assert_eq!(cluster.pending_intents().unwrap(), Vec::<u64>::new());
    assert!(rows(query_one(
        &mut cluster,
        &format!("SELECT id FROM t WHERE id = {fail_id0}")
    ))
    .is_empty());

    // Local constraint failure inside a cross-shard transaction aborts everything.
    let existing = a;
    let new_id = ids_on_shard(&cluster, 2, 300..400)[0];
    let err = cluster
        .execute_transaction(&[
            &format!("INSERT INTO t VALUES ({new_id}, 5)"),
            &format!("INSERT INTO t VALUES ({existing}, 6)"),
        ])
        .unwrap_err();
    assert!(matches!(err, RouterError::Sql(_)));
    assert!(rows(query_one(
        &mut cluster,
        &format!("SELECT id FROM t WHERE id = {new_id}")
    ))
    .is_empty());
    assert_eq!(cluster.pending_intents().unwrap(), Vec::<u64>::new());
}

#[test]
fn crash_recovery_prepare_and_commit_is_idempotent() {
    let mut cluster = SqlShardCluster::new(31, 3).unwrap();
    cluster
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let s0 = ids_on_shard(&cluster, 0, 0..100)[0];
    let s1 = ids_on_shard(&cluster, 1, 0..100)[0];
    let s2 = ids_on_shard(&cluster, 2, 0..100)[0];
    let stmts = [
        format!("INSERT INTO t VALUES ({s0}, 1)"),
        format!("INSERT INTO t VALUES ({s1}, 2)"),
        format!("INSERT INTO t VALUES ({s2}, 3)"),
    ];
    let stmt_refs: Vec<&str> = stmts.iter().map(String::as_str).collect();

    // Crash during prepare at every stage -> recovery aborts, no rows visible.
    for (idx, fault) in [
        TxnFault::CrashAfterPrepareIntent,
        TxnFault::CrashAfterPartialPrepare(1),
        TxnFault::CrashAfterPartialPrepare(2),
        TxnFault::CrashAfterPrepareBeforeDecision,
    ]
    .into_iter()
    .enumerate()
    {
        let err = cluster
            .execute_transaction_with_fault(&stmt_refs, Some(fault))
            .unwrap_err();
        assert_eq!(err, RouterError::SimulatedCrash, "fault={fault:?}");
        let pending = cluster.pending_intents().unwrap();
        assert_eq!(pending.len(), 1, "fault={fault:?}");
        assert_eq!(pending[0], idx as u64 + 1);
        for id in [s0, s1, s2] {
            assert!(
                rows(query_one(
                    &mut cluster,
                    &format!("SELECT id FROM t WHERE id = {id}")
                ))
                .is_empty(),
                "uncommitted row {id} visible after crash at {fault:?}"
            );
        }
        let report = cluster.recover().unwrap();
        assert_eq!(report.aborted, vec![idx as u64 + 1]);
        assert!(report.committed.is_empty());
        assert!(cluster.pending_intents().unwrap().is_empty());
        // Second recovery is a no-op.
        let again = cluster.recover().unwrap();
        assert!(again.committed.is_empty() && again.aborted.is_empty());
    }

    // Crash after durable commit decision -> recovery commits exactly once.
    let ids_decision: Vec<i64> = [0, 1, 2]
        .iter()
        .map(|&s| ids_on_shard(&cluster, s, 100..200)[0])
        .collect();
    let stmts2: Vec<String> = ids_decision
        .iter()
        .enumerate()
        .map(|(i, id)| format!("INSERT INTO t VALUES ({id}, {})", i + 10))
        .collect();
    let refs2: Vec<&str> = stmts2.iter().map(String::as_str).collect();
    let err = cluster
        .execute_transaction_with_fault(&refs2, Some(TxnFault::CrashAfterDecisionBeforeCommit))
        .unwrap_err();
    assert_eq!(err, RouterError::SimulatedCrash);
    let pending = cluster.pending_intents().unwrap();
    assert_eq!(pending.len(), 1);
    let decision_txn = pending[0];
    // Crash during recovery after applying one shard; restart recovery later.
    let err = cluster.recover_with_crash_after_shards(1).unwrap_err();
    assert_eq!(err, RouterError::SimulatedCrash);
    assert_eq!(cluster.pending_intents().unwrap().len(), 1);
    let report = cluster.recover().unwrap();
    assert_eq!(report.committed, vec![decision_txn]);
    assert!(cluster.pending_intents().unwrap().is_empty());
    for (i, id) in ids_decision.iter().enumerate() {
        assert_eq!(
            rows(query_one(
                &mut cluster,
                &format!("SELECT v FROM t WHERE id = {id}")
            )),
            vec![vec![Value::Int((i + 10) as i64)]]
        );
    }
    // Repeat recovery must not re-apply (marker/durable idempotence).
    assert!(cluster.recover().unwrap().committed.is_empty());

    // Crash after one shard committed -> committed shard is skipped via marker,
    // remaining shards are completed without duplicate-key failure.
    let ids_partial: Vec<i64> = [0, 1, 2]
        .iter()
        .map(|&s| ids_on_shard(&cluster, s, 200..300)[0])
        .collect();
    let stmts3: Vec<String> = ids_partial
        .iter()
        .enumerate()
        .map(|(i, id)| format!("INSERT INTO t VALUES ({id}, {})", i + 20))
        .collect();
    let refs3: Vec<&str> = stmts3.iter().map(String::as_str).collect();
    let err = cluster
        .execute_transaction_with_fault(&refs3, Some(TxnFault::CrashAfterShardCommit(1)))
        .unwrap_err();
    assert_eq!(err, RouterError::SimulatedCrash);
    assert_eq!(
        rows(query_one(
            &mut cluster,
            &format!("SELECT id FROM t WHERE id = {}", ids_partial[0])
        ))
        .len(),
        1
    );
    let pending = cluster.pending_intents().unwrap();
    assert_eq!(pending.len(), 1);
    let partial_txn = pending[0];
    let report = cluster.recover().unwrap();
    assert_eq!(report.committed, vec![partial_txn]);
    for (i, id) in ids_partial.iter().enumerate() {
        assert_eq!(
            rows(query_one(
                &mut cluster,
                &format!("SELECT v FROM t WHERE id = {id}")
            )),
            vec![vec![Value::Int((i + 20) as i64)]]
        );
    }
    assert!(cluster.pending_intents().unwrap().is_empty());
}

#[test]
fn routing_table_metadata_supports_reshard_ops() {
    let initial = RoutingTable::uniform(3);
    let mut table = initial.clone();
    // Split shard 0's first range, then move/merge, verifying deterministic metadata.
    let r0 = initial.ranges()[0].clone();
    let mid = ((r0.start as u64 + r0.end_exclusive) / 2) as u32;
    table = table
        .apply(&ReshardOp::Split {
            at_token: mid,
            new_owner: 1,
        })
        .unwrap();
    assert_eq!(table.version(), 2);
    let roundtrip = RoutingTable::decode(&table.encode()).unwrap();
    assert_eq!(roundtrip, table);
    let cluster = SqlShardCluster::with_routing_table(5, table.clone()).unwrap();
    assert_eq!(cluster.routing_table(), &table);
    for id in 1..200_i64 {
        let key = axion_schema::codec::encode_key_value(&Value::Int(id));
        assert_eq!(
            cluster.shard_for_pk(&Value::Int(id)),
            table.shard_for_key(&key)
        );
    }
}

#[test]
fn quoted_identifiers_parse_in_routed_dml_select_and_aggregates() {
    let mut cluster = SqlShardCluster::new(7, 2).unwrap();
    cluster
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, grp TEXT NOT NULL, qty INT)")
        .unwrap();
    for id in 1..=6_i64 {
        cluster
            .execute_sql(&format!(
                "INSERT INTO \"items\" (\"id\", \"grp\", \"qty\") VALUES ({id}, 'g{}', {})",
                id % 2,
                id * 10
            ))
            .unwrap();
    }
    let grouped = rows(query_one(
        &mut cluster,
        "SELECT \"grp\", SUM(\"qty\") AS total FROM \"items\" GROUP BY \"grp\" ORDER BY \"grp\"",
    ));
    assert_eq!(
        grouped,
        vec![
            vec![Value::Text("g0".into()), Value::Int(120)],
            vec![Value::Text("g1".into()), Value::Int(90)],
        ]
    );
    let point = rows(query_one(
        &mut cluster,
        "SELECT \"qty\" FROM \"items\" WHERE \"id\" = 3",
    ));
    assert_eq!(point, vec![vec![Value::Int(30)]]);

    cluster
        .execute_sql("UPDATE \"items\" SET \"qty\" = 99 WHERE \"id\" = 3")
        .unwrap();
    let updated = rows(query_one(
        &mut cluster,
        "SELECT \"qty\" FROM \"items\" WHERE \"id\" = 3",
    ));
    assert_eq!(updated, vec![vec![Value::Int(99)]]);

    cluster
        .execute_sql("DELETE FROM \"items\" WHERE \"id\" = 3")
        .unwrap();
    let gone = rows(query_one(
        &mut cluster,
        "SELECT COUNT(*) FROM \"items\" WHERE \"id\" = 3",
    ));
    assert_eq!(gone, vec![vec![Value::Int(0)]]);
}
