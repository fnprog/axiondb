use axion_hal::{crc32c, FaultConfig, SimEnv};
use axion_schema::codec::encode_key_value;
use axion_schema::{QueryResult, TableEngine, Value};
use axion_sharding::{
    ReshardOp, ReshardPhase, RouterError, RoutingTable, SqlShardCluster, TxnFault,
};

fn rows(result: QueryResult) -> Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query_one(cluster: &mut SqlShardCluster<SimEnv>, sql: &str) -> QueryResult {
    let mut results = cluster.execute_sql(sql).expect(sql);
    assert_eq!(results.len(), 1, "{sql}");
    results.remove(0)
}

fn assert_parity(cluster: &mut SqlShardCluster<SimEnv>, single: &mut TableEngine<SimEnv>) {
    for sql in [
        "SELECT id, grp, qty, note FROM items ORDER BY id",
        "SELECT grp, COUNT(*) AS cnt, SUM(qty) AS total, MIN(qty) AS mn, MAX(qty) AS mx, AVG(qty) AS av FROM items GROUP BY grp ORDER BY grp",
        "SELECT COUNT(*) FROM items",
        "SELECT id, qty FROM items WHERE qty >= 50 ORDER BY id DESC LIMIT 10",
    ] {
        let got = query_one(cluster, sql);
        let expected = single.execute_sql(sql).unwrap().remove(0);
        assert_eq!(got, expected, "parity mismatch for `{sql}`");
    }
}


#[test]
fn online_sql_reshard_split_dual_write_crash_resume_and_parity() {
    let mut cluster = SqlShardCluster::new(77, 3).unwrap();
    let mut single =
        TableEngine::open_owned(SimEnv::new(77, FaultConfig::lossless()), "single_reshard")
            .unwrap();
    let ddl = "CREATE TABLE items (id INT PRIMARY KEY, grp TEXT NOT NULL, qty INT NOT NULL, note TEXT)";
    cluster.execute_sql(ddl).unwrap();
    single.execute_sql(ddl).unwrap();
    for id in 1..=60_i64 {
        let grp = ["a", "b", "c"][(id % 3) as usize];
        let note = if id % 4 == 0 { "NULL" } else { "'n'" };
        let sql = format!(
            "INSERT INTO items VALUES ({id}, '{grp}', {}, {note})",
            id * 10
        );
        cluster.execute_sql(&sql).unwrap();
        single.execute_sql(&sql).unwrap();
    }
    assert_parity(&mut cluster, &mut single);

    let initial = RoutingTable::uniform(3);
    let range0 = initial.ranges()[0].clone();
    let at_token = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
    let moving_ids: Vec<i64> = (1..=10_000_i64)
        .filter(|id| {
            let token = crc32c(&encode_key_value(&Value::Int(*id))) as u64;
            token >= at_token as u64 && token < range0.end_exclusive
        })
        .collect();
    let moved_existing: Vec<i64> = moving_ids.iter().copied().filter(|id| *id <= 60).collect();
    assert!(!moved_existing.is_empty());
    let op = ReshardOp::Split {
        at_token,
        new_owner: 2,
    };
    let op_id = cluster.begin_reshard(op).unwrap();
    assert_eq!(op_id, 1);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Snapshot);
    assert_eq!(cluster.routing_version(), 1);

    // Step snapshot copy partially, then simulate coordinator crash and full crash/reopen.
    let first = cluster.reshard_copy_snapshot(2).unwrap();
    assert_eq!(first.copied_this_step, 2);
    cluster.crash_reshard().unwrap();
    assert_eq!(cluster.routing_version(), 1);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Snapshot);
    assert_eq!(cluster.pending_reshard().unwrap().copied_keys, 2);
    cluster.crash_and_reopen().unwrap();
    assert_eq!(cluster.routing_version(), 1);
    assert_eq!(cluster.pending_reshard().unwrap().copied_keys, 2);
    // Reads remain authoritative and duplicate-free during snapshot/dual-write.
    assert_parity(&mut cluster, &mut single);

    let mut progress;
    loop {
        progress = cluster.reshard_copy_snapshot(3).unwrap();
        if progress.done {
            assert_eq!(progress.phase, ReshardPhase::DualWrite);
            break;
        }
        if progress.copied_keys >= 4 {
            cluster.crash_and_reopen().unwrap();
        }
    }
    assert!(progress.copied_keys >= moved_existing.len() as u64);

    // Writes while dual-write is active must stay visible and consistent.
    let update_id = moved_existing[0];
    let delete_id = moved_existing[1];
    let new_moved_id = moving_ids
        .iter()
        .copied()
        .find(|id| *id > 200)
        .expect("id in moved span");
    let untouched_id = (1..=60_i64)
        .find(|id| {
            let token = crc32c(&encode_key_value(&Value::Int(*id))) as u64;
            token >= range0.start as u64 && token < at_token as u64
        })
        .unwrap();
    let ops = [
        format!("UPDATE items SET qty = 999, note = 'dual' WHERE id = {update_id}"),
        format!("DELETE FROM items WHERE id = {delete_id}"),
        format!(
            "INSERT INTO items VALUES ({new_moved_id}, 'm', 7, 'new-moved')"
        ),
        format!("UPDATE items SET qty = 1 WHERE id = {untouched_id}"),
    ];
    for sql in &ops {
        cluster.execute_sql(sql).unwrap();
        single.execute_sql(sql).unwrap();
    }
    assert_eq!(cluster.dual_writes() > 0, true);
    assert_parity(&mut cluster, &mut single);
    assert_eq!(
        rows(query_one(
            &mut cluster,
            &format!("SELECT qty FROM items WHERE id = {update_id}")
        )),
        vec![vec![Value::Int(999)]]
    );

    // Crash before cutover: state resumes in DualWrite.
    cluster.crash_and_reopen().unwrap();
    assert_eq!(cluster.routing_version(), 1);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::DualWrite);
    assert_parity(&mut cluster, &mut single);

    let version = cluster.reshard_cutover().unwrap();
    assert_eq!(version, 2);
    assert_eq!(cluster.routing_version(), 2);
    assert_eq!(cluster.shard_for_pk(&Value::Int(update_id)), 2);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Cleanup);
    assert_parity(&mut cluster, &mut single);

    // Writes after cutover route to the new owner.
    let post_sql = format!("UPDATE items SET qty = 1234 WHERE id = {update_id}");
    cluster.execute_sql(&post_sql).unwrap();
    single.execute_sql(&post_sql).unwrap();
    let post_insert = format!(
        "INSERT INTO items VALUES ({}, 'p', 42, 'post-cutover')",
        moving_ids.iter().copied().find(|id| *id > 500).unwrap()
    );
    cluster.execute_sql(&post_insert).unwrap();
    single.execute_sql(&post_insert).unwrap();
    let post_delete = format!("DELETE FROM items WHERE id = {delete_id}");
    let _ = post_delete;
    assert_parity(&mut cluster, &mut single);
    assert_eq!(
        rows(query_one(
            &mut cluster,
            &format!("SELECT qty FROM items WHERE id = {update_id}")
        )),
        vec![vec![Value::Int(1234)]]
    );

    // Crash after cutover before cleanup; cleanup removes source copies and shadows.
    cluster.crash_and_reopen().unwrap();
    assert_eq!(cluster.routing_version(), 2);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Cleanup);
    let deleted = cluster.reshard_cleanup().unwrap();
    assert!(deleted >= 1, "expected stale source rows deleted, got {deleted}");
    assert!(cluster.pending_reshard().is_none());
    assert_eq!(cluster.reshard_ops_completed(), 1);
    assert_parity(&mut cluster, &mut single);

    // Old owner no longer contains moved rows; destination has them and no shadows.
    assert_eq!(
        cluster
            .shard_engine(0)
            .unwrap()
            .get_by_pk("items", &Value::Int(update_id))
            .unwrap(),
        None
    );
    assert!(cluster
        .shard_engine(2)
        .unwrap()
        .get_by_pk("items", &Value::Int(update_id))
        .unwrap()
        .is_some());
    assert!(cluster
        .shard_engine(2)
        .unwrap()
        .list_tables()
        .unwrap()
        .iter()
        .all(|table| !table.starts_with("__axion_sql_reshard_")));
    // Untouched left-side row remains on shard 0.
    assert!(cluster
        .shard_engine(0)
        .unwrap()
        .get_by_pk("items", &Value::Int(untouched_id))
        .unwrap()
        .is_some());
    // Crash/reopen after cleanup keeps the new routing version.
    cluster.crash_and_reopen().unwrap();
    assert_eq!(cluster.routing_version(), 2);
    assert!(cluster.pending_reshard().is_none());
    assert_parity(&mut cluster, &mut single);
}

#[test]
fn online_sql_reshard_move_operator_and_cleanup() {
    let mut cluster = SqlShardCluster::new(78, 3).unwrap();
    let mut single =
        TableEngine::open_owned(SimEnv::new(78, FaultConfig::lossless()), "single_move")
            .unwrap();
    let ddl = "CREATE TABLE kv (id INT PRIMARY KEY, v TEXT NOT NULL)";
    cluster.execute_sql(ddl).unwrap();
    single.execute_sql(ddl).unwrap();
    for id in 1..=80_i64 {
        let sql = format!("INSERT INTO kv VALUES ({id}, 'v{id}')");
        cluster.execute_sql(&sql).unwrap();
        single.execute_sql(&sql).unwrap();
    }
    let initial = RoutingTable::uniform(3);
    let range0 = initial.ranges()[0].clone();
    let mid = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
    // Move the upper half of shard 0's range to shard 1 (span is [mid, range0.end)).
    let op = ReshardOp::Move {
        start_token: mid,
        end_exclusive: range0.end_exclusive,
        new_owner: 1,
    };
    let version = cluster.run_reshard(op).unwrap();
    assert_eq!(version, 2);
    assert_eq!(cluster.routing_version(), 2);
    assert!(cluster.pending_reshard().is_none());
    let mut results = cluster
        .execute_sql("SELECT id, v FROM kv ORDER BY id")
        .unwrap();
    let got = results.remove(0);
    let expected = single
        .execute_sql("SELECT id, v FROM kv ORDER BY id")
        .unwrap()
        .remove(0);
    assert_eq!(got, expected);
    // Spot-check that a moved row now lives on owner 1 and is gone from owner 0.
    let moved_id = (1..=80_i64)
        .find(|id| {
            let token = crc32c(&encode_key_value(&Value::Int(*id))) as u64;
            token >= mid as u64 && token < range0.end_exclusive
        })
        .unwrap();
    assert_eq!(cluster.shard_for_pk(&Value::Int(moved_id)), 1);
    assert_eq!(
        cluster
            .shard_engine(0)
            .unwrap()
            .get_by_pk("kv", &Value::Int(moved_id))
            .unwrap(),
        None
    );
    assert!(cluster
        .shard_engine(1)
        .unwrap()
        .get_by_pk("kv", &Value::Int(moved_id))
        .unwrap()
        .is_some());
}

#[test]
fn replicated_coordinator_failover_preserves_commit_and_recovers_idempotently() {
    let mut cluster = SqlShardCluster::new_replicated(41, 3, 3).unwrap();
    assert_eq!(cluster.coordinator_replica_count(), 3);
    assert_eq!(cluster.coordinator_quorum(), 2);
    cluster
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    let ids_for = |cluster: &SqlShardCluster<SimEnv>, base: i64| -> Vec<i64> {
        let mut out = vec![Vec::new(), Vec::new(), Vec::new()];
        for id in base..base + 100 {
            let shard = cluster.shard_for_pk(&Value::Int(id));
            if out[shard].is_empty() {
                out[shard].push(id);
            }
            if out.iter().all(|list| !list.is_empty()) {
                break;
            }
        }
        out.into_iter().map(|list| list[0]).collect()
    };

    // Crash after prepare before decision, then coordinator host loss + failover
    // aborts the prepared intent without ever exposing rows.
    let ids1 = ids_for(&cluster, 0);
    let stmts1: Vec<String> = ids1
        .iter()
        .enumerate()
        .map(|(i, id)| format!("INSERT INTO t VALUES ({id}, {})", i as i64 + 1))
        .collect();
    let refs1: Vec<&str> = stmts1.iter().map(String::as_str).collect();
    let err = cluster
        .execute_transaction_with_fault(&refs1, Some(TxnFault::CrashAfterPrepareBeforeDecision))
        .unwrap_err();
    assert_eq!(err, RouterError::SimulatedCrash);
    assert_eq!(cluster.pending_intents().unwrap().len(), 1);
    let active = cluster.coordinator_active_replica();
    cluster.crash_coordinator_replica(active).unwrap();
    let new_active = cluster.failover_coordinator().unwrap();
    assert_ne!(new_active, active);
    assert_eq!(cluster.coordinator_active_replica(), new_active);
    let report = cluster.recover().unwrap();
    assert_eq!(report.aborted.len(), 1);
    assert!(report.committed.is_empty());
    assert!(cluster.pending_intents().unwrap().is_empty());
    for id in &ids1 {
        assert!(cluster
            .shard_engine(cluster.shard_for_pk(&Value::Int(*id)))
            .unwrap()
            .get_by_pk("t", &Value::Int(*id))
            .unwrap()
            .is_none());
    }
    // Bring the crashed replica back; all coordinators are available again.
    cluster.restart_coordinator_replica(active).unwrap();

    // Commit decision replicated to a quorum while one coordinator replica is down.
    // Then crash the active coordinator and fail over specifically to the stale
    // replica; recovery must merge quorum copies and still commit exactly once.
    let ids2 = ids_for(&cluster, 100);
    let active_before = cluster.coordinator_active_replica();
    let lagging = (0..3).find(|idx| *idx != active_before).unwrap();
    cluster.crash_coordinator_replica(lagging).unwrap();
    let stmts2: Vec<String> = ids2
        .iter()
        .enumerate()
        .map(|(i, id)| format!("INSERT INTO t VALUES ({id}, {})", i as i64 + 10))
        .collect();
    let refs2: Vec<&str> = stmts2.iter().map(String::as_str).collect();
    let err = cluster
        .execute_transaction_with_fault(&refs2, Some(TxnFault::CrashAfterDecisionBeforeCommit))
        .unwrap_err();
    assert_eq!(err, RouterError::SimulatedCrash);
    let pending = cluster.pending_intents().unwrap();
    assert_eq!(pending.len(), 1);
    let committed_txn = pending[0];
    cluster.crash_coordinator_replica(active_before).unwrap();
    cluster.restart_coordinator_replica(lagging).unwrap();
    assert_eq!(cluster.failover_coordinator_to(lagging).unwrap(), lagging);
    let report = cluster.recover().unwrap();
    assert_eq!(report.committed, vec![committed_txn]);
    assert!(cluster.pending_intents().unwrap().is_empty());
    for (i, id) in ids2.iter().enumerate() {
        let shard = cluster.shard_for_pk(&Value::Int(*id));
        let row = cluster
            .shard_engine(shard)
            .unwrap()
            .get_by_pk("t", &Value::Int(*id))
            .unwrap()
            .expect("committed row recovered after coordinator failover");
        assert_eq!(row[1], Value::Int(i as i64 + 10));
    }
    // Idempotent second recovery and no duplicate rows.
    let again = cluster.recover().unwrap();
    assert!(again.committed.is_empty() && again.aborted.is_empty());
    let count = query_one(&mut cluster, "SELECT COUNT(*) FROM t");
    assert_eq!(rows(count), vec![vec![Value::Int(3)]]);
}

#[test]
fn replicated_coordinator_quorum_loss_fails_closed() {
    let mut cluster = SqlShardCluster::new_replicated(42, 2, 3).unwrap();
    cluster
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    cluster.crash_coordinator_replica(0).unwrap();
    cluster.crash_coordinator_replica(1).unwrap();
    let err = cluster.pending_intents().unwrap_err();
    assert!(err.to_string().contains("quorum"), "{err}");
    let err = cluster
        .prepare_transaction(&["INSERT INTO t VALUES (1, 1)"])
        .unwrap_err();
    assert!(matches!(err, RouterError::Sql(_)), "{err:?}");
    assert!(err.to_string().contains("quorum"), "{err}");
    // Restarting one replica restores quorum and allows transactions again.
    cluster.restart_coordinator_replica(0).unwrap();
    let txn = cluster
        .prepare_transaction(&["INSERT INTO t VALUES (1, 1)"])
        .unwrap();
    let outcome = cluster.commit_prepared(txn).unwrap();
    assert_eq!(outcome.shards.len(), 1);
}
#[test]
fn disk_cluster_reopens_persisted_routing_and_reshard_state() {
    let base = std::env::temp_dir().join(format!(
        "axion_sharding_disk_{}_{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("test").replace("::", "_")
    ));
    let _ = std::fs::remove_dir_all(&base);
    let shard0 = base.join("shard0");
    let shard1 = base.join("shard1");
    let coord0 = base.join("coord0");
    let coord1 = base.join("coord1");
    let coord2 = base.join("coord2");
    let shard_dirs = [shard0.clone(), shard1.clone()];
    let coordinator_dirs = [coord0.clone(), coord1.clone(), coord2.clone()];
    let routing_version;
    {
        let mut cluster =
            SqlShardCluster::open_disk_dirs(&shard_dirs, &coordinator_dirs).unwrap();
        assert_eq!(cluster.coordinator_replica_count(), 3);
        assert_eq!(cluster.coordinator_quorum(), 2);
        cluster
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v TEXT NOT NULL)")
            .unwrap();
        for id in 1..=40_i64 {
            cluster
                .execute_sql(&format!("INSERT INTO items VALUES ({id}, 'v{id}')"))
                .unwrap();
        }
        let initial = RoutingTable::uniform(2);
        let range0 = initial.ranges()[0].clone();
        let mid = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
        routing_version = cluster
            .run_reshard(ReshardOp::Split {
                at_token: mid,
                new_owner: 1,
            })
            .unwrap();
        assert_eq!(routing_version, 2);
        cluster.checkpoint().unwrap();
    }
    let mut reopened = SqlShardCluster::open_disk_dirs(&shard_dirs, &coordinator_dirs).unwrap();
    assert_eq!(reopened.routing_version(), 2);
    assert!(reopened.pending_reshard().is_none());
    assert_eq!(
        rows(reopened.execute_sql("SELECT COUNT(*) FROM items").unwrap().remove(0)),
        vec![vec![Value::Int(40)]]
    );
    assert_eq!(
        rows(reopened
            .execute_sql("SELECT v FROM items WHERE id = 17")
            .unwrap()
            .remove(0)),
        vec![vec![Value::Text("v17".into())]]
    );
    let _ = std::fs::remove_dir_all(&base);
}
