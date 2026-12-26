#![cfg(feature = "lakehouse")]

use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_hybrid::{
    AnalyticalQuery, ColdSnapshotRef, ColdStaleReason, ColdStatus, ColumnPredicate, FilterExpr,
    HybridError, HybridTable, ReadConsistency, ReadPath, RouteReason, SortKey,
};
use axion_schema::{QueryResult, RowFilter, Value};

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn extract_env(hybrid: HybridTable<SimEnv>) -> SimEnv {
    hybrid.into_engine().into_env().expect("owned env")
}

fn sql_rows(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = hybrid.execute_sql(sql).expect("row sql");
    match &results[0] {
        QueryResult::Rows { rows, .. } => rows.clone(),
        QueryResult::Command { .. } => panic!("expected rows"),
    }
}

#[test]
fn cold_export_refresh_updates_deletes_schema_evolution_and_time_travel() {
    let env = sim_env(901);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, grp INT, val INT, note TEXT);",
        )
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO events VALUES (1, 0, 10, 'a'), (2, 1, 20, NULL), (3, 1, 30, 'c');",
        )
        .unwrap();
    hybrid.refresh().unwrap();

    assert_eq!(hybrid.cold_status().unwrap(), ColdStatus::Missing);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::ColdMissing
    ));

    let c1 = hybrid.refresh_cold().unwrap();
    assert_eq!(c1.row_count, 3);
    assert_eq!(c1.table, "events");
    assert_ne!(c1.row_fingerprint, 0);
    assert!(c1.snapshot_id >= 2);
    assert_eq!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Fresh {
            snapshot_id: c1.snapshot_id,
            history_seq: c1.history_seq,
            row_count: 3
        }
    );
    assert!(hybrid.verify_cold().unwrap().matches);

    // Cold explicit analytical query agrees with the row oracle.
    let query = AnalyticalQuery {
        projection: Some(vec!["id".into(), "grp".into(), "val".into()]),
        filter: Some(FilterExpr::Or(vec![
            FilterExpr::Pred(ColumnPredicate::Eq(1, Value::Int(1))),
            FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(1))),
        ])),
        order_by: vec![SortKey::desc(0)],
        limit: Some(2),
        ..AnalyticalQuery::default()
    };
    let cold = hybrid
        .analytical_scan(&query, ReadConsistency::Cold)
        .unwrap();
    let row = hybrid
        .analytical_scan(&query, ReadConsistency::Row)
        .unwrap();
    assert_eq!(cold.path, ReadPath::Cold);
    assert_eq!(cold.rows, row.rows);

    let sql = "SELECT grp, COUNT(*), SUM(val) FROM events WHERE val >= 20 OR note IS NULL GROUP BY grp ORDER BY grp;";
    let cold_sql = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold_sql.path, ReadPath::Cold);
    assert_eq!(cold_sql.reason, RouteReason::ColdFresh);
    assert_eq!(cold_sql.rows, sql_rows(&mut hybrid, sql));

    // Tag the initial cold snapshot for time travel.
    hybrid.cold_create_tag("v1").unwrap();
    assert_eq!(
        hybrid.cold_list_tags().unwrap(),
        vec![("v1".to_string(), c1.snapshot_id)]
    );

    // Update/delete/insert refresh: diff writes delete + upsert, preserves lineage/tag.
    hybrid
        .execute_sql("UPDATE events SET val = 25, note = 'b' WHERE id = 2;")
        .unwrap();
    hybrid.execute_sql("DELETE FROM events WHERE id = 1;").unwrap();
    hybrid
        .execute_sql("INSERT INTO events VALUES (4, 2, 40, 'd');")
        .unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::HistorySeq { .. })
    ));
    // Stale cold does not serve explicit Cold reads, Auto falls back to rows (warm stale too).
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::ColdStale(_)
    ));
    let stale_auto = hybrid.query_sql(sql).unwrap();
    assert_eq!(stale_auto.path, ReadPath::Row);
    assert_eq!(stale_auto.rows, sql_rows(&mut hybrid, sql));

    let c2 = hybrid.refresh_cold().unwrap();
    assert!(c2.snapshot_id > c1.snapshot_id);
    assert_eq!(c2.row_count, 3);
    assert!(hybrid.verify_cold().unwrap().matches);
    hybrid.refresh().unwrap();
    assert_eq!(
        hybrid.query_sql(sql).unwrap().rows,
        sql_rows(&mut hybrid, sql)
    );

    // Old tag still time-travels to the original rows.
    let old = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::tag("v1"))
        .unwrap();
    assert_eq!(old.columns.len(), 4);
    assert_eq!(old.rows.len(), 3);
    assert_eq!(old.rows[0][0], Value::Int(1));

    // Branch from tag, refresh main, branch isolated.
    hybrid
        .cold_create_branch("frozen", &ColdSnapshotRef::tag("v1"))
        .unwrap();
    let hist = hybrid.cold_history(&ColdSnapshotRef::main()).unwrap();
    assert!(hist.len() >= 4);
    assert_eq!(hist.last().unwrap().snapshot_id, 1);
    let branch_rows = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::branch("frozen"))
        .unwrap();
    assert_eq!(branch_rows.rows, old.rows);
    assert!(hybrid
        .cold_list_branches()
        .unwrap()
        .iter()
        .any(|(n, _)| n == "frozen"));

    // Schema evolution: append-only column addition uses lakehouse add_column and reconciles.
    hybrid
        .execute_sql("ALTER TABLE events ADD COLUMN extra TEXT DEFAULT 'new';")
        .unwrap();
    hybrid
        .execute_sql("UPDATE events SET extra = 'custom' WHERE id = 4;")
        .unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::SchemaChanged)
    ));
    let c3 = hybrid.refresh_cold().unwrap();
    assert_eq!(c3.columns.len(), 5);
    assert!(hybrid.verify_cold().unwrap().matches);
    let after = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::main())
        .unwrap();
    assert_eq!(after.columns.len(), 5);
    let row4 = after
        .rows
        .iter()
        .find(|r| r[0] == Value::Int(4))
        .unwrap();
    assert_eq!(row4[4], Value::Text("custom".into()));
    let row3 = after
        .rows
        .iter()
        .find(|r| r[0] == Value::Int(3))
        .unwrap();
    assert_eq!(row3[4], Value::Text("new".into()));
    // Old tag still sees the pre-evolution schema.
    let old_again = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::tag("v1"))
        .unwrap();
    assert_eq!(old_again.columns.len(), 4);

    // Projection missing/corrupt while cold fresh: Auto serves Cold from the lakehouse tier.
    let warm_manifest = hybrid.refresh().unwrap();
    let warm_seg = warm_manifest.segments[0].file.clone();
    let mut env = extract_env(hybrid);
    env.remove_file(&warm_seg).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(_)
    ));
    let auto_cold = hybrid.query_sql(sql).unwrap();
    assert_eq!(auto_cold.path, ReadPath::Cold);
    assert_eq!(auto_cold.reason, RouteReason::ColdFresh);
    assert_eq!(auto_cold.rows, sql_rows(&mut hybrid, sql));

    // Reopen preserves cold metadata, branches, tags, and snapshot.
    let env = extract_env(hybrid);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Fresh { .. }
    ));
    assert!(hybrid.verify_cold().unwrap().matches);
    assert_eq!(hybrid.cold_manifest().unwrap().table, "events");
    assert_eq!(hybrid.cold_list_tags().unwrap().len(), 1);
}

#[test]
fn cold_corrupt_missing_stale_fallback_and_rebuild() {
    let env = sim_env(902);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);")
        .unwrap();
    hybrid.refresh().unwrap();
    let c1 = hybrid.refresh_cold().unwrap();
    let snapshot_id = c1.snapshot_id;

    // Find a cold lakehouse data segment object and corrupt its bytes in place.
    let prefix = format!(
        "db.hybridcold.{}/",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let mut env = extract_env(hybrid);
    let cold_seg = env
        .list_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.contains("/data/") && p.ends_with(".seg"))
        .expect("cold segment object");
    env.corrupt_byte(&cold_seg, 12).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    // Status only checks object presence; read verifies CRC and fails explicitly / falls back.
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Fresh { .. } | ColdStatus::Stale(_)
    ));
    let cold_sql = "SELECT id, v FROM t WHERE v >= 20 ORDER BY id;";
    let err = hybrid
        .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
        .unwrap_err();
    assert!(
        matches!(err, HybridError::ColdCorrupt(_) | HybridError::ColdStale(_)),
        "{err}"
    );
    // Remove warm projection too so Auto has to fall back from cold to authoritative rows.
    let warm = hybrid.manifest().unwrap().segments[0].file.clone();
    let mut env = extract_env(hybrid);
    env.remove_file(&warm).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    let auto = hybrid.query_sql(cold_sql).unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.reason, RouteReason::ColdCorrupt);
    assert_eq!(auto.rows, sql_rows(&mut hybrid, cold_sql));
    // Refresh cold repairs the corrupt object via deterministic rebuild.
    let repaired = hybrid.refresh_cold().unwrap();
    assert!(hybrid.verify_cold().unwrap().matches);
    assert!(repaired.snapshot_id >= 2);
    let ok = hybrid
        .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(ok.path, ReadPath::Cold);
    assert_eq!(ok.rows, sql_rows(&mut hybrid, cold_sql));

    // Delete a cold segment object: status reports stale corruption; refresh rebuilds.
    let mut env = extract_env(hybrid);
    let cold_seg = env
        .list_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.contains("/data/") && p.ends_with(".seg"))
        .unwrap();
    env.remove_file(&cold_seg).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::Corrupt(_))
            | ColdStatus::Stale(ColdStaleReason::SnapshotMissing(_))
    ));
    hybrid.refresh_cold().unwrap();
    assert!(hybrid.verify_cold().unwrap().matches);

    // Corrupt cold sidecar manifest: reopen reports corrupt, Auto falls back, refresh repairs.
    let cold_manifest_path = format!(
        "db.hybridcold.{}.manifest",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let warm = hybrid.refresh().unwrap().segments[0].file.clone();
    let mut env = extract_env(hybrid);
    env.corrupt_byte(&cold_manifest_path, 8).unwrap();
    env.remove_file(&warm).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::ManifestCorrupt(_))
    ));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::ColdCorrupt(_)
    ));
    let fallback = hybrid.query_sql(cold_sql).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.rows, sql_rows(&mut hybrid, cold_sql));
    hybrid.refresh_cold().unwrap();
    assert!(hybrid.verify_cold().unwrap().matches);

    // Hot mutation makes cold stale; explicit Cold refuses, Auto falls back to rows.
    hybrid.execute_sql("UPDATE t SET v = 99 WHERE id = 1;").unwrap();
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::HistorySeq { .. })
    ));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::ColdStale(_)
    ));
    // Transactions force row path / explicit TransactionActive for cold.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid.execute_sql("INSERT INTO t VALUES (4, 40);").unwrap();
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::TransactionActive
    ));
    hybrid.execute_sql("ROLLBACK").unwrap();
    // Row filters reject strict Cold reads.
    let filters = vec![RowFilter {
        table: "t".into(),
        column: "v".into(),
        value: Value::Int(10),
    }];
    assert!(matches!(
        hybrid
            .query_sql_with_row_filters(cold_sql, &filters, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
    // rebuild_cold resets snapshot id and matches authoritative rows.
    let rebuilt = hybrid.rebuild_cold().unwrap();
    assert_eq!(rebuilt.row_count, 3);
    assert!(hybrid.verify_cold().unwrap().matches);
    let _ = snapshot_id;
}

#[cfg(feature = "parquet")]
#[test]
fn cold_parquet_export_roundtrips_snapshot() {
    use axion_arrow::read_parquet_table;

    let env = sim_env(903);
    let mut hybrid = HybridTable::open(env, "db", "pq").unwrap();
    hybrid
        .execute_sql("CREATE TABLE pq (id INT PRIMARY KEY, v FLOAT, t TEXT, b BOOL);")
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO pq VALUES (1, 1.5, 'a', true), (2, NULL, 'βeta', false), (3, 3.0, NULL, NULL);",
        )
        .unwrap();
    hybrid.refresh_cold().unwrap();
    let bytes = hybrid
        .export_cold_parquet(&ColdSnapshotRef::main())
        .unwrap();
    let data = read_parquet_table(&bytes).unwrap();
    let cold = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::main())
        .unwrap();
    assert_eq!(data.rows, cold.rows);
    assert_eq!(
        data.metadata.get("axion.primary_key").map(String::as_str),
        Some("id")
    );
    assert_eq!(data.schema.len(), 4);
}

#[test]
fn as_of_sql_routes_to_matching_cold_snapshots_and_falls_back_when_absent() {
    let env = sim_env(939);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let c1 = hybrid.refresh_cold().unwrap();
    assert_eq!(c1.history_seq, 1);

    let historical = "SELECT id, val FROM events AS OF 1 ORDER BY id;";
    let hit = hybrid
        .query_sql_with_consistency(historical, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(hit.path, ReadPath::Cold);
    assert_eq!(hit.reason, RouteReason::ColdHistory);
    assert_eq!(hit.snapshot_seq, 1);
    assert_eq!(
        hit.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)]
        ]
    );

    // Mutate the hot tier; the old cold snapshot must still serve AS OF 1
    // even though the active cold sidecar is stale.
    hybrid
        .execute_sql("UPDATE events SET val = 11 WHERE id = 1;")
        .unwrap();
    let stale_manifest = hybrid.cold_manifest().unwrap().clone();
    assert_eq!(stale_manifest.history_seq, 1);
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::HistorySeq { .. })
    ));
    let hit_again = hybrid
        .query_sql_with_consistency(
            "SELECT id, val FROM events FOR SYSTEM_TIME AS OF 1 ORDER BY id;",
            ReadConsistency::Cold,
        )
        .unwrap();
    assert_eq!(hit_again.path, ReadPath::Cold);
    assert_eq!(hit_again.reason, RouteReason::ColdHistory);
    assert_eq!(hit_again.rows, hit.rows);

    // No cold snapshot exists for seq 2 yet: Auto falls back to row history,
    // strict Cold errors.
    let future = "SELECT id, val FROM events AS OF 2 ORDER BY id;";
    assert!(matches!(
        hybrid.query_sql_with_consistency(future, ReadConsistency::Cold),
        Err(HybridError::ColdMissing)
    ));
    let fallback = hybrid.query_sql(future).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.reason, RouteReason::ColdHistoryMissing);
    assert_eq!(fallback.snapshot_seq, 2);
    assert_eq!(
        fallback.rows,
        vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(20)]
        ]
    );

    // Refreshing cold records seq 2 while keeping seq 1 addressable.
    let c2 = hybrid.refresh_cold().unwrap();
    assert_eq!(c2.history_seq, 2);
    let both_old = hybrid
        .query_sql_with_consistency(historical, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(both_old.reason, RouteReason::ColdHistory);
    assert_eq!(both_old.rows, hit.rows);
    let now_cold = hybrid
        .query_sql_with_consistency(future, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(now_cold.reason, RouteReason::ColdHistory);
    assert_eq!(now_cold.rows, fallback.rows);
    // `ONLY AS OF` normalizes to the same point snapshot.
    let only_as_of = hybrid
        .query_sql_with_consistency(
            "SELECT id, val FROM events FOR SYSTEM_TIME ONLY AS OF 2 ORDER BY id;",
            ReadConsistency::Cold,
        )
        .unwrap();
    assert_eq!(only_as_of.path, ReadPath::Cold);
    assert_eq!(only_as_of.reason, RouteReason::ColdHistory);
    assert_eq!(only_as_of.snapshot_seq, 2);
    assert_eq!(only_as_of.rows, now_cold.rows);
    // Historical aggregates push down to the matching cold snapshot too.
    let agg = hybrid
        .query_sql_with_consistency(
            "SELECT COUNT(*), SUM(val) FROM events AS OF 1;",
            ReadConsistency::Cold,
        )
        .unwrap();
    assert_eq!(agg.path, ReadPath::Cold);
    assert_eq!(agg.rows, vec![vec![Value::Int(2), Value::Int(30)]]);
}

#[test]
fn as_of_timestamp_sql_routes_to_matching_cold_snapshot() {
    let env = sim_env(940);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let ts1 = hybrid.engine().history_commit_time(1).unwrap().unwrap();
    hybrid.refresh_cold().unwrap();
    let sql = format!(
        "SELECT id, val FROM events FOR SYSTEM_TIME AS OF TIMESTAMP '{}' ORDER BY id;",
        axion_schema::format_timestamp(ts1)
    );
    let hit = hybrid
        .query_sql_with_consistency(&sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(hit.path, ReadPath::Cold);
    assert_eq!(hit.reason, RouteReason::ColdHistory);
    assert_eq!(hit.snapshot_seq, 1);
    assert_eq!(
        hit.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)]
        ]
    );
    assert_eq!(
        hybrid
            .query_sql(&sql)
            .unwrap()
            .rows,
        hit.rows
    );
}

#[test]
fn historical_timestamp_missing_and_between_fall_back_to_row_history() {
    let env = sim_env(941);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10);",
        )
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid
        .execute_sql("UPDATE events SET val = 11 WHERE id = 1;")
        .unwrap();
    let ts2 = hybrid.engine().history_commit_time(2).unwrap().unwrap();
    let ts_sql = format!(
        "SELECT id, val FROM events AS OF TIMESTAMP '{}';",
        axion_schema::format_timestamp(ts2)
    );
    assert!(matches!(
        hybrid.query_sql_with_consistency(&ts_sql, ReadConsistency::Cold),
        Err(HybridError::ColdMissing)
    ));
    let fallback = hybrid.query_sql(&ts_sql).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.reason, RouteReason::ColdHistoryMissing);
    assert_eq!(fallback.snapshot_seq, 2);
    assert_eq!(fallback.rows, vec![vec![Value::Int(1), Value::Int(11)]]);

    // Version-stream queries need a cold snapshot at or after each version;
    // seq 2 was never exported, so both fall back to authoritative row history.
    let between_sql =
        "SELECT id, val FROM events FOR SYSTEM_TIME BETWEEN 1 AND 2 ORDER BY id;";
    let between = hybrid.query_sql(between_sql).unwrap();
    assert_eq!(between.path, ReadPath::Row);
    assert_eq!(between.reason, RouteReason::ColdHistoryMissing);
    assert!(between
        .fallback_reason
        .as_deref()
        .is_some_and(|reason| reason.contains("cold lakehouse snapshot is missing")));
    let expected = sql_rows(&mut hybrid, between_sql);
    assert_eq!(between.rows, expected);
    assert!(between.rows.contains(&vec![Value::Int(1), Value::Int(11)]));

    let only_sql = "SELECT id, val FROM events FOR SYSTEM_TIME ONLY
             FROM TIMESTAMP '1970-01-01 00:00:00'
             TO   TIMESTAMP '2030-01-01 00:00:00' ORDER BY id;";
    let only = hybrid.query_sql(only_sql).unwrap();
    assert_eq!(only.path, ReadPath::Row);
    assert_eq!(only.reason, RouteReason::ColdHistoryMissing);
    assert!(only
        .fallback_reason
        .as_deref()
        .is_some_and(|reason| reason.contains("cold lakehouse snapshot is missing")));
    assert_eq!(
        only.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)]
        ]
    );

    // Strict Cold reports the missing snapshot instead of silently using rows.
    assert!(matches!(
        hybrid.query_sql_with_consistency(between_sql, ReadConsistency::Cold),
        Err(HybridError::ColdMissing)
    ));
    // Strict Columnar cannot serve multi-version streams.
    assert!(matches!(
        hybrid.query_sql_with_consistency(between_sql, ReadConsistency::Columnar),
        Err(HybridError::Unsupported(_))
    ));
}

#[test]
fn between_and_only_version_streams_route_through_cold_snapshots() {
    let env = sim_env(943);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10);",
        )
        .unwrap();
    let c1 = hybrid.refresh_cold().unwrap();
    assert_eq!(c1.history_seq, 1);
    hybrid
        .execute_sql("UPDATE events SET val = 11 WHERE id = 1;")
        .unwrap();
    let c2 = hybrid.refresh_cold().unwrap();
    assert_eq!(c2.history_seq, 2);
    hybrid
        .execute_sql("INSERT INTO events VALUES (2, 20);")
        .unwrap();
    let c3 = hybrid.refresh_cold().unwrap();
    assert_eq!(c3.history_seq, 3);
    // seq 4 is not exported; BETWEEN 1 AND 3 only needs snapshots 1..=3.
    hybrid
        .execute_sql("DELETE FROM events WHERE id = 2;")
        .unwrap();

    let between_sql = "SELECT id, val FROM events FOR SYSTEM_TIME BETWEEN 1 AND 3
                       ORDER BY id, val;";
    let between = hybrid
        .query_sql_with_consistency(between_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(between.path, ReadPath::Cold);
    assert_eq!(between.reason, RouteReason::ColdHistory);
    assert_eq!(between.snapshot_seq, 3);
    assert_eq!(
        between.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
    assert_eq!(between.rows, sql_rows(&mut hybrid, between_sql));

    let hidden_sql = "SELECT id, val, _system_from, _system_to
                      FROM events FOR SYSTEM_TIME BETWEEN 1 AND 3
                      ORDER BY id, val;";
    let hidden = hybrid
        .query_sql_with_consistency(hidden_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(hidden.path, ReadPath::Cold);
    assert_eq!(hidden.reason, RouteReason::ColdHistory);
    assert_eq!(hidden.rows, sql_rows(&mut hybrid, hidden_sql));

    let agg_sql = "SELECT COUNT(*), SUM(val) FROM events
                   FOR SYSTEM_TIME BETWEEN 1 AND 3;";
    let agg = hybrid
        .query_sql_with_consistency(agg_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(agg.path, ReadPath::Cold);
    assert_eq!(agg.rows, vec![vec![Value::Int(3), Value::Int(41)]]);
    assert_eq!(agg.rows, sql_rows(&mut hybrid, agg_sql));

    let ts1 = hybrid.engine().history_commit_time(1).unwrap().unwrap();
    let ts2 = hybrid.engine().history_commit_time(2).unwrap().unwrap();
    let ts3 = hybrid.engine().history_commit_time(3).unwrap().unwrap();
    let ts_between = format!(
        "SELECT id, val FROM events FOR SYSTEM_TIME BETWEEN TIMESTAMP '{}' AND TIMESTAMP '{}' ORDER BY id, val;",
        axion_schema::format_timestamp(ts1),
        axion_schema::format_timestamp(ts3)
    );
    let ts_cold = hybrid
        .query_sql_with_consistency(&ts_between, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(ts_cold.path, ReadPath::Cold);
    assert_eq!(ts_cold.rows, between.rows);
    assert_eq!(ts_cold.rows, sql_rows(&mut hybrid, &ts_between));

    let only_sql = "SELECT id, val FROM events FOR SYSTEM_TIME ONLY
                    FROM TIMESTAMP '1970-01-01 00:00:00'
                    TO   TIMESTAMP '2030-01-01 00:00:00'
                    ORDER BY id, val;";
    let only = hybrid
        .query_sql_with_consistency(only_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(only.path, ReadPath::Cold);
    assert_eq!(only.reason, RouteReason::ColdHistory);
    assert_eq!(only.rows, between.rows);
    assert_eq!(only.rows, sql_rows(&mut hybrid, only_sql));

    let hidden_only_sql = "SELECT id, val, _system_from, _system_to
                           FROM events FOR SYSTEM_TIME ONLY
                           FROM TIMESTAMP '1970-01-01 00:00:00'
                           TO   TIMESTAMP '2030-01-01 00:00:00'
                           ORDER BY id, val, _system_from;";
    let hidden_only = hybrid
        .query_sql_with_consistency(hidden_only_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(hidden_only.path, ReadPath::Cold);
    assert_eq!(
        hidden_only.rows,
        sql_rows(&mut hybrid, hidden_only_sql)
    );

    // ONLY clamps hidden bounds to the requested window.
    let end = ts3 + 1;
    let clamped_sql = format!(
        "SELECT id, val, _system_from, _system_to FROM events FOR SYSTEM_TIME ONLY
         FROM TIMESTAMP '{}' TO TIMESTAMP '{}' ORDER BY id, val;",
        axion_schema::format_timestamp(ts1),
        axion_schema::format_timestamp(end)
    );
    let clamped = hybrid
        .query_sql_with_consistency(&clamped_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(clamped.path, ReadPath::Cold);
    assert_eq!(clamped.rows, sql_rows(&mut hybrid, &clamped_sql));
    assert!(clamped.rows.iter().any(|row| {
        row[1] == Value::Int(11) && row[3] == Value::Timestamp(end)
    }));
    assert_eq!(clamped.rows[0][3], Value::Timestamp(ts2));
}

#[test]
fn cold_version_stream_join_and_cte_match_row_history() {
    let env = sim_env(944);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE tags (event_id INT PRIMARY KEY, tag TEXT NOT NULL);
             INSERT INTO events VALUES (1, 'a'), (2, 'b');",
        )
        .unwrap();
    hybrid.switch_table("tags").unwrap();
    hybrid
        .execute_sql("INSERT INTO tags VALUES (1, 'red'), (2, 'blue');")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid.switch_table("events").unwrap();
    hybrid.refresh_cold().unwrap();

    hybrid
        .execute_sql("UPDATE events SET name = 'changed' WHERE id = 1;")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid.switch_table("tags").unwrap();
    hybrid
        .execute_sql("UPDATE tags SET tag = 'crimson' WHERE event_id = 1;")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid.switch_table("events").unwrap();
    let now = hybrid.engine().current_history_seq().unwrap();

    let join_sql = format!(
        "SELECT e.id, e.name, t.tag
         FROM events FOR SYSTEM_TIME BETWEEN 1 AND {now} e
         JOIN tags FOR SYSTEM_TIME BETWEEN 1 AND {now} t ON e.id = t.event_id
         ORDER BY e.id, e.name, t.tag;"
    );
    let join = hybrid
        .query_sql_with_consistency(&join_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(join.path, ReadPath::Cold);
    assert_eq!(join.reason, RouteReason::ColdHistory);
    assert_eq!(join.snapshot_seq, now);
    assert_eq!(join.rows, sql_rows(&mut hybrid, &join_sql));
    assert_eq!(
        join.rows,
        vec![
            vec![Value::Int(1), Value::Text("a".into()), Value::Text("crimson".into())],
            vec![Value::Int(1), Value::Text("a".into()), Value::Text("red".into())],
            vec![Value::Int(1), Value::Text("changed".into()), Value::Text("crimson".into())],
            vec![Value::Int(1), Value::Text("changed".into()), Value::Text("red".into())],
            vec![Value::Int(2), Value::Text("b".into()), Value::Text("blue".into())],
        ]
    );

    let star_sql = format!(
        "SELECT * FROM events FOR SYSTEM_TIME BETWEEN 1 AND {now} e
         JOIN tags FOR SYSTEM_TIME BETWEEN 1 AND {now} t ON e.id = t.event_id
         ORDER BY e.id, e.name, t.tag;"
    );
    let star = hybrid
        .query_sql_with_consistency(&star_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(star.path, ReadPath::Cold);
    assert_eq!(star.rows, sql_rows(&mut hybrid, &star_sql));

    let cte_sql = format!(
        "WITH recent AS (
             SELECT id, name FROM events FOR SYSTEM_TIME BETWEEN 1 AND {now}
         )
         SELECT r.id, r.name, t.tag
         FROM recent r
         JOIN tags FOR SYSTEM_TIME BETWEEN 1 AND {now} t ON r.id = t.event_id
         ORDER BY r.id, r.name, t.tag;"
    );
    let cte = hybrid
        .query_sql_with_consistency(&cte_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cte.path, ReadPath::Cold);
    assert_eq!(cte.reason, RouteReason::ColdHistory);
    assert_eq!(cte.rows, join.rows);
    assert_eq!(cte.rows, sql_rows(&mut hybrid, &cte_sql));
}

#[test]
fn historical_join_and_cte_route_through_matching_cold_snapshots() {
    let env = sim_env(942);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE tags (event_id INT PRIMARY KEY, tag TEXT NOT NULL);
             INSERT INTO events VALUES (1, 'a'), (2, 'b');",
        )
        .unwrap();
    hybrid.switch_table("tags").unwrap();
    hybrid
        .execute_sql("INSERT INTO tags VALUES (1, 'red'), (2, 'blue');")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid.switch_table("events").unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid
        .execute_sql("UPDATE events SET name = 'changed' WHERE id = 1;")
        .unwrap();

    let join_sql = "SELECT e.id, e.name, t.tag
                    FROM events AS OF 2 e
                    JOIN tags AS OF 2 t ON e.id = t.event_id
                    ORDER BY e.id;";
    let joined = hybrid
        .query_sql_with_consistency(join_sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(joined.path, ReadPath::Cold);
    assert_eq!(joined.reason, RouteReason::ColdHistory);
    assert_eq!(joined.snapshot_seq, 2);
    assert_eq!(
        joined.rows,
        vec![
            vec![Value::Int(1), Value::Text("a".into()), Value::Text("red".into())],
            vec![Value::Int(2), Value::Text("b".into()), Value::Text("blue".into())],
        ]
    );

    let cte_sql = "WITH recent AS (SELECT id, name FROM events FOR SYSTEM_TIME AS OF 2)
                   SELECT r.id, r.name, t.tag
                   FROM recent r JOIN tags AS OF 2 t ON r.id = t.event_id
                   ORDER BY r.id;";
    let cte = hybrid
        .query_sql_with_consistency(cte_sql, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(cte.path, ReadPath::Cold);
    assert_eq!(cte.reason, RouteReason::ColdHistory);
    assert_eq!(cte.rows, joined.rows);

    // Missing historical snapshots fall back to authoritative row history.
    let missing = "SELECT e.id, e.name, t.tag
                   FROM events AS OF 99 e
                   JOIN tags AS OF 99 t ON e.id = t.event_id
                   ORDER BY e.id;";
    assert!(matches!(
        hybrid.query_sql_with_consistency(missing, ReadConsistency::Cold),
        Err(HybridError::ColdMissing)
    ));
    let fallback = hybrid.query_sql(missing).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.reason, RouteReason::SqlIneligible);
    assert_eq!(
        fallback.rows,
        vec![
            vec![Value::Int(1), Value::Text("changed".into()), Value::Text("red".into())],
            vec![Value::Int(2), Value::Text("b".into()), Value::Text("blue".into())],
        ]
    );
}


#[test]
fn cold_version_stream_pads_older_snapshots_after_append_only_schema_evolution() {
    let env = sim_env(945);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10);",
        )
        .unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid
        .execute_sql("ALTER TABLE events ADD COLUMN note TEXT DEFAULT 'new';")
        .unwrap();
    hybrid
        .execute_sql("UPDATE events SET val = 11, note = 'custom' WHERE id = 1;")
        .unwrap();
    hybrid.refresh_cold().unwrap();

    let sql = "SELECT id, val, note FROM events FOR SYSTEM_TIME BETWEEN 1 AND 2
               ORDER BY id, val;";
    let cold = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold.path, ReadPath::Cold);
    assert_eq!(cold.reason, RouteReason::ColdHistory);
    assert_eq!(cold.rows, sql_rows(&mut hybrid, sql));
    assert_eq!(cold.rows.len(), 2);
    assert_eq!(cold.rows[0][2], Value::Null);
}
