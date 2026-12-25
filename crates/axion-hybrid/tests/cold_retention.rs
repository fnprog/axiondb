#![cfg(feature = "lakehouse")]

use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_hybrid::{
    ColdStaleReason, ColdStatus, HybridError, HybridTable, ReadConsistency, RetentionPolicy,
};
use axion_schema::Value;

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn sql_rows(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = hybrid.execute_sql(sql).expect("row sql");
    match &results[0] {
        axion_schema::QueryResult::Rows { rows, .. } => rows.clone(),
        _ => panic!("expected rows"),
    }
}

#[test]
fn cold_retention_dry_run_prune_preserves_active_refs_and_metrics() {
    let env = sim_env(951);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, NULL);")
        .unwrap();
    hybrid.refresh().unwrap();
    let c1 = hybrid.refresh_cold().unwrap();
    hybrid.cold_create_tag("v1").unwrap();
    let mut snapshots = vec![c1.snapshot_id];
    for step in 3..=6i64 {
        hybrid
            .execute_sql(&format!(
                "INSERT INTO t VALUES ({}, {}, 's{}');",
                step,
                step * 10,
                step
            ))
            .unwrap();
        hybrid.refresh().unwrap();
        let c = hybrid.refresh_cold().unwrap();
        if step == 3 {
            hybrid
                .cold_create_branch(
                    "dev",
                    &axion_hybrid::ColdSnapshotRef::snapshot(c.snapshot_id),
                )
                .unwrap();
        }
        snapshots.push(c.snapshot_id);
    }
    let (c1_id, c2_id, c3_id, c4_id, c5_id) = (
        snapshots[0],
        snapshots[1],
        snapshots[2],
        snapshots[3],
        snapshots[4],
    );
    let cold_manifest = hybrid.cold_manifest().unwrap().clone();
    assert_eq!(cold_manifest.format_version, 2);
    assert_eq!(cold_manifest.snapshot_id, c5_id);
    assert!(!cold_manifest.segments.is_empty());
    assert!(cold_manifest.segments.iter().any(|s| s.stats.is_some()));
    let roundtrip = axion_hybrid::ColdManifest::decode(&cold_manifest.encode()).unwrap();
    assert_eq!(roundtrip, cold_manifest);
    assert!(
        hybrid.cold_status().unwrap()
            == ColdStatus::Fresh {
                snapshot_id: c5_id,
                history_seq: cold_manifest.history_seq,
                row_count: 6,
            }
    );
    assert!(hybrid.verify_cold().unwrap().matches);

    let tag_rows = hybrid
        .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::tag("v1"))
        .unwrap()
        .rows;
    let branch_rows = hybrid
        .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::branch("dev"))
        .unwrap()
        .rows;
    let main_rows = hybrid
        .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::main())
        .unwrap()
        .rows;

    let policy = RetentionPolicy::keep_last(1);
    let plan = hybrid.prune_cold_dry_run(&policy).unwrap();
    assert!(
        plan.protected_snapshots.contains(&c5_id),
        "active sidecar snapshot"
    );
    assert!(plan.protected_snapshots.contains(&c1_id), "tag target");
    assert!(plan.protected_snapshots.contains(&c2_id), "branch head");
    assert!(plan.delete_snapshots.contains(&c3_id));
    assert!(plan.delete_snapshots.contains(&c4_id));
    assert!(!plan.delete_snapshots.contains(&c5_id));
    assert!(!plan.delete_snapshots.contains(&c1_id));
    assert!(!plan.delete_snapshots.contains(&c2_id));
    assert_eq!(hybrid.cold_stats().retention_plans, 1);
    assert_eq!(hybrid.cold_stats().prunes, 0);
    // Dry run did not remove objects or invalidate cold reads.
    assert!(
        hybrid.cold_status().unwrap()
            == ColdStatus::Fresh {
                snapshot_id: c5_id,
                history_seq: cold_manifest.history_seq,
                row_count: 6,
            }
    );
    assert_eq!(
        hybrid
            .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::main())
            .unwrap()
            .rows,
        main_rows
    );

    let report = hybrid.prune_cold(&policy).unwrap();
    assert!(report.applied);
    assert!(report.deleted_snapshots >= 2);
    assert!(report.plan.delete_snapshots.contains(&c4_id));
    let stats = hybrid.cold_stats();
    assert_eq!(stats.prunes, 1);
    assert_eq!(stats.pruned_snapshots, report.deleted_snapshots as u64);
    assert_eq!(stats.pruned_segments, report.deleted_segments as u64);
    assert_eq!(stats.reclaimed_bytes, report.bytes_reclaimed);
    assert!(report.bytes_reclaimed > 0);

    // Active snapshot, tag, and branch keep working after GC; cold read matches row oracle.
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Fresh { snapshot_id, .. } if snapshot_id == c5_id
    ));
    assert!(hybrid.verify_cold().unwrap().matches);
    assert_eq!(
        hybrid
            .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::main())
            .unwrap()
            .rows,
        main_rows
    );
    assert_eq!(
        hybrid
            .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::tag("v1"))
            .unwrap()
            .rows,
        tag_rows
    );
    assert_eq!(
        hybrid
            .cold_scan_rows_at(&axion_hybrid::ColdSnapshotRef::branch("dev"))
            .unwrap()
            .rows,
        branch_rows
    );
    let sql = "SELECT id, v, note FROM t WHERE v >= 20 ORDER BY id;";
    let cold = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold.rows, sql_rows(&mut hybrid, sql));
    // Second prune plan is empty once retention boundary is applied.
    let plan2 = hybrid.prune_cold_dry_run(&policy).unwrap();
    assert!(plan2.is_empty(), "{plan2:?}");

    // Corrupt the lakehouse head manifest: retention fails closed and deletes nothing.
    let prefix = format!(
        "db.hybridcold.{}/tables/cold/",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let mut env = hybrid.engine_mut().take_owned_env().unwrap();
    let head_key = format!("{prefix}manifests/{c5_id:020}.mf");
    env.corrupt_byte(&head_key, 12).unwrap();
    let files_before: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|p| p.starts_with(&prefix))
        .collect();
    hybrid.engine_mut().restore_owned_env(env);

    let err = hybrid.prune_cold(&policy).unwrap_err();
    assert!(matches!(err, HybridError::ColdCorrupt(_)), "{err}");
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::Corrupt(_))
    ));
    let env = hybrid.engine_mut().take_owned_env().unwrap();
    let files_after: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|p| p.starts_with(&prefix))
        .collect();
    assert_eq!(files_before, files_after);
}

#[test]
fn cold_sidecar_segment_summary_mismatch_fails_closed() {
    let env = sim_env(952);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=1030i64)
        .map(|id| vec![Value::Int(id), Value::Int(id * 10)])
        .collect();
    hybrid.engine_mut().insert_rows("t", rows).unwrap();
    hybrid.refresh().unwrap();
    let cold = hybrid.refresh_cold().unwrap();
    assert!(hybrid.verify_cold().unwrap().matches);
    let mut tampered = hybrid.cold_manifest().unwrap().clone();
    let first = tampered.segments[0]
        .stats
        .as_mut()
        .unwrap()
        .row_groups
        .as_mut()
        .unwrap()[0]
        .columns[0]
        .max
        .as_mut()
        .unwrap();
    *first = Value::Int(100);
    let path = format!(
        "db.hybridcold.{}.manifest",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let encoded = tampered.encode();
    let mut env = hybrid.into_engine().into_env().unwrap();
    let mut f = axion_hal::Environment::open_file(&mut env, &path).unwrap();
    axion_hal::StorageFile::set_len(&mut f, 0).unwrap();
    axion_hal::StorageFile::write_all_at(&mut f, 0, &encoded).unwrap();
    axion_hal::StorageFile::sync_all(&mut f).unwrap();
    drop(f);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert_eq!(
        hybrid.cold_manifest().unwrap().snapshot_id,
        cold.snapshot_id
    );
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::Corrupt(_))
    ));
    // Explicit cold reads refuse the mismatched sidecar; Auto still serves rows.
    assert!(hybrid
        .query_sql_with_consistency("SELECT id, v FROM t ORDER BY id;", ReadConsistency::Cold)
        .is_err());
    let auto = hybrid
        .query_sql("SELECT id, v FROM t ORDER BY id;")
        .unwrap();
    assert_eq!(auto.rows.len(), 1030);
}
