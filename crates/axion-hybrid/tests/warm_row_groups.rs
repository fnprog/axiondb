use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_hybrid::{
    AnalyticalQuery, ColumnPredicate, FilterExpr, HybridError, HybridTable, ProjectionStatus,
    ReadConsistency, ReadPath, SortKey,
};
use axion_schema::Value;

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn extract_env(hybrid: HybridTable<SimEnv>) -> SimEnv {
    hybrid.into_engine().into_env().expect("owned env")
}

fn write_file(env: &mut SimEnv, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

fn all_types_rows(n: usize) -> Vec<Vec<Value>> {
    (1..=n as i64)
        .map(|id| {
            vec![
                Value::Int(id),
                if id % 17 == 0 {
                    Value::Null
                } else {
                    Value::Int((id % 73) - 36)
                },
                if id % 13 == 0 {
                    Value::Null
                } else {
                    Value::Float(id as f64 * 0.5)
                },
                if id % 5 == 0 {
                    Value::Null
                } else {
                    Value::Bool(id % 2 == 0)
                },
                if id % 11 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("row-{}", id % 37))
                },
                if id % 7 == 0 {
                    Value::Null
                } else {
                    Value::Blob(vec![(id % 251) as u8, 0, 1])
                },
                if id % 19 == 0 {
                    Value::Null
                } else {
                    Value::Date(id as i32 - 500)
                },
                if id % 23 == 0 {
                    Value::Null
                } else {
                    Value::Timestamp(id * 1_000_000 - 9_000)
                },
            ]
        })
        .collect()
}

#[test]
fn warm_row_group_pruning_late_materialization_and_all_types_parity() {
    let env = sim_env(941);
    let mut hybrid = HybridTable::open(env, "db", "alltypes").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE alltypes (
                id INT PRIMARY KEY,
                i INT,
                f FLOAT,
                b BOOL,
                t TEXT,
                bl BLOB,
                d DATE,
                ts TIMESTAMP
            );",
        )
        .unwrap();
    let rows = all_types_rows(2050);
    hybrid
        .engine_mut()
        .insert_rows("alltypes", rows.clone())
        .unwrap();
    let manifest = hybrid.refresh().unwrap();
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(manifest.segments[0].row_groups.len(), 3);
    assert_eq!(manifest.segments[0].row_groups[0].row_count, 1024);
    assert_eq!(manifest.segments[0].row_groups[2].row_count, 2);
    let roundtrip = axion_hybrid::ProjectionManifest::decode(&manifest.encode()).unwrap();
    assert_eq!(roundtrip, manifest);
    assert!(hybrid.verify_projection().unwrap().matches);

    // Filter on id matching only the last partial row group prunes earlier groups without
    // decoding their projection columns.
    let before = hybrid.stats().unwrap();
    assert_eq!(before.warm_row_groups_pruned, 0);
    let query = AnalyticalQuery {
        projection: Some(vec![
            "id".into(),
            "i".into(),
            "f".into(),
            "b".into(),
            "t".into(),
            "bl".into(),
            "d".into(),
            "ts".into(),
        ]),
        filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(2049)))),
        order_by: vec![SortKey::asc(0)],
        ..AnalyticalQuery::default()
    };
    let col = hybrid
        .analytical_scan(&query, ReadConsistency::Columnar)
        .unwrap();
    let row = hybrid
        .analytical_scan(&query, ReadConsistency::Row)
        .unwrap();
    assert_eq!(col.path, ReadPath::Columnar);
    assert_eq!(col.rows, row.rows);
    assert_eq!(col.rows.len(), 2);
    let after = hybrid.stats().unwrap();
    assert!(
        after.warm_row_groups_pruned - before.warm_row_groups_pruned >= 2,
        "before={before:?} after={after:?}"
    );
    assert_eq!(
        after.warm_row_groups_scanned - before.warm_row_groups_scanned,
        1
    );
    assert_eq!(after.warm_columns_decoded - before.warm_columns_decoded, 8);
    assert_eq!(after.warm_segments_pruned, before.warm_segments_pruned);

    // All-types parity across filters/NULLs/projections/filters/order.
    let filters = vec![
        FilterExpr::And(vec![
            FilterExpr::Pred(ColumnPredicate::Ge(1, Value::Int(-10))),
            FilterExpr::Pred(ColumnPredicate::IsNotNull(4)),
            FilterExpr::Or(vec![
                FilterExpr::Pred(ColumnPredicate::Eq(3, Value::Bool(true))),
                FilterExpr::Pred(ColumnPredicate::Le(6, Value::Date(1200))),
            ]),
        ]),
        FilterExpr::Pred(ColumnPredicate::IsNull(5)),
        FilterExpr::Pred(ColumnPredicate::Neq(7, Value::Timestamp(0))),
    ];
    for filter in filters {
        let q = AnalyticalQuery {
            projection: Some(vec!["id".into(), "t".into(), "d".into(), "ts".into()]),
            filter: Some(filter),
            order_by: vec![SortKey::desc(0)],
            limit: Some(80),
            ..AnalyticalQuery::default()
        };
        assert!(hybrid.verify_query_oracle(&q).unwrap());
    }

    // Late materialization: every group's persisted v stats include [0, 99], so the filter
    // `v = 50` cannot be pruned, yet no row matches; projection-only id/note stay undecoded.
    let env = extract_env(hybrid);
    let mut lm = HybridTable::open(env, "db", "lm").unwrap();
    lm.execute_sql("CREATE TABLE lm (id INT PRIMARY KEY, v INT, note TEXT);")
        .unwrap();
    let lm_rows: Vec<Vec<Value>> = (1..=2050i64)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int(if id % 2 == 0 { 0 } else { 99 }),
                Value::Text(format!("note-{id}")),
            ]
        })
        .collect();
    lm.engine_mut().insert_rows("lm", lm_rows).unwrap();
    lm.refresh().unwrap();
    let no_match = FilterExpr::Pred(ColumnPredicate::Eq(1, Value::Int(50)));
    let before = lm.stats().unwrap();
    let scan = lm
        .scan_batches(
            Some(&["id", "note"]),
            Some(&no_match),
            ReadConsistency::Columnar,
        )
        .unwrap();
    assert_eq!(scan.batch.num_rows, 0);
    let after = lm.stats().unwrap();
    assert_eq!(
        after.warm_row_groups_scanned - before.warm_row_groups_scanned,
        3
    );
    assert_eq!(after.warm_row_groups_pruned, before.warm_row_groups_pruned);
    assert_eq!(
        after.warm_columns_decoded - before.warm_columns_decoded,
        3,
        "only the staged filter column should decode once per group"
    );
    let q = AnalyticalQuery {
        projection: Some(vec!["id".into(), "note".into()]),
        filter: Some(no_match),
        order_by: vec![SortKey::asc(0)],
        ..AnalyticalQuery::default()
    };
    assert!(lm.verify_query_oracle(&q).unwrap());
}

#[test]
fn warm_manifest_stats_tamper_mismatch_fails_closed_and_repairs() {
    let env = sim_env(942);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=1030i64)
        .map(|id| vec![Value::Int(id), Value::Int(id * 10)])
        .collect();
    hybrid.engine_mut().insert_rows("t", rows).unwrap();
    let manifest = hybrid.refresh().unwrap();
    assert_eq!(manifest.segments[0].row_groups.len(), 2);
    let manifest_path = format!(
        "db.hybrid.{}.manifest",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );

    // Valid-CRC manifest with semantically valid but segment-inconsistent row-group stats:
    // manifest stats decode, then segment open rejects the mismatch fail-closed.
    let mut tampered = manifest.clone();
    assert_eq!(
        tampered.segments[0].row_groups[0].zone_maps[0].min,
        Some(Value::Int(1))
    );
    tampered.segments[0].row_groups[0].zone_maps[0].min = Some(Value::Int(2));
    let mut env = extract_env(hybrid);
    write_file(&mut env, &manifest_path, &tampered.encode());
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        ProjectionStatus::Fresh { .. }
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::CorruptProjection(_)
    ));
    assert!(matches!(
        hybrid.verify_projection().unwrap_err(),
        HybridError::CorruptProjection(_)
    ));
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);

    // Semantically invalid manifest stats (null_count > row_count) fail manifest decode and
    // Auto falls back to rows; refresh repairs.
    let manifest = hybrid.manifest().unwrap().clone();
    let mut invalid = manifest.clone();
    invalid.segments[0].row_groups[0].zone_maps[0].null_count = 99_999;
    let mut env = extract_env(hybrid);
    write_file(&mut env, &manifest_path, &invalid.encode());
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(hybrid.manifest().is_none());
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        ProjectionStatus::Stale(axion_hybrid::StaleReason::ManifestCorrupt(_))
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows.len(), 1030);
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
}
