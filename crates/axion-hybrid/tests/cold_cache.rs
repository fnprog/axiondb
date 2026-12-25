#![cfg(feature = "lakehouse")]

use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_hybrid::{
    AggFunc, AnalyticalQuery, ColdCacheConfig, ColdSnapshotRef, ColdStaleReason, ColdStatus,
    ColumnPredicate, FilterExpr, HybridError, HybridTable, ReadConsistency, ReadPath, RouteReason,
    SortKey,
};
use axion_schema::{QueryResult, Value};

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn sql_rows(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = hybrid.execute_sql(sql).expect("row sql");
    match &results[0] {
        QueryResult::Rows { rows, .. } => rows.clone(),
        QueryResult::Command { .. } => panic!("expected rows"),
    }
}

fn cold_sql_rows(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let res = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .expect("cold sql");
    assert_eq!(res.path, ReadPath::Cold);
    assert_eq!(res.rows, sql_rows(hybrid, sql));
    res.rows
}

fn all_types_rows() -> Vec<Vec<Value>> {
    vec![
        vec![
            Value::Int(1),
            Value::Int(10),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("alpha".into()),
            Value::Blob(vec![1, 2, 3]),
            Value::Date(19_723),
            Value::Timestamp(1_704_067_200_000_000),
        ],
        vec![
            Value::Int(2),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        vec![
            Value::Int(3),
            Value::Int(-7),
            Value::Float(-0.0),
            Value::Bool(false),
            Value::Text(String::new()),
            Value::Blob(Vec::new()),
            Value::Date(0),
            Value::Timestamp(0),
        ],
        vec![
            Value::Int(4),
            Value::Int(0),
            Value::Float(2.25),
            Value::Bool(true),
            Value::Text("βeta".into()),
            Value::Blob(vec![0, 255]),
            Value::Date(-1),
            Value::Timestamp(-5),
        ],
        vec![
            Value::Int(5),
            Value::Int(42),
            Value::Float(99.5),
            Value::Bool(false),
            Value::Text("zeta".into()),
            Value::Blob(vec![9]),
            Value::Date(20_000),
            Value::Timestamp(1_704_067_300_000_000),
        ],
    ]
}

fn open_all_types(seed: u64) -> HybridTable<SimEnv> {
    let env = sim_env(seed);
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
    hybrid
        .engine_mut()
        .insert_rows("alltypes", all_types_rows())
        .unwrap();
    hybrid.refresh().unwrap();
    hybrid
}

#[test]
fn cold_cache_projection_filter_aggregate_parity_all_types_nulls() {
    let mut hybrid = open_all_types(911);
    let cold_manifest = hybrid.refresh_cold().unwrap();
    assert_eq!(hybrid.cold_cache_stats().entries, 0);
    assert_eq!(hybrid.cold_stats().refreshes, 1);
    assert_eq!(hybrid.cold_stats().last_snapshot_id, Some(cold_manifest.snapshot_id));
    assert!(hybrid.cold_stats().last_segment_bytes > 0);

    let filter = FilterExpr::And(vec![
        FilterExpr::Pred(ColumnPredicate::Ge(1, Value::Int(-7))),
        FilterExpr::Pred(ColumnPredicate::IsNotNull(4)),
        FilterExpr::Or(vec![
            FilterExpr::Pred(ColumnPredicate::Eq(3, Value::Bool(true))),
            FilterExpr::Pred(ColumnPredicate::Le(6, Value::Date(0))),
        ]),
    ]);
    let query = AnalyticalQuery {
        projection: Some(vec!["id".into(), "f".into(), "t".into(), "d".into()]),
        filter: Some(filter.clone()),
        order_by: vec![SortKey::asc(0)],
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
    let first = hybrid.cold_cache_stats();
    assert!(first.entries > 0 && first.bytes > 0);
    assert!(first.misses > 0);
    assert!(
        first.columns_decoded < 2 * 8,
        "projection pushdown should not decode every column: {first:?}"
    );

    let hits_before = first.hits;
    let decoded_before = first.columns_decoded;
    let cold2 = hybrid
        .analytical_scan(&query, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold2.rows, row.rows);
    let second = hybrid.cold_cache_stats();
    assert!(second.hits > hits_before);
    assert_eq!(second.columns_decoded, decoded_before);

    let grouped = AnalyticalQuery {
        group_by: vec![3],
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Avg(1),
            AggFunc::Min(2),
            AggFunc::Max(5),
            AggFunc::Avg(2),
        ],
        having: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(0)))),
        order_by: vec![SortKey::asc(0)],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&grouped, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&grouped, ReadConsistency::Row)
            .unwrap()
            .rows
    );

    let filtered_agg = AnalyticalQuery {
        filter: Some(FilterExpr::Pred(ColumnPredicate::Neq(4, Value::Text("alpha".into())))),
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Avg(1),
        ],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&filtered_agg, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&filtered_agg, ReadConsistency::Row)
            .unwrap()
            .rows
    );

    for sql in [
        "SELECT id, i, f, b, t, bl, d, ts FROM alltypes ORDER BY id;",
        "SELECT id, t, bl, d, ts FROM alltypes WHERE t IS NULL OR id = 3 ORDER BY id;",
        "SELECT b, COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i), MIN(f), MAX(f), AVG(f) FROM alltypes GROUP BY b ORDER BY b;",
        "SELECT COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i) FROM alltypes;",
        "SELECT DISTINCT b FROM alltypes ORDER BY b LIMIT 2 OFFSET 0;",
        "SELECT id, i FROM alltypes WHERE d >= DATE '1970-01-01' ORDER BY i DESC LIMIT 3;",
    ] {
        cold_sql_rows(&mut hybrid, sql);
    }

    let blob_query = AnalyticalQuery {
        projection: Some(vec!["id".into(), "bl".into()]),
        filter: Some(FilterExpr::Pred(ColumnPredicate::Eq(
            5,
            Value::Blob(vec![0, 255]),
        ))),
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&blob_query, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&blob_query, ReadConsistency::Row)
            .unwrap()
            .rows
    );

    let batch = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::main(),
            Some(&filter),
            Some(&["t", "id"]),
        )
        .unwrap();
    assert_eq!(batch.schema.len(), 2);
    assert_eq!(batch.schema[0].0, "t");
    assert_eq!(batch.schema[1].0, "id");
    let expected = hybrid
        .analytical_scan(&query, ReadConsistency::Row)
        .unwrap()
        .rows;
    let batch_rows = axion_lakehouse::rows_from_batch(&batch);
    assert_eq!(batch_rows.len(), expected.len());
    for (b, e) in batch_rows.iter().zip(&expected) {
        assert_eq!(&b[0], &e[2]);
        assert_eq!(&b[1], &e[0]);
    }
}

#[test]
fn cold_aggregate_pushdown_count_min_max_sum_avg_parity() {
    let mut hybrid = open_all_types(912);
    hybrid.refresh_cold().unwrap();
    hybrid.clear_cold_cache();

    let count_query = AnalyticalQuery {
        aggregates: vec![AggFunc::Count],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&count_query, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&count_query, ReadConsistency::Row)
            .unwrap()
            .rows
    );
    assert_eq!(hybrid.cold_cache_stats().columns_decoded, 0);

    let full = AnalyticalQuery {
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Avg(1),
            AggFunc::Min(2),
            AggFunc::Max(2),
            AggFunc::Avg(2),
            AggFunc::Min(4),
            AggFunc::Max(4),
        ],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&full, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&full, ReadConsistency::Row)
            .unwrap()
            .rows
    );
    assert!(hybrid.cold_cache_stats().columns_decoded > 0);

    let filtered = AnalyticalQuery {
        filter: Some(FilterExpr::Pred(ColumnPredicate::Lt(1, Value::Int(42)))),
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Avg(1),
        ],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        hybrid
            .analytical_scan(&filtered, ReadConsistency::Cold)
            .unwrap()
            .rows,
        hybrid
            .analytical_scan(&filtered, ReadConsistency::Row)
            .unwrap()
            .rows
    );

    let env = sim_env(913);
    let mut empty = HybridTable::open(env, "db", "empty").unwrap();
    empty
        .execute_sql("CREATE TABLE empty (id INT PRIMARY KEY, v INT, s TEXT);")
        .unwrap();
    empty.refresh().unwrap();
    empty.refresh_cold().unwrap();
    let empty_query = AnalyticalQuery {
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Avg(1),
        ],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        empty
            .analytical_scan(&empty_query, ReadConsistency::Cold)
            .unwrap()
            .rows,
        empty
            .analytical_scan(&empty_query, ReadConsistency::Row)
            .unwrap()
            .rows
    );
}

#[test]
fn cold_cache_invalidation_eviction_tamper_and_stale_fallback() {
    let env = sim_env(914);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    let initial: Vec<Vec<Value>> = (1..=20)
        .map(|id| vec![Value::Int(id), Value::Int(id * 10)])
        .collect();
    hybrid.engine_mut().insert_rows("t", initial).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();

    let sql = "SELECT id, v FROM t WHERE v >= 100 ORDER BY id;";
    cold_sql_rows(&mut hybrid, sql);
    let warm = hybrid.cold_cache_stats();
    assert!(warm.entries > 0 && warm.bytes > 0);
    assert!(hybrid.cold_cache_config().max_entries > 0);

    let hits_before = warm.hits;
    hybrid.refresh_cold().unwrap();
    let after_refresh = hybrid.cold_cache_stats();
    assert_eq!(after_refresh.entries, 0);
    assert_eq!(after_refresh.bytes, 0);
    assert_eq!(after_refresh.hits, hits_before);
    assert_eq!(hybrid.cold_stats().refreshes, 2);
    assert_eq!(hybrid.cold_stats().last_segment_count, 1);

    hybrid
        .engine_mut()
        .insert_rows(
            "t",
            (21..=40)
                .map(|id| vec![Value::Int(id), Value::Int(id * 10)])
                .collect(),
        )
        .unwrap();
    hybrid.refresh_cold().unwrap();
    assert_eq!(hybrid.cold_stats().last_segment_count, 2);

    hybrid.set_cold_cache_config(ColdCacheConfig::new(1_000_000, 1));
    cold_sql_rows(&mut hybrid, sql);
    let bounded = hybrid.cold_cache_stats();
    assert_eq!(bounded.max_entries, 1);
    assert!(bounded.entries <= 1);
    assert!(bounded.evictions > 0);
    cold_sql_rows(&mut hybrid, "SELECT id, v FROM t WHERE v < 100 ORDER BY id;");
    assert!(hybrid.cold_cache_stats().entries <= 1);

    hybrid.set_cold_cache_config(ColdCacheConfig::new(1, 8));
    cold_sql_rows(&mut hybrid, sql);
    let tiny = hybrid.cold_cache_stats();
    assert_eq!(tiny.max_bytes, 1);
    assert_eq!(tiny.bytes, 0);
    assert_eq!(tiny.entries, 0);
    hybrid.set_cold_cache_config(ColdCacheConfig::default());

    hybrid.clear_cold_cache();
    cold_sql_rows(&mut hybrid, sql);
    let cached_before_tamper = hybrid.cold_cache_stats().entries;
    assert!(cached_before_tamper > 0);
    let prefix = format!(
        "db.hybridcold.{}/",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let mut env = hybrid.engine_mut().take_owned_env().unwrap();
    let cold_seg = env
        .list_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.contains("/data/") && p.ends_with(".seg"))
        .expect("cold segment");
    env.corrupt_byte(&cold_seg, 20).unwrap();
    let warm_file = hybrid.manifest().unwrap().segments[0].file.clone();
    env.remove_file(&warm_file).unwrap();
    hybrid.engine_mut().restore_owned_env(env);
    let err = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap_err();
    assert!(matches!(err, HybridError::ColdCorrupt(_)), "{err}");
    assert!(hybrid.cold_cache_stats().entries < cached_before_tamper);
    let auto = hybrid.query_sql(sql).unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.reason, RouteReason::ColdCorrupt);
    assert_eq!(auto.rows, sql_rows(&mut hybrid, sql));

    let rebuilds_before = hybrid.cold_stats().rebuilds;
    hybrid.refresh_cold().unwrap();
    assert!(hybrid.cold_stats().rebuilds > rebuilds_before);
    assert!(hybrid.verify_cold().unwrap().matches);
    cold_sql_rows(&mut hybrid, sql);

    hybrid
        .execute_sql("UPDATE t SET v = 999 WHERE id = 1;")
        .unwrap();
    let stale_before = hybrid.cold_stats().stale_detections;
    assert!(matches!(
        hybrid.cold_status().unwrap(),
        ColdStatus::Stale(ColdStaleReason::HistorySeq { .. })
    ));
    assert!(hybrid.cold_stats().stale_detections > stale_before);
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::ColdStale(_)
    ));
    let fallback = hybrid.query_sql(sql).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.rows, sql_rows(&mut hybrid, sql));

    hybrid.refresh_cold().unwrap();
    cold_sql_rows(&mut hybrid, sql);
    assert!(hybrid.cold_cache_stats().entries > 0);
    hybrid.rebuild_cold().unwrap();
    assert_eq!(hybrid.cold_cache_stats().entries, 0);
    assert!(hybrid.cold_stats().rebuilds >= 1);
    cold_sql_rows(&mut hybrid, sql);
    hybrid.compact_cold().unwrap();
    assert_eq!(hybrid.cold_cache_stats().entries, 0);
    assert_eq!(hybrid.cold_stats().compactions, 1);
}

#[test]
fn cold_cache_branch_tag_isolation_and_shadowing_pruning() {
    let env = sim_env(915);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT);")
        .unwrap();
    let first: Vec<Vec<Value>> = (1..=30)
        .map(|id| vec![Value::Int(id), Value::Int(id - 1), Value::Text(format!("a{id}"))])
        .collect();
    hybrid.engine_mut().insert_rows("t", first).unwrap();
    hybrid.refresh().unwrap();
    let c1 = hybrid.refresh_cold().unwrap();
    hybrid.cold_create_tag("v1").unwrap();
    assert_eq!(hybrid.cold_cache_stats().entries, 0);

    let tag_query = FilterExpr::Pred(ColumnPredicate::Ge(1, Value::Int(20)));
    let tag_batch = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::tag("v1"),
            Some(&tag_query),
            Some(&["id", "v"]),
        )
        .unwrap();
    assert_eq!(tag_batch.num_rows, 10);
    assert!(hybrid.cold_cache_stats().entries > 0);
    hybrid
        .cold_create_branch("frozen", &ColdSnapshotRef::tag("v1"))
        .unwrap();
    assert_eq!(hybrid.cold_cache_stats().entries, 0);

    let second: Vec<Vec<Value>> = (31..=60)
        .map(|id| vec![Value::Int(id), Value::Int(100 + id), Value::Text(format!("b{id}"))])
        .collect();
    hybrid.engine_mut().insert_rows("t", second).unwrap();
    hybrid.refresh_cold().unwrap();
    assert_eq!(hybrid.cold_stats().last_segment_count, 2);

    cold_sql_rows(&mut hybrid, "SELECT id, v FROM t ORDER BY id;");
    let pruned_before = hybrid.cold_cache_stats().segments_pruned;
    cold_sql_rows(
        &mut hybrid,
        "SELECT id, v FROM t WHERE v >= 100 ORDER BY id;",
    );
    assert!(hybrid.cold_cache_stats().segments_pruned >= pruned_before + 1);
    let pruned_before = hybrid.cold_cache_stats().segments_pruned;
    cold_sql_rows(&mut hybrid, "SELECT id, v FROM t WHERE v < 0;");
    assert!(hybrid.cold_cache_stats().segments_pruned >= pruned_before + 2);

    let tag_batch = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::tag("v1"),
            Some(&tag_query),
            Some(&["id", "v"]),
        )
        .unwrap();
    assert_eq!(tag_batch.num_rows, 10);
    let tag_rows = axion_lakehouse::rows_from_batch(&tag_batch);
    assert_eq!(tag_rows[0][0], Value::Int(21));
    let branch_batch = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::branch("frozen"),
            Some(&tag_query),
            Some(&["id", "v"]),
        )
        .unwrap();
    assert_eq!(axion_lakehouse::rows_from_batch(&branch_batch), tag_rows);
    let main_tag_check = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::main(),
            Some(&FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(1)))),
            Some(&["id", "v"]),
        )
        .unwrap();
    assert_eq!(
        axion_lakehouse::rows_from_batch(&main_tag_check),
        vec![vec![Value::Int(1), Value::Int(0)]]
    );

    hybrid
        .execute_sql("UPDATE t SET v = 500 WHERE id = 1;")
        .unwrap();
    hybrid.execute_sql("DELETE FROM t WHERE id = 2;").unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (61, 500, 'new');")
        .unwrap();
    let c2 = hybrid.refresh_cold().unwrap();
    assert!(c2.snapshot_id > c1.snapshot_id);
    for sql in [
        "SELECT id, v FROM t WHERE v = 0 ORDER BY id;",
        "SELECT id, v FROM t WHERE v = 500 ORDER BY id;",
        "SELECT id, v FROM t WHERE id = 2;",
        "SELECT COUNT(*), MIN(v), MAX(v), SUM(v), AVG(v) FROM t;",
    ] {
        cold_sql_rows(&mut hybrid, sql);
    }
    let old = hybrid
        .cold_scan_rows_at(&ColdSnapshotRef::tag("v1"))
        .unwrap();
    assert_eq!(old.rows.len(), 30);
    assert_eq!(old.rows[0][1], Value::Int(0));
    assert_eq!(old.rows[1][1], Value::Int(1));
}
