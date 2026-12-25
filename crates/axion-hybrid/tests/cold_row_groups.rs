#![cfg(feature = "lakehouse")]

use axion_hal::{crc32c, Environment, FaultConfig, SimEnv, StorageFile};
use axion_hybrid::{
    AggFunc, AnalyticalQuery, ColdSnapshotRef, ColumnPredicate, FilterExpr, HybridError, HybridTable,
    ReadConsistency, ReadPath, RouteReason, SortKey,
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

fn cold_rows(hybrid: &mut HybridTable<SimEnv>, query: &AnalyticalQuery) -> Vec<Vec<Value>> {
    let cold = hybrid
        .analytical_scan(query, ReadConsistency::Cold)
        .expect("cold scan");
    let row = hybrid
        .analytical_scan(query, ReadConsistency::Row)
        .expect("row scan");
    assert_eq!(cold.path, ReadPath::Cold);
    assert_eq!(cold.rows, row.rows);
    cold.rows
}

#[test]
fn cold_row_group_pruning_and_late_materialization_counters() {
    let env = sim_env(921);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, val INT, note TEXT);")
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=2100)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int((id % 100) * 2),
                Value::Text(format!("note-{id:05}")),
            ]
        })
        .collect();
    hybrid.engine_mut().insert_rows("t", rows).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();
    assert_eq!(hybrid.cold_cache_stats().row_groups_pruned, 0);
    assert_eq!(hybrid.cold_cache_stats().row_groups_scanned, 0);

    // Filter matches only the last (partial) row group: earlier groups are pruned by persisted
    // row-group min/max stats and their projection columns are never decoded.
    let pruned = AnalyticalQuery {
        projection: Some(vec!["id".into(), "val".into(), "note".into()]),
        filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(2050)))),
        order_by: vec![SortKey::asc(0)],
        ..AnalyticalQuery::default()
    };
    let result = cold_rows(&mut hybrid, &pruned);
    assert_eq!(result.len(), 51);
    assert_eq!(result[0][0], Value::Int(2050));
    let stats = hybrid.cold_cache_stats();
    assert!(
        stats.row_groups_pruned >= 2,
        "expected at least two pruned row groups: {stats:?}"
    );
    assert_eq!(stats.row_groups_scanned, 1);
    assert_eq!(stats.columns_decoded, 3, "only kept group columns decode: {stats:?}");

    // A filter whose min/max intersects every group but matches no stored row: filter/pk columns
    // are decoded for evaluation, projection-only column `note` is skipped (late materialization).
    hybrid.clear_cold_cache();
    let decoded_before = hybrid.cold_cache_stats().columns_decoded;
    let scanned_before = hybrid.cold_cache_stats().row_groups_scanned;
    let pruned_before = hybrid.cold_cache_stats().row_groups_pruned;
    let no_match = AnalyticalQuery {
        projection: Some(vec!["id".into(), "val".into(), "note".into()]),
        filter: Some(FilterExpr::Pred(ColumnPredicate::Eq(1, Value::Int(101)))),
        ..AnalyticalQuery::default()
    };
    assert!(cold_rows(&mut hybrid, &no_match).is_empty());
    let stats = hybrid.cold_cache_stats();
    let scanned = stats.row_groups_scanned - scanned_before;
    assert_eq!(scanned, 3);
    assert_eq!(stats.row_groups_pruned, pruned_before);
    assert_eq!(
        stats.columns_decoded - decoded_before,
        scanned * 2,
        "late materialization should skip the projection-only note column: {stats:?}"
    );
}

#[test]
fn cold_row_group_parity_all_types_multi_group_and_mutations() {
    let env = sim_env(922);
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
    let mut rows = Vec::new();
    for id in 1..=2200i64 {
        rows.push(vec![
            Value::Int(id),
            if id % 17 == 0 {
                Value::Null
            } else {
                Value::Int((id % 73) - 36)
            },
            if id % 13 == 0 {
                Value::Null
            } else {
                Value::Float((id as f64) * 0.5)
            },
            Value::Bool(id % 2 == 0),
            Value::Text(format!("row-{}", id % 37)),
            Value::Blob(vec![(id % 251) as u8, 1, 2]),
            Value::Date((id % 300) as i32 - 150),
            Value::Timestamp(id * 1_000_000),
        ]);
    }
    hybrid.engine_mut().insert_rows("alltypes", rows).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();

    let queries = vec![
        AnalyticalQuery {
            projection: Some(vec!["id".into(), "i".into(), "f".into(), "t".into()]),
            filter: Some(FilterExpr::And(vec![
                FilterExpr::Pred(ColumnPredicate::Ge(1, Value::Int(20))),
                FilterExpr::Pred(ColumnPredicate::IsNotNull(2)),
                FilterExpr::Or(vec![
                    FilterExpr::Pred(ColumnPredicate::Eq(3, Value::Bool(true))),
                    FilterExpr::Pred(ColumnPredicate::Le(6, Value::Date(0))),
                ]),
            ])),
            order_by: vec![SortKey::asc(0)],
            limit: Some(50),
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
            projection: Some(vec!["id".into(), "t".into(), "bl".into(), "d".into()]),
            filter: Some(FilterExpr::Or(vec![
                FilterExpr::Pred(ColumnPredicate::IsNull(1)),
                FilterExpr::Pred(ColumnPredicate::IsNull(4)),
            ])),
            order_by: vec![SortKey::desc(0)],
            limit: Some(40),
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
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
            order_by: vec![SortKey::asc(0)],
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
            filter: Some(FilterExpr::And(vec![
                FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(1500))),
                FilterExpr::Pred(ColumnPredicate::Neq(4, Value::Text("row-3".into()))),
            ])),
            aggregates: vec![
                AggFunc::Count,
                AggFunc::Sum(1),
                AggFunc::Min(1),
                AggFunc::Max(1),
                AggFunc::Avg(1),
            ],
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
            projection: Some(vec!["id".into(), "i".into()]),
            filter: Some(FilterExpr::Pred(ColumnPredicate::IsNull(2))),
            order_by: vec![SortKey::asc(0)],
            ..AnalyticalQuery::default()
        },
    ];
    for query in &queries {
        cold_rows(&mut hybrid, query);
    }
    for sql in [
        "SELECT id, i, f, b, t, bl, d, ts FROM alltypes WHERE id >= 100 AND id <= 130 ORDER BY id;",
        "SELECT b, COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i) FROM alltypes GROUP BY b ORDER BY b;",
        "SELECT COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i) FROM alltypes;",
        "SELECT DISTINCT t FROM alltypes ORDER BY t LIMIT 5;",
    ] {
        cold_sql_rows(&mut hybrid, sql);
    }

    hybrid.cold_create_tag("v0").unwrap();
    // Multi-segment mutations (upsert + delete + append) with row groups still match the row oracle.
    hybrid
        .execute_sql("UPDATE alltypes SET i = 999, t = 'updated' WHERE id <= 1500;")
        .unwrap();
    hybrid
        .execute_sql("DELETE FROM alltypes WHERE id >= 2100;")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO alltypes VALUES (2300, 7, 1.5, true, 'new', NULL, NULL, NULL);")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    assert!(hybrid.cold_stats().last_segment_count >= 3);
    let mutate_queries = vec![
        AnalyticalQuery {
            projection: Some(vec!["id".into(), "i".into(), "t".into()]),
            filter: Some(FilterExpr::Pred(ColumnPredicate::Eq(1, Value::Int(999)))),
            order_by: vec![SortKey::asc(0)],
            limit: Some(20),
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
            projection: Some(vec!["id".into(), "i".into()]),
            filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(2000)))),
            order_by: vec![SortKey::asc(0)],
            ..AnalyticalQuery::default()
        },
        AnalyticalQuery {
            aggregates: vec![
                AggFunc::Count,
                AggFunc::Sum(1),
                AggFunc::Min(1),
                AggFunc::Max(1),
                AggFunc::Avg(1),
            ],
            ..AnalyticalQuery::default()
        },
    ];
    for query in &mutate_queries {
        cold_rows(&mut hybrid, query);
    }
    for sql in [
        "SELECT id, i, t FROM alltypes WHERE t = 'updated' ORDER BY id LIMIT 20;",
        "SELECT COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i) FROM alltypes;",
    ] {
        cold_sql_rows(&mut hybrid, sql);
    }
    let rg_pruned_before = hybrid.cold_cache_stats().row_groups_pruned;
    cold_rows(
        &mut hybrid,
        &AnalyticalQuery {
            projection: Some(vec!["id".into(), "i".into()]),
            filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(2000)))),
            order_by: vec![SortKey::asc(0)],
            ..AnalyticalQuery::default()
        },
    );
    assert!(
        hybrid.cold_cache_stats().row_groups_pruned > rg_pruned_before,
        "multi-segment scan should prune non-matching row groups in the base segment"
    );

    // Schema evolution adds a defaulted column to old multi-group segments.
    hybrid
        .execute_sql("ALTER TABLE alltypes ADD COLUMN extra TEXT DEFAULT 'd';")
        .unwrap();
    hybrid
        .execute_sql("UPDATE alltypes SET extra = 'x' WHERE id <= 5;")
        .unwrap();
    hybrid.refresh_cold().unwrap();
    for sql in [
        "SELECT id, extra FROM alltypes WHERE extra = 'd' ORDER BY id LIMIT 10;",
        "SELECT id, extra FROM alltypes WHERE extra = 'x' ORDER BY id;",
        "SELECT COUNT(*), MIN(extra), MAX(extra) FROM alltypes;",
    ] {
        cold_sql_rows(&mut hybrid, sql);
    }

    // Old tag time travel still reads the original multi-group segment.
    let tag_batch = hybrid
        .cold_scan_batch_at(
            &ColdSnapshotRef::tag("v0"),
            Some(&FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(2190)))),
            Some(&["id", "t"]),
        )
        .unwrap();
    assert_eq!(tag_batch.num_rows, 11);
}

fn v2_stats_offset(bytes: &[u8]) -> usize {
    let body = &bytes[..bytes.len() - 4];
    let mut pos = 0usize;
    pos += 4 + 1 + 8;
    let num_cols = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    for _ in 0..num_cols {
        let len = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4 + len + 1;
    }
    let num_groups = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    pos += num_groups * 8;
    pos += num_groups * num_cols * 16;
    pos
}

fn read_env_file(env: &mut SimEnv, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    file.read_exact_at(0, &mut buf).unwrap();
    buf
}

fn write_env_file(env: &mut SimEnv, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

fn re_crc_object(mut bytes: Vec<u8>) -> Vec<u8> {
    let body_len = bytes.len() - 4;
    let crc = crc32c(&bytes[8..body_len]);
    bytes[body_len..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

#[test]
fn cold_corrupt_persisted_segment_stats_fail_closed_and_rebuild() {
    let env = sim_env(923);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=1030)
        .map(|id| vec![Value::Int(id), Value::Int(id * 10)])
        .collect();
    hybrid.engine_mut().insert_rows("t", rows).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();
    let sql = "SELECT id, v FROM t WHERE v >= 0 ORDER BY id;";
    cold_sql_rows(&mut hybrid, sql);

    let prefix = format!(
        "db.hybridcold.{}/",
        "t".bytes().map(|b| format!("{b:02x}")).collect::<String>()
    );
    let warm = hybrid.refresh().unwrap().segments[0].file.clone();
    let mut env = hybrid.engine_mut().take_owned_env().unwrap();
    let cold_seg = env
        .list_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.contains("/data/") && p.ends_with(".seg"))
        .expect("cold segment");
    let mut bytes = read_env_file(&mut env, &cold_seg);
    let stats_off = 8 + v2_stats_offset(&bytes[8..]);
    // Column 1 (v), group 0: stats start at +44 (8 null_count + 18 min + 18 max for INT).
    // The encoded INT value payload starts 10 bytes into the optional mini-row.
    let min_payload = stats_off + 44 + 8 + 10;
    bytes[min_payload..min_payload + 8].copy_from_slice(&0u64.to_le_bytes());
    let bytes = re_crc_object(bytes);
    write_env_file(&mut env, &cold_seg, &bytes);
    env.remove_file(&warm).unwrap();
    hybrid.engine_mut().restore_owned_env(env);
    hybrid.clear_cold_cache();

    // Semantic validation passes (0 <= 10240) but decoded values disagree with persisted stats,
    // so reading fails closed instead of silently trusting the forged stat.
    let err = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap_err();
    assert!(matches!(err, HybridError::ColdCorrupt(_)), "{err}");
    let auto = hybrid.query_sql(sql).unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.reason, RouteReason::ColdCorrupt);
    assert_eq!(auto.rows, sql_rows(&mut hybrid, sql));

    // Semantically invalid persisted stats (null_count > row_count) also fail closed.
    hybrid.refresh_cold().unwrap();
    cold_sql_rows(&mut hybrid, sql);
    let mut env = hybrid.engine_mut().take_owned_env().unwrap();
    let cold_seg = env
        .list_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.contains("/data/") && p.ends_with(".seg"))
        .unwrap();
    let mut bytes = read_env_file(&mut env, &cold_seg);
    let stats_off = 8 + v2_stats_offset(&bytes[8..]);
    bytes[stats_off..stats_off + 8].copy_from_slice(&99_999u64.to_le_bytes());
    let bytes = re_crc_object(bytes);
    write_env_file(&mut env, &cold_seg, &bytes);
    hybrid.engine_mut().restore_owned_env(env);
    hybrid.clear_cold_cache();
    let err = hybrid
        .query_sql_with_consistency(sql, ReadConsistency::Cold)
        .unwrap_err();
    assert!(matches!(err, HybridError::ColdCorrupt(_)), "{err}");
    hybrid.refresh_cold().unwrap();
    assert!(hybrid.verify_cold().unwrap().matches);
    cold_sql_rows(&mut hybrid, sql);
}

#[test]
fn cold_persisted_stats_min_max_pushdown_without_column_decode() {
    let env = sim_env(924);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, val INT, note TEXT);")
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=2100)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int((id % 100) * 3 - 50),
                Value::Text(format!("n{id}")),
            ]
        })
        .collect();
    hybrid.engine_mut().insert_rows("t", rows).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();
    hybrid.clear_cold_cache();
    let query = AnalyticalQuery {
        aggregates: vec![AggFunc::Count, AggFunc::Min(1), AggFunc::Max(1)],
        ..AnalyticalQuery::default()
    };
    assert_eq!(
        cold_rows(&mut hybrid, &query),
        vec![vec![Value::Int(2100), Value::Int(-50), Value::Int(247)]]
    );
    let stats = hybrid.cold_cache_stats();
    assert_eq!(stats.columns_decoded, 0, "v2 persisted stats should serve min/max");
    assert_eq!(stats.entries, 1);
    assert!(stats.bytes > 0);
}
