use std::cell::RefCell;
use std::rc::Rc;

use axion_columnar::ColumnBatch;
use axion_hal::{
    Environment, FaultConfig, IoError, IoResult, Network, Scheduler, SimEnv, StorageFile,
    VirtualTimestamp,
};
use axion_hybrid::{
    AggFunc, AnalyticalQuery, ColumnPredicate, FilterExpr, HybridError, HybridTable,
    ReadConsistency, ReadPath, RefreshPolicy, RouteReason, SortKey, SqlPlan, StaleReason,
};
use axion_schema::{ColumnType, QueryResult, RowFilter, SchemaError, Value};

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn extract_env(hybrid: HybridTable<SimEnv>) -> SimEnv {
    hybrid.into_engine().into_env().expect("owned env")
}

fn query_rows(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = hybrid.execute_sql(sql).expect("sql ok");
    let mut out = Vec::new();
    for result in results {
        if let QueryResult::Rows { rows, .. } = result {
            out.extend(rows);
        }
    }
    out
}

fn batch_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    let mut rows = Vec::with_capacity(batch.num_rows);
    for r in 0..batch.num_rows {
        let mut row = Vec::with_capacity(batch.columns.len());
        for c in 0..batch.columns.len() {
            row.push(batch.get_value(c, r));
        }
        rows.push(row);
    }
    rows
}

#[test]
fn all_types_nulls_refresh_reopen_and_verify() {
    let env = sim_env(42);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (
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
    let rows = vec![
        vec![
            Value::Int(1),
            Value::Int(10),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("alpha".to_string()),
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
            Value::Text("βeta".to_string()),
            Value::Blob(vec![0, 255]),
            Value::Date(-1),
            Value::Timestamp(-5),
        ],
    ];
    hybrid
        .engine_mut()
        .insert_rows("events", rows.clone())
        .unwrap();

    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Missing
    ));
    assert_eq!(hybrid.scan_rows().unwrap(), rows);
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows, rows);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::MissingProjection
    ));

    let manifest = hybrid.refresh().unwrap();
    assert_eq!(manifest.table, "events");
    assert_eq!(manifest.row_count, 4);
    assert_eq!(manifest.columns.len(), 8);
    assert_ne!(manifest.segments[0].crc, 0);
    assert_ne!(manifest.row_fingerprint, 0);
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh {
            history_seq: _,
            row_count: 4
        }
    ));

    let scan = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(scan.path, ReadPath::Columnar);
    assert_eq!(scan.rows, rows);
    assert_eq!(scan.columns.len(), 8);
    assert_eq!(scan.columns[5], ("bl".to_string(), ColumnType::Blob));

    let filtered = AnalyticalQuery {
        projection: Some(vec!["id".to_string(), "t".to_string(), "bl".to_string()]),
        filter: Some(FilterExpr::And(vec![
            FilterExpr::Pred(ColumnPredicate::IsNull(1)),
            FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(2))),
        ])),
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&filtered).unwrap());
    let filtered_col = hybrid
        .analytical_scan(&filtered, ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(
        filtered_col.rows,
        vec![vec![Value::Int(2), Value::Null, Value::Null]]
    );

    let batch = hybrid
        .scan_batches(
            Some(&["t", "d", "ts"]),
            Some(&FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(3)))),
            ReadConsistency::Columnar,
        )
        .unwrap();
    assert_eq!(batch.path, ReadPath::Columnar);
    assert_eq!(
        batch.batch.schema,
        vec![
            ("t".to_string(), ColumnType::Text),
            ("d".to_string(), ColumnType::Date),
            ("ts".to_string(), ColumnType::Timestamp),
        ]
    );
    assert_eq!(
        batch_rows(&batch.batch),
        vec![
            vec![
                Value::Text(String::new()),
                Value::Date(0),
                Value::Timestamp(0)
            ],
            vec![
                Value::Text("βeta".to_string()),
                Value::Date(-1),
                Value::Timestamp(-5)
            ],
        ]
    );
    // Aggregates over every supported column type agree with the row oracle.
    let all_type_aggs = AnalyticalQuery {
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Avg(1),
            AggFunc::Min(1),
            AggFunc::Max(1),
            AggFunc::Sum(2),
            AggFunc::Avg(2),
            AggFunc::Min(2),
            AggFunc::Max(2),
            AggFunc::Min(3),
            AggFunc::Max(3),
            AggFunc::Min(4),
            AggFunc::Max(4),
            AggFunc::Min(5),
            AggFunc::Max(5),
            AggFunc::Min(6),
            AggFunc::Max(6),
            AggFunc::Min(7),
            AggFunc::Max(7),
        ],
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&all_type_aggs).unwrap());
    // Count-only global aggregate loads zero value columns from the segment.
    let count_only = AnalyticalQuery {
        filter: Some(FilterExpr::Pred(ColumnPredicate::IsNotNull(4))),
        aggregates: vec![AggFunc::Count],
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&count_only).unwrap());
    let count_col = hybrid
        .analytical_scan(&count_only, ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(count_col.path, ReadPath::Columnar);
    assert_eq!(count_col.rows, vec![vec![Value::Int(3)]]);

    assert!(hybrid.verify_projection().unwrap().matches);

    // Reopen with the same Environment; the checksummed sidecar manifest stays fresh.
    let env = extract_env(hybrid);
    let mut reopened = HybridTable::open(env, "db", "events").unwrap();
    assert!(matches!(
        reopened.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { row_count: 4, .. }
    ));
    assert!(reopened.verify_projection().unwrap().matches);
    let res = reopened
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(res.path, ReadPath::Columnar);
    assert_eq!(res.rows, rows);
}

#[test]
fn transactions_rollback_commit_and_refresh() {
    let env = sim_env(7);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO items VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30);")
        .unwrap();
    hybrid.refresh().unwrap();
    let initial_seq = hybrid.manifest().unwrap().history_seq;

    // Refresh is rejected inside an explicit transaction.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid
        .execute_sql("INSERT INTO items VALUES (4, 2, 40);")
        .unwrap();
    assert!(matches!(
        hybrid.refresh().unwrap_err(),
        HybridError::TransactionActive
    ));
    let during_txn = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(during_txn.path, ReadPath::Row);
    assert_eq!(during_txn.rows.len(), 4);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::TransactionActive
    ));
    hybrid.execute_sql("ROLLBACK").unwrap();
    assert_eq!(hybrid.scan_rows().unwrap().len(), 3);
    // Rolled-back writes leave no visible change; history seq returns to the manifest value.
    assert_eq!(hybrid.manifest().unwrap().history_seq, initial_seq);
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));

    // Committed DML makes the projection stale; Auto falls back to rows, strict errors.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid
        .execute_sql("INSERT INTO items VALUES (4, 2, 40);")
        .unwrap();
    hybrid
        .execute_sql("UPDATE items SET val = 21 WHERE id = 2;")
        .unwrap();
    hybrid
        .execute_sql("DELETE FROM items WHERE id = 1;")
        .unwrap();
    hybrid.execute_sql("COMMIT").unwrap();
    let status = hybrid.projection_status().unwrap();
    assert!(matches!(
        status,
        axion_hybrid::ProjectionStatus::Stale(StaleReason::HistorySeq { .. })
    ));
    let row_oracle = hybrid.scan_rows().unwrap();
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows, row_oracle);
    let strict_err = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
        .unwrap_err();
    assert!(matches!(strict_err, HybridError::StaleProjection(_)));

    let manifest = hybrid.refresh().unwrap();
    assert!(manifest.history_seq > initial_seq);
    assert!(hybrid.verify_projection().unwrap().matches);
    let col = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(col.path, ReadPath::Columnar);
    assert_eq!(col.rows, row_oracle);
}

#[test]
fn auto_refresh_after_changes_and_interval() {
    let env = sim_env(11);
    let policy = RefreshPolicy {
        after_changes: Some(2),
        interval_ticks: None,
        ..RefreshPolicy::default()
    };
    let mut hybrid = HybridTable::open_with_policy(env, "db", "t", policy).unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);")
        .unwrap();
    hybrid.refresh().unwrap();

    hybrid
        .execute_sql("UPDATE t SET v = 11 WHERE id = 1;")
        .unwrap();
    let scan1 = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(scan1.path, ReadPath::Row);
    assert_eq!(scan1.rows[0][1], Value::Int(11));

    hybrid
        .execute_sql("UPDATE t SET v = 22 WHERE id = 2;")
        .unwrap();
    let scan2 = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(scan2.path, ReadPath::Columnar);
    assert_eq!(scan2.rows[0][1], Value::Int(11));
    assert_eq!(scan2.rows[1][1], Value::Int(22));
    assert!(hybrid.verify_projection().unwrap().matches);

    // clear first policy then test interval ticks
    hybrid.set_policy(RefreshPolicy {
        after_changes: None,
        interval_ticks: Some(50),
        ..RefreshPolicy::default()
    });
    hybrid
        .execute_sql("UPDATE t SET v = 33 WHERE id = 3;")
        .unwrap();
    let scan3 = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(scan3.path, ReadPath::Row);
    drop(hybrid);

    let env = sim_env(12);
    let policy = RefreshPolicy {
        after_changes: None,
        interval_ticks: Some(50),
        ..RefreshPolicy::default()
    };
    let mut hybrid = HybridTable::open_with_policy(env, "db", "t2", policy).unwrap();
    hybrid
        .execute_sql("CREATE TABLE t2 (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t2 VALUES (1, 1), (2, 2);")
        .unwrap();
    hybrid.refresh().unwrap();
    hybrid
        .execute_sql("UPDATE t2 SET v = 9 WHERE id = 1;")
        .unwrap();
    // Reopen is not needed for time; this test uses after_changes above for the Auto path and
    // verifies interval due via policy fields on a second table after extracting/advancing env.
    let engine = hybrid.into_engine();
    let mut env = engine.into_env().unwrap();
    env.advance_time(60);
    let mut hybrid = HybridTable::open_with_policy(
        env,
        "db",
        "t2",
        RefreshPolicy {
            after_changes: None,
            interval_ticks: Some(50),
            ..RefreshPolicy::default()
        },
    )
    .unwrap();
    let scan4 = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(scan4.path, ReadPath::Columnar);
    assert_eq!(scan4.rows[0], vec![Value::Int(1), Value::Int(9)]);
    assert!(hybrid.verify_projection().unwrap().matches);
}

#[test]
fn corrupt_stale_missing_fallback_and_repair() {
    let env = sim_env(23);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);")
        .unwrap();
    let manifest = hybrid.refresh().unwrap();
    let segment_path = manifest.segments[0].file.clone();
    let manifest_path = format!(
        "db.hybrid.{}.manifest",
        manifest
            .table
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );

    // 1) Corrupt segment bytes (same length) after reopen.
    let mut env = extract_env(hybrid);
    env.corrupt_byte(&segment_path, 12).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows.len(), 3);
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

    // 2) Delete the segment file: status is stale, Auto falls back, refresh repairs.
    let manifest = hybrid.manifest().unwrap().clone();
    let mut env = extract_env(hybrid);
    env.remove_file(&manifest.segments[0].file).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::SegmentMissing)
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::StaleProjection(_)
    ));
    hybrid.refresh().unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));

    // 3) Corrupt manifest bytes: open succeeds, Auto falls back, refresh repairs.
    let mut env = extract_env(hybrid);
    env.corrupt_byte(&manifest_path, 9).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(hybrid.manifest().is_none());
    assert!(
        hybrid.manifest_error().is_some() || {
            // if the flip landed in a field that still fails CRC it must be flagged
            false
        }
    );
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::ManifestCorrupt(_))
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert!(matches!(
        hybrid
            .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::ManifestCorrupt(_)
    ));
    // A corrupt manifest is self-healed by refresh (or by auto policy).
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
}

#[test]
fn atomic_refresh_preserves_old_manifest_on_rename_failure() {
    struct ToggleEnv {
        inner: SimEnv,
        fail_rename_suffix: Rc<RefCell<Option<String>>>,
    }
    impl Environment for ToggleEnv {
        type File = <SimEnv as Environment>::File;
        fn now(&self) -> VirtualTimestamp {
            self.inner.now()
        }
        fn advance_time(&mut self, ticks: u64) {
            self.inner.advance_time(ticks)
        }
        fn random_u64(&mut self) -> u64 {
            self.inner.random_u64()
        }
        fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
            self.inner.open_file(path)
        }
        fn file_exists(&self, path: &str) -> bool {
            self.inner.file_exists(path)
        }
        fn remove_file(&mut self, path: &str) -> IoResult<()> {
            self.inner.remove_file(path)
        }
        fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
            if let Some(suffix) = self.fail_rename_suffix.borrow().as_ref() {
                if to.ends_with(suffix) {
                    return Err(IoError::Interrupted);
                }
            }
            self.inner.rename_file(from, to)
        }
        fn list_files(&self) -> Vec<String> {
            self.inner.list_files()
        }
        fn scheduler(&mut self) -> &mut dyn Scheduler {
            self.inner.scheduler()
        }
        fn network(&mut self) -> &mut dyn Network {
            self.inner.network()
        }
    }

    let fail_suffix = Rc::new(RefCell::new(None));
    let env = ToggleEnv {
        inner: sim_env(31),
        fail_rename_suffix: Rc::clone(&fail_suffix),
    };
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20);")
        .unwrap();
    let initial = hybrid.refresh().unwrap();
    let initial_segment = initial.segments[0].file.clone();

    // Fail the manifest rename after the new segment was written.
    hybrid.execute_sql("INSERT INTO t VALUES (3, 30);").unwrap();
    *fail_suffix.borrow_mut() = Some(".manifest".to_string());
    assert!(hybrid.refresh().is_err());
    *fail_suffix.borrow_mut() = None;
    // Old manifest still points at old segment and is intact; projection is stale via seq.
    assert_eq!(hybrid.manifest().unwrap().segments[0].file, initial_segment);
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::HistorySeq { .. })
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows.len(), 3);
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
    // Old segment and orphan segments were cleaned up after the successful manifest swap.
    let env = hybrid.into_engine().into_env().unwrap();
    let files = env.list_files();
    assert!(files.iter().any(|p| p.ends_with(".manifest")));
    assert!(!files.iter().any(|p| p == &initial_segment));
    assert!(!files.iter().any(|p| p.ends_with(".tmp")));
}

#[test]
fn stale_tmp_and_orphan_cleanup_and_crash_reopen() {
    let env = sim_env(37);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 1), (2, 2);")
        .unwrap();
    let manifest = hybrid.refresh().unwrap();
    let manifest_path = format!(
        "db.hybrid.{}.manifest",
        "t".as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    let mut env = extract_env(hybrid);
    // Inject an incomplete manifest temp, stale segment temp, and an orphan segment.
    let mut f = env.open_file(&format!("{manifest_path}.tmp")).unwrap();
    f.write_all_at(0, b"partial").unwrap();
    let orphan = manifest.segments[0]
        .file
        .rsplit_once('.')
        .map(|(prefix, _)| format!("{prefix}.deadbeef00000000.axcol"))
        .unwrap();
    let mut f = env.open_file(&orphan).unwrap();
    f.write_all_at(0, b"garbage").unwrap();
    env.crash();
    let files = env.list_files();
    assert!(files.iter().any(|p| p == &manifest.segments[0].file));
    // Reopen cleans stale .tmp files and keeps a valid projection.
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));
    assert!(hybrid.verify_projection().unwrap().matches);
    // Crash after refresh keeps both manifest and synced segment durable.
    let mut env = extract_env(hybrid);
    env.crash();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));
    assert!(hybrid.verify_projection().unwrap().matches);
    let env = extract_env(hybrid);
    let files = env.list_files();
    assert!(!files.iter().any(|p| p.ends_with(".tmp")));
}

#[test]
fn analytical_oracle_matrix_filters_aggregates_topk_and_sql() {
    let env = sim_env(99);
    let mut hybrid = HybridTable::open(env, "db", "metrics").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE metrics (
                id INT PRIMARY KEY,
                grp INT,
                grp2 TEXT,
                val INT,
                score FLOAT,
                label TEXT,
                flag BOOL,
                day DATE
            );",
        )
        .unwrap();
    let mut rows = Vec::new();
    for i in 1..=40i64 {
        let grp = if i % 7 == 0 {
            Value::Null
        } else {
            Value::Int(i % 3)
        };
        let grp2 = if i % 11 == 0 {
            Value::Null
        } else {
            Value::Text(format!("g{}", i % 4))
        };
        let val = if i % 9 == 0 {
            Value::Null
        } else {
            Value::Int(i * 3 - 17)
        };
        let score = if i % 10 == 0 {
            Value::Null
        } else {
            Value::Float((i as f64 * 1.25) - 4.0)
        };
        let label = if i % 13 == 0 {
            Value::Null
        } else {
            Value::Text(format!("row-{:02}", i))
        };
        let flag = if i % 5 == 0 {
            Value::Null
        } else {
            Value::Bool(i % 2 == 0)
        };
        let day = if i % 17 == 0 {
            Value::Null
        } else {
            Value::Date(19_000 + i as i32)
        };
        rows.push(vec![Value::Int(i), grp, grp2, val, score, label, flag, day]);
    }
    hybrid
        .engine_mut()
        .insert_rows("metrics", rows.clone())
        .unwrap();
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);

    let id_col = 0usize;
    let grp_col = 1usize;
    let grp2_col = 2usize;
    let val_col = 3usize;
    let score_col = 4usize;
    let label_col = 5usize;
    let flag_col = 6usize;
    let day_col = 7usize;

    let queries: Vec<(&str, AnalyticalQuery)> = vec![
        (
            "filter_and_or_not",
            AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into(), "score".into()]),
                filter: Some(FilterExpr::And(vec![
                    FilterExpr::Pred(ColumnPredicate::Gt(val_col, Value::Int(0))),
                    FilterExpr::Or(vec![
                        FilterExpr::Pred(ColumnPredicate::Le(score_col, Value::Float(20.0))),
                        FilterExpr::Pred(ColumnPredicate::IsNull(flag_col)),
                    ]),
                    FilterExpr::Not(Box::new(FilterExpr::Pred(ColumnPredicate::Eq(
                        grp_col,
                        Value::Int(1),
                    )))),
                ])),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "null_filter",
            AnalyticalQuery {
                projection: Some(vec!["id".into(), "grp".into()]),
                filter: Some(FilterExpr::Pred(ColumnPredicate::IsNull(grp_col))),
                order_by: vec![SortKey::desc(id_col)],
                limit: Some(3),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "topk_desc_val",
            AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into(), "label".into()]),
                filter: Some(FilterExpr::Pred(ColumnPredicate::IsNotNull(val_col))),
                order_by: vec![SortKey::desc(1), SortKey::asc(0)],
                limit: Some(5),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "topk_asc_null_tie",
            AnalyticalQuery {
                projection: Some(vec!["id".into(), "grp".into(), "label".into()]),
                order_by: vec![SortKey::asc(1)],
                limit: Some(8),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "projection_all_order_limit",
            AnalyticalQuery {
                order_by: vec![SortKey::asc(3), SortKey::desc(0)],
                limit: Some(10),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "text_bool_date_filter",
            AnalyticalQuery {
                projection: Some(vec![
                    "id".into(),
                    "label".into(),
                    "flag".into(),
                    "day".into(),
                ]),
                filter: Some(FilterExpr::And(vec![
                    FilterExpr::Pred(ColumnPredicate::Neq(
                        label_col,
                        Value::Text("row-01".into()),
                    )),
                    FilterExpr::Pred(ColumnPredicate::Eq(flag_col, Value::Bool(true))),
                    FilterExpr::Pred(ColumnPredicate::Ge(day_col, Value::Date(19_005))),
                ])),
                order_by: vec![SortKey::desc(0)],
                ..AnalyticalQuery::default()
            },
        ),
        (
            "global_aggs",
            AnalyticalQuery {
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_col),
                    AggFunc::Min(val_col),
                    AggFunc::Max(val_col),
                    AggFunc::Avg(val_col),
                    AggFunc::Sum(score_col),
                    AggFunc::Avg(score_col),
                    AggFunc::Min(label_col),
                    AggFunc::Max(day_col),
                ],
                ..AnalyticalQuery::default()
            },
        ),
        (
            "filtered_global_aggs",
            AnalyticalQuery {
                filter: Some(FilterExpr::Pred(ColumnPredicate::Lt(
                    val_col,
                    Value::Int(-100),
                ))),
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_col),
                    AggFunc::Min(val_col),
                    AggFunc::Max(val_col),
                    AggFunc::Avg(val_col),
                ],
                ..AnalyticalQuery::default()
            },
        ),
        (
            "group_by_grp_aggs",
            AnalyticalQuery {
                group_by: vec![grp_col],
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_col),
                    AggFunc::Min(val_col),
                    AggFunc::Max(val_col),
                    AggFunc::Avg(score_col),
                ],
                order_by: vec![SortKey::asc(0)],
                ..AnalyticalQuery::default()
            },
        ),
        (
            "group_by_multi_topk",
            AnalyticalQuery {
                filter: Some(FilterExpr::Pred(ColumnPredicate::IsNotNull(val_col))),
                group_by: vec![grp_col, grp2_col],
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_col),
                    AggFunc::Max(score_col),
                ],
                order_by: vec![SortKey::desc(3), SortKey::asc(0), SortKey::asc(1)],
                limit: Some(7),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "distinct_offset_nonalias",
            AnalyticalQuery {
                projection: Some(vec!["grp".into(), "grp2".into(), "label".into()]),
                filter: Some(FilterExpr::Pred(ColumnPredicate::IsNotNull(label_col))),
                order_by: vec![SortKey::asc(0), SortKey::desc(2)],
                distinct: true,
                offset: 2,
                limit: Some(9),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "grouped_having_distinct_offset",
            AnalyticalQuery {
                group_by: vec![grp_col],
                aggregates: vec![AggFunc::Count, AggFunc::Sum(val_col), AggFunc::Avg(score_col)],
                having: Some(FilterExpr::And(vec![
                    FilterExpr::Pred(ColumnPredicate::Gt(1, Value::Int(1))),
                    FilterExpr::Pred(ColumnPredicate::IsNotNull(2)),
                ])),
                order_by: vec![SortKey::asc(0)],
                distinct: true,
                offset: 1,
                limit: Some(3),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "global_having_false_and_true",
            AnalyticalQuery {
                aggregates: vec![AggFunc::Count, AggFunc::Sum(score_col)],
                distinct: true,
                offset: 0,
                limit: Some(1),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "limit_zero",
            AnalyticalQuery {
                limit: Some(0),
                ..AnalyticalQuery::default()
            },
        ),
        (
            "agg_limit_zero",
            AnalyticalQuery {
                group_by: vec![grp_col],
                aggregates: vec![AggFunc::Count],
                limit: Some(0),
                ..AnalyticalQuery::default()
            },
        ),
    ];

    for (name, query) in &queries {
        let col = hybrid
            .analytical_scan(query, ReadConsistency::Columnar)
            .unwrap_or_else(|e| panic!("{name} columnar failed: {e}"));
        let row = hybrid
            .analytical_scan(query, ReadConsistency::Row)
            .unwrap_or_else(|e| panic!("{name} row failed: {e}"));
        assert_eq!(col.path, ReadPath::Columnar, "{name}");
        assert_eq!(row.path, ReadPath::Row, "{name}");
        assert_eq!(col.columns, row.columns, "{name} columns");
        assert_eq!(col.rows, row.rows, "{name} rows");
        assert!(hybrid.verify_query_oracle(query).unwrap(), "{name} oracle");
    }

    // scan_batches agrees with row path for projection + filter, including non-projected filters.
    let filter = FilterExpr::Pred(ColumnPredicate::Ge(val_col, Value::Int(20)));
    let col_batch = hybrid
        .scan_batches(
            Some(&["id", "label"]),
            Some(&filter),
            ReadConsistency::Columnar,
        )
        .unwrap();
    let row_batch = hybrid
        .scan_batches(Some(&["id", "label"]), Some(&filter), ReadConsistency::Row)
        .unwrap();
    assert_eq!(col_batch.batch.schema, row_batch.batch.schema);
    assert_eq!(batch_rows(&col_batch.batch), batch_rows(&row_batch.batch));
    assert_eq!(col_batch.snapshot_seq, row_batch.snapshot_seq);

    // SQL correctness against the columnar projection: compare SQL GROUP BY rows to oracle.
    let sql_rows = query_rows(
        &mut hybrid,
        "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM metrics WHERE val > 0 GROUP BY grp ORDER BY grp;",
    );
    let query = AnalyticalQuery {
        filter: Some(FilterExpr::Pred(ColumnPredicate::Gt(
            val_col,
            Value::Int(0),
        ))),
        group_by: vec![grp_col],
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(val_col),
            AggFunc::Min(val_col),
            AggFunc::Max(val_col),
            AggFunc::Avg(val_col),
        ],
        order_by: vec![SortKey::asc_nulls_first(0)],
        ..AnalyticalQuery::default()
    };
    let oracle = hybrid
        .analytical_scan(&query, ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(sql_rows, oracle.rows);

    let sql_top = query_rows(
        &mut hybrid,
        "SELECT id, val FROM metrics WHERE val IS NOT NULL ORDER BY val DESC, id ASC LIMIT 5;",
    );
    let top = hybrid
        .analytical_scan(
            &AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into()]),
                filter: Some(FilterExpr::Pred(ColumnPredicate::IsNotNull(val_col))),
                order_by: vec![SortKey::desc(1), SortKey::asc(0)],
                limit: Some(5),
                ..AnalyticalQuery::default()
            },
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(sql_top, top.rows);
    assert!(hybrid.verify_projection().unwrap().matches);
}

#[test]
fn schema_change_and_recreate_invalidate_projection() {
    let env = sim_env(55);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20);")
        .unwrap();
    let old_manifest = hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);

    hybrid
        .execute_sql("ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'x';")
        .unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::SchemaChanged)
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.columns.len(), 3);
    assert_eq!(auto.rows[0][2], Value::Text("x".into()));
    let refreshed = hybrid.refresh().unwrap();
    assert_ne!(refreshed.schema_crc, old_manifest.schema_crc);
    assert!(hybrid.verify_projection().unwrap().matches);

    // Drop and recreate with the same name/schema: new table id invalidates.
    hybrid.execute_sql("DROP TABLE t;").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid.execute_sql("INSERT INTO t VALUES (9, 90);").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::TableIdChanged { .. })
    ));
    let auto = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.rows, vec![vec![Value::Int(9), Value::Int(90)]]);
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
}

#[test]
fn prepare_select_routes_and_reports_reasons() {
    let env = sim_env(73);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 1, 'a');")
        .unwrap();
    let query = AnalyticalQuery::all();
    let route = hybrid
        .prepare_select(&query, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(route.path, ReadPath::Row);
    assert_eq!(route.reason, axion_hybrid::RouteReason::ProjectionMissing);
    let route_row = hybrid.prepare_select(&query, ReadConsistency::Row).unwrap();
    assert_eq!(route_row.path, ReadPath::Row);
    assert_eq!(route_row.reason, axion_hybrid::RouteReason::ForcedRow);
    assert!(matches!(
        hybrid
            .prepare_select(&query, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::MissingProjection
    ));
    hybrid.refresh().unwrap();
    let route = hybrid
        .prepare_select(&query, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(route.path, ReadPath::Columnar);
    assert_eq!(route.reason, axion_hybrid::RouteReason::ProjectionFresh);
    hybrid
        .execute_sql("INSERT INTO t VALUES (2, 2, 'b');")
        .unwrap();
    let route = hybrid
        .prepare_select(&query, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(route.path, ReadPath::Row);
    assert_eq!(route.reason, axion_hybrid::RouteReason::ProjectionStale);
    // Unsupported aggregation type is rejected consistently.
    let bad = AnalyticalQuery {
        aggregates: vec![AggFunc::Sum(2)],
        ..AnalyticalQuery::default()
    };
    assert!(matches!(
        hybrid
            .analytical_scan(&bad, ReadConsistency::Row)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
}

#[test]
fn empty_table_and_count_only_queries() {
    let env = sim_env(101);
    let mut hybrid = HybridTable::open(env, "db", "empty").unwrap();
    hybrid
        .execute_sql("CREATE TABLE empty (id INT PRIMARY KEY, v FLOAT, note TEXT);")
        .unwrap();
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
    assert_eq!(hybrid.scan_rows().unwrap(), Vec::<Vec<Value>>::new());
    let all = hybrid
        .analytical_scan(&AnalyticalQuery::all(), ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(all.path, ReadPath::Columnar);
    assert!(all.rows.is_empty());
    let aggs = AnalyticalQuery {
        aggregates: vec![
            AggFunc::Count,
            AggFunc::Sum(1),
            AggFunc::Min(2),
            AggFunc::Max(2),
            AggFunc::Avg(1),
        ],
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&aggs).unwrap());
    let agg_col = hybrid
        .analytical_scan(&aggs, ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(
        agg_col.rows,
        vec![vec![
            Value::Int(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null
        ]]
    );
    let grouped = AnalyticalQuery {
        group_by: vec![0],
        aggregates: vec![AggFunc::Count],
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&grouped).unwrap());
    assert!(hybrid
        .analytical_scan(&grouped, ReadConsistency::Columnar)
        .unwrap()
        .rows
        .is_empty());
    let count_only = AnalyticalQuery {
        aggregates: vec![AggFunc::Count],
        ..AnalyticalQuery::default()
    };
    assert!(hybrid.verify_query_oracle(&count_only).unwrap());
    assert_eq!(
        hybrid
            .analytical_scan(&count_only, ReadConsistency::Columnar)
            .unwrap()
            .rows,
        vec![vec![Value::Int(0)]]
    );
}

#[test]
fn sql_workload_matches_row_oracle_across_mutations() {
    let env = sim_env(202);
    let mut hybrid = HybridTable::open(env, "db", "orders").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE orders (
                id INT PRIMARY KEY,
                customer INT NOT NULL,
                amount FLOAT,
                status TEXT
            );",
        )
        .unwrap();
    for id in 1..=30 {
        hybrid
            .execute_sql(&format!(
                "INSERT INTO orders VALUES ({id}, {}, {}, '{}');",
                id % 5,
                (id * 13 % 97) as f64 + 0.5,
                if id % 3 == 0 { "paid" } else { "new" }
            ))
            .unwrap();
    }
    hybrid.refresh().unwrap();

    let mut statements = vec![
        "UPDATE orders SET amount = amount + 5.25, status = 'paid' WHERE id IN (4, 8, 12, 16, 20, 24, 28);",
        "DELETE FROM orders WHERE id IN (11, 22);",
        "INSERT INTO orders VALUES (100, 2, 42.5, 'new'), (101, 2, 7.0, 'paid');",
        "UPDATE orders SET customer = 4 WHERE id > 25;",
    ];
    for sql in statements.drain(..) {
        hybrid.execute_sql(sql).unwrap();
        // Stale projection: Auto must still return correct current rows via fallback.
        let sql_rows = query_rows(
            &mut hybrid,
            "SELECT customer, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM orders WHERE status = 'paid' GROUP BY customer ORDER BY customer;",
        );
        let q = AnalyticalQuery {
            filter: Some(FilterExpr::Pred(ColumnPredicate::Eq(
                3,
                Value::Text("paid".into()),
            ))),
            group_by: vec![1],
            aggregates: vec![
                AggFunc::Count,
                AggFunc::Sum(2),
                AggFunc::Min(2),
                AggFunc::Max(2),
                AggFunc::Avg(2),
            ],
            order_by: vec![SortKey::asc_nulls_first(0)],
            ..AnalyticalQuery::default()
        };
        let auto = hybrid.analytical_scan(&q, ReadConsistency::Auto).unwrap();
        assert_eq!(auto.path, ReadPath::Row);
        assert_eq!(auto.rows, sql_rows);
        hybrid.refresh().unwrap();
        assert!(hybrid.verify_projection().unwrap().matches);
        let col = hybrid
            .analytical_scan(&q, ReadConsistency::Columnar)
            .unwrap();
        assert_eq!(col.path, ReadPath::Columnar);
        assert_eq!(col.rows, sql_rows);
        assert!(hybrid.verify_query_oracle(&q).unwrap());
    }
}


#[test]
fn sql_routing_parity_across_types_nulls_filters_aggregates_and_limits() {
    let env = sim_env(303);
    let mut hybrid = HybridTable::open(env, "db", "mix").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE mix (
                id INT PRIMARY KEY,
                grp INT,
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
    for id in 1..=24i64 {
        let grp = if id % 6 == 0 {
            Value::Null
        } else {
            Value::Int(id % 4)
        };
        let i = if id % 7 == 0 {
            Value::Null
        } else {
            Value::Int((id * 5) % 11 - 4)
        };
        let f = if id % 8 == 0 {
            Value::Null
        } else {
            Value::Float((id as f64 * 0.75) - 3.0)
        };
        let b = if id % 5 == 0 {
            Value::Null
        } else {
            Value::Bool(id % 2 == 0)
        };
        let t = if id % 9 == 0 {
            Value::Null
        } else if id % 4 == 0 {
            Value::Text("alpha".into())
        } else {
            Value::Text(format!("row-{id:02}"))
        };
        let bl = if id % 10 == 0 {
            Value::Null
        } else {
            Value::Blob(vec![(id % 250) as u8, 1, 2])
        };
        let d = if id % 11 == 0 {
            Value::Null
        } else {
            Value::Date(19_723 + id as i32 * 2)
        };
        let ts = if id % 12 == 0 {
            Value::Null
        } else {
            Value::Timestamp(1_704_067_200_000_000 + id * 1_000_000)
        };
        rows.push(vec![
            Value::Int(id),
            grp,
            i,
            f,
            b,
            t,
            bl,
            d,
            ts,
        ]);
    }
    hybrid.engine_mut().insert_rows("mix", rows).unwrap();
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);

    let sqls = vec![
        "SELECT * FROM mix;",
        "SELECT id, i, f FROM mix WHERE i >= 0 ORDER BY i ASC, id ASC;",
        "SELECT id, grp, t FROM mix WHERE grp = 1 AND id IS NULL;",
        "SELECT id, grp, t FROM mix WHERE grp = 1 AND i IS NOT NULL ORDER BY id DESC LIMIT 5;",
        "SELECT id, t FROM mix WHERE t = 'alpha' ORDER BY id;",
        "SELECT id FROM mix WHERE t IS NULL ORDER BY id;",
        "SELECT id, b FROM mix WHERE b = true ORDER BY id;",
        "SELECT id, b FROM mix WHERE b = false AND id > 3 ORDER BY id DESC;",
        "SELECT id, f FROM mix WHERE f < 2.0 ORDER BY f ASC, id ASC;",
        "SELECT id, f FROM mix WHERE f >= 1 AND f <= 4.5 ORDER BY f DESC, id ASC;",
        "SELECT id, d, ts FROM mix WHERE d >= DATE '1970-01-01' AND ts < TIMESTAMP '2024-01-01 00:00:00' ORDER BY id LIMIT 7;",
        "SELECT id, d FROM mix WHERE d >= '1970-01-02' ORDER BY d ASC, id DESC;",
        "SELECT id, i FROM mix ORDER BY i DESC, id ASC LIMIT 6;",
        "SELECT id FROM mix ORDER BY 1 DESC LIMIT 3;",
        "SELECT COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i), MIN(t), MAX(t), MIN(bl), MAX(bl), MIN(d), MAX(d), MIN(ts), MAX(ts) FROM mix;",
        "SELECT COUNT(*), SUM(i), AVG(f), MIN(f), MAX(f) FROM mix WHERE i IS NOT NULL;",
        "SELECT COUNT(*), SUM(i), AVG(i) FROM mix WHERE id > 1000;",
        "SELECT grp, COUNT(*), SUM(i), MIN(i), MAX(i), AVG(i), MIN(t), MAX(f) FROM mix WHERE i IS NOT NULL GROUP BY grp ORDER BY grp ASC;",
        "SELECT grp, COUNT(*) FROM mix WHERE grp IS NOT NULL GROUP BY grp ORDER BY 2 DESC, grp ASC LIMIT 3;",
        "SELECT grp, SUM(i) FROM mix GROUP BY grp ORDER BY 2 DESC LIMIT 2;",
        "SELECT id, grp FROM mix LIMIT 0;",
        "SELECT COUNT(*) FROM mix LIMIT 0;",
        "SELECT grp FROM mix WHERE grp IS NOT NULL GROUP BY grp ORDER BY grp DESC;",
        "SELECT COUNT(*) FROM mix WHERE b IS NOT NULL;",
        "SELECT DISTINCT grp FROM mix ORDER BY grp;",
        "SELECT id FROM mix WHERE grp = 1 OR i = 2 ORDER BY id;",
        "SELECT id FROM mix WHERE NOT (grp = 1) ORDER BY id;",
        "SELECT id FROM mix LIMIT 4 OFFSET 2;",
        "SELECT id, i FROM mix ORDER BY id LIMIT 5 OFFSET 3;",
        "SELECT id FROM mix ORDER BY id OFFSET 20;",
        "SELECT DISTINCT grp, i FROM mix WHERE i IS NOT NULL ORDER BY grp DESC, i ASC LIMIT 10 OFFSET 2;",
        "SELECT DISTINCT grp, COUNT(*) FROM mix GROUP BY grp ORDER BY grp;",
        "SELECT grp, b, COUNT(*), SUM(i) FROM mix WHERE b IS NOT NULL GROUP BY grp, b ORDER BY grp, b;",
        "SELECT grp, COUNT(*), SUM(i) FROM mix GROUP BY grp HAVING COUNT(*) > 2 ORDER BY grp;",
        "SELECT grp, COUNT(*), SUM(i), AVG(f) FROM mix WHERE i IS NOT NULL GROUP BY grp HAVING SUM(i) > 0 AND AVG(f) IS NOT NULL ORDER BY grp;",
        "SELECT COUNT(*) FROM mix HAVING COUNT(*) >= 10;",
        "SELECT COUNT(*) FROM mix HAVING COUNT(*) > 1000;",
        "SELECT grp, COUNT(*), SUM(i) FROM mix GROUP BY grp HAVING grp IS NOT NULL AND (COUNT(*) >= 2 OR SUM(i) < 0) ORDER BY grp;",
        "SELECT id, grp, i FROM mix WHERE (grp = 1 OR i = 2) AND NOT (t IS NULL) ORDER BY id;",
        "SELECT id, grp FROM mix WHERE NOT (grp = 1) OR grp IS NULL ORDER BY id LIMIT 12 OFFSET 1;",
        "SELECT id, i FROM mix WHERE NOT (i > 0 AND grp = 2) ORDER BY id;",
        "SELECT grp, COUNT(*) FROM mix GROUP BY grp ORDER BY grp LIMIT 2 OFFSET 1;",
        "SELECT COUNT(grp) FROM mix;",
        "SELECT id FROM mix ORDER BY grp, id LIMIT 5;",
        "SELECT id + 1 AS plus FROM mix ORDER BY id LIMIT 3;",
        "SELECT id AS x FROM mix ORDER BY id LIMIT 3;",
        "SELECT id FROM mix WHERE id IN (1, 2, 3) ORDER BY id;",
        "SELECT id FROM mix WHERE id = 1 OR id BETWEEN 2 AND 3 ORDER BY id;",
        "SELECT id, CASE WHEN grp = 1 THEN 'g1' WHEN grp IS NULL THEN 'g?' ELSE 'g2' END AS g FROM mix ORDER BY id LIMIT 8;",
        "SELECT id, CAST(i AS TEXT) AS it, abs(i) AS a, lower(t) AS lt FROM mix WHERE t LIKE 'a%' OR t LIKE 'row-1%' ORDER BY id LIMIT 10;",
        "SELECT lower(t) AS lt, COUNT(*), COUNT(DISTINCT grp), SUM(i) FROM mix WHERE i IS NOT NULL GROUP BY lower(t) HAVING COUNT(*) >= 1 ORDER BY lt;",
        "SELECT id FROM mix WHERE b IS TRUE ORDER BY id;",
        "SELECT id FROM mix WHERE b IS NOT FALSE ORDER BY id;",
        "SELECT id FROM mix WHERE t NOT LIKE '%a%' AND t IS NOT NULL ORDER BY id;",
        "SELECT DISTINCT b, lower(t) AS lt FROM mix ORDER BY b, lt;",
        "SELECT lower(t) AS lt FROM mix ORDER BY lower(t) ASC, id DESC LIMIT 8;",
    ];
    let mut columnar_count = 0;
    for sql in &sqls {
        let row = hybrid.execute_sql(sql).expect("row sql");
        let row_cols = match &row[0] {
            QueryResult::Rows { columns, .. } => columns.clone(),
            _ => panic!("expected rows for {sql}"),
        };
        let row_rows = query_rows(&mut hybrid, sql);
        let res = hybrid
            .query_sql(sql)
            .unwrap_or_else(|e| panic!("query_sql failed {sql}: {e}"));
        assert_eq!(res.path, ReadPath::Columnar, "expected columnar for {sql}");
        assert_eq!(res.reason, RouteReason::ProjectionFresh, "{sql}");
        assert_eq!(res.columns, row_cols, "columns mismatch for {sql}");
        assert_eq!(res.rows, row_rows, "rows mismatch for {sql}");
        assert!(res.fallback_reason.is_none(), "{sql}");
        columnar_count += 1;

        let forced = hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Row)
            .unwrap();
        assert_eq!(forced.path, ReadPath::Row, "{sql}");
        assert_eq!(forced.columns, row_cols, "{sql}");
        assert_eq!(forced.rows, row_rows, "{sql}");
    }
    assert_eq!(columnar_count, sqls.len());

    // Ineligible shapes fall back to the authoritative row SQL engine with explicit reasons.
    // (COUNT(col), expressions, IN/BETWEEN, aliases and source-column ORDER BY are now pushed.)
    let fallback_sqls = vec![
        "SELECT id FROM mix m ORDER BY id LIMIT 3;",
        "SELECT grp, COUNT(*) FROM mix GROUP BY grp HAVING SUM(i) > 0;",
        "SELECT id FROM mix WHERE id IN (SELECT id FROM mix) ORDER BY id;",
        "SELECT id FROM mix WHERE EXISTS (SELECT 1 FROM mix) ORDER BY id;",
    ];
    for sql in &fallback_sqls {
        let plan = hybrid.plan_sql(sql).unwrap();
        assert!(
            matches!(plan, SqlPlan::RowFallback { .. }),
            "expected fallback plan for {sql}: {plan:?}"
        );
        let row_rows = query_rows(&mut hybrid, sql);
        let res = hybrid.query_sql(sql).unwrap();
        assert_eq!(res.path, ReadPath::Row, "{sql}");
        assert_eq!(res.reason, RouteReason::SqlIneligible, "{sql}");
        assert!(res.fallback_reason.is_some(), "{sql}");
        assert_eq!(res.rows, row_rows, "{sql}");
        let err = hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_err();
        assert!(matches!(err, HybridError::Unsupported(_)), "{sql}: {err}");
    }

    // SQL syntax/name errors retain SchemaError semantics on Auto fallback.
    let err = hybrid.query_sql("SELECT FROM mix").unwrap_err();
    assert!(matches!(err, HybridError::Schema(SchemaError::ParseError(_))), "{err}");
    let err = hybrid.query_sql("SELECT id FROM missing_table").unwrap_err();
    assert!(
        matches!(err, HybridError::Schema(SchemaError::TableNotFound(_))),
        "{err}"
    );
    let err = hybrid.query_sql("SELECT missing_col FROM mix").unwrap_err();
    assert!(
        matches!(err, HybridError::Schema(SchemaError::ColumnNotFound(_))),
        "{err}"
    );

    // RLS row filters force row execution and match the row-filtered SQL oracle.
    let filter = vec![RowFilter {
        table: "mix".into(),
        column: "grp".into(),
        value: Value::Int(2),
    }];
    let sql = "SELECT id, grp, i FROM mix ORDER BY id;";
    let expected_rows = {
        let results = hybrid
            .engine_mut()
            .execute_sql_with_row_filters(sql, &filter)
            .unwrap();
        match &results[0] {
            QueryResult::Rows { columns, rows, .. } => (columns.clone(), rows.clone()),
            _ => panic!("rows"),
        }
    };
    let filtered = hybrid
        .query_sql_with_row_filters(sql, &filter, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(filtered.path, ReadPath::Row);
    assert_eq!(filtered.reason, RouteReason::RowFilters);
    assert_eq!(filtered.columns, expected_rows.0);
    assert_eq!(filtered.rows, expected_rows.1);
    assert!(matches!(
        hybrid
            .query_sql_with_row_filters(sql, &filter, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
}

#[test]
fn sql_routing_transaction_stale_corrupt_and_error_fallbacks() {
    let env = sim_env(404);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, grp INT, val INT, note TEXT);")
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO t VALUES (1, 0, 10, 'a'), (2, 1, 20, 'b'), (3, 1, 30, NULL);",
        )
        .unwrap();
    let sql = "SELECT grp, COUNT(*), SUM(val) FROM t WHERE val >= 10 GROUP BY grp ORDER BY grp;";
    // Missing projection: Auto row fallback, strict Columnar MissingProjection.
    let res = hybrid.query_sql(sql).unwrap();
    assert_eq!(res.path, ReadPath::Row);
    assert_eq!(res.reason, RouteReason::ProjectionMissing);
    assert_eq!(res.rows, query_rows(&mut hybrid, sql));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::MissingProjection
    ));

    hybrid.refresh().unwrap();
    let fresh = hybrid.query_sql(sql).unwrap();
    assert_eq!(fresh.path, ReadPath::Columnar);
    assert_eq!(fresh.reason, RouteReason::ProjectionFresh);
    assert_eq!(fresh.rows, query_rows(&mut hybrid, sql));

    // Uncommitted transaction overlay: Auto uses row path and sees the uncommitted row.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (4, 1, 40, 'c');")
        .unwrap();
    let txn_sql = "SELECT COUNT(*), SUM(val) FROM t;";
    let in_txn = hybrid.query_sql(txn_sql).unwrap();
    assert_eq!(in_txn.path, ReadPath::Row);
    assert_eq!(in_txn.reason, RouteReason::TransactionActive);
    assert_eq!(in_txn.rows, query_rows(&mut hybrid, txn_sql));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(txn_sql, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::TransactionActive
    ));
    hybrid.execute_sql("ROLLBACK").unwrap();

    // Committed mutation makes projection stale: Auto falls back; strict errors.
    hybrid
        .execute_sql("UPDATE t SET val = 25 WHERE id = 2;")
        .unwrap();
    let stale = hybrid.query_sql(sql).unwrap();
    assert_eq!(stale.path, ReadPath::Row);
    assert_eq!(stale.reason, RouteReason::ProjectionStale);
    assert_eq!(stale.rows, query_rows(&mut hybrid, sql));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::StaleProjection(_)
    ));

    // Repair then corrupt a segment byte (same length): Auto falls back to row SQL.
    let manifest = hybrid.refresh().unwrap();
    let seg_path = manifest.segments[0].file.clone();
    let mut env = extract_env(hybrid);
    env.corrupt_byte(&seg_path, 10).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    let corrupt = hybrid.query_sql(sql).unwrap();
    assert_eq!(corrupt.path, ReadPath::Row);
    assert_eq!(corrupt.reason, RouteReason::ProjectionCorrupt);
    assert!(corrupt.fallback_reason.is_some());
    assert_eq!(corrupt.rows, query_rows(&mut hybrid, sql));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::CorruptProjection(_)
    ));
    hybrid.refresh().unwrap();
    assert_eq!(hybrid.query_sql(sql).unwrap().path, ReadPath::Columnar);
}

#[test]
fn incremental_append_segments_compaction_reopen_and_fallbacks() {
    let env = sim_env(505);
    let mut hybrid = HybridTable::open(env, "db", "seg").unwrap();
    hybrid
        .execute_sql("CREATE TABLE seg (id INT PRIMARY KEY, grp INT, val INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO seg VALUES (1, 0, 10), (2, 1, 20), (3, 1, 30);")
        .unwrap();
    let base = hybrid.refresh().unwrap();
    assert_eq!(base.segments.len(), 1);
    assert_eq!(base.segments[0].zone_maps.len(), 3);
    assert_eq!(base.segments[0].zone_maps[0].min, Some(Value::Int(1)));
    assert_eq!(base.segments[0].zone_maps[0].max, Some(Value::Int(3)));
    assert_eq!(base.segments[0].zone_maps[2].min, Some(Value::Int(10)));

    // Pure ordered append: incremental refresh adds one delta segment keyed by history seq.
    hybrid
        .execute_sql(
            "INSERT INTO seg VALUES (4, 2, 40), (5, 2, 50), (6, 2, 60);",
        )
        .unwrap();
    let inc1 = hybrid.refresh_incremental().unwrap().expect("append delta");
    assert_eq!(inc1.segments.len(), 2);
    assert_eq!(inc1.segments[1].row_count, 3);
    assert!(inc1.segments[1].history_seq > base.history_seq);
    assert_eq!(inc1.row_count, 6);
    assert!(hybrid.verify_projection().unwrap().matches);
    let sql = "SELECT grp, COUNT(*), SUM(val) FROM seg WHERE val >= 20 GROUP BY grp ORDER BY grp;";
    let col = hybrid.query_sql(sql).unwrap();
    assert_eq!(col.path, ReadPath::Columnar);
    assert_eq!(col.rows, query_rows(&mut hybrid, sql));
    assert!(hybrid.verify_query_oracle(&AnalyticalQuery::all()).unwrap());

    // Fresh manifest: refresh_incremental is a no-op returning the current manifest.
    let noop = hybrid.refresh_incremental().unwrap().expect("fresh manifest");
    assert_eq!(noop.segments.len(), 2);

    // Another append adds a third segment.
    hybrid
        .execute_sql("INSERT INTO seg VALUES (7, 3, 70), (8, 3, 80);")
        .unwrap();
    let inc2 = hybrid.refresh_incremental().unwrap().expect("second delta");
    assert_eq!(inc2.segments.len(), 3);
    assert_eq!(inc2.row_count, 8);
    assert!(hybrid.verify_projection().unwrap().matches);
    assert_eq!(hybrid.query_sql(sql).unwrap().rows, query_rows(&mut hybrid, sql));

    // Reopen preserves all segments and freshness.
    let env = extract_env(hybrid);
    let mut hybrid = HybridTable::open(env, "db", "seg").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { row_count: 8, .. }
    ));
    assert_eq!(hybrid.manifest().unwrap().segments.len(), 3);
    assert!(hybrid.verify_projection().unwrap().matches);

    // Updates/deletes are not representable as append-only deltas: return None, then compact.
    hybrid.execute_sql("UPDATE seg SET val = 21 WHERE id = 2;").unwrap();
    assert!(hybrid.refresh_incremental().unwrap().is_none());
    let compacted = hybrid.compact().unwrap();
    assert_eq!(compacted.segments.len(), 1);
    assert!(hybrid.verify_projection().unwrap().matches);
    assert_eq!(hybrid.query_sql(sql).unwrap().path, ReadPath::Columnar);

    hybrid.execute_sql("DELETE FROM seg WHERE id = 1;").unwrap();
    assert!(hybrid.refresh_incremental().unwrap().is_none());
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
    assert_eq!(compacted.row_count, 8);

    // Interleaving key insert (smaller PK than current tail) also needs full refresh.
    hybrid.execute_sql("DELETE FROM seg WHERE id > 5;").unwrap();
    hybrid.refresh().unwrap();
    hybrid.execute_sql("INSERT INTO seg VALUES (10, 9, 90);").unwrap();
    hybrid.refresh_incremental().unwrap().expect("append 10");
    hybrid.execute_sql("INSERT INTO seg VALUES (6, 9, 60);").unwrap();
    assert!(hybrid.refresh_incremental().unwrap().is_none());
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);

    // Active transaction rejects incremental refresh explicitly.
    hybrid.execute_sql("BEGIN").unwrap();
    assert!(matches!(
        hybrid.refresh_incremental().unwrap_err(),
        HybridError::TransactionActive
    ));
    hybrid.execute_sql("ROLLBACK").unwrap();

    // Crash + reopen keeps incremental segments durable.
    hybrid.execute_sql("INSERT INTO seg VALUES (11, 9, 110);").unwrap();
    hybrid.refresh_incremental().unwrap().expect("append 11");
    let mut env = extract_env(hybrid);
    env.crash();
    let mut hybrid = HybridTable::open(env, "db", "seg").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { .. }
    ));
    assert!(hybrid.verify_projection().unwrap().matches);
    assert!(hybrid.manifest().unwrap().segments.len() >= 2);
}

#[test]
fn zone_map_pruning_skips_non_matching_corrupt_segment_and_tamper_repairs() {
    let env = sim_env(606);
    let mut hybrid = HybridTable::open(env, "db", "z").unwrap();
    hybrid
        .execute_sql("CREATE TABLE z (id INT PRIMARY KEY, grp INT, val INT);")
        .unwrap();
    let mut first = Vec::new();
    for id in 1..=10i64 {
        first.push(vec![Value::Int(id), Value::Int(id - 1), Value::Int(id * 10)]);
    }
    hybrid.engine_mut().insert_rows("z", first).unwrap();
    hybrid.refresh().unwrap();
    let mut second = Vec::new();
    for id in 11..=20i64 {
        second.push(vec![Value::Int(id), Value::Int(100 + id - 11), Value::Int(id * 10)]);
    }
    hybrid.engine_mut().insert_rows("z", second).unwrap();
    let manifest = hybrid.refresh_incremental().unwrap().expect("delta");
    assert_eq!(manifest.segments.len(), 2);
    assert_eq!(manifest.segments[0].zone_maps[1].min, Some(Value::Int(0)));
    assert_eq!(manifest.segments[0].zone_maps[1].max, Some(Value::Int(9)));
    assert_eq!(manifest.segments[1].zone_maps[1].min, Some(Value::Int(100)));
    assert_eq!(manifest.segments[1].zone_maps[1].max, Some(Value::Int(109)));
    assert_eq!(manifest.segments[0].zone_maps[2].null_count, 0);

    // Corrupt the second segment bytes (same length so status still looks fresh).
    let second_seg = manifest.segments[1].file.clone();
    let mut env = extract_env(hybrid);
    env.corrupt_byte(&second_seg, 20).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "z").unwrap();

    // Filter range excludes the corrupted segment via zone maps: columnar succeeds.
    let pruned_sql = "SELECT COUNT(*), SUM(val) FROM z WHERE grp < 50;";
    let pruned = hybrid.query_sql(pruned_sql).unwrap();
    assert_eq!(pruned.path, ReadPath::Columnar);
    assert_eq!(pruned.reason, RouteReason::ProjectionFresh);
    assert_eq!(pruned.rows, query_rows(&mut hybrid, pruned_sql));
    assert_eq!(pruned.rows, vec![vec![Value::Int(10), Value::Int(550)]]);

    // Filter range overlaps the corrupted segment: Auto falls back to row SQL.
    let overlap_sql = "SELECT COUNT(*) FROM z WHERE grp > 50;";
    let fallback = hybrid.query_sql(overlap_sql).unwrap();
    assert_eq!(fallback.path, ReadPath::Row);
    assert_eq!(fallback.reason, RouteReason::ProjectionCorrupt);
    assert_eq!(fallback.rows, query_rows(&mut hybrid, overlap_sql));
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(overlap_sql, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::CorruptProjection(_)
    ));
    // verify_projection/refresh repairs/replaces the tampered delta.
    hybrid.refresh().unwrap();
    assert_eq!(hybrid.manifest().unwrap().segments.len(), 1);
    assert!(hybrid.verify_projection().unwrap().matches);
    assert_eq!(hybrid.query_sql(overlap_sql).unwrap().path, ReadPath::Columnar);

    // Missing segment file is reported structurally stale and repaired by refresh.
    let manifest = hybrid.refresh_incremental().unwrap().unwrap();
    let seg = manifest.segments[0].file.clone();
    let mut env = extract_env(hybrid);
    env.remove_file(&seg).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "z").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::SegmentMissing)
    ));
    let auto = hybrid.query_sql(overlap_sql).unwrap();
    assert_eq!(auto.path, ReadPath::Row);
    assert_eq!(auto.reason, RouteReason::ProjectionStale);
    assert_eq!(auto.rows, query_rows(&mut hybrid, overlap_sql));
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
}

#[test]
fn auto_refresh_incremental_writes_compaction_heuristic_and_stats() {
    let env = sim_env(707);
    let policy = RefreshPolicy {
        auto_refresh: true,
        compact_after_segments: Some(3),
        ..RefreshPolicy::default()
    };
    let mut hybrid = HybridTable::open_with_policy(env, "db", "log", policy).unwrap();
    hybrid
        .execute_sql("CREATE TABLE log (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO log VALUES (1, 10), (2, 20), (3, 30);")
        .unwrap();
    hybrid.refresh().unwrap();
    let stats0 = hybrid.stats().unwrap();
    assert_eq!(stats0.rows, 3);
    assert_eq!(stats0.full_refreshes, 1);
    assert_eq!(stats0.manifest_segments, 1);
    assert_eq!(stats0.incremental_refreshes, 0);
    assert_eq!(stats0.auto_write_refreshes, 0);

    // Ordered pure insert: execute_sql itself performs incremental maintenance.
    hybrid
        .execute_sql("INSERT INTO log VALUES (4, 40), (5, 50);")
        .unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { row_count: 5, .. }
    ));
    let stats1 = hybrid.stats().unwrap();
    assert_eq!(stats1.incremental_refreshes, 1);
    assert_eq!(stats1.auto_write_refreshes, 1);
    assert_eq!(stats1.manifest_segments, 2);
    assert!(stats1.manifest_segment_bytes > 0);
    assert_eq!(stats1.manifest_history_seq, Some(stats1.history_seq));
    assert_eq!(stats1.manifest_row_count, Some(5));
    assert!(hybrid.verify_projection().unwrap().matches);

    // One more incremental append reaches the segment threshold and compacts to one segment.
    hybrid
        .execute_sql("INSERT INTO log VALUES (6, 60), (7, 70);")
        .unwrap();
    let stats2 = hybrid.stats().unwrap();
    assert_eq!(stats2.auto_write_refreshes, 2);
    assert_eq!(stats2.manifest_segments, 1);
    assert!(stats2.compactions >= 1);
    assert!(stats2.auto_compactions >= 1);
    assert_eq!(stats2.manifest_row_count, Some(7));
    assert!(hybrid.verify_projection().unwrap().matches);

    // Update is not incrementally appendable: the write leaves the projection stale.
    hybrid
        .execute_sql("UPDATE log SET v = 99 WHERE id = 1;")
        .unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Stale(StaleReason::HistorySeq { .. })
    ));
    let before_auto = hybrid.stats().unwrap();
    // Auto reads with auto_refresh enabled repair via refresh_adaptive before serving columnar.
    let query = AnalyticalQuery::all();
    let auto = hybrid
        .analytical_scan(&query, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(auto.path, ReadPath::Columnar);
    assert_eq!(auto.rows[0][1], Value::Int(99));
    let after_auto = hybrid.stats().unwrap();
    assert!(after_auto.full_refreshes > before_auto.full_refreshes);
    assert!(matches!(
        after_auto.projection,
        axion_hybrid::ProjectionStatus::Fresh { row_count: 7, .. }
    ));

    // Explicit BEGIN/COMMIT append is auto-maintained after COMMIT.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid
        .execute_sql("INSERT INTO log VALUES (8, 80);")
        .unwrap();
    // Inside an explicit transaction no auto maintenance runs.
    let during = hybrid.stats().unwrap();
    assert!(matches!(
        during.projection,
        axion_hybrid::ProjectionStatus::Stale(StaleReason::HistorySeq { .. })
    ));
    hybrid.execute_sql("COMMIT").unwrap();
    assert!(matches!(
        hybrid.projection_status().unwrap(),
        axion_hybrid::ProjectionStatus::Fresh { row_count: 8, .. }
    ));

    // Compact heuristic can also be requested explicitly with a threshold.
    hybrid.set_policy(RefreshPolicy {
        compact_after_segments: Some(2),
        ..RefreshPolicy::default()
    });
    let had_multiple = hybrid.manifest().unwrap().segments.len() >= 2;
    assert_eq!(hybrid.compact_if_needed().unwrap(), had_multiple);
    assert!(!hybrid.compact_if_needed().unwrap());
    assert_eq!(hybrid.manifest().unwrap().segments.len(), 1);
    assert!(matches!(
        hybrid.stats().unwrap().projection,
        axion_hybrid::ProjectionStatus::Fresh { row_count: 8, .. }
    ));
}

#[test]
fn historical_sql_routes_to_matching_warm_columnar_snapshot() {
    let env = sim_env(943);
    let mut hybrid = HybridTable::open(env, "db", "events").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO events VALUES (1, 10), (2, 20);",
        )
        .unwrap();
    let manifest = hybrid.refresh().unwrap();
    assert_eq!(manifest.history_seq, 1);
    hybrid
        .execute_sql("UPDATE events SET val = 11 WHERE id = 1;")
        .unwrap();

    let historical = "SELECT id, val FROM events AS OF 1 ORDER BY id;";
    let warm = hybrid
        .query_sql_with_consistency(historical, ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(warm.path, ReadPath::Columnar);
    assert_eq!(warm.reason, RouteReason::ColumnarHistory);
    assert_eq!(warm.snapshot_seq, 1);
    assert_eq!(
        warm.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)]
        ]
    );
    // Auto prefers the matching warm snapshot too.
    let auto = hybrid.query_sql(historical).unwrap();
    assert_eq!(auto.path, ReadPath::Columnar);
    assert_eq!(auto.reason, RouteReason::ColumnarHistory);
    assert_eq!(auto.rows, warm.rows);
    // Non-matching history falls back to row in Auto and errors under strict Columnar.
    let current = "SELECT id, val FROM events AS OF 2 ORDER BY id;";
    let fallback = hybrid.query_sql(current).unwrap();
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
    assert!(matches!(
        hybrid.query_sql_with_consistency(current, ReadConsistency::Columnar),
        Err(HybridError::StaleProjection(_))
    ));
}
