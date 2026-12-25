use std::cell::RefCell;
use std::rc::Rc;

use axion_columnar::ColumnBatch;
use axion_hal::{
    Environment, FaultConfig, IoError, IoResult, Network, Scheduler, SimEnv, StorageFile,
    VirtualTimestamp,
};
use axion_hybrid::{
    AggFunc, AnalyticalQuery, ColumnPredicate, FilterExpr, HybridError, HybridTable,
    ReadConsistency, ReadPath, RefreshPolicy, SortKey, StaleReason,
};
use axion_schema::{ColumnType, QueryResult, Value};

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
    assert_ne!(manifest.segment_crc, 0);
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
    let segment_path = manifest.segment_file.clone();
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
    env.remove_file(&manifest.segment_file).unwrap();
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
    let initial_segment = initial.segment_file.clone();

    // Fail the manifest rename after the new segment was written.
    hybrid.execute_sql("INSERT INTO t VALUES (3, 30);").unwrap();
    *fail_suffix.borrow_mut() = Some(".manifest".to_string());
    assert!(hybrid.refresh().is_err());
    *fail_suffix.borrow_mut() = None;
    // Old manifest still points at old segment and is intact; projection is stale via seq.
    assert_eq!(hybrid.manifest().unwrap().segment_file, initial_segment);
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
    let orphan = manifest
        .segment_file
        .rsplit_once('.')
        .map(|(prefix, _)| format!("{prefix}.deadbeef00000000.axcol"))
        .unwrap();
    let mut f = env.open_file(&orphan).unwrap();
    f.write_all_at(0, b"garbage").unwrap();
    env.crash();
    let files = env.list_files();
    assert!(files.iter().any(|p| p == &manifest.segment_file));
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
