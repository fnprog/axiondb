use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{codec, ColumnType, QueryResult, ScanPlan, TableEngine, TableStats, Value};
use axion_storage::StorageEngine;

fn plan_of(result: &QueryResult) -> ScanPlan {
    match result {
        QueryResult::Rows { plan, .. } => plan.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn rows_of(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn setup_analyzed_engine() -> TableEngine<SimEnv> {
    let env = SimEnv::new(8821, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned(env, "sql_stats").unwrap();
    let mut values = String::new();
    for i in 1..=100 {
        if i > 1 {
            values.push(',');
        }
        let category = if i <= 10 { "rare" } else { "common" };
        let code = format!("row-{i:03}");
        values.push_str(&format!("({i}, '{code}', '{category}', {i})"));
    }
    engine
        .execute_sql(&format!(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                code TEXT NOT NULL,
                category TEXT NOT NULL,
                score INT
            );
            CREATE INDEX idx_items_code ON items (code);
            CREATE INDEX idx_items_category ON items (category);
            CREATE INDEX idx_items_score ON items (score);
            INSERT INTO items VALUES {values};
            ANALYZE TABLE items;"
        ))
        .unwrap();
    engine
}

#[test]
fn analyze_persists_rich_stats_and_reopens_through_crash() {
    let mut env = SimEnv::new(8822, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "stats_reopen").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT, score INT);
             INSERT INTO t VALUES
                (1, 'alpha', 10),
                (2, 'alpha', 20),
                (3, NULL, 30),
                (4, 'beta', 40);",
        )
        .unwrap();
    let before = engine.catalog_info().unwrap();
    let analyzed = engine.execute_sql("ANALYZE TABLE t;").unwrap();
    assert!(matches!(
        &analyzed[0],
        QueryResult::Command { tag } if tag == "ANALYZE TABLE"
    ));
    // Derived stats live under reserved keys, not in the TableSchema encoding.
    let after = engine.catalog_info().unwrap();
    assert_eq!(before.schema_version, after.schema_version);
    assert_eq!(before.fingerprint, after.fingerprint);

    let stats = engine.load_table_stats("t").unwrap().unwrap();
    assert_eq!(stats.table, "t");
    assert_eq!(stats.row_count, 4);
    let tag = stats.column("tag").unwrap();
    assert_eq!(tag.col_type, ColumnType::Text);
    assert_eq!(tag.null_count, 1);
    assert_eq!(tag.distinct_count, 2);
    assert_eq!(tag.ndv(), 2);
    assert_eq!(tag.min, Some(Value::Text("alpha".into())));
    assert_eq!(tag.max, Some(Value::Text("beta".into())));
    assert!((tag.avg_width - 14.0 / 3.0).abs() < 1e-9);
    assert!(!tag.histogram.is_empty());
    assert_eq!(tag.mcv.first(), Some(&(Value::Text("alpha".into()), 2)));
    let score = stats.column("score").unwrap();
    assert_eq!(score.min, Some(Value::Int(10)));
    assert_eq!(score.max, Some(Value::Int(40)));
    assert_eq!(score.histogram.len(), 4);
    assert_eq!(score.mcv.first(), Some(&(Value::Int(10), 1)));
    assert_eq!(
        stats.estimate_eq_rows("tag", &Value::Text("alpha".into())),
        Some(2.0)
    );
    assert_eq!(stats.estimate_range_rows("tag", None, None), Some(3.0));
    assert_eq!(stats.estimate_like_rows("tag", "al%", false), Some(2.0));
    assert_eq!(stats.estimate_group_count(&["tag"]), Some(2));

    let computed = engine.compute_table_stats("t").unwrap();
    assert_eq!(computed, stats);

    let show = engine.execute_sql("SHOW STATS FROM t;").unwrap();
    match &show[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].0, "table_name");
            assert_eq!(rows.len(), 3);
        }
        other => panic!("unexpected show stats result: {other:?}"),
    }

    // Stats are WAL-synced: survive crash/reopen.
    drop(engine);
    env.crash();
    let engine = TableEngine::open(&mut env, "stats_reopen").unwrap();
    assert_eq!(engine.load_table_stats("t").unwrap(), Some(stats.clone()));

    // delete_table_stats removes both persisted blobs.
    let mut engine = engine;
    assert!(engine.delete_table_stats("t").unwrap());
    assert!(!engine.delete_table_stats("t").unwrap());
    assert!(engine.load_table_stats("t").unwrap().is_none());
    assert_eq!(engine.table_row_count("t").unwrap(), 4);
}

#[test]
fn dml_invalidates_stats_and_reanalyze_updates_them() {
    let mut env = SimEnv::new(8823, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "stats_dml").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT, label TEXT);
             INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b');
             ANALYZE t;",
        )
        .unwrap();
    let initial = engine.load_table_stats("t").unwrap().unwrap();
    assert_eq!(initial.row_count, 2);
    assert_eq!(initial.column("v").unwrap().min, Some(Value::Int(10)));

    // DML keeps row_count exact but invalidates derived column stats.
    engine
        .execute_sql(
            "INSERT INTO t VALUES (3, 5, NULL), (4, 30, 'b');
             UPDATE t SET v = 50 WHERE id = 2;",
        )
        .unwrap();
    assert!(engine.load_table_stats("t").unwrap().is_none());
    assert_eq!(engine.table_row_count("t").unwrap(), 4);

    engine
        .execute_sql(
            "DELETE FROM t WHERE id = 1;
             ANALYZE TABLE t;",
        )
        .unwrap();
    let updated = engine.load_table_stats("t").unwrap().unwrap();
    assert_eq!(updated.row_count, 3);
    let v = updated.column("v").unwrap();
    assert_eq!(v.min, Some(Value::Int(5)));
    assert_eq!(v.max, Some(Value::Int(50)));
    assert_eq!(v.distinct_count, 3);
    assert_eq!(v.null_count, 0);
    let label = updated.column("label").unwrap();
    assert_eq!(label.null_count, 1);
    assert_eq!(label.distinct_count, 1);
    assert_eq!(label.mcv, vec![(Value::Text("b".into()), 2)]);

    // Empty table analyze persists zero stats.
    engine.execute_sql("TRUNCATE TABLE t;").unwrap();
    assert!(engine.load_table_stats("t").unwrap().is_none());
    engine.execute_sql("ANALYZE t;").unwrap();
    let empty = engine.load_table_stats("t").unwrap().unwrap();
    assert_eq!(empty.row_count, 0);
    assert_eq!(empty.column("v").unwrap().null_count, 0);
    assert!(empty.column("v").unwrap().histogram.is_empty());
}

#[test]
fn planner_uses_stats_for_selectivity_and_cost_choices() {
    let mut engine = setup_analyzed_engine();

    // Selective equality on a non-unique index uses the index.
    let selective = engine
        .execute_sql("SELECT id FROM items WHERE category = 'rare' ORDER BY id;")
        .unwrap();
    assert_eq!(
        plan_of(&selective[0]),
        ScanPlan::IndexScan("idx_items_category".into())
    );
    assert_eq!(rows_of(&selective[0]).len(), 10);

    // A value present in most rows is non-selective: full scan beats index + fetches.
    let common = engine
        .execute_sql("SELECT id FROM items WHERE category = 'common';")
        .unwrap();
    assert_eq!(plan_of(&common[0]), ScanPlan::FullTableScan);
    assert_eq!(rows_of(&common[0]).len(), 90);

    // Range covering nearly all rows -> full scan.
    let all_range = engine
        .execute_sql("SELECT id FROM items WHERE score >= 0;")
        .unwrap();
    assert_eq!(plan_of(&all_range[0]), ScanPlan::FullTableScan);
    assert_eq!(rows_of(&all_range[0]).len(), 100);

    // Selective range/IN/BETWEEN -> index range scan when stats are present.
    let selective_range = engine
        .execute_sql("SELECT id FROM items WHERE score BETWEEN 97 AND 99 ORDER BY id;")
        .unwrap();
    assert_eq!(
        plan_of(&selective_range[0]),
        ScanPlan::IndexRangeScan("idx_items_score".into())
    );
    assert_eq!(
        rows_of(&selective_range[0]),
        &vec![
            vec![Value::Int(97)],
            vec![Value::Int(98)],
            vec![Value::Int(99)]
        ]
    );

    let selective_in = engine
        .execute_sql("SELECT id FROM items WHERE score IN (1, 2, 3) ORDER BY id;")
        .unwrap();
    assert_eq!(
        plan_of(&selective_in[0]),
        ScanPlan::IndexRangeScan("idx_items_score".into())
    );
    assert_eq!(
        rows_of(&selective_in[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)]
        ]
    );

    // Non-selective IN list spanning many values -> full scan.
    let all_in = engine
        .execute_sql(
            "SELECT id FROM items WHERE score IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70);",
        )
        .unwrap();
    assert_eq!(plan_of(&all_in[0]), ScanPlan::FullTableScan);
    assert_eq!(rows_of(&all_in[0]).len(), 70);

    // LIKE prefix selectivity uses the text histogram and enables an index range scan.
    let like_prefix = engine
        .execute_sql("SELECT id FROM items WHERE code LIKE 'row-099%';")
        .unwrap();
    assert_eq!(
        plan_of(&like_prefix[0]),
        ScanPlan::IndexRangeScan("idx_items_code".into())
    );
    assert_eq!(rows_of(&like_prefix[0]), &vec![vec![Value::Int(99)]]);

    let like_wild = engine
        .execute_sql("SELECT id FROM items WHERE code LIKE '%';")
        .unwrap();
    assert_eq!(plan_of(&like_wild[0]), ScanPlan::FullTableScan);
    assert_eq!(rows_of(&like_wild[0]).len(), 100);

    // Primary key and unique constraints keep their dedicated cheap paths.
    let pk = engine
        .execute_sql("SELECT id FROM items WHERE id = 42;")
        .unwrap();
    assert_eq!(plan_of(&pk[0]), ScanPlan::PrimaryKeyLookup);
    assert_eq!(rows_of(&pk[0]), &vec![vec![Value::Int(42)]]);

    let pk_range = engine
        .execute_sql("SELECT id FROM items WHERE id BETWEEN 2 AND 4 ORDER BY id;")
        .unwrap();
    assert_eq!(plan_of(&pk_range[0]), ScanPlan::PrimaryKeyRangeScan);
    assert_eq!(
        rows_of(&pk_range[0]),
        &vec![
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)]
        ]
    );

    // Without stats, fallback heuristics still select the index for equality.
    engine.execute_sql("DROP TABLE items;").unwrap();
}

#[test]
fn planner_falls_back_when_stats_absent() {
    let mut env = SimEnv::new(8824, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "stats_fallback").unwrap();
    let mut values = String::new();
    for i in 1..=20 {
        if i > 1 {
            values.push(',');
        }
        values.push_str(&format!("({i}, {})", i * 10));
    }
    engine
        .execute_sql(&format!(
            "CREATE TABLE t (id INT PRIMARY KEY, score INT NOT NULL);
             CREATE INDEX idx_t_score ON t (score);
             INSERT INTO t VALUES {values};"
        ))
        .unwrap();
    // Absent stats: old row-count heuristics apply (20 rows -> score = 150 uses index).
    let eq = engine
        .execute_sql("SELECT id FROM t WHERE score = 150;")
        .unwrap();
    assert_eq!(plan_of(&eq[0]), ScanPlan::IndexScan("idx_t_score".into()));
    // Range >= 170 uses old 0.33 heuristic -> 7 rows estimated -> index.
    let range = engine
        .execute_sql("SELECT id FROM t WHERE score >= 170;")
        .unwrap();
    assert_eq!(
        plan_of(&range[0]),
        ScanPlan::IndexRangeScan("idx_t_score".into())
    );

    engine.execute_sql("ANALYZE t;").unwrap();
    // Stats reveal score >= 170 matches only 4/20 rows: still index.
    assert_eq!(
        plan_of(
            &engine
                .execute_sql("SELECT id FROM t WHERE score >= 170;")
                .unwrap()[0]
        ),
        ScanPlan::IndexRangeScan("idx_t_score".into())
    );
    // score >= 10 matches all 20 rows: full scan wins with stats.
    assert_eq!(
        plan_of(
            &engine
                .execute_sql("SELECT id FROM t WHERE score >= 10;")
                .unwrap()[0]
        ),
        ScanPlan::FullTableScan
    );

    // Explicitly deleting stats restores the row-count fallback behavior.
    engine.delete_table_stats("t").unwrap();
    assert_eq!(
        plan_of(
            &engine
                .execute_sql("SELECT id FROM t WHERE score >= 10;")
                .unwrap()[0]
        ),
        ScanPlan::IndexRangeScan("idx_t_score".into())
    );
}

#[test]
fn drop_rename_and_drop_column_clean_up_stats() {
    let mut env = SimEnv::new(8825, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "stats_cleanup").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);
             INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y');
             ANALYZE t;",
        )
        .unwrap();
    let id = engine.get_table("t").unwrap().id;
    let stats = engine.load_table_stats("t").unwrap().unwrap();
    assert!(stats.columns.contains_key("a"));
    assert!(stats.columns.contains_key("b"));

    // RENAME COLUMN moves the stats entry to the new name.
    engine
        .execute_sql("ALTER TABLE t RENAME COLUMN a TO alpha;")
        .unwrap();
    let renamed = engine.load_table_stats("t").unwrap().unwrap();
    assert!(!renamed.columns.contains_key("a"));
    let alpha = renamed.column("alpha").unwrap();
    assert_eq!(alpha.min, Some(Value::Int(10)));
    assert_eq!(alpha.max, Some(Value::Int(20)));

    // DROP COLUMN removes only that column's stats.
    engine.execute_sql("ALTER TABLE t DROP COLUMN b;").unwrap();
    let after_drop_col = engine.load_table_stats("t").unwrap().unwrap();
    assert!(!after_drop_col.columns.contains_key("b"));
    assert!(after_drop_col.columns.contains_key("alpha"));

    // DROP TABLE removes the reserved stats key entirely.
    engine.execute_sql("DROP TABLE t;").unwrap();
    assert!(engine
        .store()
        .get(&codec::column_stats_key(id))
        .unwrap()
        .is_none());
    assert!(engine
        .store()
        .get(&codec::table_stats_key(id))
        .unwrap()
        .is_none());
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY);")
        .unwrap();
    assert!(engine.load_table_stats("t").unwrap().is_none());
}

#[test]
fn dml_stats_invalidation_and_join_helpers_are_deterministic() {
    let mut env = SimEnv::new(8826, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "stats_helper").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE l (id INT PRIMARY KEY, k INT);
             CREATE TABLE r (id INT PRIMARY KEY, k INT);
             INSERT INTO l VALUES (1, 10), (2, 10), (3, 20);
             INSERT INTO r VALUES (1, 10), (2, 20), (3, 20), (4, 30);
             ANALYZE l;
             ANALYZE r;",
        )
        .unwrap();
    let l = engine.load_table_stats("l").unwrap().unwrap();
    let r = engine.load_table_stats("r").unwrap().unwrap();
    let rows = axion_schema::estimate_join_rows(&l, "k", &r, "k").unwrap();
    assert_eq!(rows, 3.0 * 4.0 / 3.0);
    assert_eq!(l.estimate_group_count(&["k"]), Some(2));

    // Crash after invalidation keeps stats absent and row count persisted.
    drop(engine);
    env.crash();
    let mut engine = TableEngine::open(&mut env, "stats_helper").unwrap();
    engine.execute_sql("INSERT INTO l VALUES (4, 30);").unwrap();
    drop(engine);
    env.crash();
    let engine = TableEngine::open(&mut env, "stats_helper").unwrap();
    assert!(engine.load_table_stats("l").unwrap().is_none());
    assert_eq!(engine.table_row_count("l").unwrap(), 4);
    // Other table's stats are unaffected.
    assert!(engine.load_table_stats("r").unwrap().is_some());
    let _ = TableStats::decode(&engine.load_table_stats("r").unwrap().unwrap().encode()).unwrap();
}
