use axion_hal::{FaultConfig, SimEnv};
use axion_hybrid::{HybridError, HybridTable, ReadConsistency, ReadPath, RouteReason};
use axion_schema::{QueryResult, Value};

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn row_sql(hybrid: &mut HybridTable<SimEnv>, sql: &str) -> (Vec<(String, axion_schema::ColumnType)>, Vec<Vec<Value>>) {
    let results = hybrid.execute_sql(sql).unwrap_or_else(|e| panic!("row sql failed {sql}: {e}"));
    match &results[0] {
        QueryResult::Rows { columns, rows, .. } => (columns.clone(), rows.clone()),
        other => panic!("expected rows for {sql}: {other:?}"),
    }
}

fn seed_values_rows() -> Vec<Vec<Value>> {
    let texts = [
        Some("alpha"),
        Some("beta"),
        Some("a_b"),
        Some("100%"),
        Some("gamma"),
        None,
        Some("ALPHA"),
        Some(" row "),
        Some("delta"),
        Some("omega"),
    ];
    (1..=30i64)
        .map(|id| {
            let mut t = texts[((id - 1) as usize) % texts.len()].map(|s| Value::Text(s.to_string()));
            if id == 30 {
                t = Some(Value::Text("".to_string()));
            }
            let i = if id % 7 == 0 {
                Value::Null
            } else {
                Value::Int((id % 11) - 4)
            };
            let f = if id % 9 == 0 {
                Value::Null
            } else {
                Value::Float((id as f64) * 0.25 - 2.0)
            };
            let b = if id % 8 == 0 {
                Value::Null
            } else {
                Value::Bool(id % 2 == 0)
            };
            let mut row = vec![
                Value::Int(id),
                i,
                f,
                b,
                t.unwrap_or(Value::Null),
            ];
            row.push(if id % 5 == 0 {
                Value::Null
            } else {
                Value::Date(19_723 + id as i32)
            });
            row.push(if id % 6 == 0 {
                Value::Null
            } else {
                Value::Timestamp(1_704_067_200_000_000 + id * 1_000)
            });
            row
        })
        .collect()
}

#[test]
fn broadened_sql_shapes_match_row_oracle_warm() {
    let env = sim_env(101);
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE t (
                id INT PRIMARY KEY,
                i INT,
                f FLOAT,
                b BOOL,
                t TEXT,
                d DATE,
                ts TIMESTAMP
            );",
        )
        .unwrap();
    hybrid
        .engine_mut()
        .insert_rows("t", seed_values_rows())
        .unwrap();
    hybrid.refresh().unwrap();

    let sqls = vec![
        "SELECT id, i + 1 AS plus, i * 2 - 3 AS arith, abs(i) AS a, round(f) AS r, lower(t) AS lt, upper(t) AS ut, length(t) AS len, concat(t, '!') AS c, substr(t, 1, 3) AS sub, trim(t) AS tr, coalesce(i, 0) AS co FROM t ORDER BY id;",
        "SELECT id, CASE i WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END AS cs, CASE WHEN i > 2 THEN 'big' WHEN i IS NULL THEN 'null' ELSE 'small' END AS cs2, CAST(i AS TEXT) AS istr, CAST(f AS INT) AS fint, CAST(i AS FLOAT) AS iflt FROM t ORDER BY id;",
        "SELECT id FROM t WHERE i + 1 >= 0 AND abs(i) BETWEEN 1 AND 4 ORDER BY id;",
        "SELECT id, t FROM t WHERE t LIKE 'a%' OR t LIKE '%ma' ORDER BY id;",
        "SELECT id FROM t WHERE t ILIKE 'ALPHA%' ORDER BY id;",
        "SELECT id FROM t WHERE t NOT LIKE '%a%' AND t IS NOT NULL ORDER BY id;",
        "SELECT id FROM t WHERE t LIKE 'a\\_b' ORDER BY id;",
        "SELECT id FROM t WHERE i IN (1, 3, 5, NULL) ORDER BY id;",
        "SELECT id FROM t WHERE i NOT IN (1, 3, NULL) ORDER BY id;",
        "SELECT id FROM t WHERE i BETWEEN -2 AND 3 ORDER BY id;",
        "SELECT id FROM t WHERE i NOT BETWEEN -2 AND 3 ORDER BY id;",
        "SELECT id, b FROM t WHERE b IS TRUE ORDER BY id;",
        "SELECT id, b FROM t WHERE b IS FALSE ORDER BY id;",
        "SELECT id, b FROM t WHERE b IS NOT TRUE ORDER BY id;",
        "SELECT id, b FROM t WHERE b IS NOT FALSE ORDER BY id;",
        "SELECT id FROM t WHERE i IS NULL OR (NOT (b IS TRUE) AND t IS NOT NULL) ORDER BY id;",
        "SELECT id FROM t WHERE CAST(i AS TEXT) = '3' OR lower(t) = 'alpha' ORDER BY id;",
        "SELECT id FROM t WHERE (i = 1 OR i = 3) AND t IN ('alpha', 'a_b', '100%') ORDER BY id;",
        "SELECT id FROM t WHERE t = '100%' ORDER BY id;",
        "SELECT id FROM t WHERE id > 5 AND NOT (i IN (1, 2) OR t LIKE 'b%') ORDER BY id;",
        "SELECT lower(t) AS lt, COUNT(*) AS n, COUNT(i) AS ni, COUNT(DISTINCT i) AS nd, SUM(i) AS s, AVG(i) AS av, MIN(i) AS mn, MAX(i) AS mx FROM t GROUP BY lower(t) HAVING COUNT(*) >= 1 AND SUM(i) IS NOT NULL ORDER BY lt;",
        "SELECT b, CASE WHEN b IS TRUE THEN 'T' ELSE 'F' END AS mark, COUNT(*) AS n FROM t GROUP BY b, CASE WHEN b IS TRUE THEN 'T' ELSE 'F' END ORDER BY b, mark;",
        "SELECT lower(t) AS lt, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 2 DESC, 1;",
        "SELECT lower(t) AS g, COUNT(*) AS n FROM t GROUP BY lower(t) HAVING n > 1 ORDER BY n DESC, g ASC;",
        "SELECT id FROM t ORDER BY i DESC, id ASC LIMIT 8;",
        "SELECT t AS name, i AS val FROM t ORDER BY val DESC, name ASC LIMIT 10;",
        "SELECT id, i FROM t ORDER BY 2 DESC, 1 ASC LIMIT 5;",
        "SELECT lower(t) AS lt FROM t ORDER BY lower(t) ASC, id DESC LIMIT 8;",
        "SELECT DISTINCT b, lower(t) AS lt FROM t ORDER BY b, lt;",
        "SELECT DISTINCT i FROM t ORDER BY i;",
        "SELECT grp_missing FROM t;",
    ];
    for sql in &sqls[..sqls.len() - 1] {
        let (row_cols, row_rows) = row_sql(&mut hybrid, sql);
        for consistency in [ReadConsistency::Auto, ReadConsistency::Columnar] {
            let res = hybrid
                .query_sql_with_consistency(sql, consistency)
                .unwrap_or_else(|e| panic!("routed {consistency:?} failed for {sql}: {e}"));
            assert_eq!(res.path, ReadPath::Columnar, "expected columnar for {sql}");
            assert_eq!(res.reason, RouteReason::ProjectionFresh, "{sql}");
            assert_eq!(res.columns, row_cols, "columns mismatch for {sql}");
            assert_eq!(res.rows, row_rows, "rows mismatch for {sql}");
            assert!(res.fallback_reason.is_none(), "{sql}");
        }
    }
    // Unknown column still routes to row SQL errors on Auto.
    let err = hybrid.query_sql(&sqls[sqls.len() - 1]).unwrap_err();
    assert!(matches!(err, HybridError::Schema(_)), "{err:?}");
}

#[test]
fn broadened_sql_pruning_late_materialization_and_join_fallback() {
    let env = sim_env(202);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, note TEXT);\n\
             CREATE TABLE other (id INT PRIMARY KEY, tag TEXT);",
        )
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=2050i64)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int((id / 1024) as i64),
                Value::Int(if id % 2 == 0 { 0 } else { 99 }),
                Value::Text(format!("note-{:04}", id)),
            ]
        })
        .collect();
    hybrid.engine_mut().insert_rows("items", rows).unwrap();
    hybrid.execute_sql("INSERT INTO other VALUES (1, 'x'), (2050, 'y');").unwrap();
    hybrid.refresh().unwrap();

    let before = hybrid.stats().unwrap();
    let (_, expected) = row_sql(
        &mut hybrid,
        "SELECT id, note FROM items WHERE id IN (2049, 2050) ORDER BY id;",
    );
    let res = hybrid
        .query_sql_with_consistency(
            "SELECT id, note FROM items WHERE id IN (2049, 2050) ORDER BY id;",
            ReadConsistency::Columnar,
        )
        .unwrap();
    assert_eq!(res.path, ReadPath::Columnar);
    assert_eq!(res.rows, expected);
    let after = hybrid.stats().unwrap();
    assert!(
        after.warm_row_groups_pruned - before.warm_row_groups_pruned >= 2,
        "before={before:?} after={after:?}"
    );
    assert_eq!(after.warm_row_groups_scanned - before.warm_row_groups_scanned, 1);
    assert_eq!(after.warm_columns_decoded - before.warm_columns_decoded, 2);

    let before = hybrid.stats().unwrap();
    let res = hybrid
        .query_sql_with_consistency(
            "SELECT id, note FROM items WHERE id BETWEEN 1025 AND 2048 ORDER BY id;",
            ReadConsistency::Columnar,
        )
        .unwrap();
    assert_eq!(res.rows.len(), 1024);
    let after = hybrid.stats().unwrap();
    assert!(after.warm_row_groups_pruned - before.warm_row_groups_pruned >= 2);
    assert_eq!(after.warm_row_groups_scanned - before.warm_row_groups_scanned, 1);

    let before = hybrid.stats().unwrap();
    let res = hybrid
        .query_sql_with_consistency(
            "SELECT id, note FROM items WHERE id = 999999 ORDER BY id;",
            ReadConsistency::Columnar,
        )
        .unwrap();
    assert!(res.rows.is_empty());
    let after = hybrid.stats().unwrap();
    assert_eq!(after.warm_row_groups_scanned - before.warm_row_groups_scanned, 0);
    assert!(
        after.warm_segments_pruned - before.warm_segments_pruned >= 1
            || after.warm_row_groups_pruned - before.warm_row_groups_pruned >= 3,
        "before={before:?} after={after:?}"
    );

    // LIKE / expression / distinct aggregate shapes execute on columnar with parity.
    for sql in [
        "SELECT id, note FROM items WHERE note LIKE 'note-204%' ORDER BY id;",
        "SELECT grp, COUNT(*), COUNT(note), COUNT(DISTINCT val), SUM(val) FROM items WHERE id > 2000 GROUP BY grp ORDER BY grp;",
        "SELECT id, grp + 1 AS g FROM items WHERE (CASE WHEN grp = 2 THEN val ELSE -1 END) = 0 ORDER BY id LIMIT 4;",
    ] {
        let (_, expected) = row_sql(&mut hybrid, sql);
        let res = hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(res.rows, expected, "{sql}");
    }

    // Joins between two hybrid tables fall back to the row engine by policy.
    let join = "SELECT i.id, o.tag FROM items i JOIN other o ON i.id = o.id ORDER BY i.id;";
    let (row_cols, row_rows) = row_sql(&mut hybrid, join);
    let routed = hybrid.query_sql(join).unwrap();
    assert_eq!(routed.path, ReadPath::Row);
    assert_eq!(routed.reason, RouteReason::SqlIneligible);
    assert!(routed.fallback_reason.is_some());
    assert_eq!(routed.columns, row_cols);
    assert_eq!(routed.rows, row_rows);
    assert!(matches!(
        hybrid
            .query_sql_with_consistency(join, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
}

#[cfg(feature = "lakehouse")]
#[test]
fn broadened_sql_cold_pushes_predicates_expressions_and_distinct_aggregates() {
    let env = sim_env(303);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, note TEXT);",
        )
        .unwrap();
    let rows: Vec<Vec<Value>> = (1..=2050i64)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int((id / 1024) as i64),
                Value::Int(if id % 2 == 0 { 0 } else { 99 }),
                Value::Text(format!("note-{:04}", id)),
            ]
        })
        .collect();
    hybrid.engine_mut().insert_rows("items", rows).unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();

    let sqls = [
        "SELECT id, note FROM items WHERE id IN (2049, 2050) ORDER BY id;",
        "SELECT id, note FROM items WHERE id BETWEEN 1025 AND 2048 ORDER BY id LIMIT 5;",
        "SELECT id, note FROM items WHERE note LIKE 'note-204%' ORDER BY id;",
        "SELECT id, CASE WHEN val = 0 THEN 'zero' ELSE 'big' END AS k FROM items WHERE id <= 4 ORDER BY id;",
        "SELECT grp, COUNT(*) AS n, COUNT(val) AS nv, COUNT(DISTINCT val) AS nd, SUM(val) AS s FROM items WHERE id > 2040 GROUP BY grp ORDER BY grp;",
        "SELECT id FROM items ORDER BY val DESC, id ASC LIMIT 4;",
    ];
    for sql in sqls {
        let (row_cols, row_rows) = row_sql(&mut hybrid, sql);
        let res = hybrid
            .query_sql_with_consistency(sql, ReadConsistency::Cold)
            .unwrap_or_else(|e| panic!("cold {sql}: {e}"));
        assert_eq!(res.path, ReadPath::Cold, "{sql}");
        assert_eq!(res.reason, RouteReason::ColdFresh, "{sql}");
        assert_eq!(res.columns, row_cols, "{sql}");
        assert_eq!(res.rows, row_rows, "{sql}");
    }
    let cache = hybrid.cold_cache_stats();
    assert!(
        cache.row_groups_scanned > 0 || cache.columns_decoded > 0,
        "{cache:?}"
    );
}
