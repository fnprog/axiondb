//! Release benchmark: row path vs materialized .axcol columnar path for filtering,
//! grouped aggregation, global aggregate, and top-K on a deterministic dataset.
//!
//! Usage (edge example; uses OsEnv + wall-clock timers only for measurement):
//!   cargo run --release -p axion-hybrid --example hybrid_bench -- --rows 100000 --repeat 20
//!   cargo run --release -p axion-hybrid --example hybrid_bench -- --rows 1000 --repeat 5 --json-out /tmp/hybrid-bench.json

use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use axion_hal::OsEnv;
use axion_hybrid::{
    AggFunc, AnalyticalQuery, ColumnPredicate, FilterExpr, HybridTable, ReadConsistency, ReadPath,
    SortKey,
};
use axion_schema::{ColumnType, QueryResult, Value};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn fnv_u64(hash: &mut u64, value: u64) {
    for b in value.to_le_bytes() {
        *hash ^= b as u64;
        *hash = hash.wrapping_mul(FNV_PRIME);
    }
}

fn rows_checksum(rows: &[Vec<Value>]) -> u64 {
    let mut hash = FNV_OFFSET;
    fnv_u64(&mut hash, rows.len() as u64);
    for row in rows {
        for value in row {
            match value {
                Value::Null => fnv_u64(&mut hash, 0),
                Value::Int(v) => fnv_u64(&mut hash, *v as u64),
                Value::Float(v) => fnv_u64(&mut hash, v.to_bits()),
                Value::Bool(v) => fnv_u64(&mut hash, u64::from(*v)),
                Value::Text(v) => {
                    fnv_u64(&mut hash, v.len() as u64);
                    for b in v.as_bytes() {
                        hash ^= *b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                }
                Value::Blob(v) => {
                    fnv_u64(&mut hash, v.len() as u64);
                    for b in v {
                        hash ^= *b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                }
                Value::Date(v) => fnv_u64(&mut hash, *v as u32 as u64),
                Value::Timestamp(v) => fnv_u64(&mut hash, *v as u64),
                Value::TimestampTz(v) => fnv_u64(&mut hash, *v as u64),
                Value::Uuid(v) => {
                    for b in v {
                        hash ^= *b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                }
                Value::Jsonb(v) => {
                    let s = v.to_json_string();
                    fnv_u64(&mut hash, s.len() as u64);
                    for b in s.as_bytes() {
                        hash ^= *b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                }
                Value::Array(items) => {
                    let s = format!("{items:?}");
                    fnv_u64(&mut hash, s.len() as u64);
                    for b in s.as_bytes() {
                        hash ^= *b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                }
                Value::Inet(a) => {
                    fnv_u64(&mut hash, a.family as u64);
                    for b in a.addr {
                        hash ^= b as u64;
                        hash = hash.wrapping_mul(FNV_PRIME);
                    }
                    fnv_u64(&mut hash, a.prefix as u64);
                }
            }
        }
    }
    hash
}

fn percentile(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)] as f64
}

#[derive(Clone)]
struct Workload {
    name: &'static str,
    query: AnalyticalQuery,
}

struct SqlWorkload {
    name: &'static str,
    sql: &'static str,
}

fn sql_rows(
    hybrid: &mut HybridTable<OsEnv>,
    sql: &str,
) -> (Vec<(String, ColumnType)>, Vec<Vec<Value>>) {
    let results = hybrid.execute_sql(sql).expect("row sql");
    match results.into_iter().next().expect("one result") {
        QueryResult::Rows { columns, rows, .. } => (columns, rows),
        QueryResult::Command { tag } => panic!("unexpected command {tag}"),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut rows: usize = 100_000;
    let mut repeat: usize = 20;
    let mut seed: u64 = 42;
    let mut json_out: Option<PathBuf> = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--rows" => {
                i += 1;
                rows = args[i].parse().expect("rows");
            }
            "--repeat" => {
                i += 1;
                repeat = args[i].parse().expect("repeat");
            }
            "--seed" => {
                i += 1;
                seed = args[i].parse().expect("seed");
            }
            "--json-out" => {
                i += 1;
                json_out = Some(PathBuf::from(&args[i]));
            }
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }
    let repeat = repeat.max(1);

    let dir = std::env::temp_dir().join(format!("axion-hybrid-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let env = OsEnv::new(dir.clone()).expect("OsEnv");
    let mut hybrid = HybridTable::open(env, "bench", "events").expect("open hybrid");
    hybrid
        .execute_sql(
            "CREATE TABLE events (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                val INT NOT NULL,
                score FLOAT NOT NULL,
                name TEXT NOT NULL
            );",
        )
        .expect("create table");

    let mut rng = seed ^ 0x1234_5678_9abc_def0;
    let mut data = Vec::with_capacity(rows);
    for id in 1..=rows as i64 {
        let r1 = splitmix64(&mut rng);
        let r2 = splitmix64(&mut rng);
        let grp = (r1 % 64) as i64;
        let val = (r2 % 1_000_000) as i64;
        let score = (r1 % 100_000) as f64 / 100.0;
        let name = format!("event-{id:08}-{:016x}", r2);
        data.push(vec![
            Value::Int(id),
            Value::Int(grp),
            Value::Int(val),
            Value::Float(score),
            Value::Text(name),
        ]);
    }
    let insert_start = Instant::now();
    hybrid
        .engine_mut()
        .insert_rows("events", data)
        .expect("insert");
    let insert_ms = insert_start.elapsed().as_secs_f64() * 1000.0;

    let refresh_start = Instant::now();
    let manifest = hybrid.refresh().expect("refresh");
    let refresh_ms = refresh_start.elapsed().as_secs_f64() * 1000.0;
    assert!(hybrid.verify_projection().expect("verify").matches);

    let grp_idx = 1usize;
    let val_idx = 2usize;
    let workloads = vec![
        Workload {
            name: "filter_projection",
            query: AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into(), "score".into()]),
                filter: Some(FilterExpr::And(vec![
                    FilterExpr::Pred(ColumnPredicate::Eq(grp_idx, Value::Int(7))),
                    FilterExpr::Pred(ColumnPredicate::Ge(val_idx, Value::Int(500_000))),
                ])),
                ..AnalyticalQuery::default()
            },
        },
        Workload {
            name: "group_by_aggregate",
            query: AnalyticalQuery {
                group_by: vec![grp_idx],
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_idx),
                    AggFunc::Min(val_idx),
                    AggFunc::Max(val_idx),
                    AggFunc::Avg(val_idx),
                ],
                ..AnalyticalQuery::default()
            },
        },
        Workload {
            name: "global_filtered_aggregate",
            query: AnalyticalQuery {
                filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(
                    val_idx,
                    Value::Int(900_000),
                ))),
                aggregates: vec![
                    AggFunc::Count,
                    AggFunc::Sum(val_idx),
                    AggFunc::Min(val_idx),
                    AggFunc::Max(val_idx),
                    AggFunc::Avg(val_idx),
                ],
                ..AnalyticalQuery::default()
            },
        },
        Workload {
            name: "top_k_100",
            query: AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into(), "name".into()]),
                order_by: vec![SortKey::desc(1), SortKey::asc(0)],
                limit: Some(100),
                ..AnalyticalQuery::default()
            },
        },
    ];

    let mut results = Vec::new();
    let mut ok = true;
    for workload in &workloads {
        // Verify both paths agree before timing.
        let row_check = hybrid
            .analytical_scan(&workload.query, ReadConsistency::Row)
            .expect("row check");
        let col_check = hybrid
            .analytical_scan(&workload.query, ReadConsistency::Columnar)
            .expect("columnar check");
        assert_eq!(row_check.path, ReadPath::Row);
        assert_eq!(col_check.path, ReadPath::Columnar);
        if row_check.rows != col_check.rows {
            eprintln!("MISMATCH in {}", workload.name);
            ok = false;
        }
        let expected_checksum = rows_checksum(&row_check.rows);
        let result_rows = row_check.rows.len();

        let mut row_samples = Vec::with_capacity(repeat);
        let mut col_samples = Vec::with_capacity(repeat);
        // Warm up page cache / branch predictors outside the timed samples.
        for _ in 0..2 {
            black_box(
                hybrid
                    .analytical_scan(&workload.query, ReadConsistency::Row)
                    .expect("row warmup"),
            );
            black_box(
                hybrid
                    .analytical_scan(&workload.query, ReadConsistency::Columnar)
                    .expect("col warmup"),
            );
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = hybrid
                .analytical_scan(&workload.query, ReadConsistency::Row)
                .expect("row timed");
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            row_samples.push(elapsed as u64);
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = hybrid
                .analytical_scan(&workload.query, ReadConsistency::Columnar)
                .expect("columnar timed");
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            col_samples.push(elapsed as u64);
        }
        row_samples.sort_unstable();
        col_samples.sort_unstable();
        let row_p50 = percentile(&row_samples, 50.0);
        let col_p50 = percentile(&col_samples, 50.0);
        results.push((
            workload.name,
            result_rows,
            expected_checksum,
            row_p50,
            percentile(&row_samples, 95.0),
            percentile(&row_samples, 99.0),
            col_p50,
            percentile(&col_samples, 95.0),
            percentile(&col_samples, 99.0),
        ));
    }

    let sql_workloads = vec![
        SqlWorkload {
            name: "sql_filter_projection",
            sql: "SELECT id, val, score FROM events WHERE grp = 7 AND val >= 500000;",
        },
        SqlWorkload {
            name: "sql_group_by_aggregate",
            sql: "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM events GROUP BY grp ORDER BY grp;",
        },
        SqlWorkload {
            name: "sql_global_filtered_aggregate",
            sql: "SELECT COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM events WHERE val >= 900000;",
        },
        SqlWorkload {
            name: "sql_top_k_100",
            sql: "SELECT id, val, name FROM events ORDER BY val DESC, id ASC LIMIT 100;",
        },
        SqlWorkload {
            name: "sql_or_not_filter",
            sql: "SELECT id, val FROM events WHERE (grp = 7 OR grp = 8) AND NOT (val < 100000) ORDER BY id LIMIT 100;",
        },
        SqlWorkload {
            name: "sql_distinct_offset",
            sql: "SELECT DISTINCT grp FROM events ORDER BY grp LIMIT 10 OFFSET 5;",
        },
        SqlWorkload {
            name: "sql_group_having",
            sql: "SELECT grp, COUNT(*), SUM(val), AVG(score) FROM events GROUP BY grp HAVING COUNT(*) > 100 ORDER BY grp LIMIT 10;",
        },
        SqlWorkload {
            name: "sql_expression_projection",
            sql: "SELECT id, val + 1 AS bumped, lower(name) AS lname, CASE WHEN grp = 1 THEN 'one' ELSE 'other' END AS tag, CAST(val AS TEXT) AS vtext FROM events WHERE val >= 900000 ORDER BY id LIMIT 10;",
        },
        SqlWorkload {
            name: "sql_in_between_like",
            sql: "SELECT id, grp FROM events WHERE (grp BETWEEN 1 AND 3 OR grp IN (7, 8)) AND name LIKE 'event-000%' ORDER BY id LIMIT 20;",
        },
        SqlWorkload {
            name: "sql_group_expr_distinct",
            sql: "SELECT CASE WHEN grp < 32 THEN 'low' ELSE 'high' END AS bucket, COUNT(*), COUNT(val), COUNT(DISTINCT grp), SUM(val) FROM events GROUP BY CASE WHEN grp < 32 THEN 'low' ELSE 'high' END ORDER BY bucket;",
        },
    ];
    let mut sql_results = Vec::new();
    for workload in &sql_workloads {
        let (row_columns, row_rows) = sql_rows(&mut hybrid, workload.sql);
        let col_check = hybrid
            .query_sql(workload.sql)
            .unwrap_or_else(|e| panic!("hybrid query {} failed: {e}", workload.name));
        if col_check.path != ReadPath::Columnar {
            eprintln!(
                "ROUTING MISMATCH in {}: path={:?} reason={:?} fallback={:?}",
                workload.name, col_check.path, col_check.reason, col_check.fallback_reason
            );
            ok = false;
        }
        if row_columns != col_check.columns || row_rows != col_check.rows {
            eprintln!("SQL MISMATCH in {}", workload.name);
            ok = false;
        }
        let expected_checksum = rows_checksum(&row_rows);
        let result_rows = row_rows.len();
        let mut row_samples = Vec::with_capacity(repeat);
        let mut col_samples = Vec::with_capacity(repeat);
        for _ in 0..2 {
            black_box(sql_rows(&mut hybrid, workload.sql));
            black_box(hybrid.query_sql(workload.sql).expect("sql warmup"));
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = sql_rows(&mut hybrid, workload.sql);
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            row_samples.push(elapsed as u64);
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = hybrid.query_sql(workload.sql).expect("sql timed");
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            col_samples.push(elapsed as u64);
        }
        row_samples.sort_unstable();
        col_samples.sort_unstable();
        let row_p50 = percentile(&row_samples, 50.0);
        let col_p50 = percentile(&col_samples, 50.0);
        sql_results.push((
            workload.name,
            result_rows,
            expected_checksum,
            row_p50,
            percentile(&row_samples, 95.0),
            percentile(&row_samples, 99.0),
            col_p50,
            percentile(&col_samples, 95.0),
            percentile(&col_samples, 99.0),
        ));
    }

    if let Ok(stats) = hybrid.stats() {
        println!(
            "warm_stats | seg_pruned={} rg_pruned={} rg_scanned={} cols_decoded={}",
            stats.warm_segments_pruned,
            stats.warm_row_groups_pruned,
            stats.warm_row_groups_scanned,
            stats.warm_columns_decoded
        );
    }

    // Incremental append refresh vs full compaction on 1,000 appended rows.
    let append_count: i64 = 1_000;
    let append_start = Instant::now();
    let mut appended = Vec::with_capacity(append_count as usize);
    for offset in 1..=append_count {
        let id = rows as i64 + offset;
        let r1 = splitmix64(&mut rng);
        let r2 = splitmix64(&mut rng);
        appended.push(vec![
            Value::Int(id),
            Value::Int((r1 % 64) as i64),
            Value::Int((r2 % 1_000_000) as i64),
            Value::Float((r1 % 100_000) as f64 / 100.0),
            Value::Text(format!("event-{id:08}-{:016x}", r2)),
        ]);
    }
    hybrid
        .engine_mut()
        .insert_rows("events", appended)
        .expect("insert append rows");
    let append_insert_ms = append_start.elapsed().as_secs_f64() * 1000.0;
    let inc_start = Instant::now();
    let inc_manifest = hybrid
        .refresh_incremental()
        .expect("incremental refresh")
        .unwrap_or_else(|| panic!("ordered append should be incrementally materializable"));
    let incremental_refresh_ms = inc_start.elapsed().as_secs_f64() * 1000.0;
    let incremental_ok = hybrid.verify_projection().expect("verify incremental").matches;
    let incremental_segments = inc_manifest.segments.len();
    let incremental_bytes = inc_manifest.segments.last().map_or(0, |s| s.len);
    let full_start = Instant::now();
    hybrid.compact().expect("full refresh");
    let full_refresh_ms = full_start.elapsed().as_secs_f64() * 1000.0;
    let full_ok = hybrid.verify_projection().expect("verify compacted").matches;
    if !incremental_ok || !full_ok {
        ok = false;
    }

    #[cfg(feature = "lakehouse")]
    let cold_summary = {
        let cold_sql = "SELECT grp, COUNT(*), SUM(val) FROM events GROUP BY grp HAVING COUNT(*) > 100 ORDER BY grp;";
        let cold_start = Instant::now();
        let cold_manifest = hybrid.refresh_cold().expect("cold refresh");
        let cold_refresh_ms = cold_start.elapsed().as_secs_f64() * 1000.0;
        let cold_verify_ok = hybrid.verify_cold().expect("verify cold").matches;
        let mut cold_workloads = Vec::new();
        let mut cold_workload_defs = workloads.clone();
        cold_workload_defs.push(Workload {
            name: "row_group_prune",
            query: AnalyticalQuery {
                projection: Some(vec!["id".into(), "val".into()]),
                filter: Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(rows as i64)))),
                order_by: vec![SortKey::asc(0)],
                ..AnalyticalQuery::default()
            },
        });
        for workload in &cold_workload_defs {
            let row_check = hybrid
                .analytical_scan(&workload.query, ReadConsistency::Row)
                .expect("cold row check");
            let col_check = hybrid
                .analytical_scan(&workload.query, ReadConsistency::Columnar)
                .expect("cold col check");
            let cold_check = hybrid
                .analytical_scan(&workload.query, ReadConsistency::Cold)
                .expect("cold check");
            if cold_check.path != ReadPath::Cold
                || row_check.rows != col_check.rows
                || cold_check.rows != row_check.rows
            {
                eprintln!(
                    "COLD ANALYTICAL MISMATCH in {}: path={:?}",
                    workload.name, cold_check.path
                );
                ok = false;
            }
            let expected_checksum = rows_checksum(&row_check.rows);
            let result_rows = row_check.rows.len();
            let mut row_samples = Vec::with_capacity(repeat);
            let mut col_samples = Vec::with_capacity(repeat);
            let mut cold_samples = Vec::with_capacity(repeat);
            for _ in 0..2 {
                black_box(
                    hybrid
                        .analytical_scan(&workload.query, ReadConsistency::Row)
                        .expect("cold row warmup"),
                );
                black_box(
                    hybrid
                        .analytical_scan(&workload.query, ReadConsistency::Columnar)
                        .expect("cold col warmup"),
                );
                black_box(
                    hybrid
                        .analytical_scan(&workload.query, ReadConsistency::Cold)
                        .expect("cold warmup"),
                );
            }
            for _ in 0..repeat {
                let t = Instant::now();
                let res = hybrid
                    .analytical_scan(&workload.query, ReadConsistency::Row)
                    .expect("cold row timed");
                let elapsed = t.elapsed().as_secs_f64() * 1e6;
                black_box(res);
                row_samples.push(elapsed as u64);
            }
            for _ in 0..repeat {
                let t = Instant::now();
                let res = hybrid
                    .analytical_scan(&workload.query, ReadConsistency::Columnar)
                    .expect("cold col timed");
                let elapsed = t.elapsed().as_secs_f64() * 1e6;
                black_box(res);
                col_samples.push(elapsed as u64);
            }
            for _ in 0..repeat {
                let t = Instant::now();
                let res = hybrid
                    .analytical_scan(&workload.query, ReadConsistency::Cold)
                    .expect("cold timed");
                let elapsed = t.elapsed().as_secs_f64() * 1e6;
                black_box(res);
                cold_samples.push(elapsed as u64);
            }
            row_samples.sort_unstable();
            col_samples.sort_unstable();
            cold_samples.sort_unstable();
            let row_p50 = percentile(&row_samples, 50.0);
            let col_p50 = percentile(&col_samples, 50.0);
            let cold_p50 = percentile(&cold_samples, 50.0);
            let cache = hybrid.cold_cache_stats();
            println!(
                "cold_workload | {} | rows={} | checksum={:016x} | row p50={:.1} us | col p50={:.1} us | cold p50={:.1} us | cold/row={:.2}x | cold/col={:.2}x | cache_hits={} misses={} seg_pruned={} rg_pruned={} rg_scanned={} cols_decoded={} entries={} bytes={}",
                workload.name,
                result_rows,
                expected_checksum,
                row_p50,
                col_p50,
                cold_p50,
                if cold_p50 > 0.0 { row_p50 / cold_p50 } else { 0.0 },
                if cold_p50 > 0.0 { col_p50 / cold_p50 } else { 0.0 },
                cache.hits,
                cache.misses,
                cache.segments_pruned,
                cache.row_groups_pruned,
                cache.row_groups_scanned,
                cache.columns_decoded,
                cache.entries,
                cache.bytes
            );
            cold_workloads.push((
                workload.name,
                result_rows,
                expected_checksum,
                row_p50,
                percentile(&row_samples, 95.0),
                percentile(&row_samples, 99.0),
                col_p50,
                percentile(&col_samples, 95.0),
                percentile(&col_samples, 99.0),
                cold_p50,
                percentile(&cold_samples, 95.0),
                percentile(&cold_samples, 99.0),
            ));
        }
        let (row_columns, row_rows) = sql_rows(&mut hybrid, cold_sql);
        let cold_check = hybrid
            .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
            .expect("cold sql check");
        if cold_check.path != ReadPath::Cold
            || cold_check.columns != row_columns
            || cold_check.rows != row_rows
        {
            eprintln!("COLD SQL MISMATCH: path={:?}", cold_check.path);
            ok = false;
        }
        let mut row_samples = Vec::with_capacity(repeat);
        let mut cold_samples = Vec::with_capacity(repeat);
        for _ in 0..2 {
            black_box(sql_rows(&mut hybrid, cold_sql));
            black_box(
                hybrid
                    .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
                    .expect("cold warmup"),
            );
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = sql_rows(&mut hybrid, cold_sql);
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            row_samples.push(elapsed as u64);
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let res = hybrid
                .query_sql_with_consistency(cold_sql, ReadConsistency::Cold)
                .expect("cold timed");
            let elapsed = t.elapsed().as_secs_f64() * 1e6;
            black_box(res);
            cold_samples.push(elapsed as u64);
        }
        row_samples.sort_unstable();
        cold_samples.sort_unstable();
        let row_p50 = percentile(&row_samples, 50.0);
        let cold_p50 = percentile(&cold_samples, 50.0);
        if !cold_verify_ok {
            ok = false;
        }
        println!(
            "cold_sql | result_rows={} | checksum={:016x} | row_sql p50={:.1} us | cold p50={:.1} us | speedup={:.2}x",
            row_rows.len(),
            rows_checksum(&row_rows),
            row_p50,
            cold_p50,
            if cold_p50 > 0.0 { row_p50 / cold_p50 } else { 0.0 }
        );
        println!(
            "cold_refresh_ms={:.2} cold_snapshot_id={} cold_rows={} cold_verify_ok={}",
            cold_refresh_ms,
            cold_manifest.snapshot_id,
            cold_manifest.row_count,
            cold_verify_ok
        );
        (
            cold_refresh_ms,
            cold_manifest.snapshot_id,
            cold_p50,
            row_p50,
            cold_verify_ok,
            cold_workloads,
        )
    };

    println!(
        "rows={} repeat={} seed={} insert_ms={:.2} refresh_ms={:.2} segment_bytes={}",
        rows, repeat, seed, insert_ms, refresh_ms, manifest.total_segment_bytes()
    );
    println!("workload | result_rows | checksum | row p50 (us) | row p95 | row p99 | col p50 (us) | col p95 | col p99 | speedup p50");
    for (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99) in &results {
        println!(
            "{name} | {result_rows} | {checksum:016x} | {rp50:.1} | {rp95:.1} | {rp99:.1} | {cp50:.1} | {cp95:.1} | {cp99:.1} | {:.2}x",
            if *cp50 > 0.0 { *rp50 / *cp50 } else { 0.0 }
        );
    }
    println!("sql_workload | result_rows | checksum | row_sql p50 (us) | row_sql p95 | row_sql p99 | hybrid_sql p50 (us) | hybrid_sql p95 | hybrid_sql p99 | speedup p50");
    for (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99) in &sql_results {
        println!(
            "{name} | {result_rows} | {checksum:016x} | {rp50:.1} | {rp95:.1} | {rp99:.1} | {cp50:.1} | {cp95:.1} | {cp99:.1} | {:.2}x",
            if *cp50 > 0.0 { *rp50 / *cp50 } else { 0.0 }
        );
    }
    println!(
        "incremental_append_rows={} append_insert_ms={:.2} incremental_refresh_ms={:.2} incremental_segments={} incremental_delta_bytes={} full_refresh_ms={:.2} full_speedup={:.2}x incremental_ok={} full_ok={}",
        append_count,
        append_insert_ms,
        incremental_refresh_ms,
        incremental_segments,
        incremental_bytes,
        full_refresh_ms,
        if incremental_refresh_ms > 0.0 { full_refresh_ms / incremental_refresh_ms } else { 0.0 },
        incremental_ok,
        full_ok
    );
    let warm_stats = hybrid.stats().expect("hybrid stats");
    println!(
        "warm_row_group_counters | segments={} segment_bytes={} warm_segments_pruned={} warm_row_groups_scanned={} warm_row_groups_pruned={} warm_columns_decoded={}",
        warm_stats.manifest_segments,
        warm_stats.manifest_segment_bytes,
        warm_stats.warm_segments_pruned,
        warm_stats.warm_row_groups_scanned,
        warm_stats.warm_row_groups_pruned,
        warm_stats.warm_columns_decoded
    );
    if let Some(path) = json_out {
        let mut json = String::new();
        json.push_str(&format!(
            "{{\"rows\":{},\"repeat\":{},\"seed\":{},\"insert_ms\":{:.3},\"refresh_ms\":{:.3},\"segment_bytes\":{},\"ok\":{},\"incremental_append_rows\":{},\"incremental_refresh_ms\":{:.3},\"incremental_segments\":{},\"incremental_delta_bytes\":{},\"full_refresh_ms\":{:.3},\"workloads\":[",
            rows, repeat, seed, insert_ms, refresh_ms, manifest.total_segment_bytes(), ok,
            append_count, incremental_refresh_ms, incremental_segments, incremental_bytes,
            full_refresh_ms
        ));
        for (idx, (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99)) in
            results.iter().enumerate()
        {
            if idx > 0 {
                json.push(',');
            }
            json.push_str(&format!(
                "{{\"name\":\"{name}\",\"result_rows\":{},\"checksum\":\"{checksum:016x}\",\"row_p50_us\":{:.1},\"row_p95_us\":{:.1},\"row_p99_us\":{:.1},\"col_p50_us\":{:.1},\"col_p95_us\":{:.1},\"col_p99_us\":{:.1},\"speedup_p50\":{:.3}}}",
                result_rows,
                rp50,
                rp95,
                rp99,
                cp50,
                cp95,
                cp99,
                if *cp50 > 0.0 { *rp50 / *cp50 } else { 0.0 }
            ));
        }
        json.push_str("],\"sql_workloads\":[");
        for (idx, (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99)) in
            sql_results.iter().enumerate()
        {
            if idx > 0 {
                json.push(',');
            }
            json.push_str(&format!(
                "{{\"name\":\"{name}\",\"result_rows\":{},\"checksum\":\"{checksum:016x}\",\"row_sql_p50_us\":{:.1},\"row_sql_p95_us\":{:.1},\"row_sql_p99_us\":{:.1},\"hybrid_sql_p50_us\":{:.1},\"hybrid_sql_p95_us\":{:.1},\"hybrid_sql_p99_us\":{:.1},\"speedup_p50\":{:.3}}}",
                result_rows,
                rp50,
                rp95,
                rp99,
                cp50,
                cp95,
                cp99,
                if *cp50 > 0.0 { *rp50 / *cp50 } else { 0.0 }
            ));
        }
        #[cfg(feature = "lakehouse")]
        {
            json.push_str(&format!(
                "],\"cold_refresh_ms\":{:.3},\"cold_snapshot_id\":{},\"cold_sql_p50_us\":{:.1},\"cold_row_p50_us\":{:.1},\"cold_verify_ok\":{},\"cold_workloads\":[",
                cold_summary.0, cold_summary.1, cold_summary.2, cold_summary.3, cold_summary.4
            ));
            for (idx, (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99, cold50, cold95, cold99)) in
                cold_summary.5.iter().enumerate()
            {
                if idx > 0 {
                    json.push(',');
                }
                json.push_str(&format!(
                    "{{\"name\":\"{name}\",\"result_rows\":{},\"checksum\":\"{checksum:016x}\",\"row_p50_us\":{:.1},\"row_p95_us\":{:.1},\"row_p99_us\":{:.1},\"col_p50_us\":{:.1},\"col_p95_us\":{:.1},\"col_p99_us\":{:.1},\"cold_p50_us\":{:.1},\"cold_p95_us\":{:.1},\"cold_p99_us\":{:.1},\"cold_vs_row_p50\":{:.3},\"cold_vs_col_p50\":{:.3}}}",
                    result_rows,
                    rp50,
                    rp95,
                    rp99,
                    cp50,
                    cp95,
                    cp99,
                    cold50,
                    cold95,
                    cold99,
                    if *cold50 > 0.0 { *rp50 / *cold50 } else { 0.0 },
                    if *cold50 > 0.0 { *cp50 / *cold50 } else { 0.0 }
                ));
            }
            json.push_str("]}");
        }
        #[cfg(not(feature = "lakehouse"))]
        json.push_str("]}");
        json.push('\n');
        std::fs::write(&path, json).expect("write json");
    }

    drop(hybrid);
    let _ = std::fs::remove_dir_all(&dir);
    if !ok {
        std::process::exit(1);
    }
}
