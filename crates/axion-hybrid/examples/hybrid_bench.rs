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
use axion_schema::Value;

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

struct Workload {
    name: &'static str,
    query: AnalyticalQuery,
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

    println!(
        "rows={} repeat={} seed={} insert_ms={:.2} refresh_ms={:.2} segment_bytes={}",
        rows, repeat, seed, insert_ms, refresh_ms, manifest.segment_len
    );
    println!("workload | result_rows | checksum | row p50 (us) | row p95 | row p99 | col p50 (us) | col p95 | col p99 | speedup p50");
    for (name, result_rows, checksum, rp50, rp95, rp99, cp50, cp95, cp99) in &results {
        println!(
            "{name} | {result_rows} | {checksum:016x} | {rp50:.1} | {rp95:.1} | {rp99:.1} | {cp50:.1} | {cp95:.1} | {cp99:.1} | {:.2}x",
            if *cp50 > 0.0 { *rp50 / *cp50 } else { 0.0 }
        );
    }
    if let Some(path) = json_out {
        let mut json = String::new();
        json.push_str(&format!(
            "{{\"rows\":{},\"repeat\":{},\"seed\":{},\"insert_ms\":{:.3},\"refresh_ms\":{:.3},\"segment_bytes\":{},\"ok\":{},\"workloads\":[",
            rows, repeat, seed, insert_ms, refresh_ms, manifest.segment_len, ok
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
        json.push_str("]}\n");
        std::fs::write(&path, json).expect("write json");
    }

    drop(hybrid);
    let _ = std::fs::remove_dir_all(&dir);
    if !ok {
        std::process::exit(1);
    }
}
