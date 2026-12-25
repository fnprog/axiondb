//! Release benchmark: analytics facade/HTTP-path query execution through the hybrid warm/cold
//! router vs authoritative row SQL for broadened SELECT shapes.
//!
//! Usage: cargo run --release -p axion --features analytics,hybrid \
//!          --example analytics_bench -- --rows 100000 --repeat 10

use std::hint::black_box;
use std::time::Instant;

use axion::{Axion, ReadConsistency};

fn percentile(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)] as f64
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut rows_n: usize = 100_000;
    let mut repeat: usize = 10;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--rows" => {
                i += 1;
                rows_n = args[i].parse().expect("rows");
            }
            "--repeat" => {
                i += 1;
                repeat = args[i].parse().expect("repeat");
            }
            other => {
                eprintln!("unknown argument {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }
    let repeat = repeat.max(1);
    let mut db = Axion::open_memory_with_profile(42, "analytics,hybrid").expect("open");
    db.execute_sql(
        "CREATE TABLE events (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL);",
    )
    .unwrap();
    // Batch inserts keep setup fast; this edge example uses wall-clock timing only.
    let batch = 1000;
    let mut id = 1i64;
    while id <= rows_n as i64 {
        let mut stmt = String::from("INSERT INTO events VALUES ");
        for k in 0..batch {
            let cur = id + k;
            if cur > rows_n as i64 {
                break;
            }
            if k > 0 {
                stmt.push(',');
            }
            stmt.push_str(&format!(
                "({cur}, {}, {}, 'event-{:08}')",
                cur % 64,
                (cur * 37) % 1_000_000,
                cur
            ));
        }
        db.execute_sql(&stmt).unwrap();
        id += batch;
    }
    db.refresh_hybrid("events").unwrap();

    let sqls = [
        "SELECT id, val + 1 AS bumped, lower(name) AS n, CASE WHEN grp = 1 THEN 'one' ELSE 'other' END AS tag FROM events WHERE val >= 500000 ORDER BY id LIMIT 10;",
        "SELECT id, grp FROM events WHERE (grp BETWEEN 1 AND 3 OR grp IN (7, 8)) AND name LIKE 'event-0000%' ORDER BY id LIMIT 20;",
        "SELECT CASE WHEN grp < 32 THEN 'low' ELSE 'high' END AS bucket, COUNT(*), COUNT(val), COUNT(DISTINCT grp), SUM(val) FROM events GROUP BY CASE WHEN grp < 32 THEN 'low' ELSE 'high' END ORDER BY bucket;",
        "SELECT id, val FROM events WHERE id >= 99990 ORDER BY id;",
        "SELECT grp, COUNT(*) FROM events GROUP BY grp HAVING COUNT(*) > 100 ORDER BY grp LIMIT 10;",
    ];
    for sql in sqls {
        // Row SQL oracle via explicit row consistency.
        let routed_row = db
            .query_routed_with_consistency(sql, ReadConsistency::Row)
            .unwrap();
        let row_cols = routed_row.columns;
        let row_rows = routed_row.rows;
        let routed = db.analytics_query(sql).unwrap();
        assert_eq!(routed.columns, row_cols, "columns mismatch: {sql}");
        assert_eq!(routed.rows, row_rows, "rows mismatch: {sql}");
        let mut row_samples = Vec::with_capacity(repeat);
        let mut ana_samples = Vec::with_capacity(repeat);
        for _ in 0..2 {
            black_box(db.query_routed(sql).unwrap());
            black_box(db.analytics_query(sql).unwrap());
        }
        for _ in 0..repeat {
            let t = Instant::now();
            black_box(db.query_routed_with_consistency(sql, ReadConsistency::Row).unwrap());
            row_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
        }
        for _ in 0..repeat {
            let t = Instant::now();
            black_box(db.analytics_query(sql).unwrap());
            ana_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
        }
        row_samples.sort_unstable();
        ana_samples.sort_unstable();
        let row_p50 = percentile(&row_samples, 50.0);
        let ana_p50 = percentile(&ana_samples, 50.0);
        println!(
            "analytics_query | rows={} | path={:?} | row_p50={:.1}us | analytics_p50={:.1}us | speedup={:.2}x | sql={}",
            row_rows.len(),
            routed.route_path,
            row_p50,
            ana_p50,
            if ana_p50 > 0.0 { row_p50 / ana_p50 } else { 0.0 },
            sql
        );
    }
}
