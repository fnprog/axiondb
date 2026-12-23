//! Small std-only benchmark/demo for `axion-parallel`.
//!
//! Usage: `cargo run --release -p axion-parallel --bin axion-parallel-bench [rows]`
//!
//! Demonstrates parallel row filter + aggregate and parallel index/hash join probes,
//! printing average timings and checking that result digests are identical across
//! 1, 2, 4, and 8 threads.

use std::hint::black_box;
use std::time::{Duration, Instant};

use axion_parallel::{
    par_hash_join_probe, par_index_join_probe, par_row_aggregate, par_row_filter, HashIndex,
    ParallelConfig, Row, RowIndex,
};
use axion_schema::Value;

fn fnv_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn digest_values(values: &[Value]) -> u64 {
    let text = format!("{values:?}");
    fnv_update(0xcbf29ce484222325, text.as_bytes())
}

fn digest_pairs(pairs: &[(usize, usize)]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for &(probe, build) in pairs {
        hash = fnv_update(hash, &probe.to_le_bytes());
        hash = fnv_update(hash, &build.to_le_bytes());
    }
    hash
}

fn avg_duration(total: Duration, repeats: u32) -> Duration {
    total / repeats
}

fn main() {
    let rows: usize = std::env::args()
        .nth(1)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(600_000)
        .max(1000);
    let repeats = 3u32;
    let threads_to_test = [1usize, 2, 4, 8];
    let chunk_size = 4096;

    println!(
        "axion-parallel benchmark: rows={rows}, chunk_size={chunk_size}, repeats={repeats} (avg ms)"
    );

    let data: Vec<Row> = (0..rows)
        .map(|i| {
            vec![
                Value::Int(i as i64),
                Value::Int((i % 97) as i64),
                Value::Float((i % 1000) as f64 * 0.1),
            ]
        })
        .collect();
    let aggs = [
        axion_columnar::AggFunc::Count,
        axion_columnar::AggFunc::Sum(0),
        axion_columnar::AggFunc::Min(1),
        axion_columnar::AggFunc::Max(1),
        axion_columnar::AggFunc::Avg(2),
    ];
    let predicate = |row: &[Value]| -> bool {
        let id = match row.first() {
            Some(Value::Int(id)) => *id as u64,
            _ => return false,
        };
        let score = match row.get(2) {
            Some(Value::Float(score)) => *score,
            _ => return false,
        };
        let mut x = id ^ 0x9e37_79b9_7f4a_7c15;
        for _ in 0..4 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
        }
        x % 11 == 0 && score > 25.0
    };

    // Build join inputs once (build side is not part of probe timing).
    let build_rows: usize = (rows / 12).max(256);
    let build_rows_vec: Vec<Row> = (0..build_rows)
        .map(|i| {
            vec![
                Value::Int((i % (build_rows * 2)) as i64),
                Value::Int(i as i64),
            ]
        })
        .collect();
    let row_index = RowIndex::build(&build_rows_vec, 0);
    let build_keys: Vec<i64> = (0..build_rows)
        .map(|i| (i % (build_rows * 2)) as i64)
        .collect();
    let hash_index = HashIndex::from_slice(&build_keys);
    let probe_rows_vec: Vec<Row> = (0..rows)
        .map(|i| vec![Value::Int((i % (build_rows * 3)) as i64)])
        .collect();
    let probe_keys: Vec<i64> = (0..rows).map(|i| (i % (build_rows * 3)) as i64).collect();

    let mut filter_digest: Option<u64> = None;
    let mut filter_baseline: Option<Duration> = None;
    println!("\n-- parallel filter + aggregate --");
    for threads in threads_to_test {
        let cfg = ParallelConfig::new(threads, chunk_size);
        let start = Instant::now();
        let mut last_len = 0usize;
        let mut last_agg = Vec::new();
        for _ in 0..repeats {
            let filtered = black_box(par_row_filter(&data, &cfg, predicate).unwrap());
            let agg = black_box(par_row_aggregate(&filtered, &cfg, &aggs).unwrap());
            last_len = filtered.len();
            last_agg = agg;
        }
        let elapsed = avg_duration(start.elapsed(), repeats);
        let baseline = *filter_baseline.get_or_insert(elapsed);
        let speedup = baseline.as_secs_f64() / elapsed.as_secs_f64().max(1e-12);
        let mut digest = fnv_update(0xcbf29ce484222325, &(last_len as u64).to_le_bytes());
        digest = fnv_update(digest, &digest_values(&last_agg).to_le_bytes());
        match filter_digest {
            Some(expected) if expected != digest => {
                panic!("filter+aggregate digest mismatch for {threads} threads");
            }
            _ => filter_digest = Some(digest),
        }
        println!(
            "threads={threads:>2}  avg={:>8.3} ms  speedup={speedup:>5.2}x  matches={last_len}  digest={digest:016x}",
            elapsed.as_secs_f64() * 1000.0
        );
    }

    let mut row_join_digest: Option<u64> = None;
    let mut row_join_baseline: Option<Duration> = None;
    println!("\n-- parallel row index join probe --");
    for threads in threads_to_test {
        let cfg = ParallelConfig::new(threads, chunk_size);
        let start = Instant::now();
        let mut last_pairs = Vec::new();
        for _ in 0..repeats {
            last_pairs =
                black_box(par_index_join_probe(&row_index, &probe_rows_vec, 0, &cfg).unwrap());
        }
        let elapsed = avg_duration(start.elapsed(), repeats);
        let baseline = *row_join_baseline.get_or_insert(elapsed);
        let speedup = baseline.as_secs_f64() / elapsed.as_secs_f64().max(1e-12);
        let digest = digest_pairs(&last_pairs);
        match row_join_digest {
            Some(expected) if expected != digest => {
                panic!("row index join digest mismatch for {threads} threads");
            }
            _ => row_join_digest = Some(digest),
        }
        println!(
            "threads={threads:>2}  avg={:>8.3} ms  speedup={speedup:>5.2}x  matches={}  digest={digest:016x}",
            elapsed.as_secs_f64() * 1000.0,
            last_pairs.len()
        );
    }

    let mut hash_join_digest: Option<u64> = None;
    let mut hash_join_baseline: Option<Duration> = None;
    println!("\n-- parallel hash join probe --");
    for threads in threads_to_test {
        let cfg = ParallelConfig::new(threads, chunk_size);
        let start = Instant::now();
        let mut last_pairs = Vec::new();
        for _ in 0..repeats {
            last_pairs = black_box(par_hash_join_probe(&hash_index, &probe_keys, &cfg).unwrap());
        }
        let elapsed = avg_duration(start.elapsed(), repeats);
        let baseline = *hash_join_baseline.get_or_insert(elapsed);
        let speedup = baseline.as_secs_f64() / elapsed.as_secs_f64().max(1e-12);
        let digest = digest_pairs(&last_pairs);
        match hash_join_digest {
            Some(expected) if expected != digest => {
                panic!("hash join digest mismatch for {threads} threads");
            }
            _ => hash_join_digest = Some(digest),
        }
        println!(
            "threads={threads:>2}  avg={:>8.3} ms  speedup={speedup:>5.2}x  matches={}  digest={digest:016x}",
            elapsed.as_secs_f64() * 1000.0,
            last_pairs.len()
        );
    }

    println!("\ndeterminism check: OK (digests identical across thread counts)");
}
