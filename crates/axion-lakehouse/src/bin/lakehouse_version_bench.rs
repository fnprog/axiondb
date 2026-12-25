//! Deterministic benchmark of `axion-lakehouse` versioning: initial load, branch/tag
//! creation, upsert batch commits, time-travel aggregate at an older snapshot, current-head
//! aggregate, and branch reads.
//!
//! Mirrors the dataset and operation sequence of `scripts/bench_inspirations_versioning.py`
//! (Dolt comparison) so row checksums can be cross-checked between engines.
//!
//! Usage:
//!   lakehouse_version_bench --n 1000 [--json-out PATH]
//!   lakehouse_version_bench --self-check

use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use axion_columnar::AggFunc;
use axion_lakehouse::{ColumnSpec, Lakehouse, LocalObjectStore, TableRef};
use axion_schema::{ColumnType, Value};

const SEED: u64 = 0x243f_6a88_85a3_08d3;
const UPDATES: usize = 50;
const QUERY_REPEATS: usize = 100;
const BRANCH_REPEATS: usize = 50;
const TAG_REPEATS: usize = 50;
const BRANCH_READS: usize = 50;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn dataset_row(id: i64) -> Vec<Value> {
    let x = splitmix64(SEED ^ (id as u64));
    let grp = (x % 10) as i64;
    let val = ((x >> 20) % 1_000_000) as i64;
    let name = format!("evt-{id}-{:04x}", x & 0xffff);
    vec![
        Value::Int(id),
        Value::Int(grp),
        Value::Int(val),
        Value::Text(name),
    ]
}

fn dataset(n: usize) -> Vec<Vec<Value>> {
    (1..=n as i64).map(dataset_row).collect()
}

fn update_batch(n: usize, k: usize) -> Vec<Vec<Value>> {
    let mut rows = Vec::with_capacity(10);
    for j in 0..5 {
        let id = 1 + ((k * 37 + j * 101) % n) as i64;
        let mut row = dataset_row(id);
        row[2] = Value::Int((k * 100 + j) as i64);
        rows.push(row);
    }
    for j in 0..5 {
        let id = n as i64 + ((k - 1) * 5 + j) as i64 + 1;
        let grp = ((k + j) % 10) as i64;
        let val = 500_000 + (k * 10 + j) as i64;
        rows.push(vec![
            Value::Int(id),
            Value::Int(grp),
            Value::Int(val),
            Value::Text(format!("new-{id}")),
        ]);
    }
    rows
}

fn fnv_rows(rows: &[Vec<Value>]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for row in rows {
        for value in row {
            let bytes: Vec<u8> = match value {
                Value::Int(v) => v.to_le_bytes().to_vec(),
                Value::Text(s) => s.as_bytes().to_vec(),
                other => format!("{other:?}").into_bytes(),
            };
            for byte in bytes {
                hash ^= byte as u64;
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
    }
    hash
}

fn expected_hash(n: usize) -> u64 {
    let mut rows = dataset(n);
    for k in 1..=UPDATES {
        for j in 0..5 {
            let id = 1 + ((k * 37 + j * 101) % n);
            let mut row = rows[id - 1].clone();
            row[2] = Value::Int((k * 100 + j) as i64);
            rows[id - 1] = row;
        }
        for j in 0..5 {
            let id = n + (k - 1) * 5 + j + 1;
            let grp = (k + j) % 10;
            let val = 500_000 + k * 10 + j;
            rows.push(vec![
                Value::Int(id as i64),
                Value::Int(grp as i64),
                Value::Int(val as i64),
                Value::Text(format!("new-{id}")),
            ]);
        }
    }
    fnv_rows(&rows)
}

fn rows_checksum(rows: &[Vec<Value>]) -> (usize, i64, u64) {
    let mut sum = 0i64;
    for row in rows {
        if let Value::Int(v) = row[2] {
            sum += v;
        }
    }
    (rows.len(), sum, fnv_rows(rows))
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn summarize(samples_ms: &[f64]) -> String {
    let mut ordered = samples_ms.to_vec();
    ordered.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let total: f64 = ordered.iter().sum();
    let ops = ordered.len();
    let ops_per_sec = if total > 0.0 { ops as f64 / (total / 1000.0) } else { 0.0 };
    format!(
        "{{\"ops\":{},\"total_ms\":{:.6},\"ops_per_sec\":{:.2},\"p50_ms\":{:.6},\"p95_ms\":{:.6},\"p99_ms\":{:.6},\"min_ms\":{:.6},\"max_ms\":{:.6}}}",
        ops,
        total,
        ops_per_sec,
        percentile(&ordered, 50.0),
        percentile(&ordered, 95.0),
        percentile(&ordered, 99.0),
        ordered.first().copied().unwrap_or(0.0),
        ordered.last().copied().unwrap_or(0.0)
    )
}

fn time_ms<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let start = Instant::now();
    let out = f();
    (out, start.elapsed().as_secs_f64() * 1000.0)
}

fn aggregate_count_sum(lh: &mut Lakehouse<LocalObjectStore>, r: &TableRef) -> (i64, i64) {
    let values = lh
        .aggregate("events", r, None, &[AggFunc::Count, AggFunc::Sum(2)])
        .expect("aggregate");
    let count = match &values[0] {
        Value::Int(v) => *v,
        other => panic!("unexpected count {other:?}"),
    };
    let sum = match &values[1] {
        Value::Int(v) => *v,
        Value::Float(v) => *v as i64,
        other => panic!("unexpected sum {other:?}"),
    };
    (count, sum)
}

struct RunResult {
    n: usize,
    json: String,
}

fn run(n: usize, work_root: Option<PathBuf>) -> Result<RunResult, String> {
    let tmp = match work_root {
        Some(root) => {
            let dir = root.join(format!("lakehouse-n{n}"));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            dir
        }
        None => {
            let base = std::env::temp_dir().join(format!(
                "axion-lakehouse-bench-{}-{}",
                std::process::id(),
                n
            ));
            let _ = fs::remove_dir_all(&base);
            fs::create_dir_all(&base).map_err(|e| e.to_string())?;
            base
        }
    };
    let store = LocalObjectStore::open(&tmp).map_err(|e| format!("store open: {e}"))?;
    let mut lh = Lakehouse::new(store);
    let columns = vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("grp", ColumnType::Int, false),
        ColumnSpec::new("val", ColumnType::Int, false),
        ColumnSpec::new("name", ColumnType::Text, false),
    ];
    lh.create_table("events", columns, "id")
        .map_err(|e| format!("create_table: {e}"))?;

    let initial_rows = dataset(n);
    let initial_hash = fnv_rows(&initial_rows);
    let (initial_count, initial_sum) = {
        let (count, sum, _) = rows_checksum(&initial_rows);
        (count, sum)
    };
    let expected_final = expected_hash(n);

    // 1. Initial load/commit.
    let (initial_snapshot, initial_load_ms) = time_ms(|| {
        lh.append_rows("events", "main", initial_rows.clone())
            .expect("initial append")
    });

    // 2. Branch and tag creation (unique names).
    let mut branch_create = Vec::with_capacity(BRANCH_REPEATS);
    for k in 0..BRANCH_REPEATS {
        let name = format!("b{k}");
        let (res, ms) = time_ms(|| lh.create_branch("events", &name, &TableRef::main()));
        res.map_err(|e| format!("create_branch {name}: {e}"))?;
        branch_create.push(ms);
    }
    let mut tag_create = Vec::with_capacity(TAG_REPEATS);
    for k in 0..TAG_REPEATS {
        let name = format!("t{k}");
        let (res, ms) = time_ms(|| lh.create_tag("events", &name, &TableRef::main()));
        res.map_err(|e| format!("create_tag {name}: {e}"))?;
        tag_create.push(ms);
    }
    let branch_name = "b0".to_string();
    lh.create_branch("events", "feature", &TableRef::main())
        .map_err(|e| format!("create_branch feature: {e}"))?;

    // 3. Batch upsert commits on main.
    let mut batch_update_commit = Vec::with_capacity(UPDATES);
    for k in 1..=UPDATES {
        let rows = update_batch(n, k);
        let (res, ms) = time_ms(|| lh.upsert_rows("events", "main", rows));
        res.map_err(|e| format!("upsert batch {k}: {e}"))?;
        batch_update_commit.push(ms);
    }

    // Verify current head and older snapshot/branch/tag.
    let initial_ref = TableRef::Snapshot(initial_snapshot);
    let initial_scan = lh
        .scan_rows("events", &initial_ref)
        .map_err(|e| format!("scan initial: {e}"))?;
    let initial_check = rows_checksum(&initial_scan.rows);
    let initial_expected = rows_checksum(&dataset(n));
    if initial_check != initial_expected {
        return Err(format!(
            "initial snapshot mismatch: got {:?}, expected {:?}",
            initial_check, initial_expected
        ));
    }

    let branch_scan = lh
        .scan_rows("events", &TableRef::branch(&branch_name))
        .map_err(|e| format!("scan branch: {e}"))?;
    let branch_check = rows_checksum(&branch_scan.rows);
    if branch_check != initial_expected {
        return Err(format!(
            "branch snapshot mismatch: got {:?}, expected {:?}",
            branch_check, initial_expected
        ));
    }
    let tag_scan = lh
        .scan_rows("events", &TableRef::tag("t0"))
        .map_err(|e| format!("scan tag: {e}"))?;
    if rows_checksum(&tag_scan.rows) != initial_expected {
        return Err("tag snapshot mismatch".to_string());
    }

    let head_scan = lh
        .scan_rows("events", &TableRef::main())
        .map_err(|e| format!("scan head: {e}"))?;
    let final_check = rows_checksum(&head_scan.rows);
    if final_check.2 != expected_final {
        return Err(format!(
            "final checksum mismatch: got {:x}, expected {:x}",
            final_check.2, expected_final
        ));
    }
    let expected_count = n + UPDATES * 5;
    if final_check.0 != expected_count {
        return Err(format!(
            "final count mismatch: got {}, expected {}",
            final_check.0, expected_count
        ));
    }

    // 4. Time-travel aggregate at the initial snapshot.
    let mut time_travel_query = Vec::with_capacity(QUERY_REPEATS);
    for _ in 0..QUERY_REPEATS {
        let (res, ms) = time_ms(|| aggregate_count_sum(&mut lh, &initial_ref));
        if res != (initial_count as i64, initial_sum) {
            return Err(format!(
                "time-travel aggregate mismatch: got {res:?}, expected ({initial_count}, {initial_sum})"
            ));
        }
        time_travel_query.push(ms);
    }

    // 5. Current-head aggregate.
    let mut head_query = Vec::with_capacity(QUERY_REPEATS);
    for _ in 0..QUERY_REPEATS {
        let (res, ms) = time_ms(|| aggregate_count_sum(&mut lh, &TableRef::main()));
        if res != (expected_count as i64, final_check.1) {
            return Err(format!(
                "head aggregate mismatch: got {res:?}, expected ({expected_count}, {})",
                final_check.1
            ));
        }
        head_query.push(ms);
    }

    // 6. Branch read (Lakehouse has no mutable checkout; resolving the branch ref is the read).
    let mut branch_read = Vec::with_capacity(BRANCH_READS);
    for _ in 0..BRANCH_READS {
        let (res, ms) = time_ms(|| aggregate_count_sum(&mut lh, &TableRef::branch(&branch_name)));
        if res != (initial_count as i64, initial_sum) {
            return Err(format!(
                "branch read aggregate mismatch: got {res:?}, expected ({initial_count}, {initial_sum})"
            ));
        }
        branch_read.push(ms);
    }

    let json = format!(
        "{{\"engine\":\"axion-lakehouse\",\"n\":{},\"seed\":{},\"workload\":{{\"updates\":{},\"update_batch_rows\":10,\"query_repeats\":{},\"branch_creates\":{},\"tag_creates\":{},\"branch_reads\":{}}},\"operations\":{{\"initial_load_commit\":{},\"branch_create\":{},\"tag_create\":{},\"batch_update_commit\":{},\"time_travel_query_initial\":{},\"head_query\":{},\"branch_read\":{}}},\"verify\":{{\"ok\":true,\"initial_count\":{},\"initial_sum\":{},\"initial_hash\":\"{:016x}\",\"final_count\":{},\"final_sum\":{},\"final_hash\":\"{:016x}\",\"expected_final_hash\":\"{:016x}\",\"initial_snapshot_id\":{},\"branch\":\"{}\"}},\"data\":{{\"work_dir\":\"{}\"}}}}",
        n,
        SEED,
        UPDATES,
        QUERY_REPEATS,
        BRANCH_REPEATS,
        TAG_REPEATS,
        BRANCH_READS,
        summarize(&[initial_load_ms]),
        summarize(&branch_create),
        summarize(&tag_create),
        summarize(&batch_update_commit),
        summarize(&time_travel_query),
        summarize(&head_query),
        summarize(&branch_read),
        initial_count,
        initial_sum,
        initial_hash,
        final_check.0,
        final_check.1,
        final_check.2,
        expected_final,
        initial_snapshot,
        branch_name,
        tmp.display()
    );
    Ok(RunResult { n, json })
}

fn self_check() -> Result<(), String> {
    let n = 20;
    let result = run(n, None)?;
    let initial_scan = dataset(n);
    if fnv_rows(&initial_scan) == 0 {
        return Err("empty checksum".to_string());
    }
    // Unknown snapshot / branch isolation checks.
    let base = std::env::temp_dir().join(format!("axion-lakehouse-selfcheck-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).map_err(|e| e.to_string())?;
    let store = LocalObjectStore::open(&base).map_err(|e| e.to_string())?;
    let mut lh = Lakehouse::new(store);
    let columns = vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("val", ColumnType::Int, false),
    ];
    lh.create_table("t", columns, "id")
        .map_err(|e| e.to_string())?;
    let snap = lh
        .append_rows("t", "main", vec![vec![Value::Int(1), Value::Int(10)]])
        .map_err(|e| e.to_string())?;
    lh.create_branch("t", "dev", &TableRef::main())
        .map_err(|e| e.to_string())?;
    lh.upsert_rows("t", "dev", vec![vec![Value::Int(1), Value::Int(99)]])
        .map_err(|e| e.to_string())?;
    let main_val = lh
        .scan_rows("t", &TableRef::main())
        .map_err(|e| e.to_string())?;
    let dev_val = lh
        .scan_rows("t", &TableRef::branch("dev"))
        .map_err(|e| e.to_string())?;
    let old_val = lh
        .scan_rows("t", &TableRef::Snapshot(snap))
        .map_err(|e| e.to_string())?;
    if main_val.rows != vec![vec![Value::Int(1), Value::Int(10)]]
        || dev_val.rows != vec![vec![Value::Int(1), Value::Int(99)]]
        || old_val.rows != vec![vec![Value::Int(1), Value::Int(10)]]
    {
        return Err("branch/snapshot isolation mismatch".to_string());
    }
    let _ = fs::remove_dir_all(&base);
    println!(
        "self-check OK (n={}, initial_hash={:016x}, expected_final_hash={:016x})",
        result.n,
        fnv_rows(&dataset(n)),
        expected_hash(n)
    );
    Ok(())
}

fn parse_n(args: &[String]) -> Result<(usize, Option<PathBuf>), String> {
    let mut n = 1000usize;
    let mut json_out = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--n" => {
                i += 1;
                n = args
                    .get(i)
                    .ok_or("missing --n value")?
                    .parse()
                    .map_err(|_| "invalid --n value")?;
            }
            "--json-out" => {
                i += 1;
                json_out = Some(PathBuf::from(args.get(i).ok_or("missing --json-out value")?));
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok((n, json_out))
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--self-check") {
        if let Err(err) = self_check() {
            eprintln!("self-check FAILED: {err}");
            std::process::exit(1);
        }
        return;
    }
    let (n, json_out) = match parse_n(&args) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    match run(n, None) {
        Ok(result) => {
            if let Some(path) = json_out {
                if let Err(err) = fs::write(&path, format!("{}\n", result.json)) {
                    eprintln!("failed to write {}: {err}", path.display());
                    std::process::exit(1);
                }
            }
            println!("{}", result.json);
        }
        Err(err) => {
            eprintln!("benchmark FAILED: {err}");
            std::process::exit(1);
        }
    }
}
