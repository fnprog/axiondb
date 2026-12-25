//! Deterministic columnar microbenchmark: ingest `.axcol`, vectorized filter,
//! grouped aggregation, sort/top-K, hash join, and expression projection.
//!
//! The schema and formulas mirror `scripts/bench_inspirations_columnar.py`
//! (DuckDB/PyArrow) so dataset CRC32 and operation checksums can be cross-checked.
//!
//! Usage:
//!   columnar_bench [--rows N] [--repeat R] [--k K] [--json-out PATH]
//!   columnar_bench --self-check

use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use axion_columnar::{
    filter_batch_expr, hash_group_by_aggregate, hash_join_indices, project_batch, read_segment,
    read_segment_projected, sort_indices, top_k, write_segment, AggFunc, ColumnArray, ColumnBatch,
    ColumnPredicate, FilterExpr, JoinType, NullBitmap, ScalarExpr, ScalarFunc, SortKey,
};
use axion_hal::{Environment, OsEnv};
use axion_schema::{ColumnType, Value};

const DEFAULT_ROWS: usize = 100_000;
const DEFAULT_REPEAT: usize = 10;
const DEFAULT_K: usize = 100;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

struct Crc32 {
    state: u32,
}

impl Crc32 {
    fn new() -> Self {
        Self { state: 0xffff_ffff }
    }

    fn update(&mut self, bytes: &[u8]) {
        for &b in bytes {
            let mut x = (self.state ^ b as u32) & 0xff;
            for _ in 0..8 {
                x = if x & 1 != 0 {
                    (x >> 1) ^ 0xedb8_8320
                } else {
                    x >> 1
                };
            }
            self.state = (self.state >> 8) ^ x;
        }
    }

    fn finish(&self) -> u32 {
        !self.state
    }
}

fn crc_u64(crc: &mut Crc32, value: u64) {
    crc.update(&value.to_le_bytes());
}

fn fnv_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn fnv_i64(hash: u64, value: i64) -> u64 {
    fnv_bytes(hash, &value.to_le_bytes())
}

fn fnv_f64(hash: u64, value: f64) -> u64 {
    fnv_bytes(hash, &value.to_bits().to_le_bytes())
}

fn fnv_text(hash: u64, value: &str) -> u64 {
    fnv_bytes(hash, value.as_bytes())
}

fn hex(hash: u64) -> String {
    format!("{hash:016x}")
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
    ordered.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let total: f64 = ordered.iter().sum();
    let ops = ordered.len();
    let ops_per_sec = if total > 0.0 {
        ops as f64 / (total / 1000.0)
    } else {
        0.0
    };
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

fn time_op<T>(repeat: usize, mut f: impl FnMut() -> T) -> (T, Vec<f64>) {
    let mut samples = Vec::with_capacity(repeat);
    let mut out = None;
    for _ in 0..repeat {
        let start = Instant::now();
        let value = black_box(f());
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
        out = Some(value);
    }
    (out.expect("repeat >= 1"), samples)
}

struct Dataset {
    batch: ColumnBatch,
    crc32: u32,
}

fn build_dataset(rows: usize) -> Dataset {
    let mut ids = Vec::with_capacity(rows);
    let mut grps = Vec::with_capacity(rows);
    let mut vals = Vec::with_capacity(rows);
    let mut qtys = Vec::with_capacity(rows);
    let mut cat_offsets = Vec::with_capacity(rows + 1);
    let mut cat_data = Vec::new();
    let mut pay_offsets = Vec::with_capacity(rows + 1);
    let mut pay_data = Vec::new();
    cat_offsets.push(0u32);
    pay_offsets.push(0u32);
    let categories: Vec<String> = (0..16).map(|i| format!("Cat-{i:02}")).collect();

    for i in 0..rows {
        let i64v = i as i64;
        ids.push(i64v);
        grps.push(i64v % 64);
        vals.push((((i64v * 37) % 1000) as f64 - 500.0) / 8.0);
        qtys.push((i64v * 17) % 29 - 14);

        let cat = &categories[i % 16];
        cat_data.extend_from_slice(cat.as_bytes());
        cat_offsets.push(cat_data.len() as u32);

        let payload = format!(
            "payload-{i:08}-{:04x}",
            (i as u64).wrapping_mul(2_654_435_761) & 0xffff
        );
        pay_data.extend_from_slice(payload.as_bytes());
        pay_offsets.push(pay_data.len() as u32);
    }

    // Dataset CRC32 over canonical column-major buffers (little-endian, length-prefixed text).
    let mut crc = Crc32::new();
    crc_u64(&mut crc, (rows * 8) as u64);
    for v in &ids {
        crc.update(&v.to_le_bytes());
    }
    crc_u64(&mut crc, (rows * 8) as u64);
    for v in &grps {
        crc.update(&v.to_le_bytes());
    }
    crc_u64(&mut crc, (rows * 8) as u64);
    for v in &vals {
        crc.update(&v.to_bits().to_le_bytes());
    }
    crc_u64(&mut crc, (rows * 8) as u64);
    for v in &qtys {
        crc.update(&v.to_le_bytes());
    }
    crc_u64(&mut crc, cat_data.len() as u64);
    crc.update(&cat_data);
    crc_u64(&mut crc, pay_data.len() as u64);
    crc.update(&pay_data);

    let all_valid = NullBitmap::new_all_valid(rows);
    let batch = ColumnBatch::new(
        vec![
            ("id".to_string(), ColumnType::Int),
            ("grp".to_string(), ColumnType::Int),
            ("val".to_string(), ColumnType::Float),
            ("qty".to_string(), ColumnType::Int),
            ("category".to_string(), ColumnType::Text),
            ("payload".to_string(), ColumnType::Text),
        ],
        vec![
            ColumnArray::Int64 {
                values: ids,
                validity: all_valid.clone(),
            },
            ColumnArray::Int64 {
                values: grps,
                validity: all_valid.clone(),
            },
            ColumnArray::Float64 {
                values: vals,
                validity: all_valid.clone(),
            },
            ColumnArray::Int64 {
                values: qtys,
                validity: all_valid.clone(),
            },
            ColumnArray::Utf8 {
                offsets: cat_offsets,
                data: cat_data,
                validity: all_valid.clone(),
            },
            ColumnArray::Utf8 {
                offsets: pay_offsets,
                data: pay_data,
                validity: all_valid,
            },
        ],
        rows,
    );
    Dataset {
        batch,
        crc32: crc.finish(),
    }
}

fn build_right(rows: usize) -> ColumnBatch {
    let right_rows = rows / 4;
    let mut rids = Vec::with_capacity(right_rows);
    let mut offsets = Vec::with_capacity(right_rows + 1);
    let mut data = Vec::new();
    offsets.push(0u32);
    for i in 0..right_rows {
        rids.push((i * 4) as i64);
        let tag = format!("tag-{:02}", i % 16);
        data.extend_from_slice(tag.as_bytes());
        offsets.push(data.len() as u32);
    }
    let all_valid = NullBitmap::new_all_valid(right_rows);
    ColumnBatch::new(
        vec![
            ("rid".to_string(), ColumnType::Int),
            ("tag".to_string(), ColumnType::Text),
        ],
        vec![
            ColumnArray::Int64 {
                values: rids,
                validity: all_valid.clone(),
            },
            ColumnArray::Utf8 {
                offsets,
                data,
                validity: all_valid,
            },
        ],
        right_rows,
    )
}

fn checksum_filter(batch: &ColumnBatch, selected: &[usize]) -> (u64, i64, f64, i64, i64) {
    let mut sum_val = 0.0f64;
    let mut sum_qty = 0i64;
    let mut sum_id = 0i64;
    for &row in selected {
        sum_id += match batch.get_value(0, row) {
            Value::Int(v) => v,
            _ => 0,
        };
        sum_val += match batch.get_value(2, row) {
            Value::Float(v) => v,
            _ => 0.0,
        };
        sum_qty += match batch.get_value(3, row) {
            Value::Int(v) => v,
            _ => 0,
        };
    }
    let count = selected.len() as i64;
    let mut h = FNV_OFFSET;
    h = fnv_i64(h, count);
    h = fnv_f64(h, sum_val);
    h = fnv_i64(h, sum_qty);
    h = fnv_i64(h, sum_id);
    (h, count, sum_val, sum_qty, sum_id)
}

fn checksum_groups(rows: &[(Vec<Value>, Vec<Value>)]) -> u64 {
    let mut h = FNV_OFFSET;
    for (key, aggs) in rows {
        for value in key {
            h = match value {
                Value::Int(v) => fnv_i64(h, *v),
                Value::Float(v) => fnv_f64(h, *v),
                Value::Text(s) => fnv_text(h, s),
                other => fnv_text(h, &format!("{other:?}")),
            };
        }
        for value in aggs {
            h = match value {
                Value::Int(v) => fnv_i64(h, *v),
                Value::Float(v) => fnv_f64(h, *v),
                Value::Text(s) => fnv_text(h, s),
                other => fnv_text(h, &format!("{other:?}")),
            };
        }
    }
    h
}

fn checksum_ids(batch: &ColumnBatch, indices: &[usize]) -> u64 {
    let mut h = FNV_OFFSET;
    h = fnv_i64(h, indices.len() as i64);
    for &row in indices {
        if let Value::Int(id) = batch.get_value(0, row) {
            h = fnv_i64(h, id);
        }
    }
    h
}

fn checksum_join(
    left: &ColumnBatch,
    right: &ColumnBatch,
    joined: &axion_columnar::JoinResult,
) -> u64 {
    let mut sum_val = 0.0f64;
    let mut sum_qty = 0i64;
    let mut sum_rid = 0i64;
    let mut sum_tag_len = 0i64;
    for (&lrow, rrow) in joined.left_rows.iter().zip(&joined.right_rows) {
        if let Value::Float(v) = left.get_value(2, lrow) {
            sum_val += v;
        }
        if let Value::Int(v) = left.get_value(3, lrow) {
            sum_qty += v;
        }
        if let Some(r) = rrow {
            if let Value::Int(v) = right.get_value(0, *r) {
                sum_rid += v;
            }
            if let Value::Text(t) = right.get_value(1, *r) {
                sum_tag_len += t.len() as i64;
            }
        }
    }
    let count = joined.len() as i64;
    let mut h = FNV_OFFSET;
    h = fnv_i64(h, count);
    h = fnv_f64(h, sum_val);
    h = fnv_i64(h, sum_qty);
    h = fnv_i64(h, sum_rid);
    h = fnv_i64(h, sum_tag_len);
    h
}

fn checksum_projection(projected: &ColumnBatch) -> (u64, i64, f64, i64, i64, i64, String, String) {
    let rows = projected.num_rows;
    let mut sum_x = 0.0f64;
    let mut sum_y = 0i64;
    let mut sum_cq = 0i64;
    let mut sum_cat_len = 0i64;
    let mut min_cat: Option<Vec<u8>> = None;
    let mut max_cat: Option<Vec<u8>> = None;
    for row in 0..rows {
        if let Value::Float(v) = projected.get_value(0, row) {
            sum_x += v;
        }
        if let Value::Int(v) = projected.get_value(2, row) {
            sum_y += v;
        }
        if let Value::Int(v) = projected.get_value(3, row) {
            sum_cq += v;
        }
        if let Value::Text(s) = projected.get_value(1, row) {
            sum_cat_len += s.len() as i64;
            let bytes = s.into_bytes();
            if min_cat.as_ref().map_or(true, |cur| bytes < *cur) {
                min_cat = Some(bytes.clone());
            }
            if max_cat.as_ref().map_or(true, |cur| bytes > *cur) {
                max_cat = Some(bytes);
            }
        }
    }
    let min_cat = min_cat.unwrap_or_default();
    let max_cat = max_cat.unwrap_or_default();
    let min_text = String::from_utf8_lossy(&min_cat).to_string();
    let max_text = String::from_utf8_lossy(&max_cat).to_string();
    let mut h = FNV_OFFSET;
    h = fnv_i64(h, rows as i64);
    h = fnv_f64(h, sum_x);
    h = fnv_i64(h, sum_y);
    h = fnv_i64(h, sum_cq);
    h = fnv_i64(h, sum_cat_len);
    h = fnv_bytes(h, &min_cat);
    h = fnv_bytes(h, &max_cat);
    (
        h,
        rows as i64,
        sum_x,
        sum_y,
        sum_cq,
        sum_cat_len,
        min_text,
        max_text,
    )
}

fn batch_basic_checksum(batch: &ColumnBatch, val_idx: usize) -> u64 {
    // Used only for `.axcol` roundtrip verification (sum id/val/count).
    let mut sum_id = 0i64;
    let mut sum_val = 0.0f64;
    for row in 0..batch.num_rows {
        if let Value::Int(v) = batch.get_value(0, row) {
            sum_id += v;
        }
        if let Value::Float(v) = batch.get_value(val_idx, row) {
            sum_val += v;
        }
    }
    let mut h = FNV_OFFSET;
    h = fnv_i64(h, batch.num_rows as i64);
    h = fnv_i64(h, sum_id);
    h = fnv_f64(h, sum_val);
    h
}

struct BenchResult {
    json: String,
    dataset_crc32: u32,
}

fn run_bench(rows: usize, repeat: usize, k: usize) -> Result<BenchResult, String> {
    let dataset = build_dataset(rows);
    let batch = &dataset.batch;
    let right = build_right(rows);

    let filter = FilterExpr::and(vec![
        FilterExpr::pred(ColumnPredicate::Lt(1, Value::Int(32))),
        FilterExpr::pred(ColumnPredicate::Ge(2, Value::Float(0.0))),
        FilterExpr::pred(ColumnPredicate::Neq(4, Value::Text("Cat-03".to_string()))),
    ]);
    let (selected, filter_samples) = time_op(repeat, || filter_batch_expr(batch, &filter));
    let (filter_checksum, f_count, f_sum_val, f_sum_qty, f_sum_id) =
        checksum_filter(batch, &selected);

    let aggs = vec![
        AggFunc::Count,
        AggFunc::Sum(2),
        AggFunc::Sum(3),
        AggFunc::Min(2),
        AggFunc::Max(2),
    ];
    let (grouped, group_samples) =
        time_op(repeat, || hash_group_by_aggregate(batch, &[1], None, &aggs));
    let group_checksum = checksum_groups(&grouped);

    let sort_keys = vec![SortKey::desc(2), SortKey::asc(0)];
    let (sorted, sort_samples) = time_op(repeat, || sort_indices(batch, &sort_keys));
    let sort_checksum = checksum_ids(batch, &sorted);

    let top_k_eff = k.min(rows);
    let (top, topk_samples) = time_op(repeat, || top_k(batch, &sort_keys, top_k_eff));
    let topk_checksum = checksum_ids(batch, &top);

    let (joined, join_samples) = time_op(repeat, || {
        hash_join_indices(batch, &right, &[0], &[0], JoinType::Inner).expect("hash join")
    });
    let join_checksum = checksum_join(batch, &right, &joined);

    let projections = vec![
        ScalarExpr::add(
            ScalarExpr::mul(ScalarExpr::col(2), ScalarExpr::col(3)),
            ScalarExpr::col(0),
        ),
        ScalarExpr::func(ScalarFunc::Lower, vec![ScalarExpr::col(4)]),
        ScalarExpr::add(ScalarExpr::col(3), ScalarExpr::lit(Value::Int(1))),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(3), ScalarExpr::lit(Value::Int(0))],
        ),
    ];
    let (projected, proj_samples) = time_op(repeat, || {
        project_batch(batch, &projections).expect("projection")
    });
    let (proj_checksum, p_rows, p_sum_x, p_sum_y, p_sum_cq, p_cat_len, p_min_cat, p_max_cat) =
        checksum_projection(&projected);

    // `.axcol` segment write/read over a temporary OsEnv directory.
    let work_dir = std::env::temp_dir().join(format!(
        "axion-columnar-bench-{}-{}",
        std::process::id(),
        rows
    ));
    let _ = fs::remove_dir_all(&work_dir);
    fs::create_dir_all(&work_dir).map_err(|e| format!("create work dir: {e}"))?;
    let mut env = OsEnv::new(work_dir.clone()).map_err(|e| format!("OsEnv: {e}"))?;
    let seg_path = "bench.axcol";
    let ((), axcol_write_samples) = time_op(repeat, || {
        write_segment(&mut env, seg_path, batch).expect("write_segment")
    });
    let file_size = fs::metadata(work_dir.join(seg_path))
        .map_err(|e| format!("segment metadata: {e}"))?
        .len();
    let (decoded, axcol_read_samples) = time_op(repeat, || {
        read_segment(&mut env, seg_path).expect("read_segment")
    });
    if decoded != *batch {
        return Err("`.axcol` roundtrip batch mismatch".to_string());
    }
    let axcol_checksum = batch_basic_checksum(&decoded, 2);
    let (projected_seg, axcol_proj_samples) = time_op(repeat, || {
        read_segment_projected(&mut env, seg_path, &["id", "val"]).expect("projected read")
    });
    if projected_seg.num_rows != rows || projected_seg.columns.len() != 2 {
        return Err("`.axcol` projected read shape mismatch".to_string());
    }
    let axcol_proj_checksum = batch_basic_checksum(&projected_seg, 1);
    let mut env = env;
    let _ = env.remove_file(seg_path);
    let _ = fs::remove_dir_all(&work_dir);

    let axcol_read_json = format!(
        "{{\"checksum\":\"{}\",\"rows\":{},\"size_bytes\":{},\"summary\":{}}}",
        hex(axcol_checksum),
        rows,
        file_size,
        summarize(&axcol_read_samples)
    );
    let axcol_write_json = format!(
        "{{\"checksum\":\"{}\",\"rows\":{},\"size_bytes\":{},\"summary\":{}}}",
        hex(axcol_checksum),
        rows,
        file_size,
        summarize(&axcol_write_samples)
    );
    let axcol_proj_json = format!(
        "{{\"checksum\":\"{}\",\"rows\":{},\"columns\":[\"id\",\"val\"],\"summary\":{}}}",
        hex(axcol_proj_checksum),
        rows,
        summarize(&axcol_proj_samples)
    );

    let json = format!(
        concat!(
            "{{\"bench\":\"columnar_bench\",\"engine\":\"axion-columnar\",\"n\":{},\"repeat\":{},\"k\":{},",
            "\"dataset_crc32\":\"{:08x}\",",
            "\"schema\":[\"id BIGINT\",\"grp BIGINT\",\"val DOUBLE\",\"qty BIGINT\",\"category VARCHAR\",\"payload VARCHAR\"],",
            "\"operations\":{{",
            "\"filter\":{{\"checksum\":\"{}\",\"rows\":{},\"extra\":{{\"count\":{},\"sum_val\":{:.6},\"sum_qty\":{},\"sum_id\":{}}},\"summary\":{}}},",
            "\"group_by\":{{\"checksum\":\"{}\",\"groups\":{},\"summary\":{}}},",
            "\"sort_full\":{{\"checksum\":\"{}\",\"rows\":{},\"summary\":{}}},",
            "\"top_k\":{{\"checksum\":\"{}\",\"k\":{},\"rows\":{},\"summary\":{}}},",
            "\"hash_join\":{{\"checksum\":\"{}\",\"rows\":{},\"summary\":{}}},",
            "\"projection\":{{\"checksum\":\"{}\",\"rows\":{},\"extra\":{{\"sum_x\":{:.6},\"sum_y\":{},\"sum_coalesce\":{},\"sum_cat_len\":{},\"min_cat\":\"{}\",\"max_cat\":\"{}\"}},\"summary\":{}}},",
            "\"axcol_write\":{},",
            "\"axcol_read\":{},",
            "\"axcol_read_projected\":{}",
            "}},",
            "\"verify\":{{\"ok\":true,\"dataset_crc32\":\"{:08x}\",\"axcol_roundtrip\":true}}",
            "}}"
        ),
        rows,
        repeat,
        k,
        dataset.crc32,
        hex(filter_checksum),
        selected.len(),
        f_count,
        f_sum_val,
        f_sum_qty,
        f_sum_id,
        summarize(&filter_samples),
        hex(group_checksum),
        grouped.len(),
        summarize(&group_samples),
        hex(sort_checksum),
        sorted.len(),
        summarize(&sort_samples),
        hex(topk_checksum),
        top_k_eff,
        top.len(),
        summarize(&topk_samples),
        hex(join_checksum),
        joined.len(),
        summarize(&join_samples),
        hex(proj_checksum),
        p_rows,
        p_sum_x,
        p_sum_y,
        p_sum_cq,
        p_cat_len,
        p_min_cat,
        p_max_cat,
        summarize(&proj_samples),
        axcol_write_json,
        axcol_read_json,
        axcol_proj_json,
        dataset.crc32
    );

    Ok(BenchResult {
        json,
        dataset_crc32: dataset.crc32,
    })
}

fn self_check() -> Result<(), String> {
    let result = run_bench(20, 2, 10)?;
    // Independently computed with Python/zlib / the DuckDB/PyArrow harness.
    if result.dataset_crc32 != 0x9fb9_5e46 {
        return Err(format!(
            "self-check dataset CRC32 mismatch: {:08x}",
            result.dataset_crc32
        ));
    }
    Ok(())
}

fn parse_args() -> Result<(usize, usize, usize, Option<PathBuf>), String> {
    let mut rows = DEFAULT_ROWS;
    let mut repeat = DEFAULT_REPEAT;
    let mut k = DEFAULT_K;
    let mut json_out = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--rows" => {
                rows = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .ok_or_else(|| "--rows requires a usize".to_string())?;
            }
            "--repeat" => {
                repeat = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .ok_or_else(|| "--repeat requires a usize".to_string())?;
            }
            "--k" => {
                k = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .ok_or_else(|| "--k requires a usize".to_string())?;
            }
            "--json-out" => {
                json_out = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "--json-out requires a path".to_string())?,
                ));
            }
            "-h" | "--help" => {
                println!(
                    "usage: columnar_bench [--rows N] [--repeat R] [--k K] [--json-out PATH] [--self-check]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if rows == 0 || repeat == 0 || k == 0 {
        return Err("--rows, --repeat, and --k must be >= 1".to_string());
    }
    Ok((rows, repeat, k, json_out))
}

fn main() {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    if raw_args.iter().any(|a| a == "--self-check") {
        if let Err(err) = self_check() {
            eprintln!("self-check FAILED: {err}");
            std::process::exit(1);
        }
        println!("self-check: OK");
        return;
    }
    let (rows, repeat, k, json_out) = match parse_args() {
        Ok(v) => v,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    match run_bench(rows, repeat, k) {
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
