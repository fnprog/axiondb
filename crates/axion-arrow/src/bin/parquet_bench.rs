//! Feature-gated (`parquet`) Parquet export/import benchmark for the same deterministic
//! dataset used by `axion-columnar`'s `columnar_bench` and
//! `scripts/bench_inspirations_columnar.py` (DuckDB/PyArrow).
//!
//! Build/run:
//!   cargo run --release -p axion-arrow --features parquet --bin parquet_bench -- --rows 100000
//!   cargo run --release -p axion-arrow --features parquet --bin parquet_bench -- --self-check

use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use axion_arrow::{
    export_column_batch_parquet, parquet_file_summary, parquet_to_column_batch, ParquetCompression,
    ParquetExportOptions,
};
use axion_columnar::{ColumnArray, ColumnBatch, NullBitmap};
use axion_schema::ColumnType;

const DEFAULT_ROWS: usize = 100_000;
const DEFAULT_REPEAT: usize = 10;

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

fn build_batch(rows: usize) -> ColumnBatch {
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

    let all_valid = NullBitmap::new_all_valid(rows);
    ColumnBatch::new(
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
    )
}

fn batch_crc32(batch: &ColumnBatch) -> Result<u32, String> {
    let mut crc = Crc32::new();
    for (idx, (_, ty)) in batch.schema.iter().enumerate() {
        match &batch.columns[idx] {
            ColumnArray::Int64 { values, .. } => {
                if *ty != ColumnType::Int {
                    return Err("int column type mismatch".to_string());
                }
                crc_u64(&mut crc, (values.len() * 8) as u64);
                for v in values {
                    crc.update(&v.to_le_bytes());
                }
            }
            ColumnArray::Float64 { values, .. } => {
                if *ty != ColumnType::Float {
                    return Err("float column type mismatch".to_string());
                }
                crc_u64(&mut crc, (values.len() * 8) as u64);
                for v in values {
                    crc.update(&v.to_bits().to_le_bytes());
                }
            }
            ColumnArray::Utf8 { data, .. } => {
                if *ty != ColumnType::Text {
                    return Err("text column type mismatch".to_string());
                }
                crc_u64(&mut crc, data.len() as u64);
                crc.update(data);
            }
            other => return Err(format!("unexpected column type {:?}", other.col_type())),
        }
    }
    Ok(crc.finish())
}

struct BenchResult {
    json: String,
    dataset_crc32: u32,
}

fn run_bench(rows: usize, repeat: usize) -> Result<BenchResult, String> {
    let batch = build_batch(rows);
    let dataset_crc32 = batch_crc32(&batch)?;
    let options = ParquetExportOptions {
        compression: ParquetCompression::Snappy,
        row_group_rows: 65_536,
        statistics: true,
        ..ParquetExportOptions::default()
    };
    let export_path = std::env::temp_dir().join(format!(
        "axion-parquet-bench-{}-{}.parquet",
        std::process::id(),
        rows
    ));
    let _ = fs::remove_file(&export_path);

    let (bytes, export_samples) = time_op(repeat, || {
        export_column_batch_parquet(&batch, &options).expect("parquet export")
    });
    let size_bytes = bytes.len() as u64;
    let mut bytes_crc = Crc32::new();
    bytes_crc.update(&bytes);
    let file_checksum = bytes_crc.finish();
    let summary = parquet_file_summary(&bytes).map_err(|e| format!("parquet summary: {e}"))?;

    let (written_size, export_file_samples) = time_op(repeat, || {
        let exported = export_column_batch_parquet(&batch, &options).expect("parquet export");
        fs::write(&export_path, &exported).expect("write parquet file");
        exported.len() as u64
    });
    if written_size != size_bytes {
        return Err("parquet export file size mismatch".to_string());
    }

    let (imported, import_samples) = time_op(repeat, || {
        parquet_to_column_batch(&bytes).expect("parquet import").0
    });
    let imported_crc = batch_crc32(&imported)?;
    if imported_crc != dataset_crc32 || imported != batch {
        return Err(format!(
            "parquet roundtrip mismatch: crc {:08x} vs {:08x}",
            imported_crc, dataset_crc32
        ));
    }
    let _ = fs::remove_file(&export_path);

    let json = format!(
        concat!(
            "{{\"bench\":\"parquet_bench\",\"engine\":\"axion-arrow\",\"n\":{},\"repeat\":{},",
            "\"dataset_crc32\":\"{:08x}\",\"parquet_options\":{{\"compression\":\"snappy\",\"row_group_rows\":65536,\"statistics\":true}},",
            "\"operations\":{{",
            "\"parquet_export_snappy\":{{\"checksum\":\"{:08x}\",\"size_bytes\":{},\"row_groups\":{},\"row_group_rows\":[{}],\"all_columns_have_statistics\":{},\"summary\":{}}},",
            "\"parquet_export_file_snappy\":{{\"checksum\":\"{:08x}\",\"size_bytes\":{},\"summary\":{}}},",
            "\"parquet_import_snappy\":{{\"checksum\":\"{:08x}\",\"rows\":{},\"size_bytes\":{},\"summary\":{}}}",
            "}},",
            "\"verify\":{{\"ok\":true,\"dataset_crc32\":\"{:08x}\",\"imported_crc32\":\"{:08x}\"}}",
            "}}"
        ),
        rows,
        repeat,
        dataset_crc32,
        file_checksum,
        size_bytes,
        summary.num_row_groups,
        summary
            .row_group_rows
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join(","),
        summary.all_columns_have_statistics,
        summarize(&export_samples),
        file_checksum,
        size_bytes,
        summarize(&export_file_samples),
        dataset_crc32,
        imported.num_rows,
        size_bytes,
        summarize(&import_samples),
        dataset_crc32,
        imported_crc
    );
    Ok(BenchResult {
        json,
        dataset_crc32,
    })
}

fn self_check() -> Result<(), String> {
    let result = run_bench(20, 1)?;
    if result.dataset_crc32 != 0x9fb9_5e46 {
        return Err(format!(
            "self-check dataset CRC32 mismatch: {:08x}",
            result.dataset_crc32
        ));
    }
    Ok(())
}

fn parse_args() -> Result<(usize, usize, Option<PathBuf>), String> {
    let mut rows = DEFAULT_ROWS;
    let mut repeat = DEFAULT_REPEAT;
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
            "--json-out" => {
                json_out = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "--json-out requires a path".to_string())?,
                ));
            }
            "-h" | "--help" => {
                println!(
                    "usage: parquet_bench [--rows N] [--repeat R] [--json-out PATH] [--self-check]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if rows == 0 || repeat == 0 {
        return Err("--rows and --repeat must be >= 1".to_string());
    }
    Ok((rows, repeat, json_out))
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
    let (rows, repeat, json_out) = match parse_args() {
        Ok(v) => v,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    match run_bench(rows, repeat) {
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
