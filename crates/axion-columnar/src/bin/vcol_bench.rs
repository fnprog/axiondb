//! Dependency-free microbenchmark for vectorized columnar operators.
//!
//! Usage: `cargo run -p axion-columnar --bin vcol_bench -- [--rows N] [--repeat R]`

use std::hint::black_box;
use std::time::Instant;

use axion_columnar::{
    filter_batch_expr, hash_group_by_aggregate, hash_join_indices, project_batch, sort_indices,
    top_k, AggFunc, ColumnArray, ColumnBatch, ColumnPredicate, FilterExpr, JoinType, NullBitmap,
    ScalarExpr, ScalarFunc, SortKey,
};
use axion_schema::{ColumnType, Value};

fn parse_args() -> (usize, usize) {
    let mut rows = 100_000usize;
    let mut repeat = 1usize;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--rows" => {
                rows = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--rows requires a usize");
            }
            "--repeat" => {
                repeat = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--repeat requires a usize");
            }
            "-h" | "--help" => {
                println!("usage: vcol_bench [--rows N] [--repeat R]");
                std::process::exit(0);
            }
            other => panic!("unknown argument: {other}"),
        }
    }
    (rows.max(1), repeat.max(1))
}

fn build_batch(rows: usize) -> ColumnBatch {
    let mut id_values = Vec::with_capacity(rows);
    let mut group_values = Vec::with_capacity(rows);
    let mut amount_values = Vec::with_capacity(rows);
    let mut amount_valid = NullBitmap::new_empty();
    let mut qty_values = Vec::with_capacity(rows);
    let mut qty_valid = NullBitmap::new_empty();
    let mut active_values = Vec::with_capacity(rows);
    let mut region_offsets = Vec::with_capacity(rows + 1);
    region_offsets.push(0u32);
    let mut region_data = Vec::new();
    let mut region_valid = NullBitmap::new_empty();
    let regions = ["us-east", "eu-west", "ap-south", "sa-east", "af-north"];

    for i in 0..rows {
        id_values.push(i as i64);
        group_values.push((i % 64) as i64);

        let amount_null = i % 13 == 0;
        amount_valid.push(!amount_null);
        amount_values.push(if amount_null {
            0.0
        } else {
            ((i * 37 % 1000) as f64) / 10.0
        });

        let qty_null = i % 29 == 0;
        qty_valid.push(!qty_null);
        qty_values.push(if qty_null { 0 } else { (i % 17) as i64 - 8 });

        active_values.push(i % 3 != 0);

        let region_null = i % 41 == 0;
        region_valid.push(!region_null);
        if !region_null {
            region_data.extend_from_slice(regions[i % regions.len()].as_bytes());
        }
        region_offsets.push(region_data.len() as u32);
    }

    ColumnBatch::new(
        vec![
            ("id".to_string(), ColumnType::Int),
            ("grp".to_string(), ColumnType::Int),
            ("amount".to_string(), ColumnType::Float),
            ("qty".to_string(), ColumnType::Int),
            ("region".to_string(), ColumnType::Text),
            ("active".to_string(), ColumnType::Bool),
        ],
        vec![
            ColumnArray::Int64 {
                values: id_values,
                validity: NullBitmap::new_all_valid(rows),
            },
            ColumnArray::Int64 {
                values: group_values,
                validity: NullBitmap::new_all_valid(rows),
            },
            ColumnArray::Float64 {
                values: amount_values,
                validity: amount_valid,
            },
            ColumnArray::Int64 {
                values: qty_values,
                validity: qty_valid,
            },
            ColumnArray::Utf8 {
                offsets: region_offsets,
                data: region_data,
                validity: region_valid,
            },
            ColumnArray::Bool {
                values: active_values,
                validity: NullBitmap::new_all_valid(rows),
            },
        ],
        rows,
    )
}

fn build_right(rows: usize) -> ColumnBatch {
    let mut ids = Vec::with_capacity(rows);
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0u32);
    let mut data = Vec::new();
    for i in 0..rows {
        ids.push((i * 4) as i64);
        let tag = format!("tag-{}", i % 16);
        data.extend_from_slice(tag.as_bytes());
        offsets.push(data.len() as u32);
    }
    ColumnBatch::new(
        vec![
            ("rid".to_string(), ColumnType::Int),
            ("tag".to_string(), ColumnType::Text),
        ],
        vec![
            ColumnArray::Int64 {
                values: ids,
                validity: NullBitmap::new_all_valid(rows),
            },
            ColumnArray::Utf8 {
                offsets,
                data,
                validity: NullBitmap::new_all_valid(rows),
            },
        ],
        rows,
    )
}

fn timed<T>(label: &str, repeat: usize, mut f: impl FnMut() -> T) -> T {
    let start = Instant::now();
    let mut out = None;
    for _ in 0..repeat {
        out = Some(black_box(f()));
    }
    let elapsed = start.elapsed();
    let total_ms = elapsed.as_secs_f64() * 1000.0;
    println!(
        "{label:<28} {:>9.3} ms/iter  ({} iters)",
        total_ms / repeat as f64,
        repeat
    );
    out.expect("at least one iteration")
}

fn main() {
    let (rows, repeat) = parse_args();
    println!("vcol_bench rows={rows} repeat={repeat}");
    let batch = build_batch(rows);
    let right = build_right((rows / 4).max(1));

    let filter = FilterExpr::and(vec![
        FilterExpr::pred(ColumnPredicate::Ge(2, Value::Float(10.0))),
        FilterExpr::or(vec![
            FilterExpr::pred(ColumnPredicate::Eq(4, Value::Text("eu-west".to_string()))),
            FilterExpr::pred(ColumnPredicate::Lt(3, Value::Int(0))),
        ]),
        FilterExpr::not(FilterExpr::pred(ColumnPredicate::IsNull(2))),
    ]);
    let selected = timed("filter_batch_expr", repeat, || {
        filter_batch_expr(&batch, &filter)
    });
    println!("  selected_rows={}", selected.len());

    let projections = vec![
        ScalarExpr::add(
            ScalarExpr::mul(ScalarExpr::col(2), ScalarExpr::col(3)),
            ScalarExpr::col(2),
        ),
        ScalarExpr::func(ScalarFunc::Lower, vec![ScalarExpr::col(4)]),
        ScalarExpr::func(
            ScalarFunc::Substr,
            vec![
                ScalarExpr::col(4),
                ScalarExpr::lit(Value::Int(2)),
                ScalarExpr::lit(Value::Int(4)),
            ],
        ),
        ScalarExpr::func(
            ScalarFunc::Coalesce,
            vec![ScalarExpr::col(3), ScalarExpr::lit(Value::Int(0))],
        ),
    ];
    let projected = timed("project_batch", repeat, || {
        project_batch(&batch, &projections).expect("projection")
    });
    println!("  projected_rows={}", projected.num_rows);

    let aggs = vec![
        AggFunc::Count,
        AggFunc::Sum(2),
        AggFunc::Avg(2),
        AggFunc::Min(2),
        AggFunc::Max(2),
        AggFunc::Sum(3),
    ];
    let grouped = timed("hash_group_by_aggregate", repeat, || {
        hash_group_by_aggregate(&batch, &[1, 4], None, &aggs)
    });
    println!("  groups={}", grouped.len());

    let keys = vec![
        SortKey::desc(2),
        SortKey::asc(0),
        SortKey::asc_nulls_first(4),
    ];
    let sorted = timed("sort_indices", repeat, || sort_indices(&batch, &keys));
    println!("  sorted_rows={}", sorted.len());
    let top = timed("top_k(100)", repeat, || top_k(&batch, &keys, 100));
    println!("  top_rows={} first={:?}", top.len(), top.first());

    let joined = timed("hash_join_indices(inner)", repeat, || {
        hash_join_indices(&batch, &right, &[0], &[0], JoinType::Inner).expect("join")
    });
    println!("  joined_rows={}", joined.len());
}
