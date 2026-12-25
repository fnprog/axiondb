//! Release benchmark: lakehouse scan pushdown (filter/projection/row-group pruning,
//! late materialization, limit, top-K, aggregate) vs the full-scan row materialization path.
//!
//! Usage: cargo run --release -p axion-lakehouse --example pushdown_bench -- --rows 100000 --repeat 10

use std::hint::black_box;
use std::time::Instant;

use axion_columnar::{
    aggregate as columnar_aggregate, filter_batch_expr, AggFunc, ColumnBatch, ColumnPredicate,
    FilterExpr, SortKey,
};
use axion_lakehouse::{batch_from_rows, rows_from_batch, ColumnSpec, Lakehouse, MemoryObjectStore, TableRef};
use axion_schema::{ColumnType, Value};

fn percentile(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)] as f64
}

fn full_path(
    lh: &mut Lakehouse<MemoryObjectStore>,
    filter: Option<&FilterExpr>,
    projection: Option<&[String]>,
) -> (ColumnBatch, Option<Vec<usize>>) {
    let scanned = lh.scan_rows("events", &TableRef::main()).unwrap();
    let pairs: Vec<(String, ColumnType)> = scanned
        .schema
        .iter()
        .map(|s| (s.name.clone(), s.col_type))
        .collect();
    let batch = batch_from_rows(&pairs, &scanned.rows).unwrap();
    let selection = filter.map(|f| filter_batch_expr(&batch, f));
    let out: Vec<usize> = match projection {
        None => (0..pairs.len()).collect(),
        Some(names) => names
            .iter()
            .map(|n| batch.column_index(n).unwrap())
            .collect(),
    };
    let rows: Vec<Vec<Value>> = rows_from_batch(&batch)
        .into_iter()
        .enumerate()
        .filter(|(row, _)| selection.as_ref().is_none_or(|s| s.contains(row)))
        .map(|(_, row)| out.iter().map(|&c| row[c].clone()).collect())
        .collect();
    let out_pairs: Vec<(String, ColumnType)> = out.iter().map(|&c| pairs[c].clone()).collect();
    (batch_from_rows(&out_pairs, &rows).unwrap(), selection)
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
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table(
        "events",
        vec![
            ColumnSpec::new("id", ColumnType::Int, false),
            ColumnSpec::new("grp", ColumnType::Int, false),
            ColumnSpec::new("val", ColumnType::Int, true),
            ColumnSpec::new("note", ColumnType::Text, true),
        ],
        "id",
    )
    .unwrap();
    let rows: Vec<Vec<Value>> = (1..=rows_n as i64)
        .map(|id| {
            vec![
                Value::Int(id),
                Value::Int(id % 64),
                if id % 7 == 0 { Value::Null } else { Value::Int(id % 1000) },
                if id % 11 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("note-{:06}", id % 100))
                },
            ]
        })
        .collect();
    lh.append_rows("events", "main", rows).unwrap();

    let cases: Vec<(&str, Option<FilterExpr>, Option<Vec<String>>)> = vec![
        (
            "filter_in_between",
            Some(FilterExpr::Pred(ColumnPredicate::Between {
                col: 0,
                low: Value::Int((rows_n as i64) - 1500),
                high: Value::Int(rows_n as i64),
                negated: false,
            })),
            Some(vec!["id".into(), "note".into()]),
        ),
        (
            "filter_like_projection",
            Some(FilterExpr::Pred(ColumnPredicate::Like {
                col: 3,
                pattern: "note-00001%".into(),
                case_insensitive: false,
                negated: false,
            })),
            Some(vec!["id".into(), "val".into(), "note".into()]),
        ),
        (
            "group_aggregate_filtered",
            Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int((rows_n as i64) - 5000)))),
            None,
        ),
    ];
    for (name, filter, projection) in cases {
        let (full_batch, _) = full_path(&mut lh, filter.as_ref(), projection.as_deref());
        let (push_batch, _) = lh
            .scan_batch_with_stats(
                "events",
                &TableRef::main(),
                filter.as_ref(),
                projection.as_deref(),
                None,
            )
            .unwrap();
        assert_eq!(rows_from_batch(&full_batch), rows_from_batch(&push_batch), "{name}");
        let mut full_samples = Vec::with_capacity(repeat);
        let mut push_samples = Vec::with_capacity(repeat);
        let mut last = None;
        for _ in 0..2 {
            black_box(full_path(&mut lh, filter.as_ref(), projection.as_deref()));
            black_box(
                lh.scan_batch_with_stats(
                    "events",
                    &TableRef::main(),
                    filter.as_ref(),
                    projection.as_deref(),
                    None,
                )
                .unwrap(),
            );
        }
        for _ in 0..repeat {
            let t = Instant::now();
            black_box(full_path(&mut lh, filter.as_ref(), projection.as_deref()));
            full_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
        }
        for _ in 0..repeat {
            let t = Instant::now();
            let out = lh
                .scan_batch_with_stats(
                    "events",
                    &TableRef::main(),
                    filter.as_ref(),
                    projection.as_deref(),
                    None,
                )
                .unwrap();
            let elapsed = (t.elapsed().as_secs_f64() * 1e6) as u64;
            last = Some(out.1);
            push_samples.push(elapsed);
        }
        full_samples.sort_unstable();
        push_samples.sort_unstable();
        let full_p50 = percentile(&full_samples, 50.0);
        let push_p50 = percentile(&push_samples, 50.0);
        let stats = last.unwrap();
        println!(
            "{name} | full_p50={:.1}us | push_p50={:.1}us | speedup={:.2}x | rows={} | seg_pruned={} rg_pruned={} rg_scanned={} cols_decoded={} bytes={}",
            full_p50,
            push_p50,
            if push_p50 > 0.0 { full_p50 / push_p50 } else { 0.0 },
            push_batch.num_rows,
            stats.segments_pruned,
            stats.row_groups_pruned,
            stats.row_groups_scanned,
            stats.columns_decoded,
            stats.bytes_read
        );
    }

    // Limit pushdown vs full scan projection.
    let projection = Some(vec!["id".to_string(), "note".to_string()]);
    let mut full_samples = Vec::with_capacity(repeat);
    let mut push_samples = Vec::with_capacity(repeat);
    let mut last = None;
    for _ in 0..2 {
        black_box(full_path(&mut lh, None, projection.as_deref()));
        black_box(
            lh.scan_batch_with_stats("events", &TableRef::main(), None, projection.as_deref(), Some(10))
                .unwrap(),
        );
    }
    for _ in 0..repeat {
        let t = Instant::now();
        black_box(full_path(&mut lh, None, projection.as_deref()));
        full_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
    }
    for _ in 0..repeat {
        let t = Instant::now();
        let out = lh
            .scan_batch_with_stats("events", &TableRef::main(), None, projection.as_deref(), Some(10))
            .unwrap();
        let elapsed = (t.elapsed().as_secs_f64() * 1e6) as u64;
        last = Some(out.1);
        push_samples.push(elapsed);
    }
    full_samples.sort_unstable();
    push_samples.sort_unstable();
    let full_p50 = percentile(&full_samples, 50.0);
    let push_p50 = percentile(&push_samples, 50.0);
    let stats = last.unwrap();
    println!(
        "limit_10 | full_p50={:.1}us | push_p50={:.1}us | speedup={:.2}x | rg_scanned={} cols_decoded={}",
        full_p50,
        push_p50,
        if push_p50 > 0.0 { full_p50 / push_p50 } else { 0.0 },
        stats.row_groups_scanned,
        stats.columns_decoded
    );

    // Stats-only COUNT/MIN/MAX vs full row materialization + columnar aggregate.
    let aggs = vec![AggFunc::Count, AggFunc::Min(1), AggFunc::Max(1), AggFunc::Min(2), AggFunc::Max(2)];
    let mut full_samples = Vec::with_capacity(repeat);
    let mut push_samples = Vec::with_capacity(repeat);
    let mut last = None;
    for _ in 0..2 {
        let scanned = lh.scan_rows("events", &TableRef::main()).unwrap();
        let pairs: Vec<(String, ColumnType)> = scanned.schema.iter().map(|s| (s.name.clone(), s.col_type)).collect();
        let batch = batch_from_rows(&pairs, &scanned.rows).unwrap();
        black_box(columnar_aggregate(&batch, None, &aggs));
        black_box(lh.aggregate_with_stats("events", &TableRef::main(), None, &aggs).unwrap());
    }
    for _ in 0..repeat {
        let t = Instant::now();
        let scanned = lh.scan_rows("events", &TableRef::main()).unwrap();
        let pairs: Vec<(String, ColumnType)> = scanned.schema.iter().map(|s| (s.name.clone(), s.col_type)).collect();
        let batch = batch_from_rows(&pairs, &scanned.rows).unwrap();
        black_box(columnar_aggregate(&batch, None, &aggs));
        full_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
    }
    for _ in 0..repeat {
        let t = Instant::now();
        let out = lh.aggregate_with_stats("events", &TableRef::main(), None, &aggs).unwrap();
        let elapsed = (t.elapsed().as_secs_f64() * 1e6) as u64;
        last = Some(out.1);
        push_samples.push(elapsed);
    }
    full_samples.sort_unstable();
    push_samples.sort_unstable();
    let full_p50 = percentile(&full_samples, 50.0);
    let push_p50 = percentile(&push_samples, 50.0);
    let stats = last.unwrap();
    println!(
        "stats_aggregate | full_p50={:.1}us | push_p50={:.1}us | speedup={:.2}x | cols_decoded={} rg_scanned={}",
        full_p50,
        push_p50,
        if push_p50 > 0.0 { full_p50 / push_p50 } else { 0.0 },
        stats.columns_decoded,
        stats.row_groups_scanned
    );

    // Top-K with filter + projection.
    let filter = Some(FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(100))));
    let proj = vec!["id".to_string(), "val".to_string()];
    let key = SortKey { col: 1, ascending: false, nulls_first: false };
    let mut full_samples = Vec::with_capacity(repeat);
    let mut push_samples = Vec::with_capacity(repeat);
    let mut last = None;
    for _ in 0..2 {
        let (b, _) = full_path(&mut lh, filter.as_ref(), Some(&proj));
        let _ = axion_columnar::sort_batch(&b, &[key.clone()]).unwrap();
        black_box(lh.scan_top_k_with_stats("events", &TableRef::main(), filter.as_ref(), Some(&proj), &[key.clone()], 5, 0).unwrap());
    }
    for _ in 0..repeat {
        let t = Instant::now();
        let (b, _) = full_path(&mut lh, filter.as_ref(), Some(&proj));
        let sorted = axion_columnar::sort_batch(&b, &[key.clone()]).unwrap();
        black_box(sorted);
        full_samples.push((t.elapsed().as_secs_f64() * 1e6) as u64);
    }
    for _ in 0..repeat {
        let t = Instant::now();
        let out = lh.scan_top_k_with_stats("events", &TableRef::main(), filter.as_ref(), Some(&proj), &[key.clone()], 5, 0).unwrap();
        let elapsed = (t.elapsed().as_secs_f64() * 1e6) as u64;
        last = Some(out.1);
        push_samples.push(elapsed);
    }
    full_samples.sort_unstable();
    push_samples.sort_unstable();
    let full_p50 = percentile(&full_samples, 50.0);
    let push_p50 = percentile(&push_samples, 50.0);
    let stats = last.unwrap();
    println!(
        "top_k_5 | full_p50={:.1}us | push_p50={:.1}us | speedup={:.2}x | rg_pruned={} rg_scanned={} cols_decoded={}",
        full_p50,
        push_p50,
        if push_p50 > 0.0 { full_p50 / push_p50 } else { 0.0 },
        stats.row_groups_pruned,
        stats.row_groups_scanned,
        stats.columns_decoded
    );
}
