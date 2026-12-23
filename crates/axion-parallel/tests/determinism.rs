use std::cmp::Ordering;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;

use axion_columnar::{
    aggregate, filter_batch, AggFunc, ColumnArray, ColumnBatch, ColumnPredicate, NullBitmap,
};
use axion_hal::{Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_parallel::*;
use axion_schema::{cmp_value, ColumnType, Value};

fn configs() -> Vec<ParallelConfig> {
    let mut out = Vec::new();
    for threads in [1usize, 2, 4, 8] {
        for chunk_size in [1usize, 3, 7, 16, 113] {
            out.push(ParallelConfig::new(threads, chunk_size));
        }
    }
    out
}

fn no_rows() -> Vec<Row> {
    Vec::new()
}

fn make_rows() -> Vec<Row> {
    (0..37i64)
        .map(|i| {
            let col1 = if i % 7 == 0 {
                Value::Null
            } else if i % 5 == 0 {
                Value::Float((i % 9) as f64 + 0.25)
            } else {
                Value::Int((i * 13) % 41 - 20)
            };
            vec![
                Value::Int(i),
                col1,
                if i % 11 == 0 {
                    Value::Null
                } else {
                    Value::Float((i % 8) as f64 * 0.5)
                },
                Value::Text(format!("r{}", i % 6)),
            ]
        })
        .collect()
}

fn make_batch() -> ColumnBatch {
    let n = 37usize;
    let mut id_values = Vec::with_capacity(n);
    let mut id_valid = NullBitmap::new_empty();
    let mut score_values = Vec::with_capacity(n);
    let mut score_valid = NullBitmap::new_empty();
    let mut name_offsets = Vec::with_capacity(n + 1);
    let mut name_data = Vec::new();
    let mut name_valid = NullBitmap::new_empty();

    name_offsets.push(0u32);
    for i in 0..n {
        let id_ok = i % 7 != 0;
        id_valid.push(id_ok);
        id_values.push(if id_ok {
            ((i as i64 * 13) % 41) - 20
        } else {
            0
        });

        let score_ok = i % 11 != 0;
        score_valid.push(score_ok);
        score_values.push(if score_ok { (i % 8) as f64 * 0.25 } else { 0.0 });

        let name_ok = i % 5 != 0;
        name_valid.push(name_ok);
        if name_ok {
            name_data.extend_from_slice(format!("row{}", i % 6).as_bytes());
        }
        name_offsets.push(name_data.len() as u32);
    }

    let schema = vec![
        ("id".to_string(), ColumnType::Int),
        ("score".to_string(), ColumnType::Float),
        ("name".to_string(), ColumnType::Text),
    ];
    let columns = vec![
        ColumnArray::Int64 {
            values: id_values,
            validity: id_valid,
        },
        ColumnArray::Float64 {
            values: score_values,
            validity: score_valid,
        },
        ColumnArray::Utf8 {
            offsets: name_offsets,
            data: name_data,
            validity: name_valid,
        },
    ];
    ColumnBatch::new(schema, columns, n)
}

#[test]
fn work_splitting_is_stable_and_total_is_non_divisible() {
    for &(total, chunk) in &[(0usize, 3usize), (1, 5), (10, 3), (37, 7), (100, 99)] {
        let plan = split_work(total, chunk);
        assert_eq!(plan.total(), total);
        let chunks = plan.chunks();
        assert!(chunks.iter().map(WorkChunk::len).sum::<usize>() == total);
        for (i, chunk) in chunks.iter().enumerate() {
            assert_eq!(chunk.index, i);
            if i > 0 {
                assert_eq!(chunks[i - 1].end, chunk.start);
            }
            assert!(!chunk.is_empty());
            assert!(chunk.len() <= plan.chunk_size());
        }
    }
}

#[test]
fn map_filter_limit_and_fold_are_deterministic_across_threads() {
    let data: Vec<i64> = (0..257i64).map(|i| (i * 37 % 101) - 50).collect();
    let expected_bits: Vec<u64> = data
        .iter()
        .map(|x| ((*x as f64) * 0.125).to_bits())
        .collect();
    let expected_filtered: Vec<i64> = data
        .iter()
        .copied()
        .filter(|x| x % 3 == 0 || *x < -10)
        .collect();
    let expected_limit: Vec<i64> = data
        .iter()
        .copied()
        .filter(|x| x % 2 == 0)
        .take(11)
        .collect();
    let expected_fmap: Vec<i64> = data
        .iter()
        .copied()
        .filter(|x| *x > 0)
        .map(|x| x * 2)
        .take(9)
        .collect();
    let expected_indices: Vec<usize> = data
        .iter()
        .enumerate()
        .filter(|(_, x)| **x % 5 == 0)
        .map(|(i, _)| i)
        .collect();
    let expected_sum: i128 = data.iter().map(|x| *x as i128).sum();

    for cfg in configs() {
        for _ in 0..2 {
            let mapped_bits: Vec<u64> =
                par_map(&data, &cfg, |x| ((*x as f64) * 0.125).to_bits()).unwrap();
            assert_eq!(mapped_bits, expected_bits);

            assert_eq!(
                par_filter(&data, &cfg, |x| x % 3 == 0 || *x < -10).unwrap(),
                expected_filtered
            );
            assert_eq!(
                par_filter_limit(&data, &cfg, |x| x % 2 == 0, Some(11)).unwrap(),
                expected_limit
            );
            assert_eq!(
                par_filter_map_limit(
                    &data,
                    &cfg,
                    |x| if *x > 0 { Some(*x * 2) } else { None },
                    Some(9)
                )
                .unwrap(),
                expected_fmap
            );
            assert_eq!(
                par_filter_indices(&data, &cfg, |x| x % 5 == 0).unwrap(),
                expected_indices
            );
            assert!(par_filter_limit(&data, &cfg, |_| true, Some(0))
                .unwrap()
                .is_empty());
            assert!(par_filter_map_limit(&data, &cfg, |x| Some(*x), Some(0))
                .unwrap()
                .is_empty());
            assert_eq!(
                par_fold(
                    &data,
                    &cfg,
                    || 0i128,
                    |acc, x| acc + *x as i128,
                    |a, b| a + b
                )
                .unwrap(),
                expected_sum
            );
        }
    }
}

#[test]
fn empty_inputs_and_zero_config_are_safe() {
    let empty: Vec<i64> = Vec::new();
    let empty_rows = no_rows();
    let aggs = [
        AggFunc::Count,
        AggFunc::Sum(0),
        AggFunc::Min(0),
        AggFunc::Max(0),
        AggFunc::Avg(0),
    ];
    let null_aggs = vec![
        Value::Int(0),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ];
    let empty_batch = ColumnBatch::new(
        vec![("a".to_string(), ColumnType::Int)],
        vec![ColumnArray::Int64 {
            values: vec![],
            validity: NullBitmap::new_all_valid(0),
        }],
        0,
    );

    let mut all_cfgs = configs();
    all_cfgs.push(ParallelConfig::new(0, 0));

    for cfg in all_cfgs {
        assert!(par_map(&empty, &cfg, |x| *x).unwrap().is_empty());
        assert!(par_filter(&empty, &cfg, |_| true).unwrap().is_empty());
        assert!(par_filter_map(&empty, &cfg, |x| Some(*x))
            .unwrap()
            .is_empty());
        assert!(par_top_k(&empty, &cfg, 4, |a, b| a.cmp(b))
            .unwrap()
            .is_empty());
        assert_eq!(
            par_fold(&empty, &cfg, || 7i64, |a, x| a + *x, |a, b| a + b).unwrap(),
            7
        );
        assert!(par_row_filter(&empty_rows, &cfg, |_| true)
            .unwrap()
            .is_empty());
        assert_eq!(
            par_row_aggregate(&empty_rows, &cfg, &aggs).unwrap(),
            null_aggs
        );
        assert!(
            par_columnar_filter(&empty_batch, &[ColumnPredicate::Gt(0, Value::Int(0))], &cfg)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            par_columnar_aggregate(&empty_batch, None, &aggs, &cfg).unwrap(),
            null_aggs
        );
        assert_eq!(
            par_columnar_aggregate(&empty_batch, Some(&[]), &aggs, &cfg).unwrap(),
            null_aggs
        );
        let hash_index = HashIndex::<i64>::new();
        assert!(par_hash_join_probe(&hash_index, &[], &cfg)
            .unwrap()
            .is_empty());
        let row_index = RowIndex::build(&empty_rows, 0);
        assert!(par_index_join_probe(&row_index, &empty_rows, 0, &cfg)
            .unwrap()
            .is_empty());
    }

    let data: Vec<i64> = (0..10).collect();
    let cfg = ParallelConfig::new(0, 0);
    assert_eq!(
        par_map(&data, &cfg, |x| *x * 2).unwrap(),
        (0..10i64).map(|i| i * 2).collect::<Vec<_>>()
    );
    assert_eq!(
        par_fold(&data, &cfg, || 0i64, |a, x| a + *x, |a, b| a + b).unwrap(),
        45
    );
}

#[test]
fn errors_propagate_from_lowest_input_index() {
    let data: Vec<i64> = (0..200).collect();
    for cfg in configs() {
        for _ in 0..2 {
            let mapped: ParallelResult<Vec<i64>, String> = par_try_map(&data, &cfg, |x| {
                if *x >= 17 && *x % 11 == 0 {
                    Err(format!("bad {x}"))
                } else {
                    Ok(*x)
                }
            });
            match mapped {
                Err(ParallelError::Task(msg)) => assert_eq!(msg, "bad 22"),
                other => panic!("unexpected result: {other:?}"),
            }

            let filtered: ParallelResult<Vec<i64>, i64> = par_try_filter_map(&data, &cfg, |x| {
                if *x == 22 || *x == 33 || *x == 44 {
                    Err(*x)
                } else if x % 2 == 0 {
                    Ok(Some(*x))
                } else {
                    Ok(None)
                }
            });
            assert!(matches!(filtered, Err(ParallelError::Task(22))));

            let folded: ParallelResult<i64, i64> = par_try_fold(
                &data,
                &cfg,
                || 0i64,
                |acc, x| {
                    if x % 31 == 10 {
                        Err(*x)
                    } else {
                        Ok(acc + x)
                    }
                },
                |a, b| a + b,
            );
            assert!(matches!(folded, Err(ParallelError::Task(10))));
        }
    }

    let rows = make_rows();
    let first_error = rows
        .iter()
        .position(|row| matches!(row[0], Value::Int(i) if i >= 29))
        .unwrap();
    for cfg in configs() {
        let result: ParallelResult<Vec<i64>, usize> = par_row_try_map(&rows, &cfg, |row| {
            if let Some(Value::Int(i)) = row.first() {
                if *i >= 29 {
                    return Err(*i as usize);
                }
                Ok(*i)
            } else {
                Ok(-1)
            }
        });
        assert!(matches!(result, Err(ParallelError::Task(29))));
        assert_eq!(first_error, 29);
    }
}

#[test]
fn cancellation_stops_work_deterministically() {
    let data: Vec<i64> = (0..4096).collect();
    let pre_cancelled = CancelToken::new();
    pre_cancelled.cancel();
    for cfg in configs() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cfg = cfg.clone().with_cancel(pre_cancelled.clone());
        let calls_ref = Arc::clone(&calls);
        let res = par_map(&data, &cfg, move |x| {
            calls_ref.fetch_add(1, AtomicOrdering::Relaxed);
            *x
        })
        .unwrap_err();
        assert!(matches!(res, ParallelError::Cancelled));
        assert_eq!(calls.load(AtomicOrdering::Relaxed), 0);
    }

    for cfg in configs() {
        let token = CancelToken::new();
        let worker_token = token.clone();
        let cfg = cfg.with_cancel(token);
        let res = par_map(&data, &cfg, move |x| {
            if *x == 123 {
                worker_token.cancel();
            }
            *x
        })
        .unwrap_err();
        assert!(matches!(res, ParallelError::Cancelled));
    }
}

#[test]
fn row_filter_map_and_aggregate_determinism_with_nulls() {
    let rows = make_rows();
    let expected_filtered: Vec<Row> = rows
        .iter()
        .filter(|row| {
            matches!(row[0], Value::Int(i) if i % 3 == 0) && matches!(row[1], Value::Int(_))
        })
        .cloned()
        .collect();
    let expected_limit: Vec<Row> = expected_filtered.iter().take(5).cloned().collect();
    let expected_map: Vec<i64> = rows
        .iter()
        .map(|row| match row[0] {
            Value::Int(i) => i,
            _ => -1,
        })
        .collect();

    let mut min1: Option<Value> = None;
    let mut max1: Option<Value> = None;
    let mut sum2 = 0.0f64;
    let mut count2 = 0usize;
    for row in &rows {
        let v1 = &row[1];
        if !v1.is_null() {
            match &min1 {
                None => min1 = Some(v1.clone()),
                Some(cur) => {
                    if cmp_value(v1, cur) == Ordering::Less {
                        min1 = Some(v1.clone());
                    }
                }
            }
            match &max1 {
                None => max1 = Some(v1.clone()),
                Some(cur) => {
                    if cmp_value(v1, cur) == Ordering::Greater {
                        max1 = Some(v1.clone());
                    }
                }
            }
        }
        match &row[2] {
            Value::Float(f) => {
                sum2 += *f;
                count2 += 1;
            }
            Value::Int(i) => {
                sum2 += *i as f64;
                count2 += 1;
            }
            _ => {}
        }
    }
    let aggs = [
        AggFunc::Count,
        AggFunc::Sum(0),
        AggFunc::Min(0),
        AggFunc::Max(0),
        AggFunc::Sum(2),
        AggFunc::Avg(2),
        AggFunc::Min(1),
        AggFunc::Max(1),
    ];
    let expected_agg = vec![
        Value::Int(rows.len() as i64),
        Value::Int((0..37).sum()),
        Value::Int(0),
        Value::Int(36),
        Value::Float(sum2),
        Value::Float(sum2 / count2 as f64),
        min1.unwrap_or(Value::Null),
        max1.unwrap_or(Value::Null),
    ];

    for cfg in configs() {
        for _ in 0..2 {
            assert_eq!(
                par_row_filter(&rows, &cfg, |row| {
                    matches!(row[0], Value::Int(i) if i % 3 == 0) && matches!(row[1], Value::Int(_))
                })
                .unwrap(),
                expected_filtered
            );
            assert_eq!(
                par_row_filter_limit(
                    &rows,
                    &cfg,
                    |row| matches!(row[0], Value::Int(i) if i % 3 == 0)
                        && matches!(row[1], Value::Int(_)),
                    Some(5)
                )
                .unwrap(),
                expected_limit
            );
            assert_eq!(
                par_row_map(&rows, &cfg, |row| match row[0] {
                    Value::Int(i) => i,
                    _ => -1,
                })
                .unwrap(),
                expected_map
            );
            assert_eq!(par_row_aggregate(&rows, &cfg, &aggs).unwrap(), expected_agg);
        }
    }
}

#[test]
fn columnar_filter_map_and_aggregate_match_columnar_semantics() {
    let batch = make_batch();
    let predicate_sets = vec![
        vec![
            ColumnPredicate::Ge(0, Value::Int(4)),
            ColumnPredicate::Le(1, Value::Int(3)),
        ],
        vec![
            ColumnPredicate::Neq(0, Value::Int(10)),
            ColumnPredicate::IsNotNull(1),
        ],
        vec![ColumnPredicate::IsNotNull(2)],
        vec![ColumnPredicate::Eq(2, Value::Text("row1".to_string()))],
        vec![ColumnPredicate::Lt(0, Value::Float(20.5))],
        vec![
            ColumnPredicate::Gt(1, Value::Float(0.5)),
            ColumnPredicate::Neq(1, Value::Null),
        ],
    ];
    let expected_map: Vec<Value> = (0..batch.num_rows)
        .map(|row| batch.get_value(0, row))
        .collect();
    let aggs = [
        AggFunc::Count,
        AggFunc::Sum(0),
        AggFunc::Min(0),
        AggFunc::Max(0),
        AggFunc::Sum(1),
        AggFunc::Avg(1),
        AggFunc::Min(2),
        AggFunc::Max(2),
        AggFunc::Avg(0),
    ];
    let expected_agg = aggregate(&batch, None, &aggs);
    let selection = vec![0usize, 3, 7, 8, 11, 14, 20, 36];
    let expected_sel_agg = aggregate(&batch, Some(&selection), &aggs);

    for preds in &predicate_sets {
        let expected = filter_batch(&batch, preds);
        let expected_limited: Vec<usize> = expected.iter().copied().take(4).collect();
        for cfg in configs() {
            for _ in 0..2 {
                assert_eq!(par_columnar_filter(&batch, preds, &cfg).unwrap(), expected);
                assert_eq!(
                    par_columnar_filter_limit(&batch, preds, &cfg, Some(4)).unwrap(),
                    expected_limited
                );
            }
        }
    }

    for cfg in configs() {
        for _ in 0..2 {
            assert_eq!(
                par_columnar_map(&batch, &cfg, |row, b| b.get_value(0, row)).unwrap(),
                expected_map
            );
            assert_eq!(
                par_columnar_aggregate(&batch, None, &aggs, &cfg).unwrap(),
                expected_agg
            );
            assert_eq!(
                par_columnar_aggregate(&batch, Some(&selection), &aggs, &cfg).unwrap(),
                expected_sel_agg
            );
        }
    }
}

#[test]
fn hash_index_join_probe_is_deterministic() {
    let build_keys: Vec<i64> = (0..53).map(|i| (i * 3) % 17).collect();
    let index = HashIndex::from_slice(&build_keys);
    assert_eq!(index.len(), build_keys.len());
    assert_eq!(index.key_count(), 17);
    assert!(index.probe(&999).is_empty());

    let probe_keys: Vec<i64> = (0..71).map(|i| (i * 7) % 19).collect();
    let mut expected = Vec::new();
    for (probe_idx, key) in probe_keys.iter().enumerate() {
        for &build_idx in index.probe(key) {
            expected.push((probe_idx, build_idx));
        }
    }
    assert!(!expected.is_empty());

    for cfg in configs() {
        for _ in 0..2 {
            assert_eq!(
                par_hash_join_probe(&index, &probe_keys, &cfg).unwrap(),
                expected
            );
        }
    }

    let no_match = HashIndex::from_slice(&[1i64, 2]);
    assert!(par_hash_join_probe(&no_match, &[3i64, 4], &configs()[0])
        .unwrap()
        .is_empty());
    let empty = HashIndex::<i64>::new();
    assert!(par_hash_join_probe(&empty, &[1i64, 2], &configs()[0])
        .unwrap()
        .is_empty());
}

#[test]
fn row_index_join_probe_handles_nulls_and_duplicates() {
    let mut build_rows: Vec<Row> = (0..31i64)
        .map(|i| vec![Value::Int(i % 9), Value::Text(format!("b{i}"))])
        .collect();
    build_rows.push(vec![Value::Null, Value::Text("null".to_string())]);
    let index = RowIndex::build(&build_rows, 0);
    assert_eq!(index.len(), 31);
    assert_eq!(index.key_count(), 9);
    assert!(index.probe(&Value::Null).is_empty());

    let probe_rows: Vec<Row> = (0..47i64)
        .map(|i| {
            vec![if i % 8 == 0 {
                Value::Null
            } else {
                Value::Int((i * 5) % 11)
            }]
        })
        .collect();
    let mut expected = Vec::new();
    for (probe_idx, row) in probe_rows.iter().enumerate() {
        if let Some(key) = row.first() {
            for &build_idx in index.probe(key) {
                expected.push((probe_idx, build_idx));
            }
        }
    }
    assert!(!expected.is_empty());

    for cfg in configs() {
        for _ in 0..2 {
            assert_eq!(
                par_index_join_probe(&index, &probe_rows, 0, &cfg).unwrap(),
                expected
            );
        }
    }

    let empty = RowIndex::build(&no_rows(), 0);
    assert!(par_index_join_probe(&empty, &probe_rows, 0, &configs()[0])
        .unwrap()
        .is_empty());
}

#[test]
fn top_k_is_sorted_and_stable_across_threads() {
    let data: Vec<(i64, i64)> = (0..73i64).map(|i| (((i * 13) % 17) - 8, i)).collect();
    let cmp = |a: &(i64, i64), b: &(i64, i64)| a.0.cmp(&b.0);
    for k in [0usize, 1, 5, 17, 100] {
        let mut expected = data.clone();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        expected.truncate(k);
        for cfg in configs() {
            for _ in 0..2 {
                assert_eq!(par_top_k(&data, &cfg, k, cmp).unwrap(), expected);
            }
        }
    }

    let mut expected_desc = data.clone();
    expected_desc.sort_by(|a, b| b.0.cmp(&a.0));
    expected_desc.truncate(7);
    for cfg in configs() {
        assert_eq!(
            par_top_k(&data, &cfg, 7, |a: &(i64, i64), b: &(i64, i64)| b
                .0
                .cmp(&a.0))
            .unwrap(),
            expected_desc
        );
    }
}

#[test]
fn env_backed_rows_roundtrip_and_parallel_scan() {
    let mut env = SimEnv::new(4242, FaultConfig::lossless());
    let rows = make_rows();
    write_env_rows(&mut env, "table.axrow", &rows).unwrap();
    let loaded = read_env_rows(&mut env, "table.axrow").unwrap();
    assert_eq!(loaded, rows);

    let expected_filtered: Vec<Row> = loaded
        .iter()
        .filter(|row| {
            matches!(row.get(3), Some(Value::Text(_)))
                && matches!(row[0], Value::Int(i) if i % 2 == 0)
        })
        .cloned()
        .collect();
    let aggs = [
        AggFunc::Count,
        AggFunc::Sum(0),
        AggFunc::Min(0),
        AggFunc::Max(0),
        AggFunc::Avg(2),
    ];
    let expected_agg = par_row_aggregate(&loaded, &ParallelConfig::new(1, 1024), &aggs).unwrap();
    for cfg in configs() {
        assert_eq!(
            par_row_filter(&loaded, &cfg, |row| {
                matches!(row.get(3), Some(Value::Text(_)))
                    && matches!(row[0], Value::Int(i) if i % 2 == 0)
            })
            .unwrap(),
            expected_filtered
        );
        assert_eq!(
            par_row_aggregate(&loaded, &cfg, &aggs).unwrap(),
            expected_agg
        );
    }

    write_env_rows(&mut env, "empty.axrow", &[]).unwrap();
    assert!(read_env_rows(&mut env, "empty.axrow").unwrap().is_empty());

    {
        let mut file = env.open_file("bad.axrow").unwrap();
        file.set_len(0).unwrap();
        file.write_all_at(0, b"AXROW1\xff\xff\xff\xff").unwrap();
        file.sync_all().unwrap();
    }
    let err1 = read_env_rows(&mut env, "bad.axrow").unwrap_err();
    let err2 = read_env_rows(&mut env, "bad.axrow").unwrap_err();
    assert!(matches!(err1, IoError::InvalidInput(_)));
    assert_eq!(err1, err2);
    assert!(matches!(
        read_env_rows(&mut env, "missing.axrow").unwrap_err(),
        IoError::InvalidInput(_)
    ));
}

#[test]
fn worker_panic_is_reported_as_worker_panicked() {
    let data: Vec<i64> = (0..200).collect();
    for cfg in configs() {
        let res = par_map(&data, &cfg, |x| {
            if *x == 77 {
                panic!("boom for test");
            }
            *x
        });
        assert!(matches!(res, Err(ParallelError::WorkerPanicked)));
    }
}

#[test]
fn floating_reductions_are_bit_identical_across_threads_and_repeats() {
    let rows: Vec<Row> = (0..513i64)
        .map(|i| vec![Value::Float(0.1 + ((i % 17) as f64) * 0.03)])
        .collect();
    let aggs = [AggFunc::Sum(0), AggFunc::Avg(0)];

    let mut values = Vec::with_capacity(rows.len());
    let mut validity = NullBitmap::new_empty();
    for row in &rows {
        if let Some(Value::Float(f)) = row.first() {
            values.push(*f);
            validity.push(true);
        }
    }
    let batch = ColumnBatch::new(
        vec![("v".to_string(), ColumnType::Float)],
        vec![ColumnArray::Float64 { values, validity }],
        rows.len(),
    );

    let mut expected_bits: Option<Vec<u64>> = None;
    for threads in [1usize, 2, 4, 8] {
        // Fixed chunk_size keeps the reduction tree identical while only threads vary.
        let cfg = ParallelConfig::new(threads, 7);
        for _ in 0..4 {
            let row_vals = par_row_aggregate(&rows, &cfg, &aggs).unwrap();
            let row_bits: Vec<u64> = row_vals
                .iter()
                .map(|v| match v {
                    Value::Float(f) => f.to_bits(),
                    _ => 0,
                })
                .collect();
            assert_eq!(row_bits.len(), 2);

            let col_vals = par_columnar_aggregate(&batch, None, &aggs, &cfg).unwrap();
            let col_bits: Vec<u64> = col_vals
                .iter()
                .map(|v| match v {
                    Value::Float(f) => f.to_bits(),
                    _ => 0,
                })
                .collect();
            assert_eq!(col_bits.len(), 2);

            match &expected_bits {
                Some(expected) => {
                    assert_eq!(&row_bits, expected);
                    assert_eq!(&col_bits, expected);
                }
                None => {
                    assert_eq!(row_bits, col_bits);
                    expected_bits = Some(row_bits);
                }
            }
        }
    }
}
