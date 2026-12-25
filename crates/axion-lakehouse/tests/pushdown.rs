use axion_columnar::{
    aggregate as columnar_aggregate, try_filter_batch_expr, AggFunc, ColumnBatch,
    ColumnPredicate, CompareOp, FilterExpr, ScalarExpr, SortKey,
};
use axion_lakehouse::{
    batch_from_rows, rows_from_batch, ColumnSpec, Lakehouse, LakehouseError, MemoryObjectStore,
    ObjectStore, TableRef,
};
use axion_schema::{ColumnType, Value};

fn full_schema() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("v", ColumnType::Int, true),
        ColumnSpec::new("note", ColumnType::Text, true),
        ColumnSpec::new("flag", ColumnType::Bool, true),
        ColumnSpec::new("score", ColumnType::Float, true),
        ColumnSpec::new("d", ColumnType::Date, true),
        ColumnSpec::new("ts", ColumnType::Timestamp, true),
        ColumnSpec::new("blob", ColumnType::Blob, true),
    ]
}

fn full_rows() -> Vec<Vec<Value>> {
    (1..=2050i64)
        .map(|id| {
            let row = vec![
                Value::Int(id),
                if id % 2 == 0 { Value::Int(0) } else { Value::Int(99) },
                if id % 7 == 0 {
                    Value::Null
                } else if id % 11 == 0 {
                    Value::Text("a_b".to_string())
                } else {
                    Value::Text(format!("row-{:04}", id))
                },
                if id % 13 == 0 {
                    Value::Null
                } else {
                    Value::Bool(id % 2 == 0)
                },
                if id % 17 == 0 {
                    Value::Null
                } else {
                    Value::Float(id as f64 * 0.5)
                },
                if id % 19 == 0 {
                    Value::Null
                } else {
                    Value::Date(id as i32)
                },
                if id % 23 == 0 {
                    Value::Null
                } else {
                    Value::Timestamp(id * 1_000)
                },
                if id % 29 == 0 {
                    Value::Null
                } else {
                    Value::Blob(vec![(id % 251) as u8, 0, 1])
                },
            ];
            row
        })
        .collect()
}

fn full_batch() -> ColumnBatch {
    let pairs: Vec<(String, ColumnType)> = full_schema()
        .into_iter()
        .map(|s| (s.name, s.col_type))
        .collect();
    batch_from_rows(&pairs, &full_rows()).unwrap()
}

fn expected_filtered(filter: &FilterExpr, expected_projection: &[&str]) -> Vec<Vec<Value>> {
    let batch = full_batch();
    let selection = try_filter_batch_expr(&batch, filter).unwrap();
    let rows = rows_from_batch(&batch);
    let out_idx: Vec<usize> = expected_projection
        .iter()
        .map(|name| batch.column_index(name).unwrap())
        .collect();
    selection
        .into_iter()
        .map(|r| out_idx.iter().map(|&c| rows[r][c].clone()).collect())
        .collect()
}

#[test]
fn lakehouse_scan_filters_projection_limit_topk_and_counters() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("t", full_schema(), "id").unwrap();
    lh.append_rows("t", "main", full_rows()).unwrap();

    let base_rows = lh.scan_rows("t", &TableRef::main()).unwrap().rows;
    let (batch, base_stats) = lh
        .scan_batch_with_stats("t", &TableRef::main(), None, None, None)
        .unwrap();
    assert_eq!(rows_from_batch(&batch), base_rows);
    assert_eq!(base_stats.segments_total, 1);
    assert_eq!(base_stats.segments_scanned, 1);
    assert_eq!(base_stats.row_groups_scanned, 3);
    assert_eq!(base_stats.columns_decoded, 3 * 8);
    assert!(base_stats.bytes_read > 0);

    // Row-group pruning with IN/BETWEEN on the primary key and projection pushdown.
    let filter = FilterExpr::Pred(ColumnPredicate::In {
        col: 0,
        values: vec![Value::Int(1), Value::Int(2), Value::Int(2049), Value::Int(2050)],
        negated: false,
    });
    let (batch, stats) = lh
        .scan_batch_with_stats(
            "t",
            &TableRef::main(),
            Some(&filter),
            Some(&["id".to_string(), "note".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(rows_from_batch(&batch), expected_filtered(&filter, &["id", "note"]));
    assert_eq!(stats.row_groups_scanned, 2);
    assert!(stats.row_groups_pruned >= 1, "{stats:?}");
    assert!(stats.columns_decoded <= 4, "{stats:?}");

    let between = FilterExpr::Pred(ColumnPredicate::Between {
        col: 0,
        low: Value::Int(1025),
        high: Value::Int(2048),
        negated: false,
    });
    let (batch, stats) = lh
        .scan_batch_with_stats(
            "t",
            &TableRef::main(),
            Some(&between),
            Some(&["id".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(rows_from_batch(&batch), expected_filtered(&between, &["id"]));
    assert_eq!(stats.row_groups_scanned, 1);
    assert_eq!(stats.row_groups_pruned, 2);
    assert_eq!(stats.columns_decoded, 1);

    // Late materialization: filter matches nothing in any group, projection-only columns
    // stay undecoded.
    let late = FilterExpr::Pred(ColumnPredicate::Eq(1, Value::Int(50)));
    let (batch, stats) = lh
        .scan_batch_with_stats(
            "t",
            &TableRef::main(),
            Some(&late),
            Some(&["id".to_string(), "note".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(batch.num_rows, 0);
    assert_eq!(stats.row_groups_scanned, 3);
    assert_eq!(stats.columns_decoded, 6);

    // Predicate matrix parity against scan_rows + columnar filter oracle.
    let filters = vec![
        FilterExpr::Pred(ColumnPredicate::Neq(0, Value::Int(1))),
        FilterExpr::Pred(ColumnPredicate::Lt(1, Value::Int(10))),
        FilterExpr::Pred(ColumnPredicate::Le(1, Value::Int(0))),
        FilterExpr::Pred(ColumnPredicate::Gt(4, Value::Float(500.0))),
        FilterExpr::Pred(ColumnPredicate::Ge(4, Value::Float(1000.0))),
        FilterExpr::Pred(ColumnPredicate::IsNull(2)),
        FilterExpr::Pred(ColumnPredicate::IsNotNull(2)),
        FilterExpr::Pred(ColumnPredicate::In {
            col: 1,
            values: vec![Value::Int(0), Value::Null],
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::In {
            col: 1,
            values: vec![Value::Int(0), Value::Null],
            negated: true,
        }),
        FilterExpr::Pred(ColumnPredicate::Between {
            col: 4,
            low: Value::Float(0.0),
            high: Value::Float(100.0),
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::Between {
            col: 4,
            low: Value::Float(0.0),
            high: Value::Float(100.0),
            negated: true,
        }),
        FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "row-01%".to_string(),
            case_insensitive: false,
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "a\\_b".to_string(),
            case_insensitive: false,
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "%A%".to_string(),
            case_insensitive: true,
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "row%".to_string(),
            case_insensitive: false,
            negated: true,
        }),
        FilterExpr::Pred(ColumnPredicate::IsBool {
            col: 3,
            value: true,
            negated: false,
        }),
        FilterExpr::Pred(ColumnPredicate::IsBool {
            col: 3,
            value: false,
            negated: true,
        }),
        FilterExpr::And(vec![
            FilterExpr::Pred(ColumnPredicate::IsNotNull(2)),
            FilterExpr::Or(vec![
                FilterExpr::Pred(ColumnPredicate::Eq(3, Value::Bool(true))),
                FilterExpr::Pred(ColumnPredicate::In {
                    col: 0,
                    values: vec![Value::Int(1), Value::Int(2), Value::Int(3)],
                    negated: false,
                }),
            ]),
        ]),
        FilterExpr::Not(Box::new(FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "row-00%".to_string(),
            case_insensitive: false,
            negated: false,
        }))),
        FilterExpr::ScalarCompare {
            left: ScalarExpr::add(ScalarExpr::Column(1), ScalarExpr::Literal(Value::Int(1))),
            op: CompareOp::Eq,
            right: ScalarExpr::Literal(Value::Int(1)),
        },
        FilterExpr::ScalarIsNull {
            expr: ScalarExpr::cast(ScalarExpr::Column(0), ColumnType::Text),
            negated: true,
        },
        FilterExpr::ScalarIsBool {
            expr: ScalarExpr::Column(3),
            value: true,
            negated: false,
        },
        FilterExpr::ScalarLike {
            expr: ScalarExpr::Column(2),
            pattern: ScalarExpr::Literal(Value::Text("row-20%".to_string())),
            case_insensitive: false,
            negated: false,
        },
    ];
    for filter in &filters {
        let expected = expected_filtered(filter, &["id", "score", "note"]);
        let (batch, stats) = lh
            .scan_batch_with_stats(
                "t",
                &TableRef::main(),
                Some(filter),
                Some(&["id".to_string(), "score".to_string(), "note".to_string()]),
                None,
            )
            .unwrap_or_else(|e| panic!("filter {filter:?}: {e}"));
        assert_eq!(rows_from_batch(&batch), expected, "filter={filter:?} stats={stats:?}");
    }

    // Limit pushdown on the single-Insert fast path only touches the first row group.
    let (limited, stats) = lh
        .scan_batch_with_stats(
            "t",
            &TableRef::main(),
            None,
            Some(&["id".to_string(), "note".to_string()]),
            Some(5),
        )
        .unwrap();
    assert_eq!(rows_from_batch(&limited), base_rows[..5].iter().map(|r| vec![r[0].clone(), r[2].clone()]).collect::<Vec<_>>());
    assert_eq!(stats.row_groups_scanned, 1);
    assert_eq!(stats.columns_decoded, 2);

    // Top-K after filter/projection pushdown.
    let (top, stats) = lh
        .scan_top_k_with_stats(
            "t",
            &TableRef::main(),
            Some(&FilterExpr::Pred(ColumnPredicate::Ge(0, Value::Int(100)))),
            Some(&["id".to_string(), "note".to_string()]),
            &[SortKey {
                col: 0,
                ascending: false,
                nulls_first: false,
            }],
            3,
            1,
        )
        .unwrap();
    let expected_top: Vec<Vec<Value>> = base_rows
        .iter()
        .filter(|r| matches!(r[0], Value::Int(v) if v >= 100))
        .rev()
        .skip(1)
        .take(3)
        .map(|r| vec![r[0].clone(), r[2].clone()])
        .collect();
    assert_eq!(rows_from_batch(&top), expected_top);
    assert!(stats.columns_decoded < 2 * 3 * 3, "{stats:?}");
}

#[test]
fn lakehouse_segment_pruning_reduces_bytes_and_preserves_time_travel() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    let schema = vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("v", ColumnType::Int, false),
        ColumnSpec::new("note", ColumnType::Text, true),
    ];
    lh.create_table("seg", schema, "id").unwrap();
    for (start, end) in [(1i64, 200i64), (201, 400), (401, 600)] {
        let rows: Vec<Vec<Value>> = (start..=end)
            .map(|id| vec![Value::Int(id), Value::Int(id * 2), Value::Text(format!("n{id}"))])
            .collect();
        lh.append_rows("seg", "main", rows).unwrap();
    }
    let manifest = lh.resolve_manifest("seg", &TableRef::main()).unwrap();
    assert_eq!(manifest.segments.len(), 3);

    let filter = FilterExpr::Pred(ColumnPredicate::Between {
        col: 0,
        low: Value::Int(401),
        high: Value::Int(450),
        negated: false,
    });
    let (batch, stats) = lh
        .scan_batch_with_stats(
            "seg",
            &TableRef::main(),
            Some(&filter),
            Some(&["id".to_string(), "note".to_string()]),
            None,
        )
        .unwrap();
    let rows = rows_from_batch(&batch);
    assert_eq!(rows.len(), 50);
    assert_eq!(rows[0][0], Value::Int(401));
    assert_eq!(rows[49][0], Value::Int(450));
    assert_eq!(stats.segments_scanned, 1);
    assert_eq!(stats.segments_pruned, 2);
    assert!(stats.bytes_read < 1024 * 1024);

    // Filter spanning all segments still matches scan_rows/row oracle.
    let all_rows = lh.scan_rows("seg", &TableRef::main()).unwrap().rows;
    for filter in [
        FilterExpr::Pred(ColumnPredicate::Like {
            col: 2,
            pattern: "n%".to_string(),
            case_insensitive: false,
            negated: false,
        }),
        FilterExpr::Or(vec![
            FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(1))),
            FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(600))),
        ]),
        FilterExpr::Not(Box::new(FilterExpr::Pred(ColumnPredicate::Le(1, Value::Int(100))))),
    ] {
        let full = batch_from_rows(
            &[
                ("id".to_string(), ColumnType::Int),
                ("v".to_string(), ColumnType::Int),
                ("note".to_string(), ColumnType::Text),
            ],
            &all_rows,
        )
        .unwrap();
        let selection = try_filter_batch_expr(&full, &filter).unwrap();
        let expected: Vec<Vec<Value>> = selection
            .into_iter()
            .map(|r| vec![all_rows[r][0].clone(), all_rows[r][2].clone()])
            .collect();
        let (batch, _) = lh
            .scan_batch_with_stats(
                "seg",
                &TableRef::main(),
                Some(&filter),
                Some(&["id".to_string(), "note".to_string()]),
                None,
            )
            .unwrap();
        assert_eq!(rows_from_batch(&batch), expected, "filter={filter:?}");
    }

    // Branch/tag/time travel combinations share the same scan pushdown.
    lh.create_tag("seg", "t0", &TableRef::main()).unwrap();
    lh.create_branch("seg", "dev", &TableRef::tag("t0")).unwrap();
    lh.upsert_rows(
        "seg",
        "main",
        vec![vec![Value::Int(1), Value::Int(999), Value::Text("changed".into())]],
    )
    .unwrap();
    lh.delete_keys("seg", "main", vec![Value::Int(600)]).unwrap();
    let old_tag = lh
        .scan_batch_with_stats(
            "seg",
            &TableRef::tag("t0"),
            Some(&FilterExpr::Pred(ColumnPredicate::In {
                col: 0,
                values: vec![Value::Int(1), Value::Int(600)],
                negated: false,
            })),
            Some(&["id".to_string(), "v".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(
        rows_from_batch(&old_tag.0),
        vec![
            vec![Value::Int(1), Value::Int(2)],
            vec![Value::Int(600), Value::Int(1200)]
        ]
    );
    let branch_rows = lh
        .scan_batch_with_stats(
            "seg",
            &TableRef::branch("dev"),
            Some(&FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(1)))),
            Some(&["v".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(rows_from_batch(&branch_rows.0), vec![vec![Value::Int(2)]]);
    let main_rows = lh
        .scan_batch_with_stats(
            "seg",
            &TableRef::main(),
            Some(&FilterExpr::Pred(ColumnPredicate::In {
                col: 0,
                values: vec![Value::Int(1), Value::Int(600)],
                negated: false,
            })),
            Some(&["id".to_string(), "v".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(
        rows_from_batch(&main_rows.0),
        vec![vec![Value::Int(1), Value::Int(999)]]
    );
}

#[test]
fn lakehouse_aggregate_pushdown_schema_evolution_and_corruption_fail_closed() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    let schema = vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("v", ColumnType::Int, true),
        ColumnSpec::new("f", ColumnType::Float, true),
        ColumnSpec::new("note", ColumnType::Text, true),
    ];
    lh.create_table("a", schema, "id").unwrap();
    let rows: Vec<Vec<Value>> = (1..=2050i64)
        .map(|id| {
            vec![
                Value::Int(id),
                if id % 5 == 0 { Value::Null } else { Value::Int(id % 97) },
                if id % 7 == 0 { Value::Null } else { Value::Float(id as f64 * 0.25) },
                if id % 11 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("s-{:04}", id % 50))
                },
            ]
        })
        .collect();
    lh.append_rows("a", "main", rows[..1000].to_vec()).unwrap();
    lh.append_rows("a", "main", rows[1000..].to_vec()).unwrap();

    let scan_rows = lh.scan_rows("a", &TableRef::main()).unwrap();
    let pairs: Vec<(String, ColumnType)> = scan_rows
        .schema
        .iter()
        .map(|s| (s.name.clone(), s.col_type))
        .collect();
    let full = batch_from_rows(&pairs, &scan_rows.rows).unwrap();

    // Stats-only COUNT/MIN/MAX pushdown over all-Insert segments: zero columns decoded.
    let aggs = vec![
        AggFunc::Count,
        AggFunc::Min(1),
        AggFunc::Max(1),
        AggFunc::Min(3),
        AggFunc::Max(3),
    ];
    let (values, stats) = lh
        .aggregate_with_stats("a", &TableRef::main(), None, &aggs)
        .unwrap();
    assert_eq!(values, columnar_aggregate(&full, None, &aggs));
    assert_eq!(stats.columns_decoded, 0);
    assert!(stats.segments_scanned == 2);
    assert!(stats.bytes_read > 0);

    let count_only = lh
        .aggregate_with_stats("a", &TableRef::main(), None, &[AggFunc::Count])
        .unwrap();
    assert_eq!(count_only.0, vec![Value::Int(2050)]);
    assert_eq!(count_only.1.columns_decoded, 0);

    // Filtered/distinct aggregate fallback decodes only aggregate operand columns.
    let filter = FilterExpr::Pred(ColumnPredicate::Gt(0, Value::Int(1500)));
    let aggs = vec![
        AggFunc::Count,
        AggFunc::CountCol(1),
        AggFunc::CountDistinct(1),
        AggFunc::Sum(1),
        AggFunc::Avg(2),
        AggFunc::Min(3),
        AggFunc::Max(3),
    ];
    let (values, stats) = lh
        .aggregate_with_stats("a", &TableRef::main(), Some(&filter), &aggs)
        .unwrap();
    let selection = try_filter_batch_expr(&full, &filter).unwrap();
    let expected = columnar_aggregate(&full, Some(&selection), &aggs);
    assert_eq!(values, expected);
    assert!(stats.columns_decoded > 0);
    assert!(stats.columns_decoded < 4 * 3 * 2, "{stats:?}");

    // Upsert/delete mutation snapshot falls back to decoded aggregate and stays exact.
    lh.upsert_rows(
        "a",
        "main",
        vec![
            vec![Value::Int(1), Value::Int(1234), Value::Float(1.5), Value::Text("up".into())],
            vec![Value::Int(3000), Value::Null, Value::Null, Value::Null],
        ],
    )
    .unwrap();
    lh.delete_keys("a", "main", vec![Value::Int(2)]).unwrap();
    let scan_rows = lh.scan_rows("a", &TableRef::main()).unwrap();
    let full = batch_from_rows(&pairs, &scan_rows.rows).unwrap();
    let (values, _) = lh
        .aggregate_with_stats("a", &TableRef::main(), None, &aggs)
        .unwrap();
    assert_eq!(values, columnar_aggregate(&full, None, &aggs));

    // Schema evolution: add defaults, filters work on old segments via defaults.
    let id = lh
        .add_column(
            "a",
            "main",
            ColumnSpec::new("extra", ColumnType::Int, false).with_default(Value::Int(7)),
        )
        .unwrap();
    assert!(id > 0);
    let filter_new = FilterExpr::And(vec![
        FilterExpr::Pred(ColumnPredicate::Eq(4, Value::Int(7))),
        FilterExpr::Pred(ColumnPredicate::In {
            col: 0,
            values: vec![Value::Int(1), Value::Int(3000)],
            negated: false,
        }),
    ]);
    let (batch, _) = lh
        .scan_batch_with_stats(
            "a",
            &TableRef::main(),
            Some(&filter_new),
            Some(&["id".to_string(), "extra".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(
        rows_from_batch(&batch),
        vec![
            vec![Value::Int(1), Value::Int(7)],
            vec![Value::Int(3000), Value::Int(7)],
        ]
    );
    // Evolved projection works with no filter.
    let (batch, _) = lh
        .scan_batch_with_stats(
            "a",
            &TableRef::main(),
            Some(&FilterExpr::Pred(ColumnPredicate::Eq(0, Value::Int(1)))),
            Some(&["id".to_string(), "extra".to_string()]),
            None,
        )
        .unwrap();
    assert_eq!(
        rows_from_batch(&batch),
        vec![vec![Value::Int(1), Value::Int(7)]]
    );

    // Corrupt manifest metadata (valid CRC summary mismatching segment header) fails closed.
    let head = lh.resolve_manifest("a", &TableRef::main()).unwrap();
    let mut tampered = head.clone();
    if let Some(groups) = tampered
        .segments
        .last_mut()
        .and_then(|s| s.stats.as_mut())
        .and_then(|s| s.row_groups.as_mut())
    {
        groups[0].columns[0].max = Some(Value::Int(9_999_999));
    }
    lh.store_mut()
        .put(
            &format!("tables/a/manifests/{:020}.mf", head.id),
            &tampered.encode(),
        )
        .unwrap();
    assert!(matches!(
        lh.scan_batch("a", &TableRef::main(), None, Some(&["id".to_string()])),
        Err(LakehouseError::Corrupt(_))
    ));

    // Corrupt segment CRC fails closed.
    let mut lh2 = Lakehouse::new(MemoryObjectStore::new());
    lh2.create_table("c", vec![ColumnSpec::new("id", ColumnType::Int, false)], "id")
        .unwrap();
    lh2.append_rows(
        "c",
        "main",
        vec![vec![Value::Int(1)], vec![Value::Int(2)]],
    )
    .unwrap();
    let key = lh2
        .resolve_manifest("c", &TableRef::main())
        .unwrap()
        .segments[0]
        .key
        .clone();
    let mut bytes = lh2.store_mut().get(&key).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    lh2.store_mut().put(&key, &bytes).unwrap();
    assert!(matches!(
        lh2.scan_batch("c", &TableRef::main(), None, None),
        Err(LakehouseError::Corrupt(_))
    ));
}
