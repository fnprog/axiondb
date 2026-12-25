use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::codec::{encode_key_value, encode_row, row_key};
use axion_schema::{QueryResult, RowFilter, SchemaError, TableEngine, Value};
use axion_storage::{StorageEngine, WriteBatch};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn setup() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(9310, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "projected_sql").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE wide (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                amount INT,
                note TEXT,
                extra TEXT
             );
             CREATE INDEX idx_wide_grp ON wide (grp);
             INSERT INTO wide VALUES
                (1, 1, 10, 'alpha', 'extra-1'),
                (2, 1, NULL, 'beta', 'extra-2'),
                (3, 2, 30, NULL, 'extra-3'),
                (4, 2, 40, 'delta', 'extra-4'),
                (5, 3, 50, 'epsilon', 'extra-5');",
        )
        .unwrap();
    engine
}

#[test]
fn projected_select_range_index_and_pk_preserve_results() {
    let mut engine = setup();

    // Projection omits the wide TEXT columns while predicate uses non-projected column.
    let filtered = engine
        .execute_sql("SELECT id, amount FROM wide WHERE grp = 2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(3), Value::Int(30)],
            vec![Value::Int(4), Value::Int(40)],
        ]
    );

    let pk = engine
        .execute_sql("SELECT note FROM wide WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&pk[0]),
        &vec![vec![Value::Text("beta".into())]]
    );

    let range = engine
        .execute_sql("SELECT id, grp, amount FROM wide WHERE grp >= 1 AND grp <= 2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&range[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(1), Value::Null],
            vec![Value::Int(3), Value::Int(2), Value::Int(30)],
            vec![Value::Int(4), Value::Int(2), Value::Int(40)],
        ]
    );

    // Predicate on a TEXT column not in the output.
    let text_pred = engine
        .execute_sql("SELECT id FROM wide WHERE note LIKE 'e%' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&text_pred[0]),
        &vec![vec![Value::Int(5)]]
    );

    // ORDER BY a column not in the projection.
    let ordered = engine
        .execute_sql("SELECT id FROM wide ORDER BY amount DESC, id ASC;")
        .unwrap();
    assert_eq!(
        rows(&ordered[0]),
        &vec![
            vec![Value::Int(5)],
            vec![Value::Int(4)],
            vec![Value::Int(3)],
            vec![Value::Int(1)],
            vec![Value::Int(2)],
        ]
    );

    let distinct = engine
        .execute_sql("SELECT DISTINCT grp FROM wide ORDER BY grp;")
        .unwrap();
    assert_eq!(
        rows(&distinct[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
}

#[test]
fn projected_group_and_aggregate_paths_preserve_results() {
    let mut engine = setup();

    let grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount)
             FROM wide GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(10),
                Value::Int(10),
                Value::Int(10),
            ],
            vec![
                Value::Int(2),
                Value::Int(2),
                Value::Int(70),
                Value::Int(30),
                Value::Int(40),
            ],
            vec![
                Value::Int(3),
                Value::Int(1),
                Value::Int(50),
                Value::Int(50),
                Value::Int(50),
            ],
        ]
    );

    let filtered = engine
        .execute_sql(
            "SELECT grp, COUNT(amount) AS n FROM wide
             WHERE note IS NOT NULL GROUP BY grp HAVING COUNT(*) >= 1 ORDER BY grp;",
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(1)],
            vec![Value::Int(3), Value::Int(1)],
        ]
    );

    let scalar = engine
        .execute_sql("SELECT SUM(amount), MAX(note) FROM wide;")
        .unwrap();
    assert_eq!(
        rows(&scalar[0]),
        &vec![vec![Value::Int(130), Value::Text("epsilon".into())]]
    );
}

#[test]
fn projected_select_respects_rls_filters_on_unselected_columns() {
    let mut engine = setup();
    let filters = vec![RowFilter {
        table: "wide".to_string(),
        column: "grp".to_string(),
        value: Value::Int(2),
    }];
    let result = engine
        .execute_sql_with_row_filters("SELECT id, note FROM wide ORDER BY id;", &filters)
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(3), Value::Null],
            vec![Value::Int(4), Value::Text("delta".into())],
        ]
    );
}

#[test]
fn projected_queries_fall_back_for_joins_ctes_views_and_alter() {
    let mut engine = setup();
    engine
        .execute_sql(
            "CREATE TABLE other (id INT PRIMARY KEY, tag TEXT);
             INSERT INTO other VALUES (1, 'one'), (2, 'two');",
        )
        .unwrap();

    let joined = engine
        .execute_sql(
            "SELECT w.id, o.tag FROM wide w JOIN other o ON w.id = o.id ORDER BY w.id;",
        )
        .unwrap();
    assert_eq!(
        rows(&joined[0]),
        &vec![
            vec![Value::Int(1), Value::Text("one".into())],
            vec![Value::Int(2), Value::Text("two".into())],
        ]
    );

    engine
        .execute_sql("ALTER TABLE wide ADD COLUMN score INT;")
        .unwrap();
    let padded = engine
        .execute_sql("SELECT id, score FROM wide WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&padded[0]),
        &vec![vec![Value::Int(1), Value::Null]]
    );
    engine
        .execute_sql("ALTER TABLE wide ADD COLUMN flag INT DEFAULT 7;")
        .unwrap();
    let defaulted = engine
        .execute_sql("SELECT id, flag FROM wide WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&defaulted[0]),
        &vec![vec![Value::Int(1), Value::Int(7)]]
    );

    engine
        .execute_sql("CREATE VIEW wide_v AS SELECT id, note FROM wide;")
        .unwrap();
    let viewed = engine
        .execute_sql("SELECT id, note FROM wide_v WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&viewed[0]),
        &vec![vec![Value::Int(1), Value::Text("alpha".into())]]
    );
}

#[test]
fn projected_decode_handles_all_types_nulls_and_padding() {
    let mut env = SimEnv::new(9311, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "projected_types").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE all_types (
                id INT PRIMARY KEY, i INT, f FLOAT, b BOOL, d DATE, ts TIMESTAMP,
                t1 TEXT, t2 TEXT, raw BLOB
             );",
        )
        .unwrap();
    let input = vec![
        vec![
            Value::Int(1),
            Value::Int(42),
            Value::Float(3.5),
            Value::Bool(true),
            Value::Date(19_724),
            Value::Timestamp(1_704_164_645_000_000),
            Value::Text("héllo".into()),
            Value::Text("z".into()),
            Value::Blob(vec![0, 1, 2, 255]),
        ],
        vec![
            Value::Int(2),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Text("tail".into()),
            Value::Null,
        ],
        vec![
            Value::Int(3),
            Value::Int(-7),
            Value::Float(-0.0),
            Value::Bool(false),
            Value::Date(-1),
            Value::Timestamp(-5),
            Value::Text(String::new()),
            Value::Null,
            Value::Blob(Vec::new()),
        ],
    ];
    engine.insert_rows("all_types", input.clone()).unwrap();

    let selected = engine
        .execute_sql(
            "SELECT id, i, f, b, d, ts, t1, raw FROM all_types ORDER BY id;",
        )
        .unwrap();
    let expected: Vec<Vec<Value>> = input
        .iter()
        .map(|row| {
            vec![
                row[0].clone(),
                row[1].clone(),
                row[2].clone(),
                row[3].clone(),
                row[4].clone(),
                row[5].clone(),
                row[6].clone(),
                row[8].clone(),
            ]
        })
        .collect();
    assert_eq!(rows(&selected[0]), &expected);

    let point = engine
        .execute_sql("SELECT t2 FROM all_types WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&point[0]),
        &vec![vec![Value::Text("tail".into())]]
    );

    engine
        .execute_sql(
            "ALTER TABLE all_types ADD COLUMN padded TEXT;
             ALTER TABLE all_types ADD COLUMN flag INT DEFAULT 9;",
        )
        .unwrap();
    let padded = engine
        .execute_sql("SELECT id, padded, flag, t1 FROM all_types ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&padded[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Null,
                Value::Int(9),
                Value::Text("héllo".into()),
            ],
            vec![Value::Int(2), Value::Null, Value::Int(9), Value::Null],
            vec![
                Value::Int(3),
                Value::Null,
                Value::Int(9),
                Value::Text(String::new()),
            ],
        ]
    );
}

#[test]
fn corrupt_skipped_rows_are_rejected_by_projected_paths() {
    let mut env = SimEnv::new(9312, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "projected_corrupt").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE wide (
                id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL,
                note TEXT, extra TEXT, raw BLOB
             );
             CREATE INDEX idx_wide_grp ON wide (grp);
             INSERT INTO wide VALUES
                (1, 1, 10, 'ok', 'extra', NULL),
                (2, 1, 20, 'ok2', 'extra2', NULL);",
        )
        .unwrap();
    let schema = engine.get_table("wide").unwrap();
    let sqls = [
        "SELECT id, grp FROM wide ORDER BY id",
        "SELECT id, grp FROM wide WHERE id = 1",
        "SELECT id, grp FROM wide WHERE grp = 1 ORDER BY id",
        "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM wide GROUP BY grp ORDER BY grp",
        "SELECT COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM wide",
    ];
    let assert_all_reject = |engine: &mut TableEngine<SimEnv>| {
        for sql in sqls {
            let err = engine.execute_sql(sql).unwrap_err();
            assert!(
                matches!(err, SchemaError::CorruptCatalog(_)),
                "{sql} expected CorruptCatalog, got {err:?}"
            );
        }
    };

    // Invalid UTF-8 in a skipped TEXT column must still be rejected.
    let mut bad_utf8 = encode_row(&[
        Value::Int(1),
        Value::Int(1),
        Value::Int(10),
        Value::Text("ok".into()),
        Value::Text("x".into()),
        Value::Null,
    ]);
    let last = bad_utf8.len() - 1;
    bad_utf8[last] = 0xFF;
    let mut batch = WriteBatch::new();
    batch.put(
        row_key(schema.id, &encode_key_value(&Value::Int(1))),
        bad_utf8,
    );
    engine.store_mut().apply_batch(&batch).unwrap();
    assert_all_reject(&mut engine);

    // Truncated skipped BLOB payload must also be rejected.
    let mut bad_blob = encode_row(&[
        Value::Int(1),
        Value::Int(1),
        Value::Int(10),
        Value::Text("ok".into()),
        Value::Text("extra".into()),
        Value::Blob(vec![1, 2, 3, 4]),
    ]);
    bad_blob.pop();
    let mut batch = WriteBatch::new();
    batch.put(
        row_key(schema.id, &encode_key_value(&Value::Int(1))),
        bad_blob,
    );
    engine.store_mut().apply_batch(&batch).unwrap();
    assert_all_reject(&mut engine);
}

fn wide15_test_rows() -> Vec<Vec<Value>> {
    let grps = [2, 1, 3, 2, 4, 1, 2, 3, 4, 1, 3, 2];
    (1..=12i64)
        .map(|id| {
            let grp = grps[id as usize - 1];
            let val = id * 100 - (id % 4) * 7;
            let mut row = vec![Value::Int(id), Value::Int(grp), Value::Int(val)];
            for j in 1..=12 {
                let text = if j == 1 {
                    format!("g{}", id % 3)
                } else {
                    format!(
                        "c{j}-{id:02}-{}",
                        if id % 2 == 0 { "al" } else { "bé" }
                    )
                };
                row.push(Value::Text(text));
            }
            row
        })
        .collect()
}

#[test]
fn wide_table_select_group_aggregate_rls_order_having() {
    let mut env = SimEnv::new(9313, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "projected_wide15").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE wide15 (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                val INT NOT NULL,
                t01 TEXT NOT NULL, t02 TEXT NOT NULL, t03 TEXT NOT NULL,
                t04 TEXT NOT NULL, t05 TEXT NOT NULL, t06 TEXT NOT NULL,
                t07 TEXT NOT NULL, t08 TEXT NOT NULL, t09 TEXT NOT NULL,
                t10 TEXT NOT NULL, t11 TEXT NOT NULL, t12 TEXT NOT NULL
             );
             CREATE INDEX idx_wide15_grp ON wide15 (grp);",
        )
        .unwrap();
    let input = wide15_test_rows();
    engine.insert_rows("wide15", input.clone()).unwrap();

    fn group_agg(rows: &[Vec<Value>]) -> BTreeMap<i64, (i64, i64, i64, i64)> {
        let mut out: BTreeMap<i64, (i64, i64, i64, i64)> = BTreeMap::new();
        for row in rows {
            let grp = match row[1] {
                Value::Int(v) => v,
                _ => panic!("expected int grp"),
            };
            let val = match row[2] {
                Value::Int(v) => v,
                _ => panic!("expected int val"),
            };
            let entry = out.entry(grp).or_insert((0, 0, i64::MAX, i64::MIN));
            entry.0 += 1;
            entry.1 += val;
            entry.2 = entry.2.min(val);
            entry.3 = entry.3.max(val);
        }
        out
    }

    let grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val)
             FROM wide15 GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    let expected_grouped: Vec<Vec<Value>> = group_agg(&input)
        .into_iter()
        .map(|(grp, (count, sum, min, max))| {
            vec![
                Value::Int(grp),
                Value::Int(count),
                Value::Int(sum),
                Value::Int(min),
                Value::Int(max),
                Value::Float(sum as f64 / count as f64),
            ]
        })
        .collect();
    assert_eq!(rows(&grouped[0]), &expected_grouped);

    let global = engine
        .execute_sql(
            "SELECT COUNT(*), SUM(id), SUM(val), MIN(val), MAX(val), AVG(val)
             FROM wide15;",
        )
        .unwrap();
    let ids: Vec<i64> = input.iter().map(|row| match row[0] {
        Value::Int(v) => v,
        _ => panic!("expected int id"),
    }).collect();
    let vals: Vec<i64> = input.iter().map(|row| match row[2] {
        Value::Int(v) => v,
        _ => panic!("expected int val"),
    }).collect();
    assert_eq!(
        rows(&global[0]),
        &vec![vec![
            Value::Int(input.len() as i64),
            Value::Int(ids.iter().sum()),
            Value::Int(vals.iter().sum()),
            Value::Int(*vals.iter().min().unwrap()),
            Value::Int(*vals.iter().max().unwrap()),
            Value::Float(vals.iter().sum::<i64>() as f64 / vals.len() as f64),
        ]]
    );

    let having = engine
        .execute_sql(
            "SELECT grp, COUNT(*) AS n, SUM(val) AS total
             FROM wide15 GROUP BY grp
             HAVING SUM(val) > 2000
             ORDER BY total DESC, grp ASC LIMIT 1 OFFSET 1;",
        )
        .unwrap();
    let mut having_expected: Vec<(i64, i64, i64)> = group_agg(&input)
        .into_iter()
        .filter(|(_, (_, sum, _, _))| *sum > 2000)
        .map(|(grp, (count, sum, _, _))| (grp, count, sum))
        .collect();
    having_expected.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
    let having_expected: Vec<_> = having_expected.into_iter().skip(1).take(1).collect();
    let expected_having: Vec<Vec<Value>> = having_expected
        .into_iter()
        .map(|(grp, count, sum)| {
            vec![Value::Int(grp), Value::Int(count), Value::Int(sum)]
        })
        .collect();
    assert_eq!(rows(&having[0]), &expected_having);

    let single_text = engine
        .execute_sql(
            "SELECT t01, COUNT(*), SUM(val) FROM wide15 GROUP BY t01 ORDER BY t01;",
        )
        .unwrap();
    let mut text_groups: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for row in &input {
        let key = match &row[3] {
            Value::Text(s) => s.clone(),
            _ => panic!("expected text t01"),
        };
        let val = match row[2] {
            Value::Int(v) => v,
            _ => panic!("expected int val"),
        };
        let entry = text_groups.entry(key).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += val;
    }
    let expected_text: Vec<Vec<Value>> = text_groups
        .into_iter()
        .map(|(key, (count, sum))| {
            vec![Value::Text(key), Value::Int(count), Value::Int(sum)]
        })
        .collect();
    assert_eq!(rows(&single_text[0]), &expected_text);

    let multi = engine
        .execute_sql(
            "SELECT grp, t01, COUNT(*) AS n, MIN(val), MAX(val)
             FROM wide15 GROUP BY grp, t01 ORDER BY grp, t01;",
        )
        .unwrap();
    let mut multi_groups: BTreeMap<(i64, String), (i64, i64, i64)> = BTreeMap::new();
    for row in &input {
        let grp = match row[1] {
            Value::Int(v) => v,
            _ => panic!("expected int grp"),
        };
        let key = match &row[3] {
            Value::Text(s) => s.clone(),
            _ => panic!("expected text t01"),
        };
        let val = match row[2] {
            Value::Int(v) => v,
            _ => panic!("expected int val"),
        };
        let entry = multi_groups
            .entry((grp, key))
            .or_insert((0, i64::MAX, i64::MIN));
        entry.0 += 1;
        entry.1 = entry.1.min(val);
        entry.2 = entry.2.max(val);
    }
    let expected_multi: Vec<Vec<Value>> = multi_groups
        .into_iter()
        .map(|((grp, key), (count, min, max))| {
            vec![
                Value::Int(grp),
                Value::Text(key),
                Value::Int(count),
                Value::Int(min),
                Value::Int(max),
            ]
        })
        .collect();
    assert_eq!(rows(&multi[0]), &expected_multi);

    let range = engine
        .execute_sql(
            "SELECT id, grp, t03, t07, t12 FROM wide15
             WHERE id >= 3 AND id < 9 ORDER BY id;",
        )
        .unwrap();
    let expected_range: Vec<Vec<Value>> = input[2..8]
        .iter()
        .map(|row| {
            vec![
                row[0].clone(),
                row[1].clone(),
                row[5].clone(),
                row[9].clone(),
                row[14].clone(),
            ]
        })
        .collect();
    assert_eq!(rows(&range[0]), &expected_range);

    let ordered = engine
        .execute_sql("SELECT id, t12 FROM wide15 ORDER BY grp, id;")
        .unwrap();
    let mut ordered_expected = input.clone();
    ordered_expected.sort_by_key(|row| match (&row[1], &row[0]) {
        (Value::Int(g), Value::Int(id)) => (*g, *id),
        _ => panic!("expected ints"),
    });
    let expected_ordered: Vec<Vec<Value>> = ordered_expected
        .iter()
        .map(|row| vec![row[0].clone(), row[14].clone()])
        .collect();
    assert_eq!(rows(&ordered[0]), &expected_ordered);

    // RLS filter on a skipped TEXT column.
    let filter_row = &input[3];
    let text_filters = vec![RowFilter {
        table: "wide15".to_string(),
        column: "t05".to_string(),
        value: filter_row[7].clone(),
    }];
    let rls = engine
        .execute_sql_with_row_filters("SELECT id, t01 FROM wide15 ORDER BY id;", &text_filters)
        .unwrap();
    assert_eq!(
        rows(&rls[0]),
        &vec![vec![filter_row[0].clone(), filter_row[3].clone()]]
    );

    // RLS filter combined with GROUP BY.
    let grp_filters = vec![RowFilter {
        table: "wide15".to_string(),
        column: "grp".to_string(),
        value: Value::Int(2),
    }];
    let rls_grouped = engine
        .execute_sql_with_row_filters(
            "SELECT grp, COUNT(*), SUM(val) FROM wide15 GROUP BY grp ORDER BY grp;",
            &grp_filters,
        )
        .unwrap();
    let expected_rls = group_agg(&input)
        .into_iter()
        .filter(|(grp, _)| *grp == 2)
        .map(|(grp, (count, sum, _, _))| {
            vec![Value::Int(grp), Value::Int(count), Value::Int(sum)]
        })
        .collect::<Vec<_>>();
    assert_eq!(rows(&rls_grouped[0]), &expected_rls);

    // Filtered grouped query still returns correct results via the materialized path.
    let filtered = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(val) FROM wide15
             WHERE val >= 200 GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    let expected_filtered: Vec<Vec<Value>> = group_agg(
        &input
            .iter()
            .filter(|row| matches!(row[2], Value::Int(v) if v >= 200))
            .cloned()
            .collect::<Vec<_>>(),
    )
    .into_iter()
    .map(|(grp, (count, sum, _, _))| {
        vec![Value::Int(grp), Value::Int(count), Value::Int(sum)]
    })
    .collect();
    assert_eq!(rows(&filtered[0]), &expected_filtered);
}
