use std::cmp::Ordering;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    cmp_value, QueryResult, RowFilter, ScanPlan, TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn plan(result: &QueryResult) -> ScanPlan {
    match result {
        QueryResult::Rows { plan, .. } => plan.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => format!("{v}"),
        Value::Text(v) => format!("'{}'", v.replace('\'', "''")),
        other => panic!("unsupported test literal: {other:?}"),
    }
}

fn insert_statement(table: &str, rows: &[Vec<Value>]) -> String {
    let values = rows
        .iter()
        .map(|row| {
            format!(
                "({})",
                row.iter().map(sql_literal).collect::<Vec<_>>().join(", ")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT INTO {table} VALUES {values};")
}

fn left_rows() -> Vec<Vec<Value>> {
    (1..=12)
        .map(|id| {
            let k = if id % 4 == 0 {
                Value::Null
            } else {
                Value::Int(id % 3)
            };
            let k2 = if id % 5 == 0 {
                Value::Null
            } else {
                Value::Text(if id % 2 == 0 { "a" } else { "b" }.to_string())
            };
            let code = if id % 6 == 0 {
                Value::Null
            } else {
                Value::Text(format!("c{id:02}"))
            };
            vec![
                Value::Int(id),
                k,
                k2,
                code,
                Value::Int(id % 4),
            ]
        })
        .collect()
}

fn right_rows() -> Vec<Vec<Value>> {
    (1..=60)
        .map(|id| {
            let k = if id % 7 == 0 {
                Value::Null
            } else {
                Value::Int(id % 4)
            };
            let k2 = if id % 6 == 0 {
                Value::Null
            } else {
                Value::Text(if id % 2 == 0 { "a" } else { "b" }.to_string())
            };
            vec![
                Value::Int(id),
                k,
                k2,
                Value::Text(format!("c{id:02}")),
                Value::Int(id % 4),
                Value::Int(id * 10),
                Value::Int(id % 2),
            ]
        })
        .collect()
}

fn one_row() -> Vec<Vec<Value>> {
    vec![vec![Value::Int(1), Value::Int(2)]]
}

fn make_engine(seed: u64) -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_join_strategies").unwrap();
    let left = left_rows();
    let right = right_rows();
    let one = one_row();
    engine
        .execute_sql(&format!(
            "CREATE TABLE l (id INT PRIMARY KEY, k INT, k2 TEXT, code TEXT, plain INT);
             CREATE TABLE r (id INT PRIMARY KEY, k INT, k2 TEXT, code TEXT, plain INT, v INT, flag INT);
             CREATE INDEX idx_r_k ON r (k);
             CREATE UNIQUE INDEX idx_r_code ON r (code);
             CREATE TABLE one (id INT PRIMARY KEY, val INT);
             {}
             {}
             {};",
            insert_statement("l", &left),
            insert_statement("r", &right),
            insert_statement("one", &one),
        ))
        .unwrap();
    engine
}

fn naive_join(
    left: &[Vec<Value>],
    right: &[Vec<Value>],
    on: &[(usize, usize)],
    left_join: bool,
    project: &dyn Fn(&[Value], Option<&[Value]>) -> Vec<Value>,
) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    for l in left {
        let mut matched = false;
        for r in right {
            if on.iter().all(|&(li, ri)| {
                !l[li].is_null()
                    && !r[ri].is_null()
                    && cmp_value(&l[li], &r[ri]) == Ordering::Equal
            }) {
                out.push(project(l, Some(r)));
                matched = true;
            }
        }
        if !matched && left_join {
            out.push(project(l, None));
        }
    }
    out
}

#[test]
fn join_strategy_selection_and_plan_reporting() {
    let mut engine = make_engine(6101);

    let pk_plan = engine
        .execute_sql("EXPLAIN SELECT l.id FROM l JOIN r ON l.k = r.id;")
        .unwrap();
    assert_eq!(plan(&pk_plan[0]), ScanPlan::Literal);
    assert_eq!(
        rows(&pk_plan[0]),
        &vec![vec![Value::Text("IndexJoinScan".into())]]
    );

    let secondary_plan = engine
        .execute_sql("EXPLAIN SELECT l.id FROM l JOIN r ON l.k = r.k AND l.k2 = r.k2;")
        .unwrap();
    assert_eq!(
        rows(&secondary_plan[0]),
        &vec![vec![Value::Text("IndexJoinScan".into())]]
    );

    let unique_plan = engine
        .execute_sql("EXPLAIN SELECT l.id FROM l LEFT JOIN r ON l.code = r.code;")
        .unwrap();
    assert_eq!(
        rows(&unique_plan[0]),
        &vec![vec![Value::Text("IndexJoinScan".into())]]
    );

    let hash_plan = engine
        .execute_sql("EXPLAIN SELECT l.id FROM l JOIN r ON l.plain = r.plain;")
        .unwrap();
    assert_eq!(
        rows(&hash_plan[0]),
        &vec![vec![Value::Text("JoinScan".into())]]
    );

    let nested_plan = engine
        .execute_sql("EXPLAIN SELECT one.id FROM one JOIN r ON one.val = r.plain;")
        .unwrap();
    assert_eq!(
        rows(&nested_plan[0]),
        &vec![vec![Value::Text("NestedLoopJoinScan".into())]]
    );

    // Direct query planning also reports the chosen join strategy.
    let pk_query = engine
        .execute_sql("SELECT l.id, r.id FROM l JOIN r ON l.k = r.id;")
        .unwrap();
    assert_eq!(plan(&pk_query[0]), ScanPlan::IndexJoinScan);
    let hash_query = engine
        .execute_sql("SELECT l.id, r.id FROM l JOIN r ON l.plain = r.plain;")
        .unwrap();
    assert_eq!(plan(&hash_query[0]), ScanPlan::JoinScan);
    let nested_query = engine
        .execute_sql("SELECT one.id, r.id FROM one JOIN r ON one.val = r.plain;")
        .unwrap();
    assert_eq!(plan(&nested_query[0]), ScanPlan::NestedLoopJoinScan);
}

#[test]
fn join_strategies_match_naive_oracle_including_left_joins_and_order() {
    let mut engine = make_engine(6102);
    let left = left_rows();
    let right = right_rows();
    let one = one_row();

    // Primary-key lookup join: l.k = r.id.
    let pk_inner = engine
        .execute_sql("SELECT l.id, r.id, r.v FROM l JOIN r ON l.k = r.id;")
        .unwrap();
    assert_eq!(plan(&pk_inner[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&pk_inner[0]),
        &naive_join(&left, &right, &[(1, 0)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    let pk_left = engine
        .execute_sql("SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON l.k = r.id;")
        .unwrap();
    assert_eq!(plan(&pk_left[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&pk_left[0]),
        &naive_join(&left, &right, &[(1, 0)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Secondary index on r.k with a second composite key predicate and null keys.
    let multi_inner = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l JOIN r ON l.k = r.k AND l.k2 = r.k2;",
        )
        .unwrap();
    assert_eq!(plan(&multi_inner[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&multi_inner[0]),
        &naive_join(&left, &right, &[(1, 1), (2, 2)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    let multi_left = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON l.k = r.k AND l.k2 = r.k2;",
        )
        .unwrap();
    assert_eq!(
        rows(&multi_left[0]),
        &naive_join(&left, &right, &[(1, 1), (2, 2)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Unique secondary index lookup.
    let unique_left = engine
        .execute_sql("SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON l.code = r.code;")
        .unwrap();
    assert_eq!(plan(&unique_left[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&unique_left[0]),
        &naive_join(&left, &right, &[(3, 3)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Unindexed hash join and tiny nested-loop join for a single-row outer.
    let hash_left = engine
        .execute_sql("SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON l.plain = r.plain;")
        .unwrap();
    assert_eq!(plan(&hash_left[0]), ScanPlan::JoinScan);
    assert_eq!(
        rows(&hash_left[0]),
        &naive_join(&left, &right, &[(4, 4)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    let nested = engine
        .execute_sql("SELECT one.id, r.id, r.v FROM one JOIN r ON one.val = r.plain;")
        .unwrap();
    assert_eq!(plan(&nested[0]), ScanPlan::NestedLoopJoinScan);
    assert_eq!(
        rows(&nested[0]),
        &naive_join(&one, &right, &[(1, 4)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Hash join with duplicate matches and a join chain still executes over the
    // planned strategies without changing semantics.
    let chain = engine
        .execute_sql(
            "SELECT l.id, r.id, one.id
             FROM l
             JOIN r ON l.k = r.id
             JOIN one ON r.plain = one.val
             WHERE l.id <= 4;",
        )
        .unwrap();
    let mut expected = naive_join(&left, &right, &[(1, 0)], false, &|l, r| {
        vec![
            l[0].clone(),
            r.unwrap()[0].clone(),
            r.unwrap()[4].clone(),
        ]
    });
    expected.retain(|row| matches!(&row[0], Value::Int(id) if *id <= 4));
    expected = expected
        .into_iter()
        .filter(|row| row[2] == Value::Int(2))
        .map(|row| vec![row[0].clone(), row[1].clone(), Value::Int(1)])
        .collect();
    assert_eq!(rows(&chain[0]), &expected);
}

#[test]
fn index_join_respects_rls_filters_on_inner_table() {
    let mut engine = make_engine(6103);
    let left = left_rows();
    let mut filtered_right = right_rows();
    filtered_right.retain(|row| row[6] == Value::Int(1));
    let filters = vec![RowFilter {
        table: "r".to_string(),
        column: "flag".to_string(),
        value: Value::Int(1),
    }];

    let left_join = engine
        .execute_sql_with_row_filters(
            "SELECT l.id, r.id, r.v FROM l LEFT JOIN r ON l.k = r.id;",
            &filters,
        )
        .unwrap();
    assert_eq!(plan(&left_join[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&left_join[0]),
        &naive_join(&left, &filtered_right, &[(1, 0)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    let inner_join = engine
        .execute_sql_with_row_filters(
            "SELECT l.id, r.id, r.v FROM l JOIN r ON l.k = r.id;",
            &filters,
        )
        .unwrap();
    assert_eq!(plan(&inner_join[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&inner_join[0]),
        &naive_join(&left, &filtered_right, &[(1, 0)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );
}

#[test]
fn join_lookup_pk_filter_aliases_duplicates_nulls_and_order() {
    let mut env = SimEnv::new(6110, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_join_lookup_pk").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE bench_parents (id INT PRIMARY KEY, grp INT NOT NULL, name TEXT NOT NULL);
             CREATE TABLE bench_children (
                id INT PRIMARY KEY,
                parent_id INT,
                val INT NOT NULL,
                tag TEXT NOT NULL
             );
             CREATE INDEX idx_bench_children_parent ON bench_children (parent_id);
             INSERT INTO bench_parents VALUES
                (1, 10, 'p1'), (2, 20, 'p2'), (3, 20, 'p3');
             INSERT INTO bench_children VALUES
                (1, 1, 11, 'a'),
                (2, 2, 22, 'b'),
                (3, 2, 33, 'c'),
                (4, NULL, 44, 'n'),
                (5, 2, 55, 'd'),
                (6, 3, 66, 'e'),
                (7, 2, 55, 'd');",
        )
        .unwrap();

    let lookup = engine
        .execute_sql(
            "SELECT p.id, p.grp, p.name, c.id, c.val, c.tag
             FROM bench_parents p INNER JOIN bench_children c ON c.parent_id = p.id
             WHERE p.id = 2
             ORDER BY c.id;",
        )
        .unwrap();
    assert_eq!(plan(&lookup[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&lookup[0]),
        &vec![
            vec![
                Value::Int(2),
                Value::Int(20),
                Value::Text("p2".into()),
                Value::Int(2),
                Value::Int(22),
                Value::Text("b".into())
            ],
            vec![
                Value::Int(2),
                Value::Int(20),
                Value::Text("p2".into()),
                Value::Int(3),
                Value::Int(33),
                Value::Text("c".into())
            ],
            vec![
                Value::Int(2),
                Value::Int(20),
                Value::Text("p2".into()),
                Value::Int(5),
                Value::Int(55),
                Value::Text("d".into())
            ],
            vec![
                Value::Int(2),
                Value::Int(20),
                Value::Text("p2".into()),
                Value::Int(7),
                Value::Int(55),
                Value::Text("d".into())
            ],
        ]
    );

    // Qualified names without aliases and a right-side local filter.
    let qualified = engine
        .execute_sql(
            "SELECT bench_parents.id, bench_children.id
             FROM bench_parents INNER JOIN bench_children
               ON bench_children.parent_id = bench_parents.id
             WHERE bench_parents.id = 2 AND bench_children.val >= 40
             ORDER BY bench_children.id DESC;",
        )
        .unwrap();
    assert_eq!(plan(&qualified[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&qualified[0]),
        &vec![
            vec![Value::Int(2), Value::Int(7)],
            vec![Value::Int(2), Value::Int(5)],
        ]
    );

    // Missing base PK returns no rows without scanning the child table.
    let missing = engine
        .execute_sql(
            "SELECT p.id, c.id FROM bench_parents p
             JOIN bench_children c ON c.parent_id = p.id
             WHERE p.id = 999 ORDER BY c.id;",
        )
        .unwrap();
    assert!(rows(&missing[0]).is_empty());

    // NULL join keys never match.
    let null_key = engine
        .execute_sql(
            "SELECT p.id, c.id FROM bench_parents p
             JOIN bench_children c ON c.parent_id = p.id
             WHERE p.id IS NULL ORDER BY c.id;",
        )
        .unwrap();
    assert!(rows(&null_key[0]).is_empty());
}

#[test]
fn join_lookup_left_join_multi_key_and_filtered_right_table() {
    let mut engine = make_engine(6111);
    let left = left_rows();
    let right = right_rows();

    // Inner join with a pushed right-side predicate on an indexed join column.
    let mut filtered_right = right.clone();
    filtered_right.retain(|row| matches!(&row[5], Value::Int(v) if *v >= 300));
    let inner = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l JOIN r ON l.k = r.k
             WHERE r.v >= 300
             ORDER BY l.id, r.id;",
        )
        .unwrap();
    assert_eq!(plan(&inner[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&inner[0]),
        &naive_join(&left, &filtered_right, &[(1, 1)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Multiple join conditions use the indexed key for lookup and verify all
    // conditions, including NULL keys and duplicate matches.
    let multi = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l JOIN r
               ON l.k = r.k AND l.k2 = r.k2
             WHERE r.v >= 200
             ORDER BY l.id, r.id;",
        )
        .unwrap();
    assert_eq!(plan(&multi[0]), ScanPlan::IndexJoinScan);
    let mut filtered_multi = right.clone();
    filtered_multi.retain(|row| matches!(&row[5], Value::Int(v) if *v >= 200));
    assert_eq!(
        rows(&multi[0]),
        &naive_join(&left, &filtered_multi, &[(1, 1), (2, 2)], false, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );

    // Left join keeps unmatched left rows; filtering a matched right row out
    // makes it unmatched again rather than dropping the left row.
    let left_joined = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l LEFT JOIN r
               ON l.k = r.k AND l.k2 = r.k2
             ORDER BY l.id, r.id;",
        )
        .unwrap();
    assert_eq!(plan(&left_joined[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&left_joined[0]),
        &naive_join(&left, &right, &[(1, 1), (2, 2)], true, &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ])
    );
    let left_where = engine
        .execute_sql(
            "SELECT l.id, r.id, r.v FROM l LEFT JOIN r
               ON l.k = r.k AND l.k2 = r.k2
             WHERE r.v >= 300
             ORDER BY l.id, r.id;",
        )
        .unwrap();
    let expected_left_where: Vec<Vec<Value>> = naive_join(
        &left,
        &right,
        &[(1, 1), (2, 2)],
        true,
        &|l, r| vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
            r.map(|row| row[5].clone()).unwrap_or(Value::Null),
        ],
    )
    .into_iter()
    .filter(|row| matches!(&row[2], Value::Int(v) if *v >= 300))
    .collect();
    assert_eq!(rows(&left_where[0]), &expected_left_where);
}

#[test]
fn join_lookup_unique_composite_indexes_and_rls() {
    let mut env = SimEnv::new(6112, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_join_lookup_indexes").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE ul (id INT PRIMARY KEY, k INT, code TEXT, a INT, b INT);
             CREATE TABLE ur (
                id INT PRIMARY KEY,
                k INT,
                code TEXT,
                a INT,
                b INT,
                flag INT,
                UNIQUE (a, b)
             );
             CREATE UNIQUE INDEX uq_ur_code ON ur (code);
             CREATE INDEX idx_ur_k ON ur (k);
             INSERT INTO ul VALUES
                (1, 1, 'c1', 1, 10), (2, 2, 'c2', 1, 20),
                (3, 3, 'c3', 2, 10), (4, NULL, 'c4', 2, 20);
             INSERT INTO ur VALUES
                (10, 1, 'c1', 1, 10, 1),
                (11, 2, 'c2', 1, 20, 0),
                (12, 3, 'c3', 2, 10, 1),
                (13, 1, 'c13', 2, 20, 1);",
        )
        .unwrap();

    // Unique index lookup with a base PK filter.
    let unique = engine
        .execute_sql(
            "SELECT ul.id, ur.id FROM ul JOIN ur ON ul.code = ur.code
             WHERE ul.id = 3 ORDER BY ur.id;",
        )
        .unwrap();
    assert_eq!(plan(&unique[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&unique[0]),
        &vec![vec![Value::Int(3), Value::Int(12)]]
    );

    // Composite-only index on the right cannot be used as a single-column
    // lookup, so execution must fall back while preserving results.
    let composite_right = engine
        .execute_sql(
            "SELECT ul.id, ur.id FROM ul JOIN ur ON ul.a = ur.a AND ul.b = ur.b
             ORDER BY ul.id, ur.id;",
        )
        .unwrap();
    assert_eq!(
        rows(&composite_right[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(11)],
            vec![Value::Int(3), Value::Int(12)],
            vec![Value::Int(4), Value::Int(13)],
        ]
    );

    // RLS on the base and right tables with lazy indexed lookup.
    let filters = vec![
        RowFilter {
            table: "ul".to_string(),
            column: "a".to_string(),
            value: Value::Int(1),
        },
        RowFilter {
            table: "ur".to_string(),
            column: "flag".to_string(),
            value: Value::Int(1),
        },
    ];
    let rls = engine
        .execute_sql_with_row_filters(
            "SELECT ul.id, ur.id FROM ul JOIN ur ON ul.k = ur.k
             WHERE ul.id <= 4 ORDER BY ul.id, ur.id;",
            &filters,
        )
        .unwrap();
    assert_eq!(plan(&rls[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&rls[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(1), Value::Int(13)],
        ]
    );

    // An invalid RLS filter on a non-empty right table still reports the
    // original column error even when lazy lookup would fetch no rows.
    let err = engine
        .execute_sql_with_row_filters(
            "SELECT ul.id, ur.id FROM ul JOIN ur ON ul.code = ur.code
             WHERE ul.id = 999;",
            &[RowFilter {
                table: "ur".to_string(),
                column: "missing_column".to_string(),
                value: Value::Int(1),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, axion_schema::SchemaError::ColumnNotFound(_)));
}

#[test]
fn join_lookup_cte_view_subquery_and_validation_fallbacks() {
    let mut engine = make_engine(6113);
    let left = left_rows();
    let right = right_rows();
    let mut filtered_right = right.clone();
    filtered_right.retain(|row| row[6] == Value::Int(1));

    let expected = naive_join(&left, &filtered_right, &[(1, 0)], false, &|l, r| {
        vec![
            l[0].clone(),
            r.map(|row| row[0].clone()).unwrap_or(Value::Null),
        ]
    });
    let expected: Vec<Vec<Value>> = expected
        .into_iter()
        .filter(|row| matches!(&row[0], Value::Int(id) if *id <= 4))
        .collect();

    engine
        .execute_sql("CREATE VIEW r_visible AS SELECT id, k, v, flag FROM r WHERE flag = 1;")
        .unwrap();

    let cte = engine
        .execute_sql(
            "WITH c AS (SELECT id, k, v, flag FROM r WHERE flag = 1)
             SELECT l.id, c.id FROM l JOIN c ON l.k = c.id
             WHERE l.id <= 4 ORDER BY l.id, c.id;",
        )
        .unwrap();
    assert_eq!(rows(&cte[0]), &expected);

    let view = engine
        .execute_sql(
            "SELECT l.id, r_visible.id FROM l JOIN r_visible ON l.k = r_visible.id
             WHERE l.id <= 4 ORDER BY l.id, r_visible.id;",
        )
        .unwrap();
    assert_eq!(rows(&view[0]), &expected);

    let subquery = engine
        .execute_sql(
            "SELECT l.id FROM l
             WHERE l.id <= 4 AND l.k IN (SELECT id FROM r WHERE flag = 1)
             ORDER BY l.id, l.k;",
        )
        .unwrap();
    let expected_subquery: Vec<Vec<Value>> = expected
        .iter()
        .map(|row| vec![row[0].clone()])
        .collect();
    assert_eq!(rows(&subquery[0]), &expected_subquery);

    // Validation errors still win over a selective base PK predicate.
    let err = engine
        .execute_sql(
            "SELECT l.id, r.id FROM l JOIN r ON l.k = r.id
             WHERE l.id = 1 AND r.missing_column = 1;",
        )
        .unwrap_err();
    assert!(matches!(err, axion_schema::SchemaError::ColumnNotFound(_)));
}
