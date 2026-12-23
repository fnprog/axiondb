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
