use std::cmp::Ordering;
use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{cmp_value, QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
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

fn metric_rows() -> Vec<Vec<Value>> {
    (1..=300)
        .map(|id| {
            let grp = match id % 5 {
                0 => Value::Null,
                1 => Value::Text("alpha".into()),
                2 => Value::Text("beta".into()),
                3 => Value::Text("gamma".into()),
                _ => Value::Text("delta".into()),
            };
            let sub = if id % 7 == 0 {
                Value::Null
            } else {
                Value::Int(id % 4)
            };
            let amt = if id % 11 == 0 {
                Value::Null
            } else {
                Value::Int((id as i64 * 37) % 200 - 50)
            };
            let ratio = if id % 13 == 0 {
                Value::Null
            } else {
                Value::Float(id as f64 * 0.37)
            };
            vec![Value::Int(id as i64), grp, sub, amt, ratio]
        })
        .collect()
}

fn make_engine(seed: u64) -> (TableEngine<SimEnv>, Vec<Vec<Value>>) {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_aggregation_exec").unwrap();
    let data = metric_rows();
    engine
        .execute_sql(&format!(
            "CREATE TABLE metrics (id INT PRIMARY KEY, grp TEXT, sub INT, amt INT, ratio FLOAT);
             {}
             CREATE TABLE empty_metrics (id INT PRIMARY KEY, x INT);",
            insert_statement("metrics", &data)
        ))
        .unwrap();
    (engine, data)
}

fn sum_oracle(values: &[&Value]) -> Value {
    let non_null: Vec<&Value> = values.iter().copied().filter(|v| !v.is_null()).collect();
    if non_null.is_empty() {
        Value::Null
    } else if non_null.iter().all(|v| matches!(v, Value::Int(_))) {
        Value::Int(
            non_null
                .iter()
                .map(|v| match v {
                    Value::Int(x) => *x,
                    _ => 0,
                })
                .sum(),
        )
    } else {
        let sum: f64 = non_null
            .iter()
            .map(|v| match v {
                Value::Int(x) => *x as f64,
                Value::Float(x) => *x,
                _ => 0.0,
            })
            .sum();
        Value::Float(sum)
    }
}

fn minmax_oracle(values: &[&Value], want_min: bool) -> Value {
    let non_null: Vec<&Value> = values.iter().copied().filter(|v| !v.is_null()).collect();
    let Some(first) = non_null.first() else {
        return Value::Null;
    };
    let mut best = (*first).clone();
    for value in non_null.into_iter().skip(1) {
        let ord = cmp_value(value, &best);
        if (want_min && ord == Ordering::Less) || (!want_min && ord == Ordering::Greater) {
            best = value.clone();
        }
    }
    best
}

fn avg_oracle(values: &[&Value]) -> Value {
    let mut count = 0usize;
    let mut sum = 0.0f64;
    for value in values {
        match value {
            Value::Int(x) => {
                count += 1;
                sum += *x as f64;
            }
            Value::Float(x) => {
                count += 1;
                sum += *x;
            }
            _ => {}
        }
    }
    if count == 0 {
        Value::Null
    } else {
        Value::Float(sum / count as f64)
    }
}

fn oracle_group_rows(
    data: &[Vec<Value>],
    group_cols: &[usize],
) -> Vec<Vec<Value>> {
    let mut groups: BTreeMap<Vec<Value>, Vec<&Vec<Value>>> = BTreeMap::new();
    if group_cols.is_empty() {
        groups.insert(Vec::new(), data.iter().collect());
    } else {
        for row in data {
            let key: Vec<Value> = group_cols.iter().map(|&idx| row[idx].clone()).collect();
            groups.entry(key).or_default().push(row);
        }
    }
    groups
        .into_values()
        .map(|members| {
            let grp: Vec<&Value> = members.iter().map(|r| &r[1]).collect();
            let sub: Vec<&Value> = members.iter().map(|r| &r[2]).collect();
            let amt: Vec<&Value> = members.iter().map(|r| &r[3]).collect();
            let ratio: Vec<&Value> = members.iter().map(|r| &r[4]).collect();
            let rep = members[0];
            let mut out = Vec::new();
            for &col in group_cols {
                out.push(rep[col].clone());
            }
            out.push(Value::Int(members.len() as i64));
            out.push(Value::Int(amt.iter().filter(|v| !v.is_null()).count() as i64));
            out.push(sum_oracle(&amt));
            out.push(minmax_oracle(&amt, true));
            out.push(minmax_oracle(&amt, false));
            out.push(avg_oracle(&amt));
            out.push(sum_oracle(&ratio));
            out.push(avg_oracle(&ratio));
            out.push(Value::Int(sub.iter().filter(|v| !v.is_null()).count() as i64));
            out.push(minmax_oracle(&grp, true));
            out.push(minmax_oracle(&grp, false));
            out
        })
        .collect()
}

#[test]
fn grouped_aggregates_match_oracle_and_preserve_btree_group_order() {
    let (mut engine, data) = make_engine(7201);
    let result = engine
        .execute_sql(
            "SELECT grp, COUNT(*), COUNT(amt), SUM(amt), MIN(amt), MAX(amt), AVG(amt),
                    SUM(ratio), AVG(ratio), COUNT(sub), MIN(grp), MAX(grp)
             FROM metrics GROUP BY grp;",
        )
        .unwrap();
    assert_eq!(rows(&result[0]), &oracle_group_rows(&data, &[1]));
    // Null group sorts first under the existing BTreeMap key ordering.
    assert_eq!(rows(&result[0])[0][0], Value::Null);

    let multi = engine
        .execute_sql(
            "SELECT grp, sub, COUNT(*), COUNT(amt), SUM(amt), MIN(amt), MAX(amt), AVG(amt),
                    SUM(ratio), AVG(ratio), COUNT(sub), MIN(grp), MAX(grp)
             FROM metrics GROUP BY grp, sub;",
        )
        .unwrap();
    assert_eq!(rows(&multi[0]), &oracle_group_rows(&data, &[1, 2]));
}

#[test]
fn global_aggregates_having_distinct_and_empty_inputs_match_semantics() {
    let (mut engine, data) = make_engine(7202);

    let global = engine
        .execute_sql(
            "SELECT COUNT(*), COUNT(amt), SUM(amt), MIN(amt), MAX(amt), AVG(amt),
                    SUM(ratio), AVG(ratio), COUNT(sub), MIN(grp), MAX(grp)
             FROM metrics;",
        )
        .unwrap();
    assert_eq!(rows(&global[0]), &oracle_group_rows(&data, &[]));

    // Global aggregate over zero rows still yields one row.
    let empty_global = engine
        .execute_sql(
            "SELECT COUNT(*), COUNT(amt), SUM(amt), MIN(amt), MAX(amt), AVG(amt)
             FROM metrics WHERE id < 0;",
        )
        .unwrap();
    assert_eq!(
        rows(&empty_global[0]),
        &vec![vec![
            Value::Int(0),
            Value::Int(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );
    let empty_table = engine
        .execute_sql(
            "SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x), AVG(x)
             FROM empty_metrics;",
        )
        .unwrap();
    assert_eq!(
        rows(&empty_table[0]),
        &vec![vec![
            Value::Int(0),
            Value::Int(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );

    // Grouped aggregate over zero rows yields no rows.
    let empty_grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*) FROM metrics WHERE id < 0 GROUP BY grp;",
        )
        .unwrap();
    assert!(rows(&empty_grouped[0]).is_empty());

    // HAVING with both aggregate alias and direct aggregate, plus ordering/limit.
    let having = engine
        .execute_sql(
            "SELECT grp, COUNT(*) AS n, SUM(amt) AS total
             FROM metrics GROUP BY grp
             HAVING n > 40 AND SUM(amt) > 1000
             ORDER BY total DESC, grp ASC LIMIT 2;",
        )
        .unwrap();
    let mut expected: Vec<(Vec<Value>, i64)> = oracle_group_rows(&data, &[1])
        .into_iter()
        .map(|row| {
            let grp = row[0].clone();
            let n = match row[1] {
                Value::Int(v) => v,
                _ => panic!("count not int"),
            };
            let total = match row[3] {
                Value::Int(v) => v,
                _ => panic!("sum not int"),
            };
            (vec![grp, Value::Int(n), Value::Int(total)], total)
        })
        .filter(|(row, total)| matches!(row[1], Value::Int(n) if n > 40) && *total > 1000)
        .collect();
    expected.sort_by(|(a, at), (b, bt)| {
        bt.cmp(at)
            .then_with(|| cmp_value(&a[0], &b[0]))
    });
    expected.truncate(2);
    let expected_rows: Vec<Vec<Value>> = expected.into_iter().map(|(row, _)| row).collect();
    assert_eq!(rows(&having[0]), &expected_rows);

    // DISTINCT over grouped output still deduplicates deterministically.
    let distinct = engine
        .execute_sql(
            "SELECT DISTINCT grp FROM metrics GROUP BY grp, sub ORDER BY grp;",
        )
        .unwrap();
    let mut expected_groups: Vec<Value> = data.iter().map(|row| row[1].clone()).collect();
    expected_groups.sort_by(cmp_value);
    expected_groups.dedup();
    let expected_distinct: Vec<Vec<Value>> =
        expected_groups.into_iter().map(|v| vec![v]).collect();
    assert_eq!(rows(&distinct[0]), &expected_distinct);
}
