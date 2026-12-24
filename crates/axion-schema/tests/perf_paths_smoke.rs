use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn bulk_insert_group_scan_and_range_smoke() {
    let mut env = SimEnv::new(9201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "perf_smoke").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL);
             CREATE INDEX idx_items_grp ON items (grp);",
        )
        .unwrap();

    for batch in 0..10 {
        let mut sql = String::from("INSERT INTO items VALUES ");
        for i in 0..100 {
            let id = batch * 100 + i;
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id}, {}, {id}, 'name-{id}')", id % 20));
        }
        sql.push(';');
        engine.execute_sql(&sql).unwrap();
    }

    let count = engine.execute_sql("SELECT COUNT(*) FROM items;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(1000)]]);

    let grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val)
             FROM items GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    match &grouped[0] {
        QueryResult::Rows {
            columns,
            rows,
            plan,
        } => {
            assert_eq!(columns[1], ("count".to_string(), ColumnType::Int));
            assert_eq!(columns[5], ("avg".to_string(), ColumnType::Float));
            assert_eq!(*plan, axion_schema::ScanPlan::FullTableScan);
            assert_eq!(rows.len(), 20);
            for (grp, row) in rows.iter().enumerate() {
                let grp = grp as i64;
                let expected_vals: Vec<i64> = (0..1000)
                    .filter(|v| v % 20 == grp)
                    .collect();
                let sum: i64 = expected_vals.iter().sum();
                assert_eq!(row[0], Value::Int(grp));
                assert_eq!(row[1], Value::Int(50));
                assert_eq!(row[2], Value::Int(sum));
                assert_eq!(row[3], Value::Int(expected_vals[0]));
                assert_eq!(row[4], Value::Int(expected_vals[49]));
                assert_eq!(
                    row[5],
                    Value::Float(sum as f64 / expected_vals.len() as f64)
                );
            }
        }
        other => panic!("expected rows, got {other:?}"),
    }

    let sum_all = engine
        .execute_sql("SELECT SUM(val) FROM items;")
        .unwrap();
    assert_eq!(rows(&sum_all[0]), &vec![vec![Value::Int(499_500)]]);

    let range = engine
        .execute_sql(
            "SELECT id, grp, val FROM items WHERE grp >= 5 AND grp <= 9 ORDER BY id;",
        )
        .unwrap();
    let expected: Vec<Vec<Value>> = (0..1000)
        .filter(|v| (5..=9).contains(&(v % 20)))
        .map(|v| vec![Value::Int(v), Value::Int(v % 20), Value::Int(v)])
        .collect();
    assert_eq!(rows(&range[0]), &expected);

    let point = engine
        .execute_sql("SELECT id, grp, val, name FROM items WHERE id = 503;")
        .unwrap();
    assert_eq!(
        rows(&point[0]),
        &vec![vec![
            Value::Int(503),
            Value::Int(3),
            Value::Int(503),
            Value::Text("name-503".to_string())
        ]]
    );

    // Deleting/updating through the same indexes then re-scanning preserves parity.
    engine
        .execute_sql("UPDATE items SET grp = 99 WHERE id = 503;")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT grp FROM items WHERE id = 503;")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Int(99)]]);
    engine
        .execute_sql("DELETE FROM items WHERE id = 503;")
        .unwrap();
    let deleted = engine
        .execute_sql("SELECT COUNT(*) FROM items WHERE id = 503;")
        .unwrap();
    assert_eq!(rows(&deleted[0]), &vec![vec![Value::Int(0)]]);
}
