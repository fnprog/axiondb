use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(1201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_group_by").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE employees (id INT PRIMARY KEY, dept TEXT NOT NULL, role TEXT NOT NULL, salary INT, bonus FLOAT);
             INSERT INTO employees VALUES
                (1, 'eng', 'dev', 100, 10.5),
                (2, 'eng', 'dev', 120, NULL),
                (3, 'eng', 'lead', 150, 20.0),
                (4, 'sales', 'rep', 80, 5.0),
                (5, 'sales', 'rep', 90, NULL),
                (6, 'ops', 'mgr', NULL, NULL);
             CREATE TABLE projects (id INT PRIMARY KEY, dept TEXT NOT NULL);
             INSERT INTO projects VALUES (1, 'eng'), (2, 'eng'), (3, 'sales');",
        )
        .unwrap();
    engine
}

#[test]
fn group_by_aggregates_ordering_aliases_and_limit() {
    let mut engine = seeded_engine();
    let result = engine
        .execute_sql(
            "SELECT dept, COUNT(*), COUNT(bonus), SUM(salary), MIN(salary), MAX(salary), AVG(salary)
             FROM employees GROUP BY dept ORDER BY dept;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(
                columns,
                &vec![
                    ("dept".to_string(), ColumnType::Text),
                    ("count".to_string(), ColumnType::Int),
                    ("count".to_string(), ColumnType::Int),
                    ("sum".to_string(), ColumnType::Int),
                    ("min".to_string(), ColumnType::Int),
                    ("max".to_string(), ColumnType::Int),
                    ("avg".to_string(), ColumnType::Float),
                ]
            );
            assert_eq!(rows.len(), 3);
            // eng
            assert_eq!(rows[0][0], Value::Text("eng".to_string()));
            assert_eq!(rows[0][1], Value::Int(3));
            assert_eq!(rows[0][2], Value::Int(2)); // bonus null excluded
            assert_eq!(rows[0][3], Value::Int(370));
            assert_eq!(rows[0][4], Value::Int(100));
            assert_eq!(rows[0][5], Value::Int(150));
            assert_eq!(rows[0][6], Value::Float(370.0 / 3.0));
            // ops: only NULL salary
            assert_eq!(rows[1][0], Value::Text("ops".to_string()));
            assert_eq!(rows[1][1], Value::Int(1));
            assert_eq!(rows[1][2], Value::Int(0));
            assert_eq!(rows[1][3], Value::Null);
            assert_eq!(rows[1][4], Value::Null);
            assert_eq!(rows[1][5], Value::Null);
            assert_eq!(rows[1][6], Value::Null);
            // sales
            assert_eq!(rows[2][0], Value::Text("sales".to_string()));
            assert_eq!(rows[2][1], Value::Int(2));
            assert_eq!(rows[2][3], Value::Int(170));
            assert_eq!(rows[2][6], Value::Float(85.0));
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let aliased = engine
        .execute_sql(
            "SELECT dept AS team, SUM(salary) AS total, COUNT(*) AS n
             FROM employees GROUP BY dept ORDER BY total DESC LIMIT 2;",
        )
        .unwrap();
    match &aliased[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].0, "team");
            assert_eq!(columns[1].0, "total");
            assert_eq!(columns[2].0, "n");
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], Value::Text("eng".to_string()));
            assert_eq!(rows[0][1], Value::Int(370));
            assert_eq!(rows[1][0], Value::Text("sales".to_string()));
            assert_eq!(rows[1][1], Value::Int(170));
        }
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn group_by_multiple_columns_and_empty_input() {
    let mut engine = seeded_engine();
    let result = engine
        .execute_sql(
            "SELECT dept, role, COUNT(*) AS n, SUM(salary) AS total
             FROM employees GROUP BY dept, role ORDER BY dept, role;",
        )
        .unwrap();
    let result_rows = rows(&result[0]);
    assert_eq!(result_rows.len(), 4);
    assert_eq!(result_rows[0][0], Value::Text("eng".to_string()));
    assert_eq!(result_rows[0][1], Value::Text("dev".to_string()));
    assert_eq!(result_rows[0][2], Value::Int(2));
    assert_eq!(result_rows[0][3], Value::Int(220));
    assert_eq!(result_rows[1][1], Value::Text("lead".to_string()));
    assert_eq!(result_rows[2][0], Value::Text("ops".to_string()));

    // Global aggregate over a query returning no rows still yields one row.
    let empty = engine
        .execute_sql(
            "SELECT COUNT(*) AS n, COUNT(salary) AS ns, SUM(salary) AS s, AVG(bonus) AS ab
             FROM employees WHERE id > 1000;",
        )
        .unwrap();
    assert_eq!(
        rows(&empty[0]),
        &vec![vec![
            Value::Int(0),
            Value::Int(0),
            Value::Null,
            Value::Null
        ]]
    );

    // Grouped query over no rows yields no rows.
    let grouped_empty = engine
        .execute_sql("SELECT dept, COUNT(*) AS n FROM employees WHERE id > 1000 GROUP BY dept;")
        .unwrap();
    assert!(rows(&grouped_empty[0]).is_empty());
}

#[test]
fn group_by_works_with_joins_ctes_and_subqueries() {
    let mut engine = seeded_engine();
    let joined = engine
        .execute_sql(
            "SELECT p.dept, COUNT(*) AS employee_count
             FROM projects p JOIN employees e ON p.dept = e.dept
             GROUP BY p.dept ORDER BY p.dept;",
        )
        .unwrap();
    match &joined[0] {
        QueryResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 2);
            // eng has 3 projects? No, projects has 2 eng rows; join produces 2 * 3 = 6.
            assert_eq!(rows[0], vec![Value::Text("eng".to_string()), Value::Int(6)]);
            assert_eq!(rows[1], vec![Value::Text("sales".to_string()), Value::Int(2)]);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    let cte = engine
        .execute_sql(
            "WITH totals AS (
                SELECT dept, SUM(salary) AS total FROM employees GROUP BY dept
             )
             SELECT dept FROM totals WHERE total > 200 ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&cte[0]),
        &vec![vec![Value::Text("eng".to_string())]]
    );

    let subquery = engine
        .execute_sql(
            "SELECT dept FROM employees
             WHERE dept IN (SELECT dept FROM employees GROUP BY dept)
             ORDER BY id LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&subquery[0]),
        &vec![vec![Value::Text("eng".to_string())]]
    );
}

#[test]
fn having_filters_groups_by_aggregates_columns_like_and_global() {
    let mut engine = seeded_engine();

    let by_count = engine
        .execute_sql(
            "SELECT dept, COUNT(*) AS n
             FROM employees GROUP BY dept HAVING COUNT(*) > 1 ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_count[0]),
        &vec![
            vec![Value::Text("eng".to_string()), Value::Int(3)],
            vec![Value::Text("sales".to_string()), Value::Int(2)],
        ]
    );

    let by_sum = engine
        .execute_sql(
            "SELECT dept, SUM(salary) AS total
             FROM employees GROUP BY dept HAVING SUM(salary) >= 200;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_sum[0]),
        &vec![vec![Value::Text("eng".to_string()), Value::Int(370)]]
    );

    let by_count_non_null = engine
        .execute_sql(
            "SELECT dept FROM employees GROUP BY dept HAVING COUNT(bonus) = 1 ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_count_non_null[0]),
        &vec![vec![Value::Text("sales".to_string())]]
    );

    let by_column_and_like = engine
        .execute_sql(
            "SELECT dept FROM employees
             GROUP BY dept HAVING dept LIKE 'e%' AND COUNT(*) = 3;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_column_and_like[0]),
        &vec![vec![Value::Text("eng".to_string())]]
    );

    let by_null = engine
        .execute_sql(
            "SELECT dept FROM employees
             GROUP BY dept HAVING SUM(salary) IS NOT NULL ORDER BY dept;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_null[0]),
        &vec![
            vec![Value::Text("eng".to_string())],
            vec![Value::Text("sales".to_string())],
        ]
    );

    let global = engine
        .execute_sql("SELECT COUNT(*) AS n FROM employees HAVING COUNT(*) > 1;")
        .unwrap();
    assert_eq!(rows(&global[0]), &vec![vec![Value::Int(6)]]);

    // HAVING over a non-grouped column is rejected.
    let err = engine
        .execute_sql(
            "SELECT dept FROM employees GROUP BY dept HAVING id > 1;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // HAVING on a global aggregate that does not pass returns no rows.
    let none = engine
        .execute_sql("SELECT COUNT(*) AS n FROM employees HAVING COUNT(*) > 100;")
        .unwrap();
    assert!(rows(&none[0]).is_empty());
}

#[test]
fn group_by_validation_errors() {
    let mut engine = seeded_engine();
    let err = engine
        .execute_sql("SELECT dept, COUNT(*) FROM employees;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT id, COUNT(*) FROM employees GROUP BY dept;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT * FROM employees GROUP BY dept;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql(
            "SELECT dept, ROW_NUMBER() OVER (PARTITION BY dept) FROM employees GROUP BY dept;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT ROW_NUMBER() FROM employees;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT SUM(no_such_column) FROM employees;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));
}
