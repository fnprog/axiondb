//! Protocol/ecosystem-oriented SQL matrix: common client flows run on fresh
//! deterministic engines and checked for identical observations per seed.

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, TableEngine, Value};

enum Expected {
    Exec,
    Command(&'static str),
    Rows(Vec<Vec<Value>>),
    Error(&'static str),
}

fn i(v: i64) -> Value {
    Value::Int(v)
}
fn t(v: &str) -> Value {
    Value::Text(v.to_string())
}

fn run_script(seed: u64, name: &str, steps: &[(&'static str, Expected)]) -> Vec<String> {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_ecosystem_matrix").unwrap();
    let mut observations = Vec::new();
    for (step_idx, (sql, expected)) in steps.iter().enumerate() {
        let ctx = format!("{name} step {step_idx}: `{sql}`");
        match expected {
            Expected::Error(sqlstate) => {
                let err = engine
                    .execute_sql(sql)
                    .expect_err(&format!("{ctx} unexpectedly succeeded"));
                assert_eq!(err.sqlstate(), *sqlstate, "{ctx}: {err}");
                observations.push(format!("error:{}", err.sqlstate()));
            }
            Expected::Exec => {
                engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx} failed: {err}"));
                observations.push("exec:ok".to_string());
            }
            Expected::Command(tag) => {
                let results = engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx} failed: {err}"));
                match results.as_slice() {
                    [QueryResult::Command { tag: actual }] => {
                        assert_eq!(actual, tag, "{ctx}");
                        observations.push(format!("command:{actual}"));
                    }
                    other => panic!("{ctx}: expected command {tag}, got {other:?}"),
                }
            }
            Expected::Rows(expected_rows) => {
                let results = engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx} failed: {err}"));
                match results.as_slice() {
                    [QueryResult::Rows { rows, .. }] => {
                        assert_eq!(rows, expected_rows, "{ctx}");
                        observations.push(format!("rows:{rows:?}"));
                    }
                    other => panic!("{ctx}: expected rows, got {other:?}"),
                }
            }
        }
    }
    observations
}

fn assert_deterministic(name: &str, seed: u64, steps: &[(&'static str, Expected)]) {
    let first = run_script(seed, name, steps);
    let second = run_script(seed, name, steps);
    assert_eq!(
        first, second,
        "{name} must be deterministic across fresh engines"
    );
}

#[test]
fn crud_views_upsert_savepoints_and_catalog_metadata() {
    let steps = vec![
        (
            "CREATE TABLE customers (
                id INT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                tier INT DEFAULT 1 CHECK (tier >= 0)
             );
             CREATE INDEX idx_tier ON customers (tier);
             CREATE VIEW vip AS SELECT id, name FROM customers WHERE tier >= 2;",
            Expected::Exec,
        ),
        (
            "INSERT INTO customers (id, name, tier) VALUES
                (1, 'alice', 1), (2, 'bob', 2), (3, 'carol', 3);",
            Expected::Command("INSERT 0 3"),
        ),
        (
            "SELECT id, name, tier FROM customers ORDER BY id;",
            Expected::Rows(vec![
                vec![i(1), t("alice"), i(1)],
                vec![i(2), t("bob"), i(2)],
                vec![i(3), t("carol"), i(3)],
            ]),
        ),
        (
            "INSERT INTO customers VALUES (2, 'bob', 4)
             ON CONFLICT (id) DO UPDATE SET tier = 4;",
            Expected::Exec,
        ),
        (
            "SELECT id, name, tier FROM customers ORDER BY id;",
            Expected::Rows(vec![
                vec![i(1), t("alice"), i(1)],
                vec![i(2), t("bob"), i(4)],
                vec![i(3), t("carol"), i(3)],
            ]),
        ),
        (
            "BEGIN;
             INSERT INTO customers (id, name, tier) VALUES (4, 'dave', 1);
             SAVEPOINT s;
             UPDATE customers SET tier = 9 WHERE id = 1;
             ROLLBACK TO SAVEPOINT s;
             RELEASE SAVEPOINT s;
             COMMIT;",
            Expected::Exec,
        ),
        (
            "SELECT id, name, tier FROM customers ORDER BY id;",
            Expected::Rows(vec![
                vec![i(1), t("alice"), i(1)],
                vec![i(2), t("bob"), i(4)],
                vec![i(3), t("carol"), i(3)],
                vec![i(4), t("dave"), i(1)],
            ]),
        ),
        (
            "SELECT id, name FROM vip ORDER BY id;",
            Expected::Rows(vec![vec![i(2), t("bob")], vec![i(3), t("carol")]]),
        ),
        ("SHOW VIEWS;", Expected::Rows(vec![vec![t("vip")]])),
        (
            "SELECT LOWER(name), LENGTH(name), COALESCE(NULL, 'x')
             FROM customers WHERE id = 1;",
            Expected::Rows(vec![vec![t("alice"), i(5), t("x")]]),
        ),
        (
            "INSERT INTO customers (id, name) VALUES (5, 'alice');",
            Expected::Error("23505"),
        ),
        (
            "INSERT INTO customers (id, name, tier) VALUES (5, 'eve', -1);",
            Expected::Error("23514"),
        ),
        (
            "SELECT id FROM missing_customers;",
            Expected::Error("42P01"),
        ),
        (
            "SELECT missing_col FROM customers;",
            Expected::Error("42703"),
        ),
    ];
    assert_deterministic("crud_metadata", 12_501, &steps);
}

#[test]
fn joins_aggregates_ctes_and_boolean_filters_match_client_expectations() {
    let steps = vec![
        (
            "CREATE TABLE departments (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE employees (
                id INT PRIMARY KEY,
                dept_id INT REFERENCES departments(id),
                name TEXT NOT NULL,
                salary INT NOT NULL,
                active BOOL
             );
             INSERT INTO departments VALUES (1, 'eng'), (2, 'ops'), (3, 'idle');
             INSERT INTO employees VALUES
                (1, 1, 'alice', 120, true),
                (2, 1, 'bob', 90, true),
                (3, 2, 'carol', 110, false),
                (4, 2, 'dave', 70, true),
                (5, NULL, 'erin', 50, NULL);",
            Expected::Exec,
        ),
        (
            "SELECT d.name, COUNT(e.id) AS headcount
             FROM departments d
             LEFT JOIN employees e ON e.dept_id = d.id
             GROUP BY d.name
             ORDER BY d.name;",
            Expected::Rows(vec![
                vec![t("eng"), i(2)],
                vec![t("idle"), i(0)],
                vec![t("ops"), i(2)],
            ]),
        ),
        (
            "SELECT d.name, SUM(e.salary) AS payroll
             FROM departments d
             JOIN employees e ON e.dept_id = d.id
             GROUP BY d.name
             HAVING SUM(e.salary) >= 150
             ORDER BY d.name;",
            Expected::Rows(vec![
                vec![t("eng"), i(210)],
                vec![t("ops"), i(180)],
            ]),
        ),
        (
            "WITH active_employees AS (
                SELECT id, name, salary FROM employees WHERE active IS TRUE
             )
             SELECT id, name, salary FROM active_employees ORDER BY salary DESC;",
            Expected::Rows(vec![
                vec![i(1), t("alice"), i(120)],
                vec![i(2), t("bob"), i(90)],
                vec![i(4), t("dave"), i(70)],
            ]),
        ),
        (
            "SELECT id FROM employees WHERE active IS NOT TRUE ORDER BY id;",
            Expected::Rows(vec![
                vec![i(3)],
                vec![i(5)],
            ]),
        ),
        (
            "SELECT id FROM employees WHERE salary BETWEEN 80 AND 110 AND name LIKE '%a%' ORDER BY id;",
            Expected::Rows(vec![vec![i(3)]]),
        ),
    ];
    assert_deterministic("joins_aggregates_ctes", 12_502, &steps);
}
