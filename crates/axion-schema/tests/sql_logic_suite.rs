//! Structured SQL logic test matrix with an independent relational oracle.
//!
//! Each matrix case runs against two fresh deterministic `SimEnv` seeds and
//! asserts that observations are identical, independent of engine internals.
//! The oracle section computes expected rows with plain Rust collections and
//! compares them with SQL results for joins, aggregates, set operations, views,
//! and DML updates.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::types::{parse_date, parse_timestamp};
use axion_schema::{ColumnType, QueryResult, TableEngine, Value};

fn i(v: i64) -> Value {
    Value::Int(v)
}
fn f(v: f64) -> Value {
    Value::Float(v)
}
fn b(v: bool) -> Value {
    Value::Bool(v)
}
fn t(v: &str) -> Value {
    Value::Text(v.to_string())
}
fn n() -> Value {
    Value::Null
}
fn d(v: &str) -> Value {
    Value::Date(parse_date(v).unwrap())
}
fn ts(v: &str) -> Value {
    Value::Timestamp(parse_timestamp(v).unwrap())
}

enum Step {
    Exec(&'static str),
    Command(&'static str, &'static str),
    Rows {
        sql: &'static str,
        columns: &'static [(&'static str, ColumnType)],
        rows: Vec<Vec<Value>>,
    },
    Error {
        sql: &'static str,
        sqlstate: &'static str,
        contains: &'static str,
    },
}

struct Case {
    name: &'static str,
    seed: u64,
    steps: Vec<Step>,
}

fn value_eq(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Float(a), Value::Float(b)) => {
            if a.is_nan() && b.is_nan() {
                true
            } else {
                (a - b).abs() <= 1e-9 * (1.0 + a.abs().max(b.abs()))
            }
        }
        _ => expected == actual,
    }
}

fn assert_rows_eq(context: &str, expected: &[Vec<Value>], actual: &[Vec<Value>]) {
    assert_eq!(
        expected.len(),
        actual.len(),
        "{context}: row count mismatch\nexpected={expected:?}\nactual={actual:?}"
    );
    for (row_idx, (expected_row, actual_row)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(
            expected_row.len(),
            actual_row.len(),
            "{context}: row {row_idx} width mismatch"
        );
        for (col_idx, (expected_val, actual_val)) in expected_row.iter().zip(actual_row).enumerate()
        {
            assert!(
                value_eq(expected_val, actual_val),
                "{context}: mismatch at row {row_idx} col {col_idx}: expected {expected_val:?}, got {actual_val:?}"
            );
        }
    }
}

fn run_steps(engine: &mut TableEngine<SimEnv>, case_name: &str, steps: &[Step]) -> Vec<String> {
    let mut observations = Vec::with_capacity(steps.len());
    for (step_idx, step) in steps.iter().enumerate() {
        let ctx = format!("{case_name} step {step_idx}");
        match step {
            Step::Exec(sql) => {
                engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx}: `{sql}` failed: {err}"));
                observations.push("exec:ok".to_string());
            }
            Step::Command(sql, expected_tag) => {
                let results = engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx}: `{sql}` failed: {err}"));
                assert_eq!(results.len(), 1, "{ctx}: expected one result for `{sql}`");
                match &results[0] {
                    QueryResult::Command { tag } => {
                        assert_eq!(tag, expected_tag, "{ctx}: command tag mismatch");
                        observations.push(format!("command:{tag}"));
                    }
                    other => panic!("{ctx}: expected command for `{sql}`, got {other:?}"),
                }
            }
            Step::Rows { sql, columns, rows } => {
                let results = engine
                    .execute_sql(sql)
                    .unwrap_or_else(|err| panic!("{ctx}: `{sql}` failed: {err}"));
                assert_eq!(results.len(), 1, "{ctx}: expected one result for `{sql}`");
                match &results[0] {
                    QueryResult::Rows {
                        columns: got_columns,
                        rows: got_rows,
                        ..
                    } => {
                        let got_columns: Vec<(String, ColumnType)> = got_columns
                            .iter()
                            .map(|(name, col_type)| (name.clone(), *col_type))
                            .collect();
                        let expected_columns: Vec<(String, ColumnType)> = columns
                            .iter()
                            .map(|(name, col_type)| ((*name).to_string(), *col_type))
                            .collect();
                        assert_eq!(
                            got_columns, expected_columns,
                            "{ctx}: column metadata mismatch for `{sql}`"
                        );
                        assert_rows_eq(&format!("{ctx} `{sql}`"), rows, got_rows);
                        observations.push(format!("rows:{got_rows:?}"));
                    }
                    other => panic!("{ctx}: expected rows for `{sql}`, got {other:?}"),
                }
            }
            Step::Error {
                sql,
                sqlstate,
                contains,
            } => {
                let err = engine
                    .execute_sql(sql)
                    .expect_err(&format!("{ctx}: `{sql}` unexpectedly succeeded"));
                assert_eq!(
                    err.sqlstate(),
                    *sqlstate,
                    "{ctx}: unexpected SQLSTATE for `{sql}`: {err}"
                );
                if !contains.is_empty() {
                    let message = err.to_string();
                    assert!(
                        message.contains(contains),
                        "{ctx}: error `{message}` does not contain `{contains}`"
                    );
                }
                observations.push(format!("error:{}", err.sqlstate()));
            }
        }
    }
    observations
}

fn run_case(case: &Case) {
    let mut baseline: Option<Vec<String>> = None;
    for attempt in 0..2u64 {
        let mut env = SimEnv::new(case.seed + attempt, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "sql_logic_suite").unwrap();
        let observations = run_steps(&mut engine, case.name, &case.steps);
        if let Some(first) = &baseline {
            assert_eq!(
                first, &observations,
                "case '{}' is not deterministic across fresh engines",
                case.name
            );
        } else {
            baseline = Some(observations);
        }
    }
}

fn matrix_cases() -> Vec<Case> {
    use ColumnType::*;
    vec![
        Case {
            name: "ddl_dml_constraints_and_alter",
            seed: 7301,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL UNIQUE, score INT DEFAULT 5 CHECK (score >= 0));
                     CREATE INDEX idx_t_score ON t (score);
                     INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', NULL);",
                ),
                Step::Rows {
                    sql: "SELECT id, name, score FROM t ORDER BY id;",
                    columns: &[("id", Int), ("name", Text), ("score", Int)],
                    rows: vec![vec![i(1), t("a"), i(10)], vec![i(2), t("b"), i(20)], vec![i(3), t("c"), n()]],
                },
                Step::Command(
                    "UPDATE t SET name = 'bb', score = 15 WHERE id = 2;",
                    "UPDATE 1",
                ),
                Step::Command("DELETE FROM t WHERE id = 3;", "DELETE 1"),
                Step::Rows {
                    sql: "SELECT id, name, score FROM t ORDER BY id;",
                    columns: &[("id", Int), ("name", Text), ("score", Int)],
                    rows: vec![vec![i(1), t("a"), i(10)], vec![i(2), t("bb"), i(15)]],
                },
                Step::Error {
                    sql: "INSERT INTO t VALUES (1, 'dup', 1);",
                    sqlstate: "23505",
                    contains: "primary key",
                },
                Step::Error {
                    sql: "INSERT INTO t VALUES (4, 'a', 1);",
                    sqlstate: "23505",
                    contains: "unique",
                },
                Step::Error {
                    sql: "INSERT INTO t (id, name) VALUES (4, NULL);",
                    sqlstate: "23502",
                    contains: "not-null",
                },
                Step::Error {
                    sql: "INSERT INTO t VALUES (4, 'bad', -1);",
                    sqlstate: "23514",
                    contains: "check constraint",
                },
                Step::Error {
                    sql: "SELECT * FROM missing_table;",
                    sqlstate: "42P01",
                    contains: "does not exist",
                },
                Step::Exec(
                    "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x';
                     ALTER TABLE t RENAME COLUMN extra TO tag;",
                ),
                Step::Rows {
                    sql: "SELECT id, tag FROM t ORDER BY id;",
                    columns: &[("id", Int), ("tag", Text)],
                    rows: vec![vec![i(1), t("x")], vec![i(2), t("x")]],
                },
                Step::Command("DROP INDEX idx_t_score;", "DROP INDEX"),
                Step::Command("TRUNCATE TABLE t;", "TRUNCATE TABLE"),
                Step::Rows {
                    sql: "SELECT COUNT(*) FROM t;",
                    columns: &[("count", Int)],
                    rows: vec![vec![i(0)]],
                },
                Step::Command("DROP TABLE t;", "DROP TABLE"),
                Step::Error {
                    sql: "SELECT * FROM t;",
                    sqlstate: "42P01",
                    contains: "does not exist",
                },
            ],
        },
        Case {
            name: "joins_inner_left_null_keys_filter",
            seed: 7303,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE dept (id INT PRIMARY KEY, name TEXT NOT NULL);
                     INSERT INTO dept VALUES (1, 'eng'), (2, 'sales'), (3, 'ops');
                     CREATE TABLE emp (id INT PRIMARY KEY, name TEXT NOT NULL, dept_id INT REFERENCES dept(id), salary INT);
                     INSERT INTO emp VALUES
                        (1, 'alice', 1, 100), (2, 'bob', 1, 90), (3, 'carol', 2, 80),
                        (4, 'dave', 2, 70), (5, 'erin', NULL, 120), (6, 'frank', 1, 90);",
                ),
                Step::Rows {
                    sql: "SELECT e.id, e.name, d.name FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id;",
                    columns: &[("id", Int), ("name", Text), ("name", Text)],
                    rows: vec![
                        vec![i(1), t("alice"), t("eng")],
                        vec![i(2), t("bob"), t("eng")],
                        vec![i(3), t("carol"), t("sales")],
                        vec![i(4), t("dave"), t("sales")],
                        vec![i(6), t("frank"), t("eng")],
                    ],
                },
                Step::Rows {
                    sql: "SELECT e.id, d.name FROM emp e LEFT JOIN dept d ON e.dept_id = d.id ORDER BY e.id;",
                    columns: &[("id", Int), ("name", Text)],
                    rows: vec![
                        vec![i(1), t("eng")],
                        vec![i(2), t("eng")],
                        vec![i(3), t("sales")],
                        vec![i(4), t("sales")],
                        vec![i(5), n()],
                        vec![i(6), t("eng")],
                    ],
                },
                Step::Rows {
                    sql: "SELECT e.id FROM emp e JOIN dept d ON e.dept_id = d.id
                          WHERE d.name = 'eng' AND e.salary >= 90 ORDER BY e.id;",
                    columns: &[("id", Int)],
                    rows: vec![vec![i(1)], vec![i(2)], vec![i(6)]],
                },
            ],
        },
        Case {
            name: "aggregates_group_having_nulls_empty",
            seed: 7305,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, amount INT, bonus INT);
                     INSERT INTO sales VALUES
                        (1, 'eng', 100, 10), (2, 'eng', 50, NULL),
                        (3, 'sales', 70, 5), (4, 'sales', 30, NULL),
                        (5, 'ops', NULL, 20);",
                ),
                Step::Rows {
                    sql: "SELECT dept, COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount), AVG(amount)
                          FROM sales GROUP BY dept ORDER BY dept;",
                    columns: &[
                        ("dept", Text),
                        ("count", Int),
                        ("count", Int),
                        ("sum", Int),
                        ("min", Int),
                        ("max", Int),
                        ("avg", Float),
                    ],
                    rows: vec![
                        vec![t("eng"), i(2), i(2), i(150), i(50), i(100), f(75.0)],
                        vec![t("ops"), i(1), i(0), n(), n(), n(), n()],
                        vec![t("sales"), i(2), i(2), i(100), i(30), i(70), f(50.0)],
                    ],
                },
                Step::Rows {
                    sql: "SELECT dept, SUM(amount) AS total FROM sales GROUP BY dept
                          HAVING total >= 120 ORDER BY dept;",
                    columns: &[("dept", Text), ("total", Int)],
                    rows: vec![vec![t("eng"), i(150)]],
                },
                Step::Rows {
                    sql: "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount)
                          FROM sales WHERE id > 99;",
                    columns: &[("count", Int), ("count", Int), ("sum", Int), ("avg", Float)],
                    rows: vec![vec![i(0), i(0), n(), n()]],
                },
                Step::Rows {
                    sql: "SELECT DISTINCT dept FROM sales ORDER BY dept;",
                    columns: &[("dept", Text)],
                    rows: vec![vec![t("eng")], vec![t("ops")], vec![t("sales")]],
                },
            ],
        },
        Case {
            name: "set_ops_union_intersect_except",
            seed: 7307,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE t1 (id INT PRIMARY KEY, name TEXT);
                     INSERT INTO t1 VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, NULL);
                     CREATE TABLE t2 (id INT PRIMARY KEY, name TEXT);
                     INSERT INTO t2 VALUES (2, 'b'), (3, NULL), (4, 'd');",
                ),
                Step::Rows {
                    sql: "SELECT id FROM t1 UNION SELECT id FROM t2 ORDER BY id;",
                    columns: &[("id", Int)],
                    rows: vec![vec![i(1)], vec![i(2)], vec![i(3)], vec![i(4)]],
                },
                Step::Rows {
                    sql: "SELECT id FROM t1 UNION ALL SELECT id FROM t2 ORDER BY id;",
                    columns: &[("id", Int)],
                    rows: vec![
                        vec![i(1)],
                        vec![i(2)],
                        vec![i(2)],
                        vec![i(3)],
                        vec![i(3)],
                        vec![i(4)],
                        vec![i(4)],
                    ],
                },
                Step::Rows {
                    sql: "SELECT id FROM t1 INTERSECT SELECT id FROM t2 ORDER BY id;",
                    columns: &[("id", Int)],
                    rows: vec![vec![i(2)], vec![i(3)], vec![i(4)]],
                },
                Step::Rows {
                    sql: "SELECT id FROM t1 EXCEPT SELECT id FROM t2 ORDER BY id;",
                    columns: &[("id", Int)],
                    rows: vec![vec![i(1)]],
                },
                Step::Rows {
                    sql: "SELECT name FROM t1 UNION SELECT name FROM t2 ORDER BY name;",
                    columns: &[("name", Text)],
                    rows: vec![vec![n()], vec![t("a")], vec![t("b")], vec![t("d")]],
                },
                Step::Rows {
                    sql: "SELECT name FROM t1 INTERSECT ALL SELECT name FROM t2 ORDER BY name;",
                    columns: &[("name", Text)],
                    rows: vec![vec![n()], vec![t("b")]],
                },
                Step::Rows {
                    sql: "SELECT name FROM t1 EXCEPT ALL SELECT name FROM t2 ORDER BY name;",
                    columns: &[("name", Text)],
                    rows: vec![vec![t("a")], vec![t("b")]],
                },
            ],
        },
        Case {
            name: "views_create_replace_drop",
            seed: 7309,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, active BOOL);
                     INSERT INTO users VALUES (1, 'alice', true), (2, 'bob', false), (3, 'carol', true);",
                ),
                Step::Command(
                    "CREATE VIEW active_users AS SELECT id, name FROM users WHERE active = true;",
                    "CREATE VIEW",
                ),
                Step::Rows {
                    sql: "SELECT id, name FROM active_users ORDER BY id;",
                    columns: &[("id", Int), ("name", Text)],
                    rows: vec![vec![i(1), t("alice")], vec![i(3), t("carol")]],
                },
                Step::Error {
                    sql: "CREATE VIEW active_users AS SELECT id FROM users;",
                    sqlstate: "42P07",
                    contains: "already exists",
                },
                Step::Command(
                    "CREATE OR REPLACE VIEW active_users AS SELECT id, name FROM users WHERE active = false;",
                    "CREATE VIEW",
                ),
                Step::Rows {
                    sql: "SELECT id, name FROM active_users ORDER BY id;",
                    columns: &[("id", Int), ("name", Text)],
                    rows: vec![vec![i(2), t("bob")]],
                },
                Step::Command("DROP VIEW active_users;", "DROP VIEW"),
                Step::Error {
                    sql: "SELECT * FROM active_users;",
                    sqlstate: "42P01",
                    contains: "does not exist",
                },
            ],
        },
        Case {
            name: "triggers_after_insert_update_delete",
            seed: 7311,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, score INT NOT NULL);
                     CREATE TABLE audit_ins (id INT PRIMARY KEY, name TEXT NOT NULL);
                     CREATE TABLE audit_upd (id INT PRIMARY KEY, old_name TEXT NOT NULL, new_name TEXT NOT NULL);
                     CREATE TABLE audit_del (id INT PRIMARY KEY, name TEXT NOT NULL);
                     CREATE TRIGGER log_insert AFTER INSERT ON items FOR EACH ROW
                     EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';
                     CREATE TRIGGER log_update AFTER UPDATE ON items FOR EACH ROW
                     EXECUTE 'INSERT INTO audit_upd (id, old_name, new_name)
                              VALUES (:NEW.id, :OLD.name, :NEW.name)';
                     CREATE TRIGGER log_delete AFTER DELETE ON items FOR EACH ROW
                     EXECUTE 'INSERT INTO audit_del (id, name) VALUES (:OLD.id, :OLD.name)';",
                ),
                Step::Exec("INSERT INTO items VALUES (1, 'O''Brien', 5), (2, 'bob', 7);"),
                Step::Rows {
                    sql: "SELECT id, name FROM audit_ins ORDER BY id;",
                    columns: &[("id", Int), ("name", Text)],
                    rows: vec![vec![i(1), t("O'Brien")], vec![i(2), t("bob")]],
                },
                Step::Exec("UPDATE items SET name = 'Bobby', score = 9 WHERE id = 2;"),
                Step::Rows {
                    sql: "SELECT id, old_name, new_name FROM audit_upd ORDER BY id;",
                    columns: &[("id", Int), ("old_name", Text), ("new_name", Text)],
                    rows: vec![vec![i(2), t("bob"), t("Bobby")]],
                },
                Step::Exec("DELETE FROM items WHERE id = 1;"),
                Step::Rows {
                    sql: "SELECT id, name FROM audit_del ORDER BY id;",
                    columns: &[("id", Int), ("name", Text)],
                    rows: vec![vec![i(1), t("O'Brien")]],
                },
                Step::Command("DROP TRIGGER log_update;", "DROP TRIGGER"),
                Step::Error {
                    sql: "DROP TRIGGER log_update;",
                    sqlstate: "42704",
                    contains: "does not exist",
                },
            ],
        },
        Case {
            name: "udfs_projection_where_nested_replace",
            seed: 7313,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score FLOAT, bonus INT);
                     INSERT INTO t VALUES (1, 'Alice', 1.234, NULL), (2, 'Bob', 2.0, 5);
                     CREATE FUNCTION shout(s TEXT) RETURNS TEXT AS 'UPPER($1)';
                     CREATE FUNCTION greet(s TEXT) RETURNS TEXT AS 'CONCAT(''hi '', shout(s))';
                     CREATE FUNCTION round2(v FLOAT) RETURNS FLOAT AS 'ROUND($1, 2)';",
                ),
                Step::Rows {
                    sql: "SELECT id, shout(name), greet(name), round2(score) FROM t ORDER BY id;",
                    columns: &[
                        ("id", Int),
                        ("shout", Text),
                        ("greet", Text),
                        ("round2", Float),
                    ],
                    rows: vec![
                        vec![i(1), t("ALICE"), t("hi ALICE"), f(1.23)],
                        vec![i(2), t("BOB"), t("hi BOB"), f(2.0)],
                    ],
                },
                Step::Rows {
                    sql: "SELECT id FROM t WHERE shout(name) = 'ALICE';",
                    columns: &[("id", Int)],
                    rows: vec![vec![i(1)]],
                },
                Step::Exec("UPDATE t SET bonus = 9 WHERE shout(name) = 'BOB';"),
                Step::Rows {
                    sql: "SELECT bonus FROM t WHERE id = 2;",
                    columns: &[("bonus", Int)],
                    rows: vec![vec![i(9)]],
                },
                Step::Exec("CREATE OR REPLACE FUNCTION shout(s TEXT) RETURNS TEXT AS 'LOWER($1)';"),
                Step::Rows {
                    sql: "SELECT shout(name) FROM t WHERE id = 1;",
                    columns: &[("shout", Text)],
                    rows: vec![vec![t("alice")]],
                },
                Step::Error {
                    sql: "SELECT shout(id, name) FROM t;",
                    sqlstate: "42601",
                    contains: "argument",
                },
                Step::Command("DROP FUNCTION greet;", "DROP FUNCTION"),
                Step::Error {
                    sql: "SELECT greet(name) FROM t;",
                    sqlstate: "42601",
                    contains: "greet",
                },
            ],
        },
        Case {
            name: "generated_columns_computed_and_protected",
            seed: 7315,
            steps: vec![
                Step::Exec(
                    "CREATE FUNCTION shout(s TEXT) RETURNS TEXT AS 'UPPER($1)';
                     CREATE TABLE items (
                        id INT PRIMARY KEY,
                        name TEXT NOT NULL,
                        qty INT NOT NULL,
                        shout_name TEXT GENERATED ALWAYS AS (shout(name)) STORED,
                        abs_qty INT GENERATED ALWAYS AS (ABS(qty)) STORED
                     );
                     INSERT INTO items (id, name, qty) VALUES (1, 'apple', -5), (2, 'pear', 3);",
                ),
                Step::Rows {
                    sql: "SELECT id, name, qty, shout_name, abs_qty FROM items ORDER BY id;",
                    columns: &[
                        ("id", Int),
                        ("name", Text),
                        ("qty", Int),
                        ("shout_name", Text),
                        ("abs_qty", Int),
                    ],
                    rows: vec![
                        vec![i(1), t("apple"), i(-5), t("APPLE"), i(5)],
                        vec![i(2), t("pear"), i(3), t("PEAR"), i(3)],
                    ],
                },
                Step::Error {
                    sql: "INSERT INTO items (id, name, qty, shout_name) VALUES (3, 'x', 1, 'X');",
                    sqlstate: "42601",
                    contains: "generated",
                },
                Step::Error {
                    sql: "UPDATE items SET shout_name = 'X' WHERE id = 1;",
                    sqlstate: "42601",
                    contains: "generated",
                },
                Step::Exec("UPDATE items SET name = 'plum', qty = 10 WHERE id = 1;"),
                Step::Rows {
                    sql: "SELECT shout_name, abs_qty FROM items WHERE id = 1;",
                    columns: &[("shout_name", Text), ("abs_qty", Int)],
                    rows: vec![vec![t("PLUM"), i(10)]],
                },
                Step::Exec(
                    "ALTER TABLE items ADD COLUMN lower_name TEXT GENERATED ALWAYS AS (LOWER(name)) STORED;",
                ),
                Step::Rows {
                    sql: "SELECT id, lower_name FROM items ORDER BY id;",
                    columns: &[("id", Int), ("lower_name", Text)],
                    rows: vec![vec![i(1), t("plum")], vec![i(2), t("pear")]],
                },
            ],
        },
        Case {
            name: "foreign_keys_cascade_set_null_restrict",
            seed: 7317,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE parent (id INT PRIMARY KEY, code TEXT UNIQUE NOT NULL);
                     INSERT INTO parent VALUES (1, 'a'), (2, 'b');
                     CREATE TABLE child_cascade (
                        id INT PRIMARY KEY,
                        pid INT REFERENCES parent(id) ON DELETE CASCADE,
                        note TEXT NOT NULL DEFAULT 'auto'
                     );
                     CREATE TABLE child_setnull (
                        id INT PRIMARY KEY,
                        pid INT REFERENCES parent(id) ON DELETE SET NULL
                     );
                     CREATE TABLE child_restrict (
                        id INT PRIMARY KEY,
                        pid INT NOT NULL REFERENCES parent(id)
                     );
                     INSERT INTO child_cascade (id, pid) VALUES (10, 1), (11, 2);
                     INSERT INTO child_setnull VALUES (20, 1);
                     INSERT INTO child_restrict VALUES (30, 1);",
                ),
                Step::Rows {
                    sql: "SELECT id, note FROM child_cascade ORDER BY id;",
                    columns: &[("id", Int), ("note", Text)],
                    rows: vec![vec![i(10), t("auto")], vec![i(11), t("auto")]],
                },
                Step::Error {
                    sql: "INSERT INTO child_cascade VALUES (12, 99, 'x');",
                    sqlstate: "23503",
                    contains: "foreign key",
                },
                Step::Error {
                    sql: "DELETE FROM parent WHERE id = 1;",
                    sqlstate: "23503",
                    contains: "foreign key",
                },
                Step::Exec(
                    "DELETE FROM child_restrict WHERE id = 30;
                     DELETE FROM parent WHERE id = 1;
                     DELETE FROM parent WHERE id = 2;",
                ),
                Step::Rows {
                    sql: "SELECT id FROM child_cascade ORDER BY id;",
                    columns: &[("id", Int)],
                    rows: vec![],
                },
                Step::Rows {
                    sql: "SELECT id, pid FROM child_setnull ORDER BY id;",
                    columns: &[("id", Int), ("pid", Int)],
                    rows: vec![vec![i(20), n()]],
                },
                Step::Error {
                    sql: "DROP TABLE parent;",
                    sqlstate: "23503",
                    contains: "foreign key",
                },
            ],
        },
        Case {
            name: "defaults_insert_null_override_and_insert_select",
            seed: 7319,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE tasks (
                        id INT PRIMARY KEY,
                        title TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'open',
                        priority INT DEFAULT 3,
                        active BOOL DEFAULT true
                     );
                     INSERT INTO tasks (id, title) VALUES (1, 'first');
                     INSERT INTO tasks (id, title, status, priority) VALUES (2, 'second', 'done', 1);",
                ),
                Step::Rows {
                    sql: "SELECT id, title, status, priority, active FROM tasks ORDER BY id;",
                    columns: &[
                        ("id", Int),
                        ("title", Text),
                        ("status", Text),
                        ("priority", Int),
                        ("active", Bool),
                    ],
                    rows: vec![
                        vec![i(1), t("first"), t("open"), i(3), b(true)],
                        vec![i(2), t("second"), t("done"), i(1), b(true)],
                    ],
                },
                Step::Exec("INSERT INTO tasks (id, title, priority) VALUES (3, 'third', NULL);"),
                Step::Rows {
                    sql: "SELECT priority FROM tasks WHERE id = 3;",
                    columns: &[("priority", Int)],
                    rows: vec![vec![n()]],
                },
                Step::Exec(
                    "CREATE TABLE incoming (id INT PRIMARY KEY, title TEXT);
                     INSERT INTO incoming VALUES (4, 'fourth');
                     INSERT INTO tasks (id, title) SELECT id, title FROM incoming;",
                ),
                Step::Rows {
                    sql: "SELECT id, status, priority FROM tasks WHERE id = 4;",
                    columns: &[("id", Int), ("status", Text), ("priority", Int)],
                    rows: vec![vec![i(4), t("open"), i(3)]],
                },
                Step::Error {
                    sql: "CREATE TABLE bad1 (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL);",
                    sqlstate: "23502",
                    contains: "not-null",
                },
                Step::Error {
                    sql: "CREATE TABLE bad2 (id INT PRIMARY KEY, n INT DEFAULT 'x');",
                    sqlstate: "22P02",
                    contains: "type mismatch",
                },
            ],
        },
        Case {
            name: "temporal_literals_defaults_order_constraints",
            seed: 7321,
            steps: vec![
                Step::Exec(
                    "CREATE TABLE schedule (
                        d DATE PRIMARY KEY,
                        ts TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2023-12-31 23:59:59',
                        label TEXT UNIQUE,
                        CHECK (d >= DATE '2020-01-01')
                     );
                     INSERT INTO schedule VALUES
                        (DATE '2024-03-01', TIMESTAMP '2024-03-01 12:00:00.25', 'c'),
                        (DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00', 'a');
                     INSERT INTO schedule (d, label) VALUES ('2024-02-01', 'b');",
                ),
                Step::Rows {
                    sql: "SELECT d, ts, label FROM schedule ORDER BY d;",
                    columns: &[("d", Date), ("ts", Timestamp), ("label", Text)],
                    rows: vec![
                        vec![d("2024-01-01"), ts("2024-01-01 00:00:00"), t("a")],
                        vec![d("2024-02-01"), ts("2023-12-31 23:59:59"), t("b")],
                        vec![d("2024-03-01"), ts("2024-03-01 12:00:00.25"), t("c")],
                    ],
                },
                Step::Rows {
                    sql: "SELECT label FROM schedule
                          WHERE d BETWEEN DATE '2024-01-15' AND DATE '2024-03-01' ORDER BY d;",
                    columns: &[("label", Text)],
                    rows: vec![vec![t("b")], vec![t("c")]],
                },
                Step::Rows {
                    sql: "SELECT label FROM schedule
                          WHERE ts >= TIMESTAMP '2023-12-31 23:59:59' ORDER BY ts DESC;",
                    columns: &[("label", Text)],
                    rows: vec![vec![t("c")], vec![t("a")], vec![t("b")]],
                },
                Step::Error {
                    sql: "INSERT INTO schedule VALUES (DATE '2024-02-30', NULL, 'bad');",
                    sqlstate: "42601",
                    contains: "DATE",
                },
                Step::Error {
                    sql: "INSERT INTO schedule (d, label) VALUES ('not-a-date', 'bad');",
                    sqlstate: "22P02",
                    contains: "type mismatch",
                },
                Step::Error {
                    sql: "INSERT INTO schedule (d, label) VALUES (DATE '2019-12-31', 'old');",
                    sqlstate: "23514",
                    contains: "check constraint",
                },
            ],
        },
        Case {
            name: "noop_transactions_show_and_explain",
            seed: 7323,
            steps: vec![
                Step::Exec("CREATE TABLE t (id INT PRIMARY KEY, v INT);"),
                Step::Command("BEGIN;", "BEGIN"),
                Step::Exec("INSERT INTO t VALUES (1, 10);"),
                Step::Command("COMMIT;", "COMMIT"),
                Step::Rows {
                    sql: "SELECT id, v FROM t ORDER BY id;",
                    columns: &[("id", Int), ("v", Int)],
                    rows: vec![vec![i(1), i(10)]],
                },
                // The current SQL engine maps transaction commands to no-op commands.
                Step::Command("ROLLBACK;", "ROLLBACK"),
                Step::Rows {
                    sql: "SELECT COUNT(*) FROM t;",
                    columns: &[("count", Int)],
                    rows: vec![vec![i(1)]],
                },
                Step::Rows {
                    sql: "SHOW TABLES;",
                    columns: &[("table_name", Text)],
                    rows: vec![vec![t("t")]],
                },
                Step::Rows {
                    sql: "EXPLAIN INSERT INTO t VALUES (2, 20);",
                    columns: &[("plan", Text)],
                    rows: vec![vec![t("Insert")]],
                },
                Step::Rows {
                    sql: "SELECT COUNT(*) FROM t;",
                    columns: &[("count", Int)],
                    rows: vec![vec![i(1)]],
                },
            ],
        },
    ]
}

#[test]
fn sql_logic_matrix_matches_expectations_deterministically() {
    for case in matrix_cases() {
        run_case(&case);
    }
}

#[derive(Clone, Debug)]
struct Emp {
    id: i64,
    name: &'static str,
    dept_id: Option<i64>,
    salary: Option<i64>,
    bonus: Option<i64>,
}

const DEPTS: &[(i64, &str)] = &[(1, "eng"), (2, "sales"), (3, "ops")];
const EMP_SEED: &[Emp] = &[
    Emp {
        id: 1,
        name: "alice",
        dept_id: Some(1),
        salary: Some(100),
        bonus: Some(10),
    },
    Emp {
        id: 2,
        name: "bob",
        dept_id: Some(1),
        salary: Some(90),
        bonus: None,
    },
    Emp {
        id: 3,
        name: "carol",
        dept_id: Some(2),
        salary: Some(80),
        bonus: Some(20),
    },
    Emp {
        id: 4,
        name: "dave",
        dept_id: Some(2),
        salary: Some(70),
        bonus: None,
    },
    Emp {
        id: 5,
        name: "erin",
        dept_id: None,
        salary: None,
        bonus: Some(5),
    },
    Emp {
        id: 6,
        name: "frank",
        dept_id: Some(1),
        salary: Some(90),
        bonus: Some(0),
    },
];

fn opt_i(value: Option<i64>) -> Value {
    match value {
        Some(v) => Value::Int(v),
        None => Value::Null,
    }
}

fn sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => format!("{v}"),
        Value::Bool(v) => if *v { "true" } else { "false" }.to_string(),
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        other => panic!("unsupported oracle literal {other:?}"),
    }
}

fn oracle_engine(seed: u64, emps: &[Emp]) -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_logic_oracle").unwrap();
    let mut dept_rows = Vec::new();
    for (id, name) in DEPTS {
        dept_rows.push(format!("({id}, '{}')", name));
    }
    let mut emp_rows = Vec::new();
    for emp in emps {
        emp_rows.push(format!(
            "({}, '{}', {}, {}, {})",
            emp.id,
            emp.name,
            sql_literal(&opt_i(emp.dept_id)),
            sql_literal(&opt_i(emp.salary)),
            sql_literal(&opt_i(emp.bonus))
        ));
    }
    engine
        .execute_sql(&format!(
            "CREATE TABLE dept (id INT PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO dept VALUES {};
             CREATE TABLE emp (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                dept_id INT REFERENCES dept(id),
                salary INT,
                bonus INT
             );
             INSERT INTO emp VALUES {};",
            dept_rows.join(", "),
            emp_rows.join(", ")
        ))
        .unwrap();
    engine
}

fn query_rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine
        .execute_sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows for `{sql}`, got {other:?}"),
    }
}

fn oracle_inner_join(emps: &[Emp]) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for emp in emps {
        if let Some(dept_id) = emp.dept_id {
            if let Some((_, dept_name)) = DEPTS.iter().find(|(id, _)| *id == dept_id) {
                rows.push(vec![
                    Value::Int(emp.id),
                    Value::Text(emp.name.to_string()),
                    Value::Text((*dept_name).to_string()),
                ]);
            }
        }
    }
    rows.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => 0,
    });
    rows
}

fn oracle_left_join(emps: &[Emp]) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for emp in emps {
        let dept_name = emp
            .dept_id
            .and_then(|dept_id| DEPTS.iter().find(|(id, _)| *id == dept_id))
            .map(|(_, name)| Value::Text((*name).to_string()))
            .unwrap_or(Value::Null);
        rows.push(vec![Value::Int(emp.id), dept_name]);
    }
    rows.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => 0,
    });
    rows
}

fn oracle_aggregates(emps: &[Emp]) -> Vec<Vec<Value>> {
    let mut groups: BTreeMap<Option<i64>, Vec<&Emp>> = BTreeMap::new();
    for emp in emps {
        groups.entry(emp.dept_id).or_default().push(emp);
    }
    let mut rows = Vec::new();
    for (dept_id, members) in groups {
        let salaries: Vec<i64> = members.iter().filter_map(|emp| emp.salary).collect();
        let sum = if salaries.is_empty() {
            Value::Null
        } else {
            Value::Int(salaries.iter().sum())
        };
        let min = salaries
            .iter()
            .min()
            .map(|v| Value::Int(*v))
            .unwrap_or(Value::Null);
        let max = salaries
            .iter()
            .max()
            .map(|v| Value::Int(*v))
            .unwrap_or(Value::Null);
        let avg = if salaries.is_empty() {
            Value::Null
        } else {
            Value::Float(salaries.iter().sum::<i64>() as f64 / salaries.len() as f64)
        };
        rows.push(vec![
            opt_i(dept_id),
            Value::Int(members.len() as i64),
            Value::Int(salaries.len() as i64),
            sum,
            min,
            max,
            avg,
        ]);
    }
    rows
}

fn oracle_view_rows(emps: &[Emp]) -> Vec<Vec<Value>> {
    let mut rows: Vec<Vec<Value>> = emps
        .iter()
        .filter(|emp| emp.salary.is_some())
        .map(|emp| vec![Value::Int(emp.id), Value::Text(emp.name.to_string())])
        .collect();
    rows.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => 0,
    });
    rows
}

fn oracle_emp_rows(emps: &[Emp]) -> Vec<Vec<Value>> {
    let mut rows: Vec<Vec<Value>> = emps
        .iter()
        .map(|emp| {
            vec![
                Value::Int(emp.id),
                Value::Text(emp.name.to_string()),
                opt_i(emp.dept_id),
                opt_i(emp.salary),
                opt_i(emp.bonus),
            ]
        })
        .collect();
    rows.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => 0,
    });
    rows
}

#[test]
fn relational_queries_and_dml_match_independent_oracle() {
    let emps = EMP_SEED.to_vec();
    let mut engine = oracle_engine(7401, &emps);

    let inner_sql =
        "SELECT e.id, e.name, d.name FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id;";
    assert_rows_eq(
        inner_sql,
        &oracle_inner_join(&emps),
        &query_rows(&mut engine, inner_sql),
    );

    let left_sql =
        "SELECT e.id, d.name FROM emp e LEFT JOIN dept d ON e.dept_id = d.id ORDER BY e.id;";
    assert_rows_eq(
        left_sql,
        &oracle_left_join(&emps),
        &query_rows(&mut engine, left_sql),
    );

    let agg_sql = "SELECT dept_id, COUNT(*), COUNT(salary), SUM(salary), MIN(salary), MAX(salary), AVG(salary)
                   FROM emp GROUP BY dept_id ORDER BY dept_id;";
    assert_rows_eq(
        agg_sql,
        &oracle_aggregates(&emps),
        &query_rows(&mut engine, agg_sql),
    );

    // Set operations against direct Rust set arithmetic.
    let left_values: BTreeSet<Value> = emps.iter().map(|emp| opt_i(emp.dept_id)).collect();
    let right_values: BTreeSet<Value> = DEPTS.iter().map(|(id, _)| Value::Int(*id)).collect();
    let union_expected: Vec<Vec<Value>> = left_values
        .union(&right_values)
        .cloned()
        .map(|v| vec![v])
        .collect();
    let union_sql = "SELECT dept_id FROM emp UNION SELECT id FROM dept ORDER BY dept_id;";
    assert_rows_eq(
        union_sql,
        &union_expected,
        &query_rows(&mut engine, union_sql),
    );
    let intersect_expected: Vec<Vec<Value>> = left_values
        .intersection(&right_values)
        .cloned()
        .map(|v| vec![v])
        .collect();
    let intersect_sql = "SELECT dept_id FROM emp INTERSECT SELECT id FROM dept ORDER BY dept_id;";
    assert_rows_eq(
        intersect_sql,
        &intersect_expected,
        &query_rows(&mut engine, intersect_sql),
    );
    let except_expected: Vec<Vec<Value>> = right_values
        .difference(&left_values)
        .cloned()
        .map(|v| vec![v])
        .collect();
    let except_sql = "SELECT id FROM dept EXCEPT SELECT dept_id FROM emp ORDER BY id;";
    assert_rows_eq(
        except_sql,
        &except_expected,
        &query_rows(&mut engine, except_sql),
    );

    // View over the same model.
    engine
        .execute_sql("CREATE VIEW paid_emps AS SELECT id, name FROM emp WHERE salary IS NOT NULL;")
        .unwrap();
    let view_sql = "SELECT id, name FROM paid_emps ORDER BY id;";
    assert_rows_eq(
        view_sql,
        &oracle_view_rows(&emps),
        &query_rows(&mut engine, view_sql),
    );

    // DML oracle: apply the same mutations to a plain Rust model.
    let mut model = emps;
    engine
        .execute_sql(
            "UPDATE emp SET salary = 95 WHERE id = 2;
             DELETE FROM emp WHERE id = 4;
             INSERT INTO emp (id, name, dept_id, salary, bonus)
             VALUES (7, 'grace', 3, 110, NULL);",
        )
        .unwrap();
    for emp in &mut model {
        if emp.id == 2 {
            emp.salary = Some(95);
        }
    }
    model.retain(|emp| emp.id != 4);
    model.push(Emp {
        id: 7,
        name: "grace",
        dept_id: Some(3),
        salary: Some(110),
        bonus: None,
    });
    let all_sql = "SELECT id, name, dept_id, salary, bonus FROM emp ORDER BY id;";
    assert_rows_eq(
        all_sql,
        &oracle_emp_rows(&model),
        &query_rows(&mut engine, all_sql),
    );

    // Re-run the same DML-derived query on a fresh engine to prove determinism.
    let mut second_engine = oracle_engine(7402, &EMP_SEED.to_vec());
    second_engine
        .execute_sql(
            "UPDATE emp SET salary = 95 WHERE id = 2;
             DELETE FROM emp WHERE id = 4;
             INSERT INTO emp (id, name, dept_id, salary, bonus)
             VALUES (7, 'grace', 3, 110, NULL);",
        )
        .unwrap();
    assert_rows_eq(
        "determinism re-run",
        &query_rows(&mut engine, all_sql),
        &query_rows(&mut second_engine, all_sql),
    );
}
