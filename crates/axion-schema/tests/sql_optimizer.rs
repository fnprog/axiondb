use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ColumnType, OptimizationReport, OptimizerConfig, QueryResult, RowFilter, SchemaError,
    TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(9111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_optimizer").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                dept TEXT,
                score INT,
                nickname TEXT
             );
             INSERT INTO users VALUES
                (1, 'alice', 'eng', 90, NULL),
                (2, 'bob', 'eng', 40, 'bobby'),
                (3, 'carol', 'sales', 70, NULL),
                (4, 'dave', 'sales', NULL, 'davey'),
                (5, 'erin', 'eng', 70, 'e');
             CREATE TABLE orders (
                id INT PRIMARY KEY,
                user_id INT NOT NULL,
                amount INT NOT NULL,
                note TEXT
             );
             INSERT INTO orders VALUES
                (10, 1, 100, 'a'),
                (11, 1, 25, NULL),
                (12, 2, 40, 'b'),
                (13, 3, 70, 'c'),
                (14, 5, 10, 'd'),
                (15, 1, 50, 'e');
             CREATE TABLE items (
                id INT PRIMARY KEY,
                order_id INT NOT NULL,
                qty INT NOT NULL
             );
             INSERT INTO items VALUES
                (100, 10, 2), (101, 11, 1), (102, 12, 5),
                (103, 13, 3), (104, 14, 1);
             CREATE TABLE audit (
                id INT PRIMARY KEY,
                user_id INT NOT NULL,
                flag INT
             );
             INSERT INTO audit VALUES (200, 1, 1), (201, 3, 0);
             CREATE VIEW high_orders AS
                SELECT o.id AS id, o.user_id AS user_id, o.amount AS amount, u.dept AS dept
                FROM orders o JOIN users u ON o.user_id = u.id
                WHERE o.amount >= 40 AND o.amount >= 40;",
        )
        .unwrap();
    engine
}

fn run(engine: &mut TableEngine<SimEnv>, sql: &str, optimized: bool) -> QueryResult {
    let config = if optimized {
        OptimizerConfig::all()
    } else {
        OptimizerConfig::disabled()
    };
    engine
        .execute_sql_with_optimizer_config(sql, config)
        .unwrap()
        .pop()
        .unwrap()
}

fn run_with_filters(
    engine: &mut TableEngine<SimEnv>,
    sql: &str,
    filters: &[RowFilter],
    optimized: bool,
) -> QueryResult {
    let config = if optimized {
        OptimizerConfig::all()
    } else {
        OptimizerConfig::disabled()
    };
    engine
        .execute_sql_with_row_filters_and_optimizer_config(sql, filters, config)
        .unwrap()
        .pop()
        .unwrap()
}

fn assert_same_rows(
    engine: &mut TableEngine<SimEnv>,
    sql: &str,
    filters: &[RowFilter],
) -> Vec<Vec<Value>> {
    let optimized = run_with_filters(engine, sql, filters, true);
    let unoptimized = run_with_filters(engine, sql, filters, false);
    match (&optimized, &unoptimized) {
        (
            QueryResult::Rows {
                columns: opt_cols,
                rows: opt_rows,
                ..
            },
            QueryResult::Rows {
                columns: raw_cols,
                rows: raw_rows,
                ..
            },
        ) => {
            assert_eq!(opt_cols, raw_cols, "column mismatch for `{sql}`");
            assert_eq!(opt_rows, raw_rows, "row mismatch for `{sql}`");
            opt_rows.clone()
        }
        _ => panic!("result kind mismatch for `{sql}`: {optimized:?} vs {unoptimized:?}"),
    }
}

#[test]
fn optimizer_rewrites_match_unoptimized_across_predicates_joins_ctes_views() {
    let mut engine = seeded_engine();
    let queries = [
        // Constants, duplicates, contradictions, three-valued NULL logic.
        "SELECT id, name FROM users WHERE id = 1 AND id = 1 ORDER BY id",
        "SELECT id FROM users WHERE id = 1 AND id = 2 ORDER BY id",
        "SELECT id FROM users WHERE id = 1 OR id = 1 ORDER BY id",
        "SELECT id FROM users WHERE TRUE ORDER BY id",
        "SELECT id FROM users WHERE FALSE ORDER BY id",
        "SELECT id FROM users WHERE (id = 1 AND FALSE) OR id = 2 ORDER BY id",
        "SELECT id FROM users WHERE id BETWEEN 6 AND 2 ORDER BY id",
        "SELECT id FROM users WHERE id BETWEEN 3 AND 3 ORDER BY id",
        "SELECT id FROM users WHERE score >= 70 AND score > 70 ORDER BY id",
        "SELECT id FROM users WHERE score >= 70 AND score <= 70 ORDER BY id",
        "SELECT id FROM users WHERE score > 70 AND score <= 70 ORDER BY id",
        "SELECT id FROM users WHERE nickname IS NULL OR nickname IS NOT NULL ORDER BY id",
        "SELECT id FROM users WHERE nickname IS NULL AND nickname IS NOT NULL ORDER BY id",
        "SELECT id FROM users WHERE nickname IS NULL AND nickname = 'x' ORDER BY id",
        "SELECT id FROM users WHERE nickname IS NOT NULL AND nickname = 'bobby' ORDER BY id",
        "SELECT id FROM users WHERE nickname NOT IN ('bobby', NULL) ORDER BY id",
        "SELECT id FROM users WHERE nickname IN ('bobby') ORDER BY id",
        "SELECT id FROM users WHERE nickname <> 'bobby' ORDER BY id",
        "SELECT id FROM users WHERE NOT (id = 1 AND id = 2) ORDER BY id",
        "SELECT id FROM users WHERE NOT (nickname = NULL) ORDER BY id",
        "SELECT id FROM users WHERE id IN (1, 1, 2) ORDER BY id",
        "SELECT id FROM users WHERE id <> 1 AND id > 1 ORDER BY id",
        "SELECT id FROM users WHERE id < 5 AND id <= 5 ORDER BY id",
        "SELECT id FROM users WHERE score = NULL ORDER BY id",
        "SELECT id FROM users WHERE NOT (nickname IS NULL AND nickname = 'x') ORDER BY id",
        // Joins: inner pushdown, reorder with order restoration, left join NULL semantics.
        "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE o.amount >= 40 AND o.amount >= 40 ORDER BY u.id, o.amount",
        "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE u.dept = 'eng' AND u.dept = 'eng' AND o.amount > 30 ORDER BY u.name, o.amount",
        "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.user_id \
         WHERE o.id IS NULL ORDER BY u.name",
        "SELECT u.name, o.amount FROM users u LEFT JOIN orders o ON u.id = o.user_id \
         WHERE u.dept = 'eng' AND o.amount >= 40 ORDER BY u.id, o.amount",
        "SELECT u.id, o.id, a.id FROM users u JOIN orders o ON u.id = o.user_id \
         JOIN audit a ON a.user_id = u.id",
        "SELECT u.id FROM users u JOIN orders o ON u.id = o.user_id \
         JOIN items i ON i.order_id = o.id WHERE o.amount >= 40 ORDER BY u.id, i.id",
        "SELECT * FROM users u JOIN orders o ON u.id = o.user_id ORDER BY u.id, o.id",
        // CTEs and views.
        "WITH high AS (SELECT id, user_id, amount FROM orders \
         WHERE amount >= 40 AND amount >= 40) \
         SELECT u.name, h.amount FROM users u JOIN high h ON u.id = h.user_id \
         WHERE u.dept = 'eng' ORDER BY u.id, h.amount",
        "WITH e AS (SELECT id FROM users WHERE score > 50 OR score > 50), \
         oc AS (SELECT user_id FROM orders WHERE amount >= 50 AND amount <= 50) \
         SELECT e.id FROM e JOIN oc ON e.id = oc.user_id ORDER BY e.id",
        "SELECT id, user_id, amount, dept FROM high_orders \
         WHERE amount >= 50 AND amount >= 50 ORDER BY id",
        "SELECT u.name, h.id FROM users u JOIN high_orders h ON u.id = h.user_id \
         WHERE h.amount >= 40 ORDER BY u.id, h.id",
        // Aggregates, DISTINCT, pagination, column comparisons.
        "SELECT COUNT(*) FROM users WHERE FALSE",
        "SELECT dept, COUNT(*) FROM users WHERE score >= 0 AND score >= 0 \
         GROUP BY dept ORDER BY dept",
        "SELECT COUNT(*) FROM users WHERE nickname IS NOT NULL AND nickname IS NOT NULL",
        "SELECT DISTINCT dept FROM users WHERE dept = dept ORDER BY dept",
        "SELECT id, score FROM users WHERE id >= 1 ORDER BY score DESC, id ASC LIMIT 3 OFFSET 1",
        "SELECT u.dept, SUM(o.amount) FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE o.amount >= 25 AND o.amount >= 25 GROUP BY u.dept \
         HAVING SUM(o.amount) >= 25 ORDER BY u.dept",
    ];
    for sql in queries {
        assert_same_rows(&mut engine, sql, &[]);
    }

    // Spot-check some optimized outcomes independently of the reference path.
    assert_eq!(
        rows(&run(&mut engine, "SELECT id FROM users WHERE id = 1 AND id = 2", true)),
        &Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        rows(&run(
            &mut engine,
            "SELECT id FROM users WHERE nickname IS NULL OR nickname IS NOT NULL ORDER BY id",
            true
        )),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
            vec![Value::Int(5)],
        ]
    );
    assert_eq!(
        rows(&run(
            &mut engine,
            "SELECT COUNT(*) FROM users WHERE FALSE",
            true
        )),
        &vec![vec![Value::Int(0)]]
    );
}

#[test]
fn optimizer_preserves_rls_semantics_for_selects_joins_ctes_and_views() {
    let mut engine = seeded_engine();
    let filters = vec![RowFilter {
        table: "users".to_string(),
        column: "dept".to_string(),
        value: Value::Text("eng".to_string()),
    }];
    let queries = [
        "SELECT id, name FROM users WHERE id = 1 OR id = 1 ORDER BY id",
        "SELECT id FROM users WHERE dept = 'sales' AND dept = 'sales' ORDER BY id",
        "SELECT id FROM users WHERE TRUE ORDER BY id",
        "SELECT id FROM users WHERE FALSE ORDER BY id",
        "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE o.amount >= 40 AND o.amount >= 40 ORDER BY u.id, o.amount",
        "WITH e AS (SELECT id, dept FROM users WHERE score >= 0 AND score >= 0) \
         SELECT e.id, o.amount FROM e JOIN orders o ON e.id = o.user_id \
         WHERE o.amount > 30 ORDER BY e.id, o.amount",
        "SELECT id FROM high_orders WHERE amount >= 0 AND amount >= 0 ORDER BY id",
    ];
    for sql in queries {
        assert_same_rows(&mut engine, sql, &filters);
    }
    // RLS must actually filter: only eng users (1, 2, 5) are visible.
    let visible = assert_same_rows(
        &mut engine,
        "SELECT id FROM users WHERE id = 1 OR id = 1 ORDER BY id",
        &filters,
    );
    assert_eq!(visible, vec![vec![Value::Int(1)]]);
    let all = assert_same_rows(
        &mut engine,
        "SELECT id FROM users WHERE TRUE ORDER BY id",
        &filters,
    );
    assert_eq!(
        all,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(5)],
        ]
    );
    let hidden = assert_same_rows(
        &mut engine,
        "SELECT id FROM users WHERE dept = 'sales' ORDER BY id",
        &filters,
    );
    assert!(hidden.is_empty());
}

#[test]
fn optimizer_preserves_validation_errors_and_dml_semantics() {
    let mut engine = seeded_engine();
    for optimized in [true, false] {
        let config = if optimized {
            OptimizerConfig::all()
        } else {
            OptimizerConfig::disabled()
        };
        assert!(matches!(
            engine.execute_sql_with_optimizer_config(
                "SELECT id FROM users WHERE FALSE AND nope = 1;",
                config.clone()
            ),
            Err(SchemaError::ColumnNotFound(_))
        ));
        assert!(matches!(
            engine.execute_sql_with_optimizer_config(
                "SELECT u.id FROM users u JOIN orders o ON u.id = o.user_id \
                 WHERE FALSE AND o.nope = 1;",
                config.clone()
            ),
            Err(SchemaError::ColumnNotFound(_))
        ));
    }

    // Contradictory UPDATE/DELETE are no-ops but still validate targets.
    let updated = engine
        .execute_sql_with_optimizer_config(
            "UPDATE users SET score = 123 WHERE id = 1 AND id = 2;",
            OptimizerConfig::all(),
        )
        .unwrap();
    assert_eq!(updated, vec![QueryResult::Command { tag: "UPDATE 0".into() }]);
    let deleted = engine
        .execute_sql_with_optimizer_config(
            "DELETE FROM users WHERE id = 5 AND id = 6;",
            OptimizerConfig::all(),
        )
        .unwrap();
    assert_eq!(deleted, vec![QueryResult::Command { tag: "DELETE 0".into() }]);
    assert_eq!(
        rows(&run(
            &mut engine,
            "SELECT score FROM users WHERE id = 1",
            true
        )),
        &vec![vec![Value::Int(90)]]
    );
    assert_eq!(
        rows(&run(
            &mut engine,
            "SELECT id FROM users WHERE id = 5",
            true
        )),
        &vec![vec![Value::Int(5)]]
    );

    // A contradictory predicate must not hide assignment errors.
    assert!(matches!(
        engine.execute_sql_with_optimizer_config(
            "UPDATE users SET nope = 1 WHERE FALSE;",
            OptimizerConfig::all()
        ),
        Err(SchemaError::ColumnNotFound(_))
    ));
}

#[test]
fn optimizer_is_deterministic_and_explain_verbose_reports_rewrites() {
    let mut engine = seeded_engine();
    let sql = "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id \
               WHERE o.amount >= 40 AND o.amount >= 40 ORDER BY o.id";
    let first = engine
        .execute_sql_with_optimizer_config(sql, OptimizerConfig::all())
        .unwrap();
    for _ in 0..3 {
        let again = engine
            .execute_sql_with_optimizer_config(sql, OptimizerConfig::all())
            .unwrap();
        assert_eq!(first, again);
    }

    let empty_explain = engine
        .execute_sql("EXPLAIN SELECT id FROM users WHERE FALSE;")
        .unwrap();
    assert_eq!(
        rows(&empty_explain[0]),
        &vec![vec![Value::Text("EmptyResult".to_string())]]
    );

    let verbose = engine
        .execute_sql(&format!("EXPLAIN VERBOSE {sql};"))
        .unwrap();
    match &verbose[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0], ("plan".to_string(), ColumnType::Text));
            assert_eq!(
                columns[1],
                ("optimization".to_string(), ColumnType::Text)
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Text("IndexJoinScan".to_string()));
            let Value::Text(summary) = &rows[0][1] else {
                panic!("expected text optimization summary");
            };
            assert!(summary.contains("predicate_simplification"), "{summary}");
            assert!(summary.contains("predicate_pushdown"), "{summary}");
            assert!(summary.contains("projection_pruning"), "{summary}");
            assert!(summary.contains("pushed=1"), "{summary}");
            assert!(summary.contains("join_order="), "{summary}");
            assert!(summary.contains("columns="), "{summary}");
        }
        other => panic!("unexpected explain result: {other:?}"),
    }
    let verbose_again = engine
        .execute_sql(&format!("EXPLAIN VERBOSE {sql};"))
        .unwrap();
    assert_eq!(verbose, verbose_again);

    let dml_verbose = engine
        .execute_sql("EXPLAIN VERBOSE UPDATE users SET score = 5 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&dml_verbose[0]),
        &vec![vec![
            Value::Text("Update".to_string()),
            Value::Text("not-applicable".to_string()),
        ]]
    );
    // EXPLAIN VERBOSE DML still does not execute.
    assert_eq!(
        rows(&run(
            &mut engine,
            "SELECT score FROM users WHERE id = 1",
            true
        )),
        &vec![vec![Value::Int(90)]]
    );
}

#[test]
fn optimizer_report_and_config_types_are_public_and_stable() {
    let report = OptimizationReport::default();
    assert_eq!(report.summary(), "rules=; pushed=0; residual=0");
    let config = OptimizerConfig::disabled();
    assert!(!config.predicate_simplification);
    assert!(!config.predicate_pushdown);
    assert!(!config.projection_pruning);
    assert!(!config.join_reordering);
    assert_eq!(OptimizerConfig::default(), OptimizerConfig::all());
}
