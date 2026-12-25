use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{OptimizerConfig, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let result = engine
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&result[0]).clone()
}

fn assert_optimizer_equivalent(engine: &mut TableEngine<SimEnv>, sql: &str) {
    let optimized = engine
        .execute_sql_with_optimizer_config(sql, OptimizerConfig::all())
        .unwrap_or_else(|e| panic!("optimized {sql}: {e:?}"));
    let disabled = engine
        .execute_sql_with_optimizer_config(sql, OptimizerConfig::disabled())
        .unwrap_or_else(|e| panic!("disabled {sql}: {e:?}"));
    assert_eq!(optimized, disabled, "optimizer mismatch: {sql}");
}

fn seeded_distinct(seed: u64, name: &str) -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(seed, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, name).unwrap();
    engine
        .execute_sql(
            "CREATE TABLE depts (dept TEXT PRIMARY KEY);
             CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, item TEXT, qty INT, note TEXT);
             INSERT INTO depts VALUES ('a'), ('b'), ('c');
             INSERT INTO sales VALUES
                (1, 'a', 'x', 1, 'A'),
                (2, 'a', 'x', 2, 'a'),
                (3, 'a', 'y', 3, 'B'),
                (4, 'b', 'x', 4, NULL),
                (5, 'b', NULL, 5, 'b'),
                (6, 'b', NULL, 6, 'b');",
        )
        .unwrap();
    engine
}

#[test]
fn count_distinct_global_grouped_having_order_join_cte() {
    let mut engine = seeded_distinct(9501, "sql_distinct_basic");
    assert_eq!(
        query(
            &mut engine,
            "SELECT COUNT(*) AS n,
                    COUNT(DISTINCT item) AS di,
                    COUNT(DISTINCT note) AS dn,
                    COUNT(DISTINCT note COLLATE NOCASE) AS dnc,
                    COUNT(DISTINCT CASE WHEN qty > 2 THEN item ELSE note END) AS dc,
                    COUNT(DISTINCT item) + 1 AS expr
             FROM sales;",
        ),
        vec![vec![
            Value::Int(6),
            Value::Int(2),
            Value::Int(4),
            Value::Int(2),
            Value::Int(4),
            Value::Int(3),
        ]]
    );

    // Multi-argument distinct treats a row with any NULL argument as skipped.
    assert_eq!(
        query(
            &mut engine,
            "SELECT dept,
                    COUNT(DISTINCT item) AS di,
                    COUNT(DISTINCT item, qty) AS pair_count,
                    COUNT(DISTINCT note COLLATE NOCASE) AS dc
             FROM sales GROUP BY dept ORDER BY dept;",
        ),
        vec![
            vec![Value::Text("a".into()), Value::Int(2), Value::Int(3), Value::Int(2)],
            vec![Value::Text("b".into()), Value::Int(1), Value::Int(1), Value::Int(1)],
        ]
    );

    assert_eq!(
        query(
            &mut engine,
            "SELECT dept FROM sales GROUP BY dept
             HAVING COUNT(DISTINCT item) = 1 ORDER BY dept;",
        ),
        vec![vec![Value::Text("b".into())]]
    );

    assert_eq!(
        query(
            &mut engine,
            "SELECT dept FROM sales GROUP BY dept
             ORDER BY COUNT(DISTINCT item) DESC, dept;",
        ),
        vec![vec![Value::Text("a".into())], vec![Value::Text("b".into())]]
    );

    assert_eq!(
        query(
            &mut engine,
            "SELECT d.dept, COUNT(DISTINCT s.item) AS n
             FROM depts d LEFT JOIN sales s ON s.dept = d.dept
             GROUP BY d.dept ORDER BY d.dept;",
        ),
        vec![
            vec![Value::Text("a".into()), Value::Int(2)],
            vec![Value::Text("b".into()), Value::Int(1)],
            vec![Value::Text("c".into()), Value::Int(0)],
        ]
    );

    assert_eq!(
        query(
            &mut engine,
            "WITH f AS (SELECT * FROM sales WHERE qty > 1)
             SELECT COUNT(DISTINCT item) AS di, COUNT(DISTINCT item, qty) AS pair_count
             FROM f;",
        ),
        vec![vec![Value::Int(2), Value::Int(3)]]
    );

    assert_eq!(
        query(
            &mut engine,
            "SELECT COUNT(DISTINCT item) AS n FROM sales WHERE qty < 0;",
        ),
        vec![vec![Value::Int(0)]]
    );

    for sql in [
        "SELECT COUNT(*) AS n, COUNT(item) AS c FROM sales;",
        "SELECT COUNT(DISTINCT item) AS di FROM sales;",
        "SELECT COUNT(DISTINCT item) + 1 AS x FROM sales;",
        "SELECT dept, COUNT(DISTINCT item, qty) AS x FROM sales GROUP BY dept ORDER BY dept;",
        "SELECT dept, COUNT(DISTINCT CASE WHEN qty > 2 THEN item ELSE note END) AS x FROM sales GROUP BY dept ORDER BY dept;",
        "SELECT d.dept, COUNT(DISTINCT s.item) AS n FROM depts d LEFT JOIN sales s ON s.dept = d.dept GROUP BY d.dept ORDER BY d.dept;",
        "SELECT COUNT(DISTINCT item) AS di FROM sales WHERE qty < 0;",
    ] {
        assert_optimizer_equivalent(&mut engine, sql);
    }

    assert!(matches!(
        engine.execute_sql("SELECT SUM(DISTINCT qty) FROM sales;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT COUNT(DISTINCT item) OVER () FROM sales;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT COUNT(DISTINCT COUNT(*)) FROM sales;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT COUNT(DISTINCT (SELECT 1)) FROM sales;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT dept FROM sales WHERE COUNT(DISTINCT item) > 0;"),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn collate_nocase_comparisons_order_group_distinct_and_ddl_fail_closed() {
    let mut env = SimEnv::new(9502, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_collate").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE c (id INT PRIMARY KEY, name TEXT);
             INSERT INTO c VALUES
                (1, 'b'), (2, 'A'), (3, 'a'), (4, NULL),
                (5, 'B'), (6, 'Ab'), (7, 'ab');",
        )
        .unwrap();

    assert_eq!(
        query(&mut engine, "SELECT id FROM c WHERE name = 'a' COLLATE NOCASE ORDER BY id;"),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM c WHERE name COLLATE NOCASE = 'a' ORDER BY id;"),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE name COLLATE NOCASE IN ('A', 'B') ORDER BY id;",
        ),
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(5)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE name COLLATE NOCASE BETWEEN 'a' AND 'b' ORDER BY id;",
        ),
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(5)],
            vec![Value::Int(6)],
            vec![Value::Int(7)],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM c WHERE name COLLATE BINARY = 'A' ORDER BY id;"),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM c ORDER BY name COLLATE NOCASE, id;"),
        vec![
            vec![Value::Int(4)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(6)],
            vec![Value::Int(7)],
            vec![Value::Int(1)],
            vec![Value::Int(5)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c ORDER BY name COLLATE NOCASE DESC, id;",
        ),
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(5)],
            vec![Value::Int(6)],
            vec![Value::Int(7)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT DISTINCT name COLLATE NOCASE AS n FROM c ORDER BY n;",
        ),
        vec![
            vec![Value::Null],
            vec![Value::Text("A".into())],
            vec![Value::Text("Ab".into())],
            vec![Value::Text("b".into())],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT name COLLATE NOCASE AS n, COUNT(*) AS cnt
             FROM c GROUP BY name COLLATE NOCASE ORDER BY n;",
        ),
        vec![
            vec![Value::Null, Value::Int(1)],
            vec![Value::Text("A".into()), Value::Int(2)],
            vec![Value::Text("Ab".into()), Value::Int(2)],
            vec![Value::Text("b".into()), Value::Int(2)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT name, COUNT(*) AS cnt
             FROM c GROUP BY name COLLATE NOCASE
             ORDER BY name COLLATE NOCASE;",
        ),
        vec![
            vec![Value::Null, Value::Int(1)],
            vec![Value::Text("A".into()), Value::Int(2)],
            vec![Value::Text("Ab".into()), Value::Int(2)],
            vec![Value::Text("b".into()), Value::Int(2)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT COUNT(DISTINCT name COLLATE NOCASE) AS n FROM c;",
        ),
        vec![vec![Value::Int(3)]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT name COLLATE NOCASE AS n, COUNT(*) AS cnt
             FROM c GROUP BY name COLLATE NOCASE
             HAVING COUNT(*) > 1 ORDER BY n;",
        ),
        vec![
            vec![Value::Text("A".into()), Value::Int(2)],
            vec![Value::Text("Ab".into()), Value::Int(2)],
            vec![Value::Text("b".into()), Value::Int(2)],
        ]
    );

    for sql in [
        "SELECT id FROM c WHERE name = 'a' COLLATE NOCASE ORDER BY id;",
        "SELECT id FROM c ORDER BY name COLLATE NOCASE, id;",
        "SELECT DISTINCT name COLLATE NOCASE AS n FROM c ORDER BY n;",
        "SELECT name COLLATE NOCASE AS n, COUNT(*) AS cnt FROM c GROUP BY name COLLATE NOCASE ORDER BY n;",
        "SELECT COUNT(DISTINCT name COLLATE NOCASE) AS n FROM c;",
    ] {
        assert_optimizer_equivalent(&mut engine, sql);
    }

    // Collated predicates work in UPDATE/DELETE too, and rollback preserves.
    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql("UPDATE c SET name = 'Z' WHERE name COLLATE NOCASE = 'a';")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id FROM c WHERE name = 'Z' ORDER BY id;"),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    engine.execute_sql("ROLLBACK;").unwrap();
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM c WHERE name = 'Z';"),
        vec![vec![Value::Int(0)]]
    );
    engine
        .execute_sql("DELETE FROM c WHERE name COLLATE NOCASE = 'ab';")
        .unwrap();
    assert_eq!(
        query(&mut engine, "SELECT id FROM c ORDER BY id;"),
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)],
            vec![Value::Int(5)],
        ]
    );

    // Column/index DDL collation is persisted, while unknown/locale collations fail closed.
    engine
        .execute_sql(
            "CREATE TABLE ddl_ok (id INT PRIMARY KEY, name TEXT COLLATE NOCASE);
             CREATE INDEX idx_ddl_ok_name ON ddl_ok (name COLLATE NOCASE);",
        )
        .unwrap();
    assert_eq!(
        engine.get_table("ddl_ok").unwrap().columns[1].collation,
        axion_schema::TextCollation::NoCase
    );
    assert!(matches!(
        engine.execute_sql("SELECT name COLLATE FOO FROM c;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("CREATE TABLE bad (name TEXT COLLATE en_US);"),
        Err(SchemaError::ParseError(_))
    ));

    // Persisted rows reopen and collate queries work.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_collate").unwrap();
    assert_eq!(
        query(
            &mut reopened,
            "SELECT id FROM c WHERE name COLLATE NOCASE = 'a' ORDER BY id;",
        ),
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
}
