use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    ChangeOp, ColumnType, QueryResult, SchemaError, ScanPlan, TableEngine, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn setup() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(7711, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_hotpath").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, amount INT, note TEXT);
             CREATE INDEX idx_items_grp ON items (grp);",
        )
        .unwrap();
    let mut sql = String::from("INSERT INTO items VALUES ");
    for i in 0..30 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({i}, {}, {}, 'note-{i}')", i % 3, i * 10));
    }
    sql.push(';');
    engine.execute_sql(&sql).unwrap();
    engine
}

#[test]
fn grouped_and_count_hot_paths_preserve_results_and_plans() {
    let mut engine = setup();

    let grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount)
             FROM items WHERE grp = 2 GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    match &grouped[0] {
        QueryResult::Rows {
            columns,
            rows,
            plan,
        } => {
            assert_eq!(*plan, ScanPlan::FullTableScan);
            assert_eq!(
                columns,
                &vec![
                    ("grp".to_string(), ColumnType::Int),
                    ("count".to_string(), ColumnType::Int),
                    ("sum".to_string(), ColumnType::Int),
                    ("min".to_string(), ColumnType::Int),
                    ("max".to_string(), ColumnType::Int),
                    ("avg".to_string(), ColumnType::Float),
                ]
            );
            // grp 2 rows: amount = 20, 50, 80, 110, 140, 170, 200, 230, 260, 290
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Int(2));
            assert_eq!(rows[0][1], Value::Int(10));
            assert_eq!(rows[0][2], Value::Int(1550));
            assert_eq!(rows[0][3], Value::Int(20));
            assert_eq!(rows[0][4], Value::Int(290));
            assert_eq!(rows[0][5], Value::Float(155.0));
        }
        other => panic!("expected rows, got {other:?}"),
    }

    let having = engine
        .execute_sql(
            "SELECT grp, COUNT(*) AS n FROM items GROUP BY grp
             HAVING COUNT(*) > 5 ORDER BY n DESC, grp ASC LIMIT 2 OFFSET 0;",
        )
        .unwrap();
    assert_eq!(
        rows(&having[0]),
        &vec![
            vec![Value::Int(0), Value::Int(10)],
            vec![Value::Int(1), Value::Int(10)],
        ]
    );

    // Single-key grouping with expression keys still follows the general path.
    let expr_group = engine
        .execute_sql(
            "SELECT amount + 1 AS a, COUNT(*) FROM items WHERE id < 3
             GROUP BY amount + 1 ORDER BY a;",
        )
        .unwrap();
    assert_eq!(
        rows(&expr_group[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(11), Value::Int(1)],
            vec![Value::Int(21), Value::Int(1)],
        ]
    );

    // Qualified predicates route through the joined evaluator.
    let qualified = engine
        .execute_sql(
            "SELECT items.grp, COUNT(*) FROM items
             WHERE items.grp = 2 GROUP BY items.grp;",
        )
        .unwrap();
    assert_eq!(
        rows(&qualified[0]),
        &vec![vec![Value::Int(2), Value::Int(10)]]
    );

    // COUNT(*) without a WHERE uses exact table row count.
    let all = engine.execute_sql("SELECT COUNT(*) FROM items;").unwrap();
    match &all[0] {
        QueryResult::Rows {
            columns,
            rows,
            plan,
        } => {
            assert_eq!(*plan, ScanPlan::FullTableScan);
            assert_eq!(
                columns,
                &vec![("count".to_string(), ColumnType::Int)]
            );
            assert_eq!(rows, &vec![vec![Value::Int(30)]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    let aliased = engine
        .execute_sql("SELECT DISTINCT COUNT(*) AS total FROM items LIMIT 1 OFFSET 0;")
        .unwrap();
    assert_eq!(
        rows(&aliased[0]),
        &vec![vec![Value::Int(30)]]
    );
    let empty_limit = engine
        .execute_sql("SELECT COUNT(*) FROM items LIMIT 0;")
        .unwrap();
    assert!(rows(&empty_limit[0]).is_empty());
    let offset_one = engine
        .execute_sql("SELECT COUNT(*) FROM items OFFSET 1;")
        .unwrap();
    assert!(rows(&offset_one[0]).is_empty());

    let filtered = engine
        .execute_sql("SELECT COUNT(*) FROM items WHERE grp = 2;")
        .unwrap();
    assert_eq!(rows(&filtered[0]), &vec![vec![Value::Int(10)]]);

    let impossible = engine
        .execute_sql("SELECT COUNT(*) FROM items WHERE false;")
        .unwrap();
    match &impossible[0] {
        QueryResult::Rows { rows, plan, .. } => {
            assert_eq!(*plan, ScanPlan::EmptyResult);
            assert_eq!(rows, &vec![vec![Value::Int(0)]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn source_resolution_errors_and_view_queries_are_unchanged() {
    let mut engine = setup();
    engine
        .execute_sql(
            "CREATE VIEW active_items AS SELECT id, grp, amount FROM items WHERE grp = 1;
             CREATE MATERIALIZED VIEW item_totals AS
                SELECT grp, COUNT(*) AS n FROM items GROUP BY grp;",
        )
        .unwrap();

    assert_eq!(
        engine.get_table("item_totals").unwrap_err(),
        SchemaError::ParseError(
            "\"item_totals\" is a materialized view, not a table; use DROP/REFRESH MATERIALIZED VIEW or query it with SELECT".to_string()
        )
    );
    assert_eq!(
        engine.execute_sql("SELECT * FROM missing_table;").unwrap_err(),
        SchemaError::TableNotFound("missing_table".to_string())
    );

    let view = engine
        .execute_sql("SELECT COUNT(*) FROM active_items;")
        .unwrap();
    assert_eq!(rows(&view[0]), &vec![vec![Value::Int(10)]]);

    let mv = engine
        .execute_sql("SELECT grp, n FROM item_totals ORDER BY grp;")
        .unwrap();
    assert_eq!(
        rows(&mv[0]),
        &vec![
            vec![Value::Int(0), Value::Int(10)],
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(10)],
        ]
    );

    let mv_valid_time = engine
        .execute_sql("SELECT * FROM item_totals FOR VALID_TIME ALL;")
        .unwrap_err();
    assert_eq!(
        mv_valid_time,
        SchemaError::ParseError(
            "AS OF and FOR VALID_TIME are only supported on base tables, not \"item_totals\"".to_string()
        )
    );
}

#[test]
fn insert_hot_path_preserves_history_cdc_constraints_and_transactions() {
    let mut env = SimEnv::new(7712, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_hotpath_insert").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (
                id INT PRIMARY KEY,
                grp INT NOT NULL CHECK (grp >= 0),
                payload TEXT,
                WITH SYSTEM_TIME
             );
             CREATE INDEX idx_t_grp ON t (grp);",
        )
        .unwrap();
    engine
        .execute_sql(
            "INSERT INTO t (id, grp, payload) VALUES
                (1, 0, 'a'), (2, 1, 'b'), (3, 0, NULL);",
        )
        .unwrap();

    let count = engine.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(3)]]);

    let batch = engine.changes_since(None, None, None).unwrap();
    assert_eq!(batch.events.len(), 3);
    assert_eq!(batch.events[2].seq, 3);
    assert_eq!(batch.events[2].op, ChangeOp::Insert);
    assert_eq!(
        batch.events[2].new_row,
        Some(vec![
            Value::Int(3),
            Value::Int(0),
            Value::Null,
        ])
    );
    assert_eq!(
        batch.events[2].new_values,
        BTreeMap::from([
            ("grp".to_string(), Value::Int(0)),
            ("id".to_string(), Value::Int(3)),
            ("payload".to_string(), Value::Null),
        ])
    );
    assert_eq!(
        engine.scan_table_as_of("t", 3).unwrap().len(),
        3
    );

    // Invalid rows fail atomically before touching history, CDC, or row counts.
    let before_seq = engine.current_history_seq().unwrap();
    let err = engine
        .execute_sql("INSERT INTO t VALUES (4, 1, 'd'), (5, -1, 'e');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    let err = engine
        .execute_sql("INSERT INTO t VALUES (4, 1, 'd'), (1, 1, 'dup');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    assert_eq!(engine.current_history_seq().unwrap(), before_seq);
    assert_eq!(engine.changes_since(None, None, None).unwrap().events.len(), 3);
    let count = engine.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(3)]]);

    // Rollback restores both rows and the rolled-back CDC tail.
    engine.execute_sql("BEGIN;").unwrap();
    engine
        .execute_sql("INSERT INTO t VALUES (10, 2, 'rolled-back');")
        .unwrap();
    engine.execute_sql("ROLLBACK;").unwrap();
    let count = engine.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(3)]]);
    assert_eq!(engine.changes_since(None, None, None).unwrap().events.len(), 3);

    // Upsert and update paths still maintain counts and CDC.
    engine
        .execute_sql("INSERT INTO t VALUES (1, 5, 'updated') ON CONFLICT (id) DO UPDATE SET grp = 5, payload = 'updated';")
        .unwrap();
    assert_eq!(
        engine.execute_sql("SELECT grp, payload FROM t WHERE id = 1;").unwrap()[0],
        QueryResult::Rows {
            columns: vec![
                ("grp".to_string(), ColumnType::Int),
                ("payload".to_string(), ColumnType::Text),
            ],
            rows: vec![vec![Value::Int(5), Value::Text("updated".into())]],
            plan: ScanPlan::PrimaryKeyLookup,
        }
    );
    let count = engine.execute_sql("SELECT COUNT(*) FROM t;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(3)]]);
}
