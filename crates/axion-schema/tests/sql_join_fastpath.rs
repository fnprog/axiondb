use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, RowFilter, ScanPlan, SchemaError, TableEngine, Value};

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

fn setup() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(6120, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_join_fastpath").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY, grp INT, name TEXT);
             CREATE INDEX idx_p_grp ON p (grp);
             CREATE TABLE c (
                id INT PRIMARY KEY,
                parent_id INT,
                val INT,
                tag TEXT
             );
             CREATE INDEX idx_c_parent ON c (parent_id);
             INSERT INTO p VALUES
                (1, 10, 'alpha'),
                (2, 10, 'beta'),
                (3, 20, 'gamma'),
                (4, NULL, 'delta'),
                (5, 10, 'epsilon');
             INSERT INTO c VALUES
                (10, 1, 5, 'x'),
                (11, 1, 7, 'y'),
                (12, 2, 3, 'z'),
                (13, 2, 3, 'w'),
                (14, 2, 30, 'x'),
                (15, NULL, 9, 'n'),
                (16, 3, 4, NULL),
                (17, 1, NULL, 'q'),
                (18, 5, 10, 'k');",
        )
        .unwrap();
    engine
}

#[test]
fn join_fastpath_projection_items_expressions_order_and_limits() {
    let mut engine = setup();

    let projected = engine
        .execute_sql(
            "SELECT p.id AS pid, c.id AS cid, c.val + 1 AS next_val, UPPER(c.tag) AS utag
             FROM p INNER JOIN c ON c.parent_id = p.id
             WHERE p.id = 1
             ORDER BY c.id DESC
             LIMIT 2 OFFSET 1;",
        )
        .unwrap();
    assert_eq!(plan(&projected[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&projected[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Int(11),
                Value::Int(8),
                Value::Text("Y".into())
            ],
            vec![
                Value::Int(1),
                Value::Int(10),
                Value::Int(6),
                Value::Text("X".into())
            ],
        ]
    );

    // ORDER BY alias and ordinal, with duplicate right matches and DISTINCT.
    let by_alias = engine
        .execute_sql(
            "SELECT p.id AS pid, c.id AS cid, c.val * 2 - 1 AS v2
             FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 AND c.val IS NOT NULL
             ORDER BY v2 DESC, cid ASC
             LIMIT 2;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_alias[0]),
        &vec![
            vec![Value::Int(1), Value::Int(11), Value::Int(13)],
            vec![Value::Int(1), Value::Int(10), Value::Int(9)],
        ]
    );

    let by_ordinal = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 2 ORDER BY 2 DESC;",
        )
        .unwrap();
    assert_eq!(
        rows(&by_ordinal[0]),
        &vec![
            vec![Value::Int(2), Value::Int(14)],
            vec![Value::Int(2), Value::Int(13)],
            vec![Value::Int(2), Value::Int(12)],
        ]
    );

    let distinct = engine
        .execute_sql(
            "SELECT DISTINCT c.val FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 2 ORDER BY c.val;",
        )
        .unwrap();
    assert_eq!(
        rows(&distinct[0]),
        &vec![vec![Value::Int(3)], vec![Value::Int(30)]]
    );

    // ORDER BY source expression not present in the projection.
    let expr_order = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 AND c.val IS NOT NULL
             ORDER BY c.val + 1 DESC, c.id ASC;",
        )
        .unwrap();
    assert_eq!(
        rows(&expr_order[0]),
        &vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(1), Value::Int(10)],
        ]
    );
}

#[test]
fn join_fastpath_filters_multi_base_rows_and_limit_after_sort() {
    let mut engine = setup();

    let grp_filter = engine
        .execute_sql(
            "SELECT p.id, p.grp, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.grp = 10 ORDER BY p.id, c.id;",
        )
        .unwrap();
    assert_eq!(plan(&grp_filter[0]), ScanPlan::IndexJoinScan);
    assert_eq!(
        rows(&grp_filter[0]),
        &vec![
            vec![Value::Int(1), Value::Int(10), Value::Int(10)],
            vec![Value::Int(1), Value::Int(10), Value::Int(11)],
            vec![Value::Int(1), Value::Int(10), Value::Int(17)],
            vec![Value::Int(2), Value::Int(10), Value::Int(12)],
            vec![Value::Int(2), Value::Int(10), Value::Int(13)],
            vec![Value::Int(2), Value::Int(10), Value::Int(14)],
            vec![Value::Int(5), Value::Int(10), Value::Int(18)],
        ]
    );

    let filtered = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.grp = 10 AND c.id > 11 AND c.tag IN ('x', 'z')
             ORDER BY c.id DESC LIMIT 2;",
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(2), Value::Int(14)],
            vec![Value::Int(2), Value::Int(12)],
        ]
    );

    // Base row with no children returns an empty result.
    let none = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 4 ORDER BY c.id;",
        )
        .unwrap();
    assert!(rows(&none[0]).is_empty());

    // Right-side NULL key rows never match.
    let null_key = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 2 AND c.parent_id IS NULL;",
        )
        .unwrap();
    assert!(rows(&null_key[0]).is_empty());
}

#[test]
fn join_fastpath_fallbacks_rls_and_validation_errors() {
    let mut engine = setup();

    // Left join keeps unmatched left rows through the generic path.
    let left = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p LEFT JOIN c ON c.parent_id = p.id
             WHERE p.id = 4;",
        )
        .unwrap();
    assert_eq!(rows(&left[0]), &vec![vec![Value::Int(4), Value::Null]]);

    // Multiple ON key pairs fall back to the generic join plan.
    let multi_key = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c
             ON c.parent_id = p.id AND c.val = p.grp
             WHERE p.id = 5;",
        )
        .unwrap();
    assert_eq!(
        rows(&multi_key[0]),
        &vec![vec![Value::Int(5), Value::Int(18)]]
    );

    // CTE and view sources fall back to the generic path.
    let cte = engine
        .execute_sql(
            "WITH x AS (SELECT id, parent_id FROM c WHERE val >= 10)
             SELECT p.id, x.id FROM p JOIN x ON x.parent_id = p.id
             WHERE p.id = 2 ORDER BY x.id;",
        )
        .unwrap();
    assert_eq!(rows(&cte[0]), &vec![vec![Value::Int(2), Value::Int(14)]]);

    engine
        .execute_sql("CREATE VIEW c_big AS SELECT id, parent_id, val FROM c WHERE val >= 10;")
        .unwrap();
    let view = engine
        .execute_sql(
            "SELECT p.id, c_big.id FROM p JOIN c_big ON c_big.parent_id = p.id
             WHERE p.id = 2 ORDER BY c_big.id;",
        )
        .unwrap();
    assert_eq!(rows(&view[0]), &vec![vec![Value::Int(2), Value::Int(14)]]);

    // RLS filters on both sides are enforced on the lookup path.
    let filters = vec![
        RowFilter {
            table: "p".to_string(),
            column: "grp".to_string(),
            value: Value::Int(10),
        },
        RowFilter {
            table: "c".to_string(),
            column: "tag".to_string(),
            value: Value::Text("x".into()),
        },
    ];
    let rls = engine
        .execute_sql_with_row_filters(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 ORDER BY c.id;",
            &filters,
        )
        .unwrap();
    assert_eq!(rows(&rls[0]), &vec![vec![Value::Int(1), Value::Int(10)]]);

    let filtered_out = engine
        .execute_sql_with_row_filters(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 ORDER BY c.id;",
            &[RowFilter {
                table: "p".to_string(),
                column: "grp".to_string(),
                value: Value::Int(20),
            }],
        )
        .unwrap();
    assert!(rows(&filtered_out[0]).is_empty());

    let bad_column = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 AND c.missing = 1;",
        )
        .unwrap_err();
    assert!(matches!(bad_column, SchemaError::ColumnNotFound(_)));

    let bad_ordinal = engine
        .execute_sql(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1 ORDER BY 3;",
        )
        .unwrap_err();
    assert!(matches!(bad_ordinal, SchemaError::ParseError(_)));

    let bad_rls = engine
        .execute_sql_with_row_filters(
            "SELECT p.id, c.id FROM p JOIN c ON c.parent_id = p.id
             WHERE p.id = 1;",
            &[RowFilter {
                table: "c".to_string(),
                column: "missing_column".to_string(),
                value: Value::Int(1),
            }],
        )
        .unwrap_err();
    assert!(matches!(bad_rls, SchemaError::ColumnNotFound(_)));
}
