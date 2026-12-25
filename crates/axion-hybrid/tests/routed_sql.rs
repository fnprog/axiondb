use axion_hal::{FaultConfig, SimEnv};
use axion_hybrid::{
    HybridError, HybridTable, ReadConsistency, ReadPath, RouteReason, SqlPlan,
};
use axion_schema::{QueryResult, RowFilter, SchemaError, Value};

fn sim_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn rows(result: &QueryResult) -> (Vec<(String, axion_schema::ColumnType)>, Vec<Vec<Value>>) {
    match result {
        QueryResult::Rows { columns, rows, .. } => (columns.clone(), rows.clone()),
        QueryResult::Command { tag } => panic!("expected rows, got {tag}"),
    }
}

#[test]
fn execute_sql_routed_switches_tables_and_records_paths() {
    let env = sim_env(42);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT);\n\
             CREATE TABLE other (id INT PRIMARY KEY, note TEXT);",
        )
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO items VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30);\n\
             INSERT INTO other VALUES (1, 'a'), (2, 'b');",
        )
        .unwrap();

    // Missing projection: normal SQL routes to Row with the missing reason.
    let before = hybrid
        .execute_sql_routed(
            "SELECT id, val FROM items WHERE val >= 20 ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(before.path, ReadPath::Row);
    assert_eq!(before.reason, RouteReason::ProjectionMissing);
    assert_eq!(rows(&before.results[0]).1, vec![
        vec![Value::Int(2), Value::Int(20)],
        vec![Value::Int(3), Value::Int(30)],
    ]);

    hybrid.refresh().unwrap();
    let warm = hybrid
        .execute_sql_routed(
            "SELECT id, val FROM items WHERE val >= 20 ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(warm.path, ReadPath::Columnar);
    assert_eq!(warm.reason, RouteReason::ProjectionFresh);
    assert_eq!(rows(&warm.results[0]).1, rows(&before.results[0]).1);

    // Switching active table to one without a projection falls back to Row,
    // then refreshing that table serves it warm too.
    let other_missing = hybrid
        .execute_sql_routed(
            "SELECT id, note FROM other ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(other_missing.path, ReadPath::Row);
    assert_eq!(other_missing.reason, RouteReason::ProjectionMissing);
    hybrid.refresh().unwrap();
    let other_warm = hybrid
        .execute_sql_routed(
            "SELECT id, note FROM other ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(other_warm.path, ReadPath::Columnar);
    assert_eq!(
        rows(&other_warm.results[0]).1,
        vec![
            vec![Value::Int(1), Value::Text("a".into())],
            vec![Value::Int(2), Value::Text("b".into())],
        ]
    );

    // Switching back reloads the saved warm manifest for `items`.
    let items_again = hybrid
        .execute_sql_routed(
            "SELECT id FROM items WHERE id = 3;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(items_again.path, ReadPath::Columnar);
    assert_eq!(rows(&items_again.results[0]).1, vec![vec![Value::Int(3)]]);
}

#[test]
fn execute_sql_routed_honors_ineligible_fallback_transactions_rows_and_errors() {
    let env = sim_env(7);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO items VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30);")
        .unwrap();
    hybrid.refresh().unwrap();

    let sql = "SELECT id, val FROM items ORDER BY id;";
    let row_oracle = {
        let result = hybrid
            .execute_sql_routed(sql, &[], ReadConsistency::Row)
            .unwrap();
        assert_eq!(result.path, ReadPath::Row);
        assert_eq!(result.reason, RouteReason::ForcedRow);
        rows(&result.results[0]).1
    };
    for (consistency, path) in [
        (ReadConsistency::Auto, ReadPath::Columnar),
        (ReadConsistency::Columnar, ReadPath::Columnar),
    ] {
        let routed = hybrid
            .execute_sql_routed(sql, &[], consistency)
            .unwrap();
        assert_eq!(routed.path, path);
        assert_eq!(rows(&routed.results[0]).1, row_oracle);
    }

    // Expressions are now pushed down (arithmetic projection + routing metadata).
    let pushed = hybrid
        .execute_sql_routed(
            "SELECT id, val + 1 FROM items ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(pushed.path, ReadPath::Columnar);
    assert_eq!(rows(&pushed.results[0]).1[0][1], Value::Int(11));

    // Planner-ineligible single SELECT (table alias) falls back to the row engine.
    let ineligible = hybrid
        .execute_sql_routed(
            "SELECT id, val + 1 FROM items AS it ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(ineligible.path, ReadPath::Row);
    assert_eq!(ineligible.reason, RouteReason::SqlIneligible);
    assert!(ineligible.fallback_reason.is_some());
    assert!(matches!(
        hybrid
            .execute_sql_routed(
                "SELECT id, val + 1 FROM items AS it ORDER BY id;",
                &[],
                ReadConsistency::Columnar,
            )
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
    assert!(matches!(
        hybrid.plan_sql("SELECT id, val + 1 FROM items AS it ORDER BY id;").unwrap(),
        SqlPlan::RowFallback { .. }
    ));

    // Multi-statement and command SQL execute on the row engine and record Row.
    let multi = hybrid
        .execute_sql_routed(
            "SELECT id FROM items ORDER BY id; SELECT id FROM items ORDER BY id DESC;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(multi.path, ReadPath::Row);
    assert_eq!(multi.reason, RouteReason::SqlIneligible);
    assert_eq!(multi.results.len(), 2);
    let command = hybrid
        .execute_sql_routed(
            "UPDATE items SET val = 21 WHERE id = 2;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(command.path, ReadPath::Row);
    assert!(matches!(command.results[0], QueryResult::Command { .. }));

    // Active transaction forces Row and sees uncommitted writes; strict rejects.
    hybrid.execute_sql("BEGIN").unwrap();
    hybrid
        .execute_sql("INSERT INTO items VALUES (4, 2, 40);")
        .unwrap();
    let txn = hybrid
        .execute_sql_routed(sql, &[], ReadConsistency::Auto)
        .unwrap();
    assert_eq!(txn.path, ReadPath::Row);
    assert_eq!(txn.reason, RouteReason::TransactionActive);
    assert_eq!(rows(&txn.results[0]).1.len(), 4);
    assert!(matches!(
        hybrid
            .execute_sql_routed(sql, &[], ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::TransactionActive
    ));
    hybrid.execute_sql("ROLLBACK").unwrap();

    // Row filters force row execution and strict modes reject them.
    let filter = vec![RowFilter {
        table: "items".into(),
        column: "grp".into(),
        value: Value::Int(2),
    }];
    let filtered = hybrid
        .execute_sql_routed(sql, &filter, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(filtered.path, ReadPath::Row);
    assert_eq!(filtered.reason, RouteReason::RowFilters);
    assert_eq!(
        rows(&filtered.results[0]).1,
        vec![vec![Value::Int(3), Value::Int(30)]]
    );
    assert!(matches!(
        hybrid
            .execute_sql_routed(sql, &filter, ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));

    // Normal SQL errors keep the row engine's SchemaError variants.
    assert!(matches!(
        hybrid
            .execute_sql_routed("SELECT id FROM missing;", &[], ReadConsistency::Auto)
            .unwrap_err(),
        HybridError::Schema(SchemaError::TableNotFound(_))
    ));
    assert!(matches!(
        hybrid
            .execute_sql_routed("SELECT nope FROM items;", &[], ReadConsistency::Auto)
            .unwrap_err(),
        HybridError::Schema(SchemaError::ParseError(_))
            | HybridError::Schema(SchemaError::ColumnNotFound(_))
    ));
}

#[cfg(feature = "lakehouse")]
#[test]
fn execute_sql_routed_covers_cold_tier_and_cross_tier_parity() {
    use axion_hybrid::AnalyticalQuery;

    let env = sim_env(901);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, note TEXT);")
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO items VALUES (1, 0, 10, 'a'), (2, 1, 20, NULL), (3, 1, 30, 'c'), (4, 2, 5, 'd');",
        )
        .unwrap();
    hybrid.refresh().unwrap();
    hybrid.refresh_cold().unwrap();

    let queries = [
        "SELECT * FROM items ORDER BY id;",
        "SELECT id, note FROM items WHERE val >= 20 OR note IS NULL ORDER BY id DESC;",
        "SELECT DISTINCT grp FROM items ORDER BY grp;",
        "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM items GROUP BY grp HAVING SUM(val) >= 20 ORDER BY grp;",
        "SELECT id, val FROM items WHERE id >= 2 ORDER BY val DESC, id ASC LIMIT 2 OFFSET 1;",
        "SELECT id, val + 1 AS bumped FROM items ORDER BY id;",
    ];
    for sql in queries {
        let row = hybrid
            .execute_sql_routed(sql, &[], ReadConsistency::Row)
            .unwrap();
        assert_eq!(row.path, ReadPath::Row);
        for consistency in [
            ReadConsistency::Auto,
            ReadConsistency::Columnar,
            ReadConsistency::Cold,
        ] {
            let routed = hybrid.execute_sql_routed(sql, &[], consistency).unwrap();
            assert_eq!(
                rows(&routed.results[0]),
                rows(&row.results[0]),
                "sql={sql} consistency={consistency:?}"
            );
            match consistency {
                ReadConsistency::Auto | ReadConsistency::Columnar => {
                    assert_eq!(routed.path, ReadPath::Columnar, "sql={sql}");
                }
                ReadConsistency::Cold => {
                    assert_eq!(routed.path, ReadPath::Cold, "sql={sql}");
                    assert_eq!(routed.reason, RouteReason::ColdFresh);
                }
                ReadConsistency::Row => {}
            }
        }
    }
    assert!(hybrid
        .verify_query_oracle(&AnalyticalQuery::all())
        .unwrap());
    assert!(matches!(
        hybrid
            .execute_sql_routed(
                "SELECT id, val + 1 FROM items AS it ORDER BY id;",
                &[],
                ReadConsistency::Cold,
            )
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
    assert!(matches!(
        hybrid
            .execute_sql_routed("UPDATE items SET val = 1;", &[], ReadConsistency::Cold)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
}

#[test]
fn collated_tables_route_to_row_sql_with_correct_semantics_and_materialize() {
    let env = sim_env(99);
    let mut hybrid = HybridTable::open(env, "db", "items").unwrap();
    hybrid
        .execute_sql(
            "CREATE TABLE items (
                id INT PRIMARY KEY,
                name TEXT COLLATE NOCASE
            );",
        )
        .unwrap();
    hybrid
        .execute_sql(
            "INSERT INTO items VALUES
                (1, 'Beta'), (2, 'alpha'), (3, 'ALPHA'), (4, 'Gamma');",
        )
        .unwrap();
    hybrid.refresh().unwrap();

    let sql = "SELECT id FROM items WHERE name = 'ALPHA' ORDER BY id;";
    match hybrid.plan_sql(sql).unwrap() {
        SqlPlan::RowFallback { reason } => {
            assert!(reason.contains("collation"), "{reason}");
        }
        other => panic!("expected row fallback, got {other:?}"),
    }
    assert!(matches!(
        hybrid
            .execute_sql_routed(sql, &[], ReadConsistency::Columnar)
            .unwrap_err(),
        HybridError::Unsupported(_)
    ));
    let row_oracle = {
        let result = hybrid
            .execute_sql_routed(sql, &[], ReadConsistency::Row)
            .unwrap();
        assert_eq!(result.path, ReadPath::Row);
        rows(&result.results[0]).1
    };
    assert_eq!(row_oracle, vec![vec![Value::Int(2)], vec![Value::Int(3)]]);
    let routed = hybrid
        .execute_sql_routed(sql, &[], ReadConsistency::Auto)
        .unwrap();
    assert_eq!(routed.path, ReadPath::Row);
    assert_eq!(routed.reason, RouteReason::SqlIneligible);
    assert_eq!(rows(&routed.results[0]).1, row_oracle);
    let ordered = hybrid
        .execute_sql_routed(
            "SELECT id, name FROM items ORDER BY name, id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(
        rows(&ordered.results[0]).1,
        vec![
            vec![Value::Int(2), Value::Text("alpha".into())],
            vec![Value::Int(3), Value::Text("ALPHA".into())],
            vec![Value::Int(1), Value::Text("Beta".into())],
            vec![Value::Int(4), Value::Text("Gamma".into())],
        ]
    );
    hybrid.refresh().unwrap();
    assert!(hybrid.verify_projection().unwrap().matches);
}
