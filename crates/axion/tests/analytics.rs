#![cfg(feature = "analytics")]

use axion::{Axion, AxionError, Value};

#[test]
fn analytics_query_and_table_batch_are_gated_and_verified() {
    let mut db = Axion::open_memory_with_profile(17, "analytics").expect("analytics compiled");
    db.execute_sql(
        "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, qty INT NOT NULL)",
    )
    .unwrap();
    for (id, region, qty) in [(1, "east", 10), (2, "west", 20), (3, "east", 30)] {
        db.execute_sql(&format!(
            "INSERT INTO sales VALUES ({id}, '{region}', {qty})"
        ))
        .unwrap();
    }
    let result = db
        .analytics_query(
            "SELECT region, SUM(qty) AS total FROM sales GROUP BY region ORDER BY region",
        )
        .expect("analytics query");
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Text("east".into()), Value::Int(40)],
            vec![Value::Text("west".into()), Value::Int(20)],
        ]
    );
    assert_eq!(result.columns.len(), 2);
    assert!(!result.ipc_stream.is_empty());
    // Deterministic output across repeated queries.
    let again = db
        .analytics_query(
            "SELECT region, SUM(qty) AS total FROM sales GROUP BY region ORDER BY region",
        )
        .unwrap();
    assert_eq!(result.ipc_stream, again.ipc_stream);

    let projection = vec!["id".to_string(), "qty".to_string()];
    let table = db
        .analytics_table_batch("sales", Some(&projection))
        .expect("analytics table batch");
    assert_eq!(table.batch.num_rows, 3);
    assert_eq!(table.batch.schema.len(), 2);
    assert_eq!(table.batch.schema[0].0, "id");
    assert_eq!(table.batch.schema[1].0, "qty");
    assert!(!table.ipc_stream.is_empty());

    // Mutating SQL is rejected through the read-only analytics serving gate.
    let err = db.analytics_query("DELETE FROM sales").unwrap_err();
    assert!(matches!(err, AxionError::Analytics(_)), "{err:?}");
    // Profile capability gating applies as well.
    let mut embedded = Axion::open_memory_with_profile(17, "embedded").unwrap();
    let err = embedded.analytics_query("SELECT 1").unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "analytics"),
        "{err:?}"
    );
}

#[test]
fn analytics_read_only_gate_rejects_smuggling_and_preserves_strings() {
    let mut db = Axion::open_memory_with_profile(23, "analytics").expect("open analytics");
    db.execute_sql(
        "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT, qty INT)",
    )
    .unwrap();
    db.execute_sql("INSERT INTO notes VALUES (1, 'DELETE FROM notes; DROP TABLE notes', 5)")
        .unwrap();

    // Strings/comments containing forbidden words are not misread as statements.
    let ok = db
        .analytics_query("SELECT body FROM notes WHERE body <> 'x; DELETE FROM notes'")
        .expect("read-only string literal accepted");
    assert_eq!(ok.rows.len(), 1);
    match &ok.rows[0][0] {
        Value::Text(text) => assert!(text.contains("DELETE FROM notes")),
        other => panic!("unexpected value: {other:?}"),
    }

    let bad = [
        "SELECT * FROM notes; DELETE FROM notes",
        "DELETE FROM notes",
        "/* leading */ UPDATE notes SET qty = 0",
        "WITH x AS (DELETE FROM notes RETURNING *) SELECT * FROM x",
        "WITH x AS (SELECT 1) INSERT INTO notes VALUES (2, 'x', 1)",
        "EXPLAIN DELETE FROM notes",
        "SELECT * INTO notes_copy FROM notes",
        "SELECT * FROM notes -- comment\n; DROP TABLE notes",
        "SELECT 'unterminated",
        "SELECT /* unterminated",
        "WITH x AS (SELECT 1) REPLACE notes VALUES (2, 'x', 1)",
        "CALL something()",
    ];
    for sql in bad {
        let err = db.analytics_query(sql).unwrap_err();
        assert!(
            matches!(err, AxionError::Analytics(_)),
            "sql={sql} err={err:?}"
        );
    }
    // No smuggling mutation reached the table.
    let rows = db.query("SELECT id, qty FROM notes ORDER BY id").unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::Int(1), Value::Int(5)]]
    );
}


#[cfg(feature = "hybrid")]
#[test]
fn analytics_query_routes_hybrid_warm_and_reports_route_metadata() {
    let mut db = Axion::open_memory_with_profile(19, "analytics,hybrid").unwrap();
    db.execute_sql(
        "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, qty INT NOT NULL)",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO sales VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30)",
    )
    .unwrap();
    db.refresh_hybrid("sales").unwrap();

    let routed = db
        .analytics_query(
            "SELECT region, SUM(qty) AS total FROM sales GROUP BY region ORDER BY region",
        )
        .unwrap();
    assert_eq!(routed.route_path.as_deref(), Some("columnar"));
    assert_eq!(routed.route_reason.as_deref(), Some("projection_fresh"));
    assert!(routed.fallback_reason.is_none());
    assert_eq!(
        routed.rows,
        vec![
            vec![Value::Text("east".into()), Value::Int(40)],
            vec![Value::Text("west".into()), Value::Int(20)],
        ]
    );
    assert!(!routed.ipc_stream.is_empty());

    // Broadened expression/filter shapes (including CASE) also route warm.
    let expr = db
        .analytics_query("SELECT id, qty + 1 AS bumped, CASE WHEN qty >= 20 THEN 'big' ELSE 'small' END AS size FROM sales WHERE qty IN (10, 30) ORDER BY id")
        .unwrap();
    assert_eq!(expr.route_path.as_deref(), Some("columnar"));
    assert_eq!(
        expr.rows,
        vec![
            vec![Value::Int(1), Value::Int(11), Value::Text("small".into())],
            vec![Value::Int(3), Value::Int(31), Value::Text("big".into())],
        ]
    );

    // Ineligible shape falls back to row execution and reports metadata.
    let fallback = db
        .analytics_query("SELECT id FROM sales AS s ORDER BY id")
        .unwrap();
    assert_eq!(fallback.route_path.as_deref(), Some("row"));
    assert_eq!(fallback.route_reason.as_deref(), Some("sql_ineligible"));
    assert!(fallback.fallback_reason.is_some());
    assert_eq!(
        fallback.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );

    // Analytics read-only gate still applies before hybrid routing.
    let err = db.analytics_query("DELETE FROM sales").unwrap_err();
    assert!(matches!(err, AxionError::Analytics(_)));
}

#[cfg(all(feature = "hybrid", feature = "hybrid-lakehouse"))]
#[test]
fn analytics_query_routes_hybrid_cold_when_warm_missing() {
    let mut db = Axion::open_with_profile(
        &std::env::temp_dir().join(format!(
            "axion-analytics-cold-{}",
            std::process::id()
        )),
        "analytics,hybrid",
    )
    .unwrap();
    db.execute_sql("CREATE TABLE events (id INT PRIMARY KEY, v INT);")
        .unwrap();
    db.execute_sql("INSERT INTO events VALUES (1, 10), (2, 20);")
        .unwrap();
    // Only the cold snapshot exists (no warm projection): Auto routes ColdFresh.
    db.refresh_hybrid_cold("events").unwrap();
    let res = db
        .analytics_query("SELECT id, v FROM events ORDER BY id")
        .unwrap();
    assert_eq!(res.route_path.as_deref(), Some("cold"));
    assert_eq!(res.route_reason.as_deref(), Some("cold_fresh"));
    assert_eq!(res.rows.len(), 2);
}

#[cfg(feature = "analytics-parquet")]
#[test]
fn analytics_parquet_export_facade_roundtrips_projected_table() {
    let mut db = Axion::open_memory_with_profile(21, "analytics").unwrap();
    db.execute_sql(
        "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, qty INT NOT NULL)",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO sales VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30)",
    )
    .unwrap();
    let bytes = db.analytics_table_parquet("sales", None).unwrap();
    let data = axion_arrow::read_parquet_table(&bytes).unwrap();
    assert_eq!(data.primary_key.as_deref(), Some("id"));
    assert_eq!(data.rows.len(), 3);
    assert_eq!(data.schema.len(), 3);
    let projected = vec!["id".to_string(), "qty".to_string()];
    let bytes = db.analytics_table_parquet("sales", Some(&projected)).unwrap();
    let data = axion_arrow::read_parquet_table(&bytes).unwrap();
    assert_eq!(data.primary_key.as_deref(), Some("id"));
    assert_eq!(data.schema.len(), 2);
    assert_eq!(data.rows[2][1], Value::Int(30));
}
