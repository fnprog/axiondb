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
