use axion_hal::{FaultConfig, SimEnv};
use axion_json::JsonValue;
use axion_schema::{ColumnType, QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(2701, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_jsonb").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE docs (id INT PRIMARY KEY, doc JSONB NOT NULL);
             INSERT INTO docs VALUES
                (1, '{\"a\": 1, \"tags\": [\"x\", \"y\"], \"nested\": {\"name\": \"ana\"}, \"ok\": true}'),
                (2, '{\"a\": 2, \"tags\": [\"y\"], \"nested\": {\"name\": \"ben\"}, \"ok\": false}'),
                (3, '{\"a\": null, \"tags\": []}');",
        )
        .unwrap();
    engine
}

#[test]
fn jsonb_column_round_trips_canonically() {
    let mut engine = engine();
    let result = engine
        .execute_sql("SELECT id, doc FROM docs WHERE id = 1")
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[1].1, ColumnType::Jsonb);
            assert_eq!(
                rows[0][1],
                Value::Jsonb(
                    axion_json::parse(
                        r#"{"a":1,"nested":{"name":"ana"},"ok":true,"tags":["x","y"]}"#
                    )
                    .unwrap()
                )
            );
            assert_eq!(
                rows[0][1].format_pg_text().unwrap(),
                r#"{"a":1,"nested":{"name":"ana"},"ok":true,"tags":["x","y"]}"#
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(engine
        .execute_sql("INSERT INTO docs VALUES (4, '{not json}')")
        .is_err());
}

#[test]
fn jsonb_operators_extract_text_paths_and_arrays() {
    let mut engine = engine();
    let result = engine
        .execute_sql(
            "SELECT id,
                    doc -> 'a' AS a_json,
                    doc ->> 'a' AS a_text,
                    doc #> 'nested.name' AS nested_name,
                    doc -> 'tags' ->> 1 AS second_tag
             FROM docs WHERE id = 1;",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[1].1, ColumnType::Jsonb);
            assert_eq!(columns[2].1, ColumnType::Text);
            assert_eq!(columns[3].1, ColumnType::Jsonb);
            assert_eq!(rows[0][1], Value::Jsonb(JsonValue::Int(1)));
            assert_eq!(rows[0][2], Value::Text("1".to_string()));
            assert_eq!(
                rows[0][3],
                Value::Jsonb(JsonValue::String("ana".to_string()))
            );
            assert_eq!(rows[0][4], Value::Text("y".to_string()));
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn jsonb_containment_existence_and_nulls_in_where() {
    let mut engine = engine();
    let result = engine
        .execute_sql(
            "SELECT id FROM docs WHERE doc @> '{\"nested\": {\"name\": \"ana\"}}';",
        )
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);

    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc ? 'ok' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc @> '{\"tags\": [\"y\"]}' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let result = engine
        .execute_sql("SELECT doc ->> 'a', doc -> 'missing' FROM docs WHERE id = 3;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Null, Value::Null]]);
}

#[test]
fn jsonb_path_index_serves_equality_containment_and_stays_in_sync() {
    let mut engine = engine();
    engine
        .execute_sql(
            "CREATE INDEX idx_doc_a ON docs (doc, 'a');
             CREATE INDEX idx_doc_name ON docs (doc, 'nested.name');",
        )
        .unwrap();

    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc -> 'a' = '1';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);

    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc @> '{\"a\": 2}';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);

    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc #>> 'nested.name' = 'ana';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);

    let plan = engine
        .execute_sql("EXPLAIN SELECT id FROM docs WHERE doc -> 'a' = '1'")
        .unwrap();
    let plan_text = format!("{plan:?}");
    assert!(
        plan_text.contains("idx_doc_a"),
        "expected JSONB index in plan: {plan_text}"
    );

    // Insert/update/delete maintain the JSONB index entries.
    engine
        .execute_sql(
            "INSERT INTO docs VALUES (4, '{\"a\": 1, \"nested\": {\"name\": \"zoe\"}}');
             UPDATE docs SET doc = '{\"a\": 9, \"nested\": {\"name\": \"ben\"}}' WHERE id = 2;
             DELETE FROM docs WHERE id = 1;",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc -> 'a' = '1';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(4)]]);
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc -> 'a' = '9';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc -> 'a' = '2';")
        .unwrap();
    assert!(rows(&result[0]).is_empty());
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc @> '{\"a\": 9}';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc #>> 'nested.name' = 'zoe';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(4)]]);

    // Non-JSONB column rejected; dropping the index falls back to full scan.
    assert!(engine
        .execute_sql("CREATE INDEX bad ON docs (id, 'a');")
        .is_err());
    engine.execute_sql("DROP INDEX idx_doc_a;").unwrap();
    let result = engine
        .execute_sql("SELECT id FROM docs WHERE doc -> 'a' = '1';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(4)]]);
}

#[test]
fn jsonb_cast_round_trip_and_type_errors() {
    let mut engine = engine();
    let result = engine
        .execute_sql(
            "SELECT CAST(CAST(doc AS TEXT) AS JSONB) = doc AS same
             FROM docs WHERE id = 2;",
        )
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Bool(true)]]);

    assert!(engine
        .execute_sql("SELECT CAST(1 AS JSONB) FROM docs WHERE id = 1;")
        .is_err());
    assert!(engine
        .execute_sql("SELECT id FROM docs WHERE 'plain' @> 'plain';")
        .is_err());
}
