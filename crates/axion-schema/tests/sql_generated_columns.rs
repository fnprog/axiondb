use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, TableSchema, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn generated_columns_insert_select_update_and_reopen() {
    let mut env = SimEnv::new(4201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_generated").unwrap();
    engine
        .execute_sql(
            "CREATE FUNCTION shout(s TEXT) RETURNS TEXT AS 'UPPER($1)';
             CREATE TABLE items (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                qty INT NOT NULL,
                shout_name TEXT GENERATED ALWAYS AS (shout(name)) STORED,
                abs_qty INT GENERATED ALWAYS AS (ABS(qty)) STORED
             );
             INSERT INTO items (id, name, qty) VALUES (1, 'apple', -5);
             INSERT INTO items VALUES (2, 'pear', 3);",
        )
        .unwrap();

    let all = engine.execute_sql("SELECT * FROM items ORDER BY id;").unwrap();
    assert_eq!(
        rows(&all[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Text("apple".into()),
                Value::Int(-5),
                Value::Text("APPLE".into()),
                Value::Int(5),
            ],
            vec![
                Value::Int(2),
                Value::Text("pear".into()),
                Value::Int(3),
                Value::Text("PEAR".into()),
                Value::Int(3),
            ],
        ]
    );

    // Direct writes and updates of generated columns are rejected.
    let err = engine
        .execute_sql("INSERT INTO items (id, name, qty, shout_name) VALUES (3, 'x', 1, 'X');")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("INSERT INTO items VALUES (3, 'x', 1, 'X', 1);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("UPDATE items SET shout_name = 'X' WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // Updating a source column recomputes generated values.
    engine
        .execute_sql("UPDATE items SET name = 'plum', qty = 10 WHERE id = 1;")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT shout_name, abs_qty FROM items WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&updated[0]),
        &vec![vec![Value::Text("PLUM".into()), Value::Int(10)]]
    );

    // Generated columns can be referenced in WHERE predicates like normal columns.
    let filtered = engine
        .execute_sql("SELECT id FROM items WHERE abs_qty = 10;")
        .unwrap();
    assert_eq!(rows(&filtered[0]), &vec![vec![Value::Int(1)]]);

    // ALTER TABLE ADD COLUMN computes values for existing rows.
    engine
        .execute_sql("ALTER TABLE items ADD COLUMN lower_name TEXT GENERATED ALWAYS AS (LOWER(name)) STORED;")
        .unwrap();
    let altered = engine
        .execute_sql("SELECT id, lower_name FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&altered[0]),
        &vec![
            vec![Value::Int(1), Value::Text("plum".into())],
            vec![Value::Int(2), Value::Text("pear".into())],
        ]
    );
    engine
        .execute_sql("INSERT INTO items (id, name, qty) VALUES (3, 'Kiwi', 4);")
        .unwrap();
    let inserted = engine
        .execute_sql("SELECT lower_name FROM items WHERE id = 3;")
        .unwrap();
    assert_eq!(rows(&inserted[0]), &vec![vec![Value::Text("kiwi".into())]]);

    // Persistence across reopen.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_generated").unwrap();
    let persisted = reopened
        .execute_sql("SELECT id, shout_name, abs_qty, lower_name FROM items ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Text("PLUM".into()),
                Value::Int(10),
                Value::Text("plum".into()),
            ],
            vec![
                Value::Int(2),
                Value::Text("PEAR".into()),
                Value::Int(3),
                Value::Text("pear".into()),
            ],
            vec![
                Value::Int(3),
                Value::Text("KIWI".into()),
                Value::Int(4),
                Value::Text("kiwi".into()),
            ],
        ]
    );
}

#[test]
fn generated_column_validation_errors() {
    let mut env = SimEnv::new(4202, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_generated_errors").unwrap();

    let err = engine
        .execute_sql(
            "CREATE TABLE bad_ref (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (ABS(nope)) STORED);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)));

    let err = engine
        .execute_sql(
            "CREATE TABLE bad_chain (
                id INT PRIMARY KEY, a INT,
                g1 INT GENERATED ALWAYS AS (ABS(a)) STORED,
                g2 INT GENERATED ALWAYS AS (ABS(g1)) STORED
             );",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql(
            "CREATE TABLE bad_type (id INT PRIMARY KEY, a TEXT, g TEXT GENERATED ALWAYS AS (ABS(a)) STORED);",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::TypeMismatch { .. }));

    let err = engine
        .execute_sql(
            "CREATE TABLE bad_default (
                id INT PRIMARY KEY, a INT,
                g INT DEFAULT 1 GENERATED ALWAYS AS (ABS(a)) STORED
             );",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    engine
        .execute_sql(
            "CREATE TABLE ok (
                id INT PRIMARY KEY, name TEXT,
                g TEXT GENERATED ALWAYS AS (LOWER(name)) STORED
             );",
        )
        .unwrap();
    let err = engine
        .execute_sql("ALTER TABLE ok DROP COLUMN name;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}

fn write_str(buf: &mut Vec<u8>, value: &str) {
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(value.as_bytes());
}

fn encode_legacy_schema(version: u8) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&0x4158_5453u32.to_le_bytes());
    buf.push(version);
    buf.extend_from_slice(&7u32.to_le_bytes());
    write_str(&mut buf, "legacy");
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.extend_from_slice(&1u32.to_le_bytes());
    write_str(&mut buf, "id");
    buf.push(1);
    buf.push(0);
    buf.push(1);
    buf.push(0);
    if version >= 4 {
        buf.push(0);
    }
    buf.extend_from_slice(&0u32.to_le_bytes());
    if version >= 2 {
        buf.extend_from_slice(&0u32.to_le_bytes());
    }
    if version >= 4 {
        buf.extend_from_slice(&0u32.to_le_bytes());
    }
    buf
}

#[test]
fn schema_v5_roundtrips_and_decodes_v1_through_v4() {
    for version in 1..=4u8 {
        let bytes = encode_legacy_schema(version);
        let schema = TableSchema::decode(&bytes).unwrap_or_else(|err| {
            panic!("failed to decode v{version} schema: {err}");
        });
        assert_eq!(schema.name, "legacy");
        assert_eq!(schema.columns.len(), 1);
        assert_eq!(schema.columns[0].name, "id");
        assert!(schema.columns[0].generated.is_none());
        assert!(schema.columns[0].default.is_none());
        assert!(schema.foreign_keys.is_empty());
    }

    let mut env = SimEnv::new(4203, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_generated_schema").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (
                id INT PRIMARY KEY, a INT,
                g INT GENERATED ALWAYS AS (ABS(a)) STORED
             );",
        )
        .unwrap();
    let schema = engine.get_table("t").unwrap();
    let encoded = schema.encode();
    assert_eq!(encoded[4], 5);
    let decoded = TableSchema::decode(&encoded).unwrap();
    assert_eq!(decoded, schema);
    assert_eq!(
        decoded.columns[2].generated.as_deref(),
        Some("abs ( a )")
    );
}
