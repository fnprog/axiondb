use axion_columnar::{
    aggregate, filter_batch, group_by_aggregate, read_segment, read_segment_projected,
    write_segment, AggFunc, ColumnPredicate, TableColumnarExport,
};
use axion_hal::{FaultConfig, IoError, SimEnv};
use axion_schema::{ColumnType, TableEngine, Value};

#[test]
fn test_table_pivot_segment_roundtrip_and_projection() {
    let mut env = SimEnv::new(301, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_tbl").unwrap();

    engine
        .execute_sql(
            "CREATE TABLE events (
                id INT PRIMARY KEY,
                region TEXT NOT NULL,
                latency FLOAT,
                ok BOOL NOT NULL
            );
            INSERT INTO events VALUES
                (1, 'us-east', 12.5, true),
                (2, 'eu-west', NULL, false),
                (3, 'us-east', 7.5, true),
                (4, 'ap-south', 20.0, true);",
        )
        .unwrap();

    let batch = engine.export_table_batch("events", None).unwrap();
    assert_eq!(batch.num_rows, 4);
    assert_eq!(batch.columns[2].validity().null_count(), 1);
    assert_eq!(batch.get_value(2, 1), Value::Null);
    assert_eq!(
        batch.column("region").unwrap().get_value(0),
        Value::Text("us-east".to_string())
    );

    write_segment(&mut env, "events_001.axcol", &batch).unwrap();

    let full = read_segment(&mut env, "events_001.axcol").unwrap();
    assert_eq!(full, batch);

    // Column projection pushdown reads only requested columns in requested order.
    let projected =
        read_segment_projected(&mut env, "events_001.axcol", &["region", "latency"]).unwrap();
    assert_eq!(
        projected.schema,
        vec![
            ("region".to_string(), ColumnType::Text),
            ("latency".to_string(), ColumnType::Float)
        ]
    );
    assert_eq!(projected.num_rows, 4);
    assert_eq!(projected.get_value(0, 2), Value::Text("us-east".to_string()));
    assert_eq!(projected.get_value(1, 1), Value::Null);
    assert_eq!(projected.get_value(1, 3), Value::Float(20.0));
}

#[test]
fn test_columnar_vectorized_filter_and_group_by() {
    let mut env = SimEnv::new(302, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_exec").unwrap();

    engine
        .execute_sql(
            "CREATE TABLE orders (
                id INT PRIMARY KEY,
                dept TEXT NOT NULL,
                amount INT NOT NULL,
                discount FLOAT
            );
            INSERT INTO orders VALUES
                (1, 'eng', 100, 10.0),
                (2, 'eng', 250, 20.0),
                (3, 'sales', 400, NULL),
                (4, 'sales', 50, 5.0),
                (5, 'eng', 150, 0.0);",
        )
        .unwrap();

    let batch = engine.export_table_batch("orders", None).unwrap();

    // Filter amount >= 100 AND discount IS NOT NULL -> rows [0, 1, 4] (ids 1, 2, 5)
    let sel = filter_batch(
        &batch,
        &[
            ColumnPredicate::Ge(2, Value::Int(100)),
            ColumnPredicate::IsNotNull(3),
        ],
    );
    assert_eq!(sel, vec![0, 1, 4]);

    let global = aggregate(
        &batch,
        Some(&sel),
        &[
            AggFunc::Count,
            AggFunc::Sum(2),
            AggFunc::Min(2),
            AggFunc::Max(2),
            AggFunc::Avg(2),
        ],
    );
    assert_eq!(
        global,
        vec![
            Value::Int(3),
            Value::Int(500),
            Value::Int(100),
            Value::Int(250),
            Value::Float(500.0 / 3.0),
        ]
    );

    // Group by `dept` (col 1) across all rows
    let grouped = group_by_aggregate(
        &batch,
        1,
        None,
        &[AggFunc::Count, AggFunc::Sum(2), AggFunc::Max(2)],
    );
    assert_eq!(
        grouped.get(&Value::Text("eng".to_string())),
        Some(&vec![Value::Int(3), Value::Int(500), Value::Int(250)])
    );
    assert_eq!(
        grouped.get(&Value::Text("sales".to_string())),
        Some(&vec![Value::Int(2), Value::Int(450), Value::Int(400)])
    );
}

#[test]
fn test_columnar_segment_bit_flip_detected() {
    let mut env = SimEnv::new(303, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_corrupt").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO t VALUES (1, 10), (2, 20);",
        )
        .unwrap();

    let batch = engine.export_table_batch("t", None).unwrap();
    write_segment(&mut env, "t.axcol", &batch).unwrap();

    env.corrupt_byte("t.axcol", 12).unwrap();
    let err = read_segment(&mut env, "t.axcol").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
}

#[test]
fn test_temporal_columns_pivot_and_segment_roundtrip() {
    let mut env = SimEnv::new(304, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_temporal").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE visits (
                id INT PRIMARY KEY,
                day DATE NOT NULL,
                at TIMESTAMP
             );
             INSERT INTO visits VALUES
                (1, DATE '2024-01-02', TIMESTAMP '2024-01-02 08:30:00'),
                (2, DATE '2024-03-04', NULL);",
        )
        .unwrap();

    let batch = engine.export_table_batch("visits", Some(&["day", "at"])).unwrap();
    assert_eq!(
        batch.schema,
        vec![
            ("day".to_string(), ColumnType::Date),
            ("at".to_string(), ColumnType::Timestamp)
        ]
    );
    assert_eq!(
        batch.get_value(0, 0),
        Value::Date(axion_schema::types::parse_date("2024-01-02").unwrap())
    );
    assert_eq!(batch.get_value(1, 1), Value::Null);

    write_segment(&mut env, "visits.axcol", &batch).unwrap();
    let decoded = read_segment(&mut env, "visits.axcol").unwrap();
    assert_eq!(decoded, batch);

    let filtered = filter_batch(
        &decoded,
        &[ColumnPredicate::Gt(
            1,
            Value::Timestamp(axion_schema::types::parse_timestamp("2024-01-02 08:30:00").unwrap()),
        )],
    );
    assert!(filtered.is_empty());
}
