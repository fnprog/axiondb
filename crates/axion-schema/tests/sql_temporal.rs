use axion_hal::{FaultConfig, SimEnv};
use axion_schema::codec::{decode_row, encode_key_value, encode_row, encoded_value_len};
use axion_schema::types::{format_date, format_timestamp, parse_date, parse_timestamp};
use axion_schema::{cmp_value, ColumnType, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn labels(result: &QueryResult) -> Vec<String> {
    rows(result)
        .iter()
        .map(|row| match &row[0] {
            Value::Text(s) => s.clone(),
            other => panic!("expected text label, got {other:?}"),
        })
        .collect()
}

#[test]
fn temporal_parsing_formatting_casts_and_literals() {
    assert_eq!(parse_date("1970-01-01"), Some(0));
    assert_eq!(parse_date("1969-12-31"), Some(-1));
    assert_eq!(parse_date("2000-02-29").map(format_date).as_deref(), Some("2000-02-29"));
    assert_eq!(parse_date("2023-02-29"), None);
    assert_eq!(parse_date("2024-13-01"), None);
    assert_eq!(parse_date("2024-01-32"), None);
    assert_eq!(parse_date("not-a-date"), None);
    assert_eq!(format_date(0), "1970-01-01");

    assert_eq!(parse_timestamp("1970-01-01 00:00:00"), Some(0));
    assert_eq!(parse_timestamp("1970-01-01 00:00:01.5"), Some(1_500_000));
    assert_eq!(parse_timestamp("1969-12-31 23:59:59.999999"), Some(-1));
    assert_eq!(format_timestamp(-1), "1969-12-31 23:59:59.999999");
    assert_eq!(format_timestamp(0), "1970-01-01 00:00:00");
    assert_eq!(
        parse_timestamp("2024-03-10T08:30:00.25")
            .map(format_timestamp)
            .as_deref(),
        Some("2024-03-10 08:30:00.25")
    );
    assert_eq!(parse_timestamp("2024-01-01 24:00:00"), None);
    assert_eq!(parse_timestamp("2024-01-01 12:00:00.1234567"), None);

    assert_eq!(
        Value::Date(parse_date("2024-01-02").unwrap()).format_pg_text(),
        Some("2024-01-02".to_string())
    );
    assert_eq!(
        Value::Timestamp(parse_timestamp("2024-01-02 03:04:05").unwrap()).format_pg_text(),
        Some("2024-01-02 03:04:05".to_string())
    );
    assert_eq!(
        Value::Text("2024-01-02".into())
            .coerce_for_column(ColumnType::Date)
            .unwrap(),
        Value::Date(parse_date("2024-01-02").unwrap())
    );
    assert_eq!(
        Value::Text("2024-01-02 03:04:05".into())
            .coerce_for_column(ColumnType::Timestamp)
            .unwrap(),
        Value::Timestamp(parse_timestamp("2024-01-02 03:04:05").unwrap())
    );
    assert!(matches!(
        Value::Text("2024-02-30".into()).coerce_for_column(ColumnType::Date),
        Err(SchemaError::TypeMismatch {
            expected: ColumnType::Date,
            ..
        })
    ));
    assert!(matches!(
        Value::Text("soon".into()).coerce_for_column(ColumnType::Timestamp),
        Err(SchemaError::TypeMismatch {
            expected: ColumnType::Timestamp,
            ..
        })
    ));

    let mut env = SimEnv::new(4111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_temporal_literals").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE events (id INT PRIMARY KEY, d DATE NOT NULL, ts TIMESTAMP, note TEXT);
             INSERT INTO events VALUES
                (1, DATE '2024-03-10', TIMESTAMP '2024-03-10 08:30:00', 'a'),
                (2, '2024-01-05', '2024-01-05 23:59:59.5', 'b'),
                (3, DATE '2023-12-31', TIMESTAMP '2024-01-01 00:00:00.000001', 'c');",
        )
        .unwrap();

    let result = engine
        .execute_sql("SELECT d, ts FROM events WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![
            Value::Date(parse_date("2024-01-05").unwrap()),
            Value::Timestamp(parse_timestamp("2024-01-05 23:59:59.5").unwrap()),
        ]]
    );
    assert_eq!(
        rows(&result[0])[0][0].format_pg_text(),
        Some("2024-01-05".to_string())
    );
    assert_eq!(
        rows(&result[0])[0][1].format_pg_text(),
        Some("2024-01-05 23:59:59.5".to_string())
    );

    let filtered = engine
        .execute_sql(
            "SELECT id FROM events
             WHERE d = '2024-01-05'
                OR ts > TIMESTAMP '2024-03-10 08:30:00'
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![vec![Value::Int(2)]]
    );

    let between = engine
        .execute_sql(
            "SELECT id FROM events
             WHERE d BETWEEN DATE '2024-01-01' AND DATE '2024-03-31'
             ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&between[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    let coalesced = engine
        .execute_sql(
            "SELECT COALESCE(d, DATE '2000-01-01') FROM events WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&coalesced[0]),
        &vec![vec![Value::Date(parse_date("2024-03-10").unwrap())]]
    );

    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO events VALUES (4, DATE '2024-02-30', NULL, 'bad');"
        ),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO events VALUES (4, 'bad-date', NULL, 'bad');"
        ),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO events VALUES (4, DATE '2024-02-28', TIMESTAMP '2024-02-28 25:00:00', 'bad');"
        ),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn temporal_ordering_defaults_constraints_persistence_and_codecs() {
    let mut env = SimEnv::new(4112, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_temporal_schedule").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE schedule (
                d DATE PRIMARY KEY,
                ts TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2023-12-31 23:59:59',
                label TEXT UNIQUE,
                CHECK (d >= DATE '2020-01-01')
             );
             CREATE INDEX idx_schedule_ts ON schedule (ts);
             INSERT INTO schedule VALUES
                (DATE '2024-03-01', TIMESTAMP '2024-03-01 12:00:00.25', 'c'),
                (DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00', 'a');
             INSERT INTO schedule (d, label) VALUES ('2024-02-01', 'b');
             INSERT INTO schedule VALUES ('2024-04-01', '2024-04-01 10:00:00', 'd');",
        )
        .unwrap();

    // Primary-key scan preserves DATE ordering.
    let all = engine
        .execute_sql("SELECT d, ts, label FROM schedule;")
        .unwrap();
    assert_eq!(
        rows(&all[0])
            .iter()
            .map(|row| match &row[2] {
                Value::Text(s) => s.as_str(),
                other => panic!("expected text, got {other:?}"),
            })
            .collect::<Vec<_>>(),
        vec!["a", "b", "c", "d"]
    );
    assert_eq!(
        rows(&all[0])[1][1],
        Value::Timestamp(parse_timestamp("2023-12-31 23:59:59").unwrap())
    );
    assert_eq!(
        rows(&all[0])[2][1],
        Value::Timestamp(parse_timestamp("2024-03-01 12:00:00.25").unwrap())
    );

    // ORDER BY and timestamp index/range ordering.
    let by_ts = engine
        .execute_sql("SELECT label FROM schedule ORDER BY ts;")
        .unwrap();
    assert_eq!(labels(&by_ts[0]), vec!["b", "a", "c", "d"]);
    let ts_range = engine
        .execute_sql(
            "SELECT label FROM schedule
             WHERE ts BETWEEN TIMESTAMP '2023-12-31 23:59:59'
                          AND TIMESTAMP '2024-01-01 00:00:00'
             ORDER BY ts;",
        )
        .unwrap();
    assert_eq!(labels(&ts_range[0]), vec!["b", "a"]);
    let date_range = engine
        .execute_sql(
            "SELECT label FROM schedule
             WHERE d >= DATE '2024-02-01' AND d < DATE '2024-04-01'
             ORDER BY d;",
        )
        .unwrap();
    assert_eq!(labels(&date_range[0]), vec!["b", "c"]);
    let desc = engine
        .execute_sql("SELECT label FROM schedule WHERE d > DATE '2024-01-01' ORDER BY d DESC;")
        .unwrap();
    assert_eq!(labels(&desc[0]), vec!["d", "c", "b"]);

    // Constraints: CHECK, NOT NULL, PRIMARY KEY, UNIQUE.
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO schedule (d, label) VALUES (DATE '2019-12-31', 'old');"
        ),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO schedule (d, label) VALUES (DATE '2024-01-01', 'dup');"
        ),
        Err(SchemaError::PrimaryKeyViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO schedule (d, label) VALUES (DATE '2024-05-01', 'a');"
        ),
        Err(SchemaError::UniqueViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO schedule VALUES (DATE '2024-05-01', NULL, 'e');"
        ),
        Err(SchemaError::NotNullViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("UPDATE schedule SET d = DATE '2019-01-01' WHERE label = 'a';"),
        Err(SchemaError::CheckViolation { .. })
    ));

    let schema = engine.get_table("schedule").unwrap();
    let roundtripped_schema = axion_schema::TableSchema::decode(&schema.encode()).unwrap();
    assert_eq!(roundtripped_schema, schema);
    assert_eq!(schema.columns[0].col_type, ColumnType::Date);
    assert_eq!(schema.columns[1].col_type, ColumnType::Timestamp);
    assert_eq!(
        schema.columns[1].default,
        Some(Value::Timestamp(parse_timestamp("2023-12-31 23:59:59").unwrap()))
    );
    assert_eq!(
        schema.checks[0].value,
        Value::Date(parse_date("2020-01-01").unwrap())
    );

    // Row and key codecs round-trip and preserve temporal order.
    let row = vec![
        Value::Date(parse_date("2024-03-01").unwrap()),
        Value::Timestamp(parse_timestamp("2024-03-01 12:00:00.25").unwrap()),
        Value::Null,
    ];
    assert_eq!(decode_row(&encode_row(&row)).unwrap(), row);
    for (a, b) in [
        ("1969-12-31", "1970-01-01"),
        ("1970-01-01", "2024-01-01"),
        ("2024-01-01", "9999-12-31"),
    ] {
        let va = Value::Date(parse_date(a).unwrap());
        let vb = Value::Date(parse_date(b).unwrap());
        assert_eq!(cmp_value(&va, &vb), std::cmp::Ordering::Less);
        let ea = encode_key_value(&va);
        let eb = encode_key_value(&vb);
        assert!(ea < eb);
        assert_eq!(encoded_value_len(&ea).unwrap(), ea.len());
    }
    for w in [
        -1i64,
        0,
        1,
        1_500_000,
        parse_timestamp("2024-03-01 12:00:00.25").unwrap(),
    ]
    .windows(2)
    {
        let va = Value::Timestamp(w[0]);
        let vb = Value::Timestamp(w[1]);
        assert_eq!(cmp_value(&va, &vb), std::cmp::Ordering::Less);
        let ea = encode_key_value(&va);
        let eb = encode_key_value(&vb);
        assert!(ea < eb);
        assert_eq!(encoded_value_len(&ea).unwrap(), ea.len());
    }

    // Reopen persists schema, constraints, defaults, indexes, and temporal rows.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_temporal_schedule").unwrap();
    let schema = reopened.get_table("schedule").unwrap();
    assert_eq!(schema.columns[0].col_type, ColumnType::Date);
    assert_eq!(schema.columns[1].col_type, ColumnType::Timestamp);
    assert_eq!(schema.checks.len(), 1);
    assert!(schema.index_for_column(1).is_some());
    let all = reopened
        .execute_sql("SELECT d, ts, label FROM schedule ORDER BY d;")
        .unwrap();
    assert_eq!(rows(&all[0]).len(), 4);
    assert_eq!(
        rows(&all[0])[0][0],
        Value::Date(parse_date("2024-01-01").unwrap())
    );
    assert!(matches!(
        reopened.execute_sql(
            "INSERT INTO schedule (d, label) VALUES (DATE '2018-01-01', 'bad');"
        ),
        Err(SchemaError::CheckViolation { .. })
    ));
}
