use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(2811, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_rich_types").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE events (
                id UUID PRIMARY KEY,
                at TIMESTAMPTZ NOT NULL,
                local_ts TIMESTAMP WITHOUT TIME ZONE
             );
             INSERT INTO events VALUES
                ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', '2024-01-01 12:00:00+02:00', '2024-01-01 10:00:00'),
                ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', '2024-01-01T10:00:00Z', '2024-01-01 10:00:00'),
                ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13', '2024-01-02 00:00:00-05:00', NULL);",
        )
        .unwrap();
    engine
}

#[test]
fn uuid_and_timestamptz_round_trip_and_normalize() {
    let mut engine = engine();
    let result = engine
        .execute_sql(
            "SELECT id, at, local_ts FROM events
             WHERE id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11';",
        )
        .unwrap();
    match &result[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].1, ColumnType::Uuid);
            assert_eq!(columns[1].1, ColumnType::TimestampTz);
            assert_eq!(
                rows[0][0].format_pg_text().unwrap(),
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
            );
            assert_eq!(
                rows[0][1].format_pg_text().unwrap(),
                "2024-01-01 10:00:00+00"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // +02:00 and Z spellings normalize to the same instant.
    let result = engine
        .execute_sql(
            "SELECT COUNT(*) FROM events
             WHERE at = '2024-01-01 10:00:00Z';",
        )
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    let result = engine
        .execute_sql("SELECT id FROM events ORDER BY at;")
        .unwrap();
    assert_eq!(rows(&result[0]).len(), 3);
    assert_eq!(
        rows(&result[0])[2][0].format_pg_text().unwrap(),
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13"
    );

    // Timestamp <-> timestamptz casts treat plain timestamps as UTC.
    let result = engine
        .execute_sql(
            "SELECT local_ts::TIMESTAMPTZ, at::TIMESTAMP
             FROM events WHERE id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11';",
        )
        .unwrap();
    assert_eq!(
        rows(&result[0])[0][0].format_pg_text().unwrap(),
        "2024-01-01 10:00:00+00"
    );
    assert_eq!(
        rows(&result[0])[0][1].format_pg_text().unwrap(),
        "2024-01-01 10:00:00"
    );
}

#[test]
fn deterministic_now_and_gen_random_uuid_use_hal_context() {
    fn open_at(ticks: u64) -> TableEngine<SimEnv> {
        let mut env = SimEnv::new(4242, FaultConfig::lossless());
        env.advance_time(ticks);
        TableEngine::open(&mut env, "sql_rich_funcs").unwrap()
    }
    let mut a = open_at(5_000_000);
    let mut b = open_at(5_000_000);
    for engine in [&mut a, &mut b] {
        engine
            .execute_sql("CREATE TABLE seed (x INT PRIMARY KEY); INSERT INTO seed VALUES (1);")
            .unwrap();
    }

    let result = a
        .execute_sql("SELECT now(), gen_random_uuid(), gen_random_uuid() FROM seed;")
        .unwrap();
    let QueryResult::Rows { columns, rows: out_rows, .. } = &result[0] else {
        panic!("expected rows");
    };
    assert_eq!(columns[0].1, ColumnType::TimestampTz);
    assert_eq!(columns[1].1, ColumnType::Uuid);
    // 5_000_000 ticks = 5000 microseconds.
    assert_eq!(
        out_rows[0][0].format_pg_text().unwrap(),
        "1970-01-01 00:00:00.005+00"
    );
    let first = out_rows[0][1].format_pg_text().unwrap();
    let second = out_rows[0][2].format_pg_text().unwrap();
    assert_ne!(first, second);
    assert_eq!(&first[14..15], "4");
    assert!(matches!(&first[19..20], "8" | "9" | "a" | "b"));
    assert_eq!(a.execute_sql("SELECT now() FROM seed;").unwrap().len(), 1);

    let result_b = b.execute_sql("SELECT gen_random_uuid() FROM seed;").unwrap();
    let QueryResult::Rows { rows: rows_b, .. } = &result_b[0] else {
        panic!("expected rows");
    };
    assert_eq!(
        rows_b[0][0].format_pg_text().unwrap(),
        first,
        "same seed/clock must reproduce the same UUID sequence"
    );

    // Generated UUIDs can be inserted directly into UUID columns/keys.
    a.execute_sql(
        "CREATE TABLE gen (id UUID PRIMARY KEY, at TIMESTAMPTZ);
         INSERT INTO gen SELECT gen_random_uuid(), now() FROM seed;",
    )
    .unwrap();
    let result = a.execute_sql("SELECT COUNT(*) FROM gen;").unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);
}

#[test]
fn arrays_literals_containment_and_multikey_index() {
    let mut env = SimEnv::new(4343, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_arrays").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, tags TEXT[] NOT NULL);
             INSERT INTO items VALUES
                (1, ARRAY['red', 'blue']),
                (2, ARRAY['blue', 'green']),
                (3, ARRAY['green']);
             CREATE INDEX idx_tags ON items (tags);",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id FROM items WHERE tags @> ARRAY['blue'] ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let result = engine
        .execute_sql("SELECT id FROM items WHERE tags @> ARRAY['green'] ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    let plan = engine
        .execute_sql("EXPLAIN SELECT id FROM items WHERE tags @> ARRAY['blue']")
        .unwrap();
    assert!(format!("{plan:?}").contains("idx_tags"));

    engine
        .execute_sql(
            "UPDATE items SET tags = ARRAY['green', 'yellow'] WHERE id = 1;
             DELETE FROM items WHERE id = 3;",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id FROM items WHERE tags @> ARRAY['blue'];")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    let result = engine
        .execute_sql("SELECT id FROM items WHERE tags @> ARRAY['yellow'];")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);

    // Text literal coercion and casting back to text.
    engine
        .execute_sql("INSERT INTO items VALUES (4, '{a,b}');")
        .unwrap();
    let result = engine
        .execute_sql(
            "SELECT tags::TEXT FROM items WHERE id = 4;",
        )
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Text("{a,b}".to_string())]]);
    assert!(engine
        .execute_sql("CREATE UNIQUE INDEX bad ON items (tags);")
        .is_err());
}

#[test]
fn expression_index_on_lower_upper_serves_queries_and_stays_in_sync() {
    let mut env = SimEnv::new(4444, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_expr_index").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT NOT NULL);
             INSERT INTO users VALUES (1, 'Ana@Example.com'), (2, 'ben@example.com'), (3, 'zoe@example.com');
             CREATE INDEX idx_lower_email ON users (lower(email));",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT id FROM users WHERE lower(email) = 'ana@example.com';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);
    let plan = engine
        .execute_sql("EXPLAIN SELECT id FROM users WHERE lower(email) = 'ana@example.com';")
        .unwrap();
    assert!(format!("{plan:?}").contains("idx_lower_email"));
    engine
        .execute_sql("UPDATE users SET email = 'CARA@example.com' WHERE id = 2;")
        .unwrap();
    let result = engine
        .execute_sql("SELECT id FROM users WHERE lower(email) = 'cara@example.com';")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    let result = engine
        .execute_sql("SELECT id FROM users WHERE lower(email) = 'ben@example.com';")
        .unwrap();
    assert!(rows(&result[0]).is_empty());
}

#[test]
fn inet_cidr_parse_format_order_and_cast() {
    let mut env = SimEnv::new(4545, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_inet").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE hosts (id INT PRIMARY KEY, ip INET, net CIDR);
             INSERT INTO hosts VALUES
                (1, '10.0.0.1', '10.0.0.0/8'),
                (2, '2001:0db8:0000:0000:0000:0000:0000:0001', '2001:db8::/32'),
                (3, '10.0.0.2/16', '192.168.1.0/24');",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT ip, net FROM hosts WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&result[0])[0][0].format_pg_text().unwrap(),
        "2001:db8::1"
    );
    assert_eq!(
        rows(&result[0])[0][1].format_pg_text().unwrap(),
        "2001:db8::/32"
    );
    let result = engine
        .execute_sql("SELECT id FROM hosts ORDER BY ip;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(1)], vec![Value::Int(3)], vec![Value::Int(2)]]
    );
    let result = engine
        .execute_sql("SELECT ip::TEXT FROM hosts WHERE id = 3;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Text("10.0.0.2/16".to_string())]]
    );
    assert!(engine
        .execute_sql("INSERT INTO hosts VALUES (4, '999.1.1.1', NULL);")
        .is_err());
    assert!(engine
        .execute_sql("INSERT INTO hosts VALUES (4, '10.0.0.0/33', NULL);")
        .is_err());
}

#[test]
fn zonemap_index_skips_disjoint_predicates_using_stats() {
    let mut env = SimEnv::new(4646, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_zonemap").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE metrics (id INT PRIMARY KEY, ts INT NOT NULL);
             INSERT INTO metrics VALUES (1, 10), (2, 20), (3, 30);
             ANALYZE TABLE metrics;
             CREATE INDEX idx_metrics_ts ON metrics USING ZONEMAP (ts);",
        )
        .unwrap();
    let plan = engine
        .execute_sql("EXPLAIN SELECT id FROM metrics WHERE ts > 100;")
        .unwrap();
    assert!(
        format!("{plan:?}").contains("ZoneMapSkip"),
        "expected zone-map skip plan: {plan:?}"
    );
    let result = engine
        .execute_sql("SELECT id FROM metrics WHERE ts > 100;")
        .unwrap();
    assert!(rows(&result[0]).is_empty());
    let result = engine
        .execute_sql("SELECT id FROM metrics WHERE ts >= 20 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    assert!(engine
        .execute_sql("CREATE UNIQUE INDEX bad ON metrics USING ZONEMAP (ts);")
        .is_err());
}

#[test]
fn stored_procedures_create_call_replace_and_drop() {
    let mut env = SimEnv::new(4747, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_procedures").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE log (id INT PRIMARY KEY, msg TEXT);
             CREATE PROCEDURE seed AS 'INSERT INTO log VALUES (1, ''hello''); INSERT INTO log VALUES (2, ''world'')';
             CALL seed();",
        )
        .unwrap();
    let result = engine.execute_sql("SELECT COUNT(*) FROM log;").unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(2)]]);
    assert!(engine
        .execute_sql("CREATE PROCEDURE seed AS 'DELETE FROM log';")
        .is_err());
    engine
        .execute_sql(
            "CREATE OR REPLACE PROCEDURE seed AS 'DELETE FROM log WHERE id = 2';
             CALL seed();",
        )
        .unwrap();
    let result = engine.execute_sql("SELECT id FROM log;").unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(1)]]);
    engine.execute_sql("DROP PROCEDURE seed;").unwrap();
    assert!(engine.execute_sql("CALL seed();").is_err());
    engine
        .execute_sql("DROP PROCEDURE IF EXISTS seed;")
        .unwrap();
}

#[test]
fn uuid_and_timestamptz_reject_invalid_input() {
    let mut engine = engine();
    assert!(engine
        .execute_sql("INSERT INTO events VALUES ('not-a-uuid', '2024-01-01 00:00:00Z', NULL);")
        .is_err());
    assert!(engine
        .execute_sql(
            "INSERT INTO events VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a14', '2024-01-01 25:00:00Z', NULL);"
        )
        .is_err());
    assert!(engine
        .execute_sql("SELECT CAST('not-a-uuid' AS UUID);")
        .is_err());
    assert!(engine
        .execute_sql("SELECT CAST('2024-01-01 00:00:00+99:00' AS TIMESTAMPTZ);")
        .is_err());
}
