use axion_hal::{FaultConfig, SimEnv};
use axion_schema::types::{parse_timestamp};
use axion_schema::{
    HistoryOp, QueryResult, SchemaError, TableEngine, ValidTimeDef, Value,
};

fn rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    match results.into_iter().next().unwrap() {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine.execute_sql(sql).unwrap();
}

fn int(v: i64) -> Value {
    Value::Int(v)
}

fn text(s: &str) -> Value {
    Value::Text(s.to_string())
}

fn ts(s: &str) -> Value {
    Value::Timestamp(parse_timestamp(s).unwrap())
}

#[test]
fn valid_time_ddl_insert_update_current_all_and_as_of_queries() {
    let mut env = SimEnv::new(8101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_basic").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE rates (
            id INT PRIMARY KEY,
            sku TEXT NOT NULL,
            price INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );",
    );
    let schema = engine.get_table("rates").unwrap();
    assert_eq!(
        schema.valid_time,
        Some(ValidTimeDef {
            from_column: "vf".to_string(),
            to_column: "vt".to_string(),
        })
    );

    // Historical closed intervals plus one open-ended (current) interval.
    exec(
        &mut engine,
        "INSERT INTO rates VALUES
            (1, 'a', 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-07-01 00:00:00'),
            (2, 'b', 20, TIMESTAMP '2024-07-01 00:00:00', NULL),
            (3, 'c', 5,  TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-04-01 00:00:00');",
    );

    // Plain SELECT / FOR VALID_TIME CURRENT return only open-ended rows.
    assert_eq!(
        rows(&mut engine, "SELECT id, sku, price FROM rates ORDER BY id;"),
        vec![vec![int(2), text("b"), int(20)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME CURRENT ORDER BY id;"
        ),
        vec![vec![int(2)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID TIME CURRENT ORDER BY id;"
        ),
        vec![vec![int(2)]]
    );

    // ALL keeps every stored interval, including closed historical ones.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(2)], vec![int(3)]]
    );

    // Point-in-time valid history; half-open [from, to).
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1), int(10)], vec![int(3), int(5)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates AS OF VALID TIME TIMESTAMP '2024-03-01 00:00:00'
             ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    // Boundary: 2024-07-01 belongs to row 2, not row 1.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-07-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(2)]]
    );
    // Start inclusive.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    // Before any interval.
    assert!(rows(
        &mut engine,
        "SELECT id FROM rates
         FOR VALID_TIME AS OF TIMESTAMP '2023-12-31 23:59:59' ORDER BY id;"
    )
    .is_empty());
    // Open-ended row has no upper bound.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2030-01-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(2)]]
    );
    // Text literal is coerced to the period column type.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME AS OF '2024-03-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(3)]]
    );

    // UPDATE can change non-period columns and period endpoints.
    exec(
        &mut engine,
        "UPDATE rates SET price = 25 WHERE id = 2;
         UPDATE rates SET vt = NULL WHERE id = 1;",
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, price FROM rates ORDER BY id;"
        ),
        vec![vec![int(1), int(10)], vec![int(2), int(25)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(2)], vec![int(3)]]
    );

    // DELETE removes one interval version.
    exec(&mut engine, "DELETE FROM rates WHERE id = 1;");
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM rates FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![vec![int(2)], vec![int(3)]]
    );
}

#[test]
fn valid_time_overlaps_adjacent_boundaries_and_interval_validation() {
    let mut env = SimEnv::new(8102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_overlap").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE bookings (
            id INT PRIMARY KEY,
            resource TEXT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );
         INSERT INTO bookings VALUES
            (1, 'a', TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 01:00:00'),
            (2, 'a', TIMESTAMP '2024-01-01 01:00:00', TIMESTAMP '2024-01-01 02:00:00'),
            (3, 'a', TIMESTAMP '2024-01-01 00:30:00', TIMESTAMP '2024-01-01 01:30:00'),
            (4, 'b', TIMESTAMP '2024-02-01 00:00:00', NULL);",
    );

    // Adjacent intervals do not overlap; overlap rows are both visible and
    // returned deterministically in primary-key order without ORDER BY.
    let first = rows(
        &mut engine,
        "SELECT id FROM bookings FOR VALID_TIME ALL;",
    );
    assert_eq!(first, vec![vec![int(1)], vec![int(2)], vec![int(3)], vec![int(4)]]);
    assert_eq!(
        first,
        rows(&mut engine, "SELECT id FROM bookings FOR VALID_TIME ALL;")
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 01:00:00';"
        ),
        vec![vec![int(2)], vec![int(3)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 00:30:00';"
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 01:30:00';"
        ),
        vec![vec![int(2)]]
    );
    assert!(rows(
        &mut engine,
        "SELECT id FROM bookings
         FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 02:00:00';"
    )
    .is_empty());
    // Open-ended current version only matches at/after its FROM boundary.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-02-01 00:00:00';"
        ),
        vec![vec![int(4)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT id FROM bookings;"),
        vec![vec![int(4)]]
    );

    let history_before = engine.current_history_seq().unwrap();

    // Empty and reversed intervals are rejected atomically.
    for bad in [
        "INSERT INTO bookings VALUES
            (5, 'x', TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-03-01 00:00:00');",
        "INSERT INTO bookings VALUES
            (5, 'x', TIMESTAMP '2024-03-01 01:00:00', TIMESTAMP '2024-03-01 00:00:00');",
        "UPDATE bookings SET vf = TIMESTAMP '2024-01-01 01:30:00' WHERE id = 1;",
        "UPDATE bookings SET vt = TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1;",
    ] {
        let err = engine.execute_sql(bad).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::CheckViolation { ref constraint, .. }
                    if constraint == "valid_time_interval"
            ),
            "expected valid_time_interval violation for `{bad}`, got {err:?}"
        );
    }
    assert_eq!(engine.current_history_seq().unwrap(), history_before);
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 01:00:00';"
        ),
        vec![vec![int(2)], vec![int(3)]]
    );

    // NULL FROM is rejected; NULL TO remains the open-ended interval.
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO bookings VALUES
                (5, 'x', NULL, TIMESTAMP '2024-03-01 00:00:00');"
        ),
        Err(SchemaError::NotNullViolation { ref column }) if column == "vf"
    ));
    exec(
        &mut engine,
        "INSERT INTO bookings VALUES
            (5, 'x', TIMESTAMP '2024-03-01 00:00:00', NULL);",
    );
    assert_eq!(
        rows(&mut engine, "SELECT id FROM bookings ORDER BY id;"),
        vec![vec![int(4)], vec![int(5)]]
    );

    // Updating an endpoint to close an interval updates historical visibility.
    exec(
        &mut engine,
        "UPDATE bookings SET vt = TIMESTAMP '2024-04-01 00:00:00' WHERE id = 5;",
    );
    assert_eq!(
        rows(&mut engine, "SELECT id FROM bookings ORDER BY id;"),
        vec![vec![int(4)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM bookings
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-15 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(4)], vec![int(5)]]
    );
}

#[test]
fn valid_time_date_columns_joins_aggregates_and_ctes() {
    let mut env = SimEnv::new(8103, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_query").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE prices (
            id INT PRIMARY KEY,
            sku TEXT NOT NULL,
            price INT NOT NULL,
            vf DATE NOT NULL,
            vt DATE,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );
         CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku TEXT NOT NULL,
            qty INT NOT NULL,
            order_date DATE NOT NULL
         );
         INSERT INTO prices VALUES
            (1, 'apple', 10, DATE '2024-01-01', DATE '2024-06-01'),
            (2, 'apple', 12, DATE '2024-06-01', NULL),
            (3, 'pear',  7,  DATE '2024-01-01', NULL);
         INSERT INTO orders VALUES
            (1, 'apple', 2, DATE '2024-03-01'),
            (2, 'apple', 3, DATE '2024-07-01'),
            (3, 'pear',  4, DATE '2024-07-01'),
            (4, 'kiwi',  1, DATE '2024-07-01');",
    );

    // Default current join uses open-ended price rows.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT o.id, p.price FROM orders o
             JOIN prices p ON o.sku = p.sku
             ORDER BY o.id;"
        ),
        vec![
            vec![int(1), int(12)],
            vec![int(2), int(12)],
            vec![int(3), int(7)],
        ]
    );

    // Historical join with per-table FOR VALID_TIME clauses.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT o.id, p.price FROM orders o
             LEFT JOIN prices p
               FOR VALID_TIME AS OF DATE '2024-03-01' ON o.sku = p.sku
             ORDER BY o.id;"
        ),
        vec![
            vec![int(1), int(10)],
            vec![int(2), int(10)],
            vec![int(3), int(7)],
            vec![int(4), Value::Null],
        ]
    );

    // Aggregate over valid-time history.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT sku, COUNT(*), SUM(price), MIN(price), MAX(price)
             FROM prices FOR VALID_TIME ALL GROUP BY sku ORDER BY sku;"
        ),
        vec![
            vec![text("apple"), int(2), int(22), int(10), int(12)],
            vec![text("pear"), int(1), int(7), int(7), int(7)],
        ]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT COUNT(*), SUM(p.price)
             FROM orders o JOIN prices p
               FOR VALID_TIME AS OF DATE '2024-07-01' ON o.sku = p.sku;"
        ),
        vec![vec![int(3), int(31)]]
    );

    // CTE and subquery preserve valid-time clauses.
    assert_eq!(
        rows(
            &mut engine,
            "WITH current_prices AS (
                SELECT sku, price FROM prices ORDER BY sku
             )
             SELECT o.id, c.price FROM orders o
             JOIN current_prices c ON o.sku = c.sku
             WHERE o.order_date >= DATE '2024-07-01'
             ORDER BY o.id;"
        ),
        vec![vec![int(2), int(12)], vec![int(3), int(7)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM prices
             FOR VALID_TIME AS OF DATE '2024-03-01'
             WHERE price IN (
                SELECT price FROM prices
                FOR VALID_TIME AS OF DATE '2024-03-01'
                WHERE sku = 'apple'
             )
             ORDER BY id;"
        ),
        vec![vec![int(1)]]
    );
}

#[test]
fn bitemporal_system_time_and_valid_time_combinations() {
    let mut env = SimEnv::new(8104, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_bitemp").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE tariffs (
            id INT PRIMARY KEY,
            amount INT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );",
    );
    // seq 1
    exec(
        &mut engine,
        "INSERT INTO tariffs VALUES
            (1, 10, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-07-01 00:00:00');",
    );
    assert_eq!(engine.current_history_seq().unwrap(), 1);
    // seq 2
    exec(
        &mut engine,
        "INSERT INTO tariffs VALUES
            (2, 20, TIMESTAMP '2024-07-01 00:00:00', NULL);",
    );
    // seq 3
    exec(&mut engine, "UPDATE tariffs SET amount = 12 WHERE id = 1;");
    // seq 4
    exec(&mut engine, "DELETE FROM tariffs WHERE id = 2;");
    // seq 5
    exec(
        &mut engine,
        "INSERT INTO tariffs VALUES
            (2, 22, TIMESTAMP '2024-07-01 00:00:00', NULL);",
    );
    // seq 6
    exec(&mut engine, "UPDATE tariffs SET vt = NULL WHERE id = 1;");
    assert_eq!(engine.current_history_seq().unwrap(), 6);

    // Historical system snapshot + historical valid point.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF 1
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1), int(10)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF 3
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(1), int(12)]]
    );
    // Reverse clause order and AS OF VALID TIME syntax.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs
             FOR VALID_TIME AS OF TIMESTAMP '2024-08-01 00:00:00' AS OF 2 ORDER BY id;"
        ),
        vec![vec![int(2), int(20)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF VALID TIME TIMESTAMP '2024-08-01 00:00:00'
             AS OF 2 ORDER BY id;"
        ),
        vec![vec![int(2), int(20)]]
    );
    // Row 2 did not exist at system seq 2? It did at seq 2; at seq 1 it did not.
    assert!(rows(
        &mut engine,
        "SELECT id FROM tariffs AS OF 1
         FOR VALID_TIME AS OF TIMESTAMP '2024-08-01 00:00:00';"
    )
    .is_empty());
    // Deleted at seq 4, reinserted with a new amount at seq 5.
    assert!(rows(
        &mut engine,
        "SELECT id FROM tariffs AS OF 4
         FOR VALID_TIME AS OF TIMESTAMP '2024-08-01 00:00:00';"
    )
    .is_empty());
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF 5
             FOR VALID_TIME AS OF TIMESTAMP '2024-08-01 00:00:00' ORDER BY id;"
        ),
        vec![vec![int(2), int(22)]]
    );

    // Current-valid on a historical system snapshot uses intervals open at
    // that system point: row 1 was still closed at seq 3.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF 3 FOR VALID_TIME CURRENT ORDER BY id;"
        ),
        vec![vec![int(2), int(20)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id, amount FROM tariffs AS OF 6 FOR VALID_TIME CURRENT ORDER BY id;"
        ),
        vec![vec![int(1), int(12)], vec![int(2), int(22)]]
    );
    // ALL at a system snapshot ignores valid-time filtering.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM tariffs AS OF 2 FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(2)]]
    );
    // SQL AS OF seq without an explicit valid clause follows the default
    // current-valid view (open intervals only).
    assert_eq!(
        rows(&mut engine, "SELECT id FROM tariffs AS OF 3 ORDER BY id;"),
        vec![vec![int(2)]]
    );
    assert_eq!(
        rows(&mut engine, "SELECT id FROM tariffs AS OF 6 ORDER BY id;"),
        vec![vec![int(1)], vec![int(2)]]
    );
}

#[test]
fn valid_time_persists_checkpoint_reopen_and_legacy_schema_version() {
    let mut env = SimEnv::new(8105, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_persist").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE events (
            id INT PRIMARY KEY,
            label TEXT NOT NULL,
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );
         INSERT INTO events VALUES
            (1, 'old', TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-06-01 00:00:00'),
            (2, 'cur', TIMESTAMP '2024-06-01 00:00:00', NULL);",
    );
    engine.checkpoint(&mut env).unwrap();
    exec(
        &mut engine,
        "INSERT INTO events VALUES
            (3, 'future', TIMESTAMP '2025-01-01 00:00:00', NULL);
         UPDATE events SET label = 'cur2' WHERE id = 2;",
    );
    let before_all = rows(
        &mut engine,
        "SELECT id, label, vf, vt FROM events FOR VALID_TIME ALL ORDER BY id;",
    );
    let before_as_of = rows(
        &mut engine,
        "SELECT id, label FROM events
         FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;",
    );
    let before_bitemp = rows(
        &mut engine,
        "SELECT id, label FROM events AS OF 2
         FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;",
    );
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "validtime_persist").unwrap();
    assert_eq!(
        reopened.get_table("events").unwrap().valid_time,
        Some(ValidTimeDef {
            from_column: "vf".to_string(),
            to_column: "vt".to_string(),
        })
    );
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT id, label, vf, vt FROM events FOR VALID_TIME ALL ORDER BY id;"
        ),
        before_all
    );
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT id, label FROM events
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        before_as_of
    );
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT id, label FROM events AS OF 2
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' ORDER BY id;"
        ),
        before_bitemp
    );
    assert_eq!(
        rows(&mut reopened, "SELECT id, label FROM events ORDER BY id;"),
        vec![
            vec![int(2), text("cur2")],
            vec![int(3), text("future")],
        ]
    );
    // Continue writing after reopen.
    exec(
        &mut reopened,
        "UPDATE events SET vt = TIMESTAMP '2025-06-01 00:00:00' WHERE id = 3;",
    );
    assert_eq!(
        rows(&mut reopened, "SELECT id FROM events ORDER BY id;"),
        vec![vec![int(2)]]
    );
}

#[test]
fn valid_time_constraints_triggers_cdc_and_history_interactions() {
    let mut env = SimEnv::new(8106, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_integrations").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE offers (
            id INT PRIMARY KEY,
            amount INT NOT NULL CHECK (amount > 0),
            vf TIMESTAMP NOT NULL,
            vt TIMESTAMP,
            WITH VALID TIME (vf, vt), WITH SYSTEM_TIME
         );
         CREATE TABLE offer_audit (id INT PRIMARY KEY, amount INT NOT NULL);
         CREATE TRIGGER offers_audit_trg AFTER UPDATE ON offers FOR EACH ROW
           EXECUTE 'INSERT INTO offer_audit VALUES (:NEW.id, :NEW.amount)';",
    );
    exec(
        &mut engine,
        "INSERT INTO offers VALUES
            (1, 100, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-06-01 00:00:00'),
            (2, 200, TIMESTAMP '2024-06-01 00:00:00', NULL);",
    );
    let seq = engine.current_history_seq().unwrap();
    // CHECK constraint and valid-time interval failures do not allocate seq.
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO offers VALUES
                (3, -1, TIMESTAMP '2024-01-01 00:00:00', NULL);"
        ),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql(
            "INSERT INTO offers VALUES
                (3, 5, TIMESTAMP '2024-06-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00');"
        ),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert_eq!(engine.current_history_seq().unwrap(), seq);

    // CDC captures full rows including valid-time columns.
    let changes = engine.changes_since(None, Some(0), None).unwrap();
    assert_eq!(changes.events.len(), 2);
    assert_eq!(
        changes.events[0].new_row.as_ref().unwrap()[2],
        ts("2024-01-01 00:00:00")
    );
    assert_eq!(changes.events[1].new_values.get("vt"), Some(&Value::Null));

    // Trigger fires on a valid-time endpoint update and records audit history.
    exec(
        &mut engine,
        "UPDATE offers SET vt = TIMESTAMP '2024-09-01 00:00:00' WHERE id = 2;",
    );
    assert_eq!(
        rows(&mut engine, "SELECT id, amount FROM offer_audit;"),
        vec![vec![int(2), int(200)]]
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM offers
             FOR VALID_TIME AS OF TIMESTAMP '2024-08-01 00:00:00';"
        ),
        vec![vec![int(2)]]
    );
    let h1 = engine.row_history("offers", &int(1)).unwrap();
    assert_eq!(h1.len(), 1);
    assert_eq!(h1[0].seq, seq);
    assert_eq!(h1[0].op, HistoryOp::Insert);
    assert_eq!(h1[0].row[2], ts("2024-01-01 00:00:00"));

    // History system-time snapshots include both stored interval versions.
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM offers AS OF 2 FOR VALID_TIME ALL ORDER BY id;"
        ),
        vec![vec![int(1)], vec![int(2)]]
    );
    // Rename a valid-time column and keep metadata/queries working; dropping
    // a period column is rejected.
    exec(
        &mut engine,
        "ALTER TABLE offers RENAME COLUMN vf TO valid_from;",
    );
    assert_eq!(
        engine.get_table("offers").unwrap().valid_time.unwrap().from_column,
        "valid_from"
    );
    assert_eq!(
        rows(
            &mut engine,
            "SELECT id FROM offers
             FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00';"
        ),
        vec![vec![int(1)]]
    );
    assert!(matches!(
        engine.execute_sql("ALTER TABLE offers DROP COLUMN valid_from;"),
        Err(SchemaError::ParseError(_))
    ));
}

#[test]
fn valid_time_syntax_and_ddl_errors() {
    let mut env = SimEnv::new(8107, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "validtime_errors").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE plain (id INT PRIMARY KEY, v INT NOT NULL, vf TIMESTAMP NOT NULL, vt TIMESTAMP);
         CREATE TABLE vt (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL, vt TIMESTAMP,
                          WITH VALID TIME (vf, vt), WITH SYSTEM_TIME);
         INSERT INTO vt VALUES
            (1, TIMESTAMP '2024-01-01 00:00:00', NULL);
         CREATE TABLE vt_bare (id INT PRIMARY KEY, vf DATE NOT NULL, vt DATE,
                               VALID_TIME (vf, vt), WITH SYSTEM_TIME);
         INSERT INTO vt_bare VALUES (1, DATE '2024-01-01', NULL);
         CREATE VIEW vt_view AS SELECT * FROM vt;",
    );

    for bad in [
        "CREATE TABLE bad1 (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL, WITH VALID TIME (vf));",
        "CREATE TABLE bad2 (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL, vt TIMESTAMP,
                            WITH VALID TIME (vf, vt), WITH VALID TIME (vf, vt));",
        "CREATE TABLE bad3 (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL,
                            WITH VALID TIME (vf, missing));",
        "CREATE TABLE bad4 (id INT PRIMARY KEY, vf TIMESTAMP NOT NULL,
                            WITH VALID TIME (vf, vf));",
        "CREATE TABLE bad5 (id INT PRIMARY KEY, vf INT NOT NULL, vt TIMESTAMP,
                            WITH VALID TIME (vf, vt));",
        "CREATE TABLE bad6 (id INT PRIMARY KEY, vf TIMESTAMP, vt TIMESTAMP,
                            WITH VALID TIME (vf, vt));",
        "CREATE TABLE bad7 (id INT PRIMARY KEY,
                            vf TIMESTAMP GENERATED ALWAYS AS (ts) STORED, vt TIMESTAMP,
                            WITH VALID TIME (vf, vt));",
        "CREATE TABLE bad8 (id INT PRIMARY KEY, vf DATE NOT NULL, vt TIMESTAMP,
                            WITH VALID TIME (vf, vt));",
    ] {
        assert!(
            matches!(
                engine.execute_sql(bad),
                Err(SchemaError::ParseError(_)) | Err(SchemaError::ColumnNotFound(_))
            ),
            "SQL `{bad}` should fail with parse/column error"
        );
    }

    for bad in [
        "SELECT * FROM plain FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 00:00:00';",
        "SELECT * FROM plain FOR VALID_TIME CURRENT;",
        "SELECT * FROM vt FOR VALID_TIME AS OF;",
        "SELECT * FROM vt FOR VALID_TIME AS OF NULL;",
        "SELECT * FROM vt FOR VALID_TIME AS OF TIMESTAMP 'not-a-timestamp';",
        "SELECT * FROM vt FOR VALID_TIME AS OF 123;",
        "SELECT * FROM vt FOR VALID_TIME BOGUS;",
        "SELECT * FROM vt FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 00:00:00'
           FOR VALID_TIME CURRENT;",
        "SELECT * FROM vt AS OF 1 AS OF 2;",
        "SELECT * FROM vt AS OF 1 FOR VALID_TIME AS OF TIMESTAMP '2024-01-01 00:00:00'
           FOR VALID_TIME ALL;",
        "SELECT * FROM vt AS OF VALID TIME NULL;",
        "SELECT * FROM vt_view FOR VALID_TIME CURRENT;",
        "WITH c AS (SELECT * FROM vt) SELECT * FROM c FOR VALID_TIME CURRENT;",
    ] {
        let err = engine.execute_sql(bad).unwrap_err();
        assert!(
            matches!(err, SchemaError::ParseError(_) | SchemaError::TypeMismatch { .. }),
            "SQL `{bad}` should fail with ParseError/TypeMismatch, got {err:?}"
        );
    }

    // The bare VALID_TIME (...) spelling is accepted too.
    assert_eq!(
        rows(&mut engine, "SELECT id FROM vt_bare;"),
        vec![vec![int(1)]]
    );
    // Failed statements did not mutate valid-time data or history.
    assert_eq!(
        rows(&mut engine, "SELECT id FROM vt;"),
        vec![vec![int(1)]]
    );
    assert_eq!(engine.current_history_seq().unwrap(), 2);
}
