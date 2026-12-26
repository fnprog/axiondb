use axion_hal::{DeterministicRng, FaultConfig, IoError, SimEnv};
use axion_schema::{
    QueryResult, SchemaError, TableEngine, TextCollation, Value,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn exec(engine: &mut TableEngine<SimEnv>, sql: &str) {
    engine
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

fn query(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let result = engine
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    rows(&result[0]).clone()
}

fn t(v: &str) -> Value {
    Value::Text(v.to_string())
}

fn i(v: i64) -> Value {
    Value::Int(v)
}

#[test]
fn column_ddl_collations_persist_and_enforce_unique_pk_index_storage() {
    let mut env = SimEnv::new(9701, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_collation_ddl").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE users (
            id TEXT PRIMARY KEY COLLATE NOCASE,
            name TEXT COLLATE NOCASE UNIQUE,
            alias TEXT COLLATE NOCASE,
            exact TEXT COLLATE BINARY,
            unicode TEXT COLLATE UNICODE_NOCASE UNIQUE,
            grp INT,
            UNIQUE (alias, grp)
        );
        CREATE INDEX idx_users_exact ON users (exact COLLATE BINARY);
        CREATE UNIQUE INDEX ux_users_exact_nocase ON users (exact COLLATE NOCASE);",
    );
    let schema = engine.get_table("users").unwrap();
    assert_eq!(schema.columns[0].collation, TextCollation::NoCase);
    assert_eq!(schema.columns[1].collation, TextCollation::NoCase);
    assert_eq!(schema.columns[3].collation, TextCollation::Binary);
    assert_eq!(schema.columns[4].collation, TextCollation::UnicodeNoCase);
    let ux = schema
        .indexes
        .iter()
        .find(|idx| idx.name == "ux_users_exact_nocase")
        .unwrap();
    assert_eq!(ux.collation, Some(TextCollation::NoCase));

    exec(
        &mut engine,
        "INSERT INTO users VALUES
            ('Alice', 'Alice', 'A1', 'Exact', 'Straße', 1),
            ('Bob', 'Bob', 'B1', 'Other', 'Andere', 2);",
    );
    for sql in [
        "INSERT INTO users VALUES ('alice', 'New', 'new1', 'z', 'x', 3);",
        "INSERT INTO users VALUES ('Carol', 'alice', 'new2', 'z', 'x', 4);",
        "INSERT INTO users VALUES ('Carol', 'Carol', 'b1', 'z', 'x', 2);",
        "INSERT INTO users VALUES ('Carol', 'Carol', 'new3', 'exact', 'x', 5);",
        "INSERT INTO users VALUES ('Carol', 'Carol', 'new4', 'z', 'strasse', 6);",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(
            matches!(
                err,
                SchemaError::PrimaryKeyViolation { .. }
                    | SchemaError::UniqueViolation { .. }
            ),
            "{sql}: {err:?}"
        );
    }

    assert_eq!(
        query(&mut engine, "SELECT id FROM users WHERE id = 'ALICE';"),
        vec![vec![t("Alice")]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM users WHERE name = 'BOB' ORDER BY id;"),
        vec![vec![t("Bob")]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM users WHERE name IN ('alice', 'bob') ORDER BY id;",
        ),
        vec![vec![t("Alice")], vec![t("Bob")]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM users WHERE name BETWEEN 'a' AND 'c' ORDER BY id;",
        ),
        vec![vec![t("Alice")], vec![t("Bob")]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM users WHERE exact = 'exact';"),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM users WHERE exact COLLATE NOCASE = 'exact';",
        ),
        vec![vec![t("Alice")]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM users WHERE unicode = 'STRASSE' OR unicode = 'strasse' ORDER BY id;",
        ),
        vec![vec![t("Alice")]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM users WHERE name = 'BOB' ORDER BY id;",
        ),
        vec![vec![t("Bob")]]
    );

    // Update/delete predicates use the column collation and collated unique checks hold.
    assert!(matches!(
        engine.execute_sql("UPDATE users SET name = 'alice' WHERE id = 'bob';"),
        Err(SchemaError::UniqueViolation { .. })
    ));
    exec(&mut engine, "UPDATE users SET name = 'BOB' WHERE id = 'bob';");
    assert_eq!(
        query(&mut engine, "SELECT id, name FROM users ORDER BY id;"),
        vec![
            vec![t("Alice"), t("Alice")],
            vec![t("Bob"), t("BOB")],
        ]
    );
    exec(&mut engine, "DELETE FROM users WHERE name = 'alice';");
    assert_eq!(
        query(&mut engine, "SELECT id FROM users ORDER BY id;"),
        vec![vec![t("Bob")]]
    );
    exec(&mut engine, "DELETE FROM users WHERE id = 'bob';");
    assert_eq!(
        query(&mut engine, "SELECT COUNT(*) FROM users;"),
        vec![vec![i(0)]]
    );

    // Checkpoint + reopen preserves schema collation and collated storage/index lookups.
    exec(
        &mut engine,
        "INSERT INTO users VALUES
            ('Alice', 'Alice', 'A1', 'Exact', 'Straße', 1),
            ('Bob', 'Bob', 'B1', 'Other', 'Andere', 2);",
    );
    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "col_collation_ddl").unwrap();
    let schema = reopened.get_table("users").unwrap();
    assert_eq!(schema.columns[1].collation, TextCollation::NoCase);
    assert!(schema
        .indexes
        .iter()
        .any(|idx| idx.name == "ux_users_exact_nocase"
            && idx.collation == Some(TextCollation::NoCase)));
    assert_eq!(
        query(&mut reopened, "SELECT id FROM users WHERE id = 'ALICE';"),
        vec![vec![t("Alice")]]
    );
    assert_eq!(
        query(
            &mut reopened,
            "SELECT id FROM users WHERE name = 'alice' ORDER BY id;",
        ),
        vec![vec![t("Alice")]]
    );
    assert_eq!(
        query(
            &mut reopened,
            "SELECT id FROM users WHERE exact COLLATE NOCASE = 'exact';",
        ),
        vec![vec![t("Alice")]]
    );
}

#[test]
fn column_collation_order_group_distinct_minmax_window_and_expr_precedence() {
    let mut env = SimEnv::new(9702, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_collation_query").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE c (id INT PRIMARY KEY, name TEXT COLLATE NOCASE, bin TEXT COLLATE BINARY, grp INT);
         INSERT INTO c VALUES
            (1, 'b', 'x', 1), (2, 'A', 'X', 1), (3, 'a', 'a', 2),
            (4, NULL, 'x', 2), (5, 'B', 'X', 1), (6, 'Ab', 'a', 2), (7, 'ab', 'AB', 1);",
    );

    assert_eq!(
        query(&mut engine, "SELECT id FROM c ORDER BY name, id;"),
        vec![
            vec![i(4)],
            vec![i(2)],
            vec![i(3)],
            vec![i(6)],
            vec![i(7)],
            vec![i(1)],
            vec![i(5)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT name, COUNT(*) FROM c GROUP BY name ORDER BY name;",
        ),
        vec![
            vec![Value::Null, i(1)],
            vec![t("A"), i(2)],
            vec![t("Ab"), i(2)],
            vec![t("b"), i(2)],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT DISTINCT name FROM c ORDER BY name;",
        ),
        vec![
            vec![Value::Null],
            vec![t("A")],
            vec![t("Ab")],
            vec![t("b")],
        ]
    );
    assert_eq!(
        query(&mut engine, "SELECT COUNT(DISTINCT name) FROM c;"),
        vec![vec![i(3)]]
    );
    // min/max aggregate uses the argument column's default collation.
    assert_eq!(
        query(&mut engine, "SELECT MIN(name), MAX(name) FROM c;"),
        vec![vec![t("A"), t("b")]]
    );
    // Explicit COLLATE overrides the expression's default collation.
    assert_eq!(
        query(&mut engine, "SELECT MIN(name COLLATE BINARY), MAX(name COLLATE BINARY) FROM c;"),
        vec![vec![t("A"), t("b")]]
    );
    // Explicit COLLATE on the right beats the left column's implicit NOCASE.
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE name = 'a' COLLATE BINARY ORDER BY id;",
        ),
        vec![vec![i(3)]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE name COLLATE BINARY = 'a' ORDER BY id;",
        ),
        vec![vec![i(3)]]
    );
    // Binary left column default wins over right column default: bin = name compares binary.
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE bin = name ORDER BY id;",
        ),
        vec![vec![i(3)]]
    );
    // Nocase left column default wins over right column default: name = bin compares nocase.
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM c WHERE name = bin ORDER BY id;",
        ),
        vec![vec![i(3)], vec![i(7)]]
    );
    // Window partitions and ordering respect column collations.
    assert_eq!(
        query(
            &mut engine,
            "SELECT id,
                    ROW_NUMBER() OVER (PARTITION BY name ORDER BY id) AS rn,
                    COUNT(*) OVER (PARTITION BY name) AS cnt,
                    MIN(name) OVER (PARTITION BY name) AS mn
             FROM c ORDER BY name, id;",
        ),
        vec![
            vec![i(4), i(1), i(1), Value::Null],
            vec![i(2), i(1), i(2), t("A")],
            vec![i(3), i(2), i(2), t("A")],
            vec![i(6), i(1), i(2), t("Ab")],
            vec![i(7), i(2), i(2), t("Ab")],
            vec![i(1), i(1), i(2), t("b")],
            vec![i(5), i(2), i(2), t("b")],
        ]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT name, COUNT(*) FROM c GROUP BY name HAVING name = 'A' ORDER BY name;",
        ),
        vec![vec![t("A"), i(2)]]
    );

    // BINARY vs ASCII NOCASE vs Unicode no-case distinctions.
    exec(
        &mut engine,
        "CREATE TABLE u (id INT PRIMARY KEY, n TEXT COLLATE NOCASE, un TEXT COLLATE UNICODE_NOCASE);
         INSERT INTO u VALUES (1, 'é', 'é'), (2, 'É', 'É'), (3, 'Straße', 'Straße');
         INSERT INTO u VALUES (4, 'é', 'x');",
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM u WHERE n = 'é' ORDER BY id;"),
        vec![vec![i(1)], vec![i(4)]]
    );
    // ASCII NOCASE leaves non-ASCII case distinct (only exact 'É' matches).
    assert_eq!(
        query(&mut engine, "SELECT id FROM u WHERE n = 'É';"),
        vec![vec![i(2)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM u WHERE un = 'É' OR un = 'STRASSE' ORDER BY id;"),
        vec![vec![i(1)], vec![i(2)], vec![i(3)]]
    );
}

#[test]
fn column_collation_checks_foreign_keys_joins_alter_views_triggers_stats_and_history() {
    let mut env = SimEnv::new(9703, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "col_collation_runtime").unwrap();
    exec(
        &mut engine,
        "CREATE TABLE parent (
            code TEXT PRIMARY KEY COLLATE NOCASE,
            tag TEXT COLLATE NOCASE CHECK (tag = 'ok')
        );
         CREATE TABLE child (
            id INT PRIMARY KEY,
            pcode TEXT,
            FOREIGN KEY (pcode) REFERENCES parent(code)
        );
         CREATE TABLE left_t (id INT PRIMARY KEY, k TEXT COLLATE NOCASE);
         CREATE TABLE right_t (id INT PRIMARY KEY, k TEXT COLLATE BINARY);
         INSERT INTO parent VALUES ('Abc', 'OK');
         INSERT INTO child VALUES (1, 'ABC');
         INSERT INTO left_t VALUES (1, 'Abc'), (2, 'xy');
         INSERT INTO right_t VALUES (10, 'aBC'), (20, 'XY');",
    );
    assert!(matches!(
        engine.execute_sql("INSERT INTO parent VALUES ('Other', 'bad');"),
        Err(SchemaError::CheckViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("INSERT INTO child VALUES (2, 'missing');"),
        Err(SchemaError::ForeignKeyViolation { .. })
    ));
    // Parent collation is used for FK matching and parent key lookups; the child
    // column keeps its own BINARY default unless explicitly collated.
    assert_eq!(
        query(&mut engine, "SELECT code FROM parent WHERE code = 'abc';"),
        vec![vec![t("Abc")]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM child WHERE pcode = 'abc';"),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT id FROM child WHERE pcode COLLATE NOCASE = 'abc';",
        ),
        vec![vec![i(1)]]
    );
    assert_eq!(
        query(
            &mut engine,
            "SELECT l.id, r.id FROM left_t l JOIN right_t r ON l.k = r.k ORDER BY l.id, r.id;",
        ),
        vec![vec![i(1), i(10)], vec![i(2), i(20)]]
    );
    // DELETE restricted while child references parent.
    assert!(matches!(
        engine.execute_sql("DELETE FROM parent WHERE code = 'abc';"),
        Err(SchemaError::ForeignKeyViolation { .. })
    ));
    exec(&mut engine, "DELETE FROM child WHERE id = 1;");
    exec(&mut engine, "DELETE FROM parent WHERE code = 'ABC';");

    // ALTER ADD COLUMN COLLATE, rename/drop preserve collation metadata.
    exec(
        &mut engine,
        "ALTER TABLE left_t ADD COLUMN low TEXT COLLATE NOCASE;
         UPDATE left_t SET low = 'MiXeD';
         INSERT INTO left_t (id, k, low) VALUES (3, 'Abc', 'mixed');",
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM left_t WHERE low = 'MIXED' ORDER BY id;"),
        vec![vec![i(1)], vec![i(2)], vec![i(3)]]
    );
    exec(&mut engine, "ALTER TABLE left_t RENAME COLUMN k TO key_col;");
    assert_eq!(
        query(&mut engine, "SELECT id FROM left_t WHERE key_col = 'abc' ORDER BY id;"),
        vec![vec![i(1)], vec![i(3)]]
    );
    exec(
        &mut engine,
        "CREATE TABLE shift_t (dropme INT, k TEXT COLLATE NOCASE, id INT PRIMARY KEY);
         INSERT INTO shift_t VALUES (1, 'Alpha', 1);
         CREATE INDEX shift_k ON shift_t (k);
         ALTER TABLE shift_t DROP COLUMN dropme;",
    );
    let shift_schema = engine.get_table("shift_t").unwrap();
    assert_eq!(shift_schema.column_index("k"), Some(0));
    assert_eq!(shift_schema.columns[0].collation, TextCollation::NoCase);
    assert_eq!(shift_schema.index_for_column(0).unwrap().name, "shift_k");
    assert_eq!(
        query(&mut engine, "SELECT id FROM shift_t WHERE k = 'alpha';"),
        vec![vec![i(1)]]
    );

    // Views, triggers, and detail tables continue to work with collated columns.
    exec(
        &mut engine,
        "CREATE VIEW v_left AS SELECT key_col FROM left_t;
         CREATE VIEW v_left_exact AS SELECT key_col COLLATE NOCASE AS key_col FROM left_t;
         CREATE TABLE audit (id INT PRIMARY KEY, note TEXT);
         CREATE TRIGGER left_ins AFTER INSERT ON left_t FOR EACH ROW EXECUTE
            'INSERT INTO audit VALUES (1, ''ok'')';
         INSERT INTO left_t (id, key_col, low) VALUES (4, 'Trigger', 'mixed');",
    );
    assert_eq!(
        query(&mut engine, "SELECT key_col FROM v_left_exact WHERE key_col = 'trigger';"),
        vec![vec![t("Trigger")]]
    );
    assert_eq!(
        query(&mut engine, "SELECT note FROM audit;"),
        vec![vec![t("ok")]]
    );
    // Explicit outer COLLATE also works through a plain view.
    assert_eq!(
        query(
            &mut engine,
            "SELECT key_col FROM v_left WHERE key_col COLLATE NOCASE = 'trigger';",
        ),
        vec![vec![t("Trigger")]]
    );

    // Stats and zone-map indexes remain correct on collated columns.
    exec(
        &mut engine,
        "CREATE TABLE z (id INT PRIMARY KEY, s TEXT COLLATE NOCASE);
         CREATE INDEX z_s_zone ON z USING ZONEMAP (s);
         INSERT INTO z VALUES (1, 'Alpha'), (2, 'beta'), (3, 'GAMMA');
         ANALYZE TABLE z;",
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM z WHERE s = 'alpha';"),
        vec![vec![i(1)]]
    );
    assert_eq!(
        query(&mut engine, "SELECT id FROM z WHERE s >= 'B' ORDER BY id;"),
        vec![vec![i(2)], vec![i(3)]]
    );

    // History/AS OF uses collated primary key identity.
    exec(
        &mut engine,
        "CREATE TABLE hist (k TEXT PRIMARY KEY COLLATE NOCASE, v INT, WITH SYSTEM_TIME);",
    );
    exec(&mut engine, "INSERT INTO hist VALUES ('Alpha', 1);");
    let after_insert = engine.current_history_seq().unwrap();
    exec(
        &mut engine,
        "UPDATE hist SET v = 2 WHERE k = 'alpha';
         DELETE FROM hist WHERE k = 'ALPHA';",
    );
    let after_delete = engine.current_history_seq().unwrap();
    let as_of_insert = engine.scan_table_as_of("hist", after_insert).unwrap();
    assert_eq!(as_of_insert, vec![vec![t("Alpha"), i(1)]]);
    assert!(engine.scan_table_as_of("hist", after_delete).unwrap().is_empty());
    assert_eq!(engine.row_history("hist", &t("ALPHA")).unwrap().len(), 3);

    // Unsupported/locale collations fail closed everywhere.
    for sql in [
        "CREATE TABLE bad_locale (name TEXT COLLATE en_US);",
        "CREATE INDEX bad_locale_idx ON left_t (key_col COLLATE en_US);",
        "SELECT key_col COLLATE de_DE FROM left_t;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(matches!(err, SchemaError::ParseError(_)), "{sql}: {err:?}");
    }

    engine.checkpoint(&mut env).unwrap();
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "col_collation_runtime").unwrap();
    assert_eq!(
        reopened.get_table("parent").unwrap().columns[0].collation,
        TextCollation::NoCase
    );
    assert_eq!(
        query(&mut reopened, "SELECT id FROM z WHERE s = 'gamma';"),
        vec![vec![i(3)]]
    );
}

#[test]
fn collated_pk_unique_and_index_survive_fault_injected_crash_recovery() {
    use std::collections::BTreeMap;
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(9704);
    let prefix = "collate_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x5A5A_1234);

    fn ensure_schema(env: &mut SimEnv, prefix: &str) -> TableEngine<SimEnv> {
        loop {
            let mut eng = match TableEngine::open(env, prefix) {
                Ok(e) => e,
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    env.crash();
                    continue;
                }
                Err(e) => panic!("open failed: {e}"),
            };
            if eng.get_table("col_dst").is_ok() {
                return eng;
            }
            let res = eng.execute_sql(
                "CREATE TABLE col_dst (
                    id TEXT PRIMARY KEY COLLATE NOCASE,
                    email TEXT UNIQUE COLLATE NOCASE,
                    n INT
                );
                CREATE INDEX col_dst_email_idx ON col_dst (email COLLATE NOCASE);",
            );
            match res {
                Ok(_) => return eng,
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    env.crash();
                    continue;
                }
                Err(e) => panic!("ddl failed: {e}"),
            }
        }
    }

    type Oracle = BTreeMap<String, (String, String, i64)>;
    fn rows_to_map(rows: Vec<Vec<Value>>) -> Oracle {
        let mut map = BTreeMap::new();
        for row in rows {
            let (Value::Text(id), Value::Text(email), Value::Int(n)) =
                (&row[0], &row[1], &row[2])
            else {
                panic!("unexpected row shape");
            };
            map.insert(id.to_lowercase(), (id.clone(), email.clone(), *n));
        }
        map
    }
    fn verify_engine(eng: &TableEngine<SimEnv>, oracle: &Oracle) {
        let rows = eng.scan_table("col_dst").unwrap();
        let map = rows_to_map(rows);
        assert_eq!(map, *oracle);
        let schema = eng.get_table("col_dst").unwrap();
        let uniq = schema
            .indexes
            .iter()
            .find(|i| i.unique && i.column_idx == 1)
            .unwrap()
            .id;
        let nonuniq = schema
            .indexes
            .iter()
            .find(|i| !i.unique && i.column_idx == 1)
            .unwrap()
            .id;
        let mut seen_emails = std::collections::BTreeSet::new();
        for (_, (id, email, n)) in oracle {
            assert!(seen_emails.insert(email.to_lowercase()));
            // Case-variant lookups resolve through the collated PK and unique index.
            let by_pk = eng
                .get_by_pk("col_dst", &t(&id.to_uppercase()))
                .unwrap()
                .unwrap();
            assert_eq!(by_pk[0], t(id));
            assert_eq!(by_pk[2], i(*n));
            let by_uniq = eng.lookup_by_index("col_dst", uniq, &t(&email.to_uppercase())).unwrap();
            assert_eq!(by_uniq.len(), 1);
            assert_eq!(by_uniq[0][0], t(id));
            let by_nonuniq = eng
                .lookup_by_index("col_dst", nonuniq, &t(&email.to_uppercase()))
                .unwrap();
            assert_eq!(by_nonuniq.len(), 1);
            assert_eq!(by_nonuniq[0][0], t(id));
        }
    }

    let mut engine = ensure_schema(&mut env, prefix);
    let mut oracle: Oracle = BTreeMap::new();
    let mut pending: Option<Oracle> = None;
    let recover = |env: &mut SimEnv, oracle: &mut Oracle, pending: &mut Option<Oracle>| -> TableEngine<SimEnv> {
        loop {
            env.crash();
            match TableEngine::open(env, prefix) {
                Ok(reopened) => {
                    let actual = rows_to_map(reopened.scan_table("col_dst").unwrap());
                    if actual == *oracle {
                        *pending = None;
                    } else if let Some(cand) = pending.take() {
                        assert_eq!(actual, cand, "recovered rows diverged from oracle/pending");
                        *oracle = cand;
                    } else {
                        panic!("recovered rows diverged from committed oracle");
                    }
                    verify_engine(&reopened, oracle);
                    return reopened;
                }
                Err(SchemaError::Io(IoError::Interrupted)) => continue,
                Err(e) => panic!("recovery open failed: {e}"),
            }
        }
    };

    let mut seq = 0u64;
    let mut checkpoints = 0u64;
    let mut crashes = 0u64;
    for _ in 0..350 {
        let roll = rng.gen_range(100);
        if roll < 45 {
            seq += 1;
            let base = format!("Key{seq:03}");
            let id = if seq % 2 == 0 { base.to_uppercase() } else { base.clone() };
            let email = if seq % 2 == 0 {
                format!("Mail{seq:03}@X")
            } else {
                format!("mail{seq:03}@x")
            };
            let n = rng.gen_range(1000) as i64;
            let mut cand = oracle.clone();
            cand.insert(id.to_lowercase(), (id.clone(), email.clone(), n));
            pending = Some(cand);
            let res = engine.execute_sql(&format!(
                "INSERT INTO col_dst VALUES ('{}', '{}', {});",
                id, email, n
            ));
            match res {
                Ok(_) => oracle = pending.take().unwrap(),
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = recover(&mut env, &mut oracle, &mut pending);
                    crashes += 1;
                }
                Err(e) => panic!("unexpected insert error: {e}"),
            }
        } else if roll < 55 {
            // Duplicate PK/unique inserts with case variants are always rejected.
            if let Some((id, email, _n)) = oracle.values().next().cloned() {
                let variant = if id.chars().all(|c| c.is_ascii_lowercase()) {
                    id.to_uppercase()
                } else {
                    id.to_lowercase()
                };
                let res = engine.execute_sql(&format!(
                    "INSERT INTO col_dst VALUES ('{}', 'fresh{}@x', 1);",
                    variant, seq
                ));
                match res {
                    Ok(_) => panic!("duplicate PK case variant was accepted"),
                    Err(SchemaError::PrimaryKeyViolation { .. }) => {}
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected duplicate PK error: {e}"),
                }
                let res = engine.execute_sql(&format!(
                    "INSERT INTO col_dst VALUES ('fresh{}', '{}', 1);",
                    seq,
                    email.to_uppercase()
                ));
                match res {
                    Ok(_) => panic!("duplicate UNIQUE case variant was accepted"),
                    Err(SchemaError::UniqueViolation { .. }) => {}
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected duplicate UNIQUE error: {e}"),
                }
            }
        } else if roll < 75 {
            if !oracle.is_empty() {
                let key = oracle.keys().nth(rng.gen_range(oracle.len() as u64) as usize).unwrap().clone();
                let (id, email, n) = oracle.get(&key).unwrap().clone();
                let new_n = n + 1;
                let old_row = vec![t(&id), t(&email), i(n)];
                let new_row = vec![t(&id), t(&email), i(new_n)];
                let mut cand = oracle.clone();
                cand.insert(key, (id, email, new_n));
                pending = Some(cand);
                match engine.update_rows_by_pk("col_dst", vec![(old_row, new_row)]) {
                    Ok(_) => oracle = pending.take().unwrap(),
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected update error: {e}"),
                }
            }
        } else if roll < 87 {
            if !oracle.is_empty() {
                let key = oracle.keys().nth(rng.gen_range(oracle.len() as u64) as usize).unwrap().clone();
                let (id, email, n) = oracle.get(&key).unwrap().clone();
                let old_row = vec![t(&id), t(&email), i(n)];
                let mut cand = oracle.clone();
                cand.remove(&key);
                pending = Some(cand);
                match engine.delete_rows("col_dst", &[old_row]) {
                    Ok(_) => oracle = pending.take().unwrap(),
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(e) => panic!("unexpected delete error: {e}"),
                }
            }
        } else if roll < 94 {
            match engine.checkpoint(&mut env) {
                Ok(_) => checkpoints += 1,
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = recover(&mut env, &mut oracle, &mut pending);
                    crashes += 1;
                }
                Err(e) => panic!("unexpected checkpoint error: {e}"),
            }
        } else {
            engine = recover(&mut env, &mut oracle, &mut pending);
            crashes += 1;
        }
    }
    let reopened = recover(&mut env, &mut oracle, &mut pending);
    verify_engine(&reopened, &oracle);
    assert!(checkpoints > 0);
    assert!(crashes > 0);
}
