mod support;

use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, FaultConfig, IoError, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};
use support::*;

fn rows_to_map(rows: Vec<Vec<Value>>) -> BTreeMap<i64, Vec<OVal>> {
    let mut map = BTreeMap::new();
    for row in rows {
        let oval: Vec<OVal> = row.iter().map(OVal::from_value).collect();
        let id = oval[0]
            .as_i64()
            .unwrap_or_else(|| panic!("items id must be INT: {oval:?}"));
        map.insert(id, oval);
    }
    map
}

fn open_after_crash(env: &mut SimEnv, prefix: &str) -> TableEngine<SimEnv> {
    loop {
        match TableEngine::open(env, prefix) {
            Ok(engine) => return engine,
            Err(SchemaError::Io(IoError::Interrupted)) => {
                env.crash();
            }
            Err(err) => panic!("unexpected open error after crash: {err:?}"),
        }
    }
}

fn setup_sql(
    env: &mut SimEnv,
    mut engine: TableEngine<SimEnv>,
    prefix: &str,
    sql: &str,
) -> TableEngine<SimEnv> {
    loop {
        match engine.execute_sql(sql) {
            Ok(_) => return engine,
            Err(SchemaError::Io(IoError::Interrupted)) => {
                env.crash();
                engine = open_after_crash(env, prefix);
            }
            Err(err) => panic!("unexpected setup error for `{sql}`: {err:?}"),
        }
    }
}

fn recover(
    env: &mut SimEnv,
    prefix: &str,
    oracle: &mut BTreeMap<i64, Vec<OVal>>,
    pending: &mut Option<BTreeMap<i64, Vec<OVal>>>,
) -> TableEngine<SimEnv> {
    loop {
        env.crash();
        match TableEngine::open(env, prefix) {
            Ok(engine) => {
                let actual = rows_to_map(engine.scan_table("items").unwrap());
                if actual == *oracle {
                    *pending = None;
                } else if let Some(candidate) = pending.take() {
                    assert_eq!(
                        actual, candidate,
                        "recovered table matched neither committed oracle nor pending candidate"
                    );
                    *oracle = candidate;
                } else {
                    panic!("recovered table diverged from committed oracle");
                }
                return engine;
            }
            Err(SchemaError::Io(IoError::Interrupted)) => continue,
            Err(err) => panic!("unexpected reopen error during recovery: {err:?}"),
        }
    }
}

fn random_name(rng: &mut DeterministicRng) -> OVal {
    let names = [
        "alice", "Alice", "bob", "CAROL", "x", "100%", "a_b", "O'Brien", "Émile", "done",
    ];
    match rng.gen_range(12) {
        0 => OVal::Null,
        1 => OVal::Text("alice".to_string()),
        _ => OVal::Text(names[rng.gen_range(names.len() as u64) as usize].to_string()),
    }
}

fn random_qty(rng: &mut DeterministicRng) -> OVal {
    if rng.gen_bool(1, 6) {
        OVal::Null
    } else {
        OVal::Int(rng.gen_range(80) as i64 - 20)
    }
}

fn random_active(rng: &mut DeterministicRng) -> OVal {
    match rng.gen_range(6) {
        0 => OVal::Null,
        1 | 2 => OVal::Bool(true),
        _ => OVal::Bool(false),
    }
}

fn choose_existing(
    rng: &mut DeterministicRng,
    oracle: &BTreeMap<i64, Vec<OVal>>,
) -> Option<i64> {
    if oracle.is_empty() {
        return None;
    }
    let idx = rng.gen_range(oracle.len() as u64) as usize;
    oracle.keys().nth(idx).copied()
}

#[test]
fn sql_oracle_crash_recovery_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_1223);
    let prefix = "sql_oracle_dst";

    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0xC0DE_5A17);
    let mut engine = TableEngine::open(&mut env, prefix).unwrap();

    engine = setup_sql(
        &mut env,
        engine,
        prefix,
        "CREATE TABLE IF NOT EXISTS items (
            id INT PRIMARY KEY,
            name TEXT,
            qty INT,
            active BOOL
         );",
    );
    engine = setup_sql(
        &mut env,
        engine,
        prefix,
        "CREATE INDEX IF NOT EXISTS idx_items_name ON items (name);",
    );
    engine = setup_sql(
        &mut env,
        engine,
        prefix,
        "CREATE VIEW IF NOT EXISTS v_items AS
         SELECT id, name, qty FROM items WHERE qty >= 0;",
    );

    let mut oracle: BTreeMap<i64, Vec<OVal>> = BTreeMap::new();
    let mut pending: Option<BTreeMap<i64, Vec<OVal>>> = None;
    let mut checkpoints = 0u64;
    let mut crashes = 0u64;

    for iter in 0..320u64 {
        let roll = rng.gen_range(100);
        if roll < 38 {
            // Insert a fresh primary key (or update when the id space is full).
            let absent: Vec<i64> = (1..=40i64)
                .filter(|id| !oracle.contains_key(id))
                .collect();
            let id = if absent.is_empty() {
                None
            } else {
                Some(absent[rng.gen_range(absent.len() as u64) as usize])
            };
            if let Some(id) = id {
                let row = vec![
                    OVal::Int(id),
                    random_name(&mut rng),
                    random_qty(&mut rng),
                    random_active(&mut rng),
                ];
                let mut candidate = oracle.clone();
                candidate.insert(id, row.clone());
                pending = Some(candidate.clone());
                let sql = format!(
                    "INSERT INTO items VALUES ({}, {}, {}, {});",
                    row[0].sql(),
                    row[1].sql(),
                    row[2].sql(),
                    row[3].sql()
                );
                match engine.execute_sql(&sql) {
                    Ok(results) => {
                        match &results[0] {
                            QueryResult::Command { tag } => {
                                assert_eq!(tag, "INSERT 0 1")
                            }
                            other => panic!("unexpected insert result {other:?}"),
                        }
                        oracle = candidate;
                        pending = None;
                    }
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, prefix, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(err) => panic!("unexpected insert error at iter {iter}: {err:?}"),
                }
            }
        } else if roll < 64 {
            if let Some(id) = choose_existing(&mut rng, &oracle) {
                let row = vec![
                    OVal::Int(id),
                    random_name(&mut rng),
                    random_qty(&mut rng),
                    random_active(&mut rng),
                ];
                let mut candidate = oracle.clone();
                candidate.insert(id, row.clone());
                pending = Some(candidate.clone());
                let sql = format!(
                    "UPDATE items SET name = {}, qty = {}, active = {} WHERE id = {};",
                    row[1].sql(),
                    row[2].sql(),
                    row[3].sql(),
                    id
                );
                match engine.execute_sql(&sql) {
                    Ok(results) => {
                        match &results[0] {
                            QueryResult::Command { tag } => {
                                assert_eq!(tag, "UPDATE 1")
                            }
                            other => panic!("unexpected update result {other:?}"),
                        }
                        oracle = candidate;
                        pending = None;
                    }
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, prefix, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(err) => panic!("unexpected update error at iter {iter}: {err:?}"),
                }
            }
        } else if roll < 84 {
            if let Some(id) = choose_existing(&mut rng, &oracle) {
                let mut candidate = oracle.clone();
                candidate.remove(&id);
                pending = Some(candidate.clone());
                let sql = format!("DELETE FROM items WHERE id = {id};");
                match engine.execute_sql(&sql) {
                    Ok(results) => {
                        match &results[0] {
                            QueryResult::Command { tag } => assert_eq!(tag, "DELETE 1"),
                            other => panic!("unexpected delete result {other:?}"),
                        }
                        oracle = candidate;
                        pending = None;
                    }
                    Err(SchemaError::Io(IoError::Interrupted)) => {
                        engine = recover(&mut env, prefix, &mut oracle, &mut pending);
                        crashes += 1;
                    }
                    Err(err) => panic!("unexpected delete error at iter {iter}: {err:?}"),
                }
            }
        } else if roll < 93 {
            match engine.checkpoint(&mut env) {
                Ok(_) => checkpoints += 1,
                Err(SchemaError::Io(IoError::Interrupted)) => {
                    engine = recover(&mut env, prefix, &mut oracle, &mut pending);
                    crashes += 1;
                }
                Err(err) => panic!("unexpected checkpoint error at iter {iter}: {err:?}"),
            }
        } else {
            engine = recover(&mut env, prefix, &mut oracle, &mut pending);
            crashes += 1;
        }
    }

    // Force one durable checkpoint plus a final abrupt crash/reopen cycle.
    match engine.checkpoint(&mut env) {
        Ok(_) => checkpoints += 1,
        Err(SchemaError::Io(IoError::Interrupted)) => {
            let _ = recover(&mut env, prefix, &mut oracle, &mut pending);
            crashes += 1;
        }
        Err(err) => panic!("unexpected final checkpoint error: {err:?}"),
    }
    engine = recover(&mut env, prefix, &mut oracle, &mut pending);
    crashes += 1;
    assert!(checkpoints > 0);
    assert!(crashes > 0);

    let schema = engine.get_table("items").unwrap();
    assert!(schema.indexes.iter().any(|idx| idx.name == "idx_items_name"));
    assert_eq!(engine.list_views().unwrap(), vec!["v_items".to_string()]);

    // Build the independent oracle over the recovered state and compare SQL results,
    // including a query over the persisted view and the persisted index column.
    let mut db = OracleDb::new();
    db.create_table(
        "items",
        &[
            ("id", OType::Int),
            ("name", OType::Text),
            ("qty", OType::Int),
            ("active", OType::Bool),
        ],
    );
    for row in oracle.values() {
        db.insert("items", row.clone());
    }
    let view_query = Query::new(
        "items",
        vec![
            SelectExpr::col("id"),
            SelectExpr::col("name"),
            SelectExpr::col("qty"),
        ],
    )
    .filter(Pred::cmp("qty", CmpOp::Ge, OVal::Int(0)));
    db.create_view("v_items", view_query);

    let checks = vec![
        Query::star("items").order(OrderBy::Source("id".into()), true),
        Query::new(
            "items",
            vec![
                SelectExpr::col("id"),
                SelectExpr::col("name"),
                SelectExpr::col("qty"),
                SelectExpr::col("active"),
            ],
        )
        .filter(Pred::cmp("name", CmpOp::Eq, OVal::Text("alice".into())))
        .order_asc("id"),
        Query::new(
            "items",
            vec![SelectExpr::col("id"), SelectExpr::col("name")],
        )
        .filter(Pred::like("name", "a%", false, false))
        .order_asc("id"),
        Query::new(
            "items",
            vec![
                SelectExpr::col("id"),
                SelectExpr::col("qty"),
                SelectExpr::col("name"),
            ],
        )
        .filter(Pred::between("qty", false, OVal::Int(0), OVal::Int(30)))
        .filter(Pred::or(vec![
            Pred::is_bool("active", true, false),
            Pred::is_null("active", false),
        ]))
        .order_desc("qty")
        .order_asc("id"),
        Query::new(
            "items",
            vec![
                SelectExpr::agg(AggKind::CountStar, "n"),
                SelectExpr::agg(AggKind::Count("qty".into()), "nq"),
                SelectExpr::agg(AggKind::Count("name".into()), "nn"),
                SelectExpr::agg(AggKind::Sum("qty".into()), "sq"),
                SelectExpr::agg(AggKind::Min("qty".into()), "lo"),
                SelectExpr::agg(AggKind::Max("qty".into()), "hi"),
                SelectExpr::agg(AggKind::Avg("qty".into()), "av"),
            ],
        ),
        Query::new(
            "v_items",
            vec![
                SelectExpr::col("id"),
                SelectExpr::col("name"),
                SelectExpr::col("qty"),
            ],
        )
        .order_asc("id"),
        Query::new(
            "v_items",
            vec![SelectExpr::col("id"), SelectExpr::col("qty")],
        )
        .filter(Pred::is_null("name", true))
        .filter(Pred::cmp("qty", CmpOp::Le, OVal::Int(10)))
        .order_asc("id"),
        Query::new(
            "items",
            vec![
                SelectExpr::col("id"),
                SelectExpr::col("qty"),
            ],
        )
        .filter(Pred::cmp("qty", CmpOp::Lt, OVal::Int(100)))
        .order_asc("id")
        .limit(7)
        .offset(2),
    ];
    for q in checks {
        assert_query_matches(&mut engine, &db, &q, "post-crash oracle query");
    }
}
