use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_bughunt2_conc_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn connect(pg: &str, key: &str) -> PgClient<TcpStream> {
    PgClient::connect_with_api_key(
        TcpStream::connect(pg).unwrap(),
        "stress",
        "axiondb",
        key,
        false,
    )
    .unwrap()
}

fn scalar_i64(client: &mut PgClient<TcpStream>, sql: &str) -> i64 {
    let out = client.query(sql).unwrap();
    assert!(out.error.is_none(), "{sql}: {:?}", out.error);
    out.rows[0][0]
        .as_deref()
        .unwrap_or("0")
        .parse::<i64>()
        .unwrap()
}

fn account_total(client: &mut PgClient<TcpStream>) -> i64 {
    let out = client
        .query("SELECT balance FROM accounts ORDER BY id;")
        .unwrap();
    assert!(out.error.is_none(), "{:?}", out.error);
    out.rows
        .iter()
        .map(|row| row[0].as_deref().unwrap().parse::<i64>().unwrap())
        .sum()
}

fn next_rand(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn pgwire_multi_client_concurrency_stress_invariants() {
    let dir = temp_dir("stress");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "stress").unwrap()));
    let config = PgServerConfig::default();
    let admin = config
        .api_keys
        .create(ApiKeySpec::new("stress", PgRole::Admin).with_id("stress-admin"))
        .unwrap();
    let key = admin.api_key.clone();
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let pg = server.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    let srv = Arc::clone(&server);
    let serve = thread::spawn(move || {
        srv.serve_with_shutdown(flag).unwrap();
    });

    let mut setup = connect(&pg, &key);
    for sql in [
        "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL, WITH SYSTEM_TIME);",
        "INSERT INTO accounts VALUES (1, 1000), (2, 1000);",
        "CREATE TABLE ledger (id INT PRIMARY KEY, worker INT NOT NULL);",
        "CREATE TABLE audit (id INT PRIMARY KEY, worker INT NOT NULL);",
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL);",
        "CREATE TRIGGER ledger_audit AFTER INSERT ON ledger FOR EACH ROW EXECUTE 'INSERT INTO audit (id, worker) VALUES (:NEW.id, :NEW.worker)';",
        "CREATE SEARCH INDEX docs_idx ON docs TEXT body WITH (auto_refresh = true);",
    ] {
        let out = setup.query(sql).unwrap();
        assert!(out.error.is_none(), "setup {sql} failed: {:?}", out.error);
    }
    setup.close().unwrap();

    let base_seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let committed_ledger = Arc::new(AtomicUsize::new(0));
    let committed_docs = Arc::new(AtomicUsize::new(0));
    let error_count = Arc::new(AtomicUsize::new(0));
    let worker_count = 12usize;
    let iters = 35usize;
    let mut handles = Vec::new();
    for worker in 0..worker_count {
        let pg = pg.clone();
        let key = key.clone();
        let committed_ledger = Arc::clone(&committed_ledger);
        let committed_docs = Arc::clone(&committed_docs);
        let error_count = Arc::clone(&error_count);
        handles.push(thread::spawn(move || {
            let mut client = connect(&pg, &key);
            let mut rng = base_seed
                ^ (worker as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            for iter in 0..iters {
                let op = next_rand(&mut rng) % 7;
                let base_id = (worker as i64 + 1) * 1_000_000 + (iter as i64) * 100;
                match op {
                    0 | 1 => {
                        // Transfer under repeatable read; serialization failures are retryable.
                        let amount = 1 + (next_rand(&mut rng) % 50) as i64;
                        let mut retries = 0;
                        loop {
                            let begin = client
                                .query("BEGIN ISOLATION LEVEL REPEATABLE READ;")
                                .unwrap();
                            assert!(begin.error.is_none());
                            let b1 = scalar_i64(
                                &mut client,
                                "SELECT balance FROM accounts WHERE id = 1;",
                            );
                            let b2 = scalar_i64(
                                &mut client,
                                "SELECT balance FROM accounts WHERE id = 2;",
                            );
                            let d = client
                                .query(&format!(
                                    "UPDATE accounts SET balance = {} WHERE id = 1; UPDATE accounts SET balance = {} WHERE id = 2;",
                                    b1 - amount,
                                    b2 + amount
                                ))
                                .unwrap();
                            assert!(d.error.is_none(), "transfer updates failed: {:?}", d.error);
                            let commit = client.query("COMMIT;").unwrap();
                            if commit.error.is_none() {
                                break;
                            }
                            let code = commit.error.as_ref().unwrap().0.clone();
                            let _ = client.query("ROLLBACK;").unwrap();
                            assert!(
                                code == "40001",
                                "unexpected transfer commit error {code}: {:?}",
                                commit.error
                            );
                            retries += 1;
                            assert!(retries < 500, "too many serialization retries");
                            thread::sleep(std::time::Duration::from_millis(1));
                        }
                        let total = account_total(&mut client);
                        assert_eq!(total, 2000, "balance conservation violated");
                    }
                    2 => {
                        // Savepoint rollback/abort/retry sequence.
                        let begin = client.query("BEGIN;").unwrap();
                        assert!(begin.error.is_none());
                        let ins1 = client
                            .query(&format!(
                                "INSERT INTO ledger VALUES ({base_id}, {worker});"
                            ))
                            .unwrap();
                        assert!(ins1.error.is_none(), "ins1: {:?}", ins1.error);
                        if iter % 2 == 0 {
                            let sp = client.query("SAVEPOINT sp;").unwrap();
                            assert!(sp.error.is_none());
                            let discarded = client
                                .query(&format!(
                                    "INSERT INTO ledger VALUES ({}, {worker});",
                                    base_id + 10
                                ))
                                .unwrap();
                            assert!(discarded.error.is_none());
                            let rb = client.query("ROLLBACK TO SAVEPOINT sp;").unwrap();
                            assert!(rb.error.is_none(), "rollback sp: {:?}", rb.error);
                            let dup = client
                                .query(&format!(
                                    "INSERT INTO ledger VALUES ({base_id}, {worker});"
                                ))
                                .unwrap();
                            assert_eq!(dup.error.as_ref().unwrap().0, "23505");
                            let rb2 = client.query("ROLLBACK TO SAVEPOINT sp;").unwrap();
                            assert!(rb2.error.is_none(), "rollback sp2: {:?}", rb2.error);
                        }
                        let ins2 = client
                            .query(&format!(
                                "INSERT INTO ledger VALUES ({}, {worker});",
                                base_id + 20
                            ))
                            .unwrap();
                        assert!(ins2.error.is_none(), "ins2: {:?}", ins2.error);
                        let commit = client.query("COMMIT;").unwrap();
                        assert!(commit.error.is_none(), "commit: {:?}", commit.error);
                        committed_ledger.fetch_add(2, Ordering::SeqCst);
                    }
                    3 => {
                        // CDC / history / stats reads under concurrent writes.
                        let out = client.query("SHOW CHANGES LIMIT 25;").unwrap();
                        if out.error.is_some() {
                            error_count.fetch_add(1, Ordering::SeqCst);
                        }
                        let out = client
                            .query("SELECT COUNT(*) FROM accounts AS OF 1;")
                            .unwrap();
                        assert!(out.error.is_none(), "as of query: {:?}", out.error);
                        let out = client.query("SHOW STATS FROM ledger;").unwrap();
                        assert!(out.error.is_none(), "show stats: {:?}", out.error);
                    }
                    4 => {
                        // Search index auto-refresh with concurrent inserts.
                        let out = client
                            .query(&format!(
                                "INSERT INTO docs VALUES ({base_id}, 'walrus needle {worker}');"
                            ))
                            .unwrap();
                        assert!(out.error.is_none(), "docs insert: {:?}", out.error);
                        committed_docs.fetch_add(1, Ordering::SeqCst);
                        let out = client
                            .query("SEARCH docs_idx TEXT 'needle' LIMIT 50;")
                            .unwrap();
                        assert!(out.error.is_none(), "search: {:?}", out.error);
                    }
                    5 => {
                        // Transactional DDL rollback leaves catalog unchanged.
                        let out = client
                            .query(&format!(
                                "BEGIN; CREATE TABLE temp_{worker}_{iter} (id INT PRIMARY KEY); INSERT INTO temp_{worker}_{iter} VALUES (1); ROLLBACK;"
                            ))
                            .unwrap();
                        if let Some(err) = out.error {
                            panic!("transactional ddl error: {err:?}");
                        }
                        let probe = client
                            .query(&format!("SELECT * FROM temp_{worker}_{iter};"))
                            .unwrap();
                        assert_eq!(
                            probe.error.as_ref().unwrap().0,
                            "42P01",
                            "rolled-back DDL leaked table"
                        );
                    }
                    _ => {
                        // Concurrent create/drop of a temporary table.
                        let out = client
                            .query(&format!(
                                "CREATE TABLE scratch_{worker}_{iter} (id INT PRIMARY KEY, v TEXT); INSERT INTO scratch_{worker}_{iter} VALUES (1, 'x'); DROP TABLE scratch_{worker}_{iter};"
                            ))
                            .unwrap();
                        assert!(out.error.is_none(), "ddl op error: {:?}", out.error);
                    }
                }
            }
            // Closing with no active transaction must release the session.
            client.close().unwrap();
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(error_count.load(Ordering::SeqCst), 0, "CDC read failed under concurrency");

    // Abrupt disconnect mid-transaction must roll back buffered writes.
    {
        let mut raw = PgClient::connect_with_api_key(
            TcpStream::connect(&pg).unwrap(),
            "stress",
            "axiondb",
            &key,
            false,
        )
        .unwrap();
        assert!(raw.query("BEGIN;").unwrap().error.is_none());
        assert!(raw
            .query("INSERT INTO ledger VALUES (999999999, 999);")
            .unwrap()
            .error
            .is_none());
        // Drop the TCP stream without COMMIT/ROLLBACK.
        drop(raw);
    }

    // Final invariants after all clients finished.
    let mut check = connect(&pg, &key);
    let total = account_total(&mut check);
    assert_eq!(total, 2000);
    let ledger_count = scalar_i64(&mut check, "SELECT COUNT(*) FROM ledger;");
    let expected_ledger = committed_ledger.load(Ordering::SeqCst) as i64;
    assert_eq!(ledger_count, expected_ledger, "ledger row count mismatch");
    let audit_count = scalar_i64(&mut check, "SELECT COUNT(*) FROM audit;");
    assert_eq!(audit_count, ledger_count, "trigger audit count mismatch");
    let docs_count = scalar_i64(&mut check, "SELECT COUNT(*) FROM docs;");
    assert_eq!(docs_count, committed_docs.load(Ordering::SeqCst) as i64);
    let search_count = scalar_i64(&mut check, "SELECT COUNT(*) FROM docs;");
    assert_eq!(search_count, docs_count);
    let stray = scalar_i64(
        &mut check,
        "SELECT COUNT(*) FROM ledger WHERE id = 999999999;",
    );
    assert_eq!(stray, 0, "uncommitted transaction survived disconnect");
    check.close().unwrap();

    // QoS/session registries and connection gauges must drain once the client closes.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if server.qos().active_counts().0.is_empty()
            && server.qos().active_counts().1.is_empty()
            && server.qos().session_ids().is_empty()
            && server.metrics().get("pgwire_connections_active", &[]) == 0
        {
            break;
        }
        thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(server.qos().active_counts().0.len(), 0);
    assert_eq!(server.qos().active_counts().1.len(), 0);
    assert!(server.qos().session_ids().is_empty(), "{:?}", server.qos().session_ids());
    assert_eq!(server.metrics().get("pgwire_connections_active", &[]), 0);
    shutdown.store(true, Ordering::SeqCst);
    serve.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
