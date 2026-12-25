use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_pgwire::{ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_backpressure_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct TestServer {
    server: Arc<PgServer<OsEnv>>,
    engine: Arc<Mutex<TableEngine<OsEnv>>>,
    addr: std::net::SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<std::io::Result<()>>>,
    dir: PathBuf,
}

impl TestServer {
    fn start(tag: &str, mut config: PgServerConfig) -> Self {
        let dir = temp_dir(tag);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "bp").unwrap()));
        config.max_pending_queries.get_or_insert(16);
        let server = Arc::new(
            PgServer::bind_with_config("127.0.0.1:0", Arc::clone(&engine), config).unwrap(),
        );
        let addr = server.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&shutdown);
        let srv = Arc::clone(&server);
        let handle = thread::spawn(move || srv.serve_with_shutdown(flag));
        Self {
            server,
            engine,
            addr,
            shutdown,
            handle: Some(handle),
            dir,
        }
    }

    fn connect(&self) -> PgClient<TcpStream> {
        PgClient::connect(
            TcpStream::connect(self.addr).unwrap(),
            "postgres",
            "axiondb",
            false,
        )
        .unwrap()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn wait_for(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        thread::sleep(Duration::from_millis(2));
    }
    panic!("condition not reached before timeout");
}

fn assert_ok(client: &mut PgClient<TcpStream>, sql: &str) {
    let out = client.query(sql).unwrap();
    assert!(out.error.is_none(), "{sql}: {:?}", out.error);
}

#[test]
fn queue_full_rejects_53300_audits_metrics_and_recovers() {
    let server = TestServer::start(
        "queue_full",
        PgServerConfig::default()
            .with_max_pending_queries(2)
            .with_audit_max_entries(64),
    );
    let metrics = server.server.metrics();
    let mut setup = server.connect();
    assert_ok(&mut setup, "CREATE TABLE items (id INT PRIMARY KEY, v INT);");
    assert_ok(&mut setup, "INSERT INTO items VALUES (1, 10);");
    setup.close().unwrap();

    let mut clients: Vec<_> = (0..4).map(|_| server.connect()).collect();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 4);
    let guard = server.engine.lock().unwrap();

    let queries_before = metrics.get("pgwire_queries_total", &[]);
    let handles: Vec<_> = clients
        .drain(..)
        .map(|mut client| {
            thread::spawn(move || {
                let out = client.query("SELECT v FROM items WHERE id = 1;").unwrap();
                (client, out)
            })
        })
        .collect();
    wait_for(|| {
        metrics.get("pgwire_query_queue_depth", &[]) == 2
            && metrics.get("pgwire_query_queue_rejections_total", &[("reason", "queue_full"), ("class", "normal")]) == 2
            && metrics.get("pgwire_queries_total", &[]) >= queries_before + 4
    });
    assert_eq!(metrics.get("pgwire_query_queue_limit", &[]), 2);
    drop(guard);

    let mut ok = 0usize;
    let mut rejected = 0usize;
    let mut recovered = Vec::new();
    for handle in handles {
        let (client, out) = handle.join().unwrap();
        match out.error {
            None => {
                ok += 1;
                assert_eq!(out.rows, vec![vec![Some("10".to_string())]]);
            }
            Some((code, message)) => {
                rejected += 1;
                assert_eq!(code, "53300");
                assert!(message.contains("query queue full"), "{message}");
            }
        }
        recovered.push(client);
    }
    assert_eq!((ok, rejected), (2, 2));
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 0);
    let rejected_total = metrics.get(
        "pgwire_query_queue_rejections_total",
        &[("reason", "queue_full"), ("class", "normal")],
    );
    assert_eq!(rejected_total, 2);

    let audit = server.server.audit_log();
    let entries = audit.entries();
    let failures: Vec<_> = entries.iter().filter(|entry| !entry.success).collect();
    assert_eq!(failures.len(), 2);
    for failure in failures {
        assert!(failure.detail.starts_with("53300:"), "{}", failure.detail);
        assert!(failure.sql.contains("SELECT v FROM items"));
    }

    // Queue drains and accepts new work after the overload clears.
    let mut client = recovered.pop().unwrap();
    assert_ok(&mut client, "SELECT COUNT(*) FROM items;");
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 0);
    client.close().unwrap();
    for client in recovered {
        let _ = client.close();
    }
}

#[test]
fn burst_clients_are_bounded_and_recover_without_deadlock() {
    let server = TestServer::start(
        "burst",
        PgServerConfig::default().with_max_pending_queries(4),
    );
    let metrics = server.server.metrics();
    let mut setup = server.connect();
    assert_ok(&mut setup, "CREATE TABLE burst_t (id INT PRIMARY KEY, v INT);");
    setup.close().unwrap();

    let clients: Vec<_> = (0..20).map(|_| server.connect()).collect();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 20);
    let guard = server.engine.lock().unwrap();
    let queries_before = metrics.get("pgwire_queries_total", &[]);
    let handles: Vec<_> = clients
        .into_iter()
        .map(|mut client| {
            thread::spawn(move || {
                let out = client.query("SELECT COUNT(*) FROM burst_t;").unwrap();
                let _ = client.close();
                out
            })
        })
        .collect();
    wait_for(|| {
        metrics.get("pgwire_query_queue_depth", &[]) == 4
            && metrics.get(
                "pgwire_query_queue_rejections_total",
                &[("reason", "queue_full"), ("class", "normal")],
            ) == 16
            && metrics.get("pgwire_queries_total", &[]) >= queries_before + 20
    });
    drop(guard);
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let ok = results.iter().filter(|out| out.error.is_none()).count();
    let rejected = results
        .iter()
        .filter(|out| {
            out.error
                .as_ref()
                .is_some_and(|(code, _)| code == "53300")
        })
        .count();
    assert_eq!((ok, rejected), (4, 16));
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 0);

    let mut recovery = server.connect();
    assert_ok(&mut recovery, "SELECT COUNT(*) FROM burst_t;");
    recovery.close().unwrap();
}

#[test]
fn high_service_class_precedes_low_within_queued_batch() {
    let config = PgServerConfig::default()
        .with_max_pending_queries(4)
        .with_audit_max_entries(64);
    let low_key = config
        .api_keys
        .create(
            ApiKeySpec::new("low", PgRole::Admin)
                .with_id("low")
                .with_claim("service_class", "low"),
        )
        .unwrap()
        .api_key;
    let high_key = config
        .api_keys
        .create(
            ApiKeySpec::new("high", PgRole::Admin)
                .with_id("high")
                .with_claim("service_class", "high"),
        )
        .unwrap()
        .api_key;
    let server = TestServer::start("class_priority", config);
    let metrics = server.server.metrics();

    let connect_key = |key: &str| {
        PgClient::connect_with_api_key(
            TcpStream::connect(server.addr).unwrap(),
            "postgres",
            "axiondb",
            key,
            false,
        )
        .unwrap()
    };
    let mut blockers = connect_key(&low_key);
    assert_ok(&mut blockers, "CREATE TABLE prio (id INT PRIMARY KEY, v INT);");
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);

    // Hold the engine behind a direct-path query so both classed jobs queue together
    // before the committer drains a batch.
    let guard = server.engine.lock().unwrap();
    let q0 = metrics.get("pgwire_queries_total", &[]);
    let blocker_handle = thread::spawn(move || {
        let out = blockers.query("SELECT COUNT(*) FROM prio;").unwrap();
        (blockers, out)
    });
    wait_for(|| {
        metrics.get("pgwire_queries_total", &[]) >= q0 + 1
            && metrics.get("pgwire_query_queue_depth", &[]) == 1
    });
    let mut low = connect_key(&low_key);
    let mut high = connect_key(&high_key);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 3);
    let low_handle = thread::spawn(move || {
        let out = low.query("INSERT INTO prio VALUES (1, 10);").unwrap();
        (low, out)
    });
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 2);
    let high_handle = thread::spawn(move || {
        let out = high.query("INSERT INTO prio VALUES (1, 20);").unwrap();
        (high, out)
    });
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 3);
    drop(guard);

    let (blockers, blocker_out) = blocker_handle.join().unwrap();
    assert!(blocker_out.error.is_none(), "blocker: {:?}", blocker_out.error);
    let (mut low, low_out) = low_handle.join().unwrap();
    let (_high, high_out) = high_handle.join().unwrap();
    assert!(high_out.error.is_none(), "high: {:?}", high_out.error);
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 0);
    assert_eq!(
        low_out.error.as_ref().map(|(code, _)| code.as_str()),
        Some("23505"),
        "high class should run first within the batch, then low hits the primary key"
    );
    let out = low.query("SELECT v FROM prio WHERE id = 1;").unwrap();
    assert!(out.error.is_none());
    assert_eq!(out.rows, vec![vec![Some("20".to_string())]]);
    blockers.close().unwrap();
    low.close().unwrap();
}

#[test]
fn multi_client_transactions_savepoints_search_and_audit_ring_semantics() {
    let server = TestServer::start(
        "txn_ring",
        PgServerConfig::default()
            .with_max_pending_queries(32)
            .with_audit_max_entries(32),
    );
    let metrics = server.server.metrics();
    let mut setup = server.connect();
    assert_ok(
        &mut setup,
        "CREATE TABLE queue_docs (id INT PRIMARY KEY, val INT NOT NULL, body TEXT NOT NULL);",
    );
    assert_ok(
        &mut setup,
        "CREATE SEARCH INDEX queue_docs_idx ON queue_docs TEXT body WITH (auto_refresh = true);",
    );
    setup.close().unwrap();

    let addr = server.addr;
    let workers = 8usize;
    let iters = 20usize;
    let mut handles = Vec::new();
    for worker in 0..workers {
        handles.push(thread::spawn(move || {
            let mut client = PgClient::connect(
                TcpStream::connect(addr).unwrap(),
                "postgres",
                "axiondb",
                false,
            )
            .unwrap();
            let mut searches = 0usize;
            for iter in 0..iters {
                let id = 1 + (worker as i64) * 1000 + (iter as i64) * 2;
                let discarded = id + 1;
                let body = format!("walrus needle worker{worker} iter{iter}");
                for sql in [
                    "BEGIN;".to_string(),
                    format!(
                        "INSERT INTO queue_docs VALUES ({id}, {iter}, '{body}');"
                    ),
                    "SAVEPOINT sp;".to_string(),
                    format!(
                        "INSERT INTO queue_docs VALUES ({discarded}, {iter}, 'discarded');"
                    ),
                    "ROLLBACK TO SAVEPOINT sp;".to_string(),
                    format!(
                        "UPDATE queue_docs SET val = {} WHERE id = {id};",
                        iter + 1
                    ),
                    "COMMIT;".to_string(),
                ] {
                    let out = client.query(&sql).unwrap();
                    assert!(out.error.is_none(), "{sql}: {:?}", out.error);
                }
                let out = client
                    .query(&format!(
                        "SELECT COUNT(*) FROM queue_docs WHERE id = {id};"
                    ))
                    .unwrap();
                assert!(out.error.is_none());
                assert_eq!(out.rows, vec![vec![Some("1".to_string())]]);
                if iter % 5 == 0 {
                    let out = client
                        .query("SEARCH queue_docs_idx TEXT 'walrus' LIMIT 5;")
                        .unwrap();
                    assert!(out.error.is_none(), "search: {:?}", out.error);
                    assert!(!out.rows.is_empty());
                    searches += 1;
                }
            }
            client.close().unwrap();
            searches
        }));
    }
    let searches: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(searches, workers * (iters / 5));

    let mut verify = server.connect();
    let count = verify
        .query("SELECT COUNT(*) FROM queue_docs;")
        .unwrap();
    assert!(count.error.is_none());
    assert_eq!(
        count.rows,
        vec![vec![Some((workers * iters).to_string())]]
    );
    let discarded = verify
        .query("SELECT COUNT(*) FROM queue_docs WHERE id = 2;")
        .unwrap();
    assert!(discarded.error.is_none());
    assert_eq!(discarded.rows, vec![vec![Some("0".to_string())]]);
    verify.close().unwrap();

    let audit = server.server.audit_log();
    assert_eq!(audit.max_entries(), Some(32));
    assert_eq!(audit.len(), 32);
    assert!(audit.evicted() > 0);
    let entries = audit.entries();
    assert_eq!(entries.len(), 32);
    assert!(entries.windows(2).all(|pair| pair[1].seq > pair[0].seq));
    assert!(entries.iter().all(|entry| entry.success));
    wait_for(|| metrics.get("pgwire_query_queue_depth", &[]) == 0);
    assert_eq!(metrics.get(
        "pgwire_query_queue_rejections_total",
        &[("reason", "queue_full"), ("class", "normal")],
    ), 0);
}

#[test]
fn admin_config_exposes_queue_and_audit_limits() {
    let server = TestServer::start(
        "admin_config",
        PgServerConfig::default()
            .with_max_pending_queries(7)
            .with_audit_max_entries(12),
    );
    let admin = server
        .server
        .spawn_admin_http_server("127.0.0.1:0")
        .unwrap();
    let mut stream = TcpStream::connect(admin.local_addr()).unwrap();
    stream
        .write_all(b"GET /config HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.contains("200 OK"), "{response}");
    assert!(response.contains("\"max_pending_queries\":7"), "{response}");
    assert!(response.contains("\"query_queue_depth\":0"), "{response}");
    assert!(response.contains("\"audit_max_entries\":12"), "{response}");
    assert!(response.contains("\"audit_entries\":0"), "{response}");
    assert!(response.contains("\"audit_entries_evicted\":0"), "{response}");
}
