use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_pgwire::{PgClient, PgServer};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_pgwire_direct_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn connect(addr: SocketAddr) -> PgClient<TcpStream> {
    PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap()
}

fn wait_for(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        thread::sleep(Duration::from_millis(2));
    }
    panic!("condition not reached before timeout");
}

fn assert_ok(client: &mut PgClient<TcpStream>, sql: &str) {
    let result = client.query(sql).unwrap();
    assert!(result.error.is_none(), "{sql}: {:?}", result.error);
}

struct TestServer {
    server: Arc<PgServer<OsEnv>>,
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<std::io::Result<()>>>,
    dir: PathBuf,
}

impl TestServer {
    fn start(tag: &str, prefix: &str) -> (Self, Arc<Mutex<TableEngine<OsEnv>>>) {
        let dir = temp_dir(tag);
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, prefix).unwrap()));
        let server = Arc::new(
            PgServer::bind("127.0.0.1:0", Arc::clone(&engine)).unwrap(),
        );
        let addr = server.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let srv = Arc::clone(&server);
        let flag = Arc::clone(&shutdown);
        let handle = thread::spawn(move || srv.serve_with_shutdown(flag));
        (
            Self {
                server,
                addr,
                shutdown,
                handle: Some(handle),
                dir,
            },
            engine,
        )
    }

    fn metrics(&self) -> Arc<axion_metrics::Metrics> {
        self.server.metrics()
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

#[test]
fn single_connection_direct_path_transactions_search_errors_and_disconnect_accounting() {
    let (server, _) = TestServer::start("single", "direct_single");
    let metrics = server.metrics();
    let mut client = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);

    assert_ok(
        &mut client,
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, lang TEXT NOT NULL, body TEXT NOT NULL, embedding TEXT);",
    );
    assert_ok(
        &mut client,
        "INSERT INTO items VALUES (1, 10, 'en', 'quick walrus', '[1.0, 0.0]'), (2, 20, 'fr', 'slow turtle', '[0.0, 1.0]');",
    );

    // Transactions and savepoints keep PostgreSQL status semantics on the direct path.
    let begin = client.query("BEGIN;").unwrap();
    assert!(begin.error.is_none());
    assert_eq!(begin.commands, vec!["BEGIN"]);
    assert_ok(&mut client, "INSERT INTO items VALUES (3, 10, 'en', 'new walrus', '[0.5, 0.5]');");
    assert_ok(&mut client, "SAVEPOINT s1;");
    assert_ok(&mut client, "DELETE FROM items WHERE id = 3;");
    assert_ok(&mut client, "ROLLBACK TO SAVEPOINT s1;");
    let committed = client.query("COMMIT;").unwrap();
    assert!(committed.error.is_none());
    assert_eq!(committed.commands, vec!["COMMIT"]);

    // Errors still produce failure audits and leave the connection usable.
    let bad = client.query("SELECT * FROM missing_table;").unwrap();
    assert!(bad.error.is_some());
    assert_ok(&mut client, "SELECT COUNT(*) AS n FROM items;");

    // Search routing works on the direct path too.
    assert_ok(
        &mut client,
        "CREATE SEARCH INDEX items_idx ON items TEXT body VECTOR embedding METADATA lang;",
    );
    let found = client
        .query("SEARCH items_idx TEXT 'walrus' LIMIT 5;")
        .unwrap();
    assert!(found.error.is_none(), "error: {:?}", found.error);
    assert_eq!(found.rows.len(), 2);

    let queries = metrics.get("pgwire_queries_total", &[]);
    assert!(queries >= 8, "queries={queries}");
    assert_eq!(metrics.get("group_commit_jobs_total", &[]), queries);
    assert_eq!(
        metrics.get("group_commit_batches_total", &[]),
        metrics.get("group_commit_jobs_total", &[])
    );
    assert!(metrics.get("pgwire_query_errors_total", &[]) >= 1);
    assert!(server
        .server
        .audit_log()
        .entries()
        .iter()
        .any(|entry| !entry.success && entry.sql.contains("missing_table")));

    client.close().unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);

    // An uncommitted transaction is rolled back when its client disconnects.
    let mut txn_client = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);
    assert_ok(&mut txn_client, "BEGIN;");
    assert_ok(&mut txn_client, "INSERT INTO items VALUES (99, 99, 'en', 'uncommitted', '[]');");
    txn_client.close().unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);

    // Abrupt early EOF / malformed startup errors must also release the active count.
    let raw = TcpStream::connect(server.addr).unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);
    drop(raw);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);

    let mut bad_startup = TcpStream::connect(server.addr).unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);
    bad_startup.write_all(&4i32.to_be_bytes()).unwrap();
    bad_startup.flush().unwrap();
    drop(bad_startup);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);

    // Reconnecting uses the direct path again and sees only committed rows.
    let mut check = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);
    let count = check
        .query("SELECT COUNT(*) AS n FROM items WHERE id = 99;")
        .unwrap();
    assert!(count.error.is_none(), "error: {:?}", count.error);
    assert_eq!(count.rows, vec![vec![Some("0".to_string())]]);
    check.close().unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);
}

#[test]
fn direct_path_cannot_reorder_relative_to_queued_jobs() {
    let (server, engine) = TestServer::start("order", "direct_order");
    let metrics = server.metrics();

    assert_ok(
        &mut connect(server.addr),
        "CREATE TABLE counter (id INT PRIMARY KEY, v INT NOT NULL);",
    );
    // The temporary connection above drops at the end of the statement; wait until it exits.
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);

    let mut client1 = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 1);
    assert_ok(&mut client1, "INSERT INTO counter VALUES (1, 0);");

    let queries_before = metrics.get("pgwire_queries_total", &[]);
    let batches_before = metrics.get("group_commit_batches_total", &[]);
    let guard = engine.lock().unwrap();

    let metrics_thread = metrics.clone();
    let worker1 = thread::spawn(move || {
        let result = client1
            .query("DELETE FROM counter WHERE id = 1;")
            .unwrap();
        (client1, result)
    });
    // The direct-path query has marked itself in flight and is waiting on the engine lock.
    wait_for(|| {
        metrics_thread.get("group_commit_batches_total", &[]) >= batches_before + 1
    });

    let mut client2 = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 2);
    let metrics_thread = metrics.clone();
    let worker2 = thread::spawn(move || {
        let result = client2
            .query("INSERT INTO counter VALUES (1, 42);")
            .unwrap();
        (client2, result)
    });
    // The second query is queued behind the in-flight direct query.
    wait_for(|| metrics_thread.get("pgwire_queries_total", &[]) >= queries_before + 2);

    drop(guard);
    let (mut client1, result1) = worker1.join().unwrap();
    let (client2, result2) = worker2.join().unwrap();
    assert!(result1.error.is_none(), "error: {:?}", result1.error);
    assert!(result2.error.is_none(), "error: {:?}", result2.error);

    let value = client1
        .query("SELECT v FROM counter WHERE id = 1;")
        .unwrap();
    assert!(value.error.is_none(), "error: {:?}", value.error);
    // Direct delete ran first, then the queued insert; reversed order would conflict.
    assert_eq!(value.rows, vec![vec![Some("42".to_string())]]);

    client1.close().unwrap();
    client2.close().unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);
}

#[test]
fn concurrent_clients_preserve_group_commit_order_transactions_and_search() {
    let (server, engine) = TestServer::start("concurrent", "direct_concurrent");
    let metrics = server.metrics();
    let mut client1 = connect(server.addr);
    let mut client2 = connect(server.addr);
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 2);

    assert_ok(
        &mut client1,
        "CREATE TABLE docs (id INT PRIMARY KEY, lang TEXT NOT NULL, body TEXT NOT NULL, embedding TEXT);",
    );
    assert_ok(
        &mut client1,
        "INSERT INTO docs VALUES (1, 'en', 'quick walrus', '[1.0, 0.0]'), (2, 'fr', 'slow turtle', '[0.0, 1.0]');",
    );

    // Independent transactions across concurrent sessions through the committer.
    assert_ok(&mut client1, "BEGIN;");
    assert_ok(&mut client2, "BEGIN;");
    assert_ok(&mut client1, "INSERT INTO docs VALUES (3, 'en', 'first walrus', '[0.1, 0.9]');");
    assert_ok(&mut client2, "INSERT INTO docs VALUES (4, 'fr', 'second walrus', '[0.9, 0.1]');");
    let own = client1
        .query("SELECT COUNT(*) AS n FROM docs WHERE id = 3;")
        .unwrap();
    assert!(own.error.is_none());
    assert_eq!(own.rows, vec![vec![Some("1".to_string())]]);
    let other = client1
        .query("SELECT COUNT(*) AS n FROM docs WHERE id = 4;")
        .unwrap();
    assert!(other.error.is_none());
    assert_eq!(other.rows, vec![vec![Some("0".to_string())]]);
    assert_ok(&mut client1, "COMMIT;");
    assert_ok(&mut client2, "COMMIT;");
    assert_ok(
        &mut client1,
        "CREATE SEARCH INDEX docs_idx ON docs TEXT body VECTOR embedding METADATA lang;",
    );

    // Concurrent search queries from both sessions.
    let search1 = thread::spawn(move || {
        let result = client1
            .query("SEARCH docs_idx TEXT 'walrus' LIMIT 10;")
            .unwrap();
        (client1, result)
    });
    let search2 = thread::spawn(move || {
        let result = client2
            .query("SEARCH docs_idx TEXT 'turtle' LIMIT 10;")
            .unwrap();
        (client2, result)
    });
    let (mut client1, result1) = search1.join().unwrap();
    let (mut client2, result2) = search2.join().unwrap();
    assert!(result1.error.is_none(), "error: {:?}", result1.error);
    assert!(result2.error.is_none(), "error: {:?}", result2.error);
    assert_eq!(result1.rows.len(), 3);
    assert_eq!(result2.rows.len(), 1);

    // Two queued jobs on >1 active connections keep enqueue order when blocked together.
    assert_ok(&mut client1, "CREATE TABLE counter (id INT PRIMARY KEY, v INT NOT NULL);");
    assert_ok(&mut client1, "INSERT INTO counter VALUES (1, 0);");
    let queries_before = metrics.get("pgwire_queries_total", &[]);
    let guard = engine.lock().unwrap();
    let metrics_thread = metrics.clone();
    let update1 = thread::spawn(move || {
        let result = client1
            .query("DELETE FROM counter WHERE id = 1;")
            .unwrap();
        (client1, result)
    });
    wait_for(|| metrics_thread.get("pgwire_queries_total", &[]) >= queries_before + 1);
    let metrics_thread = metrics.clone();
    let update2 = thread::spawn(move || {
        let result = client2
            .query("INSERT INTO counter VALUES (1, 42);")
            .unwrap();
        (client2, result)
    });
    wait_for(|| metrics_thread.get("pgwire_queries_total", &[]) >= queries_before + 2);
    drop(guard);
    let (mut client1, result1) = update1.join().unwrap();
    let (client2, result2) = update2.join().unwrap();
    assert!(result1.error.is_none(), "error: {:?}", result1.error);
    assert!(result2.error.is_none(), "error: {:?}", result2.error);
    let value = client1
        .query("SELECT v FROM counter WHERE id = 1;")
        .unwrap();
    assert!(value.error.is_none(), "error: {:?}", value.error);
    assert_eq!(value.rows, vec![vec![Some("42".to_string())]]);

    let queries = metrics.get("pgwire_queries_total", &[]);
    assert_eq!(metrics.get("group_commit_jobs_total", &[]), queries);
    assert!(metrics.get("group_commit_batches_total", &[]) <= queries);

    client1.close().unwrap();
    client2.close().unwrap();
    wait_for(|| metrics.get("pgwire_connections_active", &[]) == 0);
}
