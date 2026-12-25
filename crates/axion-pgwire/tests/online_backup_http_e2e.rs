use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_backup::{restore_backup, verify_backup, BackupPhase, BackupProgress, RestoreOptions};
use axion_crypto::{CryptoKey, EncryptedEnv, InMemoryKeyProvider, KeyProvider};
use axion_hal::{Environment, OsEnv};
use axion_pgwire::{OnlineBackupConfig, PgClient, PgServer, PgServerConfig};
use axion_schema::{QueryResult, TableEngine, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_online_backup_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http_request(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: &str) -> String {
    let auth = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
}

fn response_body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

fn item_ids<E: Environment>(engine: &mut TableEngine<E>) -> Vec<i64> {
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(id) => id,
                other => panic!("unexpected id {other:?}"),
            })
            .collect(),
        _ => panic!("expected rows"),
    }
}

fn start_server<E: Environment + Send + Sync + 'static>(
    engine: Arc<Mutex<TableEngine<E>>>,
    config: PgServerConfig,
) -> (Arc<PgServer<E>>, String, SocketAddr, Arc<AtomicBool>, thread::JoinHandle<()>)
where
    E::File: Send,
{
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let pg_addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();
    let shutdown = Arc::new(AtomicBool::new(false));
    let worker = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let handle = thread::spawn(move || {
        worker.serve_with_shutdown(flag).unwrap();
    });
    (server, pg_addr.to_string(), admin_addr, shutdown, handle)
}

fn stop_server(shutdown: Arc<AtomicBool>, handle: thread::JoinHandle<()>) {
    shutdown.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn online_backup_running_server_locks_queries_and_restores_incremental_chain() {
    let base = temp_dir("running");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let restore_dir = base.join("restore");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(
            OnlineBackupConfig::new(&repo_dir)
                .with_incremental(true)
                .with_source_data_dir(&data_dir),
        );
    let (server, pg_addr, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let mut client = PgClient::connect(
        TcpStream::connect(&pg_addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    client
        .query("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    client
        .query("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
        .unwrap();

    // Admin backup acquires the same engine mutex as SQL execution: while an exclusive
    // operation holds the lock, both POST /backups and a SQL query wait for it.
    let holder_server = Arc::clone(&server);
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let holder = thread::spawn(move || {
        holder_server
            .run_exclusive(|_engine| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
    });
    started_rx.recv().unwrap();

    let (backup_tx, backup_rx) = mpsc::channel();
    let backup_thread = thread::spawn(move || {
        let response = http_request(
            admin_addr,
            "POST",
            "/backups",
            Some("admin-secret"),
            r#"{"incremental":false}"#,
        );
        backup_tx.send(response).unwrap();
    });
    let query_addr = pg_addr.clone();
    let (query_tx, query_rx) = mpsc::channel();
    let query_thread = thread::spawn(move || {
        let mut blocked_client = PgClient::connect(
            TcpStream::connect(&query_addr).unwrap(),
            "postgres",
            "axiondb",
            false,
        )
        .unwrap();
        let result = blocked_client.query("SELECT id FROM items ORDER BY id;").unwrap();
        query_tx.send(result.error.is_none()).unwrap();
    });
    thread::sleep(Duration::from_millis(80));
    assert!(backup_rx.try_recv().is_err(), "backup bypassed engine mutex");
    assert!(query_rx.try_recv().is_err(), "query bypassed engine mutex");
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    let first = backup_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(query_rx.recv_timeout(Duration::from_secs(10)).unwrap());
    backup_thread.join().unwrap();
    query_thread.join().unwrap();
    assert!(
        first.starts_with("HTTP/1.1 201 Created"),
        "unexpected backup response: {first}"
    );
    let first_body = response_body(&first);
    assert!(first_body.contains("\"backup_id\":1"), "{first_body}");
    assert!(first_body.contains("\"kind\":\"full\""), "{first_body}");
    assert!(first_body.contains("\"checkpoint_lsn\":"), "{first_body}");
    assert!(first_body.contains("\"backup_lsn\":"), "{first_body}");
    assert!(first_body.contains("\"files\":"), "{first_body}");
    assert!(first_body.contains("\"blobs_written\":"), "{first_body}");
    assert!(first_body.contains("\"blobs_reused\":"), "{first_body}");

    // Insert while the server is serving queries, then take an incremental backup while an
    // active client query loop is running.
    client
        .query("INSERT INTO items VALUES (3, 'gamma');")
        .unwrap();
    let stop_queries = Arc::new(AtomicBool::new(false));
    let query_stop = Arc::clone(&stop_queries);
    let query_addr = pg_addr.clone();
    let query_loop = thread::spawn(move || {
        let mut reader = PgClient::connect(
            TcpStream::connect(&query_addr).unwrap(),
            "postgres",
            "axiondb",
            false,
        )
        .unwrap();
        while !query_stop.load(Ordering::SeqCst) {
            let out = reader.query("SELECT id FROM items ORDER BY id;").unwrap();
            assert!(out.error.is_none(), "query failed during online backup");
            thread::sleep(Duration::from_millis(5));
        }
    });
    let second = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), "");
    stop_queries.store(true, Ordering::SeqCst);
    query_loop.join().unwrap();
    assert!(
        second.starts_with("HTTP/1.1 201 Created"),
        "unexpected incremental response: {second}"
    );
    let second_body = response_body(&second);
    assert!(second_body.contains("\"backup_id\":2"), "{second_body}");
    assert!(
        second_body.contains("\"kind\":\"incremental\""),
        "{second_body}"
    );

    let listed = http_request(admin_addr, "GET", "/backups", Some("admin-secret"), "");
    assert!(listed.starts_with("HTTP/1.1 200 OK"), "{listed}");
    let listed_body = response_body(&listed);
    let first_pos = listed_body.find("\"backup_id\":1").unwrap();
    let second_pos = listed_body.find("\"backup_id\":2").unwrap();
    assert!(first_pos < second_pos, "backups not sorted: {listed_body}");
    assert!(listed_body.contains("\"kind\":\"full\""));
    assert!(listed_body.contains("\"kind\":\"incremental\""));

    assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 2);
    assert_eq!(server.metrics().get("pgwire_online_backup_failures_total", &[]), 0);
    let audit = http_request(admin_addr, "GET", "/audit", Some("admin-secret"), "");
    assert!(audit.contains("created full online backup 1"));
    assert!(audit.contains("created incremental online backup 2"));
    assert!(!audit.contains("admin-secret"));

    client.close().unwrap();
    stop_server(shutdown, worker);

    // Offline verification and restore from the online-created repository.
    let mut repo_env = OsEnv::new(repo_dir.clone()).unwrap();
    let verified = verify_backup(&mut repo_env, "", None, None).unwrap();
    assert_eq!(verified.backup_id, 2);
    let mut restore_env = OsEnv::new(restore_dir.clone()).unwrap();
    let report = restore_backup(
        &mut repo_env,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    assert_eq!(report.backup_id, 2);
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2, 3]);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_rejects_active_tx_and_enforces_auth_and_errors() {
    let base = temp_dir("errors");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(OnlineBackupConfig::new(&repo_dir));
    let (server, pg_addr, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let unauthorized = http_request(admin_addr, "POST", "/backups", None, "");
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"));
    let wrong = http_request(admin_addr, "POST", "/backups", Some("wrong"), "");
    assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"));
    let wrong_get = http_request(admin_addr, "GET", "/backups", None, "");
    assert!(wrong_get.starts_with("HTTP/1.1 401 Unauthorized"));

    let mut client = PgClient::connect(
        TcpStream::connect(&pg_addr).unwrap(),
        "postgres",
        "axiondb",
        false,
    )
    .unwrap();
    client
        .query("CREATE TABLE items (id INT PRIMARY KEY);")
        .unwrap();
    client.query("BEGIN;").unwrap();
    client.query("INSERT INTO items VALUES (1);").unwrap();
    let active_tx = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), "");
    assert!(
        active_tx.starts_with("HTTP/1.1 409 Conflict"),
        "unexpected response: {active_tx}"
    );
    let active_body = response_body(&active_tx);
    assert!(active_body.contains("transaction is active"), "{active_body}");
    assert_eq!(
        server.metrics().get("pgwire_online_backup_failures_total", &[]),
        1
    );
    client.query("ROLLBACK;").unwrap();

    for body in [
        r#"{"extra":true}"#,
        r#"{"incremental":"yes"}"#,
        r#"{"incremental":1}"#,
        "not-json",
    ] {
        let response = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), body);
        assert!(
            response.starts_with("HTTP/1.1 400 Bad Request"),
            "body {body} yielded {response}"
        );
    }
    let created = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), "");
    assert!(created.starts_with("HTTP/1.1 201 Created"), "{created}");
    assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 1);
    let method = http_request(admin_addr, "PUT", "/backups", Some("admin-secret"), "");
    assert!(method.starts_with("HTTP/1.1 405 Method Not Allowed"), "{method}");

    // No-config server: POST /backups -> 400, GET /backups -> 404.
    let plain_data = base.join("plain");
    let env = OsEnv::new(plain_data).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    let plain_server = Arc::new(
        PgServer::bind_with_config(
            "127.0.0.1:0",
            engine,
            PgServerConfig::default().with_admin_token("token"),
        )
        .unwrap(),
    );
    let admin = plain_server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();
    let no_config_post = http_request(admin_addr, "POST", "/backups", Some("token"), "");
    assert!(
        no_config_post.starts_with("HTTP/1.1 400 Bad Request"),
        "{no_config_post}"
    );
    assert!(response_body(&no_config_post).contains("not configured"));
    let no_config_get = http_request(admin_addr, "GET", "/backups", Some("token"), "");
    assert!(
        no_config_get.starts_with("HTTP/1.1 404 Not Found"),
        "{no_config_get}"
    );

    // Repository open failure -> 500 with a safe error body.
    let repo_file = base.join("repo_file");
    std::fs::write(&repo_file, b"not a dir").unwrap();
    let bad_data = base.join("bad_data");
    let env = OsEnv::new(bad_data).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    let bad_server = Arc::new(
        PgServer::bind_with_config(
            "127.0.0.1:0",
            engine,
            PgServerConfig::default()
                .with_admin_token("safe-token")
                .with_online_backup(OnlineBackupConfig::new(&repo_file)),
        )
        .unwrap(),
    );
    let admin = bad_server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let failed = http_request(
        admin.local_addr(),
        "POST",
        "/backups",
        Some("safe-token"),
        "",
    );
    assert!(
        failed.starts_with("HTTP/1.1 500 Internal Server Error"),
        "{failed}"
    );
    assert!(!failed.contains("safe-token"));
    assert!(response_body(&failed).contains("error"));

    client.close().unwrap();
    stop_server(shutdown, worker);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_encrypted_data_dir_with_encrypted_backup_and_provider() {
    let base = temp_dir("encrypted");
    let data_dir = base.join("data");
    let repo_raw = base.join("repo_raw");
    let repo_provider = base.join("repo_provider");
    let restore_dir = base.join("restore");
    let data_key: CryptoKey = [0x11; 32];
    let backup_key: CryptoKey = [0x22; 32];

    // Owned encrypted source environment + raw 32-byte encrypted backup key.
    {
        let env = EncryptedEnv::new(OsEnv::new(data_dir.clone()).unwrap(), data_key);
        let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
        {
            let mut guard = engine.lock().unwrap();
            guard
                .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
                .unwrap();
            guard
                .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
                .unwrap();
        }
        let config = PgServerConfig::default()
            .with_admin_token("admin-secret")
            .with_online_backup(
                OnlineBackupConfig::new(&repo_raw)
                    .with_key(backup_key)
                    .with_source_data_dir(&data_dir)
                    .with_source_data_key(data_key),
            );
        let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
        let response = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), "");
        assert!(response.starts_with("HTTP/1.1 201 Created"), "{response}");
        let listed = http_request(admin_addr, "GET", "/backups", Some("admin-secret"), "");
        assert!(listed.starts_with("HTTP/1.1 200 OK"), "{listed}");
        assert!(response_body(&listed).contains("\"encrypted\":true"));
        assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 1);
        stop_server(shutdown, worker);
    }

    // Restore into an encrypted data dir using the backup key.
    let mut repo_env = OsEnv::new(repo_raw.clone()).unwrap();
    let restore_os = OsEnv::new(restore_dir.clone()).unwrap();
    let mut restore_env = EncryptedEnv::new(restore_os, data_key);
    let report = restore_backup(
        &mut repo_env,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions {
            key: Some(backup_key),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(report.backup_id, 1);
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
    // Wrong backup key fails verification/listing.
    let wrong = verify_backup(&mut repo_env, "", None, Some(&[0x33; 32]));
    assert!(wrong.is_err());

    // Envelope KeyProvider backup encryption + provider-aware listing.
    let provider = Arc::new(InMemoryKeyProvider::new("k1", [0x44; 32]));
    let dyn_provider: Arc<dyn KeyProvider> = provider.clone();
    {
        let env = EncryptedEnv::new(OsEnv::new(data_dir.clone()).unwrap(), data_key);
        let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
        let config = PgServerConfig::default()
            .with_admin_token("admin-secret")
            .with_online_backup(
                OnlineBackupConfig::new(&repo_provider)
                    .with_key_provider(Arc::clone(&dyn_provider)),
            );
        let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
        let response = http_request(
            admin_addr,
            "POST",
            "/backups",
            Some("admin-secret"),
            r#"{"incremental":true}"#,
        );
        assert!(response.starts_with("HTTP/1.1 201 Created"), "{response}");
        let listed = http_request(admin_addr, "GET", "/backups", Some("admin-secret"), "");
        assert!(listed.starts_with("HTTP/1.1 200 OK"), "{listed}");
        assert!(response_body(&listed).contains("\"backup_id\":1"));
        assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 1);
        stop_server(shutdown, worker);
    }
    let mut repo_env = OsEnv::new(repo_provider).unwrap();
    let restore_os = OsEnv::new(base.join("restore_provider")).unwrap();
    let mut restore_env = EncryptedEnv::new(restore_os, data_key);
    restore_backup(
        &mut repo_env,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions {
            key: None,
            key_provider: Some(dyn_provider),
            ..Default::default()
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_supports_non_owned_engine_via_source_data_dir() {
    let base = temp_dir("non_owned");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let mut env = OsEnv::new(data_dir.clone()).unwrap();
    let mut engine = TableEngine::open(&mut env, "axion").unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (7, 'seven');")
        .unwrap();
    let engine = Arc::new(Mutex::new(engine));
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(OnlineBackupConfig::new(&repo_dir).with_source_data_dir(&data_dir));
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
    let response = http_request(admin_addr, "POST", "/backups", Some("admin-secret"), "");
    assert!(response.starts_with("HTTP/1.1 201 Created"), "{response}");
    assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 1);
    stop_server(shutdown, worker);

    let mut repo_env = OsEnv::new(repo_dir).unwrap();
    let mut target_env = OsEnv::new(base.join("restore")).unwrap();
    restore_backup(
        &mut repo_env,
        "",
        &mut target_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![7]);
    let _ = std::fs::remove_dir_all(&base);
}


fn json_u64_field(body: &str, field: &str) -> u64 {
    let needle = format!("\"{field}\":");
    let start = body
        .find(&needle)
        .unwrap_or_else(|| panic!("missing {field} in {body}"))
        + needle.len();
    let digits: String = body[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits
        .parse()
        .unwrap_or_else(|_| panic!("invalid {field} in {body}"))
}

fn wait_job_state(admin_addr: SocketAddr, token: &str, id: u64, state: &str) -> String {
    let path = format!("/backups/jobs/{id}");
    for _ in 0..1000 {
        let response = http_request(admin_addr, "GET", &path, Some(token), "");
        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "unexpected job response: {response}"
        );
        let body = response_body(&response);
        if body.contains(&format!("\"state\":\"{state}\"")) {
            return body.to_string();
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("job {id} did not reach state {state}");
}

#[test]
fn online_backup_async_jobs_progress_restore_retention_and_errors() {
    let base = temp_dir("async");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let restore_dir = base.join("restore");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    {
        let mut guard = engine.lock().unwrap();
        guard
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        guard
            .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
    }
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(
            OnlineBackupConfig::new(&repo_dir)
                .with_incremental(true)
                .with_max_job_history(2),
        );
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    for (method, path) in [
        ("GET", "/backups/jobs"),
        ("GET", "/backups/jobs/1"),
        ("POST", "/backups/jobs/1/cancel"),
        ("POST", "/backups"),
    ] {
        let response = http_request(admin_addr, method, path, None, "");
        assert!(
            response.starts_with("HTTP/1.1 401 Unauthorized"),
            "{method} {path} yielded {response}"
        );
    }
    let wrong = http_request(
        admin_addr,
        "GET",
        "/backups/jobs",
        Some("wrong"),
        "",
    );
    assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"), "{wrong}");

    let missing = http_request(
        admin_addr,
        "GET",
        "/backups/jobs/999",
        Some("admin-secret"),
        "",
    );
    assert!(missing.starts_with("HTTP/1.1 404 Not Found"), "{missing}");
    let missing_cancel = http_request(
        admin_addr,
        "POST",
        "/backups/jobs/999/cancel",
        Some("admin-secret"),
        "",
    );
    assert!(
        missing_cancel.starts_with("HTTP/1.1 404 Not Found"),
        "{missing_cancel}"
    );
    let invalid_id = http_request(
        admin_addr,
        "GET",
        "/backups/jobs/not-a-number",
        Some("admin-secret"),
        "",
    );
    assert!(
        invalid_id.starts_with("HTTP/1.1 400 Bad Request"),
        "{invalid_id}"
    );

    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("admin-secret"),
        r#"{"incremental":false,"async":true}"#,
    );
    assert!(
        submitted.starts_with("HTTP/1.1 202 Accepted"),
        "{submitted}"
    );
    let submitted_body = response_body(&submitted);
    assert_eq!(json_u64_field(submitted_body, "job_id"), 1);
    assert!(submitted_body.contains("\"state\":\"queued\""), "{submitted_body}");
    assert!(
        submitted_body.contains(&format!("\"location\":\"{}\"", repo_dir.display())),
        "{submitted_body}"
    );
    let done = wait_job_state(admin_addr, "admin-secret", 1, "succeeded");
    assert!(done.contains("\"phase\":\"complete\""), "{done}");
    assert!(json_u64_field(&done, "files") >= 1, "{done}");
    assert!(json_u64_field(&done, "bytes") > 0, "{done}");
    assert!(json_u64_field(&done, "blobs_written") >= 1, "{done}");
    assert!(done.contains("\"result\":{\"backup_id\":1"), "{done}");
    assert!(!done.contains("\"started_at_ms\":null"), "{done}");
    assert!(!done.contains("\"finished_at_ms\":null"), "{done}");
    assert!(done.contains("\"error\":null"), "{done}");

    let listed_jobs = http_request(
        admin_addr,
        "GET",
        "/backups/jobs",
        Some("admin-secret"),
        "",
    );
    assert!(listed_jobs.starts_with("HTTP/1.1 200 OK"), "{listed_jobs}");
    assert!(response_body(&listed_jobs).contains("\"job_id\":1"));

    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_jobs_created_total", &[]),
        1
    );
    assert_eq!(
        server.metrics().get(
            "pgwire_online_backup_jobs_completed_total",
            &[("state", "succeeded")]
        ),
        1
    );
    assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 1);
    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_failures_total", &[]),
        0
    );
    let audit = http_request(admin_addr, "GET", "/audit", Some("admin-secret"), "");
    assert!(audit.contains("online backup job 1 succeeded"), "{audit}");
    assert!(!audit.contains("admin-secret"));

    let cancel_done = http_request(
        admin_addr,
        "POST",
        "/backups/jobs/1/cancel",
        Some("admin-secret"),
        "",
    );
    assert!(
        cancel_done.starts_with("HTTP/1.1 409 Conflict"),
        "{cancel_done}"
    );

    // Job retention cap keeps the newest records and monotonically increasing IDs.
    for expected_id in [2u64, 3u64] {
        let response = http_request(
            admin_addr,
            "POST",
            "/backups",
            Some("admin-secret"),
            r#"{"incremental":true,"async":true}"#,
        );
        assert!(response.starts_with("HTTP/1.1 202 Accepted"), "{response}");
        assert_eq!(json_u64_field(response_body(&response), "job_id"), expected_id);
        let done = wait_job_state(admin_addr, "admin-secret", expected_id, "succeeded");
        assert!(
            done.contains(&format!("\"backup_id\":{expected_id}")),
            "{done}"
        );
    }
    let jobs_after = http_request(
        admin_addr,
        "GET",
        "/backups/jobs",
        Some("admin-secret"),
        "",
    );
    let jobs_body = response_body(&jobs_after);
    assert_eq!(jobs_body.matches("\"job_id\":").count(), 2, "{jobs_body}");
    assert!(jobs_body.contains("\"job_id\":3"), "{jobs_body}");
    assert!(jobs_body.contains("\"job_id\":2"), "{jobs_body}");
    assert!(!jobs_body.contains("\"job_id\":1,"), "{jobs_body}");
    let pruned = http_request(
        admin_addr,
        "GET",
        "/backups/jobs/1",
        Some("admin-secret"),
        "",
    );
    assert!(pruned.starts_with("HTTP/1.1 404 Not Found"), "{pruned}");

    stop_server(shutdown, worker);

    let mut repo_env = OsEnv::new(repo_dir.clone()).unwrap();
    let mut restore_env = OsEnv::new(restore_dir.clone()).unwrap();
    let report = restore_backup(
        &mut repo_env,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    assert_eq!(report.backup_id, 3);
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_async_cancel_mid_backup_leaves_no_manifest() {
    let base = temp_dir("cancel");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    {
        let mut guard = engine.lock().unwrap();
        guard
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        guard
            .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
    }
    let (seen_tx, seen_rx) = mpsc::channel::<BackupProgress>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let triggered = AtomicBool::new(false);
    let hook = Arc::new(move |progress: &BackupProgress| {
        if progress.phase == BackupPhase::Copying
            && progress.files >= 1
            && !triggered.swap(true, Ordering::SeqCst)
        {
            let _ = seen_tx.send(progress.clone());
            let _ = release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
    });
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(OnlineBackupConfig::new(&repo_dir).with_progress_hook(hook));
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("admin-secret"),
        r#"{"async":true}"#,
    );
    assert!(
        submitted.starts_with("HTTP/1.1 202 Accepted"),
        "{submitted}"
    );
    let job_id = json_u64_field(response_body(&submitted), "job_id");
    let progress = seen_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("backup did not report progress");
    assert!(progress.files >= 1);
    assert!(progress.bytes > 0);
    assert!(progress.blobs_written >= 1);

    let running = http_request(
        admin_addr,
        "GET",
        &format!("/backups/jobs/{job_id}"),
        Some("admin-secret"),
        "",
    );
    assert!(running.starts_with("HTTP/1.1 200 OK"), "{running}");
    let running_body = response_body(&running);
    assert!(running_body.contains("\"state\":\"running\""), "{running_body}");
    assert!(running_body.contains("\"phase\":\"copying\""), "{running_body}");
    assert!(
        json_u64_field(running_body, "files") >= 1,
        "{running_body}"
    );

    let cancel = http_request(
        admin_addr,
        "POST",
        &format!("/backups/jobs/{job_id}/cancel"),
        Some("admin-secret"),
        "",
    );
    assert!(cancel.starts_with("HTTP/1.1 200 OK"), "{cancel}");
    release_tx.send(()).unwrap();

    let cancelled = wait_job_state(admin_addr, "admin-secret", job_id, "cancelled");
    assert!(cancelled.contains("\"error\":null"), "{cancelled}");
    assert!(cancelled.contains("\"result\":null"), "{cancelled}");

    let backups = http_request(
        admin_addr,
        "GET",
        "/backups",
        Some("admin-secret"),
        "",
    );
    assert!(
        response_body(&backups).contains("\"backups\":[]"),
        "{backups}"
    );
    assert_eq!(
        server.metrics().get(
            "pgwire_online_backup_jobs_completed_total",
            &[("state", "cancelled")]
        ),
        1
    );
    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_failures_total", &[]),
        0
    );
    let audit = http_request(admin_addr, "GET", "/audit", Some("admin-secret"), "");
    assert!(audit.contains("online backup job 1 cancelled"), "{audit}");
    stop_server(shutdown, worker);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_async_failed_job_reports_safe_error_state() {
    let base = temp_dir("job_failed");
    let data_dir = base.join("data");
    std::fs::create_dir_all(&base).unwrap();
    let repo_file = base.join("repo_file");
    std::fs::write(&repo_file, b"not a directory").unwrap();
    let env = OsEnv::new(data_dir).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("safe-admin-token")
        .with_online_backup(OnlineBackupConfig::new(&repo_file));
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("safe-admin-token"),
        r#"{"async":true}"#,
    );
    assert!(
        submitted.starts_with("HTTP/1.1 202 Accepted"),
        "{submitted}"
    );
    let job_id = json_u64_field(response_body(&submitted), "job_id");
    let failed = wait_job_state(admin_addr, "safe-admin-token", job_id, "failed");
    assert!(
        failed.contains("\"error\":\"failed to open online backup repository"),
        "{failed}"
    );
    assert!(!failed.contains("safe-admin-token"), "{failed}");
    assert!(failed.contains("\"result\":null"), "{failed}");
    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_failures_total", &[]),
        1
    );
    assert_eq!(
        server.metrics().get(
            "pgwire_online_backup_jobs_completed_total",
            &[("state", "failed")]
        ),
        1
    );
    let audit = http_request(
        admin_addr,
        "GET",
        "/audit",
        Some("safe-admin-token"),
        "",
    );
    assert!(audit.contains(&format!("online backup job {job_id} failed")));
    assert!(!audit.contains("safe-admin-token"));
    stop_server(shutdown, worker);
    let _ = std::fs::remove_dir_all(&base);
}

fn job_ids(body: &str) -> Vec<u64> {
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(pos) = rest.find("\"job_id\":") {
        rest = &rest[pos + "\"job_id\":".len()..];
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(id) = digits.parse::<u64>() {
            out.push(id);
        }
    }
    out
}

#[test]
fn online_backup_commit_outside_lock_allows_sql_and_keeps_pre_stage_snapshot() {
    let base = temp_dir("unlocked");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let restore_dir = base.join("restore");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    {
        let mut guard = engine.lock().unwrap();
        guard
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        guard
            .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
    }
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let triggered = AtomicBool::new(false);
    let phases = Arc::new(Mutex::new(Vec::<String>::new()));
    let phases_hook = Arc::clone(&phases);
    let hook = Arc::new(move |progress: &BackupProgress| {
        phases_hook
            .lock()
            .unwrap()
            .push(progress.phase.as_str().to_string());
        if progress.phase == BackupPhase::Committing
            && !triggered.swap(true, Ordering::SeqCst)
        {
            let _ = entered_tx.send(());
            let _ = release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
    });
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(
            OnlineBackupConfig::new(&repo_dir)
                .with_source_data_dir(&data_dir)
                .with_progress_hook(hook),
        );
    let (_server, pg_addr, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("admin-secret"),
        r#"{"async":true}"#,
    );
    assert!(submitted.starts_with("HTTP/1.1 202 Accepted"), "{submitted}");
    let job_id = json_u64_field(response_body(&submitted), "job_id");
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("backup did not reach commit barrier");

    // The commit stage is paused outside the engine lock: SQL writes/queries must proceed.
    let (query_tx, query_rx) = mpsc::channel();
    let query_addr = pg_addr.clone();
    let query_thread = thread::spawn(move || {
        let mut client = PgClient::connect(
            TcpStream::connect(&query_addr).unwrap(),
            "postgres",
            "axiondb",
            false,
        )
        .unwrap();
        let inserted = client
            .query("INSERT INTO items VALUES (3, 'gamma');")
            .unwrap();
        assert!(inserted.error.is_none(), "{:?}", inserted.error);
        let result = client.query("SELECT id FROM items ORDER BY id;").unwrap();
        assert!(result.error.is_none(), "{:?}", result.error);
        let rows: Vec<String> = result
            .rows
            .into_iter()
            .map(|row| row.into_iter().next().flatten().unwrap_or_default())
            .collect();
        query_tx.send(rows).unwrap();
        client.close().unwrap();
    });
    let rows = match query_rx.recv_timeout(Duration::from_secs(3)) {
        Ok(rows) => rows,
        Err(_) => {
            let _ = release_tx.send(());
            panic!("SQL blocked while backup commit stage was paused");
        }
    };
    assert_eq!(rows, vec!["1", "2", "3"]);
    query_thread.join().unwrap();
    release_tx.send(()).unwrap();
    let done = wait_job_state(admin_addr, "admin-secret", job_id, "succeeded");
    assert!(done.contains("\"phase\":\"complete\""), "{done}");
    let recorded = phases.lock().unwrap().clone();
    assert!(recorded.iter().any(|p| p == "staging"), "{recorded:?}");
    assert!(recorded.iter().any(|p| p == "copying"), "{recorded:?}");
    assert!(recorded.iter().any(|p| p == "committing"), "{recorded:?}");
    stop_server(shutdown, worker);

    // Restored snapshot reflects the prepare stage (ids 1,2), not concurrent post-stage id 3.
    let mut repo_env = OsEnv::new(repo_dir).unwrap();
    let mut restore_env = OsEnv::new(restore_dir).unwrap();
    restore_backup(
        &mut repo_env,
        "",
        &mut restore_env,
        "axion",
        &RestoreOptions::default(),
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut restore_env, "axion").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_jobs_persist_survive_restart_and_corrupt_fails_closed() {
    let base = temp_dir("persist");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let jobs_file = base.join("state").join("online_backup_jobs.json");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    {
        let mut guard = engine.lock().unwrap();
        guard
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY);")
            .unwrap();
    }
    let make_config = |file: &std::path::Path| {
        PgServerConfig::default()
            .with_admin_token("admin-secret")
            .with_online_backup(
                OnlineBackupConfig::new(&repo_dir)
                    .with_source_data_dir(&data_dir)
                    .with_jobs_file(file)
                    .with_max_job_history(2),
            )
    };

    let config = make_config(&jobs_file);
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
    for expected_id in [1u64, 2, 3] {
        let submitted = http_request(
            admin_addr,
            "POST",
            "/backups",
            Some("admin-secret"),
            r#"{"async":true}"#,
        );
        assert!(submitted.starts_with("HTTP/1.1 202 Accepted"), "{submitted}");
        assert_eq!(json_u64_field(response_body(&submitted), "job_id"), expected_id);
        wait_job_state(admin_addr, "admin-secret", expected_id, "succeeded");
    }
    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_jobs_persisted", &[]),
        2
    );
    stop_server(shutdown, worker);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&jobs_file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "jobs file mode {mode:o}");
    }
    let saved = std::fs::read_to_string(&jobs_file).unwrap();
    assert!(saved.contains("\"version\":1"), "{saved}");
    assert!(saved.contains("\"job_id\":2"), "{saved}");
    assert!(saved.contains("\"job_id\":3"), "{saved}");
    assert!(!saved.contains("\"job_id\":1,"), "{saved}");

    // Restart loads persisted history and continues monotonic job ids.
    let config = make_config(&jobs_file);
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
    assert!(
        server
            .metrics()
            .get("pgwire_online_backup_jobs_restored_total", &[])
            >= 2
    );
    let listed = http_request(admin_addr, "GET", "/backups/jobs", Some("admin-secret"), "");
    assert!(listed.starts_with("HTTP/1.1 200 OK"), "{listed}");
    let ids = job_ids(response_body(&listed));
    assert_eq!(ids, vec![2, 3], "{listed}");
    let config_summary = http_request(admin_addr, "GET", "/config", Some("admin-secret"), "");
    assert!(
        config_summary.contains("\"online_backup_jobs_file_configured\":true"),
        "{config_summary}"
    );
    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("admin-secret"),
        r#"{"async":true}"#,
    );
    assert!(submitted.starts_with("HTTP/1.1 202 Accepted"), "{submitted}");
    assert_eq!(json_u64_field(response_body(&submitted), "job_id"), 4);
    wait_job_state(admin_addr, "admin-secret", 4, "succeeded");
    stop_server(shutdown, worker);

    // An in-progress persisted record is restored as terminal failed with an interruption note.
    let interrupted_file = base.join("interrupted_jobs.json");
    std::fs::write(
        &interrupted_file,
        format!(
            r#"{{"version":1,"next_job_id":7,"jobs":[{{"job_id":5,"state":"running","incremental":false,"location":"{}","progress":{{"phase":"copying","files":1,"bytes":10,"blobs_written":1,"blobs_reused":0}},"created_at_ms":1,"started_at_ms":2,"finished_at_ms":null,"result":null,"error":null}}]}}"#,
            repo_dir.display()
        ),
    )
    .unwrap();
    let config = make_config(&interrupted_file);
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);
    assert_eq!(
        server
            .metrics()
            .get("pgwire_online_backup_jobs_interrupted_total", &[]),
        1
    );
    let job5 = http_request(admin_addr, "GET", "/backups/jobs/5", Some("admin-secret"), "");
    assert!(job5.starts_with("HTTP/1.1 200 OK"), "{job5}");
    let body = response_body(&job5);
    assert!(body.contains("\"state\":\"failed\""), "{body}");
    assert!(body.contains("interrupted by server restart"), "{body}");
    assert!(!body.contains("\"finished_at_ms\":null"), "{body}");
    let submitted = http_request(
        admin_addr,
        "POST",
        "/backups",
        Some("admin-secret"),
        r#"{"async":true}"#,
    );
    assert!(submitted.starts_with("HTTP/1.1 202 Accepted"), "{submitted}");
    assert_eq!(json_u64_field(response_body(&submitted), "job_id"), 7);
    wait_job_state(admin_addr, "admin-secret", 7, "succeeded");
    stop_server(shutdown, worker);

    // Corrupt job state fails bind closed and is left untouched for operator recovery.
    let corrupt_file = base.join("corrupt_jobs.json");
    std::fs::write(&corrupt_file, b"{corrupt").unwrap();
    let config = make_config(&corrupt_file);
    let err = match PgServer::bind_with_config("127.0.0.1:0", Arc::clone(&engine), config) {
        Ok(_) => panic!("corrupt job store must fail bind"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "{err}");
    assert!(err.to_string().contains("corrupt online backup job store"), "{err}");
    assert_eq!(std::fs::read(&corrupt_file).unwrap(), b"{corrupt");
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn online_backup_concurrent_jobs_do_not_overlap_commits_or_collide_ids() {
    let base = temp_dir("concurrent_jobs");
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let env = OsEnv::new(data_dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
    {
        let mut guard = engine.lock().unwrap();
        guard
            .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        guard
            .execute_sql("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');")
            .unwrap();
    }
    let active_commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let max_active_commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hook_active = Arc::clone(&active_commits);
    let hook_max = Arc::clone(&max_active_commits);
    let hook = Arc::new(move |progress: &BackupProgress| {
        if progress.phase == BackupPhase::Committing {
            let now = hook_active.fetch_add(1, Ordering::SeqCst) + 1;
            hook_max.fetch_max(now, Ordering::SeqCst);
            // Widen the overlap window if two jobs are allowed to commit concurrently.
            thread::sleep(Duration::from_millis(150));
        } else if progress.phase == BackupPhase::Complete {
            hook_active.fetch_sub(1, Ordering::SeqCst);
        }
    });
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_online_backup(
            OnlineBackupConfig::new(&repo_dir)
                .with_source_data_dir(&data_dir)
                .with_progress_hook(hook),
        );
    let (server, _pg, admin_addr, shutdown, worker) = start_server(Arc::clone(&engine), config);

    let mut job_ids = Vec::new();
    for _ in 0..2 {
        let submitted = http_request(
            admin_addr,
            "POST",
            "/backups",
            Some("admin-secret"),
            r#"{"async":true}"#,
        );
        assert!(submitted.starts_with("HTTP/1.1 202 Accepted"), "{submitted}");
        job_ids.push(json_u64_field(response_body(&submitted), "job_id"));
    }
    for id in &job_ids {
        wait_job_state(admin_addr, "admin-secret", *id, "succeeded");
    }
    assert_eq!(
        max_active_commits.load(Ordering::SeqCst),
        1,
        "two online backup jobs overlapped their commit stages"
    );
    let listed = http_request(admin_addr, "GET", "/backups", Some("admin-secret"), "");
    let body = response_body(&listed);
    assert!(body.contains("\"backup_id\":1"), "{body}");
    assert!(body.contains("\"backup_id\":2"), "{body}");
    assert_eq!(server.metrics().get("pgwire_online_backups_total", &[]), 2);
    stop_server(shutdown, worker);
    let _ = std::fs::remove_dir_all(&base);
}
