use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_pgwire::{
    ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig, QuotaLimits,
};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_prodpg_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http_request(addr: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

fn wait_for(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("condition not reached before timeout");
}

#[test]
fn test_restart_preserves_keys_audit_quotas_metrics_and_admin_resets() {
    let dir = temp_dir("restart");
    let keys_path = dir.join("api_keys.json");
    let audit_path = dir.join("audit.jsonl");
    let quota_path = dir.join("quotas.json");
    let metrics_path = dir.join("metrics.json");

    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "ops_db").unwrap()));
    let config = PgServerConfig::default()
        .with_api_keys_file(&keys_path)
        .with_audit_file(&audit_path)
        .with_quota_file(&quota_path)
        .with_metrics_file(&metrics_path)
        .with_quota("reader", QuotaLimits::new().with_max_queries(10))
        .with_admin_token("admin-secret");
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let reader_key = config
        .api_keys
        .create(
            ApiKeySpec::new("reader", PgRole::ReadOnly)
                .with_id("rd")
                .with_tables(["docs"]),
        )
        .unwrap();

    let engine_keep = Arc::clone(&engine);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    let auto1 = server
        .api_keys()
        .create(ApiKeySpec::new("auto", PgRole::ReadOnly))
        .unwrap();
    assert_eq!(auto1.id, "key-000001");

    let mut admin_client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin_client
        .query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin_client
        .query("INSERT INTO docs VALUES (1, 'persisted');")
        .unwrap()
        .error
        .is_none());
    admin_client.close().unwrap();

    for _ in 0..2 {
        let mut reader = PgClient::connect_with_api_key(
            TcpStream::connect(addr).unwrap(),
            "reader",
            "axiondb",
            &reader_key.api_key,
            false,
        )
        .unwrap();
        assert!(reader
            .query("SELECT body FROM docs WHERE id = 1;")
            .unwrap()
            .error
            .is_none());
        reader.close().unwrap();
    }
    wait_for(|| server.quotas().usage("reader").queries == 2);
    // Audit records are appended durably per execution.
    let audit_text = std::fs::read_to_string(&audit_path).unwrap();
    assert!(audit_text.contains("SELECT body FROM docs WHERE id = 1;"));
    assert!(audit_text.contains("\"user\":\"reader\""));

    // Admin quota reset persists immediately when a quota file is configured.
    let reset = http_request(
        admin_addr,
        "POST /quotas/reader/reset HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(reset.starts_with("HTTP/1.1 200 OK"));
    wait_for(|| server.quotas().usage("reader").queries == 0);
    let saved_quota = std::fs::read_to_string(&quota_path).unwrap();
    assert!(saved_quota.contains("\"queries\":0"));

    let mut reader = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &reader_key.api_key,
        false,
    )
    .unwrap();
    assert!(reader
        .query("SELECT body FROM docs WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    reader.close().unwrap();
    wait_for(|| server.quotas().usage("reader").queries == 1);

    // Revocation persists through the admin HTTP surface.
    let revoke = http_request(
        admin_addr,
        "POST /keys/rd/revoke HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(revoke.starts_with("HTTP/1.1 200 OK"));
    assert!(server.api_keys().get("rd").unwrap().revoked);
    let key_text = std::fs::read_to_string(&keys_path).unwrap();
    assert!(key_text.contains("\"id\":\"rd\""));
    assert!(key_text.contains("\"revoked\":true"));
    assert!(!key_text.contains(&admin_key.api_key));
    assert!(!key_text.contains(&reader_key.api_key));
    assert!(!key_text.contains(&auto1.api_key));

    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 0);
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    assert!(metrics_path.exists());
    let metrics_text = std::fs::read_to_string(&metrics_path).unwrap();
    assert!(metrics_text.contains("pgwire_queries_total"));
    let first_audit_len = server.audit_log().entries().len();
    drop(server);
    wait_for(|| Arc::strong_count(&engine_keep) == 1);
    drop(engine_keep);

    // Second process lifecycle: reopen all persistent state from the same files.
    let mut env2 = OsEnv::new(dir.clone()).unwrap();
    let engine2 = Arc::new(Mutex::new(TableEngine::open(&mut env2, "ops_db").unwrap()));
    let config2 = PgServerConfig::default()
        .with_api_keys_file(&keys_path)
        .with_audit_file(&audit_path)
        .with_quota_file(&quota_path)
        .with_metrics_file(&metrics_path);
    let server2 = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine2, config2).unwrap());
    assert!(server2.api_keys().get("rd").unwrap().revoked);
    assert_eq!(server2.api_keys().list().len(), 3);
    let auto2 = server2
        .api_keys()
        .create(ApiKeySpec::new("auto2", PgRole::ReadOnly))
        .unwrap();
    assert_eq!(auto2.id, "key-000002");
    assert_eq!(server2.quotas().usage("reader").queries, 1);
    assert_eq!(
        server2
            .quotas()
            .limits_for("reader", None, "read_only")
            .max_queries,
        Some(10)
    );
    assert_eq!(server2.audit_log().entries().len(), first_audit_len);
    assert!(server2.metrics().get("pgwire_queries_total", &[]) > 0);
    assert!(server2
        .api_keys()
        .authenticate(&admin_key.api_key, 0)
        .is_ok());
    assert!(server2
        .api_keys()
        .authenticate(&reader_key.api_key, 0)
        .is_err());

    let addr2 = server2.local_addr().unwrap();
    let shutdown2 = Arc::new(AtomicBool::new(false));
    let srv2 = Arc::clone(&server2);
    let flag2 = Arc::clone(&shutdown2);
    let serve_thread2 = thread::spawn(move || srv2.serve_with_shutdown(flag2));
    let mut admin_client2 = PgClient::connect_with_api_key(
        TcpStream::connect(addr2).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin_client2.query("SELECT 1;").unwrap().error.is_none());
    admin_client2.close().unwrap();
    shutdown2.store(true, Ordering::SeqCst);
    serve_thread2.join().unwrap().unwrap();
    let entries = server2.audit_log().entries();
    assert!(entries.len() > first_audit_len);
    assert_eq!(entries.last().unwrap().sql, "SELECT 1;");
    assert_eq!(entries.len(), entries.last().unwrap().seq as usize);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_max_connections_rejects_excess_and_tracks_metrics() {
    let dir = temp_dir("cap");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "cap_db").unwrap()));
    let config = PgServerConfig::default().with_max_connections(1);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    assert_eq!(server.metrics().get("pgwire_connections_limit", &[]), 1);
    assert_eq!(server.metrics().get("pgwire_connections_active", &[]), 0);
    let addr = server.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    let first = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    )
    .unwrap();
    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 1);

    let rejected = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    );
    let err = rejected.err().expect("second connection must be rejected");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(err.to_string().contains("53300"), "err: {err}");
    assert!(err.to_string().contains("too many connections"));
    assert_eq!(
        server.metrics().get(
            "pgwire_connections_rejected_total",
            &[("reason", "max_connections")]
        ),
        1
    );
    assert_eq!(server.metrics().get("pgwire_connections_active", &[]), 1);

    first.close().unwrap();
    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 0);
    let mut second = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(second.query("SELECT 1;").unwrap().error.is_none());
    second.close().unwrap();
    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 0);
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_idle_timeout_closes_connection_and_shutdown_grace_is_bounded() {
    let dir = temp_dir("timeouts");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "timeout_db").unwrap()));
    let config = PgServerConfig::default()
        .with_idle_timeout(Duration::from_millis(120))
        .with_shutdown_grace(Duration::from_millis(120));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    let mut idle = TcpStream::connect(addr).unwrap();
    idle.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut buf = [0u8; 8];
    let n = idle.read(&mut buf).unwrap_or(0);
    assert_eq!(n, 0, "idle connection should be closed by server timeout");
    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 0);
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);

    // Bounded grace: an idle handler still blocked at shutdown does not block serve_loop
    // beyond shutdown_grace, and configured metrics are flushed on shutdown.
    let dir = temp_dir("grace");
    let metrics_path = dir.join("metrics.json");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "grace_db").unwrap()));
    let config = PgServerConfig::default()
        .with_idle_timeout(Duration::from_secs(5))
        .with_shutdown_grace(Duration::from_millis(100))
        .with_metrics_file(&metrics_path);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));
    let idle = TcpStream::connect(addr).unwrap();
    wait_for(|| server.metrics().get("pgwire_connections_active", &[]) == 1);
    let start = Instant::now();
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(80), "elapsed {elapsed:?}");
    assert!(elapsed < Duration::from_secs(2), "grace was not bounded: {elapsed:?}");
    assert!(metrics_path.exists());
    drop(idle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_corrupt_persistent_files_fail_server_bind_closed() {
    let dir = temp_dir("corrupt_bind");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "bad_db").unwrap()));
    let bad_keys = dir.join("bad_keys.json");
    let bad_audit = dir.join("bad_audit.jsonl");
    let bad_quota = dir.join("bad_quota.json");
    let bad_metrics = dir.join("bad_metrics.json");
    std::fs::write(&bad_keys, b"{corrupt").unwrap();
    std::fs::write(&bad_audit, b"{\"seq\":1}\n").unwrap();
    std::fs::write(&bad_quota, b"{\"subjects\":{}}").unwrap();
    std::fs::write(&bad_metrics, b"not json").unwrap();

    let configs = [
        PgServerConfig::default().with_api_keys_file(&bad_keys),
        PgServerConfig::default().with_audit_file(&bad_audit),
        PgServerConfig::default().with_quota_file(&bad_quota),
        PgServerConfig::default().with_metrics_file(&bad_metrics),
    ];
    for config in configs {
        let result = PgServer::bind_with_config("127.0.0.1:0", Arc::clone(&engine), config);
        assert!(result.is_err(), "corrupt state must fail bind closed");
    }
    // Corrupt API key file is not overwritten.
    assert_eq!(std::fs::read(&bad_keys).unwrap(), b"{corrupt");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_periodic_state_flush_persists_dirty_quota_and_metrics_while_serving() {
    let dir = temp_dir("periodic_flush");
    let quota_path = dir.join("quotas.json");
    let metrics_path = dir.join("metrics.json");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "periodic_db").unwrap()));
    let config = PgServerConfig::default()
        .with_quota_file(&quota_path)
        .with_metrics_file(&metrics_path)
        .with_state_flush_interval(Duration::from_millis(25));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    // Metrics gauges are dirty at bind; quota state is clean and must not be written.
    wait_for(|| metrics_path.exists());
    thread::sleep(Duration::from_millis(60));
    assert!(
        !quota_path.exists(),
        "clean quota state should not be rewritten periodically"
    );

    // Quota/metrics mutations are persisted while the server stays up.
    let mut client = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(client.query("SELECT 1;").unwrap().error.is_none());
    client.close().unwrap();
    wait_for(|| {
        std::fs::read_to_string(&quota_path)
            .map(|text| text.contains("\"queries\":1"))
            .unwrap_or(false)
    });
    wait_for(|| {
        std::fs::read_to_string(&metrics_path)
            .map(|text| text.contains("pgwire_queries_total"))
            .unwrap_or(false)
    });
    assert!(!shutdown.load(Ordering::SeqCst));

    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_state_flush_disabled_keeps_explicit_flush_behavior() {
    let dir = temp_dir("flush_disabled");
    let quota_path = dir.join("quotas.json");
    let metrics_path = dir.join("metrics.json");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "disabled_db").unwrap()));
    let config = PgServerConfig::default()
        .with_quota_file(&quota_path)
        .with_metrics_file(&metrics_path)
        .with_state_flush_interval(Duration::ZERO);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    let mut client = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(client.query("SELECT 1;").unwrap().error.is_none());
    client.close().unwrap();
    wait_for(|| server.quotas().usage("admin").queries == 1);
    thread::sleep(Duration::from_millis(80));
    assert!(!quota_path.exists(), "disabled interval must not auto-flush quota");
    assert!(!metrics_path.exists(), "disabled interval must not auto-flush metrics");
    assert!(server.has_dirty_ops_state());
    assert!(server.flush_ops_state_if_dirty().unwrap());
    assert!(quota_path.exists());
    assert!(metrics_path.exists());
    assert!(!server.has_dirty_ops_state());
    assert!(!server.flush_ops_state_if_dirty().unwrap());

    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_periodic_state_flush_error_is_counted_without_stopping_server() {
    let dir = temp_dir("flush_error");
    let blocked = dir.join("blocked");
    let metrics_path = blocked.join("metrics.json");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "flush_err_db").unwrap()));
    let config = PgServerConfig::default()
        .with_metrics_file(&metrics_path)
        .with_state_flush_interval(Duration::from_millis(20));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    // Make the metrics path unwritable after bind so periodic flush fails.
    std::fs::write(&blocked, b"not a directory").unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let srv = Arc::clone(&server);
    let flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || srv.serve_with_shutdown(flag));

    wait_for(|| {
        server.metrics().get("pgwire_ops_state_flush_errors_total", &[]) >= 1
    });

    let mut client = PgClient::connect(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        false,
    )
    .unwrap();
    assert!(client.query("SELECT 1;").unwrap().error.is_none());
    client.close().unwrap();

    std::fs::remove_file(&blocked).unwrap();
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
