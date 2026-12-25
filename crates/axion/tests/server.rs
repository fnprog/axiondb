#![cfg(any(feature = "server", feature = "sql-http"))]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axion::{Axion, AxionError, ServeConfig};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-facade-server-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn http_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = if body.is_empty() {
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    };
    stream.write_all(request.as_bytes()).expect("write HTTP");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read HTTP");
    let text = String::from_utf8(response).expect("UTF-8 HTTP response");
    let (head, body) = text.split_once("\r\n\r\n").expect("HTTP response split");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status");
    (status, body.to_string())
}

#[test]
fn memory_engine_cannot_be_shared_with_server() {
    let db = Axion::open_memory(7).expect("memory db");
    match db.into_engine() {
        Err(AxionError::MemoryBackendNotShareable) => {}
        Err(other) => panic!("unexpected error: {other:?}"),
        Ok(_) => panic!("memory engine must not be shareable"),
    }
}

#[cfg(feature = "server")]
#[test]
fn pgwire_and_sql_http_share_table_stop_flushes_and_reopens() {
    use axion::Value;

    let dir = TempDir::new("shared");
    let mut db = Axion::open_with_profile(&dir.0, "server").expect("open server profile");
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")
        .unwrap();
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha', 5)")
        .unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start unified server");
    assert!(server.is_ready());
    assert_eq!(server.profile().source(), "server");
    let pg_addr = server.pg_addr().expect("pg addr");
    let http_addr = server.sql_http_addr().expect("sql http addr");
    assert!(pg_addr.port() != 0 && http_addr.port() != 0);

    // HTTP health/readiness and initial data inserted through the facade engine.
    let (status, body) = http_request(http_addr, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT name FROM items WHERE id = 1"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("alpha"), "{body}");

    // Write through PGWire and observe through SQL HTTP over the shared engine.
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let out = pg
        .query("INSERT INTO items VALUES (2, 'beta', 9)")
        .expect("pg insert");
    assert!(out.error.is_none(), "{:?}", out.error);
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"SELECT id, name FROM items ORDER BY id"}"#,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("beta"), "{body}");

    // Write through SQL HTTP and observe through PGWire.
    let (status, body) = http_request(
        http_addr,
        "POST",
        "/query",
        r#"{"sql":"INSERT INTO items VALUES (3, 'gamma', 7)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let out = pg
        .query("SELECT name FROM items WHERE id = 3")
        .expect("pg select");
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.rows, vec![vec![Some("gamma".to_string())]]);

    // Graceful stop is idempotent, closes listeners, and flushes/checkpoints data.
    server.request_shutdown();
    assert!(server.is_shutting_down());
    server.stop().expect("stop server");
    assert!(!server.is_ready());
    server.stop().expect("second stop is a no-op");
    drop(pg);
    drop(server);
    assert!(TcpStream::connect(pg_addr).is_err());
    assert!(TcpStream::connect(http_addr).is_err());

    let mut reopened = Axion::open_with_profile(&dir.0, "server").expect("reopen after stop");
    let rows = reopened
        .query("SELECT id, name FROM items ORDER BY id")
        .expect("reopened query");
    assert_eq!(
        rows,
        vec![
            vec![Value::Int(1), Value::Text("alpha".into())],
            vec![Value::Int(2), Value::Text("beta".into())],
            vec![Value::Int(3), Value::Text("gamma".into())],
        ]
    );
}

#[cfg(feature = "server")]
#[test]
fn admin_health_endpoint_uses_shared_shutdown() {
    let dir = TempDir::new("admin");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open server profile");
    let config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_admin_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start server with admin");
    let admin = server.admin_addr().expect("admin addr");
    let (status, body) = http_request(admin, "GET", "/health", "");
    assert_eq!(status, 200, "{body}");
    server.stop().expect("stop server");
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while TcpStream::connect(admin).is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "admin listener did not stop"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(all(feature = "server", feature = "search"))]
#[test]
fn profile_server_search_serves_search_sql_over_pgwire() {
    let dir = TempDir::new("search");
    let mut db = Axion::open_with_profile(&dir.0, "server,search").expect("open profile");
    db.execute_sql("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.execute_sql("INSERT INTO docs VALUES (1, 'quick brown walrus'), (2, 'slow turtle')")
        .unwrap();
    let mut config = ServeConfig::default()
        .with_pg_addr("127.0.0.1:0")
        .with_sql_http_addr("127.0.0.1:0");
    config.pg.shutdown_grace = Some(Duration::from_millis(100));
    let mut server = db.serve(config).expect("start server,search");
    assert!(server
        .profile()
        .capabilities()
        .contains(axion::CapabilityId::Search));
    let pg_addr = server.pg_addr().unwrap();
    let mut pg = axion_pgwire::PgClient::connect(
        TcpStream::connect(pg_addr).expect("connect PGWire"),
        "axion",
        "axion",
        false,
    )
    .expect("PGWire startup");
    let created = pg
        .query("CREATE SEARCH INDEX docs_idx ON docs TEXT body")
        .unwrap();
    assert!(created.error.is_none(), "{:?}", created.error);
    let found = pg.query("SEARCH docs_idx TEXT 'walrus' LIMIT 5").unwrap();
    assert!(found.error.is_none(), "{:?}", found.error);
    assert_eq!(found.rows.len(), 1);
    assert_eq!(found.rows[0][0].as_deref(), Some("1"));
    drop(pg);
    server.stop().expect("stop server");
}

#[cfg(feature = "server")]
#[test]
fn profile_gating_fails_closed_before_binding() {
    let dir = TempDir::new("gate");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("embedded")
                .with_pg_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "server"),
        "{err:?}"
    );

    let dir2 = TempDir::new("gate-sql");
    let db = Axion::open_with_profile(&dir2.0, "sql-http").expect("open sql-http");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("sql-http")
                .with_pg_addr("127.0.0.1:0")
                .with_sql_http_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "server"),
        "{err:?}"
    );

    let dir3 = TempDir::new("gate-admin");
    let db = Axion::open_with_profile(&dir3.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_pg_addr("127.0.0.1:0")
                .with_admin_addr("127.0.0.1:0")
                .with_sql_http_addr("127.0.0.1:0")
                .with_profile("sql-http"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "sql-http" || cap == "server"),
        "{err:?}"
    );

    // Admin cannot exist without the PGWire endpoint that owns it.
    let dir4 = TempDir::new("gate-admin-no-pg");
    let db = Axion::open_with_profile(&dir4.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .without_pg()
                .with_sql_http_addr("127.0.0.1:0")
                .with_admin_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(matches!(err, AxionError::ServerConfig(_)), "{err:?}");
}

#[cfg(all(feature = "server", not(feature = "sync")))]
#[test]
fn uncompiled_profile_capability_fails_closed() {
    let dir = TempDir::new("gate-sync");
    let db = Axion::open_with_profile(&dir.0, "server").expect("open");
    let err = db
        .serve(
            ServeConfig::default()
                .with_profile("server,sync")
                .with_pg_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::UnsupportedCapability { ref capability, feature_gate: Some("sync") } if capability == "sync"),
        "{err:?}"
    );
}

#[cfg(all(feature = "sql-http", not(feature = "server")))]
#[test]
fn sql_http_only_profile_serves_without_pgwire() {
    let dir = TempDir::new("http-only");
    let db = Axion::open_with_profile(&dir.0, "sql-http").expect("open sql-http");
    let config = ServeConfig::default()
        .with_profile("sql-http")
        .without_pg()
        .with_sql_http_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start http-only server");
    assert!(server.pg_addr().is_none());
    assert_eq!(server.profile().source(), "sql-http");
    let addr = server.sql_http_addr().expect("http addr");
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        r#"{"sql":"CREATE TABLE t (id INT PRIMARY KEY, name TEXT)"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(
        addr,
        "POST",
        "/query",
        r#"{"sql":"INSERT INTO t VALUES (1, 'one')"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = http_request(addr, "POST", "/query", r#"{"sql":"SELECT name FROM t"}"#);
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("one"), "{body}");
    server.stop().expect("stop");
    assert!(TcpStream::connect(addr).is_err());
}
