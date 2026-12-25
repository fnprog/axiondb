#![cfg(all(feature = "analytics", any(feature = "server", feature = "sql-http", feature = "sync")))]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axion::{Axion, AxionError, ServeConfig, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-analytics-server-{label}-{}-{id}",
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

fn raw_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, String, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).expect("connect analytics HTTP");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !body.is_empty() {
        request.push_str("Content-Type: application/json\r\n");
    }
    request.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(body.as_bytes()).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response split")
        + 4;
    let head = String::from_utf8_lossy(&response[..split]).into_owned();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status");
    (status, head, response[split..].to_vec())
}

#[test]
fn analytics_http_listener_gates_auth_readonly_and_serves_rows_ipc() {
    let dir = TempDir::new("http");
    let mut db = Axion::open_with_profile(&dir.0, "analytics").expect("open analytics");
    db.execute_sql(
        "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, qty INT NOT NULL)",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO sales VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30)",
    )
    .unwrap();
    let config = ServeConfig::default()
        .without_pg()
        .with_analytics_addr("127.0.0.1:0")
        .with_analytics_auth_token("analytics-secret");
    let mut server = db.serve(config).expect("start analytics listener");
    let addr = server.analytics_addr().expect("analytics addr");
    assert!(server.pg_addr().is_none());
    assert!(server.sql_http_addr().is_none());

    // Health is public; query endpoints require the bearer token.
    let (status, _, body) = raw_http(addr, "GET", "/health", None, "");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let (status, _, _) = raw_http(
        addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"SELECT * FROM sales"}"#,
    );
    assert_eq!(status, 401);
    let (status, head, body) = raw_http(
        addr,
        "GET",
        "/metadata",
        Some("analytics-secret"),
        "",
    );
    assert_eq!(status, 200, "{head}");
    let meta = String::from_utf8(body).unwrap();
    assert!(meta.contains("http-json") && meta.contains("arrow-ipc-stream"));

    let sql = r#"{"sql":"SELECT region, SUM(qty) AS total FROM sales GROUP BY region ORDER BY region"}"#;
    let (status, head, body) = raw_http(addr, "POST", "/query", Some("analytics-secret"), sql);
    assert_eq!(status, 200, "{head} {}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).unwrap();
    assert!(text.contains("\"columns\""), "{text}");
    assert!(text.contains("\"east\"") && text.contains("40"), "{text}");
    assert!(text.contains("\"west\"") && text.contains("20"), "{text}");

    // JSON max_rows truncates deterministically.
    let (status, _, body) = raw_http(
        addr,
        "POST",
        "/query",
        Some("analytics-secret"),
        r#"{"sql":"SELECT id FROM sales ORDER BY id","max_rows":1}"#,
    );
    assert_eq!(status, 200);
    let text = String::from_utf8(body).unwrap();
    assert!(text.contains("\"row_count\":1"), "{text}");
    assert!(text.contains("\"truncated\":true"), "{text}");

    // Arrow IPC stream mode (and /adbc alias).
    for path in ["/query-arrow", "/adbc"] {
        let (status, head, body) = raw_http(
            addr,
            "POST",
            path,
            Some("analytics-secret"),
            r#"{"sql":"SELECT id, qty FROM sales ORDER BY id"}"#,
        );
        assert_eq!(status, 200, "{head}");
        assert!(
            head.to_ascii_lowercase()
                .contains("content-type: application/vnd.apache.arrow.stream"),
            "{head}"
        );
        assert!(head.contains("X-Axion-IPC-Format: stream"), "{head}");
        assert!(head.contains("X-Axion-Row-Count: 3"), "{head}");
        assert!(!body.is_empty());
    }

    // Writes and smuggling are rejected without executing.
    for bad in [
        r#"{"sql":"DELETE FROM sales"}"#,
        r#"{"sql":"SELECT * FROM sales; DELETE FROM sales"}"#,
        r#"{"sql":"WITH x AS (DELETE FROM sales RETURNING *) SELECT * FROM x"}"#,
        r#"{"sql":"/* trick */ INSERT INTO sales VALUES (9, 'x', 1)"}"#,
    ] {
        let (status, _, body) = raw_http(addr, "POST", "/query", Some("analytics-secret"), bad);
        assert_eq!(status, 403, "{}", String::from_utf8_lossy(&body));
    }
    let (status, _, body) = raw_http(
        addr,
        "POST",
        "/query",
        Some("analytics-secret"),
        r#"{"sql":"SELECT COUNT(*) FROM sales"}"#,
    );
    assert_eq!(status, 200);
    let text = String::from_utf8(body).unwrap();
    assert!(text.contains("3"), "{text}");

    server.stop().expect("stop analytics server");
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while TcpStream::connect(addr).is_ok() {
        assert!(std::time::Instant::now() < deadline, "analytics listener did not stop");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn analytics_http_profile_and_loopback_validation_fail_closed() {
    let dir = TempDir::new("gate");
    // Profile without analytics refuses analytics_addr before binding.
    let db = Axion::open_with_profile(&dir.0, "embedded").expect("open embedded");
    let err = db
        .serve(
            ServeConfig::default()
                .without_pg()
                .with_analytics_addr("127.0.0.1:0"),
        )
        .unwrap_err();
    assert!(
        matches!(err, AxionError::CapabilityNotEnabled(ref cap) if cap == "analytics"),
        "{err:?}"
    );

    // Non-loopback analytics listener requires a bearer token.
    let dir2 = TempDir::new("gate-bind");
    let db = Axion::open_with_profile(&dir2.0, "analytics").expect("open analytics");
    let err = db
        .serve(
            ServeConfig::default()
                .without_pg()
                .with_analytics_addr("0.0.0.0:0"),
        )
        .unwrap_err();
    assert!(matches!(err, AxionError::ServerConfig(_)), "{err:?}");

    // Analytics-only option without analytics_addr is rejected.
    let dir3 = TempDir::new("gate-opt");
    let db = Axion::open_with_profile(&dir3.0, "analytics").expect("open analytics");
    let err = db
        .serve(
            ServeConfig::default()
                .with_pg_addr("127.0.0.1:0")
                .with_profile("server,analytics")
                .with_analytics_auth_token("secret"),
        )
        .unwrap_err();
    assert!(matches!(err, AxionError::ServerConfig(_)), "{err:?}");
}

#[cfg(feature = "hybrid")]
#[test]
fn analytics_listener_routes_hybrid_warm_and_cold_tiers() {
    let dir = TempDir::new("hybrid");
    let mut db = Axion::open_with_profile(&dir.0, "analytics,hybrid").expect("open hybrid");
    db.execute_sql(
        "CREATE TABLE warm (id INT PRIMARY KEY, qty INT); CREATE TABLE cold (id INT PRIMARY KEY, v INT);",
    )
    .unwrap();
    db.execute_sql("INSERT INTO warm VALUES (1, 5), (2, 7); INSERT INTO cold VALUES (1, 10), (2, 20);")
        .unwrap();
    db.refresh_hybrid("warm").unwrap();
    #[cfg(feature = "hybrid-lakehouse")]
    db.refresh_hybrid_cold("cold").unwrap();
    let config = ServeConfig::default()
        .without_pg()
        .with_analytics_addr("127.0.0.1:0");
    let mut server = db.serve(config).expect("start hybrid analytics");
    let addr = server.analytics_addr().unwrap();

    let (status, head, body) = raw_http(
        addr,
        "POST",
        "/query",
        None,
        r#"{"sql":"SELECT SUM(qty) FROM warm"}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).unwrap();
    assert!(text.contains("12"), "{text}");
    assert!(text.contains("\"route\":\"columnar:ProjectionFresh\""), "{text}");
    let _ = head;
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.columnar, 1, "{stats:?}");
    assert_eq!(stats.last_path, Some(axion::ReadPath::Columnar));
    let (status, head, body) = raw_http(
        addr,
        "POST",
        "/query-arrow",
        None,
        r#"{"sql":"SELECT id, qty FROM warm ORDER BY id"}"#,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert!(
        head.contains("X-Axion-Route: columnar:ProjectionFresh"),
        "{head}"
    );
    assert!(!body.is_empty());
    let stats = server.hybrid_route_stats().unwrap();
    assert_eq!(stats.columnar, 2, "{stats:?}");

    #[cfg(feature = "hybrid-lakehouse")]
    {
        let (status, _, body) = raw_http(
            addr,
            "POST",
            "/query",
            None,
            r#"{"sql":"SELECT id, v FROM cold ORDER BY id"}"#,
        );
        assert_eq!(status, 200);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("10") && text.contains("20"), "{text}");
        let stats = server.hybrid_route_stats().unwrap();
        assert_eq!(stats.cold, 1, "{stats:?}");
        assert_eq!(stats.last_path, Some(axion::ReadPath::Cold));
    }
    server.stop().expect("stop");
    // Row oracle from a fresh embedded handle.
    let mut oracle = Axion::open_with_profile(&dir.0, "embedded").unwrap();
    assert_eq!(
        oracle.query("SELECT SUM(qty) FROM warm").unwrap(),
        vec![vec![Value::Int(12)]]
    );
}


#[cfg(all(feature = "analytics-parquet", feature = "server"))]
#[test]
fn analytics_http_parquet_export_endpoint_is_gated_and_roundtrips() {
    let dir = TempDir::new("parquet");
    let mut db = Axion::open_with_profile(&dir.0, "analytics").expect("open analytics");
    db.execute_sql(
        "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, qty INT NOT NULL)",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO sales VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30)",
    )
    .unwrap();
    let config = ServeConfig::default()
        .without_pg()
        .with_analytics_addr("127.0.0.1:0")
        .with_analytics_auth_token("parquet-secret");
    let mut server = db.serve(config).expect("start analytics listener");
    let addr = server.analytics_addr().unwrap();

    let (status, _, body) = raw_http(
        addr,
        "GET",
        "/metadata",
        Some("parquet-secret"),
        "",
    );
    assert_eq!(status, 200);
    let meta = String::from_utf8(body).unwrap();
    assert!(meta.contains("/export-parquet"), "{meta}");
    assert!(meta.contains("parquet-export"), "{meta}");

    let (status, _, _) = raw_http(
        addr,
        "POST",
        "/export-parquet",
        None,
        r#"{"table":"sales"}"#,
    );
    assert_eq!(status, 401);

    let (status, head, body) = raw_http(
        addr,
        "POST",
        "/export-parquet",
        Some("parquet-secret"),
        r#"{"table":"sales","projection":["id","qty"]}"#,
    );
    assert_eq!(status, 200, "{head} {}", String::from_utf8_lossy(&body));
    assert!(head.contains("application/vnd.apache.parquet"), "{head}");
    assert!(head.contains("X-Axion-Format: parquet"), "{head}");
    let data = axion_arrow::read_parquet_table(&body).unwrap();
    assert_eq!(data.schema.len(), 2);
    assert_eq!(data.rows.len(), 3);
    let (status, _, _) = raw_http(
        addr,
        "POST",
        "/export-parquet",
        Some("parquet-secret"),
        r#"{"table":"missing"}"#,
    );
    assert_eq!(status, 400);
    let (status, _, _) = raw_http(
        addr,
        "POST",
        "/export-parquet",
        Some("parquet-secret"),
        r#"{"table":"sales","bogus":1}"#,
    );
    assert_eq!(status, 400);
    server.stop().expect("stop");
}
