use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_admin_rate_limit_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn http(addr: SocketAddr, path: &str, token: Option<&str>) -> String {
    let auth = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n{auth}\r\n");
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
}

#[test]
fn admin_http_failed_auth_is_rate_limited_per_peer() {
    let dir = temp_dir("lockout");
    let env = OsEnv::new(dir.join("data")).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "rate_db").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("correct-admin-token")
        .with_auth_rate_limit(2, 60, 30);
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let addr = admin.local_addr();

    assert!(http(addr, "/health", None).starts_with("HTTP/1.1 200 OK"));
    assert!(http(addr, "/metrics", None).starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(http(addr, "/metrics", Some("wrong"))
        .starts_with("HTTP/1.1 401 Unauthorized"));

    // Third request from the same peer is locked out even with the correct token.
    let locked = http(addr, "/metrics", Some("correct-admin-token"));
    assert!(locked.starts_with("HTTP/1.1 429 Too Many Requests"), "{locked}");
    assert!(locked.contains("\"retry_after\":30"), "{locked}");
    assert!(locked.contains("too many failed authentication attempts"), "{locked}");

    // Health stays public while the peer is locked out.
    assert!(http(addr, "/health", None).starts_with("HTTP/1.1 200 OK"));
}
