use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{PgAuthConfig, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_sec_hard_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http_raw(addr: std::net::SocketAddr, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
}

#[test]
fn failed_login_rate_limit_lockout_metrics_and_audit() {
    let dir = temp_dir("ratelimit");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "ratelimit").unwrap()));
    let config = PgServerConfig {
        auth: Some(PgAuthConfig::new().with_user_role("alice", "correct", PgRole::ReadOnly)),
        ..PgServerConfig::default()
    }
    .with_auth_rate_limit(2, 60, 5);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..3 {
            srv.accept_one().unwrap();
        }
    });

    for _ in 0..2 {
        let attempt = PgClient::connect_with_password(
            TcpStream::connect(addr).unwrap(),
            "alice",
            "axiondb",
            Some("wrong"),
            false,
        );
        assert!(matches!(
            attempt,
            Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied
        ));
    }
    // Third attempt is blocked before credential verification, even with the right password.
    let blocked = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("correct"),
        false,
    );
    assert!(matches!(
        blocked,
        Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied
    ));
    accept.join().unwrap();

    let metrics = server.metrics();
    assert_eq!(
        metrics.get("pgwire_auth_failures_total", &[("method", "scram")]),
        2,
        "{}",
        metrics.to_json()
    );
    assert_eq!(
        metrics.get("pgwire_auth_lockouts_total", &[("method", "scram")]),
        1,
        "{}",
        metrics.to_json()
    );
    assert_eq!(
        metrics.get("pgwire_auth_rate_limited_total", &[("method", "scram")]),
        1,
        "{}",
        metrics.to_json()
    );
    let audit = server.audit_log().entries();
    assert_eq!(
        audit
            .iter()
            .filter(|entry| entry.user == "alice"
                && !entry.success
                && entry.detail.contains("password authentication failed"))
            .count(),
        2
    );
    assert!(audit.iter().any(|entry| {
        entry.user == "alice"
            && !entry.success
            && entry.detail.contains("too many failed authentication attempts")
    }));
    for entry in &audit {
        assert!(!entry.detail.contains("correct"));
        assert!(!entry.detail.contains("wrong"));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn successful_login_resets_failure_counter() {
    let dir = temp_dir("reset");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "reset").unwrap()));
    let config = PgServerConfig {
        auth: Some(PgAuthConfig::new().with_user_role("bob", "pw", PgRole::ReadOnly)),
        ..PgServerConfig::default()
    }
    .with_auth_rate_limit(2, 60, 5);
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..4 {
            srv.accept_one().unwrap();
        }
    });
    let bad = |password: &str| {
        PgClient::connect_with_password(
            TcpStream::connect(addr).unwrap(),
            "bob",
            "axiondb",
            Some(password),
            false,
        )
    };
    assert!(bad("wrong").is_err());
    let ok = bad("pw").unwrap();
    ok.close().unwrap();
    assert!(bad("wrong").is_err());
    let ok = bad("pw").unwrap();
    ok.close().unwrap();
    accept.join().unwrap();
    assert_eq!(
        server
            .metrics()
            .get("pgwire_auth_lockouts_total", &[("method", "scram")]),
        0
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn admin_http_security_headers_and_malformed_request_rejection() {
    let dir = temp_dir("adminheaders");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "adminheaders").unwrap()));
    let config = PgServerConfig::default().with_admin_token("admin-token");
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let addr = admin.local_addr();

    let health = http_raw(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
    for header in [
        "X-Content-Type-Options: nosniff",
        "Cache-Control: no-store",
        "X-Frame-Options: DENY",
        "Referrer-Policy: no-referrer",
        "Content-Security-Policy: default-src 'none'; frame-ancestors 'none'",
    ] {
        assert!(health.contains(header), "missing {header}: {health}");
    }
    let metrics = http_raw(
        addr,
        b"GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-token\r\n\r\n",
    );
    assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");
    assert!(metrics.contains("X-Content-Type-Options: nosniff"), "{metrics}");

    for (bad, expected) in [
        (
            &b"GET /health HTTP/1.1 extra\r\nHost: x\r\n\r\n"[..],
            "400 Bad Request",
        ),
        (
            &b"GET /health HTTP/1.1\r\nBadHeader\r\n\r\n"[..],
            "400 Bad Request",
        ),
        (
            &b"GET /health HTTP/1.1\r\n: value\r\n\r\n"[..],
            "400 Bad Request",
        ),
        (
            &b"GET /health HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 5\r\n\r\n"[..],
            "400 Bad Request",
        ),
        (
            &b"GET /health HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
            "400 Bad Request",
        ),
        (
            &b"\xff\xfe\r\n\r\n"[..],
            "400 Bad Request",
        ),
    ] {
        let response = http_raw(addr, bad);
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected}")),
            "expected {expected} for {:?}, got {response}",
            String::from_utf8_lossy(bad)
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_debug_does_not_expose_secrets() {
    let auth = PgAuthConfig::new().with_user_role("u", "pw-secret", PgRole::Admin);
    let debug = format!("{auth:?}");
    assert!(!debug.contains("pw-secret"), "{debug}");
    let config = PgServerConfig::default().with_admin_token("admin-secret-token");
    let debug = format!("{config:?}");
    assert!(!debug.contains("admin-secret-token"), "{debug}");
    let _ = BTreeMap::<String, String>::new();
}
