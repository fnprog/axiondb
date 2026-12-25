use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::auth::{scram_client_final, scram_verify_server_final};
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

#[test]
fn libpq_style_empty_scram_username_authenticates_from_startup() {
    let dir = temp_dir("libpq_empty_n");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "libpq_empty_n").unwrap()));
    let config = PgServerConfig {
        auth: Some(PgAuthConfig::new().with_user_role("alice", "secret", PgRole::ReadOnly)),
        ..PgServerConfig::default()
    };
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());

    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // StartupMessage: user=alice, database=axiondb.
    let mut params = Vec::new();
    params.extend_from_slice(b"user\0alice\0database\0axiondb\0\0");
    let mut startup = Vec::new();
    startup.extend_from_slice(&((8 + params.len()) as i32).to_be_bytes());
    startup.extend_from_slice(&196608i32.to_be_bytes());
    startup.extend_from_slice(&params);
    stream.write_all(&startup).unwrap();
    stream.flush().unwrap();

    fn read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap());
        let mut body = vec![0u8; (len - 4) as usize];
        stream.read_exact(&mut body).unwrap();
        (hdr[0], body)
    }
    fn send_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) {
        let mut msg = Vec::with_capacity(5 + body.len());
        msg.push(tag);
        msg.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        msg.extend_from_slice(body);
        stream.write_all(&msg).unwrap();
        stream.flush().unwrap();
    }

    // Expect AuthenticationSASL (R, code 10).
    let (tag, body) = read_msg(&mut stream);
    assert_eq!(tag, b'R');
    assert_eq!(&body[..4], &10i32.to_be_bytes());

    // libpq sends an empty SCRAM username (`n=`) because authzid/startup user is used.
    let client_first = "n,,n=,r=libpq-test-nonce";
    let bare = "n=,r=libpq-test-nonce";
    let mut initial = Vec::new();
    initial.extend_from_slice(b"SCRAM-SHA-256\0");
    initial.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
    initial.extend_from_slice(client_first.as_bytes());
    send_msg(&mut stream, b'p', &initial);

    let (tag, body) = read_msg(&mut stream);
    assert_eq!(tag, b'R');
    assert_eq!(&body[..4], &11i32.to_be_bytes());
    let server_first = std::str::from_utf8(&body[4..]).unwrap();
    let finish = scram_client_final("secret", bare, server_first).unwrap();
    send_msg(&mut stream, b'p', finish.client_final.as_bytes());

    let mut authenticated = false;
    let mut auth_ok = false;
    loop {
        let (tag, body) = read_msg(&mut stream);
        match tag {
            b'R' => {
                let code = i32::from_be_bytes(body[..4].try_into().unwrap());
                match code {
                    0 => auth_ok = true,
                    12 => {
                        let server_final = std::str::from_utf8(&body[4..]).unwrap();
                        scram_verify_server_final(&finish.expected_server_final, server_final)
                            .unwrap();
                        authenticated = true;
                    }
                    other => panic!("unexpected auth request {other}"),
                }
            }
            b'Z' => break,
            b'E' => panic!("startup failed: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
    assert!(authenticated);
    assert!(auth_ok, "SCRAM must be followed by AuthenticationOk");
    drop(stream);
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
