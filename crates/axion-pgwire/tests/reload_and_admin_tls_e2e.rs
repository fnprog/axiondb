use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{
    load_client_tls_config, load_tls_config, PgAuthConfig, PgClient, PgRole, PgServer,
    PgServerConfig, StaticAuthenticator,
};
use axion_schema::TableEngine;

const CERT1: &[u8] = include_bytes!("fixtures/server_cert.pem");
const KEY1: &[u8] = include_bytes!("fixtures/server_key.pem");
const CA1: &[u8] = include_bytes!("fixtures/ca_cert.pem");
const CERT2: &[u8] = include_bytes!("fixtures/server2_cert.pem");
const KEY2: &[u8] = include_bytes!("fixtures/server2_key.pem");
const CA2: &[u8] = include_bytes!("fixtures/ca2_cert.pem");

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_reload_tls_{tag}_{}",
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
    let _ = stream.read_to_string(&mut response);
    response
}

fn https_request(
    addr: SocketAddr,
    tls: Arc<rustls::ClientConfig>,
    request: &str,
) -> io::Result<String> {
    let stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let server_name =
        rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
    let conn = rustls::ClientConnection::new(tls, server_name)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    let mut tls_stream = rustls::StreamOwned::new(conn, stream);
    tls_stream.write_all(request.as_bytes())?;
    tls_stream.flush()?;
    let mut response = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        match tls_stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => response.extend_from_slice(&chunk[..n]),
            Err(err)
                if err.kind() == io::ErrorKind::UnexpectedEof && !response.is_empty() =>
            {
                break;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(String::from_utf8_lossy(&response).to_string())
}

#[test]
fn test_admin_http_tls_health_metrics_auth_and_plaintext_preserved() {
    let dir = temp_dir("admin_tls");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "admin_tls_db").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_admin_tls(CERT1, KEY1)
        .unwrap();
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let addr = admin.local_addr();
    let client_tls = load_client_tls_config(CA1).unwrap();

    let health = https_request(
        addr,
        Arc::clone(&client_tls),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
    assert!(health.contains("{\"status\":\"ok\"}"), "{health}");

    let unauthorized = https_request(
        addr,
        Arc::clone(&client_tls),
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"), "{unauthorized}");

    let metrics = https_request(
        addr,
        Arc::clone(&client_tls),
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer admin-secret\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(metrics.starts_with("HTTP/1.1 200 OK"), "{metrics}");
    assert!(metrics.contains("pgwire_connections_active"), "{metrics}");

    // Plaintext HTTP to a TLS admin listener must not be answered.
    let plaintext = http_request(addr, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(
        !plaintext.contains("200 OK") && !plaintext.contains("\"status\":\"ok\""),
        "plaintext unexpectedly answered on TLS admin listener: {plaintext:?}"
    );

    // Malformed PEM is rejected by the builder.
    assert!(PgServerConfig::default().with_admin_tls(b"bad", b"bad").is_err());

    // Plaintext admin mode still works when admin_tls is unset.
    let mut env2 = OsEnv::new(dir.join("plain")).unwrap();
    let engine2 = Arc::new(Mutex::new(TableEngine::open(&mut env2, "plain_admin_db").unwrap()));
    let plain_server = PgServer::bind_with_config(
        "127.0.0.1:0",
        engine2,
        PgServerConfig::default().with_admin_token("tok"),
    )
    .unwrap();
    let plain_admin = plain_server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let plain_health = http_request(
        plain_admin.local_addr(),
        "GET /health HTTP/1.1\r\nHost: x\r\n\r\n",
    );
    assert!(plain_health.starts_with("HTTP/1.1 200 OK"), "{plain_health}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_reload_config_swaps_scram_tls_and_admin_tls_and_rejects_invalid() {
    let dir = temp_dir("reload");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "reload_db").unwrap()));

    let mut config = PgServerConfig::default()
        .with_admin_token("tok1")
        .with_admin_tls(CERT1, KEY1)
        .unwrap();
    config.auth = Some(PgAuthConfig::new().with_user_role("alice", "oldpw", PgRole::Admin));
    config.tls = Some(load_tls_config(CERT1, KEY1).unwrap());
    config.require_tls = true;

    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let admin = Arc::new(server.spawn_admin_http_server("127.0.0.1:0").unwrap());
    let admin_addr = admin.local_addr();
    let shutdown = Arc::new(AtomicBool::new(false));
    let serve_server = Arc::clone(&server);
    let serve_flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || serve_server.serve_with_shutdown(serve_flag));

    let ca1 = load_client_tls_config(CA1).unwrap();
    let ca2 = load_client_tls_config(CA2).unwrap();

    // Initial admin HTTPS and PGWire TLS/SCRAM work with certificate pair 1.
    let admin_health = https_request(
        admin_addr,
        Arc::clone(&ca1),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(admin_health.starts_with("HTTP/1.1 200 OK"), "{admin_health}");

    let mut existing_client = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        Arc::clone(&ca1),
        "localhost",
    )
    .unwrap();
    assert!(existing_client.query("SELECT 1;").unwrap().error.is_none());

    // Reload credentials, PGWire TLS, admin TLS, and admin token together.
    let mut new_config = PgServerConfig::default()
        .with_admin_token("tok2")
        .with_admin_tls(CERT2, KEY2)
        .unwrap();
    new_config.auth = Some(PgAuthConfig::new().with_user_role("alice", "newpw", PgRole::ReadOnly));
    new_config.tls = Some(load_tls_config(CERT2, KEY2).unwrap());
    new_config.require_tls = true;
    server.reload_config(new_config).unwrap();

    // Existing TLS/authenticated session keeps working after the atomic swap.
    assert!(existing_client.query("SELECT 1;").unwrap().error.is_none());

    // New connections use the reloaded certificate and credentials.
    let old_cert = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("newpw"),
        Arc::clone(&ca1),
        "localhost",
    );
    assert!(old_cert.is_err(), "old CA unexpectedly accepted reloaded cert");

    let old_password = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        Arc::clone(&ca2),
        "localhost",
    );
    assert!(old_password.is_err(), "old password unexpectedly accepted after reload");

    let mut new_client = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("newpw"),
        Arc::clone(&ca2),
        "localhost",
    )
    .unwrap();
    let ddl_denied = new_client
        .query("CREATE TABLE should_fail (id INT PRIMARY KEY);")
        .unwrap();
    assert_eq!(ddl_denied.error.as_ref().unwrap().0, "42501");
    new_client.close().unwrap();

    // Admin listener uses the new cert and token for new connections.
    let old_admin_tls = https_request(
        admin_addr,
        Arc::clone(&ca1),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(old_admin_tls.is_err(), "old admin CA unexpectedly accepted new cert");
    let admin_health2 = https_request(
        admin_addr,
        Arc::clone(&ca2),
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(admin_health2.starts_with("HTTP/1.1 200 OK"), "{admin_health2}");
    let old_token = https_request(
        admin_addr,
        Arc::clone(&ca2),
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok1\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(old_token.starts_with("HTTP/1.1 401 Unauthorized"), "{old_token}");
    let new_token = https_request(
        admin_addr,
        Arc::clone(&ca2),
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok2\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    assert!(new_token.starts_with("HTTP/1.1 200 OK"), "{new_token}");

    // Immutable field changes fail closed and leave the previous config active.
    let mut immutable_change = server.config();
    immutable_change.max_connections = Some(7);
    immutable_change.auth = Some(PgAuthConfig::new().with_user_role(
        "alice",
        "bogus",
        PgRole::Admin,
    ));
    let err = server.reload_config(immutable_change).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("immutable"), "{err}");
    let mut state_flush_change = server.config();
    state_flush_change.state_flush_interval = Some(Duration::from_millis(250));
    let err = server.reload_config(state_flush_change).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(
        err.to_string().contains("immutable") && err.to_string().contains("state_flush_interval"),
        "{err}"
    );
    let current = server.config();
    assert_eq!(current.admin_token.as_deref(), Some("tok2"));
    assert_eq!(
        current
            .auth
            .as_ref()
            .and_then(|auth| auth.credentials.get("alice"))
            .map(String::as_str),
        Some("newpw")
    );
    assert!(current.tls.is_some());
    assert!(current.admin_tls.is_some());

    let mut invalid_require_tls = PgServerConfig::default();
    invalid_require_tls.require_tls = true;
    let err = server.reload_config(invalid_require_tls).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("require_tls"), "{err}");

    // Still serving with the last valid config after rejected reloads.
    let mut still_valid = PgClient::connect_tls(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("newpw"),
        Arc::clone(&ca2),
        "localhost",
    )
    .unwrap();
    assert!(still_valid.query("SELECT 1;").unwrap().error.is_none());
    still_valid.close().unwrap();
    existing_client.close().unwrap();

    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_reload_config_swaps_pluggable_authenticator() {
    let dir = temp_dir("reload_authenticator");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "reload_auth_db").unwrap(),
    ));
    let old_auth = StaticAuthenticator::new()
        .with_user("alice", "oldpw", PgRole::ReadOnly);
    let config = PgServerConfig::default()
        .with_admin_token("tok")
        .with_authenticator(Arc::new(old_auth));
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();
    let shutdown = Arc::new(AtomicBool::new(false));
    let serve_server = Arc::clone(&server);
    let serve_flag = Arc::clone(&shutdown);
    let serve_thread = thread::spawn(move || serve_server.serve_with_shutdown(serve_flag));

    let mut old_login = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        false,
    )
    .unwrap();
    assert!(old_login.query("SELECT 1;").unwrap().error.is_none());

    let new_auth = StaticAuthenticator::new()
        .with_user("alice", "newpw", PgRole::Admin);
    let mut new_config = server.config();
    new_config.authenticator = Some(Arc::new(new_auth));
    server.reload_config(new_config).unwrap();

    // Existing session keeps the old authenticator snapshot.
    assert!(old_login.query("SELECT 1;").unwrap().error.is_none());
    let old_login_again = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("oldpw"),
        false,
    );
    assert!(old_login_again.is_err(), "old authenticator credential still accepted");
    let mut new_login = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("newpw"),
        false,
    )
    .unwrap();
    assert!(new_login
        .query("CREATE TABLE reloaded_auth_ok (id INT PRIMARY KEY);")
        .unwrap()
        .error
        .is_none());

    let config_http = http_request(
        admin_addr,
        "GET /config HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\n\r\n",
    );
    assert!(config_http.contains("\"authenticator\":\"static_password\""), "{config_http}");
    assert!(config_http.contains("\"auth_required\":true"), "{config_http}");

    // Removing the authenticator on reload is reflected in /config too.
    let mut removed = server.config();
    removed.authenticator = None;
    server.reload_config(removed).unwrap();
    let config_http = http_request(
        admin_addr,
        "GET /config HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\n\r\n",
    );
    assert!(config_http.contains("\"authenticator\":null"), "{config_http}");
    assert!(config_http.contains("\"auth_required\":false"), "{config_http}");

    new_login.close().unwrap();
    old_login.close().unwrap();
    shutdown.store(true, Ordering::SeqCst);
    serve_thread.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
