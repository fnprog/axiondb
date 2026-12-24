use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_pgwire::{ApiKeyStore, PgClient, PgServer, PgServerConfig};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axiondb_prodhttp_{tag}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http_request(addr: SocketAddr, request: &str) -> String {
    http_request_raw(addr, request.as_bytes())
}

fn http_request_raw(addr: SocketAddr, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).to_string()
}

fn post_json(addr: SocketAddr, token: Option<&str>, body: &str) -> String {
    let auth = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST /keys HTTP/1.1\r\nHost: x\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    http_request(addr, &request)
}

fn response_body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

#[test]
fn test_admin_http_post_keys_mint_persist_reload_revoke_and_audit() {
    let dir = temp_dir("mint");
    let keys_path = dir.join("api_keys.json");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "key_db").unwrap()));
    let config = PgServerConfig::default()
        .with_api_keys_file(&keys_path)
        .with_admin_token("admin-secret");
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();

    let created = post_json(
        admin_addr,
        Some("admin-secret"),
        r#"{"user":"svc","role":"read_only","id":"svc1","tenant":"acme","claims":{"team":"data"},"tables":["docs"],"indexes":["idx*"],"created_at":123,"expires_at":null}"#,
    );
    assert!(
        created.starts_with("HTTP/1.1 201 Created"),
        "unexpected response: {created}"
    );
    assert!(created.contains("Content-Type: application/json"));
    let body = response_body(&created);
    assert!(body.contains("\"id\":\"svc1\""));
    assert!(body.contains("\"api_key\":\"axk_svc1_"));
    assert!(body.contains("\"metadata\":{"));
    assert!(body.contains("\"user\":\"svc\""));
    assert!(body.contains("\"role\":\"read_only\""));
    assert!(body.contains("\"tenant\":\"acme\""));
    assert!(body.contains("\"team\":\"data\""));
    assert!(body.contains("\"tables\":[\"docs\"]"));
    assert!(body.contains("\"indexes\":[\"idx*\"]"));
    let secret = body
        .split_once("\"api_key\":\"")
        .unwrap()
        .1
        .split_once('"')
        .unwrap()
        .0
        .to_string();
    assert!(secret.starts_with("axk_svc1_"));

    let listed = http_request(
        admin_addr,
        "GET /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(listed.starts_with("HTTP/1.1 200 OK"));
    assert!(listed.contains("\"id\":\"svc1\""));
    assert!(!listed.contains(&secret));
    assert!(!listed.contains("hash"));

    let metadata = server.api_keys().authenticate(&secret, 0).unwrap();
    assert_eq!(metadata.user, "svc");
    assert_eq!(metadata.tenant.as_deref(), Some("acme"));
    assert_eq!(metadata.tables, vec!["docs".to_string()]);
    assert_eq!(metadata.indexes, vec!["idx*".to_string()]);

    // The minted key authenticates over PGWire.
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "svc",
        "axiondb",
        &secret,
        false,
    )
    .unwrap();
    assert!(client.query("SELECT 1;").unwrap().error.is_none());
    client.close().unwrap();
    accept.join().unwrap();

    // Persisted state supports authentication after reload and never stores the secret.
    let reloaded = ApiKeyStore::load_file(&keys_path).unwrap();
    assert_eq!(reloaded.authenticate(&secret, 0).unwrap().id, "svc1");
    let persisted = std::fs::read_to_string(&keys_path).unwrap();
    assert!(!persisted.contains(&secret));

    let audit = http_request(
        admin_addr,
        "GET /audit HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(audit.contains("created API key id=svc1"));
    assert!(!audit.contains(&secret));
    assert_eq!(
        server
            .metrics()
            .get("pgwire_admin_api_keys_created_total", &[]),
        1
    );

    let revoke = http_request(
        admin_addr,
        "POST /keys/svc1/revoke HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(revoke.starts_with("HTTP/1.1 200 OK"));
    assert!(server.api_keys().get("svc1").unwrap().revoked);
    assert!(server.api_keys().authenticate(&secret, 0).is_err());
    let reloaded = ApiKeyStore::load_file(&keys_path).unwrap();
    assert!(reloaded.get("svc1").unwrap().revoked);
    assert!(reloaded.authenticate(&secret, 0).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_admin_http_post_keys_rejects_malformed_unauthorized_oversized_and_truncated() {
    let dir = temp_dir("reject");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "reject_db").unwrap()));
    let config = PgServerConfig::default().with_admin_token("admin-secret");
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();

    let valid_body = r#"{"user":"svc","role":"read_only","id":"dup"}"#;
    let unauthorized = post_json(admin_addr, None, valid_body);
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"));
    let wrong = post_json(admin_addr, Some("nope"), valid_body);
    assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"));
    assert_eq!(server.api_keys().len(), 0);

    for body in [
        r#"{"user":"svc","role":"read_only""#,
        r#"{"user":"svc","role":"superuser"}"#,
        r#"{"user":"svc","role":"read_only","extra":true}"#,
        r#"{"user":"svc","role":"read_only","tables":"docs"}"#,
        r#"{"user":"","role":"read_only"}"#,
        r#"{"role":"read_only"}"#,
        r#"{"user":"svc","role":"read_only","id":"bad/id"}"#,
        r#"{"user":"svc","role":"read_only","created_at":-1}"#,
    ] {
        let response = post_json(admin_addr, Some("admin-secret"), body);
        assert!(
            response.starts_with("HTTP/1.1 400 Bad Request"),
            "body {body} yielded {response}"
        );
    }
    assert_eq!(server.api_keys().len(), 0);

    let created = post_json(admin_addr, Some("admin-secret"), valid_body);
    assert!(created.starts_with("HTTP/1.1 201 Created"));
    assert!(!created.contains("admin-secret"));
    let duplicate = post_json(admin_addr, Some("admin-secret"), valid_body);
    assert!(duplicate.starts_with("HTTP/1.1 409 Conflict"));

    let oversized = http_request(
        admin_addr,
        "POST /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\nContent-Length: 9000\r\n\r\n",
    );
    assert!(oversized.starts_with("HTTP/1.1 413 Payload Too Large"), "{oversized}");

    let truncated = http_request(
        admin_addr,
        "POST /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\nContent-Length: 20\r\n\r\n{\"user\":",
    );
    assert!(truncated.starts_with("HTTP/1.1 400 Bad Request"), "{truncated}");

    let bad_length = http_request(
        admin_addr,
        "POST /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\nContent-Length: abc\r\n\r\n",
    );
    assert!(bad_length.starts_with("HTTP/1.1 400 Bad Request"), "{bad_length}");

    let chunked = http_request(
        admin_addr,
        "POST /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\nTransfer-Encoding: chunked\r\n\r\n",
    );
    assert!(chunked.starts_with("HTTP/1.1 400 Bad Request"), "{chunked}");
    assert_eq!(server.api_keys().len(), 1);

    // Persistence failures roll back and surface as 500 without exposing internals.
    server.api_keys().set_persist_path(dir.clone());
    let persist_failure = post_json(
        admin_addr,
        Some("admin-secret"),
        r#"{"user":"svc","role":"read_only","id":"failpersist"}"#,
    );
    assert!(
        persist_failure.starts_with("HTTP/1.1 500 Internal Server Error"),
        "{persist_failure}"
    );
    assert!(server.api_keys().get("failpersist").is_none());
    assert_eq!(server.api_keys().len(), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_admin_http_prometheus_route_and_json_metrics_preserved() {
    let dir = temp_dir("prom");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "prom_db").unwrap()));
    let config = PgServerConfig::default().with_admin_token("admin-secret");
    let server = PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();

    let unauthorized = http_request(
        admin_addr,
        "GET /metrics/prometheus HTTP/1.1\r\nHost: x\r\n\r\n",
    );
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"));
    let wrong = http_request(
        admin_addr,
        "GET /metrics/prometheus HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer nope\r\n\r\n",
    );
    assert!(wrong.starts_with("HTTP/1.1 401 Unauthorized"));

    let prometheus = http_request(
        admin_addr,
        "GET /metrics/prometheus HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(prometheus.starts_with("HTTP/1.1 200 OK"));
    assert!(prometheus.contains("Content-Type: text/plain; version=0.0.4\r\n"));
    let body = response_body(&prometheus);
    assert!(body.contains("pgwire_connections_active{"));
    assert!(body.contains("pgwire_connections_limit{"));
    assert!(!body.starts_with('{'));

    let json = http_request(
        admin_addr,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(json.starts_with("HTTP/1.1 200 OK"));
    assert!(json.contains("Content-Type: application/json\r\n"));
    assert!(response_body(&json).starts_with("{\"metrics\":["));

    let method_not_allowed = http_request(
        admin_addr,
        "POST /metrics/prometheus HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(method_not_allowed.starts_with("HTTP/1.1 405 Method Not Allowed"));

    let health = http_request(admin_addr, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(health.starts_with("HTTP/1.1 200 OK"));

    let _ = std::fs::remove_dir_all(&dir);
}
