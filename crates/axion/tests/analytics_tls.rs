#![cfg(all(
    feature = "analytics",
    any(feature = "server", feature = "sql-http", feature = "sync")
))]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axion::analytics::{load_tls_config, AnalyticsHttpConfig, AnalyticsHttpServer};
use axion_hal::OsEnv;
use axion_schema::TableEngine;

const CERT: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem");
const KEY: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem");
const CA: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/ca_cert.pem");

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_analytics_tls_{}_{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn client_tls() -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut &CA[..]) {
        roots.add(cert.expect("CA cert")).expect("add root");
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
}

fn https_request(addr: std::net::SocketAddr, request: &str) -> String {
    let stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost".to_string())
        .expect("server name");
    let conn = rustls::ClientConnection::new(client_tls(), server_name).expect("client TLS");
    let mut tls_stream = rustls::StreamOwned::new(conn, stream);
    tls_stream
        .write_all(request.as_bytes())
        .expect("write HTTPS request");
    tls_stream.flush().expect("flush");
    let mut response = String::new();
    tls_stream.read_to_string(&mut response).expect("read response");
    response
}

#[test]
fn analytics_http_tls_serves_query_and_health() {
    let dir = TempDir::new();
    let env = OsEnv::new(dir.0.clone()).expect("open OsEnv");
    let mut engine = TableEngine::open_owned(env, "analytics_tls").expect("open engine");
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .expect("create table");
    let tls = load_tls_config(CERT, KEY).expect("TLS config");
    let config = AnalyticsHttpConfig::default().with_tls_config(tls);
    assert!(config.tls_enabled());
    let shutdown = Arc::new(AtomicBool::new(false));
    let server = AnalyticsHttpServer::bind_shared_with_shutdown(
        "127.0.0.1:0",
        Arc::new(Mutex::new(engine)),
        None,
        config,
        Arc::clone(&shutdown),
    )
    .expect("bind analytics TLS");
    let addr = server.local_addr();

    let response = https_request(
        addr,
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("\"ok\":true"), "{response}");

    let body = r#"{"sql":"SELECT id FROM items"}"#;
    let response = https_request(
        addr,
        &format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        ),
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("\"ok\":true"), "{response}");

    shutdown.store(true, Ordering::SeqCst);
    drop(server);
}
