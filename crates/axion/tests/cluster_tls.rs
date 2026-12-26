#![cfg(feature = "cluster")]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axion::{ShardedClusterServeConfig, ShardedSqlServer};
use axion_sql_http::SqlHttpConfig;

const CERT: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem");
const KEY: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem");
const CA: &[u8] = include_bytes!("../../axion-pgwire/tests/fixtures/ca_cert.pem");

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);
        let dir = std::env::temp_dir().join(format!(
            "axion_sharded_tls_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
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
fn sharded_cluster_http_serves_tls_only() {
    let dir = TempDir::new();
    let shard_dirs: Vec<PathBuf> = (0..2)
        .map(|idx| {
            let path = dir.0.join(format!("shard-{idx}"));
            std::fs::create_dir_all(&path).unwrap();
            path
        })
        .collect();
    let coord = dir.0.join("coordinator");
    std::fs::create_dir_all(&coord).unwrap();
    let config = SqlHttpConfig::default()
        .with_tls(CERT, KEY)
        .expect("TLS config");
    assert!(config.tls_enabled());
    let shutdown = Arc::new(AtomicBool::new(false));
    let mut server = ShardedSqlServer::bind_disk(
        &shard_dirs,
        &[coord],
        ShardedClusterServeConfig {
            http_addr: "127.0.0.1:0".to_string(),
            sql_http: config,
            shutdown_grace: Duration::from_secs(2),
        },
        Arc::clone(&shutdown),
    )
    .expect("bind sharded TLS server");
    let addr = server.local_http_addr().expect("http addr");

    let response = https_request(
        addr,
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("\"ok\":true"), "{response}");

    shutdown.store(true, Ordering::SeqCst);
    server.stop().expect("stop sharded TLS server");
}
