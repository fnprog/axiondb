//! Minimal HTTP exporter for structured metrics (`GET /metrics`, `/metrics/prometheus`).

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

use crate::Metrics;

pub struct MetricsHttpServer {
    addr: SocketAddr,
}

impl MetricsHttpServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

fn handle_connection(mut stream: TcpStream, metrics: Arc<Metrics>) {
    let mut request = [0u8; 2048];
    let n = match stream.read(&mut request) {
        Ok(n) => n,
        Err(_) => return,
    };
    let text = String::from_utf8_lossy(&request[..n]);
    let mut lines = text.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    let (status, content_type, body) = if method != "GET" {
        ("405 Method Not Allowed", "text/plain", "method not allowed\n".to_string())
    } else if path == "/metrics" || path.starts_with("/metrics?") {
        ("200 OK", "application/json", metrics.to_json())
    } else if path == "/metrics/prometheus" {
        ("200 OK", "text/plain; version=0.0.4", metrics.to_prometheus())
    } else {
        ("404 Not Found", "text/plain", "not found\n".to_string())
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

/// Spawns a background HTTP exporter bound at `addr` (use port 0 for an ephemeral port).
pub fn spawn_metrics_http_server(addr: &str, metrics: Arc<Metrics>) -> io::Result<MetricsHttpServer> {
    let listener = TcpListener::bind(addr)?;
    let local_addr = listener.local_addr()?;
    thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(stream) = incoming else {
                continue;
            };
            let metrics = Arc::clone(&metrics);
            thread::spawn(move || handle_connection(stream, metrics));
        }
    });
    Ok(MetricsHttpServer { addr: local_addr })
}
