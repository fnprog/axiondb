use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_metrics::{spawn_metrics_http_server, Metrics};

#[test]
fn test_metrics_persistence_and_prometheus_format() {
    let mut env = SimEnv::new(6001, FaultConfig::lossless());
    let metrics = Metrics::new();
    metrics.inc("queries_total", &[("role", "admin")], 3);
    metrics.set("connections", &[], 2);
    metrics
        .persist_json(&mut env, "metrics.snapshot.json")
        .unwrap();

    let loaded = Metrics::new();
    let count = loaded
        .load_json(&mut env, "metrics.snapshot.json")
        .unwrap();
    assert_eq!(count, 2);
    assert_eq!(loaded.to_json(), metrics.to_json());
    assert_eq!(loaded.get("queries_total", &[("role", "admin")]), 3);
    assert_eq!(loaded.get("connections", &[]), 2);

    let prom = metrics.to_prometheus();
    assert!(prom.contains("connections{} 2"));
    assert!(prom.contains("queries_total{role=\"admin\"} 3"));

    // Persisted JSON survives a simulated crash/reopen via the HAL environment.
    env.crash();
    let raw = env.open_file("metrics.snapshot.json").unwrap();
    let len = raw.len().unwrap() as usize;
    let mut bytes = vec![0u8; len];
    raw.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(String::from_utf8(bytes).unwrap(), metrics.to_json());
}

#[test]
fn test_metrics_http_exporter_json_prometheus_and_404() {
    let metrics = Arc::new(Metrics::new());
    metrics.inc("queries_total", &[], 5);
    let server = spawn_metrics_http_server("127.0.0.1:0", Arc::clone(&metrics)).unwrap();
    let addr = server.local_addr();

    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 OK"));
    assert!(response.contains("application/json"));
    assert!(response.contains("\"name\":\"queries_total\""));
    assert!(response.contains("\"value\":5"));

    metrics.inc("queries_total", &[], 2);
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .write_all(b"GET /metrics/prometheus HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.contains("text/plain"));
    assert!(response.contains("queries_total{} 7"));

    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .write_all(b"GET /unknown HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.contains("404 Not Found"));
}
