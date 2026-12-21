use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

use axion_sync_relay::{forward_request, RelayConfig};

#[test]
fn forwards_sync_batch_and_maps_upstream_errors() {
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let upstream_addr = upstream.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        for incoming in upstream.incoming().take(2) {
            let mut stream = incoming.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 512];
            loop {
                let n = stream.read(&mut chunk).unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&buf[..pos + 4]).into_owned();
                    let content_length = header
                        .lines()
                        .find_map(|line| line.strip_prefix("Content-Length: "))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() >= pos + 4 + content_length {
                        break;
                    }
                }
            }
            let request = String::from_utf8_lossy(&buf).into_owned();
            assert!(request.starts_with("POST /sync HTTP/1.1"));
            assert!(request.contains("body-bytes"));
            let body = b"reply-batch";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
            stream.flush().unwrap();
        }
    });
    let response = forward_request(&upstream_addr, "POST", "/sync", b"body-bytes").unwrap();
    assert_eq!(response.status, "200 OK");
    assert_eq!(response.content_type, "application/octet-stream");
    assert_eq!(response.body, b"reply-batch");
    let response = forward_request(&upstream_addr, "POST", "/sync", b"body-bytes").unwrap();
    assert_eq!(response.body, b"reply-batch");
    handle.join().unwrap();

    let cfg = RelayConfig::new("127.0.0.1:0", "127.0.0.1:1");
    assert_eq!(cfg.listen_addr, "127.0.0.1:0");
    let err = forward_request("127.0.0.1:1", "GET", "/health", &[]);
    assert!(err.is_err());
}
