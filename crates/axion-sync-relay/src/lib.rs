//! Minimal std-only HTTP relay tier for Axion sync batches.
//!
//! Forwards `POST /sync`, `POST /sync/chunked`, and `GET /health` to an
//! upstream `axion-sync-server` authority, preserving status, content type, and
//! body bytes, with permissive CORS headers for browser clients.

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: String,
    pub content_type: String,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub listen_addr: String,
    pub upstream_addr: String,
}

impl RelayConfig {
    pub fn new(listen_addr: impl Into<String>, upstream_addr: impl Into<String>) -> Self {
        Self {
            listen_addr: listen_addr.into(),
            upstream_addr: upstream_addr.into(),
        }
    }
}

fn read_http_request(stream: &mut TcpStream) -> io::Result<Option<(String, String, Vec<u8>)>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated HTTP request",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
        if buf.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP headers too large",
            ));
        }
    }
    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    if content_length > 16 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "payload too large",
        ));
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated HTTP request body",
            ));
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    let path = target.split('?').next().unwrap_or("/").to_string();
    Ok(Some((method, path, body)))
}

/// Performs one HTTP request/response exchange to the upstream authority.
pub fn forward_request(
    upstream_addr: &str,
    method: &str,
    path: &str,
    body: &[u8],
) -> io::Result<HttpResponse> {
    let mut upstream = TcpStream::connect(upstream_addr)?;
    upstream.set_read_timeout(Some(Duration::from_secs(15)))?;
    upstream.set_write_timeout(Some(Duration::from_secs(15)))?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {upstream_addr}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    upstream.write_all(request.as_bytes())?;
    if !body.is_empty() {
        upstream.write_all(body)?;
    }
    upstream.flush()?;

    let mut raw = Vec::new();
    upstream.read_to_end(&mut raw)?;
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed upstream response"))?;
    let header_text = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let status_line = lines.next().unwrap_or("HTTP/1.1 502 Bad Gateway");
    let status = status_line
        .splitn(3, ' ')
        .skip(1)
        .collect::<Vec<_>>()
        .join(" ");
    let mut content_type = "application/octet-stream".to_string();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-type") {
                content_type = value.trim().to_string();
            }
        }
    }
    let body = raw[header_end + 4..].to_vec();
    Ok(HttpResponse {
        status: if status.is_empty() {
            "502 Bad Gateway".to_string()
        } else {
            status
        },
        content_type,
        body,
    })
}

fn write_response(stream: &mut TcpStream, response: &HttpResponse) {
    let header = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: content-type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\n\r\n",
        response.status,
        response.content_type,
        response.body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    if !response.body.is_empty() {
        let _ = stream.write_all(&response.body);
    }
    let _ = stream.flush();
}

fn handle_connection(mut stream: TcpStream, upstream_addr: &str) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let request = match read_http_request(&mut stream) {
        Ok(Some(request)) => request,
        Ok(None) => return,
        Err(err) => {
            write_response(
                &mut stream,
                &HttpResponse {
                    status: "400 Bad Request".to_string(),
                    content_type: "text/plain".to_string(),
                    body: err.to_string().into_bytes(),
                },
            );
            return;
        }
    };
    let (method, path, body) = request;
    if method == "OPTIONS" {
        write_response(
            &mut stream,
            &HttpResponse {
                status: "204 No Content".to_string(),
                content_type: "text/plain".to_string(),
                body: Vec::new(),
            },
        );
        return;
    }
    let allowed = matches!(
        (method.as_str(), path.as_str()),
        ("POST", "/sync") | ("POST", "/sync/chunked") | ("GET", "/health")
    );
    if !allowed {
        write_response(
            &mut stream,
            &HttpResponse {
                status: "404 Not Found".to_string(),
                content_type: "text/plain".to_string(),
                body: b"not found".to_vec(),
            },
        );
        return;
    }
    let response = match forward_request(upstream_addr, &method, &path, &body) {
        Ok(response) => response,
        Err(err) => HttpResponse {
            status: "502 Bad Gateway".to_string(),
            content_type: "text/plain".to_string(),
            body: format!("upstream error: {err}").into_bytes(),
        },
    };
    write_response(&mut stream, &response);
}

/// Runs the relay accept loop forever.
pub fn serve_relay(config: &RelayConfig) -> io::Result<()> {
    let listener = TcpListener::bind(&config.listen_addr)?;
    println!(
        "Axion sync relay listening on http://{} -> upstream {}",
        config.listen_addr, config.upstream_addr
    );
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let upstream = config.upstream_addr.clone();
                thread::spawn(move || handle_connection(stream, &upstream));
            }
            Err(err) => eprintln!("relay accept error: {err}"),
        }
    }
    Ok(())
}
