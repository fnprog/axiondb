//! Minimal blocking HTTP/1.1 client over `std::net` and deterministic retry policy.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use crate::error::ConnectorError;

pub const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
pub const MAX_HTTP_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpEndpoint {
    /// TCP `host:port` address.
    pub addr: String,
    /// Request target path (e.g. `/events`).
    pub path: String,
}

impl HttpEndpoint {
    pub fn new(addr: impl Into<String>, path: impl Into<String>) -> Self {
        let path = path.into();
        let path = if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        };
        Self {
            addr: addr.into(),
            path,
        }
    }
}

/// Deterministic exponential backoff expressed in logical ticks (used as ms when sleeping).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay_ticks: u64,
    pub max_delay_ticks: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ticks: 100,
            max_delay_ticks: 2_000,
        }
    }
}

impl RetryPolicy {
    pub fn new(max_attempts: u32, base_delay_ticks: u64, max_delay_ticks: u64) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            base_delay_ticks,
            max_delay_ticks,
        }
    }

    /// Delay after a failed 1-based attempt number.
    pub fn delay_after_failed_attempt(&self, failed_attempt: u32) -> u64 {
        if self.base_delay_ticks == 0 {
            return 0;
        }
        let shift = failed_attempt.saturating_sub(1).min(31);
        let delay = self
            .base_delay_ticks
            .saturating_mul(1u64.checked_shl(shift).unwrap_or(u64::MAX));
        if self.max_delay_ticks > 0 {
            delay.min(self.max_delay_ticks)
        } else {
            delay
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RetryTrace {
    pub attempts: u32,
    pub delays: Vec<u64>,
    pub last_status: Option<u16>,
    pub last_error: Option<String>,
}

pub fn status_is_retryable(status: u16) -> bool {
    status == 408 || status == 429 || status >= 500
}

pub fn http_request(
    endpoint: &HttpEndpoint,
    method: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<HttpResponse, ConnectorError> {
    if endpoint.addr.trim().is_empty() {
        return Err(ConnectorError::Config("empty HTTP address".to_string()));
    }
    let mut stream = TcpStream::connect(&endpoint.addr)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let body = body.unwrap_or(&[]);
    let mut request = format!(
        "{method} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n",
        endpoint.path, endpoint.addr
    );
    let mut has_content_length = false;
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("content-length") {
            has_content_length = true;
        }
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    if body.is_empty() {
        if !has_content_length {
            request.push_str("Content-Length: 0\r\n");
        }
    } else if !has_content_length {
        request.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()?;
    read_http_response(&mut stream)
}

fn read_http_response(stream: &mut TcpStream) -> Result<HttpResponse, ConnectorError> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Err(ConnectorError::Protocol(
                "connection closed before HTTP response headers".to_string(),
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            if header_end > MAX_HTTP_HEADER_BYTES {
                return Err(ConnectorError::Protocol(
                    "HTTP response headers too large".to_string(),
                ));
            }
            break;
        }
        if buf.len() > MAX_HTTP_HEADER_BYTES {
            return Err(ConnectorError::Protocol(
                "HTTP response headers too large".to_string(),
            ));
        }
    }
    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let status_line = lines
        .next()
        .ok_or_else(|| ConnectorError::Protocol("missing HTTP status line".to_string()))?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    if !version.starts_with("HTTP/1.") {
        return Err(ConnectorError::Protocol(format!(
            "unsupported HTTP response version {version}"
        )));
    }
    let status = parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| ConnectorError::Protocol("invalid HTTP status code".to_string()))?;
    let mut headers = BTreeMap::new();
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let key = name.trim().to_ascii_lowercase();
            let val = value.trim().to_string();
            if key == "content-length" {
                content_length =
                    Some(val.parse::<usize>().map_err(|_| {
                        ConnectorError::Protocol("invalid Content-Length".to_string())
                    })?);
            }
            headers.insert(key, val);
        }
    }
    let initial_body = buf[header_end..].to_vec();
    let chunked = headers
        .get("transfer-encoding")
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
    let body = if chunked {
        read_chunked_body(stream, initial_body)?
    } else if let Some(len) = content_length {
        if len > MAX_HTTP_BODY_BYTES {
            return Err(ConnectorError::Protocol(
                "HTTP response body too large".to_string(),
            ));
        }
        let mut body = initial_body;
        while body.len() < len {
            let n = stream.read(&mut chunk)?;
            if n == 0 {
                return Err(ConnectorError::Protocol(format!(
                    "truncated HTTP response body: expected {len}, got {}",
                    body.len()
                )));
            }
            body.extend_from_slice(&chunk[..n]);
            if body.len() > MAX_HTTP_BODY_BYTES {
                return Err(ConnectorError::Protocol(
                    "HTTP response body too large".to_string(),
                ));
            }
        }
        body.truncate(len);
        body
    } else {
        let mut body = initial_body;
        loop {
            let n = stream.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
            if body.len() > MAX_HTTP_BODY_BYTES {
                return Err(ConnectorError::Protocol(
                    "HTTP response body too large".to_string(),
                ));
            }
        }
        body
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

struct PrefixReader<'a> {
    stream: &'a mut TcpStream,
    prefix: Vec<u8>,
    pos: usize,
}

impl<'a> Read for PrefixReader<'a> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.pos < self.prefix.len() {
            let n = out.len().min(self.prefix.len() - self.pos);
            out[..n].copy_from_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            return Ok(n);
        }
        self.stream.read(out)
    }
}

fn read_http_line_limited<R: Read>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Vec<u8>, ConnectorError> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        let n = reader.read(&mut byte)?;
        if n == 0 {
            return Err(ConnectorError::Protocol(
                "truncated HTTP chunked response".to_string(),
            ));
        }
        line.push(byte[0]);
        if line.len() > max_bytes {
            return Err(ConnectorError::Protocol(
                "HTTP chunk line too long".to_string(),
            ));
        }
        if byte[0] == b'\n' {
            while matches!(line.last(), Some(b'\n' | b'\r')) {
                line.pop();
            }
            return Ok(line);
        }
    }
}

fn read_chunked_body(
    stream: &mut TcpStream,
    prefix: Vec<u8>,
) -> Result<Vec<u8>, ConnectorError> {
    let mut reader = PrefixReader {
        stream,
        prefix,
        pos: 0,
    };
    let mut body = Vec::new();
    loop {
        let line = read_http_line_limited(&mut reader, 256)?;
        let text = std::str::from_utf8(&line)
            .map_err(|_| ConnectorError::Protocol("invalid HTTP chunk size line".to_string()))?;
        let size_text = text.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| ConnectorError::Protocol("invalid HTTP chunk size".to_string()))?;
        if size == 0 {
            loop {
                let trailer = read_http_line_limited(&mut reader, MAX_HTTP_HEADER_BYTES)?;
                if trailer.is_empty() {
                    break;
                }
            }
            break;
        }
        if body.len().saturating_add(size) > MAX_HTTP_BODY_BYTES {
            return Err(ConnectorError::Protocol(
                "HTTP response body too large".to_string(),
            ));
        }
        let start = body.len();
        body.resize(start + size, 0);
        reader.read_exact(&mut body[start..])?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf)?;
        if crlf != *b"\r\n" {
            return Err(ConnectorError::Protocol(
                "malformed HTTP chunk terminator".to_string(),
            ));
        }
    }
    Ok(body)
}

/// Runs a request with deterministic retry/backoff. Retries connection errors, 408/429/5xx.
/// When `sleep_enabled`, waits `delay_ticks` milliseconds between attempts; otherwise only
/// records the delays in the returned trace.
pub fn http_request_with_retry(
    endpoint: &HttpEndpoint,
    method: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
    retry: &RetryPolicy,
    sleep_enabled: bool,
) -> (Result<HttpResponse, ConnectorError>, RetryTrace) {
    let mut trace = RetryTrace::default();
    let max_attempts = retry.max_attempts.max(1);
    loop {
        trace.attempts += 1;
        let result = http_request(endpoint, method, headers, body, timeout);
        match result {
            Ok(response) => {
                trace.last_status = Some(response.status);
                if !status_is_retryable(response.status) {
                    trace.last_error = None;
                    return (Ok(response), trace);
                }
                trace.last_error = Some(format!("HTTP status {}", response.status));
                if trace.attempts >= max_attempts {
                    return (
                        Err(ConnectorError::RetryExhausted {
                            attempts: trace.attempts,
                            last: trace.last_error.clone().unwrap_or_default(),
                        }),
                        trace,
                    );
                }
            }
            Err(err) => {
                trace.last_error = Some(err.to_string());
                if trace.attempts >= max_attempts {
                    return (
                        Err(ConnectorError::RetryExhausted {
                            attempts: trace.attempts,
                            last: trace.last_error.clone().unwrap_or_default(),
                        }),
                        trace,
                    );
                }
            }
        }
        let delay = retry.delay_after_failed_attempt(trace.attempts);
        trace.delays.push(delay);
        if sleep_enabled && delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
    }
}
