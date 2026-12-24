//! HTTP / S3-style remote object-store adapter over an injectable transport.
//!
//! `HttpObjectStore<T>` maps the [`ObjectStore`] contract to HTTP verbs with conditional
//! headers (`If-Match`, `If-None-Match`, `Range`) and version headers (`x-axion-version`).
//! `MockHttpTransport` is a deterministic in-process mock server for tests; the optional
//! `http-transport` feature adds a plain-HTTP/1.1 `TcpHttpTransport` (no TLS).
//!
//! S3 signing hook: pass a [`RequestSigner`] via [`HttpObjectStore::with_signer`]. The adapter
//! signs every fully-built request (method, path, query, headers, body) right before handing
//! it to the transport, so an AWS SigV4 implementation can add `x-amz-date`,
//! `x-amz-content-sha256`, `Authorization`, and the canonical `Host` header. TLS and
//! SigV4 itself are intentionally left to the embedding edge service.

use std::collections::BTreeMap;

use crate::error::StoreError;
use crate::object_store::{validate_key, ObjectMeta, ObjectStore};

const VERSION_HEADER: &str = "x-axion-version";
const ACTUAL_VERSION_HEADER: &str = "x-axion-actual-version";

/// Minimal HTTP request used by [`HttpTransport`] implementations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    /// Percent-encoded absolute path, starting with `/`.
    pub path: String,
    pub query: BTreeMap<String, String>,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn new(method: &str, path: impl Into<String>) -> Self {
        Self {
            method: method.to_string(),
            path: path.into(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    pub fn with_header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers
            .insert(name.to_ascii_lowercase(), value.into());
        self
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Encodes the request as an HTTP/1.1 wire message.
    pub fn to_http_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let target = if self.query.is_empty() {
            self.path.clone()
        } else {
            let query = self
                .query
                .iter()
                .map(|(k, v)| format!("{}={}", percent_encode(k, false), percent_encode(v, false)))
                .collect::<Vec<_>>()
                .join("&");
            format!("{}?{}", self.path, query)
        };
        out.extend_from_slice(format!("{} {} HTTP/1.1\r\n", self.method, target).as_bytes());
        if !self.headers.contains_key("host") {
            out.extend_from_slice(b"Host: localhost\r\n");
        }
        for (name, value) in &self.headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(format!("Content-Length: {}\r\n", self.body.len()).as_bytes());
        out.extend_from_slice(b"Connection: close\r\n\r\n");
        out.extend_from_slice(&self.body);
        out
    }
}

/// Minimal HTTP response returned by [`HttpTransport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn new(status: u16) -> Self {
        Self {
            status,
            headers: BTreeMap::new(),
            body: Vec::new(),
        }
    }

    pub fn with_header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers
            .insert(name.to_ascii_lowercase(), value.into());
        self
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }
}

/// Transport abstraction so the HTTP object store can run over a mock, TCP, or custom TLS client.
pub trait HttpTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError>;
}

/// Hook applied to every outbound request (e.g. AWS SigV4 signing).
pub trait RequestSigner {
    fn sign(&self, request: &mut HttpRequest) -> Result<(), StoreError>;
}

fn percent_encode(text: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if unreserved || (keep_slash && byte == b'/') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn percent_decode(text: &str) -> Result<String, StoreError> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(StoreError::InvalidInput(
                    "malformed percent-encoding".to_string(),
                ));
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .map_err(|_| StoreError::InvalidInput("malformed percent-encoding".to_string()))?;
            let value = u8::from_str_radix(hex, 16)
                .map_err(|_| StoreError::InvalidInput("malformed percent-encoding".to_string()))?;
            out.push(value);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| StoreError::InvalidInput("non-UTF8 percent-encoded path".to_string()))
}

fn parse_u64_header<'a>(
    response: &'a HttpResponse,
    name: &str,
) -> Result<u64, StoreError> {
    response
        .header(name)
        .and_then(|v| v.trim().trim_matches('"').parse::<u64>().ok())
        .ok_or_else(|| {
            StoreError::Io(format!(
                "missing or invalid {name} header in HTTP object-store response"
            ))
        })
}

fn parse_range_header(header: &str, len: usize) -> Result<(usize, usize), StoreError> {
    let spec = header
        .strip_prefix("bytes=")
        .ok_or_else(|| StoreError::InvalidInput(format!("unsupported Range header {header:?}")))?;
    let (start, end) = spec
        .split_once('-')
        .ok_or_else(|| StoreError::InvalidInput(format!("invalid Range header {header:?}")))?;
    let start = start
        .parse::<u64>()
        .map_err(|_| StoreError::InvalidInput(format!("invalid Range header {header:?}")))?
        as usize;
    let end = if end.is_empty() {
        len.saturating_sub(1)
    } else {
        end.parse::<u64>()
            .map_err(|_| StoreError::InvalidInput(format!("invalid Range header {header:?}")))?
            as usize
    };
    Ok((start, end))
}

fn map_status(response: HttpResponse) -> Result<HttpResponse, StoreError> {
    match response.status {
        200..=299 => Ok(response),
        404 => Err(StoreError::NotFound),
        409 => Err(StoreError::AlreadyExists),
        412 => Err(StoreError::Conflict {
            expected: None,
            actual: response
                .header(ACTUAL_VERSION_HEADER)
                .and_then(|v| v.parse().ok()),
        }),
        other => Err(StoreError::Io(format!(
            "HTTP object store returned status {other}: {}",
            String::from_utf8_lossy(&response.body)
        ))),
    }
}

/// HTTP object-store adapter implementing [`ObjectStore`].
pub struct HttpObjectStore<T: HttpTransport> {
    transport: T,
    prefix: String,
    signer: Option<Box<dyn RequestSigner>>,
}

impl<T: HttpTransport> HttpObjectStore<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            prefix: String::new(),
            signer: None,
        }
    }

    /// Mounts the store under a path prefix such as `/bucket` (no trailing slash).
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        let mut prefix = prefix.into();
        while prefix.ends_with('/') {
            prefix.pop();
        }
        if !prefix.is_empty() && !prefix.starts_with('/') {
            prefix.insert(0, '/');
        }
        self.prefix = prefix;
        self
    }

    pub fn with_signer(mut self, signer: Box<dyn RequestSigner>) -> Self {
        self.signer = Some(signer);
        self
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    fn object_path(&self, key: &str) -> String {
        format!("{}/{}", self.prefix, percent_encode(key, true))
    }

    fn send(&mut self, mut request: HttpRequest) -> Result<HttpResponse, StoreError> {
        if let Some(signer) = &self.signer {
            signer.sign(&mut request)?;
        }
        self.transport.send(&request)
    }

    fn put_versioned(
        &mut self,
        key: &str,
        expected: Option<u64>,
        create_only: bool,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        validate_key(key)?;
        let mut request = HttpRequest::new("PUT", self.object_path(key));
        request.body = data.to_vec();
        if create_only {
            request.headers.insert("if-none-match".to_string(), "*".to_string());
        } else if let Some(expected) = expected {
            request
                .headers
                .insert("if-match".to_string(), format!("\"{expected}\""));
        }
        let response = self.send(request)?;
        if response.status == 412 {
            let actual = response
                .header(ACTUAL_VERSION_HEADER)
                .and_then(|v| v.parse().ok());
            return Err(StoreError::Conflict { expected, actual });
        }
        let response = map_status(response)?;
        parse_u64_header(&response, VERSION_HEADER)
    }
}

impl<T: HttpTransport> ObjectStore for HttpObjectStore<T> {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        self.put_versioned(key, None, false, data)
    }

    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        validate_key(key)?;
        let mut request = HttpRequest::new("PUT", self.object_path(key));
        request.body = data.to_vec();
        request.headers.insert("if-none-match".to_string(), "*".to_string());
        let response = self.send(request)?;
        if response.status == 412 || response.status == 409 {
            return Ok(None);
        }
        let response = map_status(response)?;
        parse_u64_header(&response, VERSION_HEADER).map(Some)
    }

    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        if expected.is_none() {
            return self.put_versioned(key, expected, true, data);
        }
        self.put_versioned(key, expected, false, data)
    }

    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        let response = self.send(HttpRequest::new("GET", self.object_path(key)))?;
        Ok(map_status(response)?.body)
    }

    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        validate_key(key)?;
        if len == 0 {
            self.head(key)?;
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(len - 1);
        let request = HttpRequest::new("GET", self.object_path(key))
            .with_header("range", format!("bytes={offset}-{end}"));
        let response = self.send(request)?;
        Ok(map_status(response)?.body)
    }

    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        validate_key(key)?;
        let response = self.send(HttpRequest::new("HEAD", self.object_path(key)))?;
        let response = map_status(response)?;
        let version = parse_u64_header(&response, VERSION_HEADER)?;
        let size = response
            .header("content-length")
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| StoreError::Io("missing content-length header".to_string()))?;
        Ok(ObjectMeta {
            key: key.to_string(),
            version,
            size,
        })
    }

    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        let mut request = HttpRequest::new("GET", format!("{}/", self.prefix));
        request.query.insert("list".to_string(), "1".to_string());
        request.query.insert("prefix".to_string(), prefix.to_string());
        let response = map_status(self.send(request)?)?;
        let body = String::from_utf8(response.body)
            .map_err(|_| StoreError::Io("non-UTF8 list response".to_string()))?;
        let mut out = Vec::new();
        for line in body.lines() {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.splitn(3, '\t');
            let key = parts
                .next()
                .ok_or_else(|| StoreError::Io("malformed list line".to_string()))?;
            let version = parts
                .next()
                .ok_or_else(|| StoreError::Io("malformed list line".to_string()))?
                .parse::<u64>()
                .map_err(|_| StoreError::Io("malformed list version".to_string()))?;
            let size = parts
                .next()
                .ok_or_else(|| StoreError::Io("malformed list line".to_string()))?
                .parse::<u64>()
                .map_err(|_| StoreError::Io("malformed list size".to_string()))?;
            out.push(ObjectMeta {
                key: key.to_string(),
                version,
                size,
            });
        }
        Ok(out)
    }

    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        validate_key(key)?;
        let response = self.send(HttpRequest::new("DELETE", self.object_path(key)))?;
        map_status(response).map(|_| ())
    }
}

/// Deterministic in-process HTTP mock server implementing the object-store protocol.
#[derive(Debug, Default, Clone)]
pub struct MockHttpTransport {
    objects: BTreeMap<String, (u64, Vec<u8>)>,
    requests: Vec<HttpRequest>,
}

impl MockHttpTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn requests(&self) -> &[HttpRequest] {
        &self.requests
    }

    fn object_key(path: &str) -> Result<String, StoreError> {
        let key = path
            .trim_start_matches('/')
            .strip_suffix('/')
            .unwrap_or(path.trim_start_matches('/'));
        percent_decode(key)
    }

    fn respond(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        let method = request.method.as_str();
        if method == "GET" && request.query.get("list").map(String::as_str) == Some("1") {
            let prefix = request.query.get("prefix").cloned().unwrap_or_default();
            let mount = request.path.trim_matches('/');
            let mut body = String::new();
            for (key, (version, data)) in &self.objects {
                let relative = if mount.is_empty() {
                    key.as_str()
                } else {
                    match key.strip_prefix(mount).and_then(|k| k.strip_prefix('/')) {
                        Some(rel) => rel,
                        None => continue,
                    }
                };
                if relative.starts_with(&prefix) {
                    body.push_str(&format!("{relative}\t{version}\t{}\n", data.len()));
                }
            }
            return Ok(HttpResponse::new(200)
                .with_header("content-type", "text/tab-separated-values")
                .with_body(body));
        }
        let key = Self::object_key(&request.path)?;
        match method {
            "HEAD" => match self.objects.get(&key) {
                Some((version, data)) => Ok(HttpResponse::new(200)
                    .with_header(VERSION_HEADER, version.to_string())
                    .with_header("content-length", data.len().to_string())),
                None => Ok(HttpResponse::new(404)),
            },
            "GET" => match self.objects.get(&key) {
                Some((_, data)) => {
                    if let Some(range) = request.header("range") {
                        let (start, end) = parse_range_header(range, data.len())?;
                        let body = if start >= data.len() || start > end {
                            Vec::new()
                        } else {
                            data[start..=end.min(data.len() - 1)].to_vec()
                        };
                        Ok(HttpResponse::new(206).with_body(body))
                    } else {
                        Ok(HttpResponse::new(200).with_body(data.clone()))
                    }
                }
                None => Ok(HttpResponse::new(404)),
            },
            "PUT" => {
                let exists = self.objects.contains_key(&key);
                if request.header("if-none-match") == Some("*") && exists {
                    let version = self.objects.get(&key).map(|(v, _)| *v).unwrap_or(0);
                    return Ok(HttpResponse::new(412)
                        .with_header(ACTUAL_VERSION_HEADER, version.to_string()));
                }
                if let Some(if_match) = request.header("if-match") {
                    let expected = if_match
                        .trim()
                        .trim_matches('"')
                        .parse::<u64>()
                        .map_err(|_| StoreError::InvalidInput("bad If-Match header".to_string()))?;
                    match self.objects.get(&key) {
                        Some((version, _)) if *version == expected => {}
                        Some((version, _)) => {
                            return Ok(HttpResponse::new(412)
                                .with_header(ACTUAL_VERSION_HEADER, version.to_string()))
                        }
                        None => return Ok(HttpResponse::new(412)),
                    }
                }
                let version = self.objects.get(&key).map_or(1, |(v, _)| v + 1);
                self.objects.insert(key, (version, request.body.clone()));
                Ok(HttpResponse::new(200).with_header(VERSION_HEADER, version.to_string()))
            }
            "DELETE" => match self.objects.remove(&key) {
                Some(_) => Ok(HttpResponse::new(204)),
                None => Ok(HttpResponse::new(404)),
            },
            other => Err(StoreError::InvalidInput(format!(
                "unsupported HTTP method {other}"
            ))),
        }
    }
}

impl HttpResponse {
    fn with_body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }
}

impl HttpTransport for MockHttpTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        self.requests.push(request.clone());
        self.respond(request)
    }
}

/// Plain HTTP/1.1 transport over `std::net::TcpStream` (no TLS, no auth).
#[cfg(feature = "http-transport")]
pub struct TcpHttpTransport {
    host: String,
    port: u16,
}

#[cfg(feature = "http-transport")]
impl TcpHttpTransport {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }
}

#[cfg(feature = "http-transport")]
impl HttpTransport for TcpHttpTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        use std::io::{Read, Write};
        use std::net::TcpStream;

        let mut request = request.clone();
        request
            .headers
            .entry("host".to_string())
            .or_insert_with(|| format!("{}:{}", self.host, self.port));
        let mut stream = TcpStream::connect((self.host.as_str(), self.port))
            .map_err(|e| StoreError::Io(format!("HTTP connect failed: {e}")))?;
        stream
            .write_all(&request.to_http_bytes())
            .map_err(|e| StoreError::Io(format!("HTTP write failed: {e}")))?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .map_err(|e| StoreError::Io(format!("HTTP read failed: {e}")))?;
        let head_end = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| StoreError::Io("malformed HTTP response".to_string()))?;
        let head = std::str::from_utf8(&raw[..head_end])
            .map_err(|_| StoreError::Io("non-UTF8 HTTP response headers".to_string()))?;
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .ok_or_else(|| StoreError::Io("malformed HTTP status line".to_string()))?;
        let mut headers = BTreeMap::new();
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
        Ok(HttpResponse {
            status,
            headers,
            body: raw[head_end + 4..].to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestSigner;

    impl RequestSigner for TestSigner {
        fn sign(&self, request: &mut HttpRequest) -> Result<(), StoreError> {
            request
                .headers
                .insert("authorization".to_string(), "test signer".to_string());
            Ok(())
        }
    }

    #[test]
    fn percent_encoding_roundtrips() {
        for key in ["a/b c", "tables/t/users", "x?y#z", "a%b"] {
            let encoded = percent_encode(key, true);
            assert_eq!(percent_decode(&encoded).unwrap(), key);
        }
    }

    #[test]
    fn http_store_speaks_conditional_requests_and_signer_runs() {
        let transport = MockHttpTransport::new();
        let mut store = HttpObjectStore::new(transport)
            .with_prefix("/bucket")
            .with_signer(Box::new(TestSigner));
        assert_eq!(store.put_if_absent("k/a", b"one").unwrap(), Some(1));
        assert_eq!(store.put_if_absent("k/a", b"two").unwrap(), None);
        assert_eq!(store.cas("k/a", Some(1), b"two").unwrap(), 2);
        assert!(matches!(
            store.cas("k/a", Some(1), b"stale").unwrap_err(),
            StoreError::Conflict {
                expected: Some(1),
                actual: Some(2)
            }
        ));
        assert_eq!(store.get("k/a").unwrap(), b"two");
        assert_eq!(store.get_range("k/a", 1, 2).unwrap(), b"wo");
        assert_eq!(
            store.head("k/a").unwrap(),
            ObjectMeta {
                key: "k/a".to_string(),
                version: 2,
                size: 3
            }
        );
        store.put("k/b", b"z").unwrap();
        let listed: Vec<String> = store
            .list("k/")
            .unwrap()
            .into_iter()
            .map(|m| m.key)
            .collect();
        assert_eq!(listed, vec!["k/a", "k/b"]);
        store.delete("k/b").unwrap();
        assert_eq!(store.get("k/b").unwrap_err(), StoreError::NotFound);
        assert!(store
            .transport()
            .requests()
            .iter()
            .all(|r| r.header("authorization") == Some("test signer")));
        assert_eq!(store.transport().requests()[0].path, "/bucket/k/a");
    }

    #[test]
    fn lakehouse_runs_over_mock_http_store() {
        use crate::{
            ColumnSpec, Lakehouse, TableRef,
        };
        use axion_schema::{ColumnType, Value};

        let mut lh = Lakehouse::new(HttpObjectStore::new(MockHttpTransport::new()));
        lh.create_table(
            "events",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("name", ColumnType::Text, true),
            ],
            "id",
        )
        .unwrap();
        lh.append_rows(
            "events",
            "main",
            vec![vec![Value::Int(1), Value::Text("a".to_string())]],
        )
        .unwrap();
        let scan = lh.scan_rows("events", &TableRef::main()).unwrap();
        assert_eq!(scan.rows.len(), 1);
    }
}
