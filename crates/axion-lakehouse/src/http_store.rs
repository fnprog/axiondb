//! HTTP / S3-style remote object-store adapter over an injectable transport.
//!
//! `HttpObjectStore<T>` maps the [`ObjectStore`] contract to HTTP verbs with conditional
//! headers (`If-Match`, `If-None-Match`, `Range`) and version headers (`x-axion-version`).
//! `MockHttpTransport` is a deterministic in-process mock server for tests; the optional
//! `http-transport` feature adds a plain-HTTP/1.1 `TcpHttpTransport` (no TLS).
//!
//! S3 signing hook: pass a [`RequestSigner`] via [`HttpObjectStore::with_signer`]. The adapter
//! signs every fully-built request (method, path, query, headers, body) right before handing
//! it to the transport. The std-only AWS SigV4 implementation lives in [`crate::sigv4`] and can
//! be used directly as `Box<dyn RequestSigner>`. TLS is intentionally absent: the built-in
//! `TcpHttpTransport` speaks plain HTTP/1.1 only; use a TLS-terminating transport or proxy at
//! the edge for HTTPS/S3 endpoints.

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

/// Plain HTTP/1.1 transport over `std::net::TcpStream` (no TLS, no auth, no proxy support).
///
/// Supports `Content-Length`, `Transfer-Encoding: chunked`, and connection-close response
/// bodies, follows a bounded number of HTTP redirects (relative and absolute `http://`
/// locations), and enforces connect/read/write timeouts (default 30s). HTTPS locations are
/// rejected because TLS is intentionally absent from this std-only transport; terminate TLS
/// in the embedding edge service or supply a custom [`HttpTransport`].
#[cfg(feature = "http-transport")]
#[derive(Debug, Clone)]
pub struct TcpHttpTransport {
    host: String,
    port: u16,
    timeout: std::time::Duration,
}

#[cfg(feature = "http-transport")]
impl TcpHttpTransport {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            timeout: std::time::Duration::from_secs(30),
        }
    }

    /// Sets the connect/read/write timeout applied to each request (including redirect hops).
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn timeout(&self) -> std::time::Duration {
        self.timeout
    }

    fn send_once(
        &self,
        request: &mut HttpRequest,
        connect_host: &str,
        connect_port: u16,
    ) -> Result<HttpResponse, StoreError> {
        use std::io::Write;
        use std::net::{TcpStream, ToSocketAddrs};

        let default_host = if connect_port == 80 {
            connect_host.to_string()
        } else {
            format!("{connect_host}:{connect_port}")
        };
        request
            .headers
            .entry("host".to_string())
            .or_insert(default_host);
        let wire_bytes = request.to_http_bytes();

        let addrs = (connect_host, connect_port)
            .to_socket_addrs()
            .map_err(|e| StoreError::Io(format!("HTTP resolve failed: {e}")))?;
        let mut stream = None;
        let mut last_err = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, self.timeout) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }
        let mut stream = stream.ok_or_else(|| {
            StoreError::Io(format!(
                "HTTP connect failed: {}",
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no resolved addresses".to_string())
            ))
        })?;
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|e| StoreError::Io(format!("HTTP set read timeout failed: {e}")))?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|e| StoreError::Io(format!("HTTP set write timeout failed: {e}")))?;
        stream
            .write_all(&wire_bytes)
            .map_err(|e| StoreError::Io(format!("HTTP write failed: {e}")))?;
        read_http_response(&mut stream, request.method.eq_ignore_ascii_case("HEAD"))
    }
}

#[cfg(feature = "http-transport")]
impl HttpTransport for TcpHttpTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        const MAX_REDIRECTS: usize = 5;
        let mut current = request.clone();
        let mut connect_host = self.host.clone();
        let mut connect_port = self.port;
        for redirects in 0..=MAX_REDIRECTS {
            let response = self.send_once(&mut current, &connect_host, connect_port)?;
            let is_redirect = matches!(response.status, 301 | 302 | 303 | 307 | 308);
            let Some(location) = response
                .header("location")
                .map(str::trim)
                .filter(|location| !location.is_empty())
            else {
                return Ok(response);
            };
            if !is_redirect {
                return Ok(response);
            }
            if redirects == MAX_REDIRECTS {
                return Err(StoreError::Io(format!(
                    "HTTP redirect limit ({MAX_REDIRECTS}) exceeded"
                )));
            }
            let location = location.to_string();
            apply_redirect(
                &mut current,
                &mut connect_host,
                &mut connect_port,
                &location,
                response.status,
            )?;
        }
        unreachable!()
    }
}

#[cfg(feature = "http-transport")]
fn split_target(target: &str) -> Result<(String, BTreeMap<String, String>), StoreError> {
    let without_fragment = target.split('#').next().unwrap_or(target);
    let (path, query) = match without_fragment.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (without_fragment, None),
    };
    let path = if path.is_empty() {
        "/".to_string()
    } else {
        path.to_string()
    };
    let mut params = BTreeMap::new();
    if let Some(query) = query {
        for pair in query.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let decode_query = |text: &str| -> Result<String, StoreError> {
                percent_decode(&text.replace('+', " "))
            };
            params.insert(decode_query(key)?, decode_query(value)?);
        }
    }
    Ok((path, params))
}

#[cfg(feature = "http-transport")]
fn apply_redirect(
    request: &mut HttpRequest,
    connect_host: &mut String,
    connect_port: &mut u16,
    location: &str,
    status: u16,
) -> Result<(), StoreError> {
    let old_host = request.header("host").map(str::to_string);
    let (new_path, new_query) = if let Some(rest) = location.strip_prefix("http://") {
        let authority_end = rest
            .find(|ch| ch == '/' || ch == '?' || ch == '#')
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.is_empty() {
            return Err(StoreError::Io(
                "HTTP redirect location has empty authority".to_string(),
            ));
        }
        let target = &rest[authority_end..];
        let (host_part, port) = split_authority(authority)?;
        *connect_host = host_part;
        *connect_port = port;
        request
            .headers
            .insert("host".to_string(), authority.to_string());
        split_target(target)?
    } else if location.starts_with("https://") {
        return Err(StoreError::Io(
            "HTTP redirect to https:// is unsupported: TcpHttpTransport is plain HTTP only (no TLS)"
                .to_string(),
        ));
    } else if location.starts_with("//") {
        let rest = &location[2..];
        let authority_end = rest
            .find(|ch| ch == '/' || ch == '?' || ch == '#')
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        let (host_part, port) = split_authority(authority)?;
        *connect_host = host_part;
        *connect_port = port;
        request
            .headers
            .insert("host".to_string(), authority.to_string());
        split_target(&rest[authority_end..])?
    } else if location.starts_with('/') {
        split_target(location)?
    } else {
        let base = match request.path.rfind('/') {
            Some(idx) => &request.path[..=idx],
            None => "/",
        };
        split_target(&format!("{base}{location}"))?
    };

    let new_host = request.header("host").map(str::to_string);
    if old_host.is_some() && old_host != new_host {
        // Do not leak credentials to a different authority; callers needing signed redirects
        // should re-sign with their own transport/signer wrapper.
        request.headers.remove("authorization");
        request.headers.remove("cookie");
    }
    request.path = new_path;
    request.query = new_query;

    let switch_to_get = status == 303
        || (matches!(status, 301 | 302) && request.method.eq_ignore_ascii_case("POST"));
    if switch_to_get && !request.method.eq_ignore_ascii_case("HEAD") {
        request.method = "GET".to_string();
        request.body.clear();
        request.headers.remove("content-type");
        request.headers.remove("content-length");
    }
    Ok(())
}

#[cfg(feature = "http-transport")]
fn split_authority(authority: &str) -> Result<(String, u16), StoreError> {
    let host_port = authority.rsplit_once('@').map(|(_, hp)| hp).unwrap_or(authority);
    if let Some(rest) = host_port.strip_prefix('[') {
        let (host, after) = rest
            .split_once(']')
            .ok_or_else(|| StoreError::Io("malformed IPv6 authority in redirect".to_string()))?;
        let port = match after.strip_prefix(':') {
            Some(port) => port
                .parse::<u16>()
                .map_err(|_| StoreError::Io("invalid port in redirect authority".to_string()))?,
            None if after.is_empty() => 80,
            None => {
                return Err(StoreError::Io(
                    "invalid redirect authority".to_string(),
                ))
            }
        };
        return Ok((host.to_string(), port));
    }
    match host_port.rsplit_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() {
                return Err(StoreError::Io("invalid redirect authority".to_string()));
            }
            let port = port
                .parse::<u16>()
                .map_err(|_| StoreError::Io("invalid port in redirect authority".to_string()))?;
            Ok((host.to_string(), port))
        }
        None => Ok((host_port.to_string(), 80)),
    }
}

#[cfg(feature = "http-transport")]
fn read_http_response(
    stream: &mut std::net::TcpStream,
    is_head: bool,
) -> Result<HttpResponse, StoreError> {
    let mut raw = Vec::new();
    let (head_end, sep_len) = loop {
        if let Some(found) = find_header_end(&raw) {
            break found;
        }
        if raw.len() > 64 * 1024 {
            return Err(StoreError::Io(
                "HTTP response headers exceed 64KiB limit".to_string(),
            ));
        }
        if !read_more(stream, &mut raw)? {
            return Err(StoreError::Io(
                "connection closed before HTTP response headers completed".to_string(),
            ));
        }
    };
    let head = std::str::from_utf8(&raw[..head_end])
        .map_err(|_| StoreError::Io("non-UTF8 HTTP response headers".to_string()))?;
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| StoreError::Io("malformed HTTP status line".to_string()))?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            match headers.entry(name) {
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let existing: &mut String = entry.get_mut();
                    if !existing.is_empty() {
                        existing.push_str(", ");
                    }
                    existing.push_str(&value);
                }
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(value);
                }
            }
        }
    }
    let mut body = raw[head_end + sep_len..].to_vec();
    let no_body = is_head
        || (100..200).contains(&status)
        || matches!(status, 204 | 304);
    if no_body {
        body.clear();
    } else if headers
        .get("transfer-encoding")
        .map(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("chunked"))
        })
        .unwrap_or(false)
    {
        body = read_chunked_body(stream, body)?;
        headers.remove("transfer-encoding");
        headers.insert("content-length".to_string(), body.len().to_string());
    } else if let Some(len) = headers.get("content-length") {
        let len = len
            .trim()
            .parse::<usize>()
            .map_err(|_| StoreError::Io("invalid Content-Length header".to_string()))?;
        while body.len() < len {
            if !read_more(stream, &mut body)? {
                return Err(StoreError::Io(format!(
                    "HTTP response body truncated: expected {len} bytes, got {}",
                    body.len()
                )));
            }
        }
        body.truncate(len);
    } else {
        while read_more(stream, &mut body)? {}
    }
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

#[cfg(feature = "http-transport")]
fn find_header_end(raw: &[u8]) -> Option<(usize, usize)> {
    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
        return Some((pos, 4));
    }
    raw.windows(2)
        .position(|w| w == b"\n\n")
        .map(|pos| (pos, 2))
}

#[cfg(feature = "http-transport")]
fn read_more(stream: &mut std::net::TcpStream, buf: &mut Vec<u8>) -> Result<bool, StoreError> {
    use std::io::Read;
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(false),
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                return Ok(true);
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::Interrupted
                ) =>
            {
                continue
            }
            Err(err) if matches!(err.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                return Err(StoreError::Io("HTTP read timed out".to_string()))
            }
            Err(err) => return Err(StoreError::Io(format!("HTTP read failed: {err}"))),
        }
    }
}

#[cfg(feature = "http-transport")]
fn read_chunk_line(
    stream: &mut std::net::TcpStream,
    raw: &mut Vec<u8>,
    pos: &mut usize,
) -> Result<Vec<u8>, StoreError> {
    loop {
        if let Some(rel) = raw[*pos..].iter().position(|b| *b == b'\n') {
            let mut end = *pos + rel;
            if end > *pos && raw[end - 1] == b'\r' {
                end -= 1;
            }
            let line = raw[*pos..end].to_vec();
            *pos += rel + 1;
            return Ok(line);
        }
        if !read_more(stream, raw)? {
            return Err(StoreError::Io(
                "truncated chunked HTTP response".to_string(),
            ));
        }
    }
}

#[cfg(feature = "http-transport")]
fn read_chunked_body(
    stream: &mut std::net::TcpStream,
    mut raw: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    let mut pos = 0usize;
    let mut out = Vec::new();
    loop {
        let line = read_chunk_line(stream, &mut raw, &mut pos)?;
        let line = std::str::from_utf8(&line)
            .map_err(|_| StoreError::Io("invalid chunk size line".to_string()))?;
        let size_text = line.split(';').next().unwrap_or("").trim();
        if size_text.is_empty() {
            return Err(StoreError::Io("empty chunk size".to_string()));
        }
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| StoreError::Io(format!("invalid chunk size {size_text:?}")))?;
        if size == 0 {
            loop {
                let trailer = read_chunk_line(stream, &mut raw, &mut pos)?;
                if trailer.is_empty() {
                    return Ok(out);
                }
            }
        }
        while raw.len() < pos.saturating_add(size).saturating_add(2) {
            if !read_more(stream, &mut raw)? {
                return Err(StoreError::Io(
                    "truncated chunk data in HTTP response".to_string(),
                ));
            }
        }
        if pos + size > raw.len() {
            return Err(StoreError::Io(
                "chunk size exceeds buffered HTTP response".to_string(),
            ));
        }
        out.extend_from_slice(&raw[pos..pos + size]);
        pos += size;
        if raw.get(pos) == Some(&b'\r') && raw.get(pos + 1) == Some(&b'\n') {
            pos += 2;
        } else if raw.get(pos) == Some(&b'\n') {
            pos += 1;
        } else {
            return Err(StoreError::Io(
                "malformed chunk terminator in HTTP response".to_string(),
            ));
        }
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

#[cfg(all(test, feature = "http-transport"))]
mod transport_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    fn spawn_server<F>(handler: F) -> (u16, thread::JoinHandle<()>)
    where
        F: FnOnce(TcpListener) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || handler(listener));
        (port, handle)
    }

    fn read_request(stream: &mut std::net::TcpStream) -> String {
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut buf = [0u8; 4096];
        let n = stream.read(&mut buf).unwrap();
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    #[test]
    fn tcp_transport_decodes_chunked_responses() {
        let (port, handle) = spawn_server(|listener| {
            let (mut stream, _) = listener.accept().unwrap();
            let req = read_request(&mut stream);
            assert!(req.starts_with("GET /chunk HTTP/1.1"), "{req}");
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Test: yes\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
                )
                .unwrap();
        });
        let mut transport = TcpHttpTransport::new("127.0.0.1", port);
        let response = transport
            .send(&HttpRequest::new("GET", "/chunk"))
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"hello world");
        assert_eq!(response.header("x-test"), Some("yes"));
        assert_eq!(response.header("transfer-encoding"), None);
        assert_eq!(response.header("content-length"), Some("11"));
        handle.join().unwrap();
    }

    #[test]
    fn tcp_transport_follows_absolute_redirect_and_sorts_query() {
        let (tx, rx) = mpsc::channel();
        let (port, handle) = spawn_server(move |listener| {
            let port = listener.local_addr().unwrap().port();
            let (mut first, _) = listener.accept().unwrap();
            let req = read_request(&mut first);
            assert!(req.starts_with("GET /start HTTP/1.1"), "{req}");
            let redirect = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{port}/final?b=two%20words&a=one\r\nContent-Length: 0\r\n\r\n"
            );
            first.write_all(redirect.as_bytes()).unwrap();
            drop(first);
            let (mut second, _) = listener.accept().unwrap();
            let req = read_request(&mut second);
            tx.send(req).unwrap();
            second
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfinal")
                .unwrap();
        });
        let mut transport = TcpHttpTransport::new("127.0.0.1", port);
        let response = transport
            .send(&HttpRequest::new("GET", "/start"))
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"final");
        let req = rx.recv().unwrap();
        assert!(req.starts_with("GET /final?a=one&b=two%20words HTTP/1.1"), "{req}");
        handle.join().unwrap();
    }

    #[test]
    fn tcp_transport_rejects_https_redirect_and_times_out() {
        let (port, handle) = spawn_server(|listener| {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_request(&mut stream);
            let _ = stream.write_all(
                b"HTTP/1.1 302 Found\r\nLocation: https://example.com/x\r\nContent-Length: 0\r\n\r\n",
            );
        });
        let mut transport = TcpHttpTransport::new("127.0.0.1", port);
        let err = transport.send(&HttpRequest::new("GET", "/x")).unwrap_err();
        assert!(
            matches!(err, StoreError::Io(ref msg) if msg.contains("no TLS")),
            "{err:?}"
        );
        handle.join().unwrap();

        let (port, handle) = spawn_server(|listener| {
            let (stream, _) = listener.accept().unwrap();
            thread::sleep(Duration::from_millis(250));
            drop(stream);
        });
        let mut transport = TcpHttpTransport::new("127.0.0.1", port)
            .with_timeout(Duration::from_millis(40));
        let err = transport.send(&HttpRequest::new("GET", "/slow")).unwrap_err();
        assert!(matches!(err, StoreError::Io(_)), "{err:?}");
        handle.join().unwrap();
    }
}
