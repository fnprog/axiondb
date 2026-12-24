//! HTTP / S3-style remote object-store adapter over an injectable transport.
//!
//! `HttpObjectStore<T>` maps the [`ObjectStore`] contract to HTTP verbs with conditional
//! headers (`If-Match`, `If-None-Match`, `Range`) and version headers (`x-axion-version`).
//! `MockHttpTransport` is a deterministic in-process mock server for tests; the optional
//! `http-transport` feature adds an HTTP/1.1 `TcpHttpTransport`, and `http-tls` adds HTTPS via
//! `rustls` with explicit CA PEM/file or system-root loading, SNI/server-name verification, and
//! optional client certificates.
//!
//! S3 signing hook: pass a [`RequestSigner`] via [`HttpObjectStore::with_signer`]. The adapter
//! signs every fully-built request (method, path, query, headers, body) right before handing
//! it to the transport. The std-only AWS SigV4 implementation lives in [`crate::sigv4`] and can
//! be used directly as `Box<dyn RequestSigner>`. Redirects are followed by redirect-aware
//! transports that re-sign each hop and reject HTTPS-to-HTTP downgrades; cross-authority hops
//! are rejected unless explicitly enabled and always strip credentials before re-signing.
//! Transient network/5xx/429 failures on idempotent operations are retried with deterministic
//! exponential backoff honoring `Retry-After`. Large puts can use S3 multipart upload.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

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
        self.headers.insert(name.to_ascii_lowercase(), value.into());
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
        self.headers.insert(name.to_ascii_lowercase(), value.into());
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

    /// Sends a request, signing it before every hop. Redirect-aware transports override this to
    /// re-sign after each redirect; the default signs once and delegates to [`Self::send`].
    fn send_with_signer(
        &mut self,
        request: &HttpRequest,
        signer: Option<&dyn RequestSigner>,
    ) -> Result<HttpResponse, StoreError> {
        let mut signed = request.clone();
        if let Some(signer) = signer {
            signer.sign(&mut signed)?;
        }
        self.send(&signed)
    }
}

/// Hook applied to every outbound request (e.g. AWS SigV4 signing).
pub trait RequestSigner {
    fn sign(&self, request: &mut HttpRequest) -> Result<(), StoreError>;
}

/// Deterministic retry policy for transient HTTP failures on idempotent operations.
///
/// Backoff is `initial_backoff * 2^attempt` capped at `max_backoff`; a numeric `Retry-After`
/// header overrides the computed delay when it is longer. Unconditional puts and other
/// non-idempotent operations are never retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
        }
    }
}

impl RetryConfig {
    /// Disables retries.
    pub fn disabled() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
        }
    }

    /// Delay before the next attempt after `attempt` (0-based) failed.
    pub fn delay_for_attempt(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let exp = attempt.min(31);
        let backoff = self
            .initial_backoff
            .saturating_mul(1u32 << exp)
            .min(self.max_backoff);
        match retry_after {
            Some(retry_after) if retry_after > backoff => retry_after,
            _ => backoff,
        }
    }
}

/// Parses a `Retry-After` header containing non-negative integer seconds.
pub fn parse_retry_after(value: &str) -> Option<Duration> {
    let trimmed = value.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    trimmed.parse::<u64>().ok().map(Duration::from_secs)
}

/// S3 multipart upload configuration. `threshold` is the payload size at which automatic
/// `put`/`put_if_absent`/`cas` switch to multipart; `part_size` is the deterministic chunk size.
/// For real AWS S3, keep `part_size` at or above 5 MiB (the default is 8 MiB).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultipartConfig {
    pub threshold: usize,
    pub part_size: usize,
}

impl Default for MultipartConfig {
    fn default() -> Self {
        Self {
            threshold: 8 * 1024 * 1024,
            part_size: 8 * 1024 * 1024,
        }
    }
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

fn parse_u64_header<'a>(response: &'a HttpResponse, name: &str) -> Result<u64, StoreError> {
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

fn is_transient_status(status: u16) -> bool {
    status == 429 || (500..=599).contains(&status)
}

fn is_transient_transport_error(err: &StoreError) -> bool {
    match err {
        StoreError::Io(msg) => {
            !(msg.contains("redirect")
                || msg.contains("TLS")
                || msg.contains("certificate")
                || msg.contains("no TLS"))
        }
        _ => false,
    }
}

fn xml_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open_plain = format!("<{tag}>");
    let start = match xml.find(&open_plain) {
        Some(idx) => idx + open_plain.len(),
        None => {
            let prefix = format!("<{tag} ");
            let idx = xml.find(&prefix)?;
            let after = &xml[idx + prefix.len()..];
            let close = after.find('>')?;
            idx + prefix.len() + close + 1
        }
    };
    let close = format!("</{tag}>");
    let end = xml[start..].find(&close)?;
    Some(xml_unescape(xml[start..start + end].trim()))
}

fn parse_xml_parts(xml: &str) -> Result<Vec<(u32, String)>, StoreError> {
    let mut parts = Vec::new();
    let mut rest = xml;
    while let Some(idx) = rest.find("<Part>").or_else(|| rest.find("<Part ")) {
        let after_open = &rest[idx..];
        let open_end = after_open.find('>').ok_or_else(|| {
            StoreError::InvalidInput("malformed CompleteMultipartUpload XML".to_string())
        })?;
        let block_start = idx + open_end + 1;
        let close_rel = rest[block_start..].find("</Part>").ok_or_else(|| {
            StoreError::InvalidInput("malformed CompleteMultipartUpload XML".to_string())
        })?;
        let block = &rest[block_start..block_start + close_rel];
        let number = xml_tag(block, "PartNumber")
            .ok_or_else(|| {
                StoreError::InvalidInput("missing PartNumber in complete XML".to_string())
            })?
            .parse::<u32>()
            .map_err(|_| {
                StoreError::InvalidInput("invalid PartNumber in complete XML".to_string())
            })?;
        let etag = xml_tag(block, "ETag")
            .ok_or_else(|| StoreError::InvalidInput("missing ETag in complete XML".to_string()))?;
        parts.push((number, etag));
        rest = &rest[block_start + close_rel + "</Part>".len()..];
    }
    Ok(parts)
}

fn parse_upload_id(body: &[u8]) -> Result<String, StoreError> {
    let text = std::str::from_utf8(body)
        .map_err(|_| StoreError::Io("non-UTF8 CreateMultipartUpload response".to_string()))?;
    xml_tag(text, "UploadId")
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            StoreError::Io(format!(
                "missing UploadId in CreateMultipartUpload response: {text}"
            ))
        })
}

/// HTTP object-store adapter implementing [`ObjectStore`].
pub struct HttpObjectStore<T: HttpTransport> {
    transport: T,
    prefix: String,
    signer: Option<Box<dyn RequestSigner>>,
    retry: RetryConfig,
    multipart: Option<MultipartConfig>,
}

impl<T: HttpTransport> HttpObjectStore<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            prefix: String::new(),
            signer: None,
            retry: RetryConfig::default(),
            multipart: Some(MultipartConfig::default()),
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

    pub fn with_retry_config(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
    }

    pub fn without_retry(mut self) -> Self {
        self.retry = RetryConfig::disabled();
        self
    }

    /// Enables automatic multipart uploads above the configured threshold.
    pub fn with_multipart_config(mut self, config: MultipartConfig) -> Self {
        self.multipart = Some(config);
        self
    }

    /// Disables automatic multipart uploads (explicit [`Self::put_multipart`] still works).
    pub fn without_multipart(mut self) -> Self {
        self.multipart = None;
        self
    }

    pub fn multipart_config(&self) -> Option<MultipartConfig> {
        self.multipart
    }

    pub fn retry_config(&self) -> RetryConfig {
        self.retry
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

    fn send_retryable(
        &mut self,
        request: HttpRequest,
        retryable: bool,
    ) -> Result<HttpResponse, StoreError> {
        let attempts = if retryable {
            self.retry.max_attempts.max(1)
        } else {
            1
        };
        let mut attempt = 0u32;
        loop {
            let retry_after = match self
                .transport
                .send_with_signer(&request, self.signer.as_deref())
            {
                Ok(response) if is_transient_status(response.status) && attempt + 1 < attempts => {
                    response.header("retry-after").and_then(parse_retry_after)
                }
                Err(err) if is_transient_transport_error(&err) && attempt + 1 < attempts => None,
                result => return result,
            };
            let delay = self.retry.delay_for_attempt(attempt, retry_after);
            if !delay.is_zero() {
                std::thread::sleep(delay);
            }
            attempt += 1;
        }
    }

    fn send(&mut self, request: HttpRequest) -> Result<HttpResponse, StoreError> {
        self.send_retryable(request, true)
    }

    fn send_for_method(
        &mut self,
        request: HttpRequest,
        retryable: bool,
    ) -> Result<HttpResponse, StoreError> {
        self.send_retryable(request, retryable)
    }

    fn conditional_headers(expected: Option<u64>, create_only: bool) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        if create_only {
            headers.insert("if-none-match".to_string(), "*".to_string());
        } else if let Some(expected) = expected {
            headers.insert("if-match".to_string(), format!("\"{expected}\""));
        }
        headers
    }

    fn should_use_multipart(&self, data: &[u8]) -> bool {
        self.multipart
            .map(|config| data.len() >= config.threshold)
            .unwrap_or(false)
    }

    fn abort_multipart(&mut self, key: &str, upload_id: &str) {
        let mut request = HttpRequest::new("DELETE", self.object_path(key));
        request
            .query
            .insert("uploadId".to_string(), upload_id.to_string());
        let _ = self.send_retryable(request, true);
    }

    fn multipart_upload(
        &mut self,
        key: &str,
        data: &[u8],
        extra_headers: BTreeMap<String, String>,
    ) -> Result<HttpResponse, StoreError> {
        let config = self.multipart.unwrap_or_default();
        if config.part_size == 0 {
            return Err(StoreError::InvalidInput(
                "multipart part_size must be greater than zero".to_string(),
            ));
        }
        let part_count = data.len().div_ceil(config.part_size).max(1);
        if part_count > 10_000 {
            return Err(StoreError::InvalidInput(format!(
                "multipart upload needs {part_count} parts; S3 limit is 10000"
            )));
        }

        let mut create = HttpRequest::new("POST", self.object_path(key));
        create.query.insert("uploads".to_string(), String::new());
        let create_response = map_status(self.send_for_method(create, false)?)?;
        let upload_id = parse_upload_id(&create_response.body)?;

        let mut completed_parts: Vec<(u32, String)> = Vec::with_capacity(part_count);
        let mut chunk_index = 0usize;
        let mut offset = 0usize;
        while offset < data.len() || (data.is_empty() && chunk_index == 0) {
            let end = (offset + config.part_size).min(data.len());
            let part_number = (chunk_index + 1) as u32;
            let mut part_request = HttpRequest::new("PUT", self.object_path(key));
            part_request
                .query
                .insert("partNumber".to_string(), part_number.to_string());
            part_request
                .query
                .insert("uploadId".to_string(), upload_id.clone());
            part_request.body = data[offset..end].to_vec();
            let part_response = match self.send_for_method(part_request, true) {
                Ok(response) => match map_status(response) {
                    Ok(response) => response,
                    Err(err) => {
                        self.abort_multipart(key, &upload_id);
                        return Err(err);
                    }
                },
                Err(err) => {
                    self.abort_multipart(key, &upload_id);
                    return Err(err);
                }
            };
            let etag = match part_response.header("etag") {
                Some(etag) => etag.to_string(),
                None => {
                    self.abort_multipart(key, &upload_id);
                    return Err(StoreError::Io(
                        "missing ETag header in UploadPart response".to_string(),
                    ));
                }
            };
            completed_parts.push((part_number, etag));
            chunk_index += 1;
            offset = end;
            if data.is_empty() {
                break;
            }
        }

        let mut body = String::from("<CompleteMultipartUpload>");
        for (number, etag) in &completed_parts {
            body.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
                xml_escape(etag)
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let mut complete = HttpRequest::new("POST", self.object_path(key));
        complete
            .query
            .insert("uploadId".to_string(), upload_id.clone());
        complete.body = body.into_bytes();
        complete
            .headers
            .insert("content-type".to_string(), "application/xml".to_string());
        complete.headers.extend(extra_headers);
        match self.send_for_method(complete, false) {
            Ok(response) if (200..=299).contains(&response.status) => {
                if let Ok(text) = std::str::from_utf8(&response.body) {
                    if text.contains("<Error>") {
                        let code = xml_tag(text, "Code").unwrap_or_else(|| "Error".to_string());
                        let message = xml_tag(text, "Message").unwrap_or_default();
                        self.abort_multipart(key, &upload_id);
                        return Err(StoreError::Io(format!(
                            "CompleteMultipartUpload error {code}: {message}"
                        )));
                    }
                }
                Ok(response)
            }
            Ok(response) => {
                self.abort_multipart(key, &upload_id);
                Ok(response)
            }
            Err(err) => {
                self.abort_multipart(key, &upload_id);
                Err(err)
            }
        }
    }

    fn put_versioned(
        &mut self,
        key: &str,
        expected: Option<u64>,
        create_only: bool,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        validate_key(key)?;
        if self.should_use_multipart(data) {
            let headers = Self::conditional_headers(expected, create_only);
            let response = self.multipart_upload(key, data, headers)?;
            if response.status == 412 {
                let actual = response
                    .header(ACTUAL_VERSION_HEADER)
                    .and_then(|v| v.parse().ok());
                return Err(StoreError::Conflict { expected, actual });
            }
            let response = map_status(response)?;
            return parse_u64_header(&response, VERSION_HEADER);
        }
        let mut request = HttpRequest::new("PUT", self.object_path(key));
        request.body = data.to_vec();
        request
            .headers
            .extend(Self::conditional_headers(expected, create_only));
        let retryable = create_only || expected.is_some();
        let response = self.send_for_method(request, retryable)?;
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

impl<T: HttpTransport> HttpObjectStore<T> {
    /// Explicit S3-compatible multipart upload; aborts on any part/complete failure.
    pub fn put_multipart(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        validate_key(key)?;
        let response = self.multipart_upload(key, data, BTreeMap::new())?;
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
        if self.should_use_multipart(data) {
            let headers = Self::conditional_headers(None, true);
            let response = self.multipart_upload(key, data, headers)?;
            if response.status == 412 || response.status == 409 {
                return Ok(None);
            }
            let response = map_status(response)?;
            return parse_u64_header(&response, VERSION_HEADER).map(Some);
        }
        let mut request = HttpRequest::new("PUT", self.object_path(key));
        request.body = data.to_vec();
        request
            .headers
            .insert("if-none-match".to_string(), "*".to_string());
        let response = self.send_for_method(request, true)?;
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
        request
            .query
            .insert("prefix".to_string(), prefix.to_string());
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

/// Deterministic in-process HTTP mock server implementing the object-store protocol, S3
/// multipart uploads, scripted responses (fault/redirect injection), and redirect re-signing.
#[derive(Debug, Clone)]
struct MockUpload {
    key: String,
    parts: BTreeMap<u32, (String, Vec<u8>)>,
}

#[derive(Debug, Default, Clone)]
pub struct MockHttpTransport {
    objects: BTreeMap<String, (u64, Vec<u8>)>,
    requests: Vec<HttpRequest>,
    scripted_responses: VecDeque<HttpResponse>,
    uploads: BTreeMap<String, MockUpload>,
    next_upload_id: u64,
    allow_cross_host_redirects: bool,
}

impl MockHttpTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn requests(&self) -> &[HttpRequest] {
        &self.requests
    }

    /// Queues a response to be returned before normal protocol handling (for retry/fault tests).
    pub fn push_scripted_response(&mut self, response: HttpResponse) {
        self.scripted_responses.push_back(response);
    }

    pub fn with_scripted_responses(mut self, responses: Vec<HttpResponse>) -> Self {
        self.scripted_responses.extend(responses);
        self
    }

    pub fn with_cross_host_redirects(mut self, allow: bool) -> Self {
        self.allow_cross_host_redirects = allow;
        self
    }

    pub fn pending_upload_count(&self) -> usize {
        self.uploads.len()
    }

    fn object_key(path: &str) -> Result<String, StoreError> {
        let key = path
            .trim_start_matches('/')
            .strip_suffix('/')
            .unwrap_or(path.trim_start_matches('/'));
        percent_decode(key)
    }

    fn xml_error(status: u16, code: &str, message: &str) -> HttpResponse {
        let body = format!(
            "<Error><Code>{}</Code><Message>{}</Message></Error>",
            xml_escape(code),
            xml_escape(message)
        );
        HttpResponse {
            status,
            headers: BTreeMap::from([("content-type".to_string(), "application/xml".to_string())]),
            body: body.into_bytes(),
        }
    }

    fn put_with_conditions(
        &mut self,
        key: String,
        data: Vec<u8>,
        request: &HttpRequest,
    ) -> HttpResponse {
        let exists = self.objects.contains_key(&key);
        if request.header("if-none-match") == Some("*") && exists {
            let version = self.objects.get(&key).map(|(v, _)| *v).unwrap_or(0);
            return HttpResponse::new(412).with_header(ACTUAL_VERSION_HEADER, version.to_string());
        }
        if let Some(if_match) = request.header("if-match") {
            let expected = match if_match.trim().trim_matches('"').parse::<u64>() {
                Ok(expected) => expected,
                Err(_) => {
                    return Self::xml_error(400, "InvalidArgument", "bad If-Match header");
                }
            };
            match self.objects.get(&key) {
                Some((version, _)) if *version == expected => {}
                Some((version, _)) => {
                    return HttpResponse::new(412)
                        .with_header(ACTUAL_VERSION_HEADER, version.to_string())
                }
                None => return HttpResponse::new(412),
            }
        }
        let version = self.objects.get(&key).map_or(1, |(v, _)| v + 1);
        self.objects.insert(key, (version, data));
        HttpResponse::new(200).with_header(VERSION_HEADER, version.to_string())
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

        if method == "POST"
            && request.query.contains_key("uploads")
            && !request.query.contains_key("uploadId")
        {
            self.next_upload_id += 1;
            let upload_id = format!("mock-upload-{}", self.next_upload_id);
            self.uploads.insert(
                upload_id.clone(),
                MockUpload {
                    key: key.clone(),
                    parts: BTreeMap::new(),
                },
            );
            let body = format!(
                "<InitiateMultipartUploadResult><Bucket>mock</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
                xml_escape(&key),
                upload_id
            );
            return Ok(HttpResponse::new(200)
                .with_header("content-type", "application/xml")
                .with_body(body));
        }

        if method == "PUT" {
            if let Some(upload_id) = request.query.get("uploadId") {
                let Some(part_number) = request.query.get("partNumber") else {
                    return Ok(Self::xml_error(
                        400,
                        "InvalidArgument",
                        "missing partNumber",
                    ));
                };
                let part_number = match part_number.parse::<u32>() {
                    Ok(number) if number >= 1 => number,
                    _ => {
                        return Ok(Self::xml_error(
                            400,
                            "InvalidArgument",
                            "invalid partNumber",
                        ))
                    }
                };
                let Some(upload) = self.uploads.get_mut(upload_id) else {
                    return Ok(Self::xml_error(404, "NoSuchUpload", "unknown uploadId"));
                };
                if upload.key != key {
                    return Ok(Self::xml_error(404, "NoSuchUpload", "upload key mismatch"));
                }
                let etag = format!("\"{}\"", crate::sigv4::sha256_hex(&request.body));
                upload
                    .parts
                    .insert(part_number, (etag.clone(), request.body.clone()));
                return Ok(HttpResponse::new(200).with_header("etag", etag));
            }
        }

        if method == "POST" {
            if let Some(upload_id) = request.query.get("uploadId") {
                let Some(upload) = self.uploads.get(upload_id).cloned() else {
                    return Ok(Self::xml_error(404, "NoSuchUpload", "unknown uploadId"));
                };
                if upload.key != key {
                    return Ok(Self::xml_error(404, "NoSuchUpload", "upload key mismatch"));
                }
                let xml = match std::str::from_utf8(&request.body) {
                    Ok(xml) => xml,
                    Err(_) => return Ok(Self::xml_error(400, "MalformedXML", "non-UTF8 XML")),
                };
                let parts = match parse_xml_parts(xml) {
                    Ok(parts) if !parts.is_empty() => parts,
                    _ => return Ok(Self::xml_error(400, "MalformedXML", "invalid part list")),
                };
                let mut data = Vec::new();
                for (number, etag) in &parts {
                    match upload.parts.get(number) {
                        Some((stored_etag, bytes)) if stored_etag == etag => {
                            data.extend_from_slice(bytes);
                        }
                        Some(_) => {
                            return Ok(Self::xml_error(
                                400,
                                "InvalidPart",
                                "ETag mismatch for part",
                            ))
                        }
                        None => {
                            return Ok(Self::xml_error(
                                400,
                                "InvalidPart",
                                "missing part in upload",
                            ))
                        }
                    }
                }
                let response = self.put_with_conditions(key.clone(), data.clone(), request);
                if !(200..=299).contains(&response.status) {
                    return Ok(response);
                }
                self.uploads.remove(upload_id);
                let etag = format!("\"{}\"", crate::sigv4::sha256_hex(&data));
                let body = format!(
                    "<CompleteMultipartUploadResult><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    xml_escape(&key),
                    xml_escape(&etag)
                );
                let mut out = response;
                out.body = body.into_bytes();
                out.headers
                    .insert("content-type".to_string(), "application/xml".to_string());
                return Ok(out);
            }
        }

        if method == "DELETE" {
            if let Some(upload_id) = request.query.get("uploadId") {
                return Ok(if self.uploads.remove(upload_id).is_some() {
                    HttpResponse::new(204)
                } else {
                    Self::xml_error(404, "NoSuchUpload", "unknown uploadId")
                });
            }
        }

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
                let response = self.put_with_conditions(key, request.body.clone(), request);
                Ok(response)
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

    fn send_inner(
        &mut self,
        request: &HttpRequest,
        signer: Option<&dyn RequestSigner>,
    ) -> Result<HttpResponse, StoreError> {
        const MAX_REDIRECTS: usize = 5;
        let mut current = request.clone();
        let mut target: Option<ConnectionTarget> = None;
        for redirects in 0..=MAX_REDIRECTS {
            if let Some(signer) = signer {
                signer.sign(&mut current)?;
            }
            if target.is_none() {
                let (host, port) = current
                    .header("host")
                    .and_then(|host| split_authority(host, 80).ok())
                    .map(|(host, port, _)| (host, port))
                    .unwrap_or_else(|| ("localhost".to_string(), 80));
                target = Some(ConnectionTarget {
                    https: false,
                    host,
                    port,
                });
            }
            self.requests.push(current.clone());
            let response = if let Some(scripted) = self.scripted_responses.pop_front() {
                scripted
            } else {
                self.respond(&current)?
            };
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
            let current_target = target.clone().expect("target initialized");
            target = Some(apply_redirect(
                &mut current,
                &current_target,
                &location,
                response.status,
                self.allow_cross_host_redirects,
                true,
            )?);
        }
        unreachable!()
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
        self.send_inner(request, None)
    }

    fn send_with_signer(
        &mut self,
        request: &HttpRequest,
        signer: Option<&dyn RequestSigner>,
    ) -> Result<HttpResponse, StoreError> {
        self.send_inner(request, signer)
    }
}

/// Resolved connection target for HTTP/HTTPS redirects (also used by the deterministic mock).
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectionTarget {
    https: bool,
    host: String,
    port: u16,
}

fn default_port(https: bool) -> u16 {
    if https {
        443
    } else {
        80
    }
}

fn format_host_header(host: &str, port: u16, https: bool) -> String {
    let host_display = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    if port == default_port(https) {
        host_display
    } else {
        format!("{host_display}:{port}")
    }
}

fn split_authority(
    authority: &str,
    fallback_port: u16,
) -> Result<(String, u16, String), StoreError> {
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    if host_port.is_empty() || host_port.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err(StoreError::Io("invalid HTTP authority".to_string()));
    }
    if let Some(rest) = host_port.strip_prefix('[') {
        let (host, after) = rest
            .split_once(']')
            .ok_or_else(|| StoreError::Io("malformed IPv6 authority".to_string()))?;
        if host.is_empty() {
            return Err(StoreError::Io("invalid HTTP authority".to_string()));
        }
        let port = match after.strip_prefix(':') {
            Some(port) if !port.is_empty() => port
                .parse::<u16>()
                .map_err(|_| StoreError::Io("invalid port in authority".to_string()))?,
            Some(_) => return Err(StoreError::Io("invalid port in authority".to_string())),
            None if after.is_empty() => fallback_port,
            None => return Err(StoreError::Io("invalid authority".to_string())),
        };
        let host_header = format_host_header(host, port, fallback_port == 443);
        return Ok((host.to_string(), port, host_header));
    }
    let (host, port) = match host_port.rsplit_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() || host.contains(':') {
                return Err(StoreError::Io("invalid HTTP authority".to_string()));
            }
            let port = port
                .parse::<u16>()
                .map_err(|_| StoreError::Io("invalid port in authority".to_string()))?;
            (host, port)
        }
        None => (host_port, fallback_port),
    };
    let host_header = format_host_header(host, port, fallback_port == 443);
    Ok((host.to_string(), port, host_header))
}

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

fn resolve_redirect(
    current_path: &str,
    current: &ConnectionTarget,
    location: &str,
) -> Result<(ConnectionTarget, String, BTreeMap<String, String>), StoreError> {
    let lower = location.to_ascii_lowercase();
    let (target, rest) = if lower.starts_with("https://") {
        let rest = &location[8..];
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.is_empty() {
            return Err(StoreError::Io(
                "HTTP redirect location has empty authority".to_string(),
            ));
        }
        let (host, port, _) = split_authority(authority, 443)?;
        (
            ConnectionTarget {
                https: true,
                host,
                port,
            },
            &rest[authority_end..],
        )
    } else if lower.starts_with("http://") {
        let rest = &location[7..];
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.is_empty() {
            return Err(StoreError::Io(
                "HTTP redirect location has empty authority".to_string(),
            ));
        }
        let (host, port, _) = split_authority(authority, 80)?;
        (
            ConnectionTarget {
                https: false,
                host,
                port,
            },
            &rest[authority_end..],
        )
    } else if let Some(rest) = location.strip_prefix("//") {
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if authority.is_empty() {
            return Err(StoreError::Io(
                "HTTP redirect location has empty authority".to_string(),
            ));
        }
        let (host, port, _) = split_authority(authority, default_port(current.https))?;
        (
            ConnectionTarget {
                https: current.https,
                host,
                port,
            },
            &rest[authority_end..],
        )
    } else if location.starts_with('/') {
        (current.clone(), location)
    } else if location.starts_with('?') {
        let combined = format!("{current_path}{location}");
        let (path, query) = split_target(&combined)?;
        return Ok((current.clone(), path, query));
    } else {
        let base = match current_path.rfind('/') {
            Some(idx) => &current_path[..=idx],
            None => "/",
        };
        let path = format!("{base}{location}");
        let (path, query) = split_target(&path)?;
        return Ok((current.clone(), path, query));
    };
    let (path, query) = split_target(rest)?;
    Ok((target, path, query))
}

fn apply_redirect(
    request: &mut HttpRequest,
    current: &ConnectionTarget,
    location: &str,
    status: u16,
    allow_cross_host: bool,
    tls_available: bool,
) -> Result<ConnectionTarget, StoreError> {
    let (new_target, new_path, new_query) = resolve_redirect(&request.path, current, location)?;
    if current.https && !new_target.https {
        return Err(StoreError::Io(
            "refusing HTTPS to HTTP redirect: TLS downgrade is not allowed".to_string(),
        ));
    }
    if new_target.https && !tls_available {
        return Err(StoreError::Io(
            "HTTP redirect to https:// is unsupported: no TLS configuration (use http-tls/with_tls)"
                .to_string(),
        ));
    }
    let authority_changed = new_target.https != current.https
        || new_target.host != current.host
        || new_target.port != current.port;
    if authority_changed && !allow_cross_host {
        return Err(StoreError::Io(format!(
            "HTTP redirect from {}://{}:{} to {}://{}:{} crosses authority; rejected (enable cross-host redirects explicitly)",
            if current.https { "https" } else { "http" },
            current.host,
            current.port,
            if new_target.https { "https" } else { "http" },
            new_target.host,
            new_target.port
        )));
    }
    if authority_changed {
        for header in [
            "authorization",
            "cookie",
            "proxy-authorization",
            "x-amz-date",
            "x-amz-content-sha256",
            "x-amz-security-token",
        ] {
            request.headers.remove(header);
        }
        request.headers.insert(
            "host".to_string(),
            format_host_header(&new_target.host, new_target.port, new_target.https),
        );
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
    Ok(new_target)
}

#[cfg(feature = "http-tls")]
#[allow(deprecated)]
fn tls_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    std::sync::Arc::new(rustls::crypto::ring::default_provider())
}

#[cfg(feature = "http-tls")]
fn pem_certificates(
    pem: &[u8],
    what: &str,
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, StoreError> {
    let certs: Vec<_> = rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| StoreError::InvalidInput(format!("invalid {what} PEM certificate: {e}")))?;
    if certs.is_empty() {
        return Err(StoreError::InvalidInput(format!(
            "no certificates found in {what} PEM"
        )));
    }
    Ok(certs)
}

#[cfg(feature = "http-tls")]
fn pem_private_key(
    pem: &[u8],
    what: &str,
) -> Result<rustls::pki_types::PrivateKeyDer<'static>, StoreError> {
    rustls_pemfile::private_key(&mut &pem[..])
        .map_err(|e| StoreError::InvalidInput(format!("invalid {what} private key PEM: {e}")))?
        .ok_or_else(|| StoreError::InvalidInput(format!("no private key found in {what} PEM")))
}

#[cfg(feature = "http-tls")]
fn build_tls_client_config(
    roots_pem: &[u8],
    identity: Option<(&[u8], &[u8])>,
) -> Result<std::sync::Arc<rustls::ClientConfig>, StoreError> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in pem_certificates(roots_pem, "CA")? {
        roots
            .add(cert)
            .map_err(|e| StoreError::InvalidInput(format!("invalid CA certificate: {e}")))?;
    }
    let builder = rustls::ClientConfig::builder_with_provider(tls_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| StoreError::InvalidInput(format!("TLS protocol setup failed: {e}")))?
        .with_root_certificates(roots);
    let config = match identity {
        Some((cert_pem, key_pem)) => {
            let certs = pem_certificates(cert_pem, "client certificate")?;
            let key = pem_private_key(key_pem, "client key")?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| StoreError::InvalidInput(format!("invalid client identity: {e}")))?
        }
        None => builder.with_no_client_auth(),
    };
    Ok(std::sync::Arc::new(config))
}

/// Builds a rustls client configuration trusting the supplied PEM root CA certificate(s).
#[cfg(feature = "http-tls")]
pub fn load_tls_client_config(
    root_cert_pem: &[u8],
) -> Result<std::sync::Arc<rustls::ClientConfig>, StoreError> {
    build_tls_client_config(root_cert_pem, None)
}

/// Builds a rustls client configuration with trusted roots and a client certificate/key identity.
#[cfg(feature = "http-tls")]
pub fn load_tls_client_config_with_identity(
    root_cert_pem: &[u8],
    client_cert_pem: &[u8],
    client_key_pem: &[u8],
) -> Result<std::sync::Arc<rustls::ClientConfig>, StoreError> {
    build_tls_client_config(root_cert_pem, Some((client_cert_pem, client_key_pem)))
}

/// Reads a PEM CA bundle from a file and builds a rustls client configuration.
#[cfg(feature = "http-tls")]
pub fn load_tls_client_config_from_file(
    path: impl AsRef<std::path::Path>,
) -> Result<std::sync::Arc<rustls::ClientConfig>, StoreError> {
    let path = path.as_ref();
    let pem = std::fs::read(path).map_err(|e| {
        StoreError::Io(format!(
            "failed to read TLS CA file {}: {e}",
            path.display()
        ))
    })?;
    load_tls_client_config(&pem)
}

/// Loads the host system CA bundle from common Unix bundle paths (no extra dependency). Callers
/// that need a specific trust store should use [`load_tls_client_config`] or
/// [`load_tls_client_config_from_file`] explicitly.
#[cfg(feature = "http-tls")]
pub fn load_tls_client_config_from_system_roots(
) -> Result<std::sync::Arc<rustls::ClientConfig>, StoreError> {
    const CANDIDATES: &[&str] = &[
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
        "/usr/local/etc/openssl/cert.pem",
    ];
    let mut errors = Vec::new();
    for path in CANDIDATES {
        match std::fs::read(path) {
            Ok(pem) => match load_tls_client_config(&pem) {
                Ok(config) => return Ok(config),
                Err(err) => errors.push(format!("{path}: {err}")),
            },
            Err(err) => errors.push(format!("{path}: {err}")),
        }
    }
    Err(StoreError::Io(format!(
        "unable to load system CA roots ({}); configure a CA PEM/file explicitly",
        errors.join("; ")
    )))
}

/// HTTP/1.1 transport over `std::net::TcpStream`, optionally with `rustls` HTTPS (`http-tls`).
///
/// Supports `Content-Length`, `Transfer-Encoding: chunked`, and connection-close response
/// bodies, follows a bounded number of HTTP redirects (opposite-scheme upgrades require
/// `http-tls`; HTTPS-to-HTTP downgrades are always rejected), re-signs each redirect hop when
/// used through [`HttpObjectStore`], rejects cross-authority redirects unless enabled via
/// [`Self::with_cross_host_redirects`], and enforces connect/read/write timeouts (default 30s).
#[cfg(feature = "http-transport")]
#[derive(Clone)]
pub struct TcpHttpTransport {
    host: String,
    port: u16,
    timeout: std::time::Duration,
    allow_cross_host_redirects: bool,
    #[cfg(feature = "http-tls")]
    tls_config: Option<std::sync::Arc<rustls::ClientConfig>>,
    #[cfg(feature = "http-tls")]
    tls_server_name: Option<String>,
}

#[cfg(feature = "http-transport")]
impl TcpHttpTransport {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            timeout: std::time::Duration::from_secs(30),
            allow_cross_host_redirects: false,
            #[cfg(feature = "http-tls")]
            tls_config: None,
            #[cfg(feature = "http-tls")]
            tls_server_name: None,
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

    /// Allows redirects to a different scheme/host/port (still rejects HTTPS->HTTP downgrade and
    /// always strips credentials before following; re-signing targets the new authority).
    pub fn with_cross_host_redirects(mut self, allow: bool) -> Self {
        self.allow_cross_host_redirects = allow;
        self
    }

    /// Enables HTTPS using the supplied rustls client configuration (see
    /// [`load_tls_client_config`], [`load_tls_client_config_from_file`],
    /// [`load_tls_client_config_from_system_roots`], or
    /// [`load_tls_client_config_with_identity`]).
    #[cfg(feature = "http-tls")]
    pub fn with_tls(mut self, config: std::sync::Arc<rustls::ClientConfig>) -> Self {
        self.tls_config = Some(config);
        self
    }

    /// Alias for [`Self::with_tls`].
    #[cfg(feature = "http-tls")]
    pub fn with_tls_config(self, config: std::sync::Arc<rustls::ClientConfig>) -> Self {
        self.with_tls(config)
    }

    /// Overrides the TLS SNI / certificate-verification server name for the configured base
    /// host (for example `localhost` when connecting to `127.0.0.1`). Redirects to a different
    /// host verify that host's own name.
    #[cfg(feature = "http-tls")]
    pub fn with_tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    fn base_target(&self) -> ConnectionTarget {
        #[cfg(feature = "http-tls")]
        let https = self.tls_config.is_some();
        #[cfg(not(feature = "http-tls"))]
        let https = false;
        ConnectionTarget {
            https,
            host: self.host.clone(),
            port: self.port,
        }
    }

    fn tls_available(&self) -> bool {
        #[cfg(feature = "http-tls")]
        {
            self.tls_config.is_some()
        }
        #[cfg(not(feature = "http-tls"))]
        {
            false
        }
    }

    fn send_once(
        &self,
        request: &mut HttpRequest,
        target: &ConnectionTarget,
        #[cfg_attr(not(feature = "http-tls"), allow(unused_variables))] is_initial: bool,
    ) -> Result<HttpResponse, StoreError> {
        use std::io::Write;
        use std::net::{TcpStream, ToSocketAddrs};

        let default_host = format_host_header(&target.host, target.port, target.https);
        request
            .headers
            .entry("host".to_string())
            .or_insert(default_host);
        let wire_bytes = request.to_http_bytes();

        let addrs = (target.host.as_str(), target.port)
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
        let tcp = stream.ok_or_else(|| {
            StoreError::Io(format!(
                "HTTP connect failed: {}",
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no resolved addresses".to_string())
            ))
        })?;
        tcp.set_read_timeout(Some(self.timeout))
            .map_err(|e| StoreError::Io(format!("HTTP set read timeout failed: {e}")))?;
        tcp.set_write_timeout(Some(self.timeout))
            .map_err(|e| StoreError::Io(format!("HTTP set write timeout failed: {e}")))?;
        let is_head = request.method.eq_ignore_ascii_case("HEAD");

        #[cfg(feature = "http-tls")]
        if target.https {
            let config = self.tls_config.as_ref().ok_or_else(|| {
                StoreError::Io(
                    "HTTPS requested but no TLS configuration is set (no TLS)".to_string(),
                )
            })?;
            let server_name_text = if is_initial && target.host == self.host {
                self.tls_server_name
                    .clone()
                    .unwrap_or_else(|| target.host.clone())
            } else {
                target.host.clone()
            };
            let server_name = rustls::pki_types::ServerName::try_from(server_name_text.clone())
                .map_err(|e| {
                    StoreError::Io(format!(
                        "invalid HTTPS server name {server_name_text:?}: {e}"
                    ))
                })?;
            let conn = rustls::ClientConnection::new(std::sync::Arc::clone(config), server_name)
                .map_err(|e| StoreError::Io(format!("HTTPS TLS setup failed: {e}")))?;
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            tls.write_all(&wire_bytes)
                .map_err(|e| StoreError::Io(format!("HTTPS write/TLS handshake failed: {e}")))?;
            tls.flush()
                .map_err(|e| StoreError::Io(format!("HTTPS flush failed: {e}")))?;
            return read_http_response(&mut tls, is_head).map_err(|e| match e {
                StoreError::Io(msg) => StoreError::Io(format!("HTTPS response read failed: {msg}")),
                other => other,
            });
        }

        let mut stream = tcp;
        stream
            .write_all(&wire_bytes)
            .map_err(|e| StoreError::Io(format!("HTTP write failed: {e}")))?;
        read_http_response(&mut stream, is_head)
    }

    fn send_internal(
        &self,
        request: &HttpRequest,
        signer: Option<&dyn RequestSigner>,
    ) -> Result<HttpResponse, StoreError> {
        const MAX_REDIRECTS: usize = 5;
        let mut current = request.clone();
        let mut target = self.base_target();
        for redirects in 0..=MAX_REDIRECTS {
            if let Some(signer) = signer {
                signer.sign(&mut current)?;
            }
            let response = self.send_once(&mut current, &target, redirects == 0)?;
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
            target = apply_redirect(
                &mut current,
                &target,
                &location,
                response.status,
                self.allow_cross_host_redirects,
                self.tls_available(),
            )?;
        }
        unreachable!()
    }
}

#[cfg(feature = "http-transport")]
impl HttpTransport for TcpHttpTransport {
    fn send(&mut self, request: &HttpRequest) -> Result<HttpResponse, StoreError> {
        self.send_internal(request, None)
    }

    fn send_with_signer(
        &mut self,
        request: &HttpRequest,
        signer: Option<&dyn RequestSigner>,
    ) -> Result<HttpResponse, StoreError> {
        self.send_internal(request, signer)
    }
}

#[cfg(feature = "http-transport")]
fn read_http_response<R: std::io::Read>(
    stream: &mut R,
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
    let no_body = is_head || (100..200).contains(&status) || matches!(status, 204 | 304);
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
fn read_more<R: std::io::Read>(stream: &mut R, buf: &mut Vec<u8>) -> Result<bool, StoreError> {
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(false),
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                return Ok(true);
            }
            Err(err) if matches!(err.kind(), std::io::ErrorKind::Interrupted) => continue,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return Err(StoreError::Io("HTTP read timed out".to_string()))
            }
            Err(err) => return Err(StoreError::Io(format!("HTTP read failed: {err}"))),
        }
    }
}

#[cfg(feature = "http-transport")]
fn read_chunk_line<R: std::io::Read>(
    stream: &mut R,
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
fn read_chunked_body<R: std::io::Read>(
    stream: &mut R,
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
        use crate::{ColumnSpec, Lakehouse, TableRef};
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
        let response = transport.send(&HttpRequest::new("GET", "/chunk")).unwrap();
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
        let response = transport.send(&HttpRequest::new("GET", "/start")).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"final");
        let req = rx.recv().unwrap();
        assert!(
            req.starts_with("GET /final?a=one&b=two%20words HTTP/1.1"),
            "{req}"
        );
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
        let mut transport =
            TcpHttpTransport::new("127.0.0.1", port).with_timeout(Duration::from_millis(40));
        let err = transport
            .send(&HttpRequest::new("GET", "/slow"))
            .unwrap_err();
        assert!(matches!(err, StoreError::Io(_)), "{err:?}");
        handle.join().unwrap();
    }
}

#[cfg(all(test, feature = "http-tls"))]
mod tls_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{mpsc, Arc};
    use std::thread;
    use std::time::Duration;

    const CA_PEM: &[u8] = include_bytes!("../tests/fixtures/ca_cert.pem");
    const SERVER_CERT_PEM: &[u8] = include_bytes!("../tests/fixtures/server_cert.pem");
    const SERVER_KEY_PEM: &[u8] = include_bytes!("../tests/fixtures/server_key.pem");

    #[allow(deprecated)]
    fn tls_server_config() -> Arc<rustls::ServerConfig> {
        let mut cert_reader = SERVER_CERT_PEM;
        let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut key_reader = SERVER_KEY_PEM;
        let key = rustls_pemfile::private_key(&mut key_reader)
            .unwrap()
            .unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap()
            .into()
    }

    fn spawn_tls_server<F>(connections: usize, handler: F) -> (u16, thread::JoinHandle<()>)
    where
        F: Fn(usize, &mut rustls::StreamOwned<rustls::ServerConnection, std::net::TcpStream>)
            + Send
            + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let config = tls_server_config();
        let handle = thread::spawn(move || {
            for index in 0..connections {
                let (tcp, _) = listener.accept().unwrap();
                tcp.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                tcp.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
                let conn = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
                let mut tls = rustls::StreamOwned::new(conn, tcp);
                handler(index, &mut tls);
            }
        });
        (port, handle)
    }

    fn read_tls_request(
        tls: &mut rustls::StreamOwned<rustls::ServerConnection, std::net::TcpStream>,
    ) -> String {
        let mut buf = [0u8; 4096];
        match tls.read(&mut buf) {
            Ok(n) => String::from_utf8_lossy(&buf[..n]).to_string(),
            Err(_) => String::new(),
        }
    }

    fn header_value(request: &str, name: &str) -> Option<String> {
        let prefix = format!("{}: ", name.to_ascii_lowercase());
        request.lines().find_map(|line| {
            let lower = line.to_ascii_lowercase();
            lower
                .starts_with(&prefix)
                .then(|| line[prefix.len()..].to_string())
        })
    }

    #[test]
    fn tls_transport_https_chunked_uses_ca_file_and_sni_override() {
        let (port, handle) = spawn_tls_server(1, |_, tls| {
            let request = read_tls_request(tls);
            assert!(
                request.starts_with("GET /secure HTTP/1.1"),
                "unexpected request: {request}"
            );
            tls.write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Test: tls\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
            )
            .unwrap();
            tls.flush().unwrap();
        });
        let ca_file = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ca_cert.pem");
        let config = crate::load_tls_client_config_from_file(ca_file).unwrap();
        let mut transport = TcpHttpTransport::new("127.0.0.1", port)
            .with_tls(config)
            .with_tls_server_name("localhost");
        let response = transport.send(&HttpRequest::new("GET", "/secure")).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"hello world");
        assert_eq!(response.header("x-test"), Some("tls"));
        assert_eq!(response.header("content-length"), Some("11"));
        handle.join().unwrap();
    }

    #[test]
    fn tls_transport_rejects_hostname_mismatch() {
        let (port, handle) = spawn_tls_server(1, |_, tls| {
            let _ = read_tls_request(tls);
        });
        let config = crate::load_tls_client_config(CA_PEM).unwrap();
        let mut transport = TcpHttpTransport::new("127.0.0.1", port)
            .with_tls(config)
            .with_tls_server_name("wrong.example");
        let err = transport
            .send(&HttpRequest::new("GET", "/secure"))
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Io(ref msg) if msg.contains("certificate") || msg.contains("TLS") || msg.contains("HTTPS")),
            "{err:?}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn tls_config_loaders_validate_inputs_and_build_client_identity() {
        assert!(crate::load_tls_client_config_with_identity(
            CA_PEM,
            SERVER_CERT_PEM,
            SERVER_KEY_PEM
        )
        .is_ok());
        assert!(matches!(
            crate::load_tls_client_config(b"not a pem"),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            crate::load_tls_client_config_with_identity(CA_PEM, SERVER_CERT_PEM, b"bad key"),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(crate::load_tls_client_config_from_file(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/missing.pem"
        ))
        .is_err());
        // System roots loader is best-effort and returns a typed error when unavailable.
        let _ = crate::load_tls_client_config_from_system_roots();
    }

    #[test]
    fn tls_store_resigns_redirects_over_https() {
        let (tx, rx) = mpsc::channel();
        let (port, handle) = spawn_tls_server(2, move |index, tls| {
            let request = read_tls_request(tls);
            tx.send((index, request)).unwrap();
            let response: &[u8] = if index == 0 {
                b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /final?b=two%20words&a=one\r\nContent-Length: 0\r\n\r\n"
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfinal"
            };
            tls.write_all(response).unwrap();
            tls.flush().unwrap();
        });
        let config = crate::load_tls_client_config(CA_PEM).unwrap();
        let transport = TcpHttpTransport::new("127.0.0.1", port)
            .with_tls(config)
            .with_tls_server_name("localhost");
        let signer = crate::AwsSigV4Signer::new(
            crate::AwsCredentials::new("AKID", "SECRET"),
            "us-east-1",
            "s3",
        )
        .with_timestamp("20150830T123600Z")
        .with_host(format!("127.0.0.1:{port}"));
        let mut store = HttpObjectStore::new(transport)
            .with_prefix("/bucket")
            .with_signer(Box::new(signer));
        assert_eq!(store.get("start").unwrap(), b"final");
        let (_, first) = rx.recv().unwrap();
        let (_, second) = rx.recv().unwrap();
        assert!(first.starts_with("GET /bucket/start HTTP/1.1"), "{first}");
        assert!(
            second.starts_with("GET /final?a=one&b=two%20words HTTP/1.1"),
            "{second}"
        );
        let auth1 = header_value(&first, "authorization").unwrap();
        let auth2 = header_value(&second, "authorization").unwrap();
        assert!(auth1.starts_with("AWS4-HMAC-SHA256 "));
        assert!(auth2.starts_with("AWS4-HMAC-SHA256 "));
        assert_ne!(auth1, auth2);
        assert_eq!(
            header_value(&second, "host").as_deref(),
            Some(format!("127.0.0.1:{port}").as_str())
        );
        handle.join().unwrap();
    }

    #[test]
    fn tls_transport_rejects_https_to_http_downgrade() {
        let (port, handle) = spawn_tls_server(1, |_, tls| {
            let _ = read_tls_request(tls);
            tls.write_all(
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:443/next\r\nContent-Length: 0\r\n\r\n"
                )
                .as_bytes(),
            )
            .unwrap();
            tls.flush().unwrap();
        });
        let config = crate::load_tls_client_config(CA_PEM).unwrap();
        let mut transport = TcpHttpTransport::new("127.0.0.1", port)
            .with_tls(config)
            .with_tls_server_name("localhost")
            .with_cross_host_redirects(true);
        let err = transport
            .send(&HttpRequest::new("GET", "/start"))
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Io(ref msg) if msg.contains("downgrade")),
            "{err:?}"
        );
        handle.join().unwrap();
    }
}
