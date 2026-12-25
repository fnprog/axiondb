//! Minimal blocking HTTP/1.1 KMS/HSM provider subset for external key wrapping.
//!
//! The wire protocol is a deliberately small JSON subset:
//! - `GET /v1/keys/active` -> `{"key_id":"..."}`
//! - `GET /v1/keys` -> `{"key_ids":["..."]}`
//! - `POST /v1/wrap` `{"key_id","algorithm","nonce","aad","plaintext"}` (hex) -> `{"wrapped":hex}`
//! - `POST /v1/unwrap` `{"key_id","algorithm","nonce","aad","wrapped"}` (hex) -> `{"plaintext":hex}`
//! - `POST /v1/rotate` `{"key_id":"..."}`
//! - `POST /v1/keys/{key_id}/revoke`
//!
//! Only plain `http://` is built in (no TLS dependency in axion-crypto). Non-loopback
//! endpoints are refused unless explicitly enabled, so remote deployments must terminate
//! TLS in a local loopback proxy/sidecar or supply a custom `KmsTransport`.

use std::fmt;
use std::io::{Read, Write};
use std::net::{IpAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use axion_hal::{IoError, IoResult};

use crate::kms::{valid_key_id, CryptoAlgorithm, FipsAttestation, FipsPolicy, KeyProvider};
use crate::{CryptoKey, KEY_SIZE};

const MAX_KMS_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_KMS_TIMEOUT_MS: u64 = 5_000;

/// One HTTP request issued to a KMS transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KmsRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// One HTTP response returned by a KMS transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KmsResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Injectable transport used by [`HttpKmsProvider`]. Implement this to bridge to a
/// TLS/mTLS library, cloud SDK, or deterministic mock in tests.
pub trait KmsTransport: fmt::Debug + Send + Sync {
    fn send(&self, request: &KmsRequest) -> IoResult<KmsResponse>;
}

/// Built-in blocking HTTP/1.1 transport over `std::net::TcpStream`.
#[derive(Debug)]
pub struct HttpKmsTransport {
    host: String,
    port: u16,
    timeout: Duration,
}

impl HttpKmsTransport {
    pub fn new(host: impl Into<String>, port: u16, timeout: Duration) -> Self {
        Self {
            host: host.into(),
            port,
            timeout,
        }
    }

    fn timeout_error(&self) -> IoError {
        IoError::Other(format!(
            "KMS request timed out after {} ms",
            self.timeout.as_millis()
        ))
    }
}

fn map_io_error(err: &std::io::Error, timeout: impl FnOnce() -> IoError) -> IoError {
    if matches!(
        err.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        timeout()
    } else {
        IoError::Other(format!("KMS transport error: {err}"))
    }
}

impl KmsTransport for HttpKmsTransport {
    fn send(&self, request: &KmsRequest) -> IoResult<KmsResponse> {
        let addrs: Vec<_> = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|err| IoError::Other(format!("KMS address resolution failed: {err}")))?
            .collect();
        let addr = addrs
            .first()
            .copied()
            .ok_or_else(|| IoError::Other("KMS address resolved to no socket".to_string()))?;
        let mut stream = TcpStream::connect_timeout(&addr, self.timeout).map_err(|err| {
            if matches!(
                err.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ) {
                self.timeout_error()
            } else {
                IoError::Other(format!("KMS connect failed: {err}"))
            }
        })?;
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|err| IoError::Other(format!("KMS set read timeout failed: {err}")))?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|err| IoError::Other(format!("KMS set write timeout failed: {err}")))?;

        let mut head = format!(
            "{} {} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\nContent-Length: {}\r\n",
            request.method,
            request.path,
            self.host,
            self.port,
            request.body.len()
        );
        for (name, value) in &request.headers {
            if value.contains(['\r', '\n']) || name.contains(['\r', '\n', ':']) {
                return Err(IoError::InvalidInput(
                    "invalid KMS request header".to_string(),
                ));
            }
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        stream
            .write_all(head.as_bytes())
            .and_then(|_| stream.write_all(&request.body))
            .and_then(|_| stream.flush())
            .map_err(|err| map_io_error(&err, || self.timeout_error()))?;

        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if raw.len() + n > MAX_KMS_RESPONSE_BYTES {
                        return Err(IoError::Other(
                            "KMS response exceeded maximum size".to_string(),
                        ));
                    }
                    raw.extend_from_slice(&buf[..n]);
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(map_io_error(&err, || self.timeout_error())),
            }
        }
        parse_http_response(&raw)
    }
}

fn parse_http_response(raw: &[u8]) -> IoResult<KmsResponse> {
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| IoError::Other("malformed KMS HTTP response: missing headers".to_string()))?;
    let header_text = std::str::from_utf8(&raw[..split])
        .map_err(|_| IoError::Other("malformed KMS HTTP response headers".to_string()))?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| IoError::Other("missing KMS HTTP status line".to_string()))?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    if !version.starts_with("HTTP/1.") {
        return Err(IoError::Other(format!(
            "unsupported KMS HTTP response version {version:?}"
        )));
    }
    let status: u16 = parts
        .next()
        .ok_or_else(|| IoError::Other("missing KMS HTTP status code".to_string()))?
        .parse()
        .map_err(|_| IoError::Other("invalid KMS HTTP status code".to_string()))?;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse().map_err(|_| {
                    IoError::Other("invalid KMS Content-Length header".to_string())
                })?);
            } else if name.trim().eq_ignore_ascii_case("transfer-encoding") {
                return Err(IoError::Other(
                    "chunked KMS responses are not supported by the built-in transport".to_string(),
                ));
            }
        }
    }
    let body = &raw[split + 4..];
    let body = match content_length {
        Some(expected) => {
            if body.len() < expected {
                return Err(IoError::UnexpectedEof);
            }
            &body[..expected]
        }
        None => body,
    };
    Ok(KmsResponse {
        status,
        body: body.to_vec(),
    })
}

/// Blocking HTTP KMS/HSM key-provider subset. Wrap/unwrap operations are remote; raw key
/// material is never cached or returned by `resolve()`.
pub struct HttpKmsProvider {
    host: String,
    port: u16,
    base_path: String,
    timeout: Duration,
    algorithm: CryptoAlgorithm,
    policy: FipsPolicy,
    attestation: Option<FipsAttestation>,
    bearer_token: Option<String>,
    transport: Box<dyn KmsTransport>,
}

impl fmt::Debug for HttpKmsProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpKmsProvider")
            .field("endpoint", &format!("http://{}:{}{}", self.host, self.port, self.base_path))
            .field("timeout", &self.timeout)
            .field("algorithm", &self.algorithm)
            .field("policy", &self.policy)
            .field("fips_attestation", &self.attestation)
            .field("bearer_token_configured", &self.bearer_token.is_some())
            .field("transport", &self.transport)
            .finish()
    }
}

impl HttpKmsProvider {
    /// Creates a provider for a loopback `http://host:port[/prefix]` endpoint.
    pub fn new(
        base_url: &str,
        algorithm: CryptoAlgorithm,
        timeout_ms: Option<u64>,
    ) -> IoResult<Self> {
        Self::build(base_url, algorithm, timeout_ms, false)
    }

    /// Same as `new`, but explicitly allows plain HTTP to a non-loopback endpoint.
    pub fn new_allow_insecure_remote(
        base_url: &str,
        algorithm: CryptoAlgorithm,
        timeout_ms: Option<u64>,
    ) -> IoResult<Self> {
        Self::build(base_url, algorithm, timeout_ms, true)
    }

    /// Builds a provider over an operator-supplied transport (for TLS/mTLS integration).
    pub fn with_transport(
        base_url: &str,
        algorithm: CryptoAlgorithm,
        timeout_ms: Option<u64>,
        allow_insecure_remote: bool,
        transport: Box<dyn KmsTransport>,
    ) -> IoResult<Self> {
        let mut provider = Self::build_with_components(
            base_url,
            algorithm,
            timeout_ms,
            allow_insecure_remote,
            None,
        )?;
        provider.transport = transport;
        Ok(provider)
    }

    fn build(
        base_url: &str,
        algorithm: CryptoAlgorithm,
        timeout_ms: Option<u64>,
        allow_insecure_remote: bool,
    ) -> IoResult<Self> {
        Self::build_with_components(
            base_url,
            algorithm,
            timeout_ms,
            allow_insecure_remote,
            None,
        )
    }

    fn build_with_components(
        base_url: &str,
        algorithm: CryptoAlgorithm,
        timeout_ms: Option<u64>,
        allow_insecure_remote: bool,
        transport: Option<Box<dyn KmsTransport>>,
    ) -> IoResult<Self> {
        let (host, port, base_path) = parse_http_url(base_url, allow_insecure_remote)?;
        let timeout_ms = timeout_ms.unwrap_or(DEFAULT_KMS_TIMEOUT_MS);
        if timeout_ms == 0 {
            return Err(IoError::InvalidInput(
                "KMS timeout must be greater than 0 ms".to_string(),
            ));
        }
        let timeout = Duration::from_millis(timeout_ms);
        let transport = transport.unwrap_or_else(|| {
            Box::new(HttpKmsTransport::new(host.clone(), port, timeout))
        });
        Ok(Self {
            host,
            port,
            base_path,
            timeout,
            algorithm,
            policy: FipsPolicy::standard(),
            attestation: None,
            bearer_token: None,
            transport,
        })
    }

    pub fn with_policy(mut self, policy: FipsPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_fips_attestation(mut self, attestation: FipsAttestation) -> Self {
        self.attestation = Some(attestation);
        self
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}:{}{}", self.host, self.port, self.base_path)
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Rotates the remote provider's active key id.
    pub fn rotate(&self, key_id: &str) -> IoResult<()> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let body = format!("{{\"key_id\":\"{}\"}}", json_escape(key_id));
        self.request("POST", "/v1/rotate", body.as_bytes())?;
        Ok(())
    }

    /// Revokes a remote key id (subsequent wrap/unwrap must fail closed there).
    pub fn revoke(&self, key_id: &str) -> IoResult<()> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let path = format!("/v1/keys/{key_id}/revoke");
        self.request("POST", &path, b"")?;
        Ok(())
    }

    /// Refreshes provider availability/state (this provider fetches state per operation).
    pub fn reload(&self) -> IoResult<()> {
        let response = self.request("GET", "/v1/keys", b"")?;
        let body = utf8_body(&response.body)?;
        let _ = json_string_array_field(body, "key_ids")?;
        Ok(())
    }

    fn request(&self, method: &str, path: &str, body: &[u8]) -> IoResult<KmsResponse> {
        let mut headers = Vec::new();
        if !body.is_empty() {
            headers.push(("Content-Type".to_string(), "application/json".to_string()));
        }
        if let Some(token) = &self.bearer_token {
            headers.push(("Authorization".to_string(), format!("Bearer {token}")));
        }
        let request = KmsRequest {
            method: method.to_string(),
            path: format!("{}{}", self.base_path, path),
            headers,
            body: body.to_vec(),
        };
        let response = self.transport.send(&request)?;
        if !(200..=299).contains(&response.status) {
            let detail = String::from_utf8_lossy(&response.body);
            let detail = detail.trim();
            let suffix = if detail.is_empty() {
                String::new()
            } else {
                format!(": {detail}")
            };
            return Err(IoError::InvalidInput(format!(
                "KMS {method} {path} failed with HTTP status {}{suffix}",
                response.status
            )));
        }
        Ok(response)
    }
}

impl KeyProvider for HttpKmsProvider {
    fn active_key_id(&self) -> IoResult<String> {
        let response = self.request("GET", "/v1/keys/active", b"")?;
        let body = utf8_body(&response.body)?;
        let key_id = json_string_field(body, "key_id")?;
        if !valid_key_id(&key_id) {
            return Err(IoError::InvalidInput(
                "KMS returned invalid active key id".to_string(),
            ));
        }
        Ok(key_id)
    }

    fn resolve(&self, _key_id: &str) -> IoResult<CryptoKey> {
        Err(IoError::InvalidInput(
            "remote KMS provider does not export raw key material; use wrap_key/unwrap_key hooks"
                .to_string(),
        ))
    }

    fn key_ids(&self) -> Vec<String> {
        let Ok(response) = self.request("GET", "/v1/keys", b"") else {
            return Vec::new();
        };
        let Ok(body) = utf8_body(&response.body) else {
            return Vec::new();
        };
        let Ok(mut ids) = json_string_array_field(body, "key_ids") else {
            return Vec::new();
        };
        ids.retain(|id| valid_key_id(id));
        ids.sort();
        ids.dedup();
        ids
    }

    fn policy(&self) -> FipsPolicy {
        self.policy
    }

    fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }

    fn fips_attestation(&self) -> Option<FipsAttestation> {
        self.attestation.clone()
    }

    fn wrap_key(
        &self,
        key_id: &str,
        algorithm: CryptoAlgorithm,
        nonce: &[u8],
        aad: &[u8],
        data_key: &CryptoKey,
    ) -> IoResult<Vec<u8>> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let body = format!(
            "{{\"key_id\":\"{}\",\"algorithm\":\"{}\",\"nonce\":\"{}\",\"aad\":\"{}\",\"plaintext\":\"{}\"}}",
            json_escape(key_id),
            algorithm.config_name(),
            hex_encode(nonce),
            hex_encode(aad),
            hex_encode(data_key),
        );
        let response = self.request("POST", "/v1/wrap", body.as_bytes())?;
        let parsed = utf8_body(&response.body)?;
        let wrapped = json_string_field(parsed, "wrapped")?;
        hex_decode(&wrapped)
    }

    fn unwrap_key(
        &self,
        key_id: &str,
        algorithm: CryptoAlgorithm,
        nonce: &[u8],
        aad: &[u8],
        wrapped_key: &[u8],
    ) -> IoResult<CryptoKey> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let body = format!(
            "{{\"key_id\":\"{}\",\"algorithm\":\"{}\",\"nonce\":\"{}\",\"aad\":\"{}\",\"wrapped\":\"{}\"}}",
            json_escape(key_id),
            algorithm.config_name(),
            hex_encode(nonce),
            hex_encode(aad),
            hex_encode(wrapped_key),
        );
        let response = self.request("POST", "/v1/unwrap", body.as_bytes())?;
        let parsed = utf8_body(&response.body)?;
        let plaintext = json_string_field(parsed, "plaintext")?;
        let bytes = hex_decode(&plaintext)?;
        if bytes.len() != KEY_SIZE {
            return Err(IoError::InvalidInput(
                "KMS returned data key with invalid length".to_string(),
            ));
        }
        let mut out = [0u8; KEY_SIZE];
        out.copy_from_slice(&bytes);
        Ok(out)
    }
}

fn parse_http_url(base_url: &str, allow_insecure_remote: bool) -> IoResult<(String, u16, String)> {
    let trimmed = base_url.trim();
    if trimmed.starts_with("https://") {
        return Err(IoError::InvalidInput(
            "https:// is not supported by the built-in std transport; terminate TLS on a loopback proxy/sidecar or supply a custom KmsTransport".to_string(),
        ));
    }
    let rest = trimmed.strip_prefix("http://").ok_or_else(|| {
        IoError::InvalidInput(format!(
            "invalid KMS URL {base_url:?}: expected http://host:port"
        ))
    })?;
    if rest.contains('?') || rest.contains('#') {
        return Err(IoError::InvalidInput(
            "KMS URL query/fragment is not supported".to_string(),
        ));
    }
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => {
            let path = path.trim_end_matches('/');
            let path = if path.is_empty() {
                String::new()
            } else {
                format!("/{path}")
            };
            (authority, path)
        }
        None => (rest, String::new()),
    };
    if authority.is_empty() {
        return Err(IoError::InvalidInput("KMS URL is missing host".to_string()));
    }
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| IoError::InvalidInput("invalid IPv6 KMS URL".to_string()))?;
        let port = match tail.strip_prefix(':') {
            Some(port) => port,
            None => return Err(IoError::InvalidInput("KMS URL is missing port".to_string())),
        };
        (host.to_string(), port)
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        if host.contains(':') {
            return Err(IoError::InvalidInput(
                "IPv6 KMS hosts must use brackets".to_string(),
            ));
        }
        (host.to_string(), port)
    } else {
        return Err(IoError::InvalidInput(
            "KMS URL is missing explicit port".to_string(),
        ));
    };
    if host.is_empty() {
        return Err(IoError::InvalidInput("KMS URL is missing host".to_string()));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| IoError::InvalidInput("invalid KMS port".to_string()))?;
    if port == 0 {
        return Err(IoError::InvalidInput("invalid KMS port 0".to_string()));
    }
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false);
    if !loopback && !allow_insecure_remote {
        return Err(IoError::InvalidInput(format!(
            "refusing plaintext HTTP KMS to non-loopback host {host:?}; use a loopback TLS proxy, HTTPS via custom transport, or explicitly enable insecure remote mode"
        )));
    }
    Ok((host, port, path))
}

fn utf8_body(body: &[u8]) -> IoResult<&str> {
    std::str::from_utf8(body)
        .map_err(|_| IoError::Other("KMS response is not valid UTF-8 JSON".to_string()))
}

fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn find_json_value<'a>(body: &'a str, field: &str) -> IoResult<&'a str> {
    let needle = format!("\"{field}\"");
    let mut search_from = 0usize;
    while let Some(offset) = body[search_from..].find(&needle) {
        let idx = search_from + offset;
        let after = &body[idx + needle.len()..];
        let after_trim = after.trim_start();
        if let Some(rest) = after_trim.strip_prefix(':') {
            return Ok(rest.trim_start());
        }
        search_from = idx + needle.len();
    }
    Err(IoError::Other(format!(
        "KMS response JSON is missing field {field:?}"
    )))
}

fn json_string_field(body: &str, field: &str) -> IoResult<String> {
    let rest = find_json_value(body, field)?;
    let rest = rest.strip_prefix('"').ok_or_else(|| {
        IoError::Other(format!("KMS response JSON field {field:?} is not a string"))
    })?;
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => return Ok(out),
            '\\' => {
                let escaped = chars.next().ok_or_else(|| {
                    IoError::Other("truncated JSON escape in KMS response".to_string())
                })?;
                match escaped {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    '/' => out.push('/'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    _ => {
                        return Err(IoError::Other(
                            "unsupported JSON escape in KMS response".to_string(),
                        ))
                    }
                }
            }
            c if c.is_control() => {
                return Err(IoError::Other(
                    "control character in KMS response JSON".to_string(),
                ))
            }
            c => out.push(c),
        }
    }
    Err(IoError::Other(
        "unterminated JSON string in KMS response".to_string(),
    ))
}

fn json_string_array_field(body: &str, field: &str) -> IoResult<Vec<String>> {
    let rest = find_json_value(body, field)?;
    let rest = rest.strip_prefix('[').ok_or_else(|| {
        IoError::Other(format!("KMS response JSON field {field:?} is not an array"))
    })?;
    let Some(end) = rest.find(']') else {
        return Err(IoError::Other(
            "unterminated JSON array in KMS response".to_string(),
        ));
    };
    let inner = &rest[..end];
    let mut out = Vec::new();
    let mut cursor = inner;
    loop {
        cursor = cursor.trim_start();
        if cursor.is_empty() {
            break;
        }
        let Some(stripped) = cursor.strip_prefix('"') else {
            return Err(IoError::Other(
                "KMS response array contains a non-string".to_string(),
            ));
        };
        let Some(close) = stripped.find('"') else {
            return Err(IoError::Other(
                "unterminated string in KMS response array".to_string(),
            ));
        };
        out.push(stripped[..close].to_string());
        cursor = stripped[close + 1..].trim_start();
        if let Some(rest) = cursor.strip_prefix(',') {
            cursor = rest;
        } else {
            break;
        }
    }
    Ok(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn hex_decode(hex: &str) -> IoResult<Vec<u8>> {
    let hex = hex.trim();
    if hex.len() % 2 != 0 {
        return Err(IoError::InvalidInput(
            "KMS returned odd-length hex string".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().chunks_exact(2) {
        let hi = hex_digit(chunk[0])?;
        let lo = hex_digit(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_digit(byte: u8) -> IoResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(IoError::InvalidInput(
            "KMS returned non-hex data".to_string(),
        )),
    }
}
