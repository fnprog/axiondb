//! OIDC discovery / JWKS fetching over std HTTP(S) with deterministic caching.
//!
//! No async runtime is used: the default transport is a blocking HTTP/1.1 client over
//! `std::net::TcpStream` (plain HTTP) or `rustls` (HTTPS, requires a configured client
//! `ClientConfig` with trusted CA(s)). Tests can inject an `OidcHttpTransport`.
//!
//! Cache semantics are driver-provided (`now` Unix seconds, never wall-clock inside):
//! - discovery and JWKS responses are cached until `expires_at`, derived from
//!   `Cache-Control: max-age` (capped by `cache_ttl_secs`) or `cache_ttl_secs`;
//! - an optional `next_update` JSON field or `X-Next-Update` Unix-seconds header forces
//!   an earlier refresh;
//! - `ETag` is stored and revalidated with `If-None-Match`; `304 Not Modified` refreshes
//!   the cache lifetime while keeping the previous keys;
//! - any network error, non-200/304 status, malformed JSON, or invalid JWKS fails closed
//!   (no stale keys are accepted after expiry, and an invalid JWKS never replaces the
//!   previous key set).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::jwt::{parse_jwks, JwkKeys, JwtError};

const MAX_HEADER_BYTES: usize = 65_536;
const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    /// Header names are lowercase.
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

/// Injectable HTTP transport for OIDC discovery/JWKS requests (deterministic tests).
pub trait OidcHttpTransport: Send + Sync {
    fn get(&self, url: &str, headers: &[(String, String)]) -> Result<HttpResponse, String>;
}

/// Blocking std HTTP(S) transport. HTTPS requires `tls_config` (trusted CA roots).
#[derive(Clone, Debug)]
pub struct StdOidcHttpTransport {
    pub timeout: Duration,
    pub tls_config: Option<Arc<rustls::ClientConfig>>,
}

impl StdOidcHttpTransport {
    pub fn new(timeout: Duration, tls_config: Option<Arc<rustls::ClientConfig>>) -> Self {
        Self {
            timeout,
            tls_config,
        }
    }
}

impl OidcHttpTransport for StdOidcHttpTransport {
    fn get(&self, url: &str, headers: &[(String, String)]) -> Result<HttpResponse, String> {
        let parsed = parse_http_url(url)?;
        for (name, value) in headers {
            if name.is_empty()
                || value.contains(['\r', '\n'])
                || name.contains(['\r', '\n', ':'])
                || name.chars().any(|c| !c.is_ascii_graphic())
            {
                return Err("invalid HTTP request header".to_string());
            }
        }
        let mut request = String::new();
        request.push_str(&format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nAccept-Encoding: identity\r\nUser-Agent: axion-pgwire-oidc/1\r\nConnection: close\r\n",
            parsed.path, parsed.host_header
        ));
        for (name, value) in headers {
            request.push_str(name);
            request.push_str(": ");
            request.push_str(value);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");

        let tls_config = if parsed.https {
            Some(self.tls_config.as_ref().ok_or_else(|| {
                "HTTPS OIDC URL requires a rustls ClientConfig with trusted CA(s)".to_string()
            })?)
        } else {
            None
        };

        let addrs = (parsed.host.as_str(), parsed.port)
            .to_socket_addrs()
            .map_err(|e| format!("resolve {}: {e}", parsed.host))?;
        let mut tcp = None;
        let mut last_err = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, self.timeout) {
                Ok(stream) => {
                    tcp = Some(stream);
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }
        let tcp = tcp.ok_or_else(|| {
            format!(
                "connect {}:{}: {}",
                parsed.host,
                parsed.port,
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no addresses".to_string())
            )
        })?;
        let _ = tcp.set_read_timeout(Some(self.timeout));
        let _ = tcp.set_write_timeout(Some(self.timeout));

        if parsed.https {
            let tls_config = tls_config.expect("checked above");
            let server_name = rustls::pki_types::ServerName::try_from(parsed.host.clone())
                .map_err(|e| format!("invalid TLS server name {}: {e}", parsed.host))?;
            let conn = rustls::ClientConnection::new(Arc::clone(tls_config), server_name)
                .map_err(|e| format!("TLS client setup: {e}"))?;
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            exchange_http(&mut tls, request.as_bytes()).map_err(|e| format!("HTTPS GET {url}: {e}"))
        } else {
            let mut stream = tcp;
            exchange_http(&mut stream, request.as_bytes())
                .map_err(|e| format!("HTTP GET {url}: {e}"))
        }
    }
}

struct ParsedUrl {
    https: bool,
    host: String,
    port: u16,
    host_header: String,
    path: String,
}

fn parse_http_url(url: &str) -> Result<ParsedUrl, String> {
    if url.is_empty() || url.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err("invalid URL characters".to_string());
    }
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| "URL must start with http:// or https://".to_string())?;
    let (https, default_port) = match scheme.to_ascii_lowercase().as_str() {
        "http" => (false, 80u16),
        "https" => (true, 443u16),
        _ => return Err(format!("unsupported URL scheme {scheme:?}")),
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err("URL authority missing or contains userinfo".to_string());
    }
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let (host, remainder) = after_bracket
            .split_once(']')
            .ok_or_else(|| "invalid IPv6 URL host".to_string())?;
        let port = match remainder {
            "" => default_port,
            _ => remainder
                .strip_prefix(':')
                .ok_or_else(|| "invalid URL port".to_string())?
                .parse::<u16>()
                .map_err(|_| "invalid URL port".to_string())?,
        };
        (host.to_string(), port)
    } else if let Some((host, port_str)) = authority.rsplit_once(':') {
        let port = port_str
            .parse::<u16>()
            .map_err(|_| "invalid URL port".to_string())?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };
    if host.is_empty() || port == 0 {
        return Err("invalid URL host or port".to_string());
    }
    let host_header = if port == default_port {
        if host.contains(':') {
            format!("[{host}]")
        } else {
            host.clone()
        }
    } else if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    Ok(ParsedUrl {
        https,
        host,
        port,
        host_header,
        path,
    })
}

fn exchange_http<S: Read + Write>(stream: &mut S, request: &[u8]) -> Result<HttpResponse, String> {
    stream
        .write_all(request)
        .map_err(|e| format!("write: {e}"))?;
    stream.flush().map_err(|e| format!("flush: {e}"))?;
    read_http_response(stream)
}

fn read_line_crlf(reader: &mut impl Read, max: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut prev = 0u8;
    loop {
        let mut byte = [0u8; 1];
        reader
            .read_exact(&mut byte)
            .map_err(|e| format!("read: {e}"))?;
        out.push(byte[0]);
        if out.len() > max {
            return Err("HTTP line too long".to_string());
        }
        if prev == b'\r' && byte[0] == b'\n' {
            out.truncate(out.len() - 2);
            return Ok(out);
        }
        prev = byte[0];
    }
}

fn read_http_response(reader: &mut impl Read) -> Result<HttpResponse, String> {
    let mut head = Vec::new();
    let mut prev3 = [0u8; 3];
    loop {
        let mut byte = [0u8; 1];
        reader
            .read_exact(&mut byte)
            .map_err(|e| format!("read headers: {e}"))?;
        head.push(byte[0]);
        if head.len() > MAX_HEADER_BYTES {
            return Err("HTTP headers too large".to_string());
        }
        let len = head.len();
        if len >= 4 {
            prev3[0] = head[len - 4];
            prev3[1] = head[len - 3];
            prev3[2] = head[len - 2];
            if prev3 == [b'\r', b'\n', b'\r'] && byte[0] == b'\n' {
                head.truncate(len - 4);
                break;
            }
        }
    }
    let head_text = std::str::from_utf8(&head).map_err(|_| "HTTP headers not UTF-8".to_string())?;
    let mut lines = head_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "empty HTTP response".to_string())?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    if !version.starts_with("HTTP/1.") {
        return Err(format!("unexpected HTTP status line {status_line:?}"));
    }
    let status = parts
        .next()
        .ok_or_else(|| "missing HTTP status code".to_string())?
        .parse::<u16>()
        .map_err(|_| "invalid HTTP status code".to_string())?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| "malformed HTTP response header".to_string())?;
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
    }

    let body = if status == 204 || status == 304 {
        Vec::new()
    } else if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        let mut body = Vec::new();
        loop {
            let line = read_line_crlf(reader, 1024)?;
            let line_text =
                std::str::from_utf8(&line).map_err(|_| "invalid chunk size".to_string())?;
            let size_text = line_text.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size_text, 16)
                .map_err(|_| "invalid chunk size".to_string())?;
            if size == 0 {
                // Consume optional trailers until the blank line.
                loop {
                    let trailer = read_line_crlf(reader, MAX_HEADER_BYTES)?;
                    if trailer.is_empty() {
                        break;
                    }
                }
                break;
            }
            if body.len() + size > MAX_BODY_BYTES {
                return Err("HTTP body too large".to_string());
            }
            let start = body.len();
            body.resize(start + size, 0);
            reader
                .read_exact(&mut body[start..])
                .map_err(|e| format!("read body: {e}"))?;
            let mut crlf = [0u8; 2];
            reader
                .read_exact(&mut crlf)
                .map_err(|e| format!("read chunk terminator: {e}"))?;
            if crlf != *b"\r\n" {
                return Err("malformed chunk terminator".to_string());
            }
        }
        body
    } else if let Some(len) = headers.get("content-length") {
        let len = len
            .parse::<usize>()
            .map_err(|_| "invalid Content-Length".to_string())?;
        if len > MAX_BODY_BYTES {
            return Err("HTTP body too large".to_string());
        }
        let mut body = vec![0u8; len];
        reader
            .read_exact(&mut body)
            .map_err(|e| format!("read body: {e}"))?;
        body
    } else {
        let mut body = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            let n = reader
                .read(&mut chunk)
                .map_err(|e| format!("read body: {e}"))?;
            if n == 0 {
                break;
            }
            if body.len() + n > MAX_BODY_BYTES {
                return Err("HTTP body too large".to_string());
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

/// OIDC discovery/JWKS client configuration.
#[derive(Clone)]
pub struct OidcConfig {
    /// OIDC discovery document URL (`/.well-known/openid-configuration`).
    pub discovery_url: Option<String>,
    /// Direct JWKS URL; used when `discovery_url` is not set (or overrides discovered `jwks_uri`).
    pub jwks_url: Option<String>,
    /// Expected issuer; checked against the discovery `issuer` and JWT `iss` claim.
    pub issuer: Option<String>,
    /// Cache TTL cap/fallback in seconds.
    pub cache_ttl_secs: u64,
    /// Minimum seconds between unknown-`kid` forced refreshes.
    pub min_refresh_interval_secs: u64,
    /// Default transport timeout for connect/read/write.
    pub timeout: Duration,
    /// rustls client config for HTTPS (trusted roots and optional custom verifier hook).
    pub tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Injectable transport; when `None` the blocking std transport is used.
    pub transport: Option<Arc<dyn OidcHttpTransport>>,
}

impl Default for OidcConfig {
    fn default() -> Self {
        Self {
            discovery_url: None,
            jwks_url: None,
            issuer: None,
            cache_ttl_secs: 300,
            min_refresh_interval_secs: 5,
            timeout: Duration::from_secs(5),
            tls_config: None,
            transport: None,
        }
    }
}

impl std::fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcConfig")
            .field("discovery_url", &self.discovery_url)
            .field("jwks_url", &self.jwks_url)
            .field("issuer", &self.issuer)
            .field("cache_ttl_secs", &self.cache_ttl_secs)
            .field("min_refresh_interval_secs", &self.min_refresh_interval_secs)
            .field("timeout", &self.timeout)
            .field("tls_configured", &self.tls_config.is_some())
            .field("custom_transport", &self.transport.is_some())
            .finish()
    }
}

impl OidcConfig {
    /// Configures discovery from an OIDC discovery document URL.
    pub fn discovery(url: impl Into<String>) -> Self {
        Self {
            discovery_url: Some(url.into()),
            ..Self::default()
        }
    }

    /// Configures JWKS fetching directly from a JWKS URL (no discovery document).
    pub fn jwks(url: impl Into<String>) -> Self {
        Self {
            jwks_url: Some(url.into()),
            ..Self::default()
        }
    }

    pub fn with_discovery_url(mut self, url: impl Into<String>) -> Self {
        self.discovery_url = Some(url.into());
        self
    }

    pub fn with_jwks_url(mut self, url: impl Into<String>) -> Self {
        self.jwks_url = Some(url.into());
        self
    }

    pub fn with_issuer(mut self, issuer: impl Into<String>) -> Self {
        self.issuer = Some(issuer.into());
        self
    }

    pub fn with_cache_ttl_secs(mut self, ttl_secs: u64) -> Self {
        self.cache_ttl_secs = ttl_secs;
        self
    }

    pub fn with_min_refresh_interval_secs(mut self, secs: u64) -> Self {
        self.min_refresh_interval_secs = secs;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_tls_config(mut self, tls_config: Arc<rustls::ClientConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Trusts PEM CA certificate(s) for HTTPS OIDC/JWKS endpoints.
    pub fn with_tls_ca_pem(mut self, root_cert_pem: &[u8]) -> Result<Self, JwtError> {
        let config = crate::auth::load_client_tls_config(root_cert_pem)
            .map_err(|e| JwtError::Oidc(format!("invalid OIDC TLS CA config: {e}")))?;
        self.tls_config = Some(config);
        Ok(self)
    }

    pub fn with_transport(mut self, transport: Arc<dyn OidcHttpTransport>) -> Self {
        self.transport = Some(transport);
        self
    }
}

/// Shared cache runtime attached to `JwtConfig`.
#[derive(Clone)]
pub struct OidcRuntime {
    config: Arc<OidcConfig>,
    state: Arc<Mutex<CacheState>>,
}

impl std::fmt::Debug for OidcRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcRuntime")
            .field("config", &self.config)
            .finish()
    }
}

#[derive(Default)]
struct CacheState {
    discovery: Option<CachedDiscovery>,
    jwks: Option<CachedJwks>,
    last_refresh_attempt: Option<u64>,
}

#[derive(Clone)]
struct DiscoveryDoc {
    jwks_uri: String,
    next_update: Option<u64>,
}

#[derive(Clone)]
struct CachedDiscovery {
    url: String,
    doc: DiscoveryDoc,
    etag: Option<String>,
    expires_at: u64,
    next_update: Option<u64>,
}

#[derive(Clone)]
struct CachedJwks {
    url: String,
    keys: JwkKeys,
    etag: Option<String>,
    expires_at: u64,
    next_update: Option<u64>,
}

impl OidcRuntime {
    pub fn new(config: OidcConfig) -> Self {
        Self {
            config: Arc::new(config),
            state: Arc::new(Mutex::new(CacheState::default())),
        }
    }

    pub fn config(&self) -> &OidcConfig {
        &self.config
    }

    pub(crate) fn debug_summary(&self) -> String {
        format!(
            "discovery={:?} jwks={:?} issuer={:?}",
            self.config.discovery_url, self.config.jwks_url, self.config.issuer
        )
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, CacheState>, JwtError> {
        self.state
            .lock()
            .map_err(|_| JwtError::Oidc("OIDC cache lock poisoned".to_string()))
    }

    fn transport(&self) -> Arc<dyn OidcHttpTransport> {
        match &self.config.transport {
            Some(transport) => Arc::clone(transport),
            None => Arc::new(StdOidcHttpTransport::new(
                self.config.timeout,
                self.config.tls_config.clone(),
            )),
        }
    }

    fn http_get(&self, url: &str, headers: &[(String, String)]) -> Result<HttpResponse, JwtError> {
        self.transport()
            .get(url, headers)
            .map_err(|err| JwtError::Oidc(format!("request {url} failed: {err}")))
    }

    fn target_jwks_url(&self, state: &CacheState) -> Option<String> {
        if let Some(url) = &self.config.jwks_url {
            return Some(url.clone());
        }
        state
            .discovery
            .as_ref()
            .map(|cached| cached.doc.jwks_uri.clone())
    }

    fn cached_jwks_fresh(&self, state: &CacheState, now: u64) -> bool {
        let Some(cached) = &state.jwks else {
            return false;
        };
        if self.target_jwks_url(state).as_deref() != Some(cached.url.as_str()) {
            return false;
        }
        now < cached.expires_at && cached.next_update.map_or(true, |next| now < next)
    }

    /// Returns the cached key set, fetching/refreshing when missing or expired.
    /// The boolean is `true` when a network refresh occurred during this call.
    pub(crate) fn fresh_keys(&self, now: u64) -> Result<(JwkKeys, bool), JwtError> {
        let mut state = self.lock()?;
        if self.cached_jwks_fresh(&state, now) {
            return Ok((state.jwks.as_ref().unwrap().keys.clone(), false));
        }
        let keys = self.refresh_locked(&mut state, now)?;
        Ok((keys, true))
    }

    /// Attempts a forced refresh (unknown `kid` / rotation), rate-limited by
    /// `min_refresh_interval_secs`. Returns `Ok(None)` when rate-limited.
    pub(crate) fn refresh_keys(&self, now: u64) -> Result<Option<JwkKeys>, JwtError> {
        let mut state = self.lock()?;
        if let Some(last) = state.last_refresh_attempt {
            if now < last.saturating_add(self.config.min_refresh_interval_secs) {
                return Ok(None);
            }
        }
        let keys = self.refresh_locked(&mut state, now)?;
        Ok(Some(keys))
    }

    fn refresh_locked(&self, state: &mut CacheState, now: u64) -> Result<JwkKeys, JwtError> {
        state.last_refresh_attempt = Some(now);
        let discovery = match &self.config.discovery_url {
            Some(url) => Some(self.ensure_discovery(state, url, now)?),
            None => None,
        };
        let jwks_url = match (&self.config.jwks_url, &discovery) {
            (Some(url), _) => url.clone(),
            (None, Some(doc)) => doc.jwks_uri.clone(),
            (None, None) => {
                return Err(JwtError::Oidc(
                    "no OIDC discovery_url or jwks_url configured".to_string(),
                ))
            }
        };
        let keys = self.fetch_jwks(state, &jwks_url, now)?;
        Ok(keys)
    }

    fn ensure_discovery(
        &self,
        state: &mut CacheState,
        url: &str,
        now: u64,
    ) -> Result<DiscoveryDoc, JwtError> {
        if let Some(cached) = &state.discovery {
            if cached.url == url
                && now < cached.expires_at
                && cached.next_update.map_or(true, |next| now < next)
            {
                return Ok(cached.doc.clone());
            }
        }
        let mut headers = Vec::new();
        if let Some(cached) = &state.discovery {
            if cached.url == url {
                if let Some(etag) = &cached.etag {
                    headers.push(("If-None-Match".to_string(), etag.clone()));
                }
            }
        }
        let response = self.http_get(url, &headers)?;
        if response.status == 304 {
            let Some(cached) = state.discovery.as_mut().filter(|c| c.url == url) else {
                return Err(JwtError::Oidc(format!(
                    "discovery {url} returned 304 without a cached document"
                )));
            };
            let ttl = response_ttl(&response.headers, self.config.cache_ttl_secs);
            cached.expires_at = now.saturating_add(ttl);
            cached.next_update = next_update_from_response(&response.headers);
            if let Some(etag) = response.headers.get("etag") {
                cached.etag = Some(etag.clone());
            }
            return Ok(cached.doc.clone());
        }
        if response.status != 200 {
            return Err(JwtError::Oidc(format!(
                "discovery endpoint {url} returned HTTP {}",
                response.status
            )));
        }
        let body = std::str::from_utf8(&response.body)
            .map_err(|_| JwtError::Oidc("discovery response is not UTF-8".to_string()))?;
        let value = crate::jwt::parse_json(body)
            .map_err(|e| JwtError::Oidc(format!("invalid discovery JSON from {url}: {e}")))?;
        let doc = parse_discovery_document(&value, self.config.issuer.as_deref())?;
        let ttl = response_ttl(&response.headers, self.config.cache_ttl_secs);
        let next_update = doc
            .next_update
            .or_else(|| next_update_from_response(&response.headers));
        state.discovery = Some(CachedDiscovery {
            url: url.to_string(),
            doc: doc.clone(),
            etag: response.headers.get("etag").cloned(),
            expires_at: now.saturating_add(ttl),
            next_update,
        });
        Ok(doc)
    }

    fn fetch_jwks(&self, state: &mut CacheState, url: &str, now: u64) -> Result<JwkKeys, JwtError> {
        let mut headers = Vec::new();
        if let Some(cached) = &state.jwks {
            if cached.url == url {
                if let Some(etag) = &cached.etag {
                    headers.push(("If-None-Match".to_string(), etag.clone()));
                }
            }
        }
        let response = self.http_get(url, &headers)?;
        if response.status == 304 {
            let Some(cached) = state.jwks.as_mut().filter(|c| c.url == url) else {
                return Err(JwtError::Oidc(format!(
                    "JWKS endpoint {url} returned 304 without cached keys"
                )));
            };
            let ttl = response_ttl(&response.headers, self.config.cache_ttl_secs);
            cached.expires_at = now.saturating_add(ttl);
            cached.next_update = next_update_from_response(&response.headers);
            if let Some(etag) = response.headers.get("etag") {
                cached.etag = Some(etag.clone());
            }
            return Ok(cached.keys.clone());
        }
        if response.status != 200 {
            return Err(JwtError::Oidc(format!(
                "JWKS endpoint {url} returned HTTP {}",
                response.status
            )));
        }
        let body = std::str::from_utf8(&response.body)
            .map_err(|_| JwtError::Oidc("JWKS response is not UTF-8".to_string()))?;
        let keys = parse_jwks(body)
            .map_err(|e| JwtError::Oidc(format!("invalid JWKS from {url}: {e}")))?;
        if keys.is_empty() {
            return Err(JwtError::Oidc(format!(
                "JWKS from {url} contained no usable keys"
            )));
        }
        let doc_next_update = jwks_next_update(body)?;
        let ttl = response_ttl(&response.headers, self.config.cache_ttl_secs);
        let next_update = doc_next_update.or_else(|| next_update_from_response(&response.headers));
        state.jwks = Some(CachedJwks {
            url: url.to_string(),
            keys: keys.clone(),
            etag: response.headers.get("etag").cloned(),
            expires_at: now.saturating_add(ttl),
            next_update,
        });
        Ok(keys)
    }
}

fn parse_discovery_document(
    value: &crate::jwt::JsonValue,
    expected_issuer: Option<&str>,
) -> Result<DiscoveryDoc, JwtError> {
    let Some(root) = value.as_object() else {
        return Err(JwtError::Oidc(
            "discovery document must be a JSON object".to_string(),
        ));
    };
    let issuer = root
        .get("issuer")
        .and_then(crate::jwt::JsonValue::as_str)
        .filter(|issuer| !issuer.is_empty())
        .ok_or_else(|| JwtError::Oidc("discovery document missing issuer".to_string()))?
        .to_string();
    if let Some(expected) = expected_issuer {
        if issuer != expected {
            return Err(JwtError::Oidc(format!(
                "discovery issuer {issuer:?} does not match configured issuer {expected:?}"
            )));
        }
    }
    let jwks_uri = root
        .get("jwks_uri")
        .and_then(crate::jwt::JsonValue::as_str)
        .filter(|uri| !uri.is_empty())
        .ok_or_else(|| JwtError::Oidc("discovery document missing jwks_uri".to_string()))?
        .to_string();
    if !(jwks_uri.starts_with("http://") || jwks_uri.starts_with("https://")) {
        return Err(JwtError::Oidc(format!(
            "discovery jwks_uri must be http(s): {jwks_uri:?}"
        )));
    }
    let next_update =
        parse_json_u64(root.get("next_update"), "next_update").map_err(JwtError::Oidc)?;
    Ok(DiscoveryDoc {
        jwks_uri,
        next_update,
    })
}

fn jwks_next_update(body: &str) -> Result<Option<u64>, JwtError> {
    let value = crate::jwt::parse_json(body)
        .map_err(|e| JwtError::Oidc(format!("invalid JWKS JSON: {e}")))?;
    let root = value
        .as_object()
        .ok_or_else(|| JwtError::Oidc("JWKS root must be an object".to_string()))?;
    parse_json_u64(root.get("next_update"), "next_update").map_err(JwtError::Oidc)
}

fn parse_json_u64(
    value: Option<&crate::jwt::JsonValue>,
    name: &str,
) -> Result<Option<u64>, String> {
    match value {
        None => Ok(None),
        Some(crate::jwt::JsonValue::Number(raw)) => raw
            .parse::<u64>()
            .map(Some)
            .map_err(|_| format!("{name} must be a non-negative integer")),
        Some(_) => Err(format!("{name} must be a non-negative integer")),
    }
}

fn response_ttl(headers: &BTreeMap<String, String>, default_ttl: u64) -> u64 {
    let header_ttl = headers.get("cache-control").and_then(|value| {
        value
            .split(',')
            .filter_map(|part| part.trim().strip_prefix("max-age="))
            .find_map(|raw| raw.trim().parse::<u64>().ok())
    });
    match header_ttl {
        Some(ttl) => ttl.min(default_ttl),
        None => default_ttl,
    }
}

fn next_update_from_response(headers: &BTreeMap<String, String>) -> Option<u64> {
    headers
        .get("x-next-update")
        .and_then(|value| value.trim().parse::<u64>().ok())
}
