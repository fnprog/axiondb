//! OIDC discovery / JWKS fetching over std HTTP(S) with deterministic caching.
//!
//! No async runtime is used: the default transport is a blocking HTTP/1.1 client over
//! `std::net::TcpStream` (plain HTTP) or `rustls` (HTTPS, requires a configured client
//! `ClientConfig` with trusted CA(s)), with `http://`/`https://` proxy and basic proxy-auth
//! support. Tests can inject an `OidcHttpTransport`.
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
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;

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
///
/// Supports bounded HTTP redirects (301/302/303/307/308), rejects HTTPS->HTTP
/// downgrades, strips `Authorization`/`Cookie`/`Proxy-Authorization` across
/// authority changes and conditional headers when the URL changes, and supports
/// `http://` and `https://` proxies for `http://` (absolute-form) and `https://`
/// (CONNECT) with optional `user:password@` proxy basic authentication.
#[derive(Clone, Debug)]
pub struct StdOidcHttpTransport {
    pub timeout: Duration,
    pub tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Explicit proxy URL override; `None` uses `HTTP_PROXY`/`http_proxy` from the env.
    pub http_proxy: Option<String>,
    /// Explicit proxy URL override; `None` uses `HTTPS_PROXY`/`https_proxy` from the env.
    pub https_proxy: Option<String>,
    /// Maximum redirect hops followed (default 5).
    pub max_redirects: usize,
    /// When true (default), read proxy settings from the environment for unset fields.
    pub use_env_proxy: bool,
}

impl StdOidcHttpTransport {
    pub fn new(timeout: Duration, tls_config: Option<Arc<rustls::ClientConfig>>) -> Self {
        Self {
            timeout,
            tls_config,
            http_proxy: None,
            https_proxy: None,
            max_redirects: 5,
            use_env_proxy: true,
        }
    }

    /// Sets explicit proxy URLs (empty string disables that proxy).
    pub fn with_proxy(mut self, http_proxy: Option<String>, https_proxy: Option<String>) -> Self {
        self.http_proxy = http_proxy;
        self.https_proxy = https_proxy;
        self
    }

    pub fn with_max_redirects(mut self, max_redirects: usize) -> Self {
        self.max_redirects = max_redirects;
        self
    }

    pub fn with_env_proxy(mut self, enabled: bool) -> Self {
        self.use_env_proxy = enabled;
        self
    }

    fn proxy_for(&self, https: bool, host: &str, port: u16) -> Option<String> {
        let explicit = if https {
            &self.https_proxy
        } else {
            &self.http_proxy
        };
        if let Some(value) = explicit {
            return normalize_proxy(value);
        }
        if !self.use_env_proxy || no_proxy_matches(host, port) {
            return None;
        }
        let raw = if https {
            std::env::var_os("HTTPS_PROXY")
                .or_else(|| std::env::var_os("https_proxy"))
        } else {
            std::env::var_os("HTTP_PROXY")
                .or_else(|| std::env::var_os("http_proxy"))
        }?;
        normalize_proxy(&raw.to_string_lossy())
    }
}

fn normalize_proxy(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains("://") {
        Some(trimmed.to_string())
    } else {
        Some(format!("http://{trimmed}"))
    }
}

fn no_proxy_matches(host: &str, port: u16) -> bool {
    let Some(raw) = std::env::var_os("NO_PROXY").or_else(|| std::env::var_os("no_proxy")) else {
        return false;
    };
    let host_lower = host.trim_matches(['[', ']']).to_ascii_lowercase();
    for entry in raw.to_string_lossy().split(',') {
        let entry = entry.trim().to_ascii_lowercase();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return true;
        }
        let (entry_host, entry_port) = if let Some(rest) = entry.strip_prefix('[') {
            match rest.split_once(']') {
                Some((h, tail)) => (
                    h.to_string(),
                    tail.strip_prefix(':')
                        .and_then(|p| p.parse::<u16>().ok()),
                ),
                None => (entry.clone(), None),
            }
        } else if entry.matches(':').count() == 1 {
            let (h, p) = entry.split_once(':').unwrap();
            match p.parse::<u16>() {
                Ok(port) => (h.to_string(), Some(port)),
                Err(_) => (entry.clone(), None),
            }
        } else {
            (entry.clone(), None)
        };
        if let Some(expected_port) = entry_port {
            if expected_port != port {
                continue;
            }
        }
        let entry_host = entry_host.trim_start_matches('.');
        if host_lower == entry_host || host_lower.ends_with(&format!(".{entry_host}")) {
            return true;
        }
    }
    false
}

fn validate_request_headers(headers: &[(String, String)]) -> Result<(), String> {
    for (name, value) in headers {
        if name.is_empty()
            || value.contains(['\r', '\n'])
            || name.contains(['\r', '\n', ':'])
            || name.chars().any(|c| !c.is_ascii_graphic())
        {
            return Err("invalid HTTP request header".to_string());
        }
    }
    Ok(())
}

fn header_is(name: &str, expected: &str) -> bool {
    name.eq_ignore_ascii_case(expected)
}

fn filter_redirect_headers(
    headers: &[(String, String)],
    same_url: bool,
    same_authority: bool,
) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| {
            let name = name.as_str();
            let credential = header_is(name, "authorization")
                || header_is(name, "cookie")
                || header_is(name, "proxy-authorization");
            let conditional =
                header_is(name, "if-none-match") || header_is(name, "if-modified-since");
            (same_authority || !credential) && (same_url || !conditional)
        })
        .cloned()
        .collect()
}

impl OidcHttpTransport for StdOidcHttpTransport {
    fn get(&self, url: &str, headers: &[(String, String)]) -> Result<HttpResponse, String> {
        validate_request_headers(headers)?;
        let mut current_url = url.to_string();
        let mut current_headers = headers.to_vec();
        let mut hops = 0usize;
        loop {
            let parsed = parse_http_url(&current_url)?;
            let response = self.request_once(&current_url, &parsed, &current_headers)?;
            if !matches!(response.status, 301 | 302 | 303 | 307 | 308) {
                return Ok(response);
            }
            let location = response
                .headers
                .get("location")
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    format!(
                        "HTTP {} redirect from {current_url} missing Location header",
                        response.status
                    )
                })?;
            let next_url = resolve_redirect_url(&parsed, location)?;
            let next_parsed = parse_http_url(&next_url)?;
            if parsed.https && !next_parsed.https {
                return Err(format!(
                    "refusing HTTPS to HTTP redirect downgrade from {current_url} to {next_url}"
                ));
            }
            hops += 1;
            if hops > self.max_redirects {
                return Err(format!(
                    "too many HTTP redirects (max {}) fetching {url}",
                    self.max_redirects
                ));
            }
            let same_url = next_url == current_url;
            let same_authority = parsed.https == next_parsed.https
                && parsed.port == next_parsed.port
                && parsed.host.eq_ignore_ascii_case(&next_parsed.host);
            current_headers = filter_redirect_headers(&current_headers, same_url, same_authority);
            current_url = next_url;
        }
    }
}

enum HttpStream {
    Plain(TcpStream),
    Tls(rustls::StreamOwned<rustls::ClientConnection, TcpStream>),
    TlsOverTls(
        rustls::StreamOwned<rustls::ClientConnection, rustls::StreamOwned<rustls::ClientConnection, TcpStream>>,
    ),
}

impl Read for HttpStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
            Self::TlsOverTls(s) => s.read(buf),
        }
    }
}

impl Write for HttpStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
            Self::TlsOverTls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
            Self::TlsOverTls(s) => s.flush(),
        }
    }
}

fn tls_wrap<S: Read + Write>(
    stream: S,
    config: &Arc<rustls::ClientConfig>,
    host: &str,
) -> Result<rustls::StreamOwned<rustls::ClientConnection, S>, String> {
    let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| format!("invalid TLS server name {host}: {e}"))?;
    let conn = rustls::ClientConnection::new(Arc::clone(config), server_name)
        .map_err(|e| format!("TLS client setup: {e}"))?;
    Ok(rustls::StreamOwned::new(conn, stream))
}

impl StdOidcHttpTransport {
    fn request_once(
        &self,
        url: &str,
        parsed: &ParsedUrl,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        if parsed.https && self.tls_config.is_none() {
            return Err(
                "HTTPS OIDC URL requires a rustls ClientConfig with trusted CA(s)".to_string(),
            );
        }
        let proxy = self.proxy_for(parsed.https, &parsed.host, parsed.port);
        let (mut stream, target_request_path, through_proxy, proxy_auth) = if let Some(proxy_url) =
            proxy
        {
            let (proxy, proxy_auth) = parse_proxy_url(&proxy_url)
                .map_err(|e| format!("invalid proxy URL {proxy_url:?}: {e}"))?;
            let tcp = connect_tcp(&proxy.host, proxy.port, self.timeout)
                .map_err(|e| format!("connect proxy {}:{}: {e}", proxy.host, proxy.port))?;
            let mut proxy_stream = if proxy.https {
                let config = self.tls_config.as_ref().ok_or_else(|| {
                    "HTTPS proxy requires a rustls ClientConfig with trusted CA(s)".to_string()
                })?;
                HttpStream::Tls(tls_wrap(tcp, config, &proxy.host)?)
            } else {
                HttpStream::Plain(tcp)
            };
            if parsed.https {
                let authority = parsed.connect_authority();
                let mut connect = format!(
                    "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Connection: Keep-Alive\r\n"
                );
                if let Some(auth) = &proxy_auth {
                    connect.push_str("Proxy-Authorization: ");
                    connect.push_str(auth);
                    connect.push_str("\r\n");
                }
                connect.push_str("\r\n");
                proxy_stream
                    .write_all(connect.as_bytes())
                    .map_err(|e| format!("proxy CONNECT write: {e}"))?;
                proxy_stream
                    .flush()
                    .map_err(|e| format!("proxy CONNECT flush: {e}"))?;
                let (status, _) = read_response_head(&mut proxy_stream)
                    .map_err(|e| format!("proxy CONNECT response: {e}"))?;
                if !(200..=299).contains(&status) {
                    return Err(format!("proxy CONNECT to {authority} failed with HTTP {status}"));
                }
                let config = self.tls_config.as_ref().ok_or_else(|| {
                    "HTTPS OIDC URL requires a rustls ClientConfig with trusted CA(s)".to_string()
                })?;
                let target_stream = match proxy_stream {
                    HttpStream::Plain(inner) => {
                        HttpStream::Tls(tls_wrap(inner, config, &parsed.host)?)
                    }
                    HttpStream::Tls(inner) => {
                        HttpStream::TlsOverTls(tls_wrap(inner, config, &parsed.host)?)
                    }
                    HttpStream::TlsOverTls(_) => {
                        return Err("unexpected nested proxy TLS stream".to_string())
                    }
                };
                (target_stream, parsed.path.clone(), false, None)
            } else {
                (proxy_stream, url.to_string(), true, proxy_auth)
            }
        } else {
            let tcp = connect_tcp(&parsed.host, parsed.port, self.timeout)
                .map_err(|e| format!("connect {}:{}: {e}", parsed.host, parsed.port))?;
            let stream = if parsed.https {
                let config = self.tls_config.as_ref().ok_or_else(|| {
                    "HTTPS OIDC URL requires a rustls ClientConfig with trusted CA(s)".to_string()
                })?;
                HttpStream::Tls(tls_wrap(tcp, config, &parsed.host)?)
            } else {
                HttpStream::Plain(tcp)
            };
            (stream, parsed.path.clone(), false, None)
        };

        let mut request = String::new();
        request.push_str(&format!(
            "GET {target_request_path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nAccept-Encoding: identity\r\nUser-Agent: axion-pgwire-oidc/1\r\nConnection: close\r\n",
            parsed.host_header
        ));
        if through_proxy {
            request.push_str("Proxy-Connection: close\r\n");
        }
        if let Some(auth) = &proxy_auth {
            request.push_str("Proxy-Authorization: ");
            request.push_str(auth);
            request.push_str("\r\n");
        }
        for (name, value) in headers {
            request.push_str(name);
            request.push_str(": ");
            request.push_str(value);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");

        let result = exchange_http(&mut stream, request.as_bytes());
        if parsed.https {
            result.map_err(|e| format!("HTTPS GET {url}: {e}"))
        } else {
            result.map_err(|e| format!("HTTP GET {url}: {e}"))
        }
    }
}

fn connect_tcp(host: &str, port: u16, timeout: Duration) -> Result<TcpStream, String> {
    let addrs = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {host}: {e}"))?;
    let mut last_err = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => {
                let _ = stream.set_read_timeout(Some(timeout));
                let _ = stream.set_write_timeout(Some(timeout));
                return Ok(stream);
            }
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err
        .map(|e| e.to_string())
        .unwrap_or_else(|| "no addresses".to_string()))
}

struct ParsedUrl {
    https: bool,
    host: String,
    port: u16,
    host_header: String,
    path: String,
}

impl ParsedUrl {
    fn connect_authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn resolve_redirect_url(base: &ParsedUrl, location: &str) -> Result<String, String> {
    let location = location.trim();
    if location.is_empty() {
        return Err("empty redirect Location".to_string());
    }
    let lower = location.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Ok(location.to_string());
    }
    if location.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err("invalid URL characters in redirect Location".to_string());
    }
    let scheme = if base.https { "https" } else { "http" };
    if let Some(rest) = location.strip_prefix("//") {
        return Ok(format!("{scheme}://{rest}"));
    }
    if location.starts_with('/') {
        return Ok(format!("{scheme}://{}{}", base.host_header, location));
    }
    // Relative path (or query-only) against the current path's directory.
    if let Some(query) = location.strip_prefix('?') {
        let path_without_query = base.path.split('?').next().unwrap_or("/");
        return Ok(format!(
            "{scheme}://{}{}?{}",
            base.host_header, path_without_query, query
        ));
    }
    let base_path = base.path.split('?').next().unwrap_or("/");
    let dir_end = base_path.rfind('/').map(|i| i + 1).unwrap_or(1);
    let dir = &base_path[..dir_end];
    Ok(format!("{scheme}://{}{}{}", base.host_header, dir, location))
}

fn parse_http_url(url: &str) -> Result<ParsedUrl, String> {
    parse_http_url_inner(url, false).map(|(parsed, _)| parsed)
}

fn parse_proxy_url(url: &str) -> Result<(ParsedUrl, Option<String>), String> {
    let (parsed, userinfo) = parse_http_url_inner(url, true)?;
    let auth = match userinfo {
        Some(info) => Some(proxy_authorization_header(&info)?),
        None => None,
    };
    Ok((parsed, auth))
}

fn percent_decode_component(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("truncated percent escape in proxy credentials".to_string());
            }
            let hi = (bytes[i + 1] as char)
                .to_digit(16)
                .ok_or_else(|| "invalid percent escape in proxy credentials".to_string())?;
            let lo = (bytes[i + 2] as char)
                .to_digit(16)
                .ok_or_else(|| "invalid percent escape in proxy credentials".to_string())?;
            out.push((hi * 16 + lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "proxy credentials are not valid UTF-8".to_string())
}

fn proxy_authorization_header(userinfo: &str) -> Result<String, String> {
    let (user_raw, pass_raw) = userinfo.split_once(':').unwrap_or((userinfo, ""));
    let user = percent_decode_component(user_raw)?;
    let pass = percent_decode_component(pass_raw)?;
    if user
        .bytes()
        .chain(pass.bytes())
        .any(|b| b < 0x20 || b == 0x7f)
    {
        return Err("proxy credentials contain control characters".to_string());
    }
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
    Ok(format!("Basic {token}"))
}

fn parse_http_url_inner(
    url: &str,
    allow_userinfo: bool,
) -> Result<(ParsedUrl, Option<String>), String> {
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
    let (authority_raw, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, "/".to_string()),
    };
    let (authority, userinfo) = if allow_userinfo {
        match authority_raw.rsplit_once('@') {
            Some((info, authority)) => {
                if info.contains('@') {
                    return Err("URL authority contains multiple userinfo separators".to_string());
                }
                (authority, Some(info.to_string()))
            }
            None => (authority_raw, None),
        }
    } else {
        if authority_raw.contains('@') {
            return Err("URL authority missing or contains userinfo".to_string());
        }
        (authority_raw, None)
    };
    if authority.is_empty() {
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
    let parsed = ParsedUrl {
        https,
        host,
        port,
        host_header,
        path,
    };
    if allow_userinfo {
        Ok((parsed, userinfo))
    } else {
        Ok((parsed, None))
    }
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

fn read_response_head(
    reader: &mut impl Read,
) -> Result<(u16, BTreeMap<String, String>), String> {
    let mut head = Vec::new();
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
        if len >= 4
            && head[len - 4] == b'\r'
            && head[len - 3] == b'\n'
            && head[len - 2] == b'\r'
            && byte[0] == b'\n'
        {
            head.truncate(len - 4);
            break;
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
    Ok((status, headers))
}

fn read_http_response(reader: &mut impl Read) -> Result<HttpResponse, String> {
    let (status, headers) = read_response_head(reader)?;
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
    /// rustls client config for HTTPS (trusted roots and optional client certificate).
    pub tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Explicit `http://` or `https://` proxy URL for `http://` OIDC/JWKS
    /// requests (absolute-form), optionally with `user:password@` auth.
    pub http_proxy: Option<String>,
    /// Explicit `http://` or `https://` proxy URL for `https://` via CONNECT,
    /// optionally with `user:password@` auth.
    pub https_proxy: Option<String>,
    /// Maximum HTTP redirect hops (default 5).
    pub max_redirects: usize,
    /// Optional background refresh interval; `None`/zero disables the worker thread.
    pub background_refresh: Option<Duration>,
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
            http_proxy: None,
            https_proxy: None,
            max_redirects: 5,
            background_refresh: None,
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
            .field("http_proxy", &self.http_proxy)
            .field("https_proxy", &self.https_proxy)
            .field("max_redirects", &self.max_redirects)
            .field("background_refresh", &self.background_refresh)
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

    /// Reads a PEM CA bundle file for HTTPS OIDC/JWKS endpoints.
    pub fn with_tls_ca_file(self, path: impl AsRef<std::path::Path>) -> Result<Self, JwtError> {
        let path = path.as_ref();
        let pem = std::fs::read(path).map_err(|e| {
            JwtError::Oidc(format!("failed to read OIDC TLS CA file {}: {e}", path.display()))
        })?;
        self.with_tls_ca_pem(&pem)
    }

    /// Trusts PEM CA roots and presents a PEM client certificate/key (mTLS).
    pub fn with_tls_ca_pem_and_client_identity(
        mut self,
        root_cert_pem: &[u8],
        client_cert_pem: &[u8],
        client_key_pem: &[u8],
    ) -> Result<Self, JwtError> {
        let config = crate::auth::load_client_tls_config_with_identity(
            root_cert_pem,
            client_cert_pem,
            client_key_pem,
        )
        .map_err(|e| JwtError::Oidc(format!("invalid OIDC TLS client identity config: {e}")))?;
        self.tls_config = Some(config);
        Ok(self)
    }

    /// Loads the system CA bundle (`SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt`).
    /// Explicit `with_tls_config`/`with_tls_ca_*` configuration always wins.
    pub fn with_system_roots(mut self) -> Result<Self, JwtError> {
        if self.tls_config.is_none() {
            let config = crate::auth::load_system_client_tls_config()
                .map_err(|e| JwtError::Oidc(format!("invalid system CA roots: {e}")))?;
            self.tls_config = Some(config);
        }
        Ok(self)
    }

    /// Loads system CA roots and presents a PEM client certificate/key (mTLS).
    /// Explicit TLS configuration always wins.
    pub fn with_system_roots_and_client_identity(
        mut self,
        client_cert_pem: &[u8],
        client_key_pem: &[u8],
    ) -> Result<Self, JwtError> {
        if self.tls_config.is_none() {
            let config =
                crate::auth::load_system_client_tls_config_with_identity(Some((
                    client_cert_pem,
                    client_key_pem,
                )))
                .map_err(|e| JwtError::Oidc(format!("invalid system CA roots: {e}")))?;
            self.tls_config = Some(config);
        }
        Ok(self)
    }

    pub fn with_http_proxy(mut self, proxy: impl Into<String>) -> Self {
        self.http_proxy = Some(proxy.into());
        self
    }

    pub fn with_https_proxy(mut self, proxy: impl Into<String>) -> Self {
        self.https_proxy = Some(proxy.into());
        self
    }

    pub fn with_max_redirects(mut self, max_redirects: usize) -> Self {
        self.max_redirects = max_redirects;
        self
    }

    /// Enables a background worker that refreshes discovery/JWKS every `interval`
    /// using wall-clock time. Zero disables it.
    pub fn with_background_refresh(mut self, interval: Duration) -> Self {
        self.background_refresh = Some(interval);
        self
    }

    pub fn with_transport(mut self, transport: Arc<dyn OidcHttpTransport>) -> Self {
        self.transport = Some(transport);
        self
    }

    fn std_transport(&self) -> StdOidcHttpTransport {
        let mut transport = StdOidcHttpTransport::new(self.timeout, self.tls_config.clone());
        // Explicit config wins over HTTP_PROXY/HTTPS_PROXY (including "" to disable).
        if let Some(proxy) = &self.http_proxy {
            transport.http_proxy = Some(proxy.clone());
        }
        if let Some(proxy) = &self.https_proxy {
            transport.https_proxy = Some(proxy.clone());
        }
        transport.max_redirects = self.max_redirects;
        transport
    }
}

/// Shared cache runtime attached to `JwtConfig`.
#[derive(Clone)]
pub struct OidcRuntime {
    config: Arc<OidcConfig>,
    state: Arc<Mutex<CacheState>>,
    refresh_lock: Arc<Mutex<()>>,
    _worker: Option<Arc<RefreshWorker>>,
}

impl std::fmt::Debug for OidcRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcRuntime")
            .field("config", &self.config)
            .finish()
    }
}

struct RefreshWorker {
    shutdown: Arc<(Mutex<bool>, Condvar)>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for RefreshWorker {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.shutdown;
        if let Ok(mut stopped) = lock.lock() {
            *stopped = true;
            cvar.notify_all();
        }
        if let Ok(mut guard) = self.handle.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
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

fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

impl OidcRuntime {
    pub fn new(config: OidcConfig) -> Self {
        let config = Arc::new(config);
        let state = Arc::new(Mutex::new(CacheState::default()));
        let refresh_lock = Arc::new(Mutex::new(()));
        let worker = config
            .background_refresh
            .filter(|interval| !interval.is_zero())
            .and_then(|interval| {
                let shutdown = Arc::new((Mutex::new(false), Condvar::new()));
                let thread_config = Arc::clone(&config);
                let thread_state = Arc::clone(&state);
                let thread_refresh_lock = Arc::clone(&refresh_lock);
                let thread_shutdown = Arc::clone(&shutdown);
                let handle = std::thread::Builder::new()
                    .name("axion-oidc-refresh".to_string())
                    .spawn(move || {
                        let (lock, cvar) = &*thread_shutdown;
                        loop {
                            let guard = match lock.lock() {
                                Ok(guard) => guard,
                                Err(poisoned) => poisoned.into_inner(),
                            };
                            if *guard {
                                break;
                            }
                            let (guard, _) = match cvar.wait_timeout(guard, interval) {
                                Ok(result) => result,
                                Err(poisoned) => poisoned.into_inner(),
                            };
                            if *guard {
                                break;
                            }
                            drop(guard);
                            let now = current_unix_secs();
                            let _ = refresh_once(
                                &thread_config,
                                &thread_state,
                                &thread_refresh_lock,
                                now,
                                false,
                                true,
                                true,
                            );
                        }
                    })
                    .ok()?;
                Some(Arc::new(RefreshWorker {
                    shutdown,
                    handle: Mutex::new(Some(handle)),
                }))
            });
        Self {
            config,
            state,
            refresh_lock,
            _worker: worker,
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

    fn lock_refresh(&self) -> Result<std::sync::MutexGuard<'_, ()>, JwtError> {
        self.refresh_lock
            .lock()
            .map_err(|_| JwtError::Oidc("OIDC refresh lock poisoned".to_string()))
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
        {
            let state = self.lock()?;
            if self.cached_jwks_fresh(&state, now) {
                return Ok((state.jwks.as_ref().unwrap().keys.clone(), false));
            }
        }
        let _refresh_guard = self.lock_refresh()?;
        {
            let state = self.lock()?;
            if self.cached_jwks_fresh(&state, now) {
                return Ok((state.jwks.as_ref().unwrap().keys.clone(), false));
            }
        }
        let keys = refresh_once_locked(
            &self.config,
            &self.state,
            now,
            false,
            false,
            false,
        )?;
        let keys = keys.ok_or_else(|| {
            JwtError::Oidc("OIDC refresh produced no key set".to_string())
        })?;
        Ok((keys, true))
    }

    /// Attempts a forced refresh (unknown `kid` / rotation), rate-limited by
    /// `min_refresh_interval_secs`. Returns `Ok(None)` when rate-limited.
    pub(crate) fn refresh_keys(&self, now: u64) -> Result<Option<JwkKeys>, JwtError> {
        refresh_once(
            &self.config,
            &self.state,
            &self.refresh_lock,
            now,
            true,
            true,
            false,
        )
    }

    /// Unconditionally refreshes discovery/JWKS at the supplied `now` (deterministic
    /// tests and manual refresh hooks). Discovery/JWKS conditional headers are used.
    pub fn refresh_now(&self, now: u64) -> Result<(), JwtError> {
        refresh_once(
            &self.config,
            &self.state,
            &self.refresh_lock,
            now,
            false,
            true,
            true,
        )
        .map(|_| ())
    }
}

/// Performs one refresh serialized by `refresh_lock`. The cache state lock is only
/// held for snapshots/commits, never across HTTP/TLS I/O, so fresh-cache validation
/// is not blocked by background refreshes.
#[allow(clippy::too_many_arguments)]
fn refresh_once(
    config: &OidcConfig,
    state: &Mutex<CacheState>,
    refresh_lock: &Mutex<()>,
    now: u64,
    respect_rate_limit: bool,
    force_jwks: bool,
    force_discovery: bool,
) -> Result<Option<JwkKeys>, JwtError> {
    let _guard = refresh_lock
        .lock()
        .map_err(|_| JwtError::Oidc("OIDC refresh lock poisoned".to_string()))?;
    refresh_once_locked(
        config,
        state,
        now,
        respect_rate_limit,
        force_jwks,
        force_discovery,
    )
}

fn refresh_once_locked(
    config: &OidcConfig,
    state: &Mutex<CacheState>,
    now: u64,
    respect_rate_limit: bool,
    force_jwks: bool,
    force_discovery: bool,
) -> Result<Option<JwkKeys>, JwtError> {
    // JWKS is always fetched here; callers gate whether that is needed via freshness.
    let _ = force_jwks;
    let lock_state = || {
        state
            .lock()
            .map_err(|_| JwtError::Oidc("OIDC cache lock poisoned".to_string()))
    };
    let transport: Arc<dyn OidcHttpTransport> = match &config.transport {
        Some(transport) => Arc::clone(transport),
        None => Arc::new(config.std_transport()),
    };
    let http_get = |url: &str, headers: &[(String, String)]| -> Result<HttpResponse, JwtError> {
        transport
            .get(url, headers)
            .map_err(|err| JwtError::Oidc(format!("request {url} failed: {err}")))
    };

    let (discovery_url, cached_discovery) = {
        let mut state = lock_state()?;
        if respect_rate_limit {
            if let Some(last) = state.last_refresh_attempt {
                if now < last.saturating_add(config.min_refresh_interval_secs) {
                    return Ok(None);
                }
            }
        }
        state.last_refresh_attempt = Some(now);
        (config.discovery_url.clone(), state.discovery.clone())
    };

    let mut discovery_doc: Option<DiscoveryDoc> = None;
    let mut discovery_update: Option<CachedDiscovery> = None;
    if let Some(url) = &discovery_url {
        let cached_same = cached_discovery
            .as_ref()
            .filter(|cached| cached.url == *url);
        let fresh = cached_same.filter(|cached| {
            !force_discovery
                && now < cached.expires_at
                && cached.next_update.map_or(true, |next| now < next)
        });
        if let Some(cached) = fresh {
            discovery_doc = Some(cached.doc.clone());
        } else {
            let mut headers = Vec::new();
            if let Some(cached) = cached_same {
                if let Some(etag) = &cached.etag {
                    headers.push(("If-None-Match".to_string(), etag.clone()));
                }
            }
            let response = http_get(url, &headers)?;
            if response.status == 304 {
                let Some(cached) = cached_same else {
                    return Err(JwtError::Oidc(format!(
                        "discovery {url} returned 304 without a cached document"
                    )));
                };
                let mut updated = cached.clone();
                let ttl = response_ttl(&response.headers, config.cache_ttl_secs);
                updated.expires_at = now.saturating_add(ttl);
                updated.next_update = next_update_from_response(&response.headers);
                if let Some(etag) = response.headers.get("etag") {
                    updated.etag = Some(etag.clone());
                }
                discovery_doc = Some(updated.doc.clone());
                discovery_update = Some(updated);
            } else if response.status != 200 {
                return Err(JwtError::Oidc(format!(
                    "discovery endpoint {url} returned HTTP {}",
                    response.status
                )));
            } else {
                let body = std::str::from_utf8(&response.body)
                    .map_err(|_| JwtError::Oidc("discovery response is not UTF-8".to_string()))?;
                let value = crate::jwt::parse_json(body)
                    .map_err(|e| JwtError::Oidc(format!("invalid discovery JSON from {url}: {e}")))?;
                let doc = parse_discovery_document(&value, config.issuer.as_deref())?;
                let ttl = response_ttl(&response.headers, config.cache_ttl_secs);
                let next_update = doc
                    .next_update
                    .or_else(|| next_update_from_response(&response.headers));
                let cached = CachedDiscovery {
                    url: url.to_string(),
                    doc: doc.clone(),
                    etag: response.headers.get("etag").cloned(),
                    expires_at: now.saturating_add(ttl),
                    next_update,
                };
                discovery_doc = Some(doc);
                discovery_update = Some(cached);
            }
        }
    }
    if let Some(updated) = discovery_update {
        lock_state()?.discovery = Some(updated);
    }

    let jwks_url = match (&config.jwks_url, &discovery_doc) {
        (Some(url), _) => url.clone(),
        (None, Some(doc)) => doc.jwks_uri.clone(),
        (None, None) => {
            return Err(JwtError::Oidc(
                "no OIDC discovery_url or jwks_url configured".to_string(),
            ))
        }
    };
    let cached_jwks = lock_state()?.jwks.clone();
    let cached_same = cached_jwks
        .as_ref()
        .filter(|cached| cached.url == jwks_url);
    let mut headers = Vec::new();
    if let Some(cached) = cached_same {
        if let Some(etag) = &cached.etag {
            headers.push(("If-None-Match".to_string(), etag.clone()));
        }
    }
    let response = http_get(&jwks_url, &headers)?;
    match response.status {
        304 => {
            let Some(cached) = cached_same else {
                return Err(JwtError::Oidc(format!(
                    "JWKS endpoint {jwks_url} returned 304 without cached keys"
                )));
            };
            let mut updated = cached.clone();
            let ttl = response_ttl(&response.headers, config.cache_ttl_secs);
            updated.expires_at = now.saturating_add(ttl);
            updated.next_update = next_update_from_response(&response.headers);
            if let Some(etag) = response.headers.get("etag") {
                updated.etag = Some(etag.clone());
            }
            let keys = updated.keys.clone();
            lock_state()?.jwks = Some(updated);
            Ok(Some(keys))
        }
        200 => {
            let body = std::str::from_utf8(&response.body)
                .map_err(|_| JwtError::Oidc("JWKS response is not UTF-8".to_string()))?;
            let keys = parse_jwks(body)
                .map_err(|e| JwtError::Oidc(format!("invalid JWKS from {jwks_url}: {e}")))?;
            if keys.is_empty() {
                return Err(JwtError::Oidc(format!(
                    "JWKS from {jwks_url} contained no usable keys"
                )));
            }
            let doc_next_update = jwks_next_update(body)?;
            let ttl = response_ttl(&response.headers, config.cache_ttl_secs);
            let next_update =
                doc_next_update.or_else(|| next_update_from_response(&response.headers));
            let cached = CachedJwks {
                url: jwks_url.clone(),
                keys: keys.clone(),
                etag: response.headers.get("etag").cloned(),
                expires_at: now.saturating_add(ttl),
                next_update,
            };
            lock_state()?.jwks = Some(cached);
            Ok(Some(keys))
        }
        status => Err(JwtError::Oidc(format!(
            "JWKS endpoint {jwks_url} returned HTTP {status}"
        ))),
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
