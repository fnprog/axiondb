//! Production configuration and startup for `axion serve`.
//!
//! Config parsing is std-only and fail-closed: strict JSON (unknown keys and wrong
//! types are rejected), security checks run before any listener is bound, and
//! credentials/TLS/key files are validated during preparation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_crypto::{CryptoKey, EncryptedEnv};
use axion_hal::{Environment, OsEnv};
use axion_pgwire::{
    load_tls_config, OidcConfig, PgAuthConfig, PgRole, PgServer, PgServerConfig, JwtConfig,
};
use axion_schema::TableEngine;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeConfig {
    pub addr: String,
    pub data_dir: PathBuf,
    pub maintenance_interval_ms: u64,
    pub admin_addr: Option<String>,
    pub admin_token: Option<String>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub require_tls: Option<bool>,
    pub users: Vec<String>,
    pub user_file: Option<PathBuf>,
    pub jwt_hs256_secret: Option<String>,
    pub jwt_hs256_secret_file: Option<PathBuf>,
    pub jwks_file: Option<PathBuf>,
    pub oidc_discovery_url: Option<String>,
    pub oidc_tls_ca_file: Option<PathBuf>,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub data_key_file: Option<PathBuf>,
    pub data_key_env: Option<String>,
    pub require_auth: bool,
    /// CLI-only escape hatch for non-loopback plaintext binds; never read from JSON.
    pub allow_insecure: bool,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:5432".to_string(),
            data_dir: PathBuf::from("./axion_data"),
            maintenance_interval_ms: 1_000,
            admin_addr: None,
            admin_token: None,
            tls_cert: None,
            tls_key: None,
            require_tls: None,
            users: Vec::new(),
            user_file: None,
            jwt_hs256_secret: None,
            jwt_hs256_secret_file: None,
            jwks_file: None,
            oidc_discovery_url: None,
            oidc_tls_ca_file: None,
            jwt_issuer: None,
            jwt_audience: None,
            data_key_file: None,
            data_key_env: None,
            require_auth: false,
            allow_insecure: false,
        }
    }
}

pub struct PreparedServe {
    pub pg_config: PgServerConfig,
    pub data_key: Option<CryptoKey>,
}

impl std::fmt::Debug for PreparedServe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedServe")
            .field("pg_config", &self.pg_config)
            .field("data_key_configured", &self.data_key.is_some())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Strict std-only JSON parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

const MAX_JSON_DEPTH: usize = 32;

struct JsonParser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> JsonParser<'a> {
    fn parse(input: &'a str) -> Result<JsonValue, String> {
        let mut parser = Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            depth: 0,
        };
        parser.skip_ws();
        let value = parser.parse_value()?;
        parser.skip_ws();
        if parser.pos != parser.bytes.len() {
            return Err(format!("trailing characters at byte {}", parser.pos));
        }
        Ok(value)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let byte = self.peek()?;
        self.pos += 1;
        Some(byte)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn expect_bytes(&mut self, expected: &[u8], what: &str) -> Result<(), String> {
        for &byte in expected {
            if self.bump() != Some(byte) {
                return Err(format!("invalid JSON: expected {what} at byte {}", self.pos));
            }
        }
        Ok(())
    }

    fn parse_value(&mut self) -> Result<JsonValue, String> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err("invalid JSON: nesting too deep".to_string());
        }
        match self.peek() {
            Some(b'n') => {
                self.expect_bytes(b"null", "null")?;
                Ok(JsonValue::Null)
            }
            Some(b't') => {
                self.expect_bytes(b"true", "true")?;
                Ok(JsonValue::Bool(true))
            }
            Some(b'f') => {
                self.expect_bytes(b"false", "false")?;
                Ok(JsonValue::Bool(false))
            }
            Some(b'"') => Ok(JsonValue::String(self.parse_string()?)),
            Some(b'{') => self.parse_object(),
            Some(b'[') => self.parse_array(),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(other) => Err(format!(
                "invalid JSON: unexpected byte 0x{other:02x} at byte {}",
                self.pos
            )),
            None => Err("invalid JSON: unexpected end of input".to_string()),
        }
    }

    fn parse_object(&mut self) -> Result<JsonValue, String> {
        self.depth += 1;
        self.bump(); // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.bump();
            self.depth -= 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(format!(
                    "invalid JSON: expected string key at byte {}",
                    self.pos
                ));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.bump() != Some(b':') {
                return Err(format!("invalid JSON: expected ':' at byte {}", self.pos));
            }
            self.skip_ws();
            let value = self.parse_value()?;
            if map.contains_key(&key) {
                return Err(format!("invalid JSON: duplicate key {key:?}"));
            }
            map.insert(key, value);
            self.skip_ws();
            match self.bump() {
                Some(b',') => continue,
                Some(b'}') => break,
                _ => {
                    return Err(format!(
                        "invalid JSON: expected ',' or '}}' at byte {}",
                        self.pos
                    ))
                }
            }
        }
        self.depth -= 1;
        Ok(JsonValue::Object(map))
    }

    fn parse_array(&mut self) -> Result<JsonValue, String> {
        self.depth += 1;
        self.bump(); // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.bump();
            self.depth -= 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            self.skip_ws();
            items.push(self.parse_value()?);
            self.skip_ws();
            match self.bump() {
                Some(b',') => continue,
                Some(b']') => break,
                _ => {
                    return Err(format!(
                        "invalid JSON: expected ',' or ']' at byte {}",
                        self.pos
                    ))
                }
            }
        }
        self.depth -= 1;
        Ok(JsonValue::Array(items))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.bump() != Some(b'"') {
            return Err(format!("invalid JSON: expected string at byte {}", self.pos));
        }
        let mut out = String::new();
        loop {
            let Some(byte) = self.bump() else {
                return Err("invalid JSON: unterminated string".to_string());
            };
            match byte {
                b'"' => return Ok(out),
                b'\\' => {
                    let escaped = self
                        .bump()
                        .ok_or_else(|| "invalid JSON: unterminated escape".to_string())?;
                    match escaped {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let first = self.parse_hex4()?;
                            let code = if (0xD800..=0xDBFF).contains(&first) {
                                if self.bump() != Some(b'\\') || self.bump() != Some(b'u') {
                                    return Err(
                                        "invalid JSON: high surrogate without low surrogate"
                                            .to_string(),
                                    );
                                }
                                let second = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&second) {
                                    return Err("invalid JSON: invalid low surrogate".to_string());
                                }
                                0x10000
                                    + (((first as u32) - 0xD800) << 10)
                                    + ((second as u32) - 0xDC00)
                            } else if (0xDC00..=0xDFFF).contains(&first) {
                                return Err("invalid JSON: lone low surrogate".to_string());
                            } else {
                                first as u32
                            };
                            let ch = char::from_u32(code)
                                .ok_or_else(|| "invalid JSON: invalid unicode escape".to_string())?;
                            out.push(ch);
                        }
                        other => {
                            return Err(format!(
                                "invalid JSON: unknown escape \\{}",
                                other as char
                            ))
                        }
                    }
                }
                0x00..=0x1F => {
                    return Err(format!(
                        "invalid JSON: unescaped control byte 0x{byte:02x} in string"
                    ))
                }
                0x20..=0x7F => out.push(byte as char),
                _ => {
                    let start = self.pos - 1;
                    let ch = self.input[start..]
                        .chars()
                        .next()
                        .ok_or_else(|| "invalid JSON: invalid UTF-8".to_string())?;
                    out.push(ch);
                    self.pos = start + ch.len_utf8();
                }
            }
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let mut value = 0u16;
        for _ in 0..4 {
            let byte = self
                .bump()
                .ok_or_else(|| "invalid JSON: truncated unicode escape".to_string())?;
            let digit = match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => return Err("invalid JSON: invalid unicode escape".to_string()),
            };
            value = (value << 4) | digit as u16;
        }
        Ok(value)
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.bump();
        }
        match self.peek() {
            Some(b'0') => {
                self.bump();
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(format!(
                        "invalid JSON: leading zero in number at byte {start}"
                    ));
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.bump();
                }
            }
            _ => {
                return Err(format!(
                    "invalid JSON: expected digit at byte {}",
                    self.pos
                ))
            }
        }
        if self.peek() == Some(b'.') {
            self.bump();
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!(
                    "invalid JSON: expected digit after decimal point at byte {}",
                    self.pos
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.bump();
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.bump();
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.bump();
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!(
                    "invalid JSON: expected exponent digits at byte {}",
                    self.pos
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.bump();
            }
        }
        Ok(JsonValue::Number(self.input[start..self.pos].to_string()))
    }
}

fn json_string(value: &JsonValue, key: &str) -> Result<String, String> {
    match value {
        JsonValue::String(text) => Ok(text.clone()),
        _ => Err(format!("config key {key:?} must be a string")),
    }
}

fn json_bool(value: &JsonValue, key: &str) -> Result<bool, String> {
    match value {
        JsonValue::Bool(flag) => Ok(*flag),
        _ => Err(format!("config key {key:?} must be a boolean")),
    }
}

fn json_u64(value: &JsonValue, key: &str) -> Result<u64, String> {
    match value {
        JsonValue::Number(raw)
            if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) =>
        {
            raw.parse::<u64>()
                .map_err(|_| format!("config key {key:?} has an invalid u64 value: {raw}"))
        }
        JsonValue::Number(raw) => {
            Err(format!("config key {key:?} must be an unsigned integer, got {raw}"))
        }
        _ => Err(format!("config key {key:?} must be an unsigned integer")),
    }
}

fn parse_config_json(text: &str) -> Result<ServeConfig, String> {
    let root = JsonParser::parse(text)?;
    let JsonValue::Object(map) = root else {
        return Err("config root must be a JSON object".to_string());
    };
    let mut cfg = ServeConfig::default();
    for (key, value) in map {
        match key.as_str() {
            "addr" => cfg.addr = json_string(&value, &key)?,
            "data_dir" => cfg.data_dir = PathBuf::from(json_string(&value, &key)?),
            "maintenance_interval_ms" => {
                cfg.maintenance_interval_ms = json_u64(&value, &key)?;
            }
            "admin_addr" => cfg.admin_addr = Some(json_string(&value, &key)?),
            "admin_token" => cfg.admin_token = Some(json_string(&value, &key)?),
            "tls_cert" => cfg.tls_cert = Some(PathBuf::from(json_string(&value, &key)?)),
            "tls_key" => cfg.tls_key = Some(PathBuf::from(json_string(&value, &key)?)),
            "require_tls" => cfg.require_tls = Some(json_bool(&value, &key)?),
            "users" => match value {
                JsonValue::Array(items) => {
                    for item in items {
                        cfg.users.push(json_string(&item, "users[]")?);
                    }
                }
                _ => return Err("config key \"users\" must be an array of strings".to_string()),
            },
            "user_file" => cfg.user_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "jwt_hs256_secret" => cfg.jwt_hs256_secret = Some(json_string(&value, &key)?),
            "jwt_hs256_secret_file" => {
                cfg.jwt_hs256_secret_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "jwks_file" => cfg.jwks_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "oidc_discovery_url" => {
                cfg.oidc_discovery_url = Some(json_string(&value, &key)?)
            }
            "oidc_tls_ca_file" => {
                cfg.oidc_tls_ca_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "jwt_issuer" => cfg.jwt_issuer = Some(json_string(&value, &key)?),
            "jwt_audience" => cfg.jwt_audience = Some(json_string(&value, &key)?),
            "data_key_file" => {
                cfg.data_key_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "data_key_env" => cfg.data_key_env = Some(json_string(&value, &key)?),
            "require_auth" => cfg.require_auth = json_bool(&value, &key)?,
            other => return Err(format!("unknown config key: {other}")),
        }
    }
    Ok(cfg)
}

fn require_value(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

pub fn parse_serve_args(args: &[String]) -> Result<ServeConfig, String> {
    let mut config_path: Option<PathBuf> = None;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                let value = require_value(args, &mut i, "--config")?;
                if config_path.replace(PathBuf::from(value)).is_some() {
                    return Err("--config may only be specified once".to_string());
                }
            }
            "-h" | "--help" => {
                crate::print_usage();
                std::process::exit(0);
            }
            _ => {}
        }
        i += 1;
    }

    let mut cfg = match &config_path {
        Some(path) => {
            let text = fs::read_to_string(path)
                .map_err(|e| format!("failed to read config {}: {e}", path.display()))?;
            parse_config_json(&text)
                .map_err(|e| format!("invalid config {}: {e}", path.display()))?
        }
        None => ServeConfig::default(),
    };

    let mut cli_users_seen = false;
    i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                let _ = require_value(args, &mut i, "--config")?;
            }
            "--addr" => cfg.addr = require_value(args, &mut i, "--addr")?,
            "--data-dir" => {
                cfg.data_dir = PathBuf::from(require_value(args, &mut i, "--data-dir")?)
            }
            "--maintenance-interval-ms" => {
                let val = require_value(args, &mut i, "--maintenance-interval-ms")?;
                cfg.maintenance_interval_ms = val.parse::<u64>().map_err(|_| {
                    format!("invalid --maintenance-interval-ms value: {val}")
                })?;
            }
            "--admin-addr" => cfg.admin_addr = Some(require_value(args, &mut i, "--admin-addr")?),
            "--admin-token" => {
                cfg.admin_token = Some(require_value(args, &mut i, "--admin-token")?)
            }
            "--tls-cert" => {
                cfg.tls_cert = Some(PathBuf::from(require_value(args, &mut i, "--tls-cert")?))
            }
            "--tls-key" => {
                cfg.tls_key = Some(PathBuf::from(require_value(args, &mut i, "--tls-key")?))
            }
            "--require-tls" => cfg.require_tls = Some(true),
            "--user" => {
                if !cli_users_seen {
                    cfg.users.clear();
                    cli_users_seen = true;
                }
                cfg.users.push(require_value(args, &mut i, "--user")?);
            }
            "--user-file" => {
                cfg.user_file = Some(PathBuf::from(require_value(args, &mut i, "--user-file")?))
            }
            "--jwt-hs256-secret" => {
                cfg.jwt_hs256_secret =
                    Some(require_value(args, &mut i, "--jwt-hs256-secret")?)
            }
            "--jwt-hs256-secret-file" => {
                cfg.jwt_hs256_secret_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--jwt-hs256-secret-file",
                )?))
            }
            "--jwks-file" => {
                cfg.jwks_file = Some(PathBuf::from(require_value(args, &mut i, "--jwks-file")?))
            }
            "--oidc-discovery-url" => {
                cfg.oidc_discovery_url =
                    Some(require_value(args, &mut i, "--oidc-discovery-url")?)
            }
            "--oidc-tls-ca-file" => {
                cfg.oidc_tls_ca_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--oidc-tls-ca-file",
                )?))
            }
            "--jwt-issuer" => {
                cfg.jwt_issuer = Some(require_value(args, &mut i, "--jwt-issuer")?)
            }
            "--jwt-audience" => {
                cfg.jwt_audience = Some(require_value(args, &mut i, "--jwt-audience")?)
            }
            "--data-key-file" => {
                cfg.data_key_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--data-key-file",
                )?))
            }
            "--data-key-env" => {
                cfg.data_key_env = Some(require_value(args, &mut i, "--data-key-env")?)
            }
            "--require-auth" => cfg.require_auth = true,
            "--allow-insecure" => cfg.allow_insecure = true,
            "-h" | "--help" => {
                crate::print_usage();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    Ok(cfg)
}

// ---------------------------------------------------------------------------
// Validation and configuration building
// ---------------------------------------------------------------------------

fn split_host_port<'a>(spec: &'a str, what: &str) -> Result<(&'a str, u16), String> {
    let (host, port) = if let Some(rest) = spec.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| format!("invalid {what} (unclosed IPv6 bracket): {spec}"))?;
        let port = tail
            .strip_prefix(':')
            .ok_or_else(|| format!("invalid {what} (missing :port): {spec}"))?;
        (host, port)
    } else {
        let (host, port) = spec
            .rsplit_once(':')
            .ok_or_else(|| format!("invalid {what} (expected host:port): {spec}"))?;
        if host.contains(':') {
            return Err(format!(
                "invalid {what} (IPv6 addresses require brackets): {spec}"
            ));
        }
        (host, port)
    };
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("invalid {what} host: {spec}"));
    }
    let port = port
        .parse::<u16>()
        .map_err(|_| format!("invalid {what} port: {spec}"))?;
    Ok((host, port))
}

fn is_loopback_addr(spec: &str, what: &str) -> Result<bool, String> {
    let (host, _port) = split_host_port(spec, what)?;
    if host.eq_ignore_ascii_case("localhost") {
        return Ok(true);
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(ip.is_loopback());
    }
    Ok(false)
}

fn parse_data_key(raw: &str, source: &str) -> Result<CryptoKey, String> {
    if raw.len() != 64 {
        return Err(format!(
            "{source}: data key must be exactly 64 hex characters (got {})",
            raw.len()
        ));
    }
    if !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "{source}: data key contains non-hex characters"
        ));
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("{source}: invalid hex in data key"))?;
    }
    Ok(key)
}

fn parse_user_role(role: &str, context: &str) -> Result<PgRole, String> {
    match role {
        "read_only" => Ok(PgRole::ReadOnly),
        "read_write" => Ok(PgRole::ReadWrite),
        "admin" => Ok(PgRole::Admin),
        other => Err(format!(
            "{context}: invalid role {other:?} (expected read_only, read_write, or admin)"
        )),
    }
}

fn add_user_spec(
    auth: &mut PgAuthConfig,
    seen: &mut BTreeSet<String>,
    spec: &str,
    context: &str,
) -> Result<(), String> {
    let parts: Vec<&str> = spec.split(':').collect();
    if parts.len() != 3 {
        return Err(format!(
            "{context}: user entry must be user:role:password (got {} fields)",
            parts.len()
        ));
    }
    let (user, role, password) = (parts[0], parts[1], parts[2]);
    if user.is_empty()
        || user
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == ':')
    {
        return Err(format!("{context}: invalid or empty username"));
    }
    if password.is_empty() {
        return Err(format!("{context}: empty password for user {user:?}"));
    }
    if password.contains(['\r', '\n']) {
        return Err(format!("{context}: password for user {user:?} contains a newline"));
    }
    let role = parse_user_role(role, context)?;
    if !seen.insert(user.to_string()) {
        return Err(format!("{context}: duplicate user {user:?}"));
    }
    auth.add_user_role(user, password, role);
    Ok(())
}

#[cfg(unix)]
fn check_user_file_permissions(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let meta = fs::metadata(path)
        .map_err(|e| format!("failed to stat user_file {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("user_file {} is not a regular file", path.display()));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(format!(
            "user_file {} has permissions {mode:04o}; refusing group/world accessible credential file (run chmod 600 {})",
            path.display(),
            path.display()
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_user_file_permissions(path: &Path) -> Result<(), String> {
    let meta = fs::metadata(path)
        .map_err(|e| format!("failed to stat user_file {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("user_file {} is not a regular file", path.display()));
    }
    Ok(())
}

fn load_users(cfg: &ServeConfig) -> Result<Option<PgAuthConfig>, String> {
    let mut auth = PgAuthConfig::new();
    let mut seen = BTreeSet::new();
    let mut any = false;
    for (idx, spec) in cfg.users.iter().enumerate() {
        add_user_spec(&mut auth, &mut seen, spec, &format!("users[{idx}]"))?;
        any = true;
    }
    if let Some(path) = &cfg.user_file {
        check_user_file_permissions(path)?;
        let text = fs::read_to_string(path)
            .map_err(|e| format!("failed to read user_file {}: {e}", path.display()))?;
        for (idx, raw) in text.lines().enumerate() {
            let line = raw.trim_end_matches('\r');
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            add_user_spec(
                &mut auth,
                &mut seen,
                trimmed,
                &format!("{}:{}", path.display(), idx + 1),
            )?;
            any = true;
        }
    }
    Ok(any.then_some(auth))
}

fn load_jwt(cfg: &ServeConfig) -> Result<Option<JwtConfig>, String> {
    let secret_both =
        cfg.jwt_hs256_secret.is_some() && cfg.jwt_hs256_secret_file.is_some();
    if secret_both {
        return Err(
            "specify only one of jwt_hs256_secret or jwt_hs256_secret_file".to_string(),
        );
    }
    let jwt_requested = cfg.jwt_hs256_secret.is_some()
        || cfg.jwt_hs256_secret_file.is_some()
        || cfg.jwks_file.is_some()
        || cfg.oidc_discovery_url.is_some()
        || cfg.oidc_tls_ca_file.is_some()
        || cfg.jwt_issuer.is_some()
        || cfg.jwt_audience.is_some();
    if !jwt_requested {
        return Ok(None);
    }

    let mut jwt = JwtConfig::new();
    if let Some(secret) = &cfg.jwt_hs256_secret {
        if secret.is_empty() {
            return Err("jwt_hs256_secret must not be empty".to_string());
        }
        jwt = jwt.with_hs256_secret(secret.as_bytes().to_vec());
    }
    if let Some(path) = &cfg.jwt_hs256_secret_file {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read jwt_hs256_secret_file {}: {e}", path.display()))?;
        let secret = raw.trim_end_matches(['\r', '\n']);
        if secret.is_empty() {
            return Err(format!(
                "jwt_hs256_secret_file {} is empty",
                path.display()
            ));
        }
        jwt = jwt.with_hs256_secret(secret.as_bytes().to_vec());
    }
    if let Some(path) = &cfg.jwks_file {
        let text = fs::read_to_string(path)
            .map_err(|e| format!("failed to read jwks_file {}: {e}", path.display()))?;
        jwt = jwt.with_jwks_json(&text)
            .map_err(|e| format!("invalid jwks_file {}: {e}", path.display()))?;
    }
    if let Some(issuer) = &cfg.jwt_issuer {
        if issuer.is_empty() {
            return Err("jwt_issuer must not be empty".to_string());
        }
        jwt = jwt.with_issuer(issuer.clone());
    }
    if let Some(audience) = &cfg.jwt_audience {
        if audience.is_empty() {
            return Err("jwt_audience must not be empty".to_string());
        }
        jwt = jwt.with_audience(audience.clone());
    }
    if let Some(url) = &cfg.oidc_discovery_url {
        if url.is_empty() {
            return Err("oidc_discovery_url must not be empty".to_string());
        }
        let mut oidc = OidcConfig::discovery(url.clone());
        if let Some(issuer) = &cfg.jwt_issuer {
            oidc = oidc.with_issuer(issuer.clone());
        }
        if let Some(path) = &cfg.oidc_tls_ca_file {
            let pem = fs::read(path).map_err(|e| {
                format!("failed to read oidc_tls_ca_file {}: {e}", path.display())
            })?;
            oidc = oidc.with_tls_ca_pem(&pem).map_err(|e| {
                format!("invalid oidc_tls_ca_file {}: {e}", path.display())
            })?;
        }
        jwt = jwt.with_oidc(oidc);
    } else if cfg.oidc_tls_ca_file.is_some() {
        return Err("oidc_tls_ca_file requires oidc_discovery_url".to_string());
    }
    if !jwt.has_keys() {
        return Err(
            "JWT/OIDC settings require at least one of jwt_hs256_secret, jwt_hs256_secret_file, jwks_file, or oidc_discovery_url"
                .to_string(),
        );
    }
    Ok(Some(jwt))
}

fn load_data_key(cfg: &ServeConfig) -> Result<Option<CryptoKey>, String> {
    match (&cfg.data_key_file, &cfg.data_key_env) {
        (Some(_), Some(_)) => {
            Err("specify only one of data_key_file or data_key_env".to_string())
        }
        (Some(path), None) => {
            let raw = fs::read_to_string(path)
                .map_err(|e| format!("failed to read data_key_file {}: {e}", path.display()))?;
            parse_data_key(raw.trim(), &format!("data_key_file {}", path.display())).map(Some)
        }
        (None, Some(var)) => {
            if var.is_empty() {
                return Err("data_key_env must not be empty".to_string());
            }
            let raw = std::env::var(var)
                .map_err(|_| format!("environment variable {var} for data_key_env is not set"))?;
            parse_data_key(raw.trim(), &format!("environment variable {var}")).map(Some)
        }
        (None, None) => Ok(None),
    }
}

/// Validates and loads all configuration, failing closed before any bind or data-dir open.
pub fn prepare_serve(cfg: &ServeConfig) -> Result<PreparedServe, String> {
    if cfg.data_dir.as_os_str().is_empty() {
        return Err("data_dir must not be empty".to_string());
    }
    let addr_loopback = is_loopback_addr(&cfg.addr, "addr")?;

    let mut pg = PgServerConfig::default();

    // TLS: cert/key must be paired; enabled only after successful PEM load.
    let tls = match (&cfg.tls_cert, &cfg.tls_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("tls_cert is set without tls_key; both are required".to_string())
        }
        (None, Some(_)) => {
            return Err("tls_key is set without tls_cert; both are required".to_string())
        }
        (Some(cert_path), Some(key_path)) => {
            let cert = fs::read(cert_path)
                .map_err(|e| format!("failed to read tls_cert {}: {e}", cert_path.display()))?;
            let key = fs::read(key_path)
                .map_err(|e| format!("failed to read tls_key {}: {e}", key_path.display()))?;
            let loaded = load_tls_config(&cert, &key)
                .map_err(|e| format!("invalid TLS cert/key configuration: {e}"))?;
            Some(loaded)
        }
    };
    let require_tls = cfg.require_tls.unwrap_or(tls.is_some());
    if require_tls && tls.is_none() {
        return Err(
            "require_tls is enabled but tls_cert and tls_key are not configured".to_string(),
        );
    }
    pg.tls = tls;
    pg.require_tls = require_tls;

    if !addr_loopback && !cfg.allow_insecure && !(pg.tls.is_some() && pg.require_tls) {
        return Err(format!(
            "refusing to bind non-loopback addr {} without required TLS; configure tls_cert/tls_key (with require_tls) or pass --allow-insecure",
            cfg.addr
        ));
    }

    if let Some(admin_addr) = &cfg.admin_addr {
        let admin_loopback = is_loopback_addr(admin_addr, "admin_addr")?;
        let token_ok = cfg
            .admin_token
            .as_deref()
            .is_some_and(|token| !token.is_empty());
        if !admin_loopback && !token_ok {
            return Err(format!(
                "refusing to bind non-loopback admin_addr {admin_addr} without admin_token"
            ));
        }
    }
    if let Some(token) = &cfg.admin_token {
        if token.is_empty() {
            return Err("admin_token must not be empty".to_string());
        }
        pg = pg.with_admin_token(token.clone());
    }

    if let Some(auth) = load_users(cfg)? {
        pg.auth = Some(auth);
    }
    if let Some(jwt) = load_jwt(cfg)? {
        pg = pg.with_jwt(jwt);
    }
    if cfg.require_auth && !pg.auth_required() {
        return Err(
            "require_auth is enabled but no authentication is configured (users/user_file or JWT/OIDC)"
                .to_string(),
        );
    }

    let data_key = load_data_key(cfg)?;

    Ok(PreparedServe { pg_config: pg, data_key })
}

// ---------------------------------------------------------------------------
// Server startup
// ---------------------------------------------------------------------------

pub fn run_serve(cfg: &ServeConfig, prepared: PreparedServe) -> Result<(), String> {
    if cfg.allow_insecure {
        eprintln!(
            "warning: --allow-insecure permits non-loopback plaintext binds; do not use in production"
        );
    }
    match prepared.data_key {
        Some(key) => {
            let env = OsEnv::new(cfg.data_dir.clone())
                .map_err(|e| format!("failed to open data directory {}: {e}", cfg.data_dir.display()))?;
            let encrypted = EncryptedEnv::new(env, key);
            serve_with_env(encrypted, cfg, prepared.pg_config, "encrypted")
        }
        None => {
            let env = OsEnv::new(cfg.data_dir.clone())
                .map_err(|e| format!("failed to open data directory {}: {e}", cfg.data_dir.display()))?;
            serve_with_env(env, cfg, prepared.pg_config, "plaintext")
        }
    }
}

fn serve_with_env<E: Environment + Send + 'static>(
    env: E,
    cfg: &ServeConfig,
    pg_config: PgServerConfig,
    storage_mode: &str,
) -> Result<(), String>
where
    E::File: Send,
{
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(env, "axion")
            .map_err(|e| format!("failed to open TableEngine: {e}"))?,
    ));
    let server = PgServer::bind_with_config(&cfg.addr, Arc::clone(&engine), pg_config)
        .map_err(|e| format!("failed to bind PostgreSQL wire server at {}: {e}", cfg.addr))?;
    if cfg.maintenance_interval_ms > 0 {
        let maintenance_engine = Arc::clone(&engine);
        let interval = Duration::from_millis(cfg.maintenance_interval_ms);
        thread::spawn(move || loop {
            thread::sleep(interval);
            if let Ok(mut guard) = maintenance_engine.lock() {
                let _ = guard.checkpoint_owned();
            }
        });
    }
    let bound = server
        .local_addr()
        .map_err(|e| format!("failed to read local server address: {e}"))?;
    println!(
        "AxionDB PGWire v3 listening on {bound} (data-dir: {}, maintenance: {} ms, storage: {})",
        cfg.data_dir.display(),
        cfg.maintenance_interval_ms,
        storage_mode
    );
    if let Some(admin_addr) = &cfg.admin_addr {
        let admin = server.spawn_admin_http_server(admin_addr).map_err(|e| {
            format!("failed to bind admin HTTP server at {admin_addr}: {e}")
        })?;
        println!("AxionDB admin HTTP listening on {}", admin.local_addr());
    }
    // PgServer exposes only serve_forever/accept_one here (no shutdown handle or
    // serve_with_shutdown), so SIGINT/SIGTERM use default process termination.
    // Wire a shutdown-aware accept loop here when PgServer adds one.
    server
        .serve_forever()
        .map_err(|e| format!("server error: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_schema::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "axion_cli_serve_{}_{}_{}",
                tag,
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_file(dir: &TempDir, name: &str, bytes: &[u8]) -> PathBuf {
        let path = dir.path().join(name);
        fs::write(&path, bytes).unwrap();
        path
    }

    fn cfg_with_dir(dir: &TempDir) -> ServeConfig {
        ServeConfig {
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        }
    }

    #[test]
    fn json_parser_handles_values_and_rejects_malformed() {
        let parsed = JsonParser::parse(
            r#"{"a":"x\n\u0041\uD83D\uDE00","b":[true,false,null,-12,1.5e2],"c":{}}"#,
        )
        .unwrap();
        let JsonValue::Object(map) = parsed else {
            panic!("expected object")
        };
        assert_eq!(
            map.get("a"),
            Some(&JsonValue::String("x\nA\u{1F600}".to_string()))
        );
        assert_eq!(
            map.get("b"),
            Some(&JsonValue::Array(vec![
                JsonValue::Bool(true),
                JsonValue::Bool(false),
                JsonValue::Null,
                JsonValue::Number("-12".to_string()),
                JsonValue::Number("1.5e2".to_string()),
            ]))
        );
        assert_eq!(map.get("c"), Some(&JsonValue::Object(BTreeMap::new())));

        for bad in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1} trailing"#,
            r#"{"a":01}"#,
            r#"{"a":"\uD800"}"#,
            r#"{"a":"\q"}"#,
            r#"{"a":1,}"#,
            r#"[1,]"#,
            r#"{"a":"unterminated}"#,
            "{\"a\":\"line\nbreak\"}",
            r#"{"a":-}"#,
            r#"{"a":1.}"#,
        ] {
            assert!(JsonParser::parse(bad).is_err(), "accepted malformed JSON: {bad}");
        }
        let deep = format!("{}1{}", "[".repeat(40), "]".repeat(40));
        assert!(JsonParser::parse(&deep).unwrap_err().contains("deep"));
    }

    #[test]
    fn config_schema_accepts_all_keys_and_rejects_unknown_or_wrong_types() {
        let json = r#"{
            "addr":"127.0.0.1:6543",
            "data_dir":"/tmp/axion",
            "maintenance_interval_ms":250,
            "admin_addr":"127.0.0.1:9090",
            "admin_token":"tok",
            "tls_cert":"/tmp/cert.pem",
            "tls_key":"/tmp/key.pem",
            "require_tls":true,
            "users":["alice:read_only:pw"],
            "user_file":"/tmp/users",
            "jwt_hs256_secret":"secret",
            "jwt_hs256_secret_file":"/tmp/jwt.secret",
            "jwks_file":"/tmp/jwks.json",
            "oidc_discovery_url":"https://issuer.example/.well-known/openid-configuration",
            "oidc_tls_ca_file":"/tmp/ca.pem",
            "jwt_issuer":"https://issuer.example",
            "jwt_audience":"axion",
            "data_key_file":"/tmp/data.key",
            "data_key_env":"AXION_KEY",
            "require_auth":true
        }"#;
        let cfg = parse_config_json(json).unwrap();
        assert_eq!(cfg.addr, "127.0.0.1:6543");
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/axion"));
        assert_eq!(cfg.maintenance_interval_ms, 250);
        assert_eq!(cfg.admin_addr.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(cfg.admin_token.as_deref(), Some("tok"));
        assert_eq!(cfg.tls_cert, Some(PathBuf::from("/tmp/cert.pem")));
        assert_eq!(cfg.tls_key, Some(PathBuf::from("/tmp/key.pem")));
        assert_eq!(cfg.require_tls, Some(true));
        assert_eq!(cfg.users, vec!["alice:read_only:pw"]);
        assert_eq!(cfg.user_file, Some(PathBuf::from("/tmp/users")));
        assert_eq!(cfg.jwt_hs256_secret.as_deref(), Some("secret"));
        assert_eq!(cfg.jwt_hs256_secret_file, Some(PathBuf::from("/tmp/jwt.secret")));
        assert_eq!(cfg.jwks_file, Some(PathBuf::from("/tmp/jwks.json")));
        assert_eq!(
            cfg.oidc_discovery_url.as_deref(),
            Some("https://issuer.example/.well-known/openid-configuration")
        );
        assert_eq!(cfg.oidc_tls_ca_file, Some(PathBuf::from("/tmp/ca.pem")));
        assert_eq!(cfg.jwt_issuer.as_deref(), Some("https://issuer.example"));
        assert_eq!(cfg.jwt_audience.as_deref(), Some("axion"));
        assert_eq!(cfg.data_key_file, Some(PathBuf::from("/tmp/data.key")));
        assert_eq!(cfg.data_key_env.as_deref(), Some("AXION_KEY"));
        assert!(cfg.require_auth);
        assert!(!cfg.allow_insecure);

        for (json, needle) in [
            (r#"{"bogus":1}"#, "unknown config key"),
            (r#"{"allow_insecure":true}"#, "unknown config key"),
            (r#"{"maintenance_interval_ms":"5"}"#, "unsigned integer"),
            (r#"{"maintenance_interval_ms":1.5}"#, "unsigned integer"),
            (r#"{"maintenance_interval_ms":-1}"#, "unsigned integer"),
            (r#"{"users":"alice:admin:pw"}"#, "array of strings"),
            (r#"{"users":[1]}"#, "must be a string"),
            (r#"{"require_tls":1}"#, "must be a boolean"),
            (r#"{"addr":123}"#, "must be a string"),
            (r#"{"addr":null}"#, "must be a string"),
            (r#"[]"#, "root must be a JSON object"),
            (r#"{"addr":"a","addr":"b"}"#, "duplicate key"),
        ] {
            let err = parse_config_json(json).unwrap_err();
            assert!(err.contains(needle), "json={json} err={err}");
        }
    }

    #[test]
    fn args_load_config_and_cli_flags_override_it() {
        let dir = TempDir::new("args");
        let config = write_file(
            &dir,
            "serve.json",
            br#"{
                "addr":"127.0.0.1:6000",
                "data_dir":"/tmp/from-config",
                "maintenance_interval_ms":500,
                "users":["alice:read_only:old"],
                "require_auth":true,
                "require_tls":false
            }"#,
        );
        let args: Vec<String> = vec![
            "--config".into(),
            config.to_string_lossy().into_owned(),
            "--addr".into(),
            "127.0.0.1:7000".into(),
            "--maintenance-interval-ms".into(),
            "25".into(),
            "--user".into(),
            "bob:admin:newpw".into(),
            "--require-tls".into(),
            "--admin-addr".into(),
            "127.0.0.1:9999".into(),
        ];
        let cfg = parse_serve_args(&args).unwrap();
        assert_eq!(cfg.addr, "127.0.0.1:7000");
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/from-config"));
        assert_eq!(cfg.maintenance_interval_ms, 25);
        assert_eq!(cfg.users, vec!["bob:admin:newpw"]);
        assert!(cfg.require_auth);
        assert_eq!(cfg.require_tls, Some(true));
        assert_eq!(cfg.admin_addr.as_deref(), Some("127.0.0.1:9999"));

        let missing = parse_serve_args(&["--config".to_string()]);
        assert!(missing.unwrap_err().contains("missing value for --config"));
        let missing_file = parse_serve_args(&[
            "--config".into(),
            dir.path().join("missing.json").to_string_lossy().into_owned(),
        ]);
        assert!(missing_file.unwrap_err().contains("failed to read config"));
        let twice = parse_serve_args(&[
            "--config".into(),
            config.to_string_lossy().into_owned(),
            "--config".into(),
            config.to_string_lossy().into_owned(),
        ]);
        assert!(twice.unwrap_err().contains("only be specified once"));
        let unknown = parse_serve_args(&["--bogus".to_string()]);
        assert!(unknown.unwrap_err().contains("unknown argument"));
    }

    #[test]
    fn user_specs_validate_roles_and_reject_duplicates_and_bad_lines() {
        let dir = TempDir::new("users");
        let cfg = ServeConfig {
            users: vec![
                "alice:read_only:pw1".into(),
                "bob:read_write:pw2".into(),
                "carol:admin:pw3".into(),
            ],
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        let auth = load_users(&cfg).unwrap().unwrap();
        assert_eq!(auth.role_for("alice"), Some(PgRole::ReadOnly));
        assert_eq!(auth.role_for("bob"), Some(PgRole::ReadWrite));
        assert_eq!(auth.role_for("carol"), Some(PgRole::Admin));
        assert_eq!(auth.credentials.get("alice").map(String::as_str), Some("pw1"));

        for (spec, needle) in [
            ("dave:owner:pw", "invalid role"),
            ("dave:read_only", "user:role:password"),
            ("dave::pw", "invalid role"),
            (":admin:pw", "username"),
            ("dave:admin:", "empty password"),
            ("dave:admin:a:b", "user:role:password"),
            ("dave:admin:pw\n", "newline"),
        ] {
            let cfg = ServeConfig {
                users: vec![spec.to_string()],
                data_dir: dir.path().join("data"),
                ..ServeConfig::default()
            };
            let err = load_users(&cfg).unwrap_err();
            assert!(err.contains(needle), "spec={spec:?} err={err}");
        }
        let cfg = ServeConfig {
            users: vec!["alice:admin:a".into(), "alice:read_only:b".into()],
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap_err().contains("duplicate user"));

        let user_file = write_file(
            &dir,
            "users.txt",
            b"# comment\n\nalice:read_only:pw\r\nbob:admin:pw2\n",
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let cfg = ServeConfig {
            user_file: Some(user_file.clone()),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        let auth = load_users(&cfg).unwrap().unwrap();
        assert_eq!(auth.role_for("alice"), Some(PgRole::ReadOnly));
        assert_eq!(auth.role_for("bob"), Some(PgRole::Admin));

        let dup_file = write_file(&dir, "dup.txt", b"alice:admin:pw\nalice:read_only:pw2\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dup_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let cfg = ServeConfig {
            user_file: Some(dup_file),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap_err().contains("duplicate user"));
    }

    #[cfg(unix)]
    #[test]
    fn user_file_rejects_group_or_world_accessible_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("perms");
        let user_file = write_file(&dir, "users.txt", b"alice:admin:pw\n");
        for mode in [0o644, 0o640, 0o604, 0o660] {
            fs::set_permissions(&user_file, fs::Permissions::from_mode(mode)).unwrap();
            let cfg = ServeConfig {
                user_file: Some(user_file.clone()),
                data_dir: dir.path().join("data"),
                ..ServeConfig::default()
            };
            let err = load_users(&cfg).unwrap_err();
            assert!(err.contains("permissions"), "mode={mode:o} err={err}");
            assert!(err.contains("chmod 600"), "mode={mode:o} err={err}");
        }
        fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        let cfg = ServeConfig {
            user_file: Some(user_file),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap().is_some());
    }

    #[test]
    fn non_loopback_bind_and_admin_require_fail_closed_rules() {
        let dir = TempDir::new("bind");
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "0.0.0.0:5432".into();
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-loopback"), "{err}");
        cfg.allow_insecure = true;
        assert!(prepare_serve(&cfg).is_ok());

        for loopback in ["127.0.0.1:5432", "127.1.2.3:1", "[::1]:5432", "localhost:5432"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = loopback.into();
            assert!(prepare_serve(&cfg).is_ok(), "loopback rejected: {loopback}");
        }
        for non_loopback in ["192.168.1.5:5432", "db.example.com:5432", "[::]:5432"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = non_loopback.into();
            assert!(
                prepare_serve(&cfg).unwrap_err().contains("non-loopback"),
                "non-loopback accepted: {non_loopback}"
            );
        }

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("0.0.0.0:9090".into());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("admin_addr") && err.contains("admin_token"), "{err}");
        cfg.admin_token = Some("secret".into());
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_token = Some(String::new());
        assert!(prepare_serve(&cfg).unwrap_err().contains("admin_token must not be empty"));

        for bad in ["not-an-addr", "127.0.0.1", "localhost:notaport", "[::1:5432", " 127.0.0.1:80"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = bad.into();
            assert!(prepare_serve(&cfg).is_err(), "bad addr accepted: {bad:?}");
        }

        let mut cfg = cfg_with_dir(&dir);
        cfg.require_auth = true;
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("require_auth"), "{err}");
        cfg.users = vec!["alice:read_only:pw".into()];
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.require_auth = true;
        cfg.jwt_hs256_secret = Some("secret".into());
        assert!(prepare_serve(&cfg).is_ok());
    }

    #[test]
    fn tls_cert_and_key_pair_errors_are_fail_closed() {
        let dir = TempDir::new("tls");
        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(write_file(&dir, "cert.pem", b"x"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("tls_key"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_key = Some(write_file(&dir, "key.pem", b"x"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("tls_cert"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(dir.path().join("missing-cert.pem"));
        cfg.tls_key = Some(write_file(&dir, "key.pem", b"x"));
        assert!(prepare_serve(&cfg).unwrap_err().contains("failed to read tls_cert"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(write_file(&dir, "bad-cert.pem", b"not a pem"));
        cfg.tls_key = Some(write_file(&dir, "bad-key.pem", b"not a pem"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid TLS"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.require_tls = Some(true);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("require_tls"), "{err}");

        let cert = write_file(&dir, "server_cert.pem", include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"));
        let key = write_file(&dir, "server_key.pem", include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"));
        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(cert);
        cfg.tls_key = Some(key);
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(prepared.pg_config.tls.is_some());
        assert!(prepared.pg_config.require_tls);

        cfg.addr = "0.0.0.0:5432".into();
        assert!(prepare_serve(&cfg).is_ok());
        cfg.require_tls = Some(false);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-loopback"), "{err}");
        cfg.allow_insecure = true;
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(!prepared.pg_config.require_tls);
        assert!(prepared.pg_config.tls.is_some());
    }

    #[test]
    fn jwt_and_oidc_configuration_builds_or_fails_closed() {
        let dir = TempDir::new("jwt");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret = Some("secret".into());
        let prepared = prepare_serve(&cfg).unwrap();
        let jwt = prepared.pg_config.jwt.as_ref().unwrap();
        assert_eq!(jwt.hmac_secrets.get("default"), Some(&b"secret".to_vec()));

        let secret_file = write_file(&dir, "jwt.secret", b"file-secret\n");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret_file = Some(secret_file.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(
            prepared.pg_config.jwt.as_ref().unwrap().hmac_secrets.get("default"),
            Some(&b"file-secret".to_vec())
        );

        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret = Some("secret".into());
        cfg.jwt_hs256_secret_file = Some(secret_file);
        assert!(prepare_serve(&cfg).unwrap_err().contains("only one"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_issuer = Some("issuer".into());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("JWT/OIDC"), "{err}");
        assert!(err.contains("at least one"), "{err}");

        let bad_jwks = write_file(&dir, "bad_jwks.json", b"{not json");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwks_file = Some(bad_jwks);
        assert!(prepare_serve(&cfg).unwrap_err().contains("invalid jwks_file"));
        let good_jwks = write_file(
            &dir,
            "jwks.json",
            br#"{"keys":[{"kty":"oct","kid":"k1","k":"c2VjcmV0"}]}"#,
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwks_file = Some(good_jwks);
        cfg.jwt_issuer = Some("https://issuer.example".into());
        cfg.jwt_audience = Some("axion".into());
        let prepared = prepare_serve(&cfg).unwrap();
        let jwt = prepared.pg_config.jwt.as_ref().unwrap();
        assert!(jwt.hmac_secrets.contains_key("k1"));
        assert_eq!(jwt.issuer.as_deref(), Some("https://issuer.example"));
        assert_eq!(jwt.audience.as_deref(), Some("axion"));

        let ca = write_file(&dir, "ca.pem", include_bytes!("../../axion-cli/tests/fixtures/ca_cert.pem"));
        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_discovery_url = Some("https://issuer.example/.well-known/openid-configuration".into());
        cfg.oidc_tls_ca_file = Some(ca);
        cfg.jwt_issuer = Some("https://issuer.example".into());
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(prepared.pg_config.jwt.as_ref().unwrap().oidc.is_some());

        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_tls_ca_file = Some(write_file(&dir, "ca2.pem", b"nope"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("requires oidc_discovery_url"), "{err}");

        let bad_ca = write_file(&dir, "bad_ca.pem", b"not a pem");
        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_discovery_url = Some("https://issuer.example/.well-known/openid-configuration".into());
        cfg.oidc_tls_ca_file = Some(bad_ca);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid oidc_tls_ca_file"), "{err}");
    }

    #[test]
    fn encrypted_data_key_config_and_server_setup() {
        let dir = TempDir::new("crypto");
        let hex_key = "11".repeat(32);
        let key_file = write_file(&dir, "data.key", format!("{hex_key}\n").as_bytes());
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(key_file);
        let prepared = prepare_serve(&cfg).unwrap();
        let key = prepared.data_key.unwrap();
        assert_eq!(key, [0x11u8; 32]);

        let env = EncryptedEnv::new(
            OsEnv::new(cfg.data_dir.clone()).unwrap(),
            key,
        );
        let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
        let server = PgServer::bind_with_config("127.0.0.1:0", engine, prepared.pg_config).unwrap();
        assert_ne!(server.local_addr().unwrap().port(), 0);
        drop(server);
        assert!(cfg.data_dir.exists());

        let plain = cfg_with_dir(&dir);
        assert!(prepare_serve(&plain).unwrap().data_key.is_none());

        let env_var = format!("AXION_CLI_TEST_DATA_KEY_{}", std::process::id());
        std::env::set_var(&env_var, &hex_key);
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_env = Some(env_var.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.data_key, Some([0x11u8; 32]));
        std::env::remove_var(&env_var);

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "short.key", b"abcd"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("64 hex"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "badhex.key", "zz".repeat(32).as_bytes()));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-hex"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "k1.key", hex_key.as_bytes()));
        cfg.data_key_env = Some("SOME_VAR".into());
        assert!(prepare_serve(&cfg).unwrap_err().contains("only one"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_env = Some(format!("AXION_CLI_TEST_MISSING_{}", std::process::id()));
        assert!(prepare_serve(&cfg).unwrap_err().contains("is not set"));
    }

    #[test]
    fn table_engine_encrypted_env_roundtrips_smoke() {
        // Compile-time/runtime proof that the generic server env accepts EncryptedEnv.
        fn assert_env<E: Environment + Send + 'static>() where E::File: Send {}
        assert_env::<EncryptedEnv<OsEnv>>();
        assert_env::<OsEnv>();
        let _ = Value::Text("ok".into());
    }
}
