//! Edge-crate authentication (SCRAM-SHA-256) and TLS (rustls) support for `axion-pgwire`.
//!
//! This is the only kernel-adjacent crate permitted to pull external crates for security
//! (explicit decision recorded in AGENT.md); core storage/consensus/schema crates stay `std`-only.

use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroU32;
use std::sync::Arc;

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use subtle::ConstantTimeEq;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use axion_schema::{RowFilter, Value};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";

/// Role-based access control level attached to an authenticated user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PgRole {
    /// SELECT only.
    ReadOnly,
    /// SELECT plus INSERT/UPDATE/DELETE; DDL is denied.
    ReadWrite,
    /// Full access including CREATE TABLE/INDEX.
    Admin,
}

impl PgRole {
    pub fn as_str(self) -> &'static str {
        match self {
            PgRole::ReadOnly => "read_only",
            PgRole::ReadWrite => "read_write",
            PgRole::Admin => "admin",
        }
    }
}

/// Server-side SCRAM credential store with per-user RBAC roles.
#[derive(Debug, Clone)]
pub struct PgAuthConfig {
    pub credentials: BTreeMap<String, String>,
    pub iterations: u32,
    pub roles: BTreeMap<String, PgRole>,
}

impl Default for PgAuthConfig {
    fn default() -> Self {
        Self {
            credentials: BTreeMap::new(),
            iterations: 4_096,
            roles: BTreeMap::new(),
        }
    }
}

impl PgAuthConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a user with `Admin` role (backwards-compatible default).
    pub fn with_user(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, PgRole::Admin);
        self
    }

    pub fn add_user(&mut self, user: impl Into<String>, password: impl Into<String>) {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, PgRole::Admin);
    }

    pub fn with_user_role(
        mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        role: PgRole,
    ) -> Self {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, role);
        self
    }

    pub fn add_user_role(
        &mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        role: PgRole,
    ) {
        let user = user.into();
        self.credentials.insert(user.clone(), password.into());
        self.roles.insert(user, role);
    }

    pub fn role_for(&self, user: &str) -> Option<PgRole> {
        self.roles
            .get(user)
            .copied()
            .or_else(|| self.credentials.contains_key(user).then_some(PgRole::Admin))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlStatementKind {
    Read,
    Write,
    Ddl,
    Unknown,
}

fn peek_next_keyword(sql: &str, mut i: usize) -> String {
    let bytes = sql.as_bytes();
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        break;
    }
    let start = i;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    sql[start..i].to_ascii_uppercase()
}

fn statement_kinds(sql: &str) -> Result<Vec<SqlStatementKind>, String> {
    let bytes = sql.as_bytes();
    let mut kinds = Vec::new();
    let mut i = 0usize;
    let mut at_start = true;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            continue;
        }
        if b == b';' {
            at_start = true;
            i += 1;
            continue;
        }
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated string literal".to_string());
            }
            if at_start {
                kinds.push(SqlStatementKind::Unknown);
                at_start = false;
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i >= bytes.len() {
                return Err("unterminated quoted identifier".to_string());
            }
            i += 1;
            if at_start {
                kinds.push(SqlStatementKind::Unknown);
                at_start = false;
            }
            continue;
        }
        if at_start {
            if b.is_ascii_alphabetic() || b == b'_' {
                let start = i;
                i += 1;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
                {
                    i += 1;
                }
                let keyword = sql[start..i].to_ascii_uppercase();
                kinds.push(match keyword.as_str() {
                    "SELECT"
                    | "BEGIN"
                    | "COMMIT"
                    | "ROLLBACK"
                    | "SAVEPOINT"
                    | "RELEASE" => SqlStatementKind::Read,
                    "SHOW" => {
                        if peek_next_keyword(sql, i) == "SEARCH" {
                            SqlStatementKind::Read
                        } else {
                            SqlStatementKind::Unknown
                        }
                    }
                    "INSERT" | "UPDATE" | "DELETE" => SqlStatementKind::Write,
                    "SEARCH" => {
                        if peek_next_keyword(sql, i) == "REFRESH" {
                            SqlStatementKind::Write
                        } else {
                            SqlStatementKind::Read
                        }
                    }
                    "CREATE" | "DROP" | "ALTER" | "TRUNCATE" => SqlStatementKind::Ddl,
                    _ => SqlStatementKind::Unknown,
                });
            } else {
                kinds.push(SqlStatementKind::Unknown);
                i += 1;
            }
            at_start = false;
            continue;
        }
        i += 1;
    }
    Ok(kinds)
}

/// Authorizes every statement in `sql` against `role`. Returns an error message when denied.
pub fn check_sql_permission(role: PgRole, sql: &str) -> Result<(), String> {
    let kinds = statement_kinds(sql)?;
    for kind in kinds {
        match (role, kind) {
            (_, SqlStatementKind::Read) => {}
            (PgRole::ReadOnly, SqlStatementKind::Write) => {
                return Err(format!(
                    "permission denied: role {} cannot execute write statements",
                    role.as_str()
                ));
            }
            (PgRole::ReadWrite, SqlStatementKind::Write) => {}
            (PgRole::Admin, SqlStatementKind::Write) => {}
            (PgRole::Admin, SqlStatementKind::Ddl) => {}
            (_, SqlStatementKind::Ddl) => {
                return Err(format!(
                    "permission denied: role {} cannot execute DDL statements",
                    role.as_str()
                ));
            }
            (PgRole::Admin, SqlStatementKind::Unknown) => {}
            (_, SqlStatementKind::Unknown) => {
                return Err(format!(
                    "permission denied: role {} cannot execute this statement",
                    role.as_str()
                ));
            }
        }
    }
    Ok(())
}

/// Server authentication/TLS configuration. The default is the legacy unauthenticated
/// plaintext mode so existing callers of `PgServer::bind` remain compatible.
#[derive(Clone, Default)]
pub struct PgServerConfig {
    pub auth: Option<PgAuthConfig>,
    pub tls: Option<Arc<ServerConfig>>,
    pub require_tls: bool,
    /// Per-user equality row-level security filters (table -> column = value).
    pub row_policies: BTreeMap<String, Vec<RowFilter>>,
}

impl PgServerConfig {
    /// Adds an equality row filter for `user` on `table.column = value`.
    pub fn with_row_policy(
        mut self,
        user: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
        value: Value,
    ) -> Self {
        self.add_row_policy(user, table, column, value);
        self
    }

    pub fn add_row_policy(
        &mut self,
        user: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
        value: Value,
    ) {
        self.row_policies
            .entry(user.into())
            .or_default()
            .push(RowFilter {
                table: table.into(),
                column: column.into(),
                value,
            });
    }
}

impl std::fmt::Debug for PgServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgServerConfig")
            .field("auth_required", &self.auth.is_some())
            .field("tls_enabled", &self.tls.is_some())
            .field("require_tls", &self.require_tls)
            .field("row_policy_users", &self.row_policies.len())
            .finish()
    }
}

/// Loads a PEM certificate chain and private key into a rustls server configuration.
#[allow(deprecated)]
pub fn load_tls_config(cert_pem: &[u8], key_pem: &[u8]) -> io::Result<Arc<ServerConfig>> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &cert_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid cert PEM: {e}")))?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no certificates found in PEM",
        ));
    }
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &key_pem[..])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid key PEM: {e}")))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key found in PEM"))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Arc::new(config))
}

/// Builds a rustls client configuration trusting the supplied PEM root certificate(s).
#[allow(deprecated)]
pub fn load_client_tls_config(root_cert_pem: &[u8]) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &root_cert_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid root PEM: {e}")))?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no root certificates found in PEM",
        ));
    }
    for cert in certs {
        roots
            .add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let digest = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&key, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let iterations = NonZeroU32::new(iterations.max(1)).expect("iterations >= 1");
    let mut out = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        salt,
        password,
        &mut out,
    );
    out
}

fn random_bytes(len: usize) -> Result<Vec<u8>, String> {
    let rng = SystemRandom::new();
    let mut bytes = vec![0u8; len];
    rng.fill(&mut bytes)
        .map_err(|_| "failed to obtain OS randomness".to_string())?;
    Ok(bytes)
}

fn random_nonce() -> Result<String, String> {
    Ok(URL_SAFE_NO_PAD.encode(random_bytes(18)?))
}

pub fn generate_scram_nonce() -> Result<String, String> {
    random_nonce()
}

fn escape_username(name: &str) -> String {
    name.replace('=', "=3D").replace(',', "=2C")
}

fn unescape_username(name: &str) -> Result<String, String> {
    let bytes = name.as_bytes();
    let mut out = String::with_capacity(name.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'=' {
            if i + 2 >= bytes.len() {
                return Err("invalid SCRAM username escape".to_string());
            }
            match &name[i + 1..i + 3] {
                "3D" => {
                    out.push('=');
                    i += 3;
                }
                "2C" => {
                    out.push(',');
                    i += 3;
                }
                _ => return Err("invalid SCRAM username escape".to_string()),
            }
        } else if bytes[i] == b',' {
            return Err("unescaped comma in SCRAM username".to_string());
        } else {
            let ch = name[i..].chars().next().ok_or("invalid UTF-8 in username")?;
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Ok(out)
}

fn parse_scram_attrs(input: &str) -> Result<BTreeMap<&str, &str>, String> {
    let mut attrs = BTreeMap::new();
    for part in input.split(',') {
        if part.is_empty() {
            return Err("empty SCRAM attribute".to_string());
        }
        let (name, value) = part
            .split_once('=')
            .ok_or_else(|| "malformed SCRAM attribute".to_string())?;
        if name.is_empty() || attrs.contains_key(name) {
            return Err("duplicate or empty SCRAM attribute".to_string());
        }
        attrs.insert(name, value);
    }
    Ok(attrs)
}

/// Client-first SCRAM message pieces: `(full_message, client_first_bare)`.
pub fn scram_client_first(
    username: &str,
    client_nonce: &str,
) -> Result<(String, String), String> {
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return Err("invalid SCRAM client nonce".to_string());
    }
    let bare = format!("n={},r={}", escape_username(username), client_nonce);
    Ok((format!("n,,{bare}"), bare))
}

pub struct ScramClientFinish {
    pub client_final: String,
    pub expected_server_final: String,
}

/// Client final message and the expected server-final `v=...` value.
pub fn scram_client_final(
    password: &str,
    client_first_bare: &str,
    server_first: &str,
) -> Result<ScramClientFinish, String> {
    let cf = parse_scram_attrs(client_first_bare)?;
    let client_nonce = cf
        .get("r")
        .copied()
        .ok_or_else(|| "client-first missing nonce".to_string())?;
    let sf = parse_scram_attrs(server_first)?;
    let combined_nonce = sf
        .get("r")
        .copied()
        .ok_or_else(|| "server-first missing nonce".to_string())?;
    if !combined_nonce.starts_with(client_nonce) || combined_nonce.len() <= client_nonce.len() {
        return Err("server nonce does not extend client nonce".to_string());
    }
    let salt_b64 = sf
        .get("s")
        .copied()
        .ok_or_else(|| "server-first missing salt".to_string())?;
    let salt = STANDARD
        .decode(salt_b64)
        .map_err(|_| "invalid server salt encoding".to_string())?;
    let iterations = sf
        .get("i")
        .copied()
        .ok_or_else(|| "server-first missing iterations".to_string())?
        .parse::<u32>()
        .map_err(|_| "invalid server iterations".to_string())?;
    if iterations == 0 {
        return Err("server iterations must be positive".to_string());
    }

    let salted = pbkdf2_sha256(password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let client_final_without_proof = format!("c=biws,r={combined_nonce}");
    let auth_message = format!(
        "{client_first_bare},{server_first},{client_final_without_proof}"
    );
    let client_signature = hmac_sha256(&stored_key, auth_message.as_bytes());
    let mut proof = [0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_signature[i];
    }
    let client_final = format!(
        "{client_final_without_proof},p={}",
        STANDARD.encode(proof)
    );
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_signature = hmac_sha256(&server_key, auth_message.as_bytes());
    let expected_server_final = format!("v={}", STANDARD.encode(server_signature));
    Ok(ScramClientFinish {
        client_final,
        expected_server_final,
    })
}

pub fn scram_verify_server_final(
    expected_server_final: &str,
    actual_server_final: &str,
) -> Result<(), String> {
    let attrs = parse_scram_attrs(actual_server_final)?;
    if attrs.contains_key("e") {
        return Err("server reported SCRAM failure".to_string());
    }
    let actual = attrs
        .get("v")
        .copied()
        .ok_or_else(|| "server-final missing verifier".to_string())?;
    let expected = expected_server_final
        .strip_prefix("v=")
        .ok_or_else(|| "invalid expected server verifier".to_string())?;
    if expected.as_bytes().ct_eq(actual.as_bytes()).into() {
        Ok(())
    } else {
        Err("server signature verification failed".to_string())
    }
}

/// Server-side SCRAM state after `client-first-message`.
pub struct ScramServerState {
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

impl std::fmt::Debug for ScramServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramServerState")
            .field("combined_nonce", &self.combined_nonce)
            .finish_non_exhaustive()
    }
}

/// Processes `client-first-message` and returns `(server-first-message, state)`.
pub fn scram_server_start(
    expected_user: &str,
    password: &str,
    client_first: &str,
    iterations: u32,
) -> Result<(String, ScramServerState), String> {
    let gs2 = if let Some(rest) = client_first.strip_prefix("n,,") {
        Some(rest)
    } else {
        client_first.strip_prefix("y,,")
    };
    let client_first_bare = gs2.ok_or_else(|| "unsupported SCRAM channel binding".to_string())?;
    let attrs = parse_scram_attrs(client_first_bare)?;
    if attrs.contains_key("m") {
        return Err("mandatory SCRAM extensions are unsupported".to_string());
    }
    let raw_user = attrs
        .get("n")
        .copied()
        .ok_or_else(|| "client-first missing username".to_string())?;
    if unescape_username(raw_user)? != expected_user {
        return Err("SCRAM username mismatch".to_string());
    }
    let client_nonce = attrs
        .get("r")
        .copied()
        .ok_or_else(|| "client-first missing nonce".to_string())?;
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return Err("invalid SCRAM client nonce".to_string());
    }
    let combined_nonce = format!("{client_nonce}{}", random_nonce()?);
    let salt = random_bytes(16)?;
    let iterations = iterations.max(1);
    let salted = pbkdf2_sha256(password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_first = format!(
        "r={combined_nonce},s={},i={iterations}",
        STANDARD.encode(&salt)
    );
    Ok((
        server_first.clone(),
        ScramServerState {
            client_first_bare: client_first_bare.to_string(),
            server_first,
            combined_nonce,
            stored_key,
            server_key,
        },
    ))
}

impl ScramServerState {
    /// Verifies `client-final-message` and returns `server-final-message` (`v=...`).
    pub fn finish(&self, client_final: &str) -> Result<String, String> {
        let proof_marker = ",p=";
        let proof_pos = client_final
            .rfind(proof_marker)
            .ok_or_else(|| "client-final missing proof".to_string())?;
        let proof_b64 = &client_final[proof_pos + proof_marker.len()..];
        if proof_b64.contains(',') {
            return Err("SCRAM proof must be the final attribute".to_string());
        }
        let without_proof = &client_final[..proof_pos];
        let attrs = parse_scram_attrs(without_proof)?;
        if attrs.get("c").copied() != Some("biws") {
            return Err("unsupported SCRAM channel binding data".to_string());
        }
        if attrs.get("r").copied() != Some(self.combined_nonce.as_str()) {
            return Err("SCRAM nonce mismatch".to_string());
        }
        let proof = STANDARD
            .decode(proof_b64)
            .map_err(|_| "invalid SCRAM proof encoding".to_string())?;
        if proof.len() != 32 {
            return Err("invalid SCRAM proof length".to_string());
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );
        let client_signature = hmac_sha256(&self.stored_key, auth_message.as_bytes());
        let mut recovered_key = [0u8; 32];
        for i in 0..32 {
            recovered_key[i] = proof[i] ^ client_signature[i];
        }
        let recovered_hash = sha256(&recovered_key);
        if !bool::from(recovered_hash.ct_eq(&self.stored_key)) {
            return Err("SCRAM proof verification failed".to_string());
        }
        let server_signature = hmac_sha256(&self.server_key, auth_message.as_bytes());
        Ok(format!("v={}", STANDARD.encode(server_signature)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rbac_statement_classifier_and_denials() {
        assert!(check_sql_permission(PgRole::ReadOnly, "SELECT 1;").is_ok());
        assert!(check_sql_permission(PgRole::ReadOnly, "/* note ; */ SELECT ';' AS s;").is_ok());
        assert!(check_sql_permission(PgRole::ReadOnly, "INSERT INTO t VALUES (1);").is_err());
        assert!(check_sql_permission(
            PgRole::ReadOnly,
            "SELECT 1; -- sneaky\n DELETE FROM t;"
        )
        .is_err());
        assert!(check_sql_permission(
            PgRole::ReadWrite,
            "INSERT INTO t VALUES (1); UPDATE t SET v = 2; DELETE FROM t;"
        )
        .is_ok());
        assert!(check_sql_permission(PgRole::ReadWrite, "CREATE TABLE t (id INT PRIMARY KEY);").is_err());
        assert!(check_sql_permission(PgRole::Admin, "CREATE TABLE t (id INT PRIMARY KEY);").is_ok());
        assert!(check_sql_permission(PgRole::ReadOnly, "SELECT 'unterminated").is_err());
        assert!(check_sql_permission(PgRole::ReadOnly, "/* unterminated").is_err());
    }

    #[test]
    fn test_scram_sha256_roundtrip_and_rejection() {
        let (client_first, client_first_bare) =
            scram_client_first("alice", "fixed-client-nonce").unwrap();
        let (server_first, state) =
            scram_server_start("alice", "correct horse battery staple", &client_first, 4_096)
                .unwrap();
        let finish = scram_client_final(
            "correct horse battery staple",
            &client_first_bare,
            &server_first,
        )
        .unwrap();
        let server_final = state.finish(&finish.client_final).unwrap();
        scram_verify_server_final(&finish.expected_server_final, &server_final).unwrap();

        let wrong = scram_client_final("wrong password", &client_first_bare, &server_first).unwrap();
        assert!(state.finish(&wrong.client_final).is_err());
        assert!(scram_verify_server_final(&finish.expected_server_final, "v=bogus").is_err());
    }
}
