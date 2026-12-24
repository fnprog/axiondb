//! Pluggable password authenticators plus an LDAP-style simple-bind client.
//!
//! LDAP subset implemented here: LDAP v3 simple bind over plain `std::net::TcpStream`
//! (BER-encoded BindRequest / BindResponse). No StartTLS/LDAPS, SASL, search, referrals,
//! or password modification are implemented; group membership is mapped from static
//! configured groups.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use subtle::ConstantTimeEq;

use crate::auth::PgRole;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
    InvalidCredentials,
    Unavailable(String),
    Malformed(String),
    Denied(String),
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthError::InvalidCredentials => write!(f, "invalid credentials"),
            AuthError::Unavailable(msg) => write!(f, "authentication backend unavailable: {msg}"),
            AuthError::Malformed(msg) => write!(f, "malformed authentication response: {msg}"),
            AuthError::Denied(msg) => write!(f, "authentication denied: {msg}"),
        }
    }
}

impl std::error::Error for AuthError {}

/// Identity resolved by a password authenticator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedIdentity {
    pub user: String,
    pub role: PgRole,
    pub tenant: Option<String>,
    pub claims: BTreeMap<String, String>,
    pub table_scopes: Vec<String>,
    pub index_scopes: Vec<String>,
    pub service_class: Option<String>,
}

impl AuthenticatedIdentity {
    pub fn new(user: impl Into<String>, role: PgRole) -> Self {
        Self {
            user: user.into(),
            role,
            tenant: None,
            claims: BTreeMap::new(),
            table_scopes: Vec::new(),
            index_scopes: Vec::new(),
            service_class: None,
        }
    }
}

/// Pluggable password authenticator (used by cleartext-over-TLS PGWire password auth).
pub trait PasswordAuthenticator: Send + Sync + std::fmt::Debug {
    fn authenticate(&self, user: &str, password: &str) -> Result<AuthenticatedIdentity, AuthError>;

    fn method(&self) -> &'static str {
        "password"
    }
}

/// Maps group names to roles; unmapped groups are ignored, highest mapped role wins.
pub fn resolve_group_role(
    groups: &[String],
    group_roles: &BTreeMap<String, PgRole>,
    default_role: PgRole,
) -> PgRole {
    let mut best: Option<PgRole> = None;
    for group in groups {
        if let Some(role) = group_roles.get(group) {
            best = Some(match best {
                Some(current) => current.max(*role),
                None => *role,
            });
        }
    }
    best.unwrap_or(default_role)
}

#[derive(Debug, Clone)]
struct StaticUser {
    password: String,
    role: PgRole,
    tenant: Option<String>,
    claims: BTreeMap<String, String>,
    table_scopes: Vec<String>,
    index_scopes: Vec<String>,
    groups: Vec<String>,
    service_class: Option<String>,
}

/// Deterministic in-memory authenticator for tests and static deployments.
pub struct StaticAuthenticator {
    users: BTreeMap<String, StaticUser>,
    group_roles: BTreeMap<String, PgRole>,
    default_role: PgRole,
}

impl std::fmt::Debug for StaticAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticAuthenticator")
            .field("users", &self.users.keys().collect::<Vec<_>>())
            .field("group_roles", &self.group_roles)
            .field("default_role", &self.default_role)
            .finish()
    }
}

impl StaticAuthenticator {
    pub fn new() -> Self {
        Self {
            users: BTreeMap::new(),
            group_roles: BTreeMap::new(),
            default_role: PgRole::ReadOnly,
        }
    }

    pub fn with_group_role(mut self, group: impl Into<String>, role: PgRole) -> Self {
        self.group_roles.insert(group.into(), role);
        self
    }

    pub fn with_default_role(mut self, role: PgRole) -> Self {
        self.default_role = role;
        self
    }

    pub fn add_user(&mut self, user: impl Into<String>, password: impl Into<String>, role: PgRole) {
        let user = user.into();
        self.users.insert(
            user.clone(),
            StaticUser {
                password: password.into(),
                role,
                tenant: None,
                claims: BTreeMap::new(),
                table_scopes: Vec::new(),
                index_scopes: Vec::new(),
                groups: Vec::new(),
                service_class: None,
            },
        );
    }

    pub fn with_user(
        mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        role: PgRole,
    ) -> Self {
        self.add_user(user, password, role);
        self
    }

    pub fn with_user_identity(
        mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        identity: AuthenticatedIdentity,
    ) -> Self {
        let user = user.into();
        let mut claims = identity.claims;
        if let Some(tenant) = &identity.tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        self.users.insert(
            user,
            StaticUser {
                password: password.into(),
                role: identity.role,
                tenant: identity.tenant,
                claims,
                table_scopes: identity.table_scopes,
                index_scopes: identity.index_scopes,
                groups: Vec::new(),
                service_class: identity.service_class,
            },
        );
        self
    }

    pub fn with_user_groups<I, S>(
        mut self,
        user: impl Into<String>,
        password: impl Into<String>,
        groups: I,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let user = user.into();
        let groups: Vec<String> = groups.into_iter().map(Into::into).collect();
        self.users.insert(
            user,
            StaticUser {
                password: password.into(),
                role: self.default_role,
                tenant: None,
                claims: BTreeMap::new(),
                table_scopes: Vec::new(),
                index_scopes: Vec::new(),
                groups,
                service_class: None,
            },
        );
        self
    }

    pub fn user_count(&self) -> usize {
        self.users.len()
    }
}

impl Default for StaticAuthenticator {
    fn default() -> Self {
        Self::new()
    }
}

impl PasswordAuthenticator for StaticAuthenticator {
    fn authenticate(&self, user: &str, password: &str) -> Result<AuthenticatedIdentity, AuthError> {
        let Some(record) = self.users.get(user) else {
            // Compare against a fixed dummy to reduce timing differences.
            let _ = password.as_bytes().ct_eq(b"invalid-dummy-password");
            return Err(AuthError::InvalidCredentials);
        };
        let expected = record.password.as_bytes();
        let provided = password.as_bytes();
        let equal = expected.len() == provided.len() && bool::from(expected.ct_eq(provided));
        if !equal {
            return Err(AuthError::InvalidCredentials);
        }
        let role = if record.groups.is_empty() {
            record.role
        } else {
            resolve_group_role(&record.groups, &self.group_roles, record.role)
        };
        let mut claims = record.claims.clone();
        if !record.groups.is_empty() {
            claims.insert("groups".to_string(), record.groups.join(","));
        }
        if let Some(class) = &record.service_class {
            claims.insert("service_class".to_string(), class.clone());
        }
        Ok(AuthenticatedIdentity {
            user: record.user_name(user),
            role,
            tenant: record
                .tenant
                .clone()
                .or_else(|| claims.get("tenant").cloned()),
            claims,
            table_scopes: record.table_scopes.clone(),
            index_scopes: record.index_scopes.clone(),
            service_class: record.service_class.clone(),
        })
    }

    fn method(&self) -> &'static str {
        "static_password"
    }
}

impl StaticUser {
    fn user_name(&self, user: &str) -> String {
        user.to_string()
    }
}

/// LDAP v3 simple-bind authenticator over std TCP with static group/role mapping.
#[derive(Debug, Clone)]
pub struct LdapConfig {
    /// `host:port` of the LDAP directory (plain TCP only).
    pub server: String,
    /// Bind DN template; `{user}` and `{base_dn}` are substituted.
    pub bind_dn_template: String,
    pub base_dn: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    /// Static group membership per user (LDAP search is intentionally out of scope).
    pub user_groups: BTreeMap<String, Vec<String>>,
    /// Group to role mapping applied to the groups of an authenticated user.
    pub group_roles: BTreeMap<String, PgRole>,
    /// Optional group to tenant mapping (lexicographically first matching group wins).
    pub group_tenants: BTreeMap<String, String>,
    pub default_role: PgRole,
    pub service_class: Option<String>,
}

impl Default for LdapConfig {
    fn default() -> Self {
        Self {
            server: String::new(),
            bind_dn_template: "uid={user},{base_dn}".to_string(),
            base_dn: String::new(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(5),
            user_groups: BTreeMap::new(),
            group_roles: BTreeMap::new(),
            group_tenants: BTreeMap::new(),
            default_role: PgRole::ReadOnly,
            service_class: None,
        }
    }
}

impl LdapConfig {
    pub fn new(server: impl Into<String>, base_dn: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            base_dn: base_dn.into(),
            ..Self::default()
        }
    }

    pub fn with_bind_template(mut self, template: impl Into<String>) -> Self {
        self.bind_dn_template = template.into();
        self
    }

    pub fn with_group_membership<I, S>(mut self, user: impl Into<String>, groups: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.user_groups
            .insert(user.into(), groups.into_iter().map(Into::into).collect());
        self
    }

    pub fn with_group_role(mut self, group: impl Into<String>, role: PgRole) -> Self {
        self.group_roles.insert(group.into(), role);
        self
    }

    pub fn with_group_tenant(
        mut self,
        group: impl Into<String>,
        tenant: impl Into<String>,
    ) -> Self {
        self.group_tenants.insert(group.into(), tenant.into());
        self
    }

    pub fn with_default_role(mut self, role: PgRole) -> Self {
        self.default_role = role;
        self
    }

    pub fn with_service_class(mut self, class: impl Into<String>) -> Self {
        self.service_class = Some(class.into());
        self
    }
}

pub struct LdapAuthenticator {
    config: LdapConfig,
}

impl std::fmt::Debug for LdapAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LdapAuthenticator")
            .field("server", &self.config.server)
            .field("base_dn", &self.config.base_dn)
            .field("default_role", &self.config.default_role)
            .finish()
    }
}

impl LdapAuthenticator {
    pub fn new(config: LdapConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &LdapConfig {
        &self.config
    }

    fn bind_dn(&self, user: &str) -> String {
        self.config
            .bind_dn_template
            .replace("{user}", user)
            .replace("{base_dn}", &self.config.base_dn)
    }
}

impl PasswordAuthenticator for LdapAuthenticator {
    fn authenticate(&self, user: &str, password: &str) -> Result<AuthenticatedIdentity, AuthError> {
        if user.is_empty() || user.contains('\0') {
            return Err(AuthError::Malformed("invalid LDAP username".to_string()));
        }
        if password.is_empty() {
            // LDAP unauthenticated bind is not accepted.
            return Err(AuthError::InvalidCredentials);
        }
        if self.config.server.is_empty() {
            return Err(AuthError::Unavailable(
                "LDAP server not configured".to_string(),
            ));
        }
        let bind_dn = self.bind_dn(user);
        let request = encode_bind_request(1, 3, &bind_dn, password);
        let addr = self
            .config
            .server
            .to_socket_addrs()
            .map_err(|e| AuthError::Unavailable(format!("resolve {}: {e}", self.config.server)))?
            .next()
            .ok_or_else(|| {
                AuthError::Unavailable("LDAP server resolved to no addresses".to_string())
            })?;
        let mut stream = TcpStream::connect_timeout(&addr, self.config.connect_timeout)
            .map_err(|e| AuthError::Unavailable(format!("connect {}: {e}", self.config.server)))?;
        let _ = stream.set_read_timeout(Some(self.config.io_timeout));
        let _ = stream.set_write_timeout(Some(self.config.io_timeout));
        stream
            .write_all(&request)
            .map_err(|e| AuthError::Unavailable(format!("LDAP write: {e}")))?;
        stream
            .flush()
            .map_err(|e| AuthError::Unavailable(format!("LDAP flush: {e}")))?;
        let response = read_ldap_message(&mut stream)?;
        let result_code = parse_bind_response(&response)?;
        match result_code {
            0 => {}
            49 => return Err(AuthError::InvalidCredentials),
            other => {
                return Err(AuthError::Denied(format!(
                    "LDAP bind failed with result code {other}"
                )))
            }
        }

        let groups = self
            .config
            .user_groups
            .get(user)
            .cloned()
            .unwrap_or_default();
        let role = resolve_group_role(&groups, &self.config.group_roles, self.config.default_role);
        let tenant = groups
            .iter()
            .filter_map(|group| self.config.group_tenants.get(group))
            .min()
            .cloned();
        let mut claims = BTreeMap::new();
        if let Some(tenant) = &tenant {
            claims.insert("tenant".to_string(), tenant.clone());
        }
        if !groups.is_empty() {
            claims.insert("groups".to_string(), groups.join(","));
        }
        if let Some(class) = &self.config.service_class {
            claims.insert("service_class".to_string(), class.clone());
        }
        Ok(AuthenticatedIdentity {
            user: user.to_string(),
            role,
            tenant,
            claims,
            table_scopes: Vec::new(),
            index_scopes: Vec::new(),
            service_class: self.config.service_class.clone(),
        })
    }

    fn method(&self) -> &'static str {
        "ldap"
    }
}

fn encode_ber_len(len: usize, out: &mut Vec<u8>) {
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xFF {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xFF) as u8);
    }
}

fn ber_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(content.len() + 4);
    out.push(tag);
    encode_ber_len(content.len(), &mut out);
    out.extend_from_slice(content);
    out
}

/// Encodes an LDAP v3 BindRequest message with simple authentication.
pub fn encode_bind_request(message_id: i32, version: i32, dn: &str, password: &str) -> Vec<u8> {
    let mut bind = Vec::new();
    bind.extend_from_slice(&ber_tlv(0x02, &[version as u8]));
    bind.extend_from_slice(&ber_tlv(0x04, dn.as_bytes()));
    bind.extend_from_slice(&ber_tlv(0x80, password.as_bytes()));
    let bind_op = ber_tlv(0x60, &bind);
    let mut message = Vec::new();
    let mut id_bytes = Vec::new();
    let mut id = message_id;
    if id == 0 {
        id_bytes.push(0);
    } else {
        while id > 0 {
            id_bytes.push((id & 0xFF) as u8);
            id >>= 8;
        }
        id_bytes.reverse();
        if id_bytes[0] & 0x80 != 0 {
            id_bytes.insert(0, 0);
        }
    }
    message.extend_from_slice(&ber_tlv(0x02, &id_bytes));
    message.extend_from_slice(&bind_op);
    ber_tlv(0x30, &message)
}

fn read_ber_len(reader: &mut impl Read) -> Result<usize, AuthError> {
    let mut first = [0u8; 1];
    reader
        .read_exact(&mut first)
        .map_err(|e| AuthError::Unavailable(format!("LDAP read: {e}")))?;
    let b = first[0];
    if b & 0x80 == 0 {
        return Ok(b as usize);
    }
    let count = (b & 0x7F) as usize;
    if count == 0 || count > 4 {
        return Err(AuthError::Malformed("unsupported BER length".to_string()));
    }
    let mut bytes = vec![0u8; count];
    reader
        .read_exact(&mut bytes)
        .map_err(|e| AuthError::Unavailable(format!("LDAP read: {e}")))?;
    let mut len = 0usize;
    for byte in bytes {
        len = (len << 8) | byte as usize;
    }
    Ok(len)
}

fn read_ldap_message(reader: &mut impl Read) -> Result<Vec<u8>, AuthError> {
    let mut tag = [0u8; 1];
    reader
        .read_exact(&mut tag)
        .map_err(|e| AuthError::Unavailable(format!("LDAP read: {e}")))?;
    if tag[0] != 0x30 {
        return Err(AuthError::Malformed(format!(
            "expected LDAP message SEQUENCE, got tag 0x{:02x}",
            tag[0]
        )));
    }
    let len = read_ber_len(reader)?;
    if len > 1_048_576 {
        return Err(AuthError::Malformed("LDAP message too large".to_string()));
    }
    let mut body = vec![0u8; len];
    reader
        .read_exact(&mut body)
        .map_err(|e| AuthError::Unavailable(format!("LDAP read: {e}")))?;
    Ok(body)
}

fn parse_tlv<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<(u8, &'a [u8]), AuthError> {
    if *pos + 2 > bytes.len() {
        return Err(AuthError::Malformed("truncated BER TLV".to_string()));
    }
    let tag = bytes[*pos];
    *pos += 1;
    let first = bytes[*pos];
    *pos += 1;
    let len = if first & 0x80 == 0 {
        first as usize
    } else {
        let count = (first & 0x7F) as usize;
        if count == 0 || count > 4 || *pos + count > bytes.len() {
            return Err(AuthError::Malformed("invalid BER length".to_string()));
        }
        let mut len = 0usize;
        for _ in 0..count {
            len = (len << 8) | bytes[*pos] as usize;
            *pos += 1;
        }
        len
    };
    if *pos + len > bytes.len() {
        return Err(AuthError::Malformed("truncated BER content".to_string()));
    }
    let content = &bytes[*pos..*pos + len];
    *pos += len;
    Ok((tag, content))
}

/// Parses an LDAPMessage body and returns the BindResponse resultCode.
pub fn parse_bind_response(body: &[u8]) -> Result<u32, AuthError> {
    let mut pos = 0usize;
    let (tag, _) = parse_tlv(body, &mut pos)?;
    if tag != 0x02 {
        return Err(AuthError::Malformed(
            "LDAP response missing messageID".to_string(),
        ));
    }
    let (op_tag, op_content) = parse_tlv(body, &mut pos)?;
    if op_tag != 0x61 {
        return Err(AuthError::Malformed(format!(
            "expected BindResponse tag 0x61, got 0x{op_tag:02x}"
        )));
    }
    let mut inner = 0usize;
    let (result_tag, result) = parse_tlv(op_content, &mut inner)?;
    if result_tag != 0x0A || result.is_empty() {
        return Err(AuthError::Malformed(
            "BindResponse missing resultCode".to_string(),
        ));
    }
    let mut code = 0u32;
    for byte in result {
        code = (code << 8) | *byte as u32;
    }
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn static_authenticator_maps_groups_to_highest_role_and_tenant() {
        let auth = StaticAuthenticator::new()
            .with_default_role(PgRole::ReadOnly)
            .with_group_role("readers", PgRole::ReadOnly)
            .with_group_role("editors", PgRole::ReadWrite)
            .with_group_role("admins", PgRole::Admin)
            .with_user_groups("alice", "pw1", ["readers", "editors"])
            .with_user_groups("root", "pw2", ["admins"]);
        let identity = auth.authenticate("alice", "pw1").unwrap();
        assert_eq!(identity.role, PgRole::ReadWrite);
        assert_eq!(
            identity.claims.get("groups").map(String::as_str),
            Some("readers,editors")
        );
        assert_eq!(
            auth.authenticate("root", "pw2").unwrap().role,
            PgRole::Admin
        );
        assert_eq!(
            auth.authenticate("alice", "wrong").unwrap_err(),
            AuthError::InvalidCredentials
        );
        assert_eq!(
            auth.authenticate("missing", "pw1").unwrap_err(),
            AuthError::InvalidCredentials
        );
        assert_eq!(auth.method(), "static_password");
        assert_eq!(auth.user_count(), 2);
        assert!(!format!("{auth:?}").contains("pw1"));
    }

    #[test]
    fn ldap_simple_bind_and_group_mapping_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let msg = read_ldap_message(&mut stream).unwrap();
                let mut pos = 0usize;
                parse_tlv(&msg, &mut pos).unwrap(); // messageID
                let (tag, content) = parse_tlv(&msg, &mut pos).unwrap();
                assert_eq!(tag, 0x60);
                let mut p = 0usize;
                let (_, version) = parse_tlv(content, &mut p).unwrap();
                assert_eq!(version, &[3]);
                let (_, dn) = parse_tlv(content, &mut p).unwrap();
                let (pwd_tag, pwd) = parse_tlv(content, &mut p).unwrap();
                assert_eq!(pwd_tag, 0x80);
                let code: u8 = if dn == b"uid=alice,dc=example,dc=org" && pwd == b"secret" {
                    0
                } else {
                    49
                };
                let bind_resp = ber_tlv(0x61, &[0x0a, 0x01, code, 0x04, 0x00, 0x04, 0x00]);
                let mut message = ber_tlv(0x02, &[1]);
                message.extend_from_slice(&bind_resp);
                let response = ber_tlv(0x30, &message);
                stream.write_all(&response).unwrap();
            }
        });
        let config = LdapConfig::new(addr.to_string(), "dc=example,dc=org")
            .with_group_membership("alice", ["devs", "ops"])
            .with_group_role("devs", PgRole::ReadWrite)
            .with_group_role("ops", PgRole::Admin)
            .with_group_tenant("devs", "acme")
            .with_service_class("high");
        let ldap = LdapAuthenticator::new(config);
        let identity = ldap.authenticate("alice", "secret").unwrap();
        assert_eq!(identity.user, "alice");
        assert_eq!(identity.role, PgRole::Admin);
        assert_eq!(identity.tenant.as_deref(), Some("acme"));
        assert_eq!(
            identity.claims.get("groups").map(String::as_str),
            Some("devs,ops")
        );
        assert_eq!(identity.service_class.as_deref(), Some("high"));
        assert_eq!(
            ldap.authenticate("alice", "bad").unwrap_err(),
            AuthError::InvalidCredentials
        );
        assert_eq!(
            ldap.authenticate("alice", "").unwrap_err(),
            AuthError::InvalidCredentials
        );
        server.join().unwrap();

        let bind = encode_bind_request(1, 3, "uid=alice,dc=example,dc=org", "secret");
        assert_eq!(bind[0], 0x30);
        assert!(parse_bind_response(&[0x02, 0x01, 0x01, 0x61, 0x02, 0x0a, 0x00]).is_err());
    }
}
