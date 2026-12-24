//! Pluggable password authenticators plus an LDAP v3 client subset.
//!
//! LDAP subset implemented here: LDAP v3 simple bind, StartTLS/LDAPS via `rustls`,
//! and a search/bind-or-search group lookup subset (BER-encoded BindRequest,
//! ExtendedRequest StartTLS, SearchRequest equality/present filters, and
//! SearchResultEntry/Done parsing). No SASL, referrals, password modification, or
//! complex filters are implemented. Static `user_groups` mapping remains supported;
//! directory groups/attributes map to roles/tenant via `group_roles`/`group_tenants`.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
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

/// LDAP transport security mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LdapTlsMode {
    /// Plain TCP (legacy default; test/dev only).
    Plain,
    /// Plain TCP then LDAP ExtendedOperation StartTLS before bind/search.
    StartTls,
    /// TLS immediately after TCP connect (LDAPS).
    Ldaps,
}

/// LDAP v3 authenticator configuration (simple bind + optional StartTLS/LDAPS/search).
#[derive(Debug, Clone)]
pub struct LdapConfig {
    /// `host:port` of the LDAP directory.
    pub server: String,
    /// Bind DN template for direct simple bind; `{user}` and `{base_dn}` are substituted.
    pub bind_dn_template: String,
    pub base_dn: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    /// Static group membership per user (merged with directory-discovered groups).
    pub user_groups: BTreeMap<String, Vec<String>>,
    /// Group to role mapping applied to the groups of an authenticated user.
    pub group_roles: BTreeMap<String, PgRole>,
    /// Optional group to tenant mapping (lexicographically first matching group wins).
    pub group_tenants: BTreeMap<String, String>,
    pub default_role: PgRole,
    pub service_class: Option<String>,
    /// Transport security mode (default `Plain` for backwards compatibility).
    pub tls_mode: LdapTlsMode,
    /// TLS server name for certificate verification/SNI (defaults to the `server` host).
    pub tls_server_name: Option<String>,
    /// rustls client configuration hook (trusted CA and/or custom certificate verifier).
    pub tls_client_config: Option<Arc<rustls::ClientConfig>>,
    /// Optional service-account DN used to bind for user/group search.
    pub search_bind_dn: Option<String>,
    /// Service-account password (must be non-empty when `search_bind_dn` is set).
    pub search_bind_password: Option<String>,
    /// If non-empty, search for the user entry under this base instead of direct bind.
    pub user_search_base: String,
    /// User search filter template; `{user}` and `{base_dn}` are filter-escaped.
    pub user_search_filter: String,
    /// Attribute on the user entry listing groups (e.g. `memberOf`).
    pub user_groups_attribute: String,
    /// If non-empty, perform a group search under this base after user bind.
    pub group_search_base: String,
    /// Group search filter template; `{dn}`, `{user}`, `{base_dn}` are filter-escaped.
    pub group_search_filter: String,
    /// Attribute on group entries holding the group name (or `dn` to use the entry DN).
    pub group_attribute: String,
    /// Optional user-entry attribute providing the tenant (takes precedence over group map).
    pub tenant_attribute: Option<String>,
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
            tls_mode: LdapTlsMode::Plain,
            tls_server_name: None,
            tls_client_config: None,
            search_bind_dn: None,
            search_bind_password: None,
            user_search_base: String::new(),
            user_search_filter: "(uid={user})".to_string(),
            user_groups_attribute: "memberOf".to_string(),
            group_search_base: String::new(),
            group_search_filter: "(member={dn})".to_string(),
            group_attribute: "cn".to_string(),
            tenant_attribute: None,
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

    /// Enables StartTLS with the supplied rustls client config.
    pub fn with_starttls(mut self, tls_config: Arc<rustls::ClientConfig>) -> Self {
        self.tls_mode = LdapTlsMode::StartTls;
        self.tls_client_config = Some(tls_config);
        self
    }

    /// Enables LDAPS (TLS from connect) with the supplied rustls client config.
    pub fn with_ldaps(mut self, tls_config: Arc<rustls::ClientConfig>) -> Self {
        self.tls_mode = LdapTlsMode::Ldaps;
        self.tls_client_config = Some(tls_config);
        self
    }

    pub fn with_tls_mode(
        mut self,
        mode: LdapTlsMode,
        tls_config: Option<Arc<rustls::ClientConfig>>,
    ) -> Self {
        self.tls_mode = mode;
        self.tls_client_config = tls_config;
        self
    }

    pub fn with_tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn with_io_timeout(mut self, timeout: Duration) -> Self {
        self.io_timeout = timeout;
        self
    }

    pub fn with_search_bind(mut self, dn: impl Into<String>, password: impl Into<String>) -> Self {
        self.search_bind_dn = Some(dn.into());
        self.search_bind_password = Some(password.into());
        self
    }

    pub fn with_user_search(mut self, base: impl Into<String>, filter: impl Into<String>) -> Self {
        self.user_search_base = base.into();
        self.user_search_filter = filter.into();
        self
    }

    pub fn with_user_groups_attribute(mut self, attribute: impl Into<String>) -> Self {
        self.user_groups_attribute = attribute.into();
        self
    }

    pub fn with_group_search(
        mut self,
        base: impl Into<String>,
        filter: impl Into<String>,
        attribute: impl Into<String>,
    ) -> Self {
        self.group_search_base = base.into();
        self.group_search_filter = filter.into();
        self.group_attribute = attribute.into();
        self
    }

    pub fn with_tenant_attribute(mut self, attribute: impl Into<String>) -> Self {
        self.tenant_attribute = Some(attribute.into());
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

struct LdapResult {
    code: u32,
    diagnostic: String,
}

struct LdapEntry {
    dn: String,
    attributes: BTreeMap<String, Vec<String>>,
}

impl LdapEntry {
    fn values(&self, attribute: &str) -> &[String] {
        self.attributes
            .get(&attribute.to_ascii_lowercase())
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

enum LdapStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Read for LdapStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            LdapStream::Plain(stream) => stream.read(buf),
            LdapStream::Tls(stream) => stream.read(buf),
        }
    }
}

impl Write for LdapStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            LdapStream::Plain(stream) => stream.write(buf),
            LdapStream::Tls(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            LdapStream::Plain(stream) => stream.flush(),
            LdapStream::Tls(stream) => stream.flush(),
        }
    }
}

struct LdapConnection {
    stream: LdapStream,
    next_id: i32,
}

impl LdapConnection {
    fn new(stream: LdapStream, next_id: i32) -> Self {
        Self { stream, next_id }
    }

    fn alloc_id(&mut self) -> i32 {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1).max(1);
        id
    }

    fn send(&mut self, request: &[u8]) -> Result<(), AuthError> {
        self.stream
            .write_all(request)
            .map_err(|e| AuthError::Unavailable(format!("LDAP write: {e}")))?;
        self.stream
            .flush()
            .map_err(|e| AuthError::Unavailable(format!("LDAP flush: {e}")))
    }

    fn bind(&mut self, dn: &str, password: &str) -> Result<LdapResult, AuthError> {
        let id = self.alloc_id();
        let request = encode_bind_request(id, 3, dn, password);
        self.send(&request)?;
        let response = read_ldap_message(&mut self.stream)?;
        parse_result(&response, 0x61)
    }

    fn search(
        &mut self,
        base: &str,
        filter: &str,
        size_limit: u32,
        attributes: &[&str],
    ) -> Result<Vec<LdapEntry>, AuthError> {
        let id = self.alloc_id();
        let request = encode_search_request(id, base, filter, size_limit, attributes)?;
        self.send(&request)?;
        let mut entries = Vec::new();
        loop {
            let body = read_ldap_message(&mut self.stream)?;
            let mut pos = 0usize;
            let (id_tag, _) = parse_tlv(&body, &mut pos)?;
            if id_tag != 0x02 {
                return Err(AuthError::Malformed(
                    "LDAP search response missing messageID".to_string(),
                ));
            }
            let (op_tag, op_content) = parse_tlv(&body, &mut pos)?;
            match op_tag {
                0x64 => {
                    entries.push(parse_search_entry(op_content)?);
                    if entries.len() > 1024 {
                        return Err(AuthError::Denied(
                            "LDAP search returned too many entries".to_string(),
                        ));
                    }
                }
                0x65 => {
                    let result = parse_result_from_content(op_content)?;
                    if result.code != 0 {
                        let diag = if result.diagnostic.is_empty() {
                            String::new()
                        } else {
                            format!(": {}", result.diagnostic)
                        };
                        return Err(AuthError::Denied(format!(
                            "LDAP search failed with result code {}{}",
                            result.code, diag
                        )));
                    }
                    return Ok(entries);
                }
                0x73 => {
                    // SearchResultReference is ignored; referrals are never followed.
                }
                other => {
                    return Err(AuthError::Malformed(format!(
                        "unexpected LDAP search response tag 0x{other:02x}"
                    )))
                }
            }
        }
    }
}

impl LdapAuthenticator {
    fn resolve_server_addr(&self) -> Result<std::net::SocketAddr, AuthError> {
        self.config
            .server
            .to_socket_addrs()
            .map_err(|e| AuthError::Unavailable(format!("resolve {}: {e}", self.config.server)))?
            .next()
            .ok_or_else(|| {
                AuthError::Unavailable("LDAP server resolved to no addresses".to_string())
            })
    }

    fn wrap_tls(&self, tcp: TcpStream) -> Result<LdapStream, AuthError> {
        let tls_config = self.config.tls_client_config.clone().ok_or_else(|| {
            AuthError::Unavailable(
                "LDAP TLS requires tls_client_config (use load_client_tls_config with a trusted CA)"
                    .to_string(),
            )
        })?;
        let name = self
            .config
            .tls_server_name
            .clone()
            .unwrap_or_else(|| server_host(&self.config.server));
        let server_name = rustls::pki_types::ServerName::try_from(name.clone()).map_err(|e| {
            AuthError::Malformed(format!("invalid LDAP TLS server name {name:?}: {e}"))
        })?;
        let conn = rustls::ClientConnection::new(tls_config, server_name)
            .map_err(|e| AuthError::Unavailable(format!("LDAP TLS setup: {e}")))?;
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        {
            let rustls::StreamOwned { conn, sock } = &mut tls;
            conn.complete_io(sock)
                .map_err(|e| AuthError::Unavailable(format!("LDAP TLS handshake: {e}")))?;
        }
        Ok(LdapStream::Tls(Box::new(tls)))
    }

    fn open_connection(&self) -> Result<LdapConnection, AuthError> {
        let addr = self.resolve_server_addr()?;
        let tcp = TcpStream::connect_timeout(&addr, self.config.connect_timeout)
            .map_err(|e| AuthError::Unavailable(format!("connect {}: {e}", self.config.server)))?;
        let _ = tcp.set_read_timeout(Some(self.config.io_timeout));
        let _ = tcp.set_write_timeout(Some(self.config.io_timeout));
        match self.config.tls_mode {
            LdapTlsMode::Plain => Ok(LdapConnection::new(LdapStream::Plain(tcp), 1)),
            LdapTlsMode::Ldaps => Ok(LdapConnection::new(self.wrap_tls(tcp)?, 1)),
            LdapTlsMode::StartTls => {
                let mut conn = LdapConnection::new(LdapStream::Plain(tcp), 1);
                let id = conn.alloc_id();
                let request = encode_starttls_request(id);
                conn.send(&request)?;
                let response = read_ldap_message(&mut conn.stream)?;
                let result = parse_result(&response, 0x78)?;
                if result.code != 0 {
                    let diag = if result.diagnostic.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", result.diagnostic)
                    };
                    return Err(AuthError::Unavailable(format!(
                        "LDAP StartTLS failed with result code {}{}",
                        result.code, diag
                    )));
                }
                let next_id = conn.next_id;
                let LdapStream::Plain(tcp) = conn.stream else {
                    return Err(AuthError::Malformed(
                        "internal LDAP state error before StartTLS".to_string(),
                    ));
                };
                let tls_stream = self.wrap_tls(tcp)?;
                Ok(LdapConnection::new(tls_stream, next_id))
            }
        }
    }

    fn check_bind(&self, result: LdapResult, context: &str) -> Result<(), AuthError> {
        match result.code {
            0 => Ok(()),
            49 => Err(AuthError::InvalidCredentials),
            other => {
                let diag = if result.diagnostic.is_empty() {
                    String::new()
                } else {
                    format!(": {}", result.diagnostic)
                };
                Err(AuthError::Denied(format!(
                    "{context} failed with result code {other}{diag}"
                )))
            }
        }
    }

    fn search_bind_credentials(&self) -> Result<Option<(String, String)>, AuthError> {
        match &self.config.search_bind_dn {
            Some(dn) => {
                let password = self.config.search_bind_password.clone().unwrap_or_default();
                if password.is_empty() {
                    return Err(AuthError::Unavailable(
                        "LDAP search_bind_dn requires a non-empty search_bind_password".to_string(),
                    ));
                }
                Ok(Some((dn.clone(), password)))
            }
            None => Ok(None),
        }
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
        let mut conn = self.open_connection()?;
        let search_credentials = self.search_bind_credentials()?;

        let mut user_entry = None;
        let user_dn = if !self.config.user_search_base.is_empty() {
            match &search_credentials {
                Some((dn, secret)) => {
                    let result = conn.bind(dn, secret)?;
                    if result.code != 0 {
                        let diag = if result.diagnostic.is_empty() {
                            String::new()
                        } else {
                            format!(": {}", result.diagnostic)
                        };
                        return Err(AuthError::Denied(format!(
                            "LDAP search bind failed with result code {}{diag}",
                            result.code
                        )));
                    }
                }
                None => {
                    let result = conn.bind("", "")?;
                    if result.code != 0 {
                        let diag = if result.diagnostic.is_empty() {
                            String::new()
                        } else {
                            format!(": {}", result.diagnostic)
                        };
                        return Err(AuthError::Denied(format!(
                            "LDAP anonymous search bind failed with result code {}{diag}",
                            result.code
                        )));
                    }
                }
            }
            let filter = expand_filter(
                &self.config.user_search_filter,
                &[
                    ("{user}", &escape_filter_value(user)),
                    ("{base_dn}", &escape_filter_value(&self.config.base_dn)),
                ],
            );
            let entries = conn.search(&self.config.user_search_base, &filter, 2, &[])?;
            match entries.len() {
                0 => return Err(AuthError::InvalidCredentials),
                1 => {
                    let entry = entries.into_iter().next().unwrap();
                    let dn = entry.dn.clone();
                    user_entry = Some(entry);
                    dn
                }
                _ => {
                    return Err(AuthError::Denied(
                        "LDAP user search returned multiple entries".to_string(),
                    ))
                }
            }
        } else {
            self.bind_dn(user)
        };

        let result = conn.bind(&user_dn, password)?;
        match result.code {
            0 => {}
            49 => return Err(AuthError::InvalidCredentials),
            other => {
                let diag = if result.diagnostic.is_empty() {
                    String::new()
                } else {
                    format!(": {}", result.diagnostic)
                };
                return Err(AuthError::Denied(format!(
                    "LDAP bind failed with result code {other}{diag}"
                )));
            }
        }

        let mut groups = self
            .config
            .user_groups
            .get(user)
            .cloned()
            .unwrap_or_default();
        if let Some(entry) = &user_entry {
            for group in entry.values(&self.config.user_groups_attribute) {
                if !group.is_empty() && !groups.contains(group) {
                    groups.push(group.clone());
                }
            }
        }
        if !self.config.group_search_base.is_empty() {
            if let Some((dn, secret)) = &search_credentials {
                self.check_bind(conn.bind(dn, secret)?, "LDAP group search bind")?;
            }
            let filter = expand_filter(
                &self.config.group_search_filter,
                &[
                    ("{dn}", &escape_filter_value(&user_dn)),
                    ("{user}", &escape_filter_value(user)),
                    ("{base_dn}", &escape_filter_value(&self.config.base_dn)),
                ],
            );
            let attribute = self.config.group_attribute.as_str();
            let entries =
                conn.search(&self.config.group_search_base, &filter, 1000, &[attribute])?;
            for entry in entries {
                let values = entry.values(attribute);
                if values.is_empty() {
                    if attribute.eq_ignore_ascii_case("dn") {
                        if !groups.contains(&entry.dn) {
                            groups.push(entry.dn);
                        }
                    }
                } else {
                    for group in values {
                        if !group.is_empty() && !groups.contains(group) {
                            groups.push(group.clone());
                        }
                    }
                }
            }
        }

        let role = resolve_group_role(&groups, &self.config.group_roles, self.config.default_role);
        let tenant_from_attribute = self.config.tenant_attribute.as_ref().and_then(|attribute| {
            user_entry
                .as_ref()
                .and_then(|entry| entry.values(attribute).first().cloned())
                .filter(|tenant| !tenant.is_empty())
        });
        let tenant = tenant_from_attribute.or_else(|| {
            groups
                .iter()
                .filter_map(|group| self.config.group_tenants.get(group))
                .min()
                .cloned()
        });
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

fn server_host(server: &str) -> String {
    if let Some(rest) = server.strip_prefix('[') {
        if let Some((host, _)) = rest.split_once(']') {
            return host.to_string();
        }
    }
    match server.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty() && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) =>
        {
            host.to_string()
        }
        _ => server.to_string(),
    }
}

fn encode_ber_integer(value: u32) -> Vec<u8> {
    if value == 0 {
        return vec![0];
    }
    let mut bytes = value.to_be_bytes().to_vec();
    while bytes.len() > 1 && bytes[0] == 0 {
        bytes.remove(0);
    }
    if bytes[0] & 0x80 != 0 {
        bytes.insert(0, 0);
    }
    bytes
}

fn ldap_message(message_id: i32, op: &[u8]) -> Vec<u8> {
    let mut message = Vec::new();
    let id_bytes = encode_ber_integer(message_id.max(0) as u32);
    message.extend_from_slice(&ber_tlv(0x02, &id_bytes));
    message.extend_from_slice(op);
    ber_tlv(0x30, &message)
}

/// Encodes an LDAP v3 StartTLS ExtendedRequest message.
pub fn encode_starttls_request(message_id: i32) -> Vec<u8> {
    let op = ber_tlv(0x77, &ber_tlv(0x80, b"1.3.6.1.4.1.1466.20037"));
    ldap_message(message_id, &op)
}

fn encode_filter(filter: &str) -> Result<Vec<u8>, AuthError> {
    let trimmed = filter.trim();
    if trimmed.len() < 3 || !trimmed.starts_with('(') || !trimmed.ends_with(')') {
        return Err(AuthError::Malformed(format!(
            "unsupported LDAP filter {filter:?}"
        )));
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    if inner.contains(['(', ')']) {
        return Err(AuthError::Malformed(format!(
            "unsupported compound LDAP filter {filter:?}"
        )));
    }
    let (attribute, value) = inner
        .split_once('=')
        .ok_or_else(|| AuthError::Malformed(format!("unsupported LDAP filter {filter:?}")))?;
    let attribute = attribute.trim();
    if attribute.is_empty()
        || !attribute
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b';' | b'_'))
    {
        return Err(AuthError::Malformed(format!(
            "invalid LDAP filter attribute {attribute:?}"
        )));
    }
    if value == "*" {
        return Ok(ber_tlv(0x87, attribute.as_bytes()));
    }
    let decoded = decode_filter_value(value)?;
    let mut content = ber_tlv(0x04, attribute.as_bytes());
    content.extend_from_slice(&ber_tlv(0x04, &decoded));
    Ok(ber_tlv(0xA3, &content))
}

fn decode_filter_value(value: &str) -> Result<Vec<u8>, AuthError> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if i + 2 >= bytes.len() {
                return Err(AuthError::Malformed(
                    "invalid LDAP filter escape".to_string(),
                ));
            }
            let hi = filter_hex(bytes[i + 1])?;
            let lo = filter_hex(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(out)
}

fn filter_hex(byte: u8) -> Result<u8, AuthError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(AuthError::Malformed(
            "invalid LDAP filter escape".to_string(),
        )),
    }
}

fn escape_filter_value(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'\\' => out.push_str("\\5c"),
            b'*' => out.push_str("\\2a"),
            b'(' => out.push_str("\\28"),
            b')' => out.push_str("\\29"),
            0 => out.push_str("\\00"),
            b if b < 0x20 || b >= 0x7f => out.push_str(&format!("\\{b:02x}")),
            b => out.push(b as char),
        }
    }
    out
}

fn expand_filter(template: &str, replacements: &[(&str, &str)]) -> String {
    let mut out = String::new();
    let mut rest = template;
    'outer: while let Some(pos) = rest.find('{') {
        out.push_str(&rest[..pos]);
        let after = &rest[pos..];
        for (token, value) in replacements {
            if after.starts_with(token) {
                out.push_str(value);
                rest = &after[token.len()..];
                continue 'outer;
            }
        }
        out.push('{');
        rest = &after[1..];
    }
    out.push_str(rest);
    out
}

/// Encodes an LDAP v3 SearchRequest over the whole subtree with a simple filter.
pub fn encode_search_request(
    message_id: i32,
    base: &str,
    filter: &str,
    size_limit: u32,
    attributes: &[&str],
) -> Result<Vec<u8>, AuthError> {
    let filter_tlv = encode_filter(filter)?;
    let mut op = Vec::new();
    op.extend_from_slice(&ber_tlv(0x04, base.as_bytes()));
    op.extend_from_slice(&ber_tlv(0x0A, &[2])); // wholeSubtree
    op.extend_from_slice(&ber_tlv(0x0A, &[0])); // neverDerefAliases
    op.extend_from_slice(&ber_tlv(0x02, &encode_ber_integer(size_limit)));
    op.extend_from_slice(&ber_tlv(0x02, &[0])); // timeLimit (socket io_timeout applies)
    op.extend_from_slice(&ber_tlv(0x01, &[0])); // typesOnly false
    op.extend_from_slice(&filter_tlv);
    let mut attrs_body = Vec::new();
    for attribute in attributes {
        attrs_body.extend_from_slice(&ber_tlv(0x04, attribute.as_bytes()));
    }
    op.extend_from_slice(&ber_tlv(0x30, &attrs_body));
    let search_op = ber_tlv(0x63, &op);
    Ok(ldap_message(message_id, &search_op))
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

fn parse_result_from_content(content: &[u8]) -> Result<LdapResult, AuthError> {
    let mut pos = 0usize;
    let (result_tag, result) = parse_tlv(content, &mut pos)?;
    if result_tag != 0x0A || result.is_empty() {
        return Err(AuthError::Malformed(
            "LDAP response missing resultCode".to_string(),
        ));
    }
    let mut code = 0u32;
    for byte in result {
        code = (code << 8) | *byte as u32;
    }
    let mut diagnostic = String::new();
    if pos < content.len() {
        let (tag, _) = parse_tlv(content, &mut pos)?;
        if tag != 0x04 {
            return Err(AuthError::Malformed(
                "LDAP result missing matchedDN".to_string(),
            ));
        }
    }
    if pos < content.len() {
        let (tag, value) = parse_tlv(content, &mut pos)?;
        if tag == 0x04 {
            diagnostic = String::from_utf8_lossy(value).into_owned();
        }
    }
    Ok(LdapResult { code, diagnostic })
}

fn parse_result(body: &[u8], expected_tag: u8) -> Result<LdapResult, AuthError> {
    let mut pos = 0usize;
    let (tag, _) = parse_tlv(body, &mut pos)?;
    if tag != 0x02 {
        return Err(AuthError::Malformed(
            "LDAP response missing messageID".to_string(),
        ));
    }
    let (op_tag, op_content) = parse_tlv(body, &mut pos)?;
    if op_tag != expected_tag {
        return Err(AuthError::Malformed(format!(
            "expected LDAP response tag 0x{expected_tag:02x}, got 0x{op_tag:02x}"
        )));
    }
    parse_result_from_content(op_content)
}

fn parse_search_entry(content: &[u8]) -> Result<LdapEntry, AuthError> {
    let mut pos = 0usize;
    let (dn_tag, dn_bytes) = parse_tlv(content, &mut pos)?;
    if dn_tag != 0x04 {
        return Err(AuthError::Malformed(
            "LDAP search entry missing DN".to_string(),
        ));
    }
    let dn = String::from_utf8_lossy(dn_bytes).into_owned();
    let (attrs_tag, attrs) = parse_tlv(content, &mut pos)?;
    if attrs_tag != 0x30 {
        return Err(AuthError::Malformed(
            "LDAP search entry attributes not a SEQUENCE".to_string(),
        ));
    }
    let mut apos = 0usize;
    let mut attributes: BTreeMap<String, Vec<String>> = BTreeMap::new();
    while apos < attrs.len() {
        let (partial_tag, partial) = parse_tlv(attrs, &mut apos)?;
        if partial_tag != 0x30 {
            return Err(AuthError::Malformed(
                "LDAP attribute entry not a SEQUENCE".to_string(),
            ));
        }
        let mut ppos = 0usize;
        let (type_tag, type_bytes) = parse_tlv(partial, &mut ppos)?;
        if type_tag != 0x04 {
            return Err(AuthError::Malformed(
                "LDAP attribute missing type".to_string(),
            ));
        }
        let name = String::from_utf8_lossy(type_bytes).to_ascii_lowercase();
        let (vals_tag, vals) = parse_tlv(partial, &mut ppos)?;
        if vals_tag != 0x31 {
            return Err(AuthError::Malformed(
                "LDAP attribute values not a SET".to_string(),
            ));
        }
        let mut vpos = 0usize;
        let values = attributes.entry(name).or_default();
        while vpos < vals.len() {
            let (value_tag, value) = parse_tlv(vals, &mut vpos)?;
            if value_tag != 0x04 {
                return Err(AuthError::Malformed(
                    "LDAP attribute value not an OCTET STRING".to_string(),
                ));
            }
            values.push(String::from_utf8_lossy(value).into_owned());
        }
    }
    Ok(LdapEntry { dn, attributes })
}

/// Parses an LDAPMessage body and returns the BindResponse resultCode.
pub fn parse_bind_response(body: &[u8]) -> Result<u32, AuthError> {
    Ok(parse_result(body, 0x61)?.code)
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

    #[test]
    fn ldap_filter_escaping_round_trips_and_blocks_injection() {
        let escaped = escape_filter_value("a*(b)\\");
        assert_eq!(escaped, "a\\2a\\28b\\29\\5c");
        let filter = format!("(uid={})", escaped);
        let encoded = encode_filter(&filter).unwrap();
        assert_eq!(encoded[0], 0xA3);
        let mut pos = 0usize;
        let (tag, attr) = parse_tlv(&encoded, &mut pos).unwrap();
        assert_eq!(tag, 0xA3);
        let mut inner = 0usize;
        let (tag, attr_name) = parse_tlv(attr, &mut inner).unwrap();
        assert_eq!(tag, 0x04);
        let (tag, value) = parse_tlv(attr, &mut inner).unwrap();
        assert_eq!(tag, 0x04);
        assert_eq!(attr_name, b"uid");
        assert_eq!(value, b"a*(b)\\");
        assert!(encode_filter("(&(uid=a)(cn=b))").is_err());
        // Replacement values are inserted once, never re-expanded.
        let expanded = expand_filter(
            "(uid={user})",
            &[("{user}", "{base_dn}"), ("{base_dn}", "dc=example")],
        );
        assert_eq!(expanded, "(uid={base_dn})");
    }
}
