//! Pluggable password authenticators plus an LDAP v3 client subset.
//!
//! LDAP subset implemented here: LDAP v3 simple bind, StartTLS/LDAPS via `rustls`,
//! search/bind-or-search group lookup (BER-encoded BindRequest, ExtendedRequest
//! StartTLS, SearchRequest with equality/present/substring/>=/<= and AND/OR/NOT
//! compound filters, RFC 2696 paged results, optional bounded recursive anonymous
//! referral following with loop/hop limits, and SearchResultEntry/Done parsing).
//! SASL PLAIN bind is supported over StartTLS or LDAPS only; SASL EXTERNAL and
//! password modification are not implemented.
//! Static `user_groups` mapping remains supported; directory groups/attributes
//! map to roles/tenant via `group_roles`/`group_tenants`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use ring::digest;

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

#[derive(Clone)]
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

impl std::fmt::Debug for StaticUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticUser")
            .field("password", &"<redacted>")
            .field("role", &self.role)
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

/// Compares SHA-256 digests so timing is independent of password length.
fn password_matches(expected: &str, provided: &str) -> bool {
    let expected_hash = digest::digest(&digest::SHA256, expected.as_bytes());
    let provided_hash = digest::digest(&digest::SHA256, provided.as_bytes());
    let a = expected_hash.as_ref();
    let b = provided_hash.as_ref();
    let mut diff = 0u8;
    for idx in 0..a.len() {
        diff |= a[idx] ^ b[idx];
    }
    diff == 0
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
            let _ = password_matches("invalid-dummy-password", password);
            return Err(AuthError::InvalidCredentials);
        };
        if !password_matches(&record.password, password) {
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

/// Bind method used to authenticate directory users.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LdapBindMode {
    /// LDAP v3 simple bind (legacy default; requires TLS in production).
    #[default]
    Simple,
    /// SASL PLAIN bind (only accepted over StartTLS or LDAPS).
    SaslPlain,
}

/// LDAP v3 authenticator configuration (simple/SASL PLAIN bind + optional StartTLS/LDAPS/search).
#[derive(Clone)]
pub struct LdapConfig {
    /// `host:port` of the LDAP directory.
    pub server: String,
    /// Bind DN template for direct bind; `{user}` is RFC 4514-escaped and `{base_dn}` is substituted.
    pub bind_dn_template: String,
    /// User bind method (default simple; SASL PLAIN requires TLS).
    pub bind_mode: LdapBindMode,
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
    /// RFC 2696 paged-results page size; 0 disables paging.
    pub page_size: u32,
    /// Maximum total entries collected across all pages/searches (default 1024).
    pub max_search_entries: usize,
    /// Maximum pages followed in a paged search (default 64).
    pub max_search_pages: usize,
    /// Follow SearchResultReference referrals recursively up to bounded hop/loop
    /// limits (default false: ignored, never followed). Referral connections always
    /// bind anonymously (credentials are never sent).
    pub follow_referrals: bool,
}

impl Default for LdapConfig {
    fn default() -> Self {
        Self {
            server: String::new(),
            bind_dn_template: "uid={user},{base_dn}".to_string(),
            bind_mode: LdapBindMode::Simple,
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
            page_size: 0,
            max_search_entries: 1024,
            max_search_pages: 64,
            follow_referrals: false,
        }
    }
}

impl std::fmt::Debug for LdapConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LdapConfig")
            .field("server", &self.server)
            .field("base_dn", &self.base_dn)
            .field("bind_dn_template", &self.bind_dn_template)
            .field("bind_mode", &self.bind_mode)
            .field("tls_mode", &self.tls_mode)
            .field("tls_server_name", &self.tls_server_name)
            .field("tls_client_config", &self.tls_client_config.is_some())
            .field("search_bind_dn", &self.search_bind_dn)
            .field("search_bind_password", &self.search_bind_password.as_ref().map(|_| "<redacted>"))
            .field("user_search_base", &self.user_search_base)
            .field("group_search_base", &self.group_search_base)
            .field("default_role", &self.default_role)
            .field("follow_referrals", &self.follow_referrals)
            .finish_non_exhaustive()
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

    /// Uses SASL PLAIN bind for user authentication (requires StartTLS or LDAPS).
    pub fn with_sasl_plain(mut self) -> Self {
        self.bind_mode = LdapBindMode::SaslPlain;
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

    /// Enables RFC 2696 paged results with the supplied page size (0 disables).
    pub fn with_page_size(mut self, page_size: u32) -> Self {
        self.page_size = page_size;
        self
    }

    pub fn with_max_search_entries(mut self, max_entries: usize) -> Self {
        self.max_search_entries = max_entries.max(1);
        self
    }

    pub fn with_max_search_pages(mut self, max_pages: usize) -> Self {
        self.max_search_pages = max_pages.max(1);
        self
    }

    /// Enables following `ldap://`/`ldaps://` referrals recursively with anonymous
    /// bind, loop detection, and bounded referral hops.
    pub fn with_follow_referrals(mut self, follow: bool) -> Self {
        self.follow_referrals = follow;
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
            .replace("{user}", &escape_dn_value(user))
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

/// RFC 2696 Simple Paged Results control OID.
pub const LDAP_PAGED_RESULTS_OID: &str = "1.2.840.113556.1.4.319";

#[derive(Clone, Copy)]
struct SearchOptions {
    page_size: u32,
    max_entries: usize,
    max_pages: usize,
}

struct SearchResponse {
    entries: Vec<LdapEntry>,
    referrals: Vec<String>,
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

    fn bind_sasl_plain(&mut self, user: &str, password: &str) -> Result<LdapResult, AuthError> {
        let id = self.alloc_id();
        let mut credentials = Vec::with_capacity(user.len() + password.len() + 2);
        credentials.push(0);
        credentials.extend_from_slice(user.as_bytes());
        credentials.push(0);
        credentials.extend_from_slice(password.as_bytes());
        let request = encode_sasl_bind_request(id, 3, "", "PLAIN", Some(&credentials));
        self.send(&request)?;
        let response = read_ldap_message(&mut self.stream)?;
        parse_result(&response, 0x61)
    }

    fn search_with_scope(
        &mut self,
        base: &str,
        scope: u8,
        filter: &str,
        size_limit: u32,
        attributes: &[&str],
        options: &SearchOptions,
    ) -> Result<SearchResponse, AuthError> {
        let mut entries = Vec::new();
        let mut referrals = Vec::new();
        let mut cookie: Vec<u8> = Vec::new();
        let mut seen_cookies: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut page = 0usize;
        loop {
            page += 1;
            if page > options.max_pages {
                return Err(AuthError::Denied(format!(
                    "LDAP paged search exceeded maximum page count ({})",
                    options.max_pages
                )));
            }
            let id = self.alloc_id();
            let paged = if options.page_size > 0 {
                let page_size = if size_limit > 0 {
                    options.page_size.min(size_limit)
                } else {
                    options.page_size
                };
                Some((page_size, cookie.as_slice()))
            } else {
                None
            };
            let request = encode_search_request_full(
                id,
                base,
                scope,
                filter,
                size_limit,
                attributes,
                paged,
            )?;
            self.send(&request)?;
            let mut next_cookie: Option<Vec<u8>> = None;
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
                let controls = parse_message_controls(&body, pos)?;
                match op_tag {
                    0x64 => {
                        entries.push(parse_search_entry(op_content)?);
                        if entries.len() > options.max_entries {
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
                        if options.page_size > 0 {
                            if let Some(raw) = controls.get(LDAP_PAGED_RESULTS_OID) {
                                next_cookie = Some(parse_paged_results_cookie(raw)?);
                            }
                        }
                        break;
                    }
                    0x73 => {
                        let urls = parse_search_reference(op_content)?;
                        referrals.extend(urls);
                        if referrals.len() > 32 {
                            return Err(AuthError::Denied(
                                "LDAP search returned too many referrals".to_string(),
                            ));
                        }
                    }
                    other => {
                        return Err(AuthError::Malformed(format!(
                            "unexpected LDAP search response tag 0x{other:02x}"
                        )))
                    }
                }
            }
            if options.page_size == 0 {
                break;
            }
            match next_cookie {
                Some(cookie_next) if !cookie_next.is_empty() => {
                    if !seen_cookies.insert(cookie_next.clone()) {
                        return Err(AuthError::Denied(
                            "LDAP paged search repeated a result cookie".to_string(),
                        ));
                    }
                    cookie = cookie_next;
                }
                _ => break,
            }
        }
        Ok(SearchResponse {
            entries,
            referrals,
        })
    }
}

impl LdapAuthenticator {
    fn resolve_server_addr(server: &str) -> Result<std::net::SocketAddr, AuthError> {
        server
            .to_socket_addrs()
            .map_err(|e| AuthError::Unavailable(format!("resolve {server}: {e}")))?
            .next()
            .ok_or_else(|| {
                AuthError::Unavailable("LDAP server resolved to no addresses".to_string())
            })
    }

    fn wrap_tls_with_name(
        &self,
        tcp: TcpStream,
        name: String,
    ) -> Result<LdapStream, AuthError> {
        let tls_config = self.config.tls_client_config.clone().ok_or_else(|| {
            AuthError::Unavailable(
                "LDAP TLS requires tls_client_config (use load_client_tls_config with a trusted CA)"
                    .to_string(),
            )
        })?;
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

    fn open_connection_for(
        &self,
        server: &str,
        tls_mode: LdapTlsMode,
        tls_name_override: Option<String>,
    ) -> Result<LdapConnection, AuthError> {
        let addr = Self::resolve_server_addr(server)?;
        let tcp = TcpStream::connect_timeout(&addr, self.config.connect_timeout)
            .map_err(|e| AuthError::Unavailable(format!("connect {server}: {e}")))?;
        let _ = tcp.set_read_timeout(Some(self.config.io_timeout));
        let _ = tcp.set_write_timeout(Some(self.config.io_timeout));
        let tls_name = || {
            tls_name_override
                .clone()
                .or_else(|| self.config.tls_server_name.clone())
                .unwrap_or_else(|| server_host(server))
        };
        match tls_mode {
            LdapTlsMode::Plain => Ok(LdapConnection::new(LdapStream::Plain(tcp), 1)),
            LdapTlsMode::Ldaps => Ok(LdapConnection::new(
                self.wrap_tls_with_name(tcp, tls_name())?,
                1,
            )),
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
                let tls_stream = self.wrap_tls_with_name(tcp, tls_name())?;
                Ok(LdapConnection::new(tls_stream, next_id))
            }
        }
    }

    fn open_connection(&self) -> Result<LdapConnection, AuthError> {
        self.open_connection_for(&self.config.server, self.config.tls_mode, None)
    }

    fn search_options(&self) -> SearchOptions {
        SearchOptions {
            page_size: self.config.page_size,
            max_entries: self.config.max_search_entries,
            max_pages: self.config.max_search_pages,
        }
    }

    fn search(
        &self,
        conn: &mut LdapConnection,
        base: &str,
        filter: &str,
        size_limit: u32,
        attributes: &[&str],
    ) -> Result<Vec<LdapEntry>, AuthError> {
        self.search_with_scope(conn, base, 2, filter, size_limit, attributes)
    }

    fn search_with_scope(
        &self,
        conn: &mut LdapConnection,
        base: &str,
        scope: u8,
        filter: &str,
        size_limit: u32,
        attributes: &[&str],
    ) -> Result<Vec<LdapEntry>, AuthError> {
        let mut visited = BTreeSet::new();
        let mut followed = 0usize;
        self.search_with_scope_follow(
            conn,
            base,
            scope,
            filter,
            size_limit,
            attributes,
            &mut visited,
            &mut followed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn search_with_scope_follow(
        &self,
        conn: &mut LdapConnection,
        base: &str,
        scope: u8,
        filter: &str,
        size_limit: u32,
        attributes: &[&str],
        visited: &mut BTreeSet<String>,
        followed: &mut usize,
    ) -> Result<Vec<LdapEntry>, AuthError> {
        const MAX_REFERRALS_PER_RESPONSE: usize = 8;
        const MAX_REFERRAL_HOPS: usize = 16;
        let options = self.search_options();
        let response = conn.search_with_scope(
            base,
            scope,
            filter,
            size_limit,
            attributes,
            &options,
        )?;
        let mut entries = response.entries;
        if entries.len() > self.config.max_search_entries {
            return Err(AuthError::Denied(
                "LDAP search returned too many entries".to_string(),
            ));
        }
        if !self.config.follow_referrals || response.referrals.is_empty() {
            return Ok(entries);
        }
        if response.referrals.len() > MAX_REFERRALS_PER_RESPONSE {
            return Err(AuthError::Denied(format!(
                "LDAP search returned more than {MAX_REFERRALS_PER_RESPONSE} referrals"
            )));
        }
        for referral in response.referrals {
            let url = parse_ldap_url(&referral)?;
            if self.config.tls_mode != LdapTlsMode::Plain && !url.ldaps {
                return Err(AuthError::Denied(format!(
                    "refusing LDAP referral TLS downgrade to plain ldap:// ({referral})"
                )));
            }
            let referral_mode = if url.ldaps {
                LdapTlsMode::Ldaps
            } else {
                LdapTlsMode::Plain
            };
            let server = url.server_string();
            let referral_base = if url.dn.is_empty() { base } else { &url.dn };
            let referral_filter = url.filter.as_deref().unwrap_or(filter);
            let referral_scope = url.scope.unwrap_or(scope);
            let visit_key = format!(
                "{server}|{referral_base}|{referral_scope}|{referral_filter}"
            );
            if !visited.insert(visit_key) {
                return Err(AuthError::Denied(format!(
                    "LDAP referral loop detected ({referral})"
                )));
            }
            if *followed >= MAX_REFERRAL_HOPS {
                return Err(AuthError::Denied(format!(
                    "LDAP search followed more than {MAX_REFERRAL_HOPS} referrals"
                )));
            }
            *followed += 1;
            let mut referral_conn =
                self.open_connection_for(&server, referral_mode, Some(url.host.clone()))?;
            // Credentials are stripped across referral hops: always anonymous bind.
            let bind_result = referral_conn.bind("", "")?;
            self.check_bind(bind_result, "LDAP referral anonymous bind")?;
            let attr_storage: Vec<String> = url.attributes.clone();
            let attr_refs: Vec<&str> = if attr_storage.is_empty() {
                attributes.to_vec()
            } else {
                attr_storage.iter().map(String::as_str).collect()
            };
            let nested = self.search_with_scope_follow(
                &mut referral_conn,
                referral_base,
                referral_scope,
                referral_filter,
                size_limit,
                &attr_refs,
                visited,
                followed,
            )?;
            for entry in nested {
                entries.push(entry);
                if entries.len() > self.config.max_search_entries {
                    return Err(AuthError::Denied(
                        "LDAP search returned too many entries".to_string(),
                    ));
                }
            }
        }
        Ok(entries)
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
        if self.config.bind_mode == LdapBindMode::SaslPlain
            && self.config.tls_mode == LdapTlsMode::Plain
        {
            return Err(AuthError::Unavailable(
                "LDAP SASL PLAIN requires StartTLS or LDAPS".to_string(),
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
            let entries = self.search(&mut conn, &self.config.user_search_base, &filter, 2, &[])?;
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

        let result = if self.config.bind_mode == LdapBindMode::SaslPlain {
            conn.bind_sasl_plain(user, password)?
        } else {
            conn.bind(&user_dn, password)?
        };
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
            let entries = self.search(
                &mut conn,
                &self.config.group_search_base,
                &filter,
                1000,
                &[attribute],
            )?;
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
    ldap_message_with_controls(message_id, op, None)
}

fn ldap_message_with_controls(
    message_id: i32,
    op: &[u8],
    controls: Option<&[Vec<u8>]>,
) -> Vec<u8> {
    let mut message = Vec::new();
    let id_bytes = encode_ber_integer(message_id.max(0) as u32);
    message.extend_from_slice(&ber_tlv(0x02, &id_bytes));
    message.extend_from_slice(op);
    if let Some(controls) = controls.filter(|controls| !controls.is_empty()) {
        let mut body = Vec::new();
        for control in controls {
            body.extend_from_slice(control);
        }
        message.extend_from_slice(&ber_tlv(0xA0, &body));
    }
    ber_tlv(0x30, &message)
}

/// Encodes an LDAP v3 StartTLS ExtendedRequest message.
pub fn encode_starttls_request(message_id: i32) -> Vec<u8> {
    let op = ber_tlv(0x77, &ber_tlv(0x80, b"1.3.6.1.4.1.1466.20037"));
    ldap_message(message_id, &op)
}

const MAX_FILTER_DEPTH: usize = 32;
const MAX_FILTER_INPUT_BYTES: usize = 16_384;
const MAX_FILTER_ENCODED_BYTES: usize = 65_536;

/// Encodes an LDAP search filter string into its BER representation.
/// Supports `&`, `|`, `!` compounds, equality, present (`attr=*`),
/// substring (`attr=a*b`), `>=`, `<=`, and approximate (`~=`) items with
/// bounded nesting depth, input size, and encoded size.
pub fn encode_filter(filter: &str) -> Result<Vec<u8>, AuthError> {
    let trimmed = filter.trim();
    if trimmed.len() > MAX_FILTER_INPUT_BYTES {
        return Err(AuthError::Malformed(
            "LDAP filter exceeds maximum input size".to_string(),
        ));
    }
    let mut parser = FilterParser {
        input: trimmed,
        pos: 0,
    };
    let encoded = parser.parse_filter(0)?;
    if parser.pos != parser.input.len() {
        return Err(AuthError::Malformed(format!(
            "unsupported trailing data in LDAP filter {filter:?}"
        )));
    }
    if encoded.len() > MAX_FILTER_ENCODED_BYTES {
        return Err(AuthError::Malformed(
            "LDAP filter exceeds maximum encoded size".to_string(),
        ));
    }
    Ok(encoded)
}

struct FilterParser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> FilterParser<'a> {
    fn bytes(&self) -> &'a [u8] {
        self.input.as_bytes()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes().get(self.pos).copied()
    }

    fn parse_filter(&mut self, depth: usize) -> Result<Vec<u8>, AuthError> {
        if depth > MAX_FILTER_DEPTH {
            return Err(AuthError::Malformed(
                "LDAP filter exceeds maximum nesting depth".to_string(),
            ));
        }
        if self.peek() != Some(b'(') {
            return Err(AuthError::Malformed(format!(
                "unsupported LDAP filter {:?}",
                self.input
            )));
        }
        self.pos += 1;
        match self.peek() {
            Some(b'&') | Some(b'|') => {
                let tag = if self.peek() == Some(b'&') {
                    0xA0
                } else {
                    0xA1
                };
                self.pos += 1;
                let mut content = Vec::new();
                let mut count = 0usize;
                while self.peek() == Some(b'(') {
                    let child = self.parse_filter(depth + 1)?;
                    content.extend_from_slice(&child);
                    count += 1;
                }
                if count == 0 {
                    return Err(AuthError::Malformed(
                        "LDAP AND/OR filter requires at least one child".to_string(),
                    ));
                }
                if self.peek() != Some(b')') {
                    return Err(AuthError::Malformed(
                        "unterminated LDAP AND/OR filter".to_string(),
                    ));
                }
                self.pos += 1;
                Ok(ber_tlv(tag, &content))
            }
            Some(b'!') => {
                self.pos += 1;
                let child = self.parse_filter(depth + 1)?;
                if self.peek() != Some(b')') {
                    return Err(AuthError::Malformed(
                        "LDAP NOT filter requires exactly one child".to_string(),
                    ));
                }
                self.pos += 1;
                Ok(ber_tlv(0xA2, &child))
            }
            Some(b'(') | Some(b')') | None => Err(AuthError::Malformed(format!(
                "unsupported LDAP filter {:?}",
                self.input
            ))),
            _ => {
                let start = self.pos;
                while let Some(byte) = self.peek() {
                    if byte == b')' {
                        break;
                    }
                    if byte == b'(' {
                        return Err(AuthError::Malformed(
                            "unescaped '(' in LDAP filter".to_string(),
                        ));
                    }
                    self.pos += 1;
                }
                if self.peek() != Some(b')') {
                    return Err(AuthError::Malformed(
                        "unterminated LDAP filter item".to_string(),
                    ));
                }
                let item = &self.input[start..self.pos];
                self.pos += 1;
                encode_filter_item(item)
            }
        }
    }
}

fn encode_filter_item(item: &str) -> Result<Vec<u8>, AuthError> {
    let bytes = item.as_bytes();
    let mut op_start = None;
    let mut op_kind = FilterOp::Equality;
    for i in 0..bytes.len() {
        if bytes[i] == b'=' {
            if i > 0 && bytes[i - 1] == b'>' {
                op_start = Some(i - 1);
                op_kind = FilterOp::GreaterOrEqual;
            } else if i > 0 && bytes[i - 1] == b'<' {
                op_start = Some(i - 1);
                op_kind = FilterOp::LessOrEqual;
            } else if i > 0 && bytes[i - 1] == b'~' {
                op_start = Some(i - 1);
                op_kind = FilterOp::Approx;
            } else {
                op_start = Some(i);
                op_kind = FilterOp::Equality;
            }
            break;
        }
    }
    let op_start = op_start.ok_or_else(|| {
        AuthError::Malformed(format!("unsupported LDAP filter item {item:?}"))
    })?;
    let attribute = item[..op_start].trim();
    if attribute.is_empty()
        || !attribute
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b';' | b'_'))
    {
        return Err(AuthError::Malformed(format!(
            "invalid LDAP filter attribute {attribute:?}"
        )));
    }
    let value = &item[op_start + if op_kind == FilterOp::Equality { 1 } else { 2 }..];
    match op_kind {
        FilterOp::GreaterOrEqual => {
            let decoded = decode_filter_value(value)?;
            let mut content = ber_tlv(0x04, attribute.as_bytes());
            content.extend_from_slice(&ber_tlv(0x04, &decoded));
            Ok(ber_tlv(0xA5, &content))
        }
        FilterOp::LessOrEqual => {
            let decoded = decode_filter_value(value)?;
            let mut content = ber_tlv(0x04, attribute.as_bytes());
            content.extend_from_slice(&ber_tlv(0x04, &decoded));
            Ok(ber_tlv(0xA6, &content))
        }
        FilterOp::Approx => {
            let decoded = decode_filter_value(value)?;
            let mut content = ber_tlv(0x04, attribute.as_bytes());
            content.extend_from_slice(&ber_tlv(0x04, &decoded));
            Ok(ber_tlv(0xA8, &content))
        }
        FilterOp::Equality => {
            if value == "*" {
                return Ok(ber_tlv(0x87, attribute.as_bytes()));
            }
            let segments = split_substring_segments(value)?;
            if segments.len() == 1 {
                let decoded = decode_filter_value(value)?;
                let mut content = ber_tlv(0x04, attribute.as_bytes());
                content.extend_from_slice(&ber_tlv(0x04, &decoded));
                return Ok(ber_tlv(0xA3, &content));
            }
            let last_index = segments.len() - 1;
            let mut sequence = Vec::new();
            for (index, segment) in segments.iter().enumerate() {
                let decoded = decode_filter_value(segment)?;
                if decoded.is_empty() {
                    continue;
                }
                let tag = if index == 0 {
                    0x80
                } else if index == last_index {
                    0x82
                } else {
                    0x81
                };
                sequence.extend_from_slice(&ber_tlv(tag, &decoded));
            }
            if sequence.is_empty() {
                return Err(AuthError::Malformed(
                    "empty LDAP substring filter".to_string(),
                ));
            }
            let mut content = ber_tlv(0x04, attribute.as_bytes());
            content.extend_from_slice(&ber_tlv(0x30, &sequence));
            Ok(ber_tlv(0xA4, &content))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FilterOp {
    Equality,
    GreaterOrEqual,
    LessOrEqual,
    Approx,
}

fn split_substring_segments(value: &str) -> Result<Vec<&str>, AuthError> {
    let bytes = value.as_bytes();
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut saw_star = false;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                if i + 2 >= bytes.len() {
                    return Err(AuthError::Malformed(
                        "invalid LDAP filter escape".to_string(),
                    ));
                }
                i += 3;
            }
            b'*' => {
                saw_star = true;
                segments.push(&value[start..i]);
                start = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    if !saw_star {
        return Ok(vec![value]);
    }
    segments.push(&value[start..]);
    Ok(segments)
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

/// Encodes an LDAP v3 SearchRequest over the whole subtree with a filter.
pub fn encode_search_request(
    message_id: i32,
    base: &str,
    filter: &str,
    size_limit: u32,
    attributes: &[&str],
) -> Result<Vec<u8>, AuthError> {
    encode_search_request_full(message_id, base, 2, filter, size_limit, attributes, None)
}

fn encode_search_request_full(
    message_id: i32,
    base: &str,
    scope: u8,
    filter: &str,
    size_limit: u32,
    attributes: &[&str],
    paged: Option<(u32, &[u8])>,
) -> Result<Vec<u8>, AuthError> {
    if scope > 2 {
        return Err(AuthError::Malformed(format!(
            "unsupported LDAP search scope {scope}"
        )));
    }
    let filter_tlv = encode_filter(filter)?;
    let mut op = Vec::new();
    op.extend_from_slice(&ber_tlv(0x04, base.as_bytes()));
    op.extend_from_slice(&ber_tlv(0x0A, &[scope]));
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
    let controls = paged
        .map(|(page_size, cookie)| vec![encode_paged_results_control(page_size, cookie)])
        .filter(|controls| !controls.is_empty());
    Ok(ldap_message_with_controls(
        message_id,
        &search_op,
        controls.as_deref(),
    ))
}

fn encode_control(oid: &str, criticality: bool, value: Option<&[u8]>) -> Vec<u8> {
    let mut body = ber_tlv(0x04, oid.as_bytes());
    if criticality {
        body.extend_from_slice(&ber_tlv(0x01, &[0xff]));
    }
    if let Some(value) = value {
        body.extend_from_slice(&ber_tlv(0x04, value));
    }
    ber_tlv(0x30, &body)
}

fn encode_paged_results_control(page_size: u32, cookie: &[u8]) -> Vec<u8> {
    let mut inner = Vec::new();
    inner.extend_from_slice(&ber_tlv(0x02, &encode_ber_integer(page_size)));
    inner.extend_from_slice(&ber_tlv(0x04, cookie));
    let value = ber_tlv(0x30, &inner);
    encode_control(LDAP_PAGED_RESULTS_OID, false, Some(&value))
}

fn parse_paged_results_cookie(value: &[u8]) -> Result<Vec<u8>, AuthError> {
    let mut pos = 0usize;
    let (tag, sequence) = parse_tlv(value, &mut pos)?;
    if tag != 0x30 {
        return Err(AuthError::Malformed(
            "LDAP paged results control value not a SEQUENCE".to_string(),
        ));
    }
    let mut inner = 0usize;
    let (size_tag, _) = parse_tlv(sequence, &mut inner)?;
    if size_tag != 0x02 {
        return Err(AuthError::Malformed(
            "LDAP paged results control missing size".to_string(),
        ));
    }
    let (cookie_tag, cookie) = parse_tlv(sequence, &mut inner)?;
    if cookie_tag != 0x04 {
        return Err(AuthError::Malformed(
            "LDAP paged results control missing cookie".to_string(),
        ));
    }
    Ok(cookie.to_vec())
}

fn parse_message_controls(
    body: &[u8],
    pos: usize,
) -> Result<BTreeMap<String, Vec<u8>>, AuthError> {
    let mut parsed = BTreeMap::new();
    if pos >= body.len() {
        return Ok(parsed);
    }
    let mut cursor = pos;
    let (tag, content) = parse_tlv(body, &mut cursor)?;
    if tag != 0xA0 {
        return Err(AuthError::Malformed(format!(
            "unexpected LDAP message trailing tag 0x{tag:02x}"
        )));
    }
    if cursor != body.len() {
        return Err(AuthError::Malformed(
            "trailing bytes after LDAP controls".to_string(),
        ));
    }
    let mut control_pos = 0usize;
    while control_pos < content.len() {
        let (control_tag, control_body) = parse_tlv(content, &mut control_pos)?;
        if control_tag != 0x30 {
            return Err(AuthError::Malformed(
                "LDAP control is not a SEQUENCE".to_string(),
            ));
        }
        let mut inner = 0usize;
        let (oid_tag, oid_bytes) = parse_tlv(control_body, &mut inner)?;
        if oid_tag != 0x04 {
            return Err(AuthError::Malformed(
                "LDAP control missing OID".to_string(),
            ));
        }
        let oid = String::from_utf8_lossy(oid_bytes).into_owned();
        let mut value = Vec::new();
        while inner < control_body.len() {
            let (field_tag, field) = parse_tlv(control_body, &mut inner)?;
            match field_tag {
                0x01 => {} // criticality
                0x04 => value = field.to_vec(),
                other => {
                    return Err(AuthError::Malformed(format!(
                        "unexpected LDAP control field tag 0x{other:02x}"
                    )))
                }
            }
        }
        parsed.insert(oid, value);
    }
    Ok(parsed)
}

fn parse_search_reference(content: &[u8]) -> Result<Vec<String>, AuthError> {
    let mut pos = 0usize;
    let mut urls = Vec::new();
    while pos < content.len() {
        let (tag, url) = parse_tlv(content, &mut pos)?;
        if tag != 0x04 {
            return Err(AuthError::Malformed(
                "LDAP search reference URL is not an OCTET STRING".to_string(),
            ));
        }
        urls.push(String::from_utf8_lossy(url).into_owned());
    }
    Ok(urls)
}

struct LdapUrl {
    ldaps: bool,
    host: String,
    port: u16,
    dn: String,
    attributes: Vec<String>,
    scope: Option<u8>,
    filter: Option<String>,
}

impl LdapUrl {
    fn server_string(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn parse_ldap_url(raw: &str) -> Result<LdapUrl, AuthError> {
    let raw = raw.trim();
    let (scheme, rest) = raw.split_once("://").ok_or_else(|| {
        AuthError::Malformed(format!("invalid LDAP referral URL {raw:?}"))
    })?;
    let (ldaps, default_port) = match scheme.to_ascii_lowercase().as_str() {
        "ldap" => (false, 389u16),
        "ldaps" => (true, 636u16),
        _ => {
            return Err(AuthError::Denied(format!(
                "unsupported LDAP referral scheme in {raw:?}"
            )))
        }
    };
    let (authority, path_query) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, Some(tail)),
        None => (rest, None),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(AuthError::Malformed(format!(
            "invalid LDAP referral authority in {raw:?}"
        )));
    }
    let (host, port) = if let Some(after_bracket) = authority.strip_prefix('[') {
        let (host, remainder) = after_bracket.split_once(']').ok_or_else(|| {
            AuthError::Malformed(format!("invalid IPv6 LDAP referral URL {raw:?}"))
        })?;
        let port = match remainder {
            "" => default_port,
            _ => remainder
                .strip_prefix(':')
                .ok_or_else(|| {
                    AuthError::Malformed(format!("invalid LDAP referral port in {raw:?}"))
                })?
                .parse::<u16>()
                .map_err(|_| AuthError::Malformed("invalid LDAP referral port".to_string()))?,
        };
        (host.to_string(), port)
    } else if let Some((host, port_str)) = authority.rsplit_once(':') {
        let port = port_str
            .parse::<u16>()
            .map_err(|_| AuthError::Malformed("invalid LDAP referral port".to_string()))?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };
    if host.is_empty() || port == 0 {
        return Err(AuthError::Malformed(format!(
            "invalid LDAP referral host/port in {raw:?}"
        )));
    }
    let mut dn = String::new();
    let mut attributes = Vec::new();
    let mut scope = None;
    let mut filter = None;
    if let Some(path_query) = path_query {
        let mut parts = path_query.split('?');
        let dn_raw = parts.next().unwrap_or("");
        let attrs_raw = parts.next().unwrap_or("");
        let scope_raw = parts.next().unwrap_or("");
        let filter_raw = parts.next().unwrap_or("");
        dn = percent_decode_ldap_url(dn_raw)?;
        for attribute in attrs_raw.split(',').filter(|value| !value.is_empty()) {
            attributes.push(percent_decode_ldap_url(attribute)?);
        }
        scope = match scope_raw.to_ascii_lowercase().as_str() {
            "" => None,
            "base" => Some(0),
            "one" => Some(1),
            "sub" => Some(2),
            other => {
                return Err(AuthError::Malformed(format!(
                    "unsupported LDAP referral scope {other:?}"
                )))
            }
        };
        if !filter_raw.is_empty() {
            filter = Some(percent_decode_ldap_url(filter_raw)?);
        }
    }
    Ok(LdapUrl {
        ldaps,
        host,
        port,
        dn,
        attributes,
        scope,
        filter,
    })
}

fn percent_decode_ldap_url(value: &str) -> Result<String, AuthError> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(AuthError::Malformed(
                    "invalid percent escape in LDAP referral URL".to_string(),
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
    Ok(String::from_utf8_lossy(&out).into_owned())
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

/// RFC 4514 DN attribute-value escaping for untrusted usernames substituted into
/// `bind_dn_template`.
pub fn escape_dn_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let chars: Vec<char> = value.chars().collect();
    for (idx, ch) in chars.iter().copied().enumerate() {
        let last = idx + 1 == chars.len();
        let needs_escape = matches!(ch, ',' | '+' | '"' | '\\' | '<' | '>' | ';' | '=' | '\0')
            || (idx == 0 && (ch == ' ' || ch == '#'))
            || (last && ch == ' ');
        if ch == '\0' {
            out.push_str("\\00");
        } else if needs_escape {
            out.push('\\');
            out.push(ch);
        } else {
            out.push(ch);
        }
    }
    out
}

/// Encodes an LDAP v3 BindRequest with SASL authentication (`[3] SaslCredentials`).
pub fn encode_sasl_bind_request(
    message_id: i32,
    version: i32,
    dn: &str,
    mechanism: &str,
    credentials: Option<&[u8]>,
) -> Vec<u8> {
    let mut bind = Vec::new();
    bind.extend_from_slice(&ber_tlv(0x02, &[version as u8]));
    bind.extend_from_slice(&ber_tlv(0x04, dn.as_bytes()));
    let mut sasl = Vec::new();
    sasl.extend_from_slice(&ber_tlv(0x04, mechanism.as_bytes()));
    if let Some(credentials) = credentials {
        sasl.extend_from_slice(&ber_tlv(0x04, credentials));
    }
    bind.extend_from_slice(&ber_tlv(0xA3, &sasl));
    let bind_op = ber_tlv(0x60, &bind);
    ldap_message(message_id, &bind_op)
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
        // Compound AND/OR/NOT, present, substring, and range filters encode to BER.
        let compound = encode_filter("(&(uid=a)(|(cn=b)(cn=c))(!(disabled=TRUE)))").unwrap();
        assert_eq!(compound[0], 0xA0);
        let present = encode_filter("(objectClass=*)").unwrap();
        assert_eq!(present, ber_tlv(0x87, b"objectClass"));
        let substring = encode_filter("(cn=al*ce)").unwrap();
        assert_eq!(substring[0], 0xA4);
        let ge = encode_filter("(uidNumber>=100)").unwrap();
        assert_eq!(ge[0], 0xA5);
        let le = encode_filter("(uidNumber<=200)").unwrap();
        assert_eq!(le[0], 0xA6);
        // Escaped star stays a literal equality value, not a substring wildcard.
        let literal = encode_filter("(cn=a\\2ab)").unwrap();
        assert_eq!(literal[0], 0xA3);
        // Unbalanced/nested-depth/invalid input fails closed.
        assert!(encode_filter("(&(uid=a)(cn=b)").is_err());
        assert!(encode_filter("(&)").is_err());
        assert!(encode_filter("(!(uid=a)(cn=b))").is_err());
        let deep = format!(
            "{}uid=a{}",
            "(&".repeat(MAX_FILTER_DEPTH + 2),
            ")".repeat(MAX_FILTER_DEPTH + 2)
        );
        assert!(encode_filter(&deep).is_err());
        assert!(encode_filter(&format!("(cn={})", "x".repeat(MAX_FILTER_INPUT_BYTES))).is_err());
        // Replacement values are inserted once, never re-expanded.
        let expanded = expand_filter(
            "(uid={user})",
            &[("{user}", "{base_dn}"), ("{base_dn}", "dc=example")],
        );
        assert_eq!(expanded, "(uid={base_dn})");
    }
    #[test]
    fn dn_escaping_sasl_encoding_and_plain_requires_tls() {
        assert_eq!(escape_dn_value("alice"), "alice");
        assert_eq!(escape_dn_value("alice,ou=admins"), "alice\\,ou\\=admins");
        assert_eq!(escape_dn_value(" a#b "), "\\ a#b\\ ");
        assert_eq!(escape_dn_value("a+b\"c\\d<e>f;g"), "a\\+b\\\"c\\\\d\\<e\\>f\\;g");
        let auth = LdapAuthenticator::new(
            LdapConfig::new("127.0.0.1:389", "dc=example")
                .with_bind_template("uid={user},{base_dn}"),
        );
        assert_eq!(
            auth.bind_dn("alice,ou=admins"),
            "uid=alice\\,ou\\=admins,dc=example"
        );
        let encoded = encode_sasl_bind_request(1, 3, "", "PLAIN", Some(b"\0alice\0secret"));
        assert_eq!(encoded[0], 0x30);
        assert!(encoded.windows(5).any(|w| w == b"PLAIN"));
        assert!(encoded.windows(13).any(|w| w == b"\0alice\0secret"));
        let ldap = LdapAuthenticator::new(LdapConfig::new("127.0.0.1:389", "dc=example").with_sasl_plain());
        let err = ldap.authenticate("alice", "secret").unwrap_err();
        assert!(matches!(err, AuthError::Unavailable(msg) if msg.contains("SASL PLAIN requires")));
    }

}
