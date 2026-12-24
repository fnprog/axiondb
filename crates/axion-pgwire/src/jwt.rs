//! Static-config and OIDC-discovery JWT validation (HS256 / RS256 / ES256) with
//! OIDC-style claim checks.
//!
//! Keys can be configured statically (HMAC secrets, RSA/EC public keys, JWKS JSON)
//! or fetched from an OIDC discovery/JWKS endpoint via `crate::oidc` (std HTTP(S),
//! cached with ETag/expiry/NextUpdate, fail-closed on errors). Validation uses
//! `ring`, `base64`, and constant-time comparisons where applicable. Supported
//! algorithms are HS256, RS256, and ES256 (P-256) only (`none` and others fail closed).

use std::collections::BTreeMap;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ring::hmac;
use ring::signature;

use crate::auth::PgRole;
use crate::oidc::{OidcConfig, OidcRuntime};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JwtError {
    Malformed(String),
    UnsupportedAlgorithm(String),
    UnknownKey(String),
    InvalidSignature,
    Expired,
    NotYetValid,
    InvalidIssuer,
    InvalidAudience,
    MissingClaim(String),
    InvalidClaims(String),
    Oidc(String),
}

impl std::fmt::Display for JwtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JwtError::Malformed(msg) => write!(f, "malformed JWT: {msg}"),
            JwtError::UnsupportedAlgorithm(alg) => {
                write!(f, "unsupported JWT algorithm: {alg}")
            }
            JwtError::UnknownKey(msg) => write!(f, "JWT key lookup failed: {msg}"),
            JwtError::InvalidSignature => write!(f, "invalid JWT signature"),
            JwtError::Expired => write!(f, "JWT token expired"),
            JwtError::NotYetValid => write!(f, "JWT token not yet valid"),
            JwtError::InvalidIssuer => write!(f, "JWT issuer mismatch"),
            JwtError::InvalidAudience => write!(f, "JWT audience mismatch"),
            JwtError::MissingClaim(claim) => write!(f, "JWT missing required claim: {claim}"),
            JwtError::InvalidClaims(msg) => write!(f, "invalid JWT claims: {msg}"),
            JwtError::Oidc(msg) => write!(f, "OIDC/JWKS error: {msg}"),
        }
    }
}

impl std::error::Error for JwtError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JwtAlgorithm {
    Hs256,
    Rs256,
    Es256,
}

impl JwtAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            JwtAlgorithm::Hs256 => "HS256",
            JwtAlgorithm::Rs256 => "RS256",
            JwtAlgorithm::Es256 => "ES256",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "HS256" => Some(JwtAlgorithm::Hs256),
            "RS256" => Some(JwtAlgorithm::Rs256),
            "ES256" => Some(JwtAlgorithm::Es256),
            _ => None,
        }
    }
}

/// Validated JWT identity mapped to PGWire roles, tenant, and RLS claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JwtIdentity {
    pub user: String,
    pub role: PgRole,
    pub tenant: Option<String>,
    pub claims: BTreeMap<String, String>,
    pub table_scopes: Vec<String>,
    pub index_scopes: Vec<String>,
    pub service_class: Option<String>,
    pub key_id: Option<String>,
}

/// Static JWT/OIDC-style validation configuration.
#[derive(Clone)]
pub struct JwtConfig {
    pub issuer: Option<String>,
    pub audience: Option<String>,
    pub allowed_algorithms: Vec<JwtAlgorithm>,
    pub hmac_secrets: BTreeMap<String, Vec<u8>>,
    pub rsa_keys: BTreeMap<String, Vec<u8>>,
    /// ES256 keys as SEC1 uncompressed points (`0x04 || x || y`, 65 bytes).
    pub ec_keys: BTreeMap<String, Vec<u8>>,
    /// Optional OIDC discovery/JWKS runtime (shared cache across config clones).
    pub oidc: Option<OidcRuntime>,
    pub leeway_secs: u64,
    pub require_exp: bool,
    pub role_claim: String,
    pub roles_claim: String,
    pub role_map: BTreeMap<String, PgRole>,
    pub default_role: PgRole,
    pub tenant_claim: String,
    pub table_scopes_claim: Option<String>,
    pub index_scopes_claim: Option<String>,
    pub service_class_claim: Option<String>,
}

impl Default for JwtConfig {
    fn default() -> Self {
        let mut role_map = BTreeMap::new();
        for (name, role) in [
            ("admin", PgRole::Admin),
            ("superuser", PgRole::Admin),
            ("read_write", PgRole::ReadWrite),
            ("readwrite", PgRole::ReadWrite),
            ("rw", PgRole::ReadWrite),
            ("editor", PgRole::ReadWrite),
            ("read_only", PgRole::ReadOnly),
            ("readonly", PgRole::ReadOnly),
            ("reader", PgRole::ReadOnly),
        ] {
            role_map.insert(name.to_string(), role);
        }
        Self {
            issuer: None,
            audience: None,
            allowed_algorithms: vec![
                JwtAlgorithm::Hs256,
                JwtAlgorithm::Rs256,
                JwtAlgorithm::Es256,
            ],
            hmac_secrets: BTreeMap::new(),
            rsa_keys: BTreeMap::new(),
            ec_keys: BTreeMap::new(),
            oidc: None,
            leeway_secs: 0,
            require_exp: true,
            role_claim: "role".to_string(),
            roles_claim: "roles".to_string(),
            role_map,
            default_role: PgRole::ReadOnly,
            tenant_claim: "tenant".to_string(),
            table_scopes_claim: None,
            index_scopes_claim: None,
            service_class_claim: None,
        }
    }
}

impl std::fmt::Debug for JwtConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtConfig")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("allowed_algorithms", &self.allowed_algorithms)
            .field(
                "hmac_key_ids",
                &self.hmac_secrets.keys().collect::<Vec<_>>(),
            )
            .field("rsa_key_ids", &self.rsa_keys.keys().collect::<Vec<_>>())
            .field("ec_key_ids", &self.ec_keys.keys().collect::<Vec<_>>())
            .field("oidc", &self.oidc.as_ref().map(|oidc| oidc.debug_summary()))
            .field("leeway_secs", &self.leeway_secs)
            .field("require_exp", &self.require_exp)
            .field("role_claim", &self.role_claim)
            .field("roles_claim", &self.roles_claim)
            .field("role_map", &self.role_map)
            .field("default_role", &self.default_role)
            .field("tenant_claim", &self.tenant_claim)
            .finish()
    }
}

impl JwtConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Default HS256 secret (selected when a token has no `kid` or `kid=default`).
    pub fn with_hs256_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        self.hmac_secrets
            .insert("default".to_string(), secret.into());
        self
    }

    pub fn with_hs256_key(mut self, kid: impl Into<String>, secret: impl Into<Vec<u8>>) -> Self {
        self.hmac_secrets.insert(kid.into(), secret.into());
        self
    }

    /// Registers a DER-encoded PKCS#1 `RSAPublicKey`.
    pub fn with_rs256_key(mut self, kid: impl Into<String>, der: Vec<u8>) -> Self {
        self.rsa_keys.insert(kid.into(), der);
        self
    }

    /// Registers an RSA public key from JWK base64url `n` and `e` components.
    pub fn with_rs256_jwk(
        mut self,
        kid: impl Into<String>,
        n_b64url: &str,
        e_b64url: &str,
    ) -> Result<Self, JwtError> {
        let der = rsa_jwk_to_der(n_b64url, e_b64url)?;
        self.rsa_keys.insert(kid.into(), der);
        Ok(self)
    }

    /// Registers an ES256 public key as a SEC1 uncompressed point (`0x04 || x || y`).
    pub fn with_es256_key(mut self, kid: impl Into<String>, point: Vec<u8>) -> Self {
        self.ec_keys.insert(kid.into(), point);
        self
    }

    /// Registers an ES256 (P-256) public key from JWK base64url `x` and `y` components.
    pub fn with_es256_jwk(
        mut self,
        kid: impl Into<String>,
        x_b64url: &str,
        y_b64url: &str,
    ) -> Result<Self, JwtError> {
        let point = ec_jwk_to_point(x_b64url, y_b64url)?;
        self.ec_keys.insert(kid.into(), point);
        Ok(self)
    }

    /// Enables OIDC discovery/JWKS fetching (cached and shared across config clones).
    pub fn with_oidc(mut self, oidc: OidcConfig) -> Self {
        self.oidc = Some(OidcRuntime::new(oidc));
        self
    }

    /// Adds HS256 `oct`, RS256 `RSA`, and ES256 `EC` (P-256) keys from a static JWKS document.
    pub fn with_jwks_json(mut self, json: &str) -> Result<Self, JwtError> {
        let keys = parse_jwks(json)?;
        self.hmac_secrets.extend(keys.hmac_secrets);
        self.rsa_keys.extend(keys.rsa_keys);
        self.ec_keys.extend(keys.ec_keys);
        Ok(self)
    }

    pub fn with_issuer(mut self, issuer: impl Into<String>) -> Self {
        self.issuer = Some(issuer.into());
        self
    }

    pub fn with_audience(mut self, audience: impl Into<String>) -> Self {
        self.audience = Some(audience.into());
        self
    }

    pub fn with_leeway_secs(mut self, leeway_secs: u64) -> Self {
        self.leeway_secs = leeway_secs;
        self
    }

    pub fn with_require_exp(mut self, require_exp: bool) -> Self {
        self.require_exp = require_exp;
        self
    }

    pub fn with_role_mapping(mut self, claim_value: impl Into<String>, role: PgRole) -> Self {
        self.role_map.insert(claim_value.into(), role);
        self
    }

    pub fn with_default_role(mut self, role: PgRole) -> Self {
        self.default_role = role;
        self
    }

    pub fn with_role_claim(mut self, claim: impl Into<String>) -> Self {
        self.role_claim = claim.into();
        self
    }

    pub fn with_tenant_claim(mut self, claim: impl Into<String>) -> Self {
        self.tenant_claim = claim.into();
        self
    }

    pub fn with_table_scopes_claim(mut self, claim: impl Into<String>) -> Self {
        self.table_scopes_claim = Some(claim.into());
        self
    }

    pub fn with_index_scopes_claim(mut self, claim: impl Into<String>) -> Self {
        self.index_scopes_claim = Some(claim.into());
        self
    }

    pub fn with_service_class_claim(mut self, claim: impl Into<String>) -> Self {
        self.service_class_claim = Some(claim.into());
        self
    }

    /// True when at least one verification key or OIDC source is configured.
    pub fn has_keys(&self) -> bool {
        !self.hmac_secrets.is_empty()
            || !self.rsa_keys.is_empty()
            || !self.ec_keys.is_empty()
            || self.oidc.is_some()
    }

    fn select_static_key(&self, alg: JwtAlgorithm, kid: Option<&str>) -> Result<Vec<u8>, JwtError> {
        match alg {
            JwtAlgorithm::Hs256 => select_key_from("HMAC", &self.hmac_secrets, kid),
            JwtAlgorithm::Rs256 => select_key_from("RSA", &self.rsa_keys, kid),
            JwtAlgorithm::Es256 => select_key_from("EC", &self.ec_keys, kid),
        }
    }

    fn select_key(
        &self,
        alg: JwtAlgorithm,
        kid: Option<&str>,
        now: u64,
    ) -> Result<Vec<u8>, JwtError> {
        match self.select_static_key(alg, kid) {
            Ok(key) => Ok(key),
            Err(static_err) => {
                let Some(oidc) = &self.oidc else {
                    return Err(static_err);
                };
                let (keys, fetched) = oidc.fresh_keys(now)?;
                match keys.select_key(alg, kid) {
                    Ok(key) => Ok(key),
                    Err(key_err) => {
                        if !fetched {
                            if let Some(refreshed) = oidc.refresh_keys(now)? {
                                return refreshed.select_key(alg, kid);
                            }
                        }
                        Err(key_err)
                    }
                }
            }
        }
    }

    /// Parses, verifies, and validates a compact JWT at `now` (Unix seconds).
    pub fn validate(&self, token: &str, now: u64) -> Result<JwtIdentity, JwtError> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(JwtError::Malformed(
                "expected header.payload.signature".to_string(),
            ));
        }
        if parts[0].is_empty() || parts[1].is_empty() || parts[2].is_empty() {
            return Err(JwtError::Malformed("empty JWT segment".to_string()));
        }
        let header_bytes = URL_SAFE_NO_PAD
            .decode(parts[0])
            .map_err(|_| JwtError::Malformed("invalid header base64url".to_string()))?;
        let payload_bytes = URL_SAFE_NO_PAD
            .decode(parts[1])
            .map_err(|_| JwtError::Malformed("invalid payload base64url".to_string()))?;
        let signature_bytes = URL_SAFE_NO_PAD
            .decode(parts[2])
            .map_err(|_| JwtError::Malformed("invalid signature base64url".to_string()))?;
        let header_text = std::str::from_utf8(&header_bytes)
            .map_err(|_| JwtError::Malformed("header is not UTF-8".to_string()))?;
        let payload_text = std::str::from_utf8(&payload_bytes)
            .map_err(|_| JwtError::Malformed("payload is not UTF-8".to_string()))?;
        let header = parse_json(header_text).map_err(JwtError::Malformed)?;
        let payload = parse_json(payload_text).map_err(JwtError::Malformed)?;
        let JsonValue::Object(header) = header else {
            return Err(JwtError::Malformed(
                "JWT header must be an object".to_string(),
            ));
        };
        let JsonValue::Object(payload) = payload else {
            return Err(JwtError::Malformed(
                "JWT payload must be an object".to_string(),
            ));
        };
        let alg_name = header
            .get("alg")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| JwtError::Malformed("JWT header missing alg".to_string()))?;
        let alg = JwtAlgorithm::parse(alg_name)
            .ok_or_else(|| JwtError::UnsupportedAlgorithm(alg_name.to_string()))?;
        if !self.allowed_algorithms.contains(&alg) {
            return Err(JwtError::UnsupportedAlgorithm(format!(
                "{alg_name} is not allowed by configuration"
            )));
        }
        let kid = header.get("kid").and_then(JsonValue::as_str);
        let key = self.select_key(alg, kid, now)?;
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        match alg {
            JwtAlgorithm::Hs256 => {
                let hmac_key = hmac::Key::new(hmac::HMAC_SHA256, &key);
                hmac::verify(&hmac_key, signing_input.as_bytes(), &signature_bytes)
                    .map_err(|_| JwtError::InvalidSignature)?;
            }
            JwtAlgorithm::Rs256 => {
                let public_key =
                    signature::UnparsedPublicKey::new(&signature::RSA_PKCS1_2048_8192_SHA256, &key);
                public_key
                    .verify(signing_input.as_bytes(), &signature_bytes)
                    .map_err(|_| JwtError::InvalidSignature)?;
            }
            JwtAlgorithm::Es256 => {
                // ring's FIXED verifier expects the JWT raw r||s signature and the
                // uncompressed P-256 point (0x04 || x || y).
                let public_key =
                    signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &key);
                public_key
                    .verify(signing_input.as_bytes(), &signature_bytes)
                    .map_err(|_| JwtError::InvalidSignature)?;
            }
        }

        // Claim validation.
        if let Some(expected) = &self.issuer {
            match payload.get("iss").and_then(JsonValue::as_str) {
                Some(actual) if actual == expected => {}
                _ => return Err(JwtError::InvalidIssuer),
            }
        }
        if let Some(expected) = &self.audience {
            let ok = match payload.get("aud") {
                Some(JsonValue::String(actual)) => actual == expected,
                Some(JsonValue::Array(items)) => items
                    .iter()
                    .any(|item| item.as_str() == Some(expected.as_str())),
                _ => false,
            };
            if !ok {
                return Err(JwtError::InvalidAudience);
            }
        }
        let exp = match payload.get("exp") {
            Some(value) => Some(json_timestamp(value, "exp")?),
            None if self.require_exp => return Err(JwtError::MissingClaim("exp".to_string())),
            None => None,
        };
        if let Some(exp) = exp {
            if now >= exp.saturating_add(self.leeway_secs) {
                return Err(JwtError::Expired);
            }
        }
        if let Some(nbf_value) = payload.get("nbf") {
            let nbf = json_timestamp(nbf_value, "nbf")?;
            if now.saturating_add(self.leeway_secs) < nbf {
                return Err(JwtError::NotYetValid);
            }
        }
        if let Some(iat_value) = payload.get("iat") {
            let iat = json_timestamp(iat_value, "iat")?;
            if iat > now.saturating_add(self.leeway_secs) {
                return Err(JwtError::InvalidClaims("iat is in the future".to_string()));
            }
        }
        let user = payload
            .get("sub")
            .and_then(JsonValue::as_str)
            .filter(|sub| !sub.is_empty())
            .ok_or_else(|| JwtError::MissingClaim("sub".to_string()))?
            .to_string();

        let mut claims = BTreeMap::new();
        for (name, value) in &payload {
            if let Some(text) = claim_value_to_string(value) {
                claims.insert(name.clone(), text);
            }
        }
        let tenant = payload
            .get(&self.tenant_claim)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);

        let mut role_names = Vec::new();
        collect_role_names(payload.get(&self.role_claim), &mut role_names);
        if self.roles_claim != self.role_claim {
            collect_role_names(payload.get(&self.roles_claim), &mut role_names);
        }
        let role = if role_names.is_empty() {
            self.default_role
        } else {
            let mut best: Option<PgRole> = None;
            for name in &role_names {
                let mapped = self.role_map.get(name).copied().ok_or_else(|| {
                    JwtError::InvalidClaims(format!("unmapped role claim {name:?}"))
                })?;
                best = Some(match best {
                    Some(current) => current.max(mapped),
                    None => mapped,
                });
            }
            best.unwrap_or(self.default_role)
        };

        let table_scopes = self
            .table_scopes_claim
            .as_ref()
            .and_then(|claim| payload.get(claim))
            .map(collect_scope_list)
            .unwrap_or_default();
        let index_scopes = self
            .index_scopes_claim
            .as_ref()
            .and_then(|claim| payload.get(claim))
            .map(collect_scope_list)
            .unwrap_or_default();
        let service_class = self
            .service_class_claim
            .as_ref()
            .and_then(|claim| payload.get(claim))
            .and_then(JsonValue::as_str)
            .map(str::to_string);
        let key_id = Some(format!(
            "jwt:{}",
            header
                .get("kid")
                .and_then(JsonValue::as_str)
                .or_else(|| payload.get("jti").and_then(JsonValue::as_str))
                .unwrap_or(&user)
        ));

        Ok(JwtIdentity {
            user,
            role,
            tenant,
            claims,
            table_scopes,
            index_scopes,
            service_class,
            key_id,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct JwkKeys {
    pub hmac_secrets: BTreeMap<String, Vec<u8>>,
    pub rsa_keys: BTreeMap<String, Vec<u8>>,
    pub ec_keys: BTreeMap<String, Vec<u8>>,
}

impl JwkKeys {
    pub(crate) fn is_empty(&self) -> bool {
        self.hmac_secrets.is_empty() && self.rsa_keys.is_empty() && self.ec_keys.is_empty()
    }

    pub(crate) fn select_key(
        &self,
        alg: JwtAlgorithm,
        kid: Option<&str>,
    ) -> Result<Vec<u8>, JwtError> {
        match alg {
            JwtAlgorithm::Hs256 => select_key_from("HMAC", &self.hmac_secrets, kid),
            JwtAlgorithm::Rs256 => select_key_from("RSA", &self.rsa_keys, kid),
            JwtAlgorithm::Es256 => select_key_from("EC", &self.ec_keys, kid),
        }
    }
}

/// Parses a JWKS document into verification keys. Fails closed on any malformed or
/// unsupported key entry so a partially parsed set is never installed.
pub(crate) fn parse_jwks(json: &str) -> Result<JwkKeys, JwtError> {
    let value = parse_json(json).map_err(JwtError::Malformed)?;
    let JsonValue::Object(root) = value else {
        return Err(JwtError::Malformed(
            "JWKS root must be an object".to_string(),
        ));
    };
    let keys = match root.get("keys") {
        Some(JsonValue::Array(keys)) => keys,
        _ => {
            return Err(JwtError::Malformed(
                "JWKS must contain a keys array".to_string(),
            ))
        }
    };
    let mut out = JwkKeys::default();
    for (idx, key) in keys.iter().enumerate() {
        let JsonValue::Object(key) = key else {
            return Err(JwtError::Malformed(format!(
                "JWKS key {idx} is not an object"
            )));
        };
        let kid = key
            .get("kid")
            .and_then(JsonValue::as_str)
            .filter(|kid| !kid.is_empty())
            .ok_or_else(|| JwtError::Malformed(format!("JWKS key {idx} missing kid")))?
            .to_string();
        let kty = key
            .get("kty")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| JwtError::Malformed(format!("JWKS key {idx} missing kty")))?;
        match kty {
            "RSA" => {
                let n = key
                    .get("n")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("RSA key {kid} missing n")))?;
                let e = key
                    .get("e")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("RSA key {kid} missing e")))?;
                let der = rsa_jwk_to_der(n, e)?;
                out.rsa_keys.insert(kid, der);
            }
            "oct" => {
                let k = key
                    .get("k")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("oct key {kid} missing k")))?;
                let secret = URL_SAFE_NO_PAD
                    .decode(k)
                    .map_err(|_| JwtError::Malformed(format!("invalid oct key {kid}")))?;
                if secret.is_empty() {
                    return Err(JwtError::Malformed(format!("empty oct key {kid}")));
                }
                out.hmac_secrets.insert(kid, secret);
            }
            "EC" => {
                let crv = key
                    .get("crv")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("EC key {kid} missing crv")))?;
                if crv != "P-256" {
                    return Err(JwtError::Malformed(format!(
                        "unsupported EC curve {crv:?} for key {kid}"
                    )));
                }
                let x = key
                    .get("x")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("EC key {kid} missing x")))?;
                let y = key
                    .get("y")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| JwtError::Malformed(format!("EC key {kid} missing y")))?;
                let point = ec_jwk_to_point(x, y)?;
                out.ec_keys.insert(kid, point);
            }
            other => return Err(JwtError::Malformed(format!("unsupported JWKS kty {other}"))),
        }
    }
    Ok(out)
}

fn ec_jwk_to_point(x_b64url: &str, y_b64url: &str) -> Result<Vec<u8>, JwtError> {
    let x = URL_SAFE_NO_PAD
        .decode(x_b64url)
        .map_err(|_| JwtError::Malformed("invalid JWK EC x base64url".to_string()))?;
    let y = URL_SAFE_NO_PAD
        .decode(y_b64url)
        .map_err(|_| JwtError::Malformed("invalid JWK EC y base64url".to_string()))?;
    if x.is_empty() || y.is_empty() || x.len() > 32 || y.len() > 32 {
        return Err(JwtError::Malformed(
            "invalid JWK EC coordinate length".to_string(),
        ));
    }
    let mut point = Vec::with_capacity(65);
    point.push(0x04);
    point.resize(1 + (32 - x.len()), 0);
    point.extend_from_slice(&x);
    point.resize(1 + 32 + (32 - y.len()), 0);
    point.extend_from_slice(&y);
    Ok(point)
}

fn select_key_from(
    kind: &str,
    keys: &BTreeMap<String, Vec<u8>>,
    kid: Option<&str>,
) -> Result<Vec<u8>, JwtError> {
    if keys.is_empty() {
        return Err(JwtError::UnknownKey(format!("no {kind} keys configured")));
    }
    if let Some(kid) = kid {
        return keys
            .get(kid)
            .cloned()
            .ok_or_else(|| JwtError::UnknownKey(format!("unknown {kind} kid {kid:?}")));
    }
    if let Some(key) = keys.get("default") {
        return Ok(key.clone());
    }
    if keys.len() == 1 {
        return Ok(keys.values().next().unwrap().clone());
    }
    Err(JwtError::UnknownKey(format!(
        "token missing kid and multiple {kind} keys configured"
    )))
}

fn collect_role_names(value: Option<&JsonValue>, out: &mut Vec<String>) {
    match value {
        Some(JsonValue::String(text)) => {
            for part in text.split([',', ' ']).filter(|part| !part.is_empty()) {
                out.push(part.to_string());
            }
        }
        Some(JsonValue::Array(items)) => {
            for item in items {
                if let Some(text) = item.as_str() {
                    if !text.is_empty() {
                        out.push(text.to_string());
                    }
                }
            }
        }
        _ => {}
    }
}

fn collect_scope_list(value: &JsonValue) -> Vec<String> {
    match value {
        JsonValue::String(text) => text
            .split([',', ' '])
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect(),
        JsonValue::Array(items) => items
            .iter()
            .filter_map(JsonValue::as_str)
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

fn claim_value_to_string(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::String(text) => Some(text.clone()),
        JsonValue::Number(raw) => Some(raw.clone()),
        JsonValue::Bool(flag) => Some(if *flag { "true" } else { "false" }.to_string()),
        JsonValue::Array(items) => {
            let parts: Vec<String> = items
                .iter()
                .filter_map(|item| match item {
                    JsonValue::String(text) => Some(text.clone()),
                    JsonValue::Number(raw) => Some(raw.clone()),
                    JsonValue::Bool(flag) => Some(if *flag { "true" } else { "false" }.to_string()),
                    _ => None,
                })
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join(","))
            }
        }
        _ => None,
    }
}

fn json_timestamp(value: &JsonValue, claim: &str) -> Result<u64, JwtError> {
    match value {
        JsonValue::Number(raw) => {
            if let Ok(parsed) = raw.parse::<u64>() {
                return Ok(parsed);
            }
            if let Ok(parsed) = raw.parse::<f64>() {
                if parsed.is_finite() && parsed >= 0.0 {
                    return Ok(parsed.floor() as u64);
                }
            }
            Err(JwtError::InvalidClaims(format!(
                "{claim} must be a non-negative number"
            )))
        }
        _ => Err(JwtError::InvalidClaims(format!(
            "{claim} must be a numeric timestamp"
        ))),
    }
}

fn rsa_jwk_to_der(n_b64url: &str, e_b64url: &str) -> Result<Vec<u8>, JwtError> {
    let n = URL_SAFE_NO_PAD
        .decode(n_b64url)
        .map_err(|_| JwtError::Malformed("invalid JWK modulus base64url".to_string()))?;
    let e = URL_SAFE_NO_PAD
        .decode(e_b64url)
        .map_err(|_| JwtError::Malformed("invalid JWK exponent base64url".to_string()))?;
    if n.is_empty() || e.is_empty() {
        return Err(JwtError::Malformed("empty JWK RSA component".to_string()));
    }
    fn der_integer(bytes: &[u8]) -> Vec<u8> {
        let trimmed = match bytes.iter().position(|&b| b != 0) {
            Some(pos) => &bytes[pos..],
            None => &[0u8][..],
        };
        let needs_zero = trimmed[0] & 0x80 != 0;
        let len = trimmed.len() + usize::from(needs_zero);
        let mut out = Vec::with_capacity(len + 4);
        out.push(0x02);
        write_der_len(&mut out, len);
        if needs_zero {
            out.push(0);
        }
        out.extend_from_slice(trimmed);
        out
    }
    fn write_der_len(out: &mut Vec<u8>, len: usize) {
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
    let n_der = der_integer(&n);
    let e_der = der_integer(&e);
    let body_len = n_der.len() + e_der.len();
    let mut out = Vec::with_capacity(body_len + 4);
    out.push(0x30);
    write_der_len(&mut out, body_len);
    out.extend_from_slice(&n_der);
    out.extend_from_slice(&e_der);
    Ok(out)
}

// Minimal JSON parser used for JWT headers/payloads, JWKS, and OIDC discovery documents.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            JsonValue::String(text) => Some(text),
            _ => None,
        }
    }

    pub(crate) fn as_object(&self) -> Option<&BTreeMap<String, JsonValue>> {
        match self {
            JsonValue::Object(map) => Some(map),
            _ => None,
        }
    }
}

pub(crate) fn parse_json(text: &str) -> Result<JsonValue, String> {
    let mut parser = JsonParser {
        bytes: text.as_bytes(),
        pos: 0,
    };
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err("trailing characters after JSON value".to_string());
    }
    Ok(value)
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, String> {
        if depth > 32 {
            return Err("JSON nesting too deep".to_string());
        }
        self.skip_ws();
        match self.peek() {
            Some(b'{') => self.parse_object(depth),
            Some(b'[') => self.parse_array(depth),
            Some(b'"') => Ok(JsonValue::String(self.parse_string()?)),
            Some(b't') => {
                self.expect_lit(b"true")?;
                Ok(JsonValue::Bool(true))
            }
            Some(b'f') => {
                self.expect_lit(b"false")?;
                Ok(JsonValue::Bool(false))
            }
            Some(b'n') => {
                self.expect_lit(b"null")?;
                Ok(JsonValue::Null)
            }
            Some(b'-') | Some(b'0'..=b'9') => self.parse_number(),
            Some(other) => Err(format!("unexpected JSON byte {}", other as char)),
            None => Err("unexpected end of JSON".to_string()),
        }
    }

    fn expect_lit(&mut self, lit: &[u8]) -> Result<(), String> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err("invalid JSON literal".to_string())
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, String> {
        self.pos += 1; // {
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err("JSON object key must be a string".to_string());
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err("expected ':' in JSON object".to_string());
            }
            self.pos += 1;
            let value = self.parse_value(depth + 1)?;
            if map.insert(key.clone(), value).is_some() {
                return Err(format!("duplicate JSON key {key:?}"));
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("expected ',' or '}' in JSON object".to_string()),
            }
        }
        Ok(JsonValue::Object(map))
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, String> {
        self.pos += 1; // [
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            let value = self.parse_value(depth + 1)?;
            items.push(value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err("expected ',' or ']' in JSON array".to_string()),
            }
        }
        Ok(JsonValue::Array(items))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.pos += 1; // opening quote
        let mut out = String::new();
        loop {
            let byte = self
                .peek()
                .ok_or_else(|| "unterminated JSON string".to_string())?;
            self.pos += 1;
            match byte {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self
                        .peek()
                        .ok_or_else(|| "truncated JSON escape".to_string())?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err("unpaired UTF-16 surrogate".to_string());
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err("invalid UTF-16 surrogate pair".to_string());
                                }
                                let combined = 0x10000
                                    + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                                out.push(
                                    char::from_u32(combined)
                                        .ok_or_else(|| "invalid unicode escape".to_string())?,
                                );
                            } else {
                                out.push(
                                    char::from_u32(code as u32)
                                        .ok_or_else(|| "invalid unicode escape".to_string())?,
                                );
                            }
                        }
                        other => return Err(format!("invalid JSON escape \\{}", other as char)),
                    }
                }
                b if b < 0x20 => return Err("control character in JSON string".to_string()),
                b if b < 0x80 => out.push(b as char),
                b => {
                    // Decode UTF-8 multi-byte sequence starting at pos-1.
                    let start = self.pos - 1;
                    let width = if b & 0xE0 == 0xC0 {
                        2
                    } else if b & 0xF0 == 0xE0 {
                        3
                    } else if b & 0xF8 == 0xF0 {
                        4
                    } else {
                        return Err("invalid UTF-8 in JSON string".to_string());
                    };
                    let end = start + width;
                    if end > self.bytes.len() {
                        return Err("truncated UTF-8 in JSON string".to_string());
                    }
                    let text = std::str::from_utf8(&self.bytes[start..end])
                        .map_err(|_| "invalid UTF-8 in JSON string".to_string())?;
                    out.push_str(text);
                    self.pos = end;
                }
            }
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        if self.pos + 4 > self.bytes.len() {
            return Err("truncated unicode escape".to_string());
        }
        let text = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
            .map_err(|_| "invalid unicode escape".to_string())?;
        let value =
            u16::from_str_radix(text, 16).map_err(|_| "invalid unicode escape".to_string())?;
        self.pos += 4;
        Ok(value)
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            return Err("invalid JSON number".to_string());
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err("invalid JSON number fraction".to_string());
            }
        }
        if matches!(self.peek(), Some(b'e') | Some(b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err("invalid JSON number exponent".to_string());
            }
        }
        let raw = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| "invalid JSON number".to_string())?;
        Ok(JsonValue::Number(raw.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::rand::SystemRandom;

    fn b64(data: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(data)
    }

    fn sign_hs256(header: &str, payload: &str, secret: &[u8]) -> String {
        let signing_input = format!("{}.{}", b64(header.as_bytes()), b64(payload.as_bytes()));
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, signing_input.as_bytes());
        format!("{signing_input}.{}", b64(tag.as_ref()))
    }

    #[test]
    fn jwt_json_parser_handles_escapes_and_unicode() {
        let value =
            parse_json(r#"{"a":"x\n\"y\"\u0041","b":[1,true,null],"c":{"d":-2.5e1}}"#).unwrap();
        let JsonValue::Object(obj) = value else {
            panic!()
        };
        assert_eq!(obj.get("a").and_then(JsonValue::as_str), Some("x\n\"y\"A"));
        assert!(matches!(obj.get("b"), Some(JsonValue::Array(items)) if items.len() == 3));
        assert!(parse_json("{\"a\":1,\"a\":2}").is_err());
        assert!(parse_json("[1,]").is_err());
    }

    #[test]
    fn hs256_validation_issuer_audience_expiry_nbf_and_role_mapping() {
        let cfg = JwtConfig::new()
            .with_hs256_secret(b"top-secret".to_vec())
            .with_issuer("https://issuer.example")
            .with_audience("axiondb")
            .with_role_mapping("analyst", PgRole::ReadOnly);
        let header = r#"{"alg":"HS256","typ":"JWT"}"#;
        let payload = r#"{"sub":"alice","iss":"https://issuer.example","aud":["other","axiondb"],"exp":1100,"nbf":900,"role":"analyst","tenant":"acme","team":"alpha","tables":"docs,logs","service_class":"high"}"#;
        let token = sign_hs256(header, payload, b"top-secret");
        let identity = cfg.validate(&token, 1000).unwrap();
        assert_eq!(identity.user, "alice");
        assert_eq!(identity.role, PgRole::ReadOnly);
        assert_eq!(identity.tenant.as_deref(), Some("acme"));
        assert_eq!(
            identity.claims.get("team").map(String::as_str),
            Some("alpha")
        );
        assert_eq!(identity.claims.get("exp").map(String::as_str), Some("1100"));

        // Expiry / nbf boundaries.
        assert_eq!(cfg.validate(&token, 1100).unwrap_err(), JwtError::Expired);
        assert_eq!(
            cfg.validate(&token, 899).unwrap_err(),
            JwtError::NotYetValid
        );
        let leeway = cfg.clone().with_leeway_secs(5);
        assert!(leeway.validate(&token, 1104).is_ok());
        assert_eq!(
            leeway.validate(&token, 1105).unwrap_err(),
            JwtError::Expired
        );

        // Wrong sig, wrong alg, wrong issuer/audience.
        let tampered = sign_hs256(header, payload, b"wrong-secret");
        assert_eq!(
            cfg.validate(&tampered, 1000).unwrap_err(),
            JwtError::InvalidSignature
        );
        let none_header = r#"{"alg":"none"}"#;
        let none_token = format!(
            "{}.{}.{}",
            b64(none_header.as_bytes()),
            b64(payload.as_bytes()),
            b64(b"x")
        );
        assert!(matches!(
            cfg.validate(&none_token, 1000),
            Err(JwtError::UnsupportedAlgorithm(_))
        ));
        let wrong_iss = sign_hs256(
            header,
            &payload.replace("issuer.example", "evil.example"),
            b"top-secret",
        );
        assert_eq!(
            cfg.validate(&wrong_iss, 1000).unwrap_err(),
            JwtError::InvalidIssuer
        );
        let wrong_aud = sign_hs256(
            header,
            &payload.replace("axiondb", "other-aud"),
            b"top-secret",
        );
        assert_eq!(
            cfg.validate(&wrong_aud, 1000).unwrap_err(),
            JwtError::InvalidAudience
        );

        // Arrays and role mapping work; unknown roles fail closed.
        let roles_payload = r#"{"sub":"bob","iss":"https://issuer.example","aud":"axiondb","exp":2000,"roles":["reader","editor"]}"#;
        let roles_token = sign_hs256(header, roles_payload, b"top-secret");
        assert_eq!(
            cfg.validate(&roles_token, 1000).unwrap().role,
            PgRole::ReadWrite
        );
        let bad_role_payload = r#"{"sub":"bob","iss":"https://issuer.example","aud":"axiondb","exp":2000,"role":"root-evil"}"#;
        let bad_role = sign_hs256(header, bad_role_payload, b"top-secret");
        assert!(matches!(
            cfg.validate(&bad_role, 1000),
            Err(JwtError::InvalidClaims(_))
        ));

        // Missing exp is rejected by default.
        let no_exp = sign_hs256(
            header,
            r#"{"sub":"bob","iss":"https://issuer.example","aud":"axiondb"}"#,
            b"top-secret",
        );
        assert_eq!(
            cfg.validate(&no_exp, 1000).unwrap_err(),
            JwtError::MissingClaim("exp".into())
        );
        assert!(cfg
            .clone()
            .with_require_exp(false)
            .validate(&no_exp, 1000)
            .is_ok());
        let _ = SystemRandom::new();
    }

    #[test]
    fn jwks_json_parses_oct_and_rs256_jwk_shapes() {
        // oct key from RFC 7517 style JWKS.
        let jwks = r#"{"keys":[{"kty":"oct","kid":"sym1","k":"c2VjcmV0LWtleS1ieXRlcw"}]}"#;
        let cfg = JwtConfig::new().with_jwks_json(jwks).unwrap();
        let header = r#"{"alg":"HS256","kid":"sym1"}"#;
        let payload = r#"{"sub":"u","exp":9999999999}"#;
        let token = sign_hs256(header, payload, b"secret-key-bytes");
        assert_eq!(cfg.validate(&token, 1).unwrap().user, "u");
        assert!(cfg.hmac_secrets.contains_key("sym1"));

        // RSA n/e DER generation starts with SEQUENCE.
        let der = rsa_jwk_to_der("AQAB", "AQAB").unwrap();
        assert_eq!(der[0], 0x30);
        assert!(JwtConfig::new()
            .with_rs256_jwk("rsa1", "AQAB", "AQAB")
            .unwrap()
            .rsa_keys
            .contains_key("rsa1"));
        assert!(JwtConfig::new()
            .with_jwks_json("{\"keys\":[{\"kty\":\"EC\"}]}")
            .is_err());
    }
}
