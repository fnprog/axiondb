//! Scoped admin bearer tokens and constant-time matching for the admin HTTP surface.

use std::collections::BTreeSet;
use std::fmt;

use ring::digest;
use subtle::ConstantTimeEq;

/// Bitflag scopes granted to an admin HTTP bearer token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct AdminScopes(u8);

impl AdminScopes {
    pub const EMPTY: Self = Self(0);
    /// Read-only GET endpoints: metrics, config, audit, keys, quotas, QoS, backups/jobs.
    pub const READ: Self = Self(1 << 0);
    /// Operational mutations: quota resets and QoS cancellation/clearing.
    pub const OPS: Self = Self(1 << 1);
    /// API-key creation and revocation.
    pub const KEYS: Self = Self(1 << 2);
    /// Online backup creation and job cancellation.
    pub const BACKUP: Self = Self(1 << 3);
    /// Everything, equivalent to `admin` in config.
    pub const FULL: Self =
        Self(Self::READ.0 | Self::OPS.0 | Self::KEYS.0 | Self::BACKUP.0);

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub fn parse(name: &str) -> Result<Self, String> {
        match name.trim().to_ascii_lowercase().as_str() {
            "read" | "readonly" | "read_only" => Ok(Self::READ),
            "ops" | "ops_write" => Ok(Self::OPS),
            "keys" => Ok(Self::KEYS),
            "backup" | "backups" => Ok(Self::BACKUP),
            "full" | "admin" => Ok(Self::FULL),
            other => Err(format!("unknown admin scope {other:?}")),
        }
    }

    pub fn labels(self) -> String {
        if self == Self::FULL {
            return "full".to_string();
        }
        let mut names = Vec::new();
        for (scope, name) in [
            (Self::READ, "read"),
            (Self::OPS, "ops"),
            (Self::KEYS, "keys"),
            (Self::BACKUP, "backup"),
        ] {
            if self.contains(scope) {
                names.push(name);
            }
        }
        if names.is_empty() {
            "none".to_string()
        } else {
            names.join(",")
        }
    }
}

impl std::ops::BitOr for AdminScopes {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        self.union(rhs)
    }
}

/// One scoped admin bearer token. `Debug` redacts the token value.
#[derive(Clone, PartialEq, Eq)]
pub struct AdminTokenEntry {
    pub token: String,
    pub scopes: AdminScopes,
    pub label: String,
}

impl AdminTokenEntry {
    pub fn new(token: impl Into<String>, scopes: AdminScopes) -> Self {
        Self {
            token: token.into(),
            scopes,
            label: "scoped".to_string(),
        }
    }

    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = label.into();
        self
    }
}

impl fmt::Debug for AdminTokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminTokenEntry")
            .field("label", &self.label)
            .field("scopes", &self.scopes)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Identity attached to an authenticated admin request (never contains the token).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminIdentity {
    pub label: String,
    pub scopes: AdminScopes,
}

impl AdminIdentity {
    pub fn audit_user(&self) -> String {
        format!("admin:{}", self.label)
    }
}

/// Compares hidden SHA-256 digests so runtime never depends on token length.
fn token_matches(expected: &str, provided: &str) -> bool {
    let expected_hash = digest::digest(&digest::SHA256, expected.as_bytes());
    let provided_hash = digest::digest(&digest::SHA256, provided.as_bytes());
    bool::from(expected_hash.as_ref().ct_eq(provided_hash.as_ref()))
}

/// Checks every configured token in deterministic order without early exit so a
/// wrong token cannot short-circuit based on match position.
pub fn match_admin_token(
    legacy_token: Option<&str>,
    scoped_tokens: &[AdminTokenEntry],
    authorization: Option<&str>,
) -> Option<AdminIdentity> {
    let provided = authorization.and_then(|header| header.strip_prefix("Bearer "))?;
    let mut matched = None;
    if let Some(expected) = legacy_token {
        if token_matches(expected, provided) {
            matched = Some(AdminIdentity {
                label: "legacy".to_string(),
                scopes: AdminScopes::FULL,
            });
        }
    }
    for entry in scoped_tokens {
        if token_matches(&entry.token, provided) {
            matched = Some(AdminIdentity {
                label: entry.label.clone(),
                scopes: entry.scopes,
            });
        }
    }
    matched
}

/// Validates token entries without ever including token values in error text.
pub fn validate_admin_auth(
    legacy_token: &Option<String>,
    entries: &[AdminTokenEntry],
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    if let Some(token) = legacy_token {
        if token.is_empty() {
            return Err("admin_token must not be empty".to_string());
        }
        if !seen.insert(token.as_str()) {
            return Err("duplicate admin token configured (admin_token)".to_string());
        }
    }
    for (idx, entry) in entries.iter().enumerate() {
        if entry.token.is_empty() {
            return Err(format!("admin token entry {idx} token must not be empty"));
        }
        if entry.scopes.is_empty() {
            return Err(format!("admin token entry {idx} must have at least one scope"));
        }
        if entry.label.is_empty() {
            return Err(format!("admin token entry {idx} label must not be empty"));
        }
        if !seen.insert(entry.token.as_str()) {
            return Err(format!(
                "duplicate admin token configured for entry {idx} (label {:?})",
                entry.label
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_parse_and_union() {
        assert_eq!(AdminScopes::parse("read").unwrap(), AdminScopes::READ);
        assert_eq!(AdminScopes::parse("OPS").unwrap(), AdminScopes::OPS);
        assert_eq!(AdminScopes::parse("keys").unwrap(), AdminScopes::KEYS);
        assert_eq!(AdminScopes::parse("backup").unwrap(), AdminScopes::BACKUP);
        assert_eq!(AdminScopes::parse("admin").unwrap(), AdminScopes::FULL);
        assert_eq!(AdminScopes::parse("full").unwrap(), AdminScopes::FULL);
        assert!(AdminScopes::parse("write").is_err());
        let combined = AdminScopes::READ | AdminScopes::KEYS;
        assert!(combined.contains(AdminScopes::READ));
        assert!(combined.contains(AdminScopes::KEYS));
        assert!(!combined.contains(AdminScopes::BACKUP));
        assert_eq!(combined.labels(), "read,keys");
    }

    #[test]
    fn matching_checks_scoped_and_legacy_tokens() {
        let entries = vec![
            AdminTokenEntry::new("alpha-token", AdminScopes::READ).with_label("reader"),
            AdminTokenEntry::new("beta-token", AdminScopes::KEYS | AdminScopes::BACKUP)
                .with_label("keybackup"),
        ];
        let reader = match_admin_token(None, &entries, Some("Bearer alpha-token")).unwrap();
        assert_eq!(reader.label, "reader");
        assert_eq!(reader.scopes, AdminScopes::READ);
        let keybackup =
            match_admin_token(None, &entries, Some("Bearer beta-token")).unwrap();
        assert_eq!(keybackup.scopes, AdminScopes::KEYS | AdminScopes::BACKUP);
        let legacy = match_admin_token(Some("gamma"), &entries, Some("Bearer gamma")).unwrap();
        assert_eq!(legacy.scopes, AdminScopes::FULL);
        assert!(match_admin_token(Some("gamma"), &entries, Some("Bearer wrong")).is_none());
        assert!(match_admin_token(Some("gamma"), &entries, Some("alpha-token")).is_none());
        assert!(match_admin_token(Some("gamma"), &entries, None).is_none());
    }

    #[test]
    fn token_matching_hashes_before_compare_independent_of_length() {
        assert!(token_matches("secret", "secret"));
        assert!(token_matches("", ""));
        assert!(!token_matches("secret", "secret-longer"));
        assert!(!token_matches("secret-longer", "secret"));
        assert!(!token_matches("secret", ""));
        assert!(!token_matches("", "secret"));
        assert!(!token_matches("secret", "secreT"));
    }

    #[test]
    fn validation_rejects_empty_and_duplicate_tokens_without_leaking() {
        let empty = vec![AdminTokenEntry::new("", AdminScopes::READ)];
        assert!(validate_admin_auth(&None, &empty)
            .unwrap_err()
            .contains("must not be empty"));
        let dup = vec![
            AdminTokenEntry::new("secret-one", AdminScopes::READ).with_label("a"),
            AdminTokenEntry::new("secret-one", AdminScopes::OPS).with_label("b"),
        ];
        let err = validate_admin_auth(&None, &dup).unwrap_err();
        assert!(err.contains("duplicate"));
        assert!(!err.contains("secret-one"));
        let debug = format!("{:?}", dup[0]);
        assert!(!debug.contains("secret-one"));
        assert!(debug.contains("redacted"));
    }
}
