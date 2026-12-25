//! Compiled capability registry and profile resolution.
//!
//! Profiles are comma/whitespace-separated capability names:
//! `embedded` (default), `server`, `analytics`, `search`, `sync`, `ha`,
//! `graph`, `hybrid`, `cluster`, or `full`. Parsing expands dependency closure; validation fails
//! closed when a requested capability was not compiled under Cargo features.

use std::collections::BTreeSet;

use axion_manifest::AxionManifest;

use crate::AxionError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CapabilityId {
    Embedded,
    SqlHttp,
    Server,
    Analytics,
    Search,
    Sync,
    Ha,
    Graph,
    Hybrid,
    Doc,
    Lakehouse,
    Cluster,
}

const DEPS_EMPTY: &[CapabilityId] = &[];
const DEPS_EMBEDDED: &[CapabilityId] = &[CapabilityId::Embedded];
const DEPS_SERVER: &[CapabilityId] = &[CapabilityId::Embedded, CapabilityId::SqlHttp];
const DEPS_CLUSTER: &[CapabilityId] = &[CapabilityId::Server, CapabilityId::Ha];

impl CapabilityId {
    /// Canonical registry order.
    pub const ALL: [CapabilityId; 12] = [
        CapabilityId::Embedded,
        CapabilityId::SqlHttp,
        CapabilityId::Server,
        CapabilityId::Analytics,
        CapabilityId::Search,
        CapabilityId::Sync,
        CapabilityId::Ha,
        CapabilityId::Graph,
        CapabilityId::Hybrid,
        CapabilityId::Doc,
        CapabilityId::Lakehouse,
        CapabilityId::Cluster,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            CapabilityId::Embedded => "embedded",
            CapabilityId::SqlHttp => "sql-http",
            CapabilityId::Server => "server",
            CapabilityId::Analytics => "analytics",
            CapabilityId::Search => "search",
            CapabilityId::Sync => "sync",
            CapabilityId::Ha => "ha",
            CapabilityId::Graph => "graph",
            CapabilityId::Hybrid => "hybrid",
            CapabilityId::Doc => "doc",
            CapabilityId::Lakehouse => "lakehouse",
            CapabilityId::Cluster => "cluster",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|id| id.as_str().eq_ignore_ascii_case(name))
    }

    pub fn dependencies(self) -> &'static [CapabilityId] {
        match self {
            CapabilityId::Embedded => DEPS_EMPTY,
            CapabilityId::SqlHttp
            | CapabilityId::Analytics
            | CapabilityId::Search
            | CapabilityId::Sync
            | CapabilityId::Ha
            | CapabilityId::Graph
            | CapabilityId::Hybrid
            | CapabilityId::Doc
            | CapabilityId::Lakehouse => DEPS_EMBEDDED,
            CapabilityId::Server => DEPS_SERVER,
            CapabilityId::Cluster => DEPS_CLUSTER,
        }
    }

    /// Whether this capability was compiled under the active Cargo features.
    pub fn compiled(self) -> bool {
        match self {
            CapabilityId::Embedded => true,
            CapabilityId::SqlHttp => cfg!(feature = "sql-http"),
            CapabilityId::Server => cfg!(feature = "server"),
            CapabilityId::Analytics => cfg!(feature = "analytics"),
            CapabilityId::Search => cfg!(feature = "search"),
            CapabilityId::Sync => cfg!(feature = "sync"),
            CapabilityId::Ha => cfg!(feature = "ha"),
            CapabilityId::Graph => cfg!(feature = "graph"),
            CapabilityId::Hybrid => cfg!(feature = "hybrid"),
            CapabilityId::Doc => cfg!(feature = "doc"),
            CapabilityId::Lakehouse => cfg!(feature = "analytics"),
            // Cluster composes the server frontends with HA replication; there
            // is no separate enable-all feature.
            CapabilityId::Cluster => cfg!(all(feature = "server", feature = "ha")),
        }
    }

    pub fn descriptor(self) -> CapabilityDescriptor {
        CapabilityDescriptor {
            id: self,
            version: "1",
            description: match self {
                CapabilityId::Embedded => {
                    "Embedded row SQL engine, transactions, and WAL/LSM storage"
                }
                CapabilityId::SqlHttp => "JSON-over-HTTP SQL frontend",
                CapabilityId::Server => "Local server profile: PGWire plus SQL HTTP frontends",
                CapabilityId::Analytics => "Compiled columnar/Arrow/lakehouse hooks plus read-only analytics IPC serving API",
                CapabilityId::Search => "Full-text and vector search capability",
                CapabilityId::Sync => "Local-first sync authority/replica state machines",
                CapabilityId::Ha => "Synchronous HA replication and fencing adapter",
                CapabilityId::Graph => "Deterministic property graph, CSR adjacency, and graph algorithms",
                CapabilityId::Hybrid => "Hybrid row/columnar/lakehouse SQL routing and projection maintenance",
                CapabilityId::Doc => "Embedded JSONB document store with path indexes and auto IDs",
                CapabilityId::Lakehouse => "Local/HTTP lakehouse branch/tag/time-travel capability",
                CapabilityId::Cluster => "Scale-out cluster composition (server + HA gate; sharded SQL router prototype in axion-sharding)",
            },
            dependencies: self.dependencies(),
            feature_gate: match self {
                CapabilityId::Embedded => None,
                CapabilityId::SqlHttp => Some("sql-http"),
                CapabilityId::Server => Some("server"),
                CapabilityId::Analytics => Some("analytics"),
                CapabilityId::Search => Some("search"),
                CapabilityId::Sync => Some("sync"),
                CapabilityId::Ha => Some("ha"),
                CapabilityId::Graph => Some("graph"),
                CapabilityId::Hybrid => Some("hybrid"),
                CapabilityId::Doc => Some("doc"),
                CapabilityId::Lakehouse => Some("analytics"),
                CapabilityId::Cluster => Some("server+ha"),
            },
            status: match self {
                CapabilityId::Embedded
                | CapabilityId::SqlHttp
                | CapabilityId::Server
                | CapabilityId::Search
                | CapabilityId::Sync
                | CapabilityId::Ha => CapabilityStatus::Stable,
                CapabilityId::Analytics
                | CapabilityId::Graph
                | CapabilityId::Hybrid
                | CapabilityId::Doc
                | CapabilityId::Lakehouse => CapabilityStatus::Experimental,
                CapabilityId::Cluster => CapabilityStatus::Planned,
            },
            compiled: self.compiled(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityStatus {
    Stable,
    Experimental,
    Planned,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityDescriptor {
    pub id: CapabilityId,
    pub version: &'static str,
    pub description: &'static str,
    pub dependencies: &'static [CapabilityId],
    pub feature_gate: Option<&'static str>,
    pub status: CapabilityStatus,
    pub compiled: bool,
}

/// Returns descriptors for every registered capability in canonical order.
pub fn capability_registry() -> Vec<CapabilityDescriptor> {
    CapabilityId::ALL
        .into_iter()
        .map(CapabilityId::descriptor)
        .collect()
}

pub fn capability(id: CapabilityId) -> CapabilityDescriptor {
    id.descriptor()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    requested: BTreeSet<CapabilityId>,
    resolved: BTreeSet<CapabilityId>,
}

impl Capabilities {
    pub fn embedded() -> Self {
        Self::from_requested(BTreeSet::from([CapabilityId::Embedded]))
    }

    /// Parses a profile/capability list (`full` expands to every capability).
    pub fn parse(input: &str) -> Result<Self, AxionError> {
        Ok(Self::from_requested(parse_tokens(input)?))
    }

    fn from_requested(requested: BTreeSet<CapabilityId>) -> Self {
        let mut resolved = requested.clone();
        let mut stack: Vec<CapabilityId> = requested.iter().copied().collect();
        while let Some(id) = stack.pop() {
            for dep in id.dependencies() {
                if resolved.insert(*dep) {
                    stack.push(*dep);
                }
            }
        }
        Self {
            requested,
            resolved,
        }
    }

    /// Resolved capability set including implicit dependencies.
    pub fn iter(&self) -> impl Iterator<Item = CapabilityId> + '_ {
        self.resolved.iter().copied()
    }

    pub fn contains(&self, id: CapabilityId) -> bool {
        self.resolved.contains(&id)
    }

    pub fn requested(&self) -> impl Iterator<Item = CapabilityId> + '_ {
        self.requested.iter().copied()
    }

    pub fn descriptors(&self) -> Vec<CapabilityDescriptor> {
        CapabilityId::ALL
            .into_iter()
            .filter(|id| self.resolved.contains(id))
            .map(CapabilityId::descriptor)
            .collect()
    }

    /// Names written into manifest capability lists.
    pub fn manifest_capability_names(&self) -> BTreeSet<String> {
        self.resolved
            .iter()
            .map(|id| id.as_str().to_string())
            .collect()
    }

    /// Fails closed unless every requested and resolved capability is compiled.
    pub fn validate(&self) -> Result<(), AxionError> {
        for id in &self.requested {
            if !id.compiled() {
                let desc = id.descriptor();
                return Err(AxionError::UnsupportedCapability {
                    capability: id.as_str().to_string(),
                    feature_gate: desc.feature_gate,
                });
            }
        }
        for id in &self.resolved {
            if !id.compiled() {
                let desc = id.descriptor();
                return Err(AxionError::UnsupportedCapability {
                    capability: id.as_str().to_string(),
                    feature_gate: desc.feature_gate,
                });
            }
        }
        Ok(())
    }

    /// Validates that every capability required by a manifest is both compiled
    /// and enabled by this capability set.
    pub fn validate_manifest(&self, manifest: &AxionManifest) -> Result<(), AxionError> {
        for name in &manifest.capabilities {
            let Some(id) = CapabilityId::parse(name) else {
                return Err(AxionError::UnknownCapability(name.clone()));
            };
            let desc = id.descriptor();
            if !desc.compiled {
                return Err(AxionError::UnsupportedCapability {
                    capability: name.clone(),
                    feature_gate: desc.feature_gate,
                });
            }
            if !self.contains(id) {
                return Err(AxionError::CapabilityNotEnabled(name.clone()));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Profile {
    source: String,
    capabilities: Capabilities,
}

impl Profile {
    pub fn embedded() -> Self {
        Self {
            source: "embedded".to_string(),
            capabilities: Capabilities::embedded(),
        }
    }

    pub fn parse(input: &str) -> Result<Self, AxionError> {
        let trimmed = input.trim();
        let has_token = trimmed
            .split(|c: char| c == ',' || c.is_whitespace())
            .any(|token| !token.is_empty());
        let source = if has_token {
            trimmed.to_string()
        } else {
            "embedded".to_string()
        };
        let capabilities = Capabilities::parse(&source)?;
        Ok(Self {
            source,
            capabilities,
        })
    }

    /// Parses and validates in one step (used by `open_with_profile`).
    pub fn parse_validated(input: &str) -> Result<Self, AxionError> {
        let profile = Self::parse(input)?;
        profile.validate()?;
        Ok(profile)
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    pub fn validate(&self) -> Result<(), AxionError> {
        self.capabilities.validate()
    }
}

fn parse_tokens(input: &str) -> Result<BTreeSet<CapabilityId>, AxionError> {
    let mut requested = BTreeSet::new();
    let mut saw_token = false;
    for raw in input.split(|c: char| c == ',' || c.is_whitespace()) {
        let token = raw.trim();
        if token.is_empty() {
            continue;
        }
        saw_token = true;
        if token.eq_ignore_ascii_case("full") {
            requested.extend(CapabilityId::ALL);
            continue;
        }
        match CapabilityId::parse(token) {
            Some(id) => {
                requested.insert(id);
            }
            None => return Err(AxionError::UnknownCapability(token.to_string())),
        }
    }
    if !saw_token {
        requested.insert(CapabilityId::Embedded);
    }
    Ok(requested)
}

/// Resolves a profile with explicit precedence: CLI > config > environment.
/// Empty/whitespace-only values are treated as unset. Defaults to `embedded`.
pub fn resolve_profile(
    cli: Option<&str>,
    config: Option<&str>,
    env: Option<&str>,
) -> Result<Profile, AxionError> {
    let selected = [cli, config, env]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|value| !value.is_empty())
        .unwrap_or("embedded");
    Profile::parse(selected)
}

/// Convenience wrapper returning the resolved capabilities from [`resolve_profile`].
pub fn resolve_capabilities(
    cli: Option<&str>,
    config: Option<&str>,
    env: Option<&str>,
) -> Result<Capabilities, AxionError> {
    resolve_profile(cli, config, env).map(|profile| profile.capabilities().clone())
}
