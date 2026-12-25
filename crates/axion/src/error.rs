use std::fmt;

use axion_hal::IoError;
use axion_manifest::ManifestError;
use axion_schema::SchemaError;

#[derive(Debug)]
pub enum AxionError {
    Io(IoError),
    Schema(SchemaError),
    Manifest(ManifestError),
    UnknownCapability(String),
    /// A requested capability is not compiled into this build.
    UnsupportedCapability {
        capability: String,
        feature_gate: Option<&'static str>,
    },
    /// A manifest requires a capability that is compiled but not part of the
    /// active runtime profile.
    CapabilityNotEnabled(String),
    /// The embedded engine handle was closed (for example after a failed reopen).
    Closed,
    /// `query` received a statement that did not produce rows.
    ExpectedRows,
    MemoryBackendNotReopenable,
    /// Only disk-backed engines (`OsEnv`) can be handed to network frontends.
    MemoryBackendNotShareable,
    /// Only disk-backed handles can persist a graph snapshot sidecar.
    MemoryBackendNotPersistent,
    /// Invalid server configuration or unsupported endpoint/profile combination.
    ServerConfig(String),
    /// Server lifecycle failure (thread/spawn/lock).
    Server(String),
    /// Compiler/validation failure when applying a manifest.
    #[cfg(feature = "compiler")]
    Compiler(String),
    /// Property-graph operation failure.
    #[cfg(feature = "graph")]
    Graph(axion_graph::GraphError),
    /// Analytics serving/query failure (feature `analytics`).
    #[cfg(feature = "analytics")]
    Analytics(String),
    /// Hybrid row/columnar operation failure.
    #[cfg(feature = "hybrid")]
    Hybrid(axion_hybrid::HybridError),
}

impl fmt::Display for AxionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AxionError::Io(err) => write!(f, "I/O error: {err}"),
            AxionError::Schema(err) => write!(f, "SQL error: {err}"),
            AxionError::Manifest(err) => write!(f, "manifest error: {err}"),
            AxionError::UnknownCapability(name) => {
                write!(f, "unknown capability or profile token `{name}`")
            }
            AxionError::UnsupportedCapability {
                capability,
                feature_gate,
            } => match feature_gate {
                Some(feature) => write!(
                    f,
                    "capability `{capability}` is not compiled (enable Cargo feature `{feature}`)"
                ),
                None => write!(f, "capability `{capability}` is not compiled in this build"),
            },
            AxionError::CapabilityNotEnabled(name) => write!(
                f,
                "manifest requires capability `{name}` which is not enabled by the active profile"
            ),
            AxionError::Closed => write!(f, "database handle is closed"),
            AxionError::ExpectedRows => {
                write!(f, "statement did not return a row set")
            }
            AxionError::MemoryBackendNotReopenable => {
                write!(f, "in-memory database cannot be reopened")
            }
            AxionError::MemoryBackendNotShareable => {
                write!(f, "in-memory database cannot be shared with a server")
            }
            AxionError::MemoryBackendNotPersistent => {
                write!(f, "in-memory database cannot persist a graph snapshot")
            }
            AxionError::ServerConfig(msg) => write!(f, "server configuration error: {msg}"),
            AxionError::Server(msg) => write!(f, "server error: {msg}"),
            #[cfg(feature = "compiler")]
            AxionError::Compiler(msg) => write!(f, "compiler error: {msg}"),
            #[cfg(feature = "graph")]
            AxionError::Graph(err) => write!(f, "graph error: {err}"),
            #[cfg(feature = "analytics")]
            AxionError::Analytics(msg) => write!(f, "analytics error: {msg}"),
            #[cfg(feature = "hybrid")]
            AxionError::Hybrid(err) => write!(f, "hybrid error: {err}"),
        }
    }
}

impl std::error::Error for AxionError {}

impl From<IoError> for AxionError {
    fn from(err: IoError) -> Self {
        AxionError::Io(err)
    }
}

impl From<SchemaError> for AxionError {
    fn from(err: SchemaError) -> Self {
        AxionError::Schema(err)
    }
}

impl From<ManifestError> for AxionError {
    fn from(err: ManifestError) -> Self {
        AxionError::Manifest(err)
    }
}

#[cfg(feature = "graph")]
impl From<axion_graph::GraphError> for AxionError {
    fn from(err: axion_graph::GraphError) -> Self {
        AxionError::Graph(err)
    }
}

#[cfg(feature = "hybrid")]
impl From<axion_hybrid::HybridError> for AxionError {
    fn from(err: axion_hybrid::HybridError) -> Self {
        match err {
            axion_hybrid::HybridError::Schema(err) => AxionError::Schema(err),
            axion_hybrid::HybridError::Io(err) => AxionError::Io(err),
            other => AxionError::Hybrid(other),
        }
    }
}

#[cfg(feature = "compiler")]
impl From<axion_compiler::CompileError> for AxionError {
    fn from(err: axion_compiler::CompileError) -> Self {
        match err {
            axion_compiler::CompileError::Manifest(err) => AxionError::Manifest(err),
            other => AxionError::Compiler(other.to_string()),
        }
    }
}
