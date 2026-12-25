//! Errors surfaced by the hybrid row/columnar table layer.

use std::fmt;

use axion_hal::IoError;
use axion_schema::SchemaError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HybridError {
    Schema(SchemaError),
    Io(IoError),
    ManifestCorrupt(String),
    MissingProjection,
    StaleProjection(String),
    CorruptProjection(String),
    TransactionActive,
    ColdMissing,
    ColdStale(String),
    ColdCorrupt(String),
    Unsupported(String),
    InvalidQuery(String),
}

impl HybridError {
    /// True for projection-side failures that an `Auto` reader may bypass via the row path.
    pub fn is_projection_error(&self) -> bool {
        matches!(
            self,
            HybridError::ManifestCorrupt(_)
                | HybridError::MissingProjection
                | HybridError::StaleProjection(_)
                | HybridError::CorruptProjection(_)
                | HybridError::ColdMissing
                | HybridError::ColdStale(_)
                | HybridError::ColdCorrupt(_)
        )
    }
}

impl fmt::Display for HybridError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HybridError::Schema(err) => write!(f, "schema error: {err}"),
            HybridError::Io(err) => write!(f, "io error: {err}"),
            HybridError::ManifestCorrupt(msg) => write!(f, "hybrid manifest corrupt: {msg}"),
            HybridError::MissingProjection => write!(f, "hybrid columnar projection is missing"),
            HybridError::StaleProjection(msg) => {
                write!(f, "hybrid columnar projection is stale: {msg}")
            }
            HybridError::CorruptProjection(msg) => {
                write!(f, "hybrid columnar projection is corrupt: {msg}")
            }
            HybridError::TransactionActive => {
                write!(f, "operation is not allowed while a transaction is active")
            }
            HybridError::ColdMissing => write!(f, "hybrid cold lakehouse snapshot is missing"),
            HybridError::ColdStale(msg) => {
                write!(f, "hybrid cold lakehouse snapshot is stale: {msg}")
            }
            HybridError::ColdCorrupt(msg) => {
                write!(f, "hybrid cold lakehouse snapshot is corrupt: {msg}")
            }
            HybridError::Unsupported(msg) => write!(f, "unsupported hybrid operation: {msg}"),
            HybridError::InvalidQuery(msg) => write!(f, "invalid hybrid analytical query: {msg}"),
        }
    }
}

impl std::error::Error for HybridError {}

impl From<SchemaError> for HybridError {
    fn from(value: SchemaError) -> Self {
        HybridError::Schema(value)
    }
}

impl From<IoError> for HybridError {
    fn from(value: IoError) -> Self {
        HybridError::Io(value)
    }
}

pub type HybridResult<T> = Result<T, HybridError>;
