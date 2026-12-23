//! Errors surfaced by the lakehouse object store and table layer.

use std::fmt;

use axion_hal::IoError;

/// Errors returned by [`crate::ObjectStore`] backends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    NotFound,
    Conflict {
        expected: Option<u64>,
        actual: Option<u64>,
    },
    AlreadyExists,
    InvalidInput(String),
    Io(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::NotFound => write!(f, "object not found"),
            StoreError::Conflict { expected, actual } => {
                write!(
                    f,
                    "object version conflict: expected {expected:?}, actual {actual:?}"
                )
            }
            StoreError::AlreadyExists => write!(f, "object already exists"),
            StoreError::InvalidInput(msg) => write!(f, "invalid store input: {msg}"),
            StoreError::Io(msg) => write!(f, "store io error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<IoError> for StoreError {
    fn from(err: IoError) -> Self {
        match err {
            IoError::NotFound => StoreError::NotFound,
            IoError::InvalidInput(msg) => StoreError::InvalidInput(msg),
            other => StoreError::Io(other.to_string()),
        }
    }
}

/// Errors returned by the lakehouse table layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LakehouseError {
    Store(StoreError),
    NotFound(String),
    AlreadyExists(String),
    DuplicateKey,
    Schema(String),
    Corrupt(String),
    InvalidInput(String),
    RetriesExhausted,
}

impl fmt::Display for LakehouseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LakehouseError::Store(err) => write!(f, "{err}"),
            LakehouseError::NotFound(msg) => write!(f, "not found: {msg}"),
            LakehouseError::AlreadyExists(msg) => write!(f, "already exists: {msg}"),
            LakehouseError::DuplicateKey => write!(f, "duplicate primary key"),
            LakehouseError::Schema(msg) => write!(f, "schema error: {msg}"),
            LakehouseError::Corrupt(msg) => write!(f, "corrupt lakehouse object: {msg}"),
            LakehouseError::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            LakehouseError::RetriesExhausted => write!(f, "manifest conflict retries exhausted"),
        }
    }
}

impl std::error::Error for LakehouseError {}

impl From<StoreError> for LakehouseError {
    fn from(err: StoreError) -> Self {
        LakehouseError::Store(err)
    }
}

impl From<IoError> for LakehouseError {
    fn from(err: IoError) -> Self {
        LakehouseError::InvalidInput(err.to_string())
    }
}
