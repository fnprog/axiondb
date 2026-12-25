//! Errors surfaced by the deterministic property graph engine.

use std::fmt;

use axion_hal::IoError;

use crate::types::GraphId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphError {
    NodeAlreadyExists(GraphId),
    EdgeAlreadyExists(GraphId),
    NodeNotFound(GraphId),
    EdgeNotFound(GraphId),
    /// Refused to delete a node that still has incident edges.
    ReferentialIntegrity {
        node: GraphId,
        incident_edges: usize,
    },
    InvalidId(String),
    InvalidLabel(String),
    InvalidProperty(String),
    InvalidConfig(String),
    InvalidWeight(String),
    CorruptSnapshot(String),
    CorruptWal(String),
    WalGap(String),
    /// Deterministic SQL/PGQ parsing, planning, or execution error.
    Sql(String),
    Io(IoError),
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GraphError::NodeAlreadyExists(id) => write!(f, "node already exists: {id}"),
            GraphError::EdgeAlreadyExists(id) => write!(f, "edge already exists: {id}"),
            GraphError::NodeNotFound(id) => write!(f, "node not found: {id}"),
            GraphError::EdgeNotFound(id) => write!(f, "edge not found: {id}"),
            GraphError::ReferentialIntegrity {
                node,
                incident_edges,
            } => write!(f, "node {node} still has {incident_edges} incident edge(s)"),
            GraphError::InvalidId(msg) => write!(f, "invalid graph id: {msg}"),
            GraphError::InvalidLabel(msg) => write!(f, "invalid graph label: {msg}"),
            GraphError::InvalidProperty(msg) => write!(f, "invalid graph property: {msg}"),
            GraphError::InvalidConfig(msg) => write!(f, "invalid graph config: {msg}"),
            GraphError::InvalidWeight(msg) => write!(f, "invalid graph edge weight: {msg}"),
            GraphError::CorruptSnapshot(msg) => write!(f, "corrupt graph snapshot: {msg}"),
            GraphError::CorruptWal(msg) => write!(f, "corrupt graph WAL: {msg}"),
            GraphError::WalGap(msg) => write!(f, "graph WAL gap: {msg}"),
            GraphError::Sql(msg) => write!(f, "graph sql error: {msg}"),
            GraphError::Io(err) => write!(f, "io error: {err}"),
        }
    }
}

impl std::error::Error for GraphError {}

impl From<IoError> for GraphError {
    fn from(value: IoError) -> Self {
        GraphError::Io(value)
    }
}

pub type GraphResult<T> = Result<T, GraphError>;
