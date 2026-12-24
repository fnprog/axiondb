//! Error type shared by CDC connectors.

use std::fmt;

use axion_hal::IoError;
use axion_schema::SchemaError;

#[derive(Debug, Clone, PartialEq)]
pub enum ConnectorError {
    Io(String),
    Json(String),
    Schema(SchemaError),
    Config(String),
    Protocol(String),
    Mapping(String),
    MalformedRecord { line: u64, message: String },
    HttpStatus { status: u16, body: String },
    Broker { code: i16, message: String },
    RetryExhausted { attempts: u32, last: String },
}

impl ConnectorError {
    pub fn malformed(line: u64, message: impl Into<String>) -> Self {
        Self::MalformedRecord {
            line,
            message: message.into(),
        }
    }
}

impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectorError::Io(msg) => write!(f, "connector io error: {msg}"),
            ConnectorError::Json(msg) => write!(f, "invalid JSON: {msg}"),
            ConnectorError::Schema(err) => write!(f, "schema error: {err}"),
            ConnectorError::Config(msg) => write!(f, "connector config error: {msg}"),
            ConnectorError::Protocol(msg) => write!(f, "connector protocol error: {msg}"),
            ConnectorError::Mapping(msg) => write!(f, "source mapping error: {msg}"),
            ConnectorError::MalformedRecord { line, message } => {
                write!(f, "malformed record at line {line}: {message}")
            }
            ConnectorError::HttpStatus { status, body } => {
                write!(f, "HTTP status {status}: {body}")
            }
            ConnectorError::Broker { code, message } => {
                write!(f, "broker error {code}: {message}")
            }
            ConnectorError::RetryExhausted { attempts, last } => {
                write!(f, "retry exhausted after {attempts} attempts: {last}")
            }
        }
    }
}

impl std::error::Error for ConnectorError {}

impl From<std::io::Error> for ConnectorError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

impl From<IoError> for ConnectorError {
    fn from(err: IoError) -> Self {
        Self::Io(err.to_string())
    }
}

impl From<SchemaError> for ConnectorError {
    fn from(err: SchemaError) -> Self {
        Self::Schema(err)
    }
}
