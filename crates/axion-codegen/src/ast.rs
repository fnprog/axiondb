//! AST and error types for the `.axion` schema DSL.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldType {
    Int,
    Float,
    Bool,
    Text,
    Blob,
    Date,
    Timestamp,
}

/// Parsed literal default value for a field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultValue {
    Int(i64),
    /// Canonical decimal text for a finite `f64` (keeps the AST `Eq`).
    Float(String),
    Bool(bool),
    Text(String),
    Blob(Vec<u8>),
    Date(i32),
    Timestamp(i64),
}

/// A generic `@name` or `@name(args...)` annotation. Arguments are kept raw
/// (trimmed, top-level comma split) for the consumer to interpret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribute {
    pub name: String,
    pub args: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDef {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub indexed: bool,
    pub default: Option<DefaultValue>,
    pub attributes: Vec<Attribute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelDef {
    pub name: String,
    pub fields: Vec<FieldDef>,
    pub attributes: Vec<Attribute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxionSchema {
    pub models: Vec<ModelDef>,
    pub directives: Vec<Attribute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodegenError {
    ParseError(String),
    ValidationError(String),
}

impl fmt::Display for CodegenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CodegenError::ParseError(msg) => write!(f, "schema parse error: {msg}"),
            CodegenError::ValidationError(msg) => write!(f, "schema validation error: {msg}"),
        }
    }
}

impl std::error::Error for CodegenError {}
