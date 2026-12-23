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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDef {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub indexed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelDef {
    pub name: String,
    pub fields: Vec<FieldDef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxionSchema {
    pub models: Vec<ModelDef>,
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
