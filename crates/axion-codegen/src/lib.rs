//! Declarative `.axion` schema DSL and compile-time Rust database generator (`axion-codegen`).

pub mod ast;
pub mod emit;
pub mod parser;

pub use ast::{AxionSchema, CodegenError, FieldDef, FieldType, ModelDef};
pub use emit::generate_rust;
pub use parser::parse_schema;
