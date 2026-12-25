//! SQL DDL subset compilation via a deterministic temporary `TableEngine`.

use axion_hal::{FaultConfig, SimEnv};
use axion_manifest::{AxionManifest, TableLayout};
use axion_schema::TableEngine;

use crate::compile::entry_from_schema;
use crate::{CompileError, CompiledSchema};

fn schema_error(err: axion_schema::SchemaError) -> CompileError {
    CompileError::Schema(err.to_string())
}

/// Compiles SQL `CREATE TABLE` / `CREATE [UNIQUE] INDEX` DDL into an
/// `AxionManifest` (all tables use the default `Row` layout).
///
/// The DDL is executed against a fresh deterministic in-memory engine and the
/// resulting catalog schemas are captured, so the accepted subset matches the
/// engine's SQL parser (primary keys, `NOT NULL`, `DEFAULT`, `UNIQUE`,
/// `CHECK`, `FOREIGN KEY`, `GENERATED ... STORED`, and single-column indexes).
/// Non-DDL statements are ignored for schema extraction.
pub fn compile_sql_ddl(sql: &str) -> Result<CompiledSchema, CompileError> {
    if sql.trim().is_empty() {
        return Err(CompileError::Validation(
            "SQL DDL source must not be empty".to_string(),
        ));
    }
    let env = SimEnv::new(0, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned(env, "__axion_compile").map_err(schema_error)?;
    engine.execute_sql(sql).map_err(schema_error)?;

    let mut names = engine.list_tables().map_err(schema_error)?;
    names.sort();
    names.dedup();
    if names.is_empty() {
        return Err(CompileError::Validation(
            "SQL DDL did not create any tables".to_string(),
        ));
    }

    let mut manifest = AxionManifest::new();
    manifest.capabilities.insert("embedded".to_string());
    for name in &names {
        let schema = engine.get_table(name).map_err(schema_error)?;
        manifest
            .tables
            .insert(name.clone(), entry_from_schema(schema, TableLayout::Row));
    }
    manifest.validate()?;

    let tables = manifest.tables.keys().cloned().collect();
    let capabilities = manifest.capabilities.clone();
    Ok(CompiledSchema {
        manifest,
        generated_rust: String::new(),
        tables,
        capabilities,
        warnings: Vec::new(),
    })
}
