//! Applies a compiled manifest schema to a `TableEngine`.

use std::collections::BTreeSet;

use axion_hal::Environment;
use axion_manifest::AxionManifest;
use axion_schema::{IndexDef, SchemaError, TableEngine, TableSchema};

use crate::CompileError;

fn schema_error(err: SchemaError) -> CompileError {
    CompileError::Schema(err.to_string())
}

fn index_signature(
    schema: &TableSchema,
) -> Vec<(String, Vec<String>, bool, Option<axion_schema::TextCollation>)> {
    let mut rows: Vec<(String, Vec<String>, bool, Option<axion_schema::TextCollation>)> =
        schema
            .indexes
            .iter()
            .map(|index| {
                let columns = index
                    .all_column_indices()
                    .map(|idx| schema.columns[idx].name.clone())
                    .collect();
                (index.name.clone(), columns, index.unique, index.collation)
            })
            .collect();
    rows.sort();
    rows
}

fn schema_matches(existing: &TableSchema, desired: &TableSchema) -> bool {
    existing.name == desired.name
        && existing.pk_idx == desired.pk_idx
        && existing.columns == desired.columns
        && existing.checks == desired.checks
        && existing.foreign_keys == desired.foreign_keys
        && existing.valid_time == desired.valid_time
        && index_signature(existing) == index_signature(desired)
}

fn is_auto_unique(schema: &TableSchema, index: &IndexDef) -> bool {
    for (idx, column) in schema.columns.iter().enumerate() {
        if idx == schema.pk_idx || !column.unique {
            continue;
        }
        if index.unique
            && index.column_idx == idx
            && index.extra_column_indices.is_empty()
            && index.name == format!("__uniq_{}_{}", schema.name, column.name)
        {
            return true;
        }
    }
    false
}

/// Applies manifest table schemas (columns, constraints, and single-column
/// indexes) to `engine`.
///
/// Missing tables are created; existing tables must be structurally compatible
/// (ids are ignored). Manifest-only descriptors such as projections, policies,
/// and full-text/vector/zone-map index metadata are validated by
/// `AxionManifest::validate` but are not materialized into the row engine.
pub fn apply_manifest<E: Environment>(
    engine: &mut TableEngine<E>,
    manifest: &AxionManifest,
) -> Result<(), CompileError> {
    manifest.validate()?;

    // Preflight so obvious incompatibilities fail before mutating the engine.
    let existing_names: BTreeSet<String> = engine
        .list_tables()
        .map_err(schema_error)?
        .into_iter()
        .collect();
    for (table_name, entry) in &manifest.tables {
        for index in &entry.schema.indexes {
            if !index.extra_column_indices.is_empty() && !is_auto_unique(&entry.schema, index) {
                return Err(CompileError::Unsupported(format!(
                    "composite index `{}` on table `{table_name}` cannot be applied to TableEngine",
                    index.name
                )));
            }
        }
        if existing_names.contains(table_name) {
            let existing = engine.get_table(table_name).map_err(schema_error)?;
            if !schema_matches(&existing, &entry.schema) {
                return Err(CompileError::Validation(format!(
                    "existing table `{table_name}` does not match manifest schema"
                )));
            }
        }
    }

    for (table_name, entry) in &manifest.tables {
        if existing_names.contains(table_name) {
            continue;
        }
        let schema = &entry.schema;
        engine
            .create_table_with_valid_time_and_constraints(
                table_name,
                schema.columns.clone(),
                schema.checks.clone(),
                Vec::new(),
                schema.foreign_keys.clone(),
                schema.valid_time.clone(),
                false,
            )
            .map_err(schema_error)?;

        for index in &schema.indexes {
            if is_auto_unique(schema, index) {
                continue;
            }
            let column_name = &schema.columns[index.column_idx].name;
            if index.collation.is_some() {
                engine
                    .create_index_with_collation(
                        table_name,
                        &index.name,
                        column_name,
                        index.collation,
                        index.unique,
                        false,
                    )
                    .map_err(schema_error)?;
            } else {
                engine
                    .create_index(
                        table_name,
                        &index.name,
                        column_name,
                        index.unique,
                        false,
                    )
                    .map_err(schema_error)?;
            }
        }
    }
    Ok(())
}
