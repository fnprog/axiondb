//! Applies a compiled manifest schema to a `TableEngine`.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::Environment;
use axion_manifest::{AxionManifest, IndexKind, TableEntry};
use axion_schema::{IndexDef, SchemaError, SystemTimeDef, TableEngine, TableSchema};

use crate::CompileError;

fn schema_error(err: SchemaError) -> CompileError {
    CompileError::Schema(err.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IndexSpec {
    name: String,
    column: String,
    unique: bool,
    zone_map: bool,
    collation: Option<axion_schema::TextCollation>,
}

impl IndexSpec {
    fn matches(&self, other: &IndexSpec) -> bool {
        self.name == other.name
            && self.column == other.column
            && self.unique == other.unique
            && self.zone_map == other.zone_map
            && self.collation == other.collation
    }
}

/// Non-mutating preflight plan for manifest application.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManifestApplicationPlan {
    /// Tables that will be created (sorted by name).
    pub tables_to_create: Vec<String>,
    /// `(table, index)` pairs that will be materialized into the engine, sorted.
    pub indexes_to_create: Vec<(String, String)>,
}

fn schema_index_specs(schema: &TableSchema) -> Vec<IndexSpec> {
    schema
        .indexes
        .iter()
        .map(|index| IndexSpec {
            name: index.name.clone(),
            column: schema
                .columns
                .get(index.column_idx)
                .map(|column| column.name.clone())
                .unwrap_or_default(),
            unique: index.unique,
            zone_map: index.zone_map,
            collation: index.collation,
        })
        .collect()
}

/// Resolves physical single-column indexes from schema indexes plus manifest
/// B-tree/zone-map descriptors (deduplicated by name). Full-text/vector and
/// composite descriptors remain manifest metadata.
fn desired_index_specs(entry: &TableEntry) -> Result<Vec<IndexSpec>, CompileError> {
    let mut specs: BTreeMap<String, IndexSpec> = BTreeMap::new();
    for spec in schema_index_specs(&entry.schema) {
        if spec.column.is_empty() {
            return Err(CompileError::Validation(format!(
                "index `{}` on table `{}` references a missing column",
                spec.name, entry.schema.name
            )));
        }
        if let Some(prev) = specs.insert(spec.name.clone(), spec) {
            return Err(CompileError::Validation(format!(
                "duplicate index `{}` on table `{}`",
                prev.name, entry.schema.name
            )));
        }
    }
    for index in &entry.indexes {
        let physical = matches!(index.kind, IndexKind::Btree | IndexKind::ZoneMap)
            && index.columns.len() == 1;
        if !physical {
            continue;
        }
        if index.kind == IndexKind::ZoneMap && index.unique {
            return Err(CompileError::Validation(format!(
                "zone-map index `{}` on table `{}` must not be unique",
                index.name, entry.schema.name
            )));
        }
        let schema_collation = entry
            .schema
            .indexes
            .iter()
            .find(|idx| idx.name == index.name)
            .and_then(|idx| idx.collation);
        let spec = IndexSpec {
            name: index.name.clone(),
            column: index.columns[0].clone(),
            unique: index.unique,
            zone_map: index.kind == IndexKind::ZoneMap,
            collation: schema_collation,
        };
        if let Some(prev) = specs.get(&spec.name) {
            if !prev.matches(&spec) {
                return Err(CompileError::Validation(format!(
                    "index `{}` on table `{}` has conflicting physical definitions",
                    spec.name, entry.schema.name
                )));
            }
        } else {
            specs.insert(spec.name.clone(), spec);
        }
    }
    Ok(specs.into_values().collect())
}

fn schema_base_matches(
    existing: &TableSchema,
    desired: &TableSchema,
    default_system_time: bool,
) -> bool {
    let expected_system_time = desired.system_time.clone().or_else(|| {
        if default_system_time {
            Some(SystemTimeDef::default())
        } else {
            None
        }
    });
    existing.name == desired.name
        && existing.pk_idx == desired.pk_idx
        && existing.columns == desired.columns
        && existing.checks == desired.checks
        && existing.foreign_keys == desired.foreign_keys
        && existing.valid_time == desired.valid_time
        && existing.system_time == expected_system_time
}

fn is_auto_unique(schema: &TableSchema, spec: &IndexSpec) -> bool {
    for (idx, column) in schema.columns.iter().enumerate() {
        if idx == schema.pk_idx || !column.unique {
            continue;
        }
        if spec.unique
            && spec.column == column.name
            && spec.name == format!("__uniq_{}_{}", schema.name, column.name)
        {
            return true;
        }
    }
    false
}

/// Validates manifest schemas and preflights compatibility without mutating
/// `engine`. The returned plan lists tables/indexes that would be created.
///
/// Existing tables must match columns/constraints and may only add physical
/// single-column indexes (never drop or alter existing indexes).
pub fn preflight_manifest_application<E: Environment>(
    engine: &TableEngine<E>,
    manifest: &AxionManifest,
) -> Result<ManifestApplicationPlan, CompileError> {
    manifest.validate()?;
    let existing_names: BTreeSet<String> = engine
        .list_tables()
        .map_err(schema_error)?
        .into_iter()
        .collect();
    let mut plan = ManifestApplicationPlan::default();
    for (table_name, entry) in &manifest.tables {
        for index in &entry.schema.indexes {
            if !index.extra_column_indices.is_empty() && !is_auto_unique_schema(entry, index) {
                return Err(CompileError::Unsupported(format!(
                    "composite index `{}` on table `{table_name}` cannot be applied to TableEngine",
                    index.name
                )));
            }
        }
        let desired = desired_index_specs(entry)?;
        if existing_names.contains(table_name) {
            let existing = engine.get_table(table_name).map_err(schema_error)?;
            if !schema_base_matches(&existing, &entry.schema, engine.default_system_time()) {
                return Err(CompileError::Validation(format!(
                    "existing table `{table_name}` does not match manifest schema"
                )));
            }
            let existing_specs = schema_index_specs(&existing);
            for existing_spec in &existing_specs {
                let Some(desired_spec) = desired.iter().find(|spec| spec.name == existing_spec.name)
                else {
                    return Err(CompileError::Validation(format!(
                        "existing index `{}` on table `{table_name}` is absent from manifest",
                        existing_spec.name
                    )));
                };
                if !desired_spec.matches(existing_spec) {
                    return Err(CompileError::Validation(format!(
                        "existing index `{}` on table `{table_name}` does not match manifest",
                        existing_spec.name
                    )));
                }
            }
            for spec in &desired {
                if !existing_specs.iter().any(|existing| existing.name == spec.name) {
                    plan.indexes_to_create
                        .push((table_name.clone(), spec.name.clone()));
                }
            }
        } else {
            plan.tables_to_create.push(table_name.clone());
            for spec in &desired {
                if !is_auto_unique(&entry.schema, spec) {
                    plan.indexes_to_create
                        .push((table_name.clone(), spec.name.clone()));
                }
            }
        }
    }
    plan.tables_to_create.sort();
    plan.indexes_to_create.sort();
    Ok(plan)
}

fn is_auto_unique_schema(entry: &TableEntry, index: &IndexDef) -> bool {
    let spec = IndexSpec {
        name: index.name.clone(),
        column: entry
            .schema
            .columns
            .get(index.column_idx)
            .map(|column| column.name.clone())
            .unwrap_or_default(),
        unique: index.unique,
        zone_map: index.zone_map,
        collation: index.collation,
    };
    is_auto_unique(&entry.schema, &spec)
}

/// Applies manifest table schemas (columns, constraints, and single-column
/// indexes, including manifest B-tree/zone-map descriptors) to `engine`.
///
/// Missing tables are created; existing tables must be structurally compatible
/// (ids are ignored) and may gain new indexes additively. Manifest-only
/// descriptors such as projections, policies, full-text/vector indexes, and
/// replication/tiering/retention metadata are validated by
/// `AxionManifest::validate` but are not materialized into the row engine.
pub fn apply_manifest<E: Environment>(
    engine: &mut TableEngine<E>,
    manifest: &AxionManifest,
) -> Result<(), CompileError> {
    let plan = preflight_manifest_application(engine, manifest)?;

    for table_name in &plan.tables_to_create {
        let entry = &manifest.tables[table_name];
        let schema = &entry.schema;
        engine
            .create_table_with_temporal_and_constraints(
                table_name,
                schema.columns.clone(),
                schema.checks.clone(),
                Vec::new(),
                schema.foreign_keys.clone(),
                schema.valid_time.clone(),
                schema.system_time.clone(),
                false,
            )
            .map_err(schema_error)?;
    }

    for (table_name, index_name) in &plan.indexes_to_create {
        let entry = &manifest.tables[table_name];
        let specs = desired_index_specs(entry)?;
        let spec = specs
            .iter()
            .find(|spec| &spec.name == index_name)
            .ok_or_else(|| {
                CompileError::Validation(format!(
                    "index `{index_name}` missing from planned table `{table_name}`"
                ))
            })?;
        if spec.zone_map {
            engine
                .create_zone_map_index(table_name, index_name, &spec.column, true)
                .map_err(schema_error)?;
        } else if spec.collation.is_some() {
            engine
                .create_index_with_collation(
                    table_name,
                    index_name,
                    &spec.column,
                    spec.collation,
                    spec.unique,
                    true,
                )
                .map_err(schema_error)?;
        } else {
            engine
                .create_index(table_name, index_name, &spec.column, spec.unique, true)
                .map_err(schema_error)?;
        }
    }
    Ok(())
}
