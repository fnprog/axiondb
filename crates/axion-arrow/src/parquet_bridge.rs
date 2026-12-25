//! Parquet export/import for lakehouse tables, columnar batches, and Axion tables.
//!
//! Uses the optional `parquet` crate (off-by-default `parquet` feature on `axion-arrow`).
//! Schemas map losslessly to Arrow types: Int64, Float64, Boolean, Utf8, Binary, Date32,
//! and Timestamp(Microsecond, None). Files carry `axion.*` key-value metadata, row-group
//! statistics when enabled, and SNAPPY or UNCOMPRESSED page encoding.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use axion_columnar::{ColumnBatch, TableColumnarExport};
use axion_hal::Environment;
use axion_lakehouse::{
    batch_from_rows, ColumnSpec, Lakehouse, LakehouseError, ObjectStore, ScanResult, TableRef,
};
use axion_schema::{
    codec::encode_key_value, ColumnDef, ColumnType, SchemaError, TableEngine, TableSchema,
    TextCollation, Value,
};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use crate::arrow_bridge::{
    arrow_datatype, column_to_arrow, column_type_from_arrow, record_batch_to_column_batch,
};

/// Key-value metadata key holding the lakehouse primary key column name.
pub const PARQUET_PRIMARY_KEY_KEY: &str = "axion.primary_key";
/// Key-value metadata key identifying the Axion Parquet format version.
pub const PARQUET_FORMAT_KEY: &str = "axion.format_version";
/// Current value for [`PARQUET_FORMAT_KEY`].
pub const PARQUET_FORMAT_VERSION: &str = "1";

/// Errors returned by the Parquet connector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParquetConnectorError {
    Lakehouse(LakehouseError),
    InvalidInput(String),
    Arrow(String),
    Parquet(String),
    Schema(String),
}

impl fmt::Display for ParquetConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParquetConnectorError::Lakehouse(err) => write!(f, "{err}"),
            ParquetConnectorError::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            ParquetConnectorError::Arrow(msg) => write!(f, "arrow error: {msg}"),
            ParquetConnectorError::Parquet(msg) => write!(f, "parquet error: {msg}"),
            ParquetConnectorError::Schema(msg) => write!(f, "schema error: {msg}"),
        }
    }
}

impl std::error::Error for ParquetConnectorError {}

impl From<LakehouseError> for ParquetConnectorError {
    fn from(err: LakehouseError) -> Self {
        ParquetConnectorError::Lakehouse(err)
    }
}

impl From<arrow_schema::ArrowError> for ParquetConnectorError {
    fn from(err: arrow_schema::ArrowError) -> Self {
        ParquetConnectorError::Arrow(err.to_string())
    }
}

impl From<parquet::errors::ParquetError> for ParquetConnectorError {
    fn from(err: parquet::errors::ParquetError) -> Self {
        ParquetConnectorError::Parquet(err.to_string())
    }
}

/// Page compression supported by the Parquet connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetCompression {
    #[default]
    Snappy,
    Uncompressed,
}

impl ParquetCompression {
    fn to_parquet(self) -> Compression {
        match self {
            ParquetCompression::Snappy => Compression::SNAPPY,
            ParquetCompression::Uncompressed => Compression::UNCOMPRESSED,
        }
    }
}

/// Options for [`export_lakehouse_parquet`] and batch/table exports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetExportOptions {
    pub compression: ParquetCompression,
    /// Maximum rows per Parquet row group.
    pub row_group_rows: usize,
    /// Compute column chunk (row-group) min/max/null statistics.
    pub statistics: bool,
    /// Extra key-value metadata written into the Parquet footer.
    pub metadata: BTreeMap<String, String>,
}

impl Default for ParquetExportOptions {
    fn default() -> Self {
        Self {
            compression: ParquetCompression::Snappy,
            row_group_rows: 65_536,
            statistics: true,
            metadata: BTreeMap::new(),
        }
    }
}

/// How imported rows are written into an existing lakehouse table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetImportMode {
    #[default]
    Append,
    Upsert,
}

/// Options for [`import_lakehouse_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetImportOptions {
    /// Primary key override/fallback when the Parquet `axion.primary_key` metadata is absent.
    pub primary_key: Option<String>,
    /// Append rejects duplicate primary keys; Upsert replaces by primary key.
    pub mode: ParquetImportMode,
    /// Create the table (as `main`) if it does not exist.
    pub create_table: bool,
}

impl Default for ParquetImportOptions {
    fn default() -> Self {
        Self {
            primary_key: None,
            mode: ParquetImportMode::Append,
            create_table: true,
        }
    }
}

/// How [`import_table_engine_parquet`] writes rows into an Axion `TableEngine` table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetTableImportMode {
    /// Strict insert: duplicate primary keys or unique constraints fail the import.
    #[default]
    Insert,
    /// Append new rows, skipping rows whose primary key already exists (or repeats earlier in
    /// the same file). Other constraint violations still fail the import.
    Append,
    /// Replace existing rows matched by primary key and insert missing rows.
    Upsert,
}

/// Options for [`import_table_engine_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetTableImportOptions {
    /// Primary key override/fallback when the Parquet `axion.primary_key` metadata is absent.
    pub primary_key: Option<String>,
    /// Insert/append/upsert behavior against existing rows.
    pub mode: ParquetTableImportMode,
    /// Create the table from the Parquet schema and `main` branch-like catalog entry if absent.
    pub create_table: bool,
}

impl Default for ParquetTableImportOptions {
    fn default() -> Self {
        Self {
            primary_key: None,
            mode: ParquetTableImportMode::default(),
            create_table: true,
        }
    }
}

/// Row counts reported by [`import_table_engine_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetTableImportSummary {
    pub table: String,
    pub created: bool,
    pub inserted: u64,
    pub updated: u64,
    pub skipped: u64,
}

/// Parsed Parquet file contents with schema nullability and Axion metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct ParquetTableData {
    pub schema: Vec<ColumnSpec>,
    pub rows: Vec<Vec<Value>>,
    pub metadata: BTreeMap<String, String>,
    pub primary_key: Option<String>,
}

/// Coarse Parquet footer summary useful for tests and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetFileSummary {
    pub num_rows: i64,
    pub num_row_groups: usize,
    pub row_group_rows: Vec<i64>,
    pub all_columns_have_statistics: bool,
    pub metadata: BTreeMap<String, String>,
}

fn arrow_fields_for_specs(specs: &[ColumnSpec]) -> Vec<Field> {
    specs
        .iter()
        .map(|spec| Field::new(&spec.name, arrow_datatype(spec.col_type), spec.nullable))
        .collect()
}

fn specs_for_batch(batch: &ColumnBatch) -> Vec<ColumnSpec> {
    batch
        .schema
        .iter()
        .map(|(name, ty)| ColumnSpec::new(name.clone(), *ty, true))
        .collect()
}

fn batch_for_specs(batch: &ColumnBatch, specs: &[ColumnSpec]) -> Result<RecordBatch, ParquetConnectorError> {
    if specs.len() != batch.schema.len() || specs.len() != batch.columns.len() {
        return Err(ParquetConnectorError::Schema(
            "batch/schema column count mismatch".to_string(),
        ));
    }
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for (idx, (spec, col)) in specs.iter().zip(&batch.columns).enumerate() {
        let (name, ty) = &batch.schema[idx];
        if name != &spec.name || *ty != spec.col_type {
            return Err(ParquetConnectorError::Schema(format!(
                "column {idx} mismatch: batch ({name}, {ty:?}) vs spec ({}, {:?})",
                spec.name, spec.col_type
            )));
        }
        arrays.push(column_to_arrow(col).map_err(|e| {
            ParquetConnectorError::Arrow(e.to_string())
        })?);
    }
    let schema = Arc::new(Schema::new(arrow_fields_for_specs(specs)));
    RecordBatch::try_new(schema, arrays).map_err(Into::into)
}

fn write_record_batches(
    record: &RecordBatch,
    options: &ParquetExportOptions,
    mut key_values: BTreeMap<String, String>,
) -> Result<Vec<u8>, ParquetConnectorError> {
    if options.row_group_rows == 0 {
        return Err(ParquetConnectorError::InvalidInput(
            "row_group_rows must be >= 1".to_string(),
        ));
    }
    key_values
        .entry(PARQUET_FORMAT_KEY.to_string())
        .or_insert_with(|| PARQUET_FORMAT_VERSION.to_string());
    for (key, value) in &options.metadata {
        key_values.insert(key.clone(), value.clone());
    }
    let kv: Vec<KeyValue> = key_values
        .into_iter()
        .map(|(k, v)| KeyValue::new(k, Some(v)))
        .collect();
    let props = WriterProperties::builder()
        .set_compression(options.compression.to_parquet())
        .set_max_row_group_row_count(Some(options.row_group_rows))
        .set_statistics_enabled(if options.statistics {
            EnabledStatistics::Chunk
        } else {
            EnabledStatistics::None
        })
        .set_key_value_metadata(Some(kv))
        .build();
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, record.schema(), Some(props))?;
        let rows = record.num_rows();
        let mut offset = 0;
        while offset < rows {
            let len = (rows - offset).min(options.row_group_rows);
            let slice = record.slice(offset, len);
            writer.write(&slice)?;
            offset += len;
        }
        writer.close()?;
    }
    Ok(out)
}

/// Exports a `ColumnBatch` to Parquet bytes (all columns nullable, no primary-key metadata).
pub fn export_column_batch_parquet(
    batch: &ColumnBatch,
    options: &ParquetExportOptions,
) -> Result<Vec<u8>, ParquetConnectorError> {
    let specs = specs_for_batch(batch);
    export_column_batch_parquet_with_specs(batch, &specs, None, options)
}

/// Exports a `ColumnBatch` to Parquet using explicit column specs and optional primary key.
pub fn export_column_batch_parquet_with_specs(
    batch: &ColumnBatch,
    specs: &[ColumnSpec],
    primary_key: Option<&str>,
    options: &ParquetExportOptions,
) -> Result<Vec<u8>, ParquetConnectorError> {
    let record = batch_for_specs(batch, specs)?;
    let mut metadata = BTreeMap::new();
    if let Some(pk) = primary_key {
        metadata.insert(PARQUET_PRIMARY_KEY_KEY.to_string(), pk.to_string());
    }
    write_record_batches(&record, options, metadata)
}

/// Exports an Arrow `RecordBatch` to Parquet bytes with optional key-value metadata.
pub fn export_record_batch_parquet(
    record: &RecordBatch,
    metadata: &BTreeMap<String, String>,
    options: &ParquetExportOptions,
) -> Result<Vec<u8>, ParquetConnectorError> {
    for field in record.schema().fields() {
        column_type_from_arrow(field.data_type()).map_err(ParquetConnectorError::Schema)?;
    }
    write_record_batches(record, options, metadata.clone())
}

/// Exports a snapshot of a lakehouse table to Parquet bytes.
///
/// The Parquet schema preserves column nullability, and `axion.primary_key` records the
/// manifest primary key for round-trip imports.
pub fn export_lakehouse_parquet<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    table: &str,
    table_ref: &TableRef,
    options: &ParquetExportOptions,
) -> Result<Vec<u8>, ParquetConnectorError> {
    let manifest = lh.resolve_manifest(table, table_ref)?;
    let snapshot = TableRef::snapshot(manifest.id);
    let scan: ScanResult = lh.scan_rows(table, &snapshot)?;
    let pairs: Vec<(String, ColumnType)> = scan
        .schema
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect();
    let batch = batch_from_rows(&pairs, &scan.rows)?;
    export_column_batch_parquet_with_specs(
        &batch,
        &scan.schema,
        Some(&manifest.primary_key),
        options,
    )
}

/// Exports an Axion `TableEngine` table (optionally projected) to Parquet bytes.
///
/// Preserves column nullability and records `axion.primary_key` when the primary-key column is
/// part of the exported projection.
pub fn export_table_engine_parquet<E: Environment>(
    engine: &TableEngine<E>,
    table: &str,
    projected: Option<&[&str]>,
    options: &ParquetExportOptions,
) -> Result<Vec<u8>, ParquetConnectorError> {
    let table_schema = engine
        .get_table(table)
        .map_err(|e: SchemaError| ParquetConnectorError::Schema(e.to_string()))?;
    let batch = engine
        .export_table_batch(table, projected)
        .map_err(|e: SchemaError| ParquetConnectorError::Schema(e.to_string()))?;
    let specs: Vec<ColumnSpec> = match projected {
        Some(names) => {
            let mut specs = Vec::with_capacity(names.len());
            for name in names {
                let col = table_schema
                    .columns
                    .iter()
                    .find(|col| col.name == *name)
                    .ok_or_else(|| {
                        ParquetConnectorError::Schema(format!(
                            "projection column {name} not found in table {table}"
                        ))
                    })?;
                specs.push(ColumnSpec::new(col.name.clone(), col.col_type, col.nullable));
            }
            specs
        }
        None => table_schema
            .columns
            .iter()
            .map(|col| ColumnSpec::new(col.name.clone(), col.col_type, col.nullable))
            .collect(),
    };
    let pk_name = &table_schema.columns[table_schema.pk_idx].name;
    let include_pk = projected
        .map(|names| names.iter().any(|name| *name == pk_name.as_str()))
        .unwrap_or(true);
    export_column_batch_parquet_with_specs(
        &batch,
        &specs,
        include_pk.then_some(pk_name.as_str()),
        options,
    )
}

fn metadata_from_reader(
    meta: &parquet::file::metadata::ParquetMetaData,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(kvs) = meta.file_metadata().key_value_metadata() {
        for kv in kvs {
            if kv.key.starts_with("ARROW:") {
                continue;
            }
            out.insert(kv.key.clone(), kv.value.clone().unwrap_or_default());
        }
    }
    out
}

/// Parses Parquet bytes into typed rows, nullability specs, primary key, and metadata.
pub fn read_parquet_table(bytes: &[u8]) -> Result<ParquetTableData, ParquetConnectorError> {
    if bytes.is_empty() {
        return Err(ParquetConnectorError::InvalidInput(
            "empty Parquet input".to_string(),
        ));
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))?;
    let arrow_schema = builder.schema().clone();
    let metadata = metadata_from_reader(builder.metadata());
    let primary_key = metadata.get(PARQUET_PRIMARY_KEY_KEY).cloned();
    let mut schema = Vec::with_capacity(arrow_schema.fields().len());
    let mut seen = std::collections::BTreeSet::new();
    for field in arrow_schema.fields() {
        if field.name().is_empty() {
            return Err(ParquetConnectorError::Schema(
                "Parquet file has an empty column name".to_string(),
            ));
        }
        if !seen.insert(field.name().clone()) {
            return Err(ParquetConnectorError::Schema(format!(
                "duplicate Parquet column {}",
                field.name()
            )));
        }
        let col_type = column_type_from_arrow(field.data_type())
            .map_err(ParquetConnectorError::Schema)?;
        schema.push(ColumnSpec::new(
            field.name().clone(),
            col_type,
            field.is_nullable(),
        ));
    }
    let reader = builder.build()?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch?;
        let (col_batch, _) = record_batch_to_column_batch(&batch)
            .map_err(|e| ParquetConnectorError::Arrow(e.to_string()))?;
        if col_batch.schema.len() != schema.len() {
            return Err(ParquetConnectorError::Schema(
                "Parquet batch schema changed mid-file".to_string(),
            ));
        }
        for (idx, (name, ty)) in col_batch.schema.iter().enumerate() {
            if name != &schema[idx].name || *ty != schema[idx].col_type {
                return Err(ParquetConnectorError::Schema(
                    "Parquet batch schema changed mid-file".to_string(),
                ));
            }
        }
        rows.extend(axion_lakehouse::rows_from_batch(&col_batch));
    }
    Ok(ParquetTableData {
        schema,
        rows,
        metadata,
        primary_key,
    })
}

/// Reads Parquet bytes into a `ColumnBatch` plus the parsed schema/metadata.
pub fn parquet_to_column_batch(
    bytes: &[u8],
) -> Result<(ColumnBatch, ParquetTableData), ParquetConnectorError> {
    let mut data = read_parquet_table(bytes)?;
    let pairs: Vec<(String, ColumnType)> = data
        .schema
        .iter()
        .map(|c| (c.name.clone(), c.col_type))
        .collect();
    let batch = batch_from_rows(&pairs, &data.rows)?;
    data.rows.clear();
    Ok((batch, data))
}

/// Reads a Parquet footer summary (row groups, statistics presence, Axion metadata).
pub fn parquet_file_summary(bytes: &[u8]) -> Result<ParquetFileSummary, ParquetConnectorError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))?;
    let meta = builder.metadata();
    let row_groups = meta.row_groups();
    let row_group_rows = row_groups.iter().map(|rg| rg.num_rows()).collect();
    let all_columns_have_statistics = row_groups
        .iter()
        .flat_map(|rg| rg.columns().iter())
        .all(|col| col.statistics().is_some());
    Ok(ParquetFileSummary {
        num_rows: meta.file_metadata().num_rows(),
        num_row_groups: row_groups.len(),
        row_group_rows,
        all_columns_have_statistics,
        metadata: metadata_from_reader(meta),
    })
}

/// Imports Parquet bytes into a lakehouse table.
///
/// If the table does not exist and `options.create_table` is set, the table is created on
/// `main` from the Parquet schema with the metadata/options primary key. If it exists, rows
/// are mapped by column name against the manifest schema (missing columns use defaults or
/// NULL) and appended or upserted on `branch`.
pub fn import_lakehouse_parquet<S: ObjectStore>(
    lh: &mut Lakehouse<S>,
    table: &str,
    branch: &str,
    bytes: &[u8],
    options: &ParquetImportOptions,
) -> Result<u64, ParquetConnectorError> {
    let data = read_parquet_table(bytes)?;
    let exists = !lh.list_branches(table)?.is_empty();
    let (rows, schema) = if exists {
        let manifest = lh.resolve_manifest(table, &TableRef::branch(branch))?;
        if let Some(pk) = &options.primary_key {
            if pk != &manifest.primary_key {
                return Err(ParquetConnectorError::Schema(format!(
                    "primary key {pk:?} does not match existing table primary key {:?}",
                    manifest.primary_key
                )));
            }
        }
        for spec in &manifest.schema {
            match data.schema.iter().find(|c| c.name == spec.name) {
                Some(col) if col.col_type != spec.col_type => {
                    return Err(ParquetConnectorError::Schema(format!(
                        "Parquet column {} type {:?} != manifest {:?}",
                        spec.name, col.col_type, spec.col_type
                    )))
                }
                None if spec.default.is_none() && !spec.nullable => {
                    return Err(ParquetConnectorError::Schema(format!(
                        "Parquet input is missing non-nullable column {} without default",
                        spec.name
                    )))
                }
                _ => {}
            }
        }
        let mapped = data
            .rows
            .iter()
            .map(|row| {
                manifest
                    .schema
                    .iter()
                    .map(|spec| match data.schema.iter().position(|c| c.name == spec.name) {
                        Some(idx) => row[idx].clone(),
                        None => spec.default.clone().unwrap_or(Value::Null),
                    })
                    .collect()
            })
            .collect();
        (mapped, manifest.schema)
    } else {
        if !options.create_table {
            return Err(ParquetConnectorError::Lakehouse(
                LakehouseError::NotFound(format!("table {table}")),
            ));
        }
        if branch != "main" {
            return Err(ParquetConnectorError::InvalidInput(
                "creating a table from Parquet requires branch \"main\"".to_string(),
            ));
        }
        let pk = options
            .primary_key
            .clone()
            .or_else(|| data.primary_key.clone())
            .ok_or_else(|| {
                ParquetConnectorError::InvalidInput(
                    "import has no primary key metadata; pass --primary-key".to_string(),
                )
            })?;
        let mut schema = data.schema.clone();
        let pk_idx = schema.iter().position(|c| c.name == pk).ok_or_else(|| {
            ParquetConnectorError::Schema(format!(
                "primary key column {pk} not found in Parquet schema"
            ))
        })?;
        schema[pk_idx].nullable = false;
        lh.create_table(table, schema.clone(), &pk)?;
        (data.rows, schema)
    };
    if schema.is_empty() {
        return Err(ParquetConnectorError::Schema(
            "Parquet schema has no columns".to_string(),
        ));
    }
    let id = match options.mode {
        ParquetImportMode::Append => lh.append_rows(table, branch, rows)?,
        ParquetImportMode::Upsert => lh.upsert_rows(table, branch, rows)?,
    };
    Ok(id)
}


fn engine_error(err: SchemaError) -> ParquetConnectorError {
    ParquetConnectorError::Schema(err.to_string())
}

fn column_types_convertible(source: ColumnType, target: ColumnType) -> bool {
    source == target
        || matches!(
            (source, target),
            (ColumnType::Int, ColumnType::Float)
                | (ColumnType::Text, ColumnType::Date)
                | (ColumnType::Text, ColumnType::Timestamp)
        )
}

fn table_columns_from_parquet(
    data: &ParquetTableData,
    options: &ParquetTableImportOptions,
) -> Result<Vec<ColumnDef>, ParquetConnectorError> {
    if data.schema.is_empty() {
        return Err(ParquetConnectorError::Schema(
            "Parquet schema has no columns".to_string(),
        ));
    }
    if data.schema.iter().any(|col| col.name.is_empty()) {
        return Err(ParquetConnectorError::Schema(
            "Parquet file has an empty column name".to_string(),
        ));
    }
    let pk = options
        .primary_key
        .clone()
        .or_else(|| data.primary_key.clone())
        .ok_or_else(|| {
            ParquetConnectorError::InvalidInput(
                "import has no primary key metadata; pass --primary-key".to_string(),
            )
        })?;
    if !data.schema.iter().any(|col| col.name == pk) {
        return Err(ParquetConnectorError::Schema(format!(
            "primary key column {pk} not found in Parquet schema"
        )));
    }
    Ok(data
        .schema
        .iter()
        .map(|spec| {
            let primary_key = spec.name == pk;
            ColumnDef {
                name: spec.name.clone(),
                col_type: spec.col_type,
                nullable: if primary_key { false } else { spec.nullable },
                primary_key,
                unique: false,
                default: None,
                generated: None,

                collation: TextCollation::Binary,
}
        })
        .collect())
}

fn validate_existing_table(
    data: &ParquetTableData,
    schema: &TableSchema,
    options: &ParquetTableImportOptions,
) -> Result<(), ParquetConnectorError> {
    let existing_pk = &schema.columns[schema.pk_idx].name;
    if let Some(pk) = options.primary_key.as_deref().or(data.primary_key.as_deref()) {
        if pk != existing_pk {
            return Err(ParquetConnectorError::Schema(format!(
                "primary key {pk:?} does not match existing table primary key {existing_pk:?}"
            )));
        }
    }
    Ok(())
}

fn map_rows_to_table(
    data: &ParquetTableData,
    schema: &TableSchema,
) -> Result<Vec<Vec<Value>>, ParquetConnectorError> {
    let mut source_indices = BTreeMap::new();
    for (idx, col) in data.schema.iter().enumerate() {
        source_indices.insert(col.name.as_str(), idx);
    }
    let mut column_sources = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        if col.generated.is_some() {
            column_sources.push(None);
            continue;
        }
        match source_indices.get(col.name.as_str()) {
            Some(&idx) => {
                let source_type = data.schema[idx].col_type;
                if !column_types_convertible(source_type, col.col_type) {
                    return Err(ParquetConnectorError::Schema(format!(
                        "Parquet column {} type {:?} cannot be converted to table column {} type {:?}",
                        data.schema[idx].name, source_type, col.name, col.col_type
                    )));
                }
                column_sources.push(Some(idx));
            }
            None => {
                if col.default.is_none() && !col.nullable && col.generated.is_none() {
                    return Err(ParquetConnectorError::Schema(format!(
                        "Parquet input is missing non-nullable column {} without default",
                        col.name
                    )));
                }
                column_sources.push(None);
            }
        }
    }
    let mut out = Vec::with_capacity(data.rows.len());
    for row in &data.rows {
        let mut mapped = Vec::with_capacity(schema.columns.len());
        for (col, source) in schema.columns.iter().zip(&column_sources) {
            if col.generated.is_some() {
                mapped.push(Value::Null);
                continue;
            }
            let value = match source {
                Some(idx) => row[*idx].clone(),
                None => col.default.clone().unwrap_or(Value::Null),
            };
            let coerced = value
                .coerce_for_column(col.col_type)
                .map_err(engine_error)?;
            mapped.push(coerced);
        }
        out.push(mapped);
    }
    Ok(out)
}

/// Imports Parquet bytes into an Axion `TableEngine` table atomically.
///
/// The schema maps through the lossless Arrow types (`Int64`, `Float64`, `Boolean`, `Utf8`,
/// `Binary`, `Date32`, `Timestamp(Microsecond, None)`), preserving non-primary-key nullability.
/// Primary-key metadata comes from `ParquetTableImportOptions::primary_key` or the
/// `axion.primary_key` Parquet key-value metadata. Missing columns use table defaults or NULL;
/// existing table `NOT NULL`, `UNIQUE`, `CHECK`, foreign-key, generated-column, and type
/// coercion rules are enforced by the engine. The import runs in one explicit transaction and
/// rolls back on any error. Returns inserted/updated/skipped row counts.
pub fn import_table_engine_parquet<E: Environment>(
    engine: &mut TableEngine<E>,
    table: &str,
    bytes: &[u8],
    options: &ParquetTableImportOptions,
) -> Result<ParquetTableImportSummary, ParquetConnectorError> {
    if table.is_empty() {
        return Err(ParquetConnectorError::InvalidInput(
            "table name must not be empty".to_string(),
        ));
    }
    let data = read_parquet_table(bytes)?;
    if let Some(pk) = data.primary_key.as_deref() {
        if !data.schema.iter().any(|col| col.name == pk) {
            return Err(ParquetConnectorError::Schema(format!(
                "Parquet primary key metadata column {pk} not found in schema"
            )));
        }
    }
    if engine.in_transaction() {
        return Err(ParquetConnectorError::InvalidInput(
            "cannot import Parquet inside an active TableEngine transaction".to_string(),
        ));
    }
    engine.begin_transaction().map_err(engine_error)?;
    let result = (|| -> Result<ParquetTableImportSummary, ParquetConnectorError> {
        let existing = match engine.get_table(table) {
            Ok(schema) => Some(schema),
            Err(SchemaError::TableNotFound(_)) => None,
            Err(err) => return Err(engine_error(err)),
        };
        let (schema, created) = match existing {
            Some(schema) => {
                validate_existing_table(&data, &schema, options)?;
                (schema, false)
            }
            None => {
                if !options.create_table {
                    return Err(ParquetConnectorError::Schema(format!(
                        "table {table} does not exist and create_table is false"
                    )));
                }
                let columns = table_columns_from_parquet(&data, options)?;
                let created_schema = engine
                    .create_table(table, columns, false)
                    .map_err(engine_error)?;
                (created_schema, true)
            }
        };
        let rows = map_rows_to_table(&data, &schema)?;
        let pk_idx = schema.pk_idx;
        let pk_name = schema.columns[pk_idx].name.clone();
        let mut summary = ParquetTableImportSummary {
            table: table.to_string(),
            created,
            inserted: 0,
            updated: 0,
            skipped: 0,
        };
        match options.mode {
            ParquetTableImportMode::Insert => {
                let count = rows.len() as u64;
                engine.insert_rows(table, rows).map_err(engine_error)?;
                summary.inserted = count;
            }
            ParquetTableImportMode::Append => {
                let mut seen = std::collections::BTreeSet::new();
                let mut to_insert = Vec::new();
                for row in rows {
                    if row[pk_idx].is_null() {
                        return Err(engine_error(SchemaError::NotNullViolation {
                            column: pk_name.clone(),
                        }));
                    }
                    let key = encode_key_value(&row[pk_idx]);
                    if !seen.insert(key) {
                        summary.skipped += 1;
                        continue;
                    }
                    let exists = engine
                        .get_by_pk(table, &row[pk_idx])
                        .map_err(engine_error)?
                        .is_some();
                    if exists {
                        summary.skipped += 1;
                    } else {
                        to_insert.push(row);
                    }
                }
                summary.inserted = to_insert.len() as u64;
                engine.insert_rows(table, to_insert).map_err(engine_error)?;
            }
            ParquetTableImportMode::Upsert => {
                for row in rows {
                    if row[pk_idx].is_null() {
                        return Err(engine_error(SchemaError::NotNullViolation {
                            column: pk_name.clone(),
                        }));
                    }
                    let existing = engine
                        .get_by_pk(table, &row[pk_idx])
                        .map_err(engine_error)?;
                    match existing {
                        Some(old_row) => {
                            engine
                                .update_rows_by_pk(table, vec![(old_row, row)])
                                .map_err(engine_error)?;
                            summary.updated += 1;
                        }
                        None => {
                            engine
                                .insert_rows(table, vec![row])
                                .map_err(engine_error)?;
                            summary.inserted += 1;
                        }
                    }
                }
            }
        }
        Ok(summary)
    })();
    match result {
        Ok(summary) => match engine.commit_transaction() {
            Ok(()) => Ok(summary),
            Err(err) => {
                if engine.in_transaction() {
                    let _ = engine.rollback_transaction();
                }
                Err(engine_error(err))
            }
        },
        Err(err) => {
            if engine.in_transaction() {
                let _ = engine.rollback_transaction();
            }
            Err(err)
        }
    }
}
