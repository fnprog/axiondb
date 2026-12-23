//! Durable table catalog, constraint checks, and atomic secondary index maintenance.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{crc32c, Environment};
use axion_storage::{CheckpointStats, LsmStore, StorageEngine, WriteBatch};

use crate::codec::{
    catalog_meta_key, catalog_next_id_key, catalog_table_bounds, catalog_table_key,
    catalog_view_bounds, catalog_view_key, decode_row, encode_key_value, encode_row,
    encoded_value_len, index_scan_bounds, non_unique_index_key, non_unique_index_prefix_bounds,
    prefix_end, row_key, row_scan_bounds, table_stats_key, unique_index_key,
};
use crate::types::{
    cmp_value, CheckDef, ColumnDef, ColumnType, FkAction, ForeignKeyDef, IndexDef, RowFilter,
    SchemaError, TableSchema, Value,
};

const CATALOG_META_MAGIC: u32 = 0x4158_434D; // "AXCM"
const CATALOG_FORMAT_VERSION: u32 = 1;
const CATALOG_META_SIZE: usize = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogInfo {
    pub format_version: u32,
    pub schema_version: u64,
    pub fingerprint: u64,
}

fn encode_catalog_info(info: &CatalogInfo) -> Vec<u8> {
    let mut buf = [0u8; CATALOG_META_SIZE];
    buf[0..4].copy_from_slice(&CATALOG_META_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&info.format_version.to_le_bytes());
    buf[8..16].copy_from_slice(&info.schema_version.to_le_bytes());
    buf[16..24].copy_from_slice(&info.fingerprint.to_le_bytes());
    let crc = crc32c(&buf[..24]);
    buf[24..28].copy_from_slice(&crc.to_le_bytes());
    buf.to_vec()
}

fn decode_catalog_info(bytes: &[u8]) -> Result<CatalogInfo, SchemaError> {
    if bytes.len() != CATALOG_META_SIZE {
        return Err(SchemaError::CorruptCatalog(format!(
            "invalid catalog metadata size {}",
            bytes.len()
        )));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let format_version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    let schema_version = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let fingerprint = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let stored_crc = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
    if magic != CATALOG_META_MAGIC {
        return Err(SchemaError::CorruptCatalog(
            "invalid catalog metadata magic".to_string(),
        ));
    }
    if crc32c(&bytes[..24]) != stored_crc {
        return Err(SchemaError::CorruptCatalog(
            "catalog metadata CRC32C mismatch".to_string(),
        ));
    }
    if format_version != CATALOG_FORMAT_VERSION {
        return Err(SchemaError::CorruptCatalog(format!(
            "unsupported catalog format version {format_version}, expected {CATALOG_FORMAT_VERSION}"
        )));
    }
    Ok(CatalogInfo {
        format_version,
        schema_version,
        fingerprint,
    })
}

fn schema_fingerprint(schemas: &[TableSchema]) -> u64 {
    let mut ordered: Vec<&TableSchema> = schemas.iter().collect();
    ordered.sort_by(|a, b| a.name.cmp(&b.name));
    for pair in ordered.windows(2) {
        assert!(
            pair[0].name != pair[1].name,
            "catalog cannot contain duplicate table names"
        );
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for schema in ordered {
        let encoded = schema.encode();
        for byte in (encoded.len() as u64)
            .to_le_bytes()
            .iter()
            .chain(encoded.iter())
        {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    hash
}

fn decode_row_for_schema(
    schema: &TableSchema,
    bytes: &[u8],
) -> Result<Vec<Value>, SchemaError> {
    let mut values = decode_row(bytes)?;
    if values.len() > schema.columns.len() {
        return Err(SchemaError::CorruptCatalog(format!(
            "row has {} columns but table \"{}\" has {}",
            values.len(),
            schema.name,
            schema.columns.len()
        )));
    }
    values.resize(schema.columns.len(), Value::Null);
    Ok(values)
}

pub struct TableEngine<E: Environment> {
    store: LsmStore<E>,
    defer_flush: bool,
    pending_flush: bool,
    owned_env: Option<E>,
}

impl<E: Environment> TableEngine<E> {
    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {
        let store = LsmStore::open(env, prefix)?;
        let engine = Self {
            store,
            defer_flush: false,
            pending_flush: false,
            owned_env: None,
        };
        engine.validate_catalog()?;
        Ok(engine)
    }

    /// Opens a `TableEngine` that owns its `Environment`, enabling automatic memtable
    /// flushing to SSTables when the estimated memtable reaches the default threshold.
    pub fn open_owned(env: E, prefix: &str) -> Result<Self, SchemaError> {
        let threshold = LsmStore::<E>::default_auto_flush_threshold();
        Self::open_owned_with_threshold(env, prefix, threshold)
    }

    pub fn open_owned_with_threshold(
        mut env: E,
        prefix: &str,
        auto_flush_threshold_bytes: usize,
    ) -> Result<Self, SchemaError> {
        let mut store = LsmStore::open(&mut env, prefix)?;
        store.set_auto_flush_threshold(Some(auto_flush_threshold_bytes.max(1)));
        let engine = Self {
            store,
            defer_flush: false,
            pending_flush: false,
            owned_env: Some(env),
        };
        engine.validate_catalog()?;
        Ok(engine)
    }

    pub fn into_env(mut self) -> Option<E> {
        self.owned_env.take()
    }

    /// Runs a checkpoint (flush memtable + rotate WAL + trigger compaction if over threshold)
    /// using the owned `Environment`, if this engine was opened with `open_owned*`.
    pub fn checkpoint_owned(&mut self) -> Result<CheckpointStats, SchemaError> {
        let Some(env) = self.owned_env.as_mut() else {
            return Err(SchemaError::ParseError(
                "TableEngine does not own an Environment".to_string(),
            ));
        };
        Ok(self.store.checkpoint(env)?)
    }

    pub fn owns_env(&self) -> bool {
        self.owned_env.is_some()
    }

    fn maybe_auto_flush(&mut self) -> Result<(), SchemaError> {
        if self.store.should_auto_flush() {
            if let Some(env) = self.owned_env.as_mut() {
                self.store.checkpoint(env)?;
            }
        }
        Ok(())
    }

    fn all_schemas(&self) -> Result<Vec<TableSchema>, SchemaError> {
        let (start, end) = catalog_table_bounds();
        let pairs = self.store.scan(&start, &end)?;
        let mut schemas = Vec::with_capacity(pairs.len());
        for (_, raw) in pairs {
            schemas.push(TableSchema::decode(&raw)?);
        }
        Ok(schemas)
    }

    fn stored_catalog_info(&self) -> Result<Option<CatalogInfo>, SchemaError> {
        match self.store.get(&catalog_meta_key())? {
            Some(bytes) => Ok(Some(decode_catalog_info(&bytes)?)),
            None => Ok(None),
        }
    }

    fn validate_catalog(&self) -> Result<(), SchemaError> {
        let schemas = self.all_schemas()?;
        match self.stored_catalog_info()? {
            Some(info) => {
                if info.fingerprint != schema_fingerprint(&schemas) {
                    return Err(SchemaError::CorruptCatalog(
                        "catalog schema fingerprint mismatch".to_string(),
                    ));
                }
            }
            None if !schemas.is_empty() => {
                return Err(SchemaError::CorruptCatalog(
                    "missing catalog metadata".to_string(),
                ));
            }
            None => {}
        }
        Ok(())
    }

    /// Returns the current catalog format version, schema version, and schema fingerprint.
    pub fn catalog_info(&self) -> Result<CatalogInfo, SchemaError> {
        match self.stored_catalog_info()? {
            Some(info) => Ok(info),
            None => {
                let schemas = self.all_schemas()?;
                Ok(CatalogInfo {
                    format_version: CATALOG_FORMAT_VERSION,
                    schema_version: 0,
                    fingerprint: schema_fingerprint(&schemas),
                })
            }
        }
    }

    fn next_catalog_info(&self, updated: TableSchema) -> Result<CatalogInfo, SchemaError> {
        assert!(updated.id >= 1, "catalog table id must be positive");
        assert!(
            !updated.columns.is_empty(),
            "catalog table must define at least one column"
        );
        let mut schemas = self.all_schemas()?;
        if let Some(slot) = schemas.iter_mut().find(|s| s.name == updated.name) {
            *slot = updated;
        } else {
            schemas.push(updated);
        }
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("schema version overflow".to_string()))?;
        assert_eq!(schema_version, previous + 1);
        assert!(schema_version >= 1);
        Ok(CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: schema_fingerprint(&schemas),
        })
    }

    fn finish_write(&mut self) -> Result<(), SchemaError> {
        if self.defer_flush {
            self.pending_flush = true;
            Ok(())
        } else {
            self.store.flush()?;
            self.pending_flush = false;
            self.maybe_auto_flush()?;
            Ok(())
        }
    }

    /// Executes multiple SQL strings and flushes all resulting writes with a single WAL sync.
    /// Per-statement results are returned in order; a sync failure is returned as the outer error.
    pub fn execute_sql_group(
        &mut self,
        sqls: &[&str],
    ) -> Result<Vec<Result<Vec<crate::sql::QueryResult>, SchemaError>>, SchemaError> {
        let requests: Vec<(&str, &[RowFilter])> = sqls.iter().map(|sql| (*sql, &[][..])).collect();
        self.execute_sql_group_with_row_filters(&requests)
    }

    /// Group variant where each statement carries its own row-level security filters.
    pub fn execute_sql_group_with_row_filters(
        &mut self,
        requests: &[(&str, &[RowFilter])],
    ) -> Result<Vec<Result<Vec<crate::sql::QueryResult>, SchemaError>>, SchemaError> {
        let previous = self.defer_flush;
        self.defer_flush = true;
        let mut results = Vec::with_capacity(requests.len());
        for (sql, filters) in requests {
            results.push(self.execute_sql_with_row_filters(sql, filters));
        }
        self.defer_flush = previous;
        if previous {
            return Ok(results);
        }
        if self.pending_flush {
            if let Err(err) = self.store.flush() {
                return Err(SchemaError::Io(err));
            }
            self.pending_flush = false;
            self.maybe_auto_flush()?;
        }
        Ok(results)
    }

    pub fn store(&self) -> &LsmStore<E> {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut LsmStore<E> {
        &mut self.store
    }

    pub fn checkpoint(&mut self, env: &mut E) -> Result<CheckpointStats, SchemaError> {
        Ok(self.store.checkpoint(env)?)
    }

    fn next_table_id(&self) -> Result<u32, SchemaError> {
        match self.store.get(&catalog_next_id_key())? {
            Some(bytes) => {
                if bytes.len() != 4 {
                    return Err(SchemaError::CorruptCatalog(
                        "invalid catalog next_id bytes".to_string(),
                    ));
                }
                Ok(u32::from_be_bytes(bytes.try_into().unwrap()))
            }
            None => Ok(1),
        }
    }

    pub fn get_table(&self, name: &str) -> Result<TableSchema, SchemaError> {
        let bytes = self
            .store
            .get(&catalog_table_key(name))?
            .ok_or_else(|| SchemaError::TableNotFound(name.to_string()))?;
        TableSchema::decode(&bytes)
    }

    pub fn list_tables(&self) -> Result<Vec<String>, SchemaError> {
        let (start, end) = catalog_table_bounds();
        let pairs = self.store.scan(&start, &end)?;
        let mut names = Vec::with_capacity(pairs.len());
        for (_, raw) in pairs {
            let schema = TableSchema::decode(&raw)?;
            names.push(schema.name);
        }
        Ok(names)
    }

    pub fn create_table(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        self.create_table_with_checks(name, columns, Vec::new(), if_not_exists)
    }

    pub fn create_table_with_checks(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        self.create_table_with_constraints(name, columns, checks, Vec::new(), if_not_exists)
    }

    pub fn create_table_with_constraints(
        &mut self,
        name: &str,
        mut columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        foreign_keys: Vec<ForeignKeyDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        if self.store.get(&catalog_table_key(name))?.is_some() {
            if if_not_exists {
                return self.get_table(name);
            }
            return Err(SchemaError::TableAlreadyExists(name.to_string()));
        }

        if columns.is_empty() {
            return Err(SchemaError::ParseError(format!(
                "table \"{name}\" must have at least one column"
            )));
        }

        let mut seen_cols = BTreeSet::new();
        let mut pk_idx: Option<usize> = None;
        for (i, col) in columns.iter_mut().enumerate() {
            if !seen_cols.insert(col.name.clone()) {
                return Err(SchemaError::DuplicateColumn(col.name.clone()));
            }
            if col.primary_key {
                if pk_idx.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "multiple PRIMARY KEY columns on \"{name}\""
                    )));
                }
                col.nullable = false;
                col.unique = true;
                pk_idx = Some(i);
            }
            if let Some(default) = &col.default {
                let coerced = default.coerce_for_column(col.col_type)?;
                if coerced.is_null() && !col.nullable {
                    return Err(SchemaError::NotNullViolation {
                        column: col.name.clone(),
                    });
                }
                col.default = Some(coerced);
            }
        }

        let pk_idx = pk_idx.ok_or_else(|| SchemaError::MissingPrimaryKey(name.to_string()))?;
        let mut seen_check_names = BTreeSet::new();
        let mut normalized_checks = Vec::with_capacity(checks.len());
        for check in checks {
            if !seen_check_names.insert(check.name.clone()) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate CHECK constraint name \"{}\"",
                    check.name
                )));
            }
            let Some(col_idx) = columns.iter().position(|c| c.name == check.column) else {
                return Err(SchemaError::ColumnNotFound(check.column));
            };
            let coerced = check.value.coerce_for_column(columns[col_idx].col_type)?;
            if coerced.is_null() {
                return Err(SchemaError::ParseError(format!(
                    "CHECK constraint \"{}\" comparison value must not be NULL",
                    check.name
                )));
            }
            normalized_checks.push(CheckDef {
                value: coerced,
                ..check
            });
        }
        let mut seen_fk_names = BTreeSet::new();
        let mut normalized_fks = Vec::with_capacity(foreign_keys.len());
        for fk in foreign_keys {
            if !seen_fk_names.insert(fk.name.clone()) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate foreign key constraint name \"{}\"",
                    fk.name
                )));
            }
            if fk.ref_table == name {
                return Err(SchemaError::ParseError(
                    "self-referential foreign keys are not supported".to_string(),
                ));
            }
            let Some(child_idx) = columns.iter().position(|c| c.name == fk.column) else {
                return Err(SchemaError::ColumnNotFound(fk.column));
            };
            let parent = self.get_table(&fk.ref_table)?;
            let Some(parent_idx) = parent.column_index(&fk.ref_column) else {
                return Err(SchemaError::ColumnNotFound(fk.ref_column));
            };
            let parent_unique = parent_idx == parent.pk_idx
                || parent
                    .indexes
                    .iter()
                    .any(|idx| idx.column_idx == parent_idx && idx.unique);
            if !parent_unique {
                return Err(SchemaError::ParseError(format!(
                    "foreign key reference \"{}.{}\" must be PRIMARY KEY or UNIQUE",
                    fk.ref_table, fk.ref_column
                )));
            }
            let child_type = columns[child_idx].col_type;
            let parent_type = parent.columns[parent_idx].col_type;
            let compatible = child_type == parent_type
                || matches!(
                    (child_type, parent_type),
                    (ColumnType::Int, ColumnType::Float)
                        | (ColumnType::Float, ColumnType::Int)
                );
            if !compatible {
                return Err(SchemaError::ParseError(format!(
                    "foreign key column type mismatch: \"{}.{}\" {child_type:?} vs \"{}.{}\" {parent_type:?}",
                    name, fk.column, fk.ref_table, fk.ref_column
                )));
            }
            if fk.on_delete == FkAction::SetNull && !columns[child_idx].nullable {
                return Err(SchemaError::ParseError(format!(
                    "ON DELETE SET NULL requires nullable column \"{}.{}\"",
                    name, fk.column
                )));
            }
            if fk.on_update == FkAction::SetNull && !columns[child_idx].nullable {
                return Err(SchemaError::ParseError(format!(
                    "ON UPDATE SET NULL requires nullable column \"{}.{}\"",
                    name, fk.column
                )));
            }
            normalized_fks.push(fk);
        }
        let table_id = self.next_table_id()?;

        let mut indexes = Vec::new();
        let mut next_index_id = 1u16;
        for (i, col) in columns.iter().enumerate() {
            if col.unique && i != pk_idx {
                indexes.push(IndexDef {
                    id: next_index_id,
                    name: format!("__uniq_{name}_{}", col.name),
                    column_idx: i,
                    unique: true,
                });
                next_index_id += 1;
            }
        }

        let schema = TableSchema {
            id: table_id,
            name: name.to_string(),
            columns,
            pk_idx,
            indexes,
            next_index_id,
            checks: normalized_checks,
            foreign_keys: normalized_fks,
        };

        let meta = self.next_catalog_info(schema.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(name), schema.encode());
        batch.put(catalog_next_id_key(), (table_id + 1).to_be_bytes());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        batch.put(table_stats_key(table_id), 0u64.to_le_bytes().to_vec());
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(schema)
    }

    pub fn get_view_sql(&self, name: &str) -> Result<Option<String>, SchemaError> {
        let Some(bytes) = self.store.get(&catalog_view_key(name))? else {
            return Ok(None);
        };
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| SchemaError::CorruptCatalog(format!("invalid UTF-8 in view \"{name}\"")))
    }

    pub fn list_views(&self) -> Result<Vec<String>, SchemaError> {
        let (start, end) = catalog_view_bounds();
        let prefix = b"__cat:view:";
        let pairs = self.store.scan(&start, &end)?;
        let mut names = Vec::with_capacity(pairs.len());
        for (key, _) in pairs {
            let name_bytes = key.get(prefix.len()..).ok_or_else(|| {
                SchemaError::CorruptCatalog("invalid view catalog key".to_string())
            })?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| SchemaError::CorruptCatalog("invalid view name UTF-8".to_string()))?;
            names.push(name.to_string());
        }
        Ok(names)
    }

    pub fn create_view(
        &mut self,
        name: &str,
        query_sql: &str,
        replace: bool,
        if_not_exists: bool,
    ) -> Result<(), SchemaError> {
        if self.store.get(&catalog_table_key(name))?.is_some() {
            return Err(SchemaError::ParseError(format!(
                "cannot create view \"{name}\": a table with that name exists"
            )));
        }
        let existed = self.store.get(&catalog_view_key(name))?.is_some();
        if existed && !replace {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::ViewAlreadyExists(name.to_string()));
        }
        let mut batch = WriteBatch::new();
        batch.put(catalog_view_key(name), query_sql.as_bytes().to_vec());
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_view(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&catalog_view_key(name))?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::ViewNotFound(name.to_string()));
        }
        let mut batch = WriteBatch::new();
        batch.delete(catalog_view_key(name));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn alter_table_add_column(
        &mut self,
        table: &str,
        mut column: ColumnDef,
    ) -> Result<TableSchema, SchemaError> {
        let mut schema = self.get_table(table)?;
        if column.primary_key || column.unique {
            return Err(SchemaError::ParseError(format!(
                "ALTER TABLE ADD COLUMN does not support PRIMARY KEY or UNIQUE on \"{table}\""
            )));
        }
        if let Some(default) = &column.default {
            let coerced = default.coerce_for_column(column.col_type)?;
            if coerced.is_null() && !column.nullable {
                return Err(SchemaError::NotNullViolation {
                    column: column.name.clone(),
                });
            }
            column.default = Some(coerced);
        }
        if !column.nullable && column.default.is_none() {
            return Err(SchemaError::ParseError(format!(
                "ALTER TABLE ADD COLUMN requires nullable column or DEFAULT for NOT NULL column \"{}\" on \"{table}\"",
                column.name
            )));
        }
        if schema.column_index(&column.name).is_some() {
            return Err(SchemaError::DuplicateColumn(column.name));
        }
        let old_rows = self.scan_schema_rows(&schema)?;
        let default_value = column.default.clone().unwrap_or(Value::Null);
        let rewrite_rows = column.default.is_some();
        schema.columns.push(column);
        let meta = self.next_catalog_info(schema.clone())?;
        let mut batch = WriteBatch::new();
        if rewrite_rows {
            for mut row in old_rows {
                row.push(default_value.clone());
                let encoded_pk = encode_key_value(&row[schema.pk_idx]);
                batch.put(row_key(schema.id, &encoded_pk), encode_row(&row));
            }
        }
        batch.put(catalog_table_key(&schema.name), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(schema)
    }

    pub fn alter_table_add_check(
        &mut self,
        table: &str,
        mut check: CheckDef,
    ) -> Result<TableSchema, SchemaError> {
        let schema = self.get_table(table)?;
        if check.name.is_empty() {
            let mut ordinal = schema.checks.len() + 1;
            loop {
                let candidate = format!("{table}_check_{ordinal}");
                if !schema.checks.iter().any(|c| c.name == candidate) {
                    check.name = candidate;
                    break;
                }
                ordinal += 1;
            }
        } else if schema.checks.iter().any(|c| c.name == check.name) {
            return Err(SchemaError::ParseError(format!(
                "duplicate CHECK constraint name \"{}\"",
                check.name
            )));
        }
        let Some(col_idx) = schema.column_index(&check.column) else {
            return Err(SchemaError::ColumnNotFound(check.column));
        };
        let coerced = check.value.coerce_for_column(schema.columns[col_idx].col_type)?;
        if coerced.is_null() {
            return Err(SchemaError::ParseError(format!(
                "CHECK constraint \"{}\" comparison value must not be NULL",
                check.name
            )));
        }
        check.value = coerced;
        let mut updated = schema.clone();
        updated.checks.push(check);
        for row in self.scan_schema_rows(&schema)? {
            self.validate_and_coerce_row(&updated, row)?;
        }
        let meta = self.next_catalog_info(updated.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(&updated.name), updated.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(updated)
    }

    pub fn alter_table_add_foreign_key(
        &mut self,
        table: &str,
        mut fk: ForeignKeyDef,
    ) -> Result<TableSchema, SchemaError> {
        let schema = self.get_table(table)?;
        if fk.name.is_empty() {
            let mut ordinal = schema.foreign_keys.len() + 1;
            loop {
                let candidate = format!("{table}_fk_{ordinal}");
                if !schema.foreign_keys.iter().any(|f| f.name == candidate) {
                    fk.name = candidate;
                    break;
                }
                ordinal += 1;
            }
        } else if schema.foreign_keys.iter().any(|f| f.name == fk.name) {
            return Err(SchemaError::ParseError(format!(
                "duplicate foreign key constraint name \"{}\"",
                fk.name
            )));
        }
        if fk.ref_table == table {
            return Err(SchemaError::ParseError(
                "self-referential foreign keys are not supported".to_string(),
            ));
        }
        let Some(child_idx) = schema.column_index(&fk.column) else {
            return Err(SchemaError::ColumnNotFound(fk.column));
        };
        let parent = self.get_table(&fk.ref_table)?;
        let Some(parent_idx) = parent.column_index(&fk.ref_column) else {
            return Err(SchemaError::ColumnNotFound(fk.ref_column));
        };
        let parent_unique = parent_idx == parent.pk_idx
            || parent
                .indexes
                .iter()
                .any(|idx| idx.column_idx == parent_idx && idx.unique);
        if !parent_unique {
            return Err(SchemaError::ParseError(format!(
                "foreign key reference \"{}.{}\" must be PRIMARY KEY or UNIQUE",
                fk.ref_table, fk.ref_column
            )));
        }
        let child_type = schema.columns[child_idx].col_type;
        let parent_type = parent.columns[parent_idx].col_type;
        if child_type != parent_type
            && !matches!(
                (child_type, parent_type),
                (ColumnType::Int, ColumnType::Float) | (ColumnType::Float, ColumnType::Int)
            )
        {
            return Err(SchemaError::ParseError(format!(
                "foreign key column type mismatch: \"{}.{}\" {child_type:?} vs \"{}.{}\" {parent_type:?}",
                table, fk.column, fk.ref_table, fk.ref_column
            )));
        }
        if fk.on_delete == FkAction::SetNull && !schema.columns[child_idx].nullable {
            return Err(SchemaError::ParseError(format!(
                "ON DELETE SET NULL requires nullable column \"{}.{}\"",
                table, fk.column
            )));
        }
        if fk.on_update == FkAction::SetNull && !schema.columns[child_idx].nullable {
            return Err(SchemaError::ParseError(format!(
                "ON UPDATE SET NULL requires nullable column \"{}.{}\"",
                table, fk.column
            )));
        }
        let mut updated = schema.clone();
        updated.foreign_keys.push(fk);
        for row in self.scan_schema_rows(&schema)? {
            self.validate_and_coerce_row(&updated, row)?;
        }
        let meta = self.next_catalog_info(updated.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(&updated.name), updated.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(updated)
    }

    pub fn drop_column(&mut self, table: &str, column_name: &str) -> Result<TableSchema, SchemaError> {
        let schema = self.get_table(table)?;
        let Some(col_idx) = schema.column_index(column_name) else {
            return Err(SchemaError::ColumnNotFound(column_name.to_string()));
        };
        if col_idx == schema.pk_idx {
            return Err(SchemaError::ParseError(format!(
                "cannot drop primary key column \"{column_name}\""
            )));
        }
        if schema.checks.iter().any(|c| c.column == column_name) {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": referenced by CHECK constraint"
            )));
        }
        if schema.foreign_keys.iter().any(|fk| fk.column == column_name) {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": referenced by foreign key"
            )));
        }
        for other in self.all_schemas()? {
            if other.name != table
                && other
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.ref_table == table && fk.ref_column == column_name)
            {
                return Err(SchemaError::ParseError(format!(
                    "cannot drop column \"{column_name}\": referenced by foreign key on \"{}\"",
                    other.name
                )));
            }
        }
        let rows = self.scan_schema_rows(&schema)?;
        let mut batch = WriteBatch::new();
        let mut updated = schema.clone();
        let dropped_indexes: Vec<IndexDef> = updated
            .indexes
            .iter()
            .filter(|idx| idx.column_idx == col_idx)
            .cloned()
            .collect();
        for idx in &dropped_indexes {
            let (start, end) = index_scan_bounds(updated.id, idx.id, idx.unique);
            for (key, _) in self.store.scan(&start, &end)? {
                batch.delete(key);
            }
        }
        updated.indexes.retain(|idx| idx.column_idx != col_idx);
        for idx in &mut updated.indexes {
            if idx.column_idx > col_idx {
                idx.column_idx -= 1;
            }
        }
        updated.columns.remove(col_idx);
        if updated.pk_idx > col_idx {
            updated.pk_idx -= 1;
        }
        for row in rows {
            let mut new_row = row.clone();
            new_row.remove(col_idx);
            let encoded_pk = encode_key_value(&new_row[updated.pk_idx]);
            batch.put(row_key(updated.id, &encoded_pk), encode_row(&new_row));
        }
        let meta = self.next_catalog_info(updated.clone())?;
        batch.put(catalog_table_key(&updated.name), updated.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(updated)
    }

    pub fn rename_column(
        &mut self,
        table: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<TableSchema, SchemaError> {
        let original = self.get_table(table)?;
        let Some(col_idx) = original.column_index(old_name) else {
            return Err(SchemaError::ColumnNotFound(old_name.to_string()));
        };
        if old_name == new_name {
            return Ok(original);
        }
        if original.column_index(new_name).is_some() {
            return Err(SchemaError::DuplicateColumn(new_name.to_string()));
        }
        let mut schemas = self.all_schemas()?;
        let mut changed_names = BTreeSet::new();
        let mut updated_table = None;
        for schema in schemas.iter_mut() {
            if schema.name == table {
                schema.columns[col_idx].name = new_name.to_string();
                for check in &mut schema.checks {
                    if check.column == old_name {
                        check.column = new_name.to_string();
                    }
                }
                for fk in &mut schema.foreign_keys {
                    if fk.column == old_name {
                        fk.column = new_name.to_string();
                    }
                }
                changed_names.insert(schema.name.clone());
                updated_table = Some(schema.clone());
            } else {
                let mut changed = false;
                for fk in &mut schema.foreign_keys {
                    if fk.ref_table == table && fk.ref_column == old_name {
                        fk.ref_column = new_name.to_string();
                        changed = true;
                    }
                }
                if changed {
                    changed_names.insert(schema.name.clone());
                }
            }
        }
        let updated_table = updated_table.expect("target table exists");
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous.checked_add(1).ok_or_else(|| {
            SchemaError::CorruptCatalog("schema version overflow".to_string())
        })?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: schema_fingerprint(&schemas),
        };
        let mut batch = WriteBatch::new();
        for schema in &schemas {
            if changed_names.contains(&schema.name) {
                batch.put(catalog_table_key(&schema.name), schema.encode());
            }
        }
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(updated_table)
    }

    pub fn truncate_table(&mut self, table: &str) -> Result<u64, SchemaError> {
        let schema = self.get_table(table)?;
        let rows = self.scan_table(table)?;
        let count = rows.len() as u64;
        if rows.is_empty() {
            let mut batch = WriteBatch::new();
            batch.put(table_stats_key(schema.id), 0u64.to_le_bytes().to_vec());
            self.store.apply_batch(&batch)?;
            self.finish_write()?;
        } else {
            self.delete_rows(table, &rows)?;
        }
        Ok(count)
    }

    pub fn drop_table(&mut self, table: &str, if_exists: bool) -> Result<(), SchemaError> {
        let schema = match self.get_table(table) {
            Ok(schema) => schema,
            Err(SchemaError::TableNotFound(_)) if if_exists => return Ok(()),
            Err(err) => return Err(err),
        };
        for child in self.all_schemas()? {
            for fk in &child.foreign_keys {
                if fk.ref_table == table {
                    return Err(SchemaError::ForeignKeyViolation {
                        table: child.name.clone(),
                        constraint: fk.name.clone(),
                    });
                }
            }
        }
        let rows = self.scan_table(table)?;
        let mut batch = WriteBatch::new();
        for row in &rows {
            let encoded_pk = encode_key_value(&row[schema.pk_idx]);
            batch.delete(row_key(schema.id, &encoded_pk));
            for idx in &schema.indexes {
                let col_val = &row[idx.column_idx];
                let enc_col = encode_key_value(col_val);
                if idx.unique {
                    if !col_val.is_null() {
                        batch.delete(unique_index_key(schema.id, idx.id, &enc_col));
                    }
                } else {
                    batch.delete(non_unique_index_key(
                        schema.id,
                        idx.id,
                        &enc_col,
                        &encoded_pk,
                    ));
                }
            }
        }
        batch.delete(table_stats_key(schema.id));
        batch.delete(catalog_table_key(table));
        let remaining: Vec<TableSchema> = self
            .all_schemas()?
            .into_iter()
            .filter(|s| s.name != table)
            .collect();
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous.checked_add(1).ok_or_else(|| {
            SchemaError::CorruptCatalog("schema version overflow".to_string())
        })?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: schema_fingerprint(&remaining),
        };
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn create_index(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        let mut schema = self.get_table(table)?;
        if let Some(existing) = schema.indexes.iter().find(|idx| idx.name == index_name) {
            if if_not_exists {
                return Ok(existing.clone());
            }
            return Err(SchemaError::IndexAlreadyExists(index_name.to_string()));
        }

        let col_idx = schema
            .column_index(column_name)
            .ok_or_else(|| SchemaError::ColumnNotFound(column_name.to_string()))?;

        let idx_def = IndexDef {
            id: schema.next_index_id,
            name: index_name.to_string(),
            column_idx: col_idx,
            unique,
        };
        schema.next_index_id = schema
            .next_index_id
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("index id overflow".to_string()))?;

        let existing_rows = self.scan_schema_rows(&schema)?;
        let mut batch = WriteBatch::new();
        let mut seen_unique = BTreeSet::new();

        for row in existing_rows {
            let col_val = &row[idx_def.column_idx];
            let encoded_col = encode_key_value(col_val);
            if idx_def.unique {
                if !col_val.is_null() {
                    if !seen_unique.insert(encoded_col.clone()) {
                        return Err(SchemaError::UniqueViolation {
                            table: schema.name.clone(),
                            index: idx_def.name.clone(),
                        });
                    }
                    let encoded_pk = encode_key_value(&row[schema.pk_idx]);
                    batch.put(
                        unique_index_key(schema.id, idx_def.id, &encoded_col),
                        encoded_pk,
                    );
                }
            } else {
                let encoded_pk = encode_key_value(&row[schema.pk_idx]);
                batch.put(
                    non_unique_index_key(schema.id, idx_def.id, &encoded_col, &encoded_pk),
                    Vec::new(),
                );
            }
        }

        schema.indexes.push(idx_def.clone());
        let meta = self.next_catalog_info(schema.clone())?;
        batch.put(catalog_table_key(&schema.name), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(idx_def)
    }

    pub fn drop_index(
        &mut self,
        table: &str,
        index_name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        let mut schema = match self.get_table(table) {
            Ok(schema) => schema,
            Err(SchemaError::TableNotFound(_)) if if_exists => return Ok(()),
            Err(err) => return Err(err),
        };
        let Some(pos) = schema.indexes.iter().position(|idx| idx.name == index_name) else {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::IndexNotFound(index_name.to_string()));
        };
        let idx = schema.indexes.remove(pos);
        let (start, end) = index_scan_bounds(schema.id, idx.id, idx.unique);
        let entries = self.store.scan(&start, &end)?;
        let mut batch = WriteBatch::new();
        for (key, _) in entries {
            batch.delete(key);
        }
        let meta = self.next_catalog_info(schema.clone())?;
        batch.put(catalog_table_key(&schema.name), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(())
    }

    fn foreign_key_parent_exists(
        &self,
        fk: &ForeignKeyDef,
        value: &Value,
    ) -> Result<bool, SchemaError> {
        let parent = self.get_table(&fk.ref_table)?;
        let parent_idx = parent.column_index(&fk.ref_column).ok_or_else(|| {
            SchemaError::CorruptCatalog(format!(
                "foreign key \"{}\" references missing parent column",
                fk.name
            ))
        })?;
        let coerced = value.coerce_for_column(parent.columns[parent_idx].col_type)?;
        if parent_idx == parent.pk_idx {
            Ok(self.get_by_pk(&parent.name, &coerced)?.is_some())
        } else {
            let idx = parent.index_for_column(parent_idx).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "foreign key \"{}\" parent column is not indexed",
                    fk.name
                ))
            })?;
            Ok(!self.lookup_by_index(&parent.name, idx.id, &coerced)?.is_empty())
        }
    }

    fn plan_delete_actions(
        &self,
        table: &str,
        rows: &[Vec<Value>],
    ) -> Result<
        (
            BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>>,
            BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>>,
        ),
        SchemaError,
    > {
        let schemas = self.all_schemas()?;
        let schemas_by_name: BTreeMap<&str, &TableSchema> = schemas
            .iter()
            .map(|schema| (schema.name.as_str(), schema))
            .collect();
        let parent_schema = self.get_table(table)?;
        let mut deletes: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>> = BTreeMap::new();
        let mut set_nulls: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>> = BTreeMap::new();
        let mut queue: Vec<(String, Vec<Value>)> = Vec::new();
        for row in rows {
            let pk = encode_key_value(&row[parent_schema.pk_idx]);
            deletes.entry(table.to_string()).or_default().insert(pk, row.clone());
            queue.push((table.to_string(), row.clone()));
        }
        let mut processed: BTreeSet<(String, Vec<u8>)> = BTreeSet::new();
        while let Some((deleted_table, deleted_row)) = queue.pop() {
            let deleted_schema = schemas_by_name.get(deleted_table.as_str()).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{deleted_table}\" missing during cascade planning"
                ))
            })?;
            let deleted_pk = encode_key_value(&deleted_row[deleted_schema.pk_idx]);
            if !processed.insert((deleted_table.clone(), deleted_pk)) {
                continue;
            }
            for child in &schemas {
                for fk in &child.foreign_keys {
                    if fk.ref_table != deleted_table {
                        continue;
                    }
                    let Some(parent_idx) = deleted_schema.column_index(&fk.ref_column) else {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "foreign key \"{}\" references missing column",
                            fk.name
                        )));
                    };
                    let parent_val = &deleted_row[parent_idx];
                    if parent_val.is_null() {
                        continue;
                    }
                    let Some(child_idx) = child.column_index(&fk.column) else {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "foreign key \"{}\" references missing child column",
                            fk.name
                        )));
                    };
                    for child_row in self.scan_schema_rows(child)? {
                        let child_val = &child_row[child_idx];
                        if child_val.is_null()
                            || cmp_value(child_val, parent_val) != std::cmp::Ordering::Equal
                        {
                            continue;
                        }
                        let child_pk = encode_key_value(&child_row[child.pk_idx]);
                        if deletes
                            .get(&child.name)
                            .is_some_and(|map| map.contains_key(&child_pk))
                        {
                            continue;
                        }
                        match fk.on_delete {
                            FkAction::Restrict => {
                                return Err(SchemaError::ForeignKeyViolation {
                                    table: child.name.clone(),
                                    constraint: fk.name.clone(),
                                });
                            }
                            FkAction::Cascade => {
                                deletes
                                    .entry(child.name.clone())
                                    .or_default()
                                    .insert(child_pk, child_row.clone());
                                queue.push((child.name.clone(), child_row.clone()));
                            }
                            FkAction::SetNull => {
                                let mut updated = set_nulls
                                    .get(&child.name)
                                    .and_then(|map| map.get(&child_pk))
                                    .cloned()
                                    .unwrap_or_else(|| child_row.clone());
                                updated[child_idx] = Value::Null;
                                set_nulls
                                    .entry(child.name.clone())
                                    .or_default()
                                    .insert(child_pk, updated);
                            }
                        }
                    }
                }
            }
        }
        Ok((deletes, set_nulls))
    }

    fn effective_rows_with_plan(
        &self,
        schema: &TableSchema,
        plan: &BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>,
    ) -> Result<Vec<(Vec<u8>, Vec<Value>)>, SchemaError> {
        let rows = self.scan_schema_rows(schema)?;
        let mut out = Vec::with_capacity(rows.len());
        let mut seen = BTreeSet::new();
        for row in rows {
            let pk = encode_key_value(&row[schema.pk_idx]);
            seen.insert(pk.clone());
            let row = plan
                .get(&(schema.name.clone(), pk.clone()))
                .map(|(_, new_row)| new_row.clone())
                .unwrap_or(row);
            out.push((pk, row));
        }
        for ((table, pk), (_, new_row)) in plan {
            if table == &schema.name && !seen.contains(pk) {
                out.push((pk.clone(), new_row.clone()));
            }
        }
        Ok(out)
    }

    fn apply_planned_update(
        &self,
        schema: &TableSchema,
        orig_pk: &[u8],
        current_row: &[Value],
        col_idx: usize,
        new_value: Value,
        plan: &mut BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>,
        transitions: &mut Vec<(String, Vec<Value>, Vec<Value>)>,
    ) -> Result<(), SchemaError> {
        let key = (schema.name.clone(), orig_pk.to_vec());
        let old_row = plan
            .get(&key)
            .map(|(old, _)| old.clone())
            .unwrap_or_else(|| current_row.to_vec());
        let mut candidate = current_row.to_vec();
        candidate[col_idx] = new_value;
        let new_row = self.validate_row_constraints(schema, candidate)?;
        if cmp_value(&current_row[col_idx], &new_row[col_idx]) == std::cmp::Ordering::Equal {
            return Ok(());
        }
        plan.insert(key, (old_row, new_row.clone()));
        transitions.push((schema.name.clone(), current_row.to_vec(), new_row));
        Ok(())
    }

    fn plan_update_actions(
        &self,
        table: &str,
        updates: Vec<(Vec<Value>, Vec<Value>)>,
    ) -> Result<BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>, SchemaError> {
        let schemas = self.all_schemas()?;
        let schemas_by_name: BTreeMap<String, TableSchema> = schemas
            .into_iter()
            .map(|schema| (schema.name.clone(), schema))
            .collect();
        let root_schema = schemas_by_name
            .get(table)
            .ok_or_else(|| SchemaError::TableNotFound(table.to_string()))?;
        let mut plan: BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)> = BTreeMap::new();
        let mut transitions: Vec<(String, Vec<Value>, Vec<Value>)> = Vec::new();
        for (old_row, new_raw) in updates {
            let new_row = self.validate_row_constraints(root_schema, new_raw)?;
            let old_pk = encode_key_value(&old_row[root_schema.pk_idx]);
            plan.insert((table.to_string(), old_pk), (old_row.clone(), new_row.clone()));
            transitions.push((table.to_string(), old_row, new_row));
        }

        let mut restrict_checks: Vec<(String, usize, Value, String)> = Vec::new();
        let mut seen_transitions: BTreeSet<(String, Vec<u8>, Vec<u8>)> = BTreeSet::new();
        while let Some((changed_table, before, after)) = transitions.pop() {
            let transition_key = (
                changed_table.clone(),
                encode_row(&before),
                encode_row(&after),
            );
            if !seen_transitions.insert(transition_key) {
                continue;
            }
            let parent_schema = schemas_by_name.get(&changed_table).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{changed_table}\" missing during update planning"
                ))
            })?;
            for child_schema in schemas_by_name.values() {
                for fk in &child_schema.foreign_keys {
                    if fk.ref_table != changed_table {
                        continue;
                    }
                    let Some(parent_idx) = parent_schema.column_index(&fk.ref_column) else {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "foreign key \"{}\" references missing column",
                            fk.name
                        )));
                    };
                    let Some(child_idx) = child_schema.column_index(&fk.column) else {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "foreign key \"{}\" references missing child column",
                            fk.name
                        )));
                    };
                    let old_parent_val = &before[parent_idx];
                    let new_parent_val = &after[parent_idx];
                    if old_parent_val.is_null()
                        || cmp_value(old_parent_val, new_parent_val)
                            == std::cmp::Ordering::Equal
                    {
                        continue;
                    }
                    let child_rows = self.effective_rows_with_plan(child_schema, &plan)?;
                    for (child_pk, child_row) in child_rows {
                        let child_val = &child_row[child_idx];
                        if child_val.is_null()
                            || cmp_value(child_val, old_parent_val) != std::cmp::Ordering::Equal
                        {
                            continue;
                        }
                        match fk.on_update {
                            FkAction::Restrict => {
                                restrict_checks.push((
                                    child_schema.name.clone(),
                                    child_idx,
                                    old_parent_val.clone(),
                                    fk.name.clone(),
                                ));
                            }
                            FkAction::Cascade => {
                                let target = new_parent_val.coerce_for_column(
                                    child_schema.columns[child_idx].col_type,
                                )?;
                                self.apply_planned_update(
                                    child_schema,
                                    &child_pk,
                                    &child_row,
                                    child_idx,
                                    target,
                                    &mut plan,
                                    &mut transitions,
                                )?;
                            }
                            FkAction::SetNull => {
                                self.apply_planned_update(
                                    child_schema,
                                    &child_pk,
                                    &child_row,
                                    child_idx,
                                    Value::Null,
                                    &mut plan,
                                    &mut transitions,
                                )?;
                            }
                        }
                    }
                }
            }
        }

        for (child_table, child_idx, old_val, constraint) in restrict_checks {
            let child_schema = schemas_by_name.get(&child_table).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{child_table}\" missing during update planning"
                ))
            })?;
            for (_, child_row) in self.effective_rows_with_plan(child_schema, &plan)? {
                let child_val = &child_row[child_idx];
                if !child_val.is_null() && cmp_value(child_val, &old_val) == std::cmp::Ordering::Equal
                {
                    return Err(SchemaError::ForeignKeyViolation {
                        table: child_table.clone(),
                        constraint,
                    });
                }
            }
        }

        let mut final_rows_cache: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
        for schema in schemas_by_name.values() {
            if !plan.keys().any(|(planned_table, _)| planned_table == &schema.name) {
                continue;
            }
            let final_rows: Vec<Vec<Value>> = self
                .effective_rows_with_plan(schema, &plan)?
                .into_iter()
                .map(|(_, row)| row)
                .collect();
            let mut pks = BTreeSet::new();
            for row in &final_rows {
                let pk = encode_key_value(&row[schema.pk_idx]);
                if !pks.insert(pk) {
                    return Err(SchemaError::PrimaryKeyViolation {
                        table: schema.name.clone(),
                    });
                }
            }
            for idx in &schema.indexes {
                if !idx.unique {
                    continue;
                }
                let mut seen_vals = BTreeSet::new();
                for row in &final_rows {
                    let val = &row[idx.column_idx];
                    if val.is_null() {
                        continue;
                    }
                    if !seen_vals.insert(encode_key_value(val)) {
                        return Err(SchemaError::UniqueViolation {
                            table: schema.name.clone(),
                            index: idx.name.clone(),
                        });
                    }
                }
            }
            final_rows_cache.insert(schema.name.clone(), final_rows);
        }

        let planned_new_rows: Vec<(String, Vec<Value>)> = plan
            .iter()
            .map(|((planned_table, _), (_, new_row))| (planned_table.clone(), new_row.clone()))
            .collect();
        for (table_name, new_row) in planned_new_rows {
            let schema = schemas_by_name.get(&table_name).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{table_name}\" missing during update planning"
                ))
            })?;
            for fk in &schema.foreign_keys {
                let child_idx = schema.column_index(&fk.column).ok_or_else(|| {
                    SchemaError::CorruptCatalog(format!(
                        "foreign key \"{}\" references missing child column",
                        fk.name
                    ))
                })?;
                let cell = &new_row[child_idx];
                if cell.is_null() {
                    continue;
                }
                let parent = schemas_by_name.get(&fk.ref_table).ok_or_else(|| {
                    SchemaError::TableNotFound(fk.ref_table.clone())
                })?;
                let parent_idx = parent.column_index(&fk.ref_column).ok_or_else(|| {
                    SchemaError::CorruptCatalog(format!(
                        "foreign key \"{}\" references missing parent column",
                        fk.name
                    ))
                })?;
                let coerced = cell.coerce_for_column(parent.columns[parent_idx].col_type)?;
                if !final_rows_cache.contains_key(&parent.name) {
                    let rows: Vec<Vec<Value>> = self
                        .effective_rows_with_plan(parent, &plan)?
                        .into_iter()
                        .map(|(_, row)| row)
                        .collect();
                    final_rows_cache.insert(parent.name.clone(), rows);
                }
                let parent_rows = final_rows_cache.get(&parent.name).unwrap();
                if !parent_rows.iter().any(|row| {
                    cmp_value(&row[parent_idx], &coerced) == std::cmp::Ordering::Equal
                }) {
                    return Err(SchemaError::ForeignKeyViolation {
                        table: table_name.clone(),
                        constraint: fk.name.clone(),
                    });
                }
            }
        }
        Ok(plan)
    }

    fn validate_row_constraints(
        &self,
        schema: &TableSchema,
        values: Vec<Value>,
    ) -> Result<Vec<Value>, SchemaError> {
        if values.len() != schema.columns.len() {
            return Err(SchemaError::ParseError(format!(
                "column count mismatch for \"{}\": expected {}, got {}",
                schema.name,
                schema.columns.len(),
                values.len()
            )));
        }

        let mut coerced = Vec::with_capacity(values.len());
        for (val, col) in values.into_iter().zip(&schema.columns) {
            let v = val.coerce_for_column(col.col_type)?;
            if v.is_null() && !col.nullable {
                return Err(SchemaError::NotNullViolation {
                    column: col.name.clone(),
                });
            }
            coerced.push(v);
        }
        for check in &schema.checks {
            let idx = schema.column_index(&check.column).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "CHECK constraint \"{}\" references missing column \"{}\"",
                    check.name, check.column
                ))
            })?;
            let cell = &coerced[idx];
            if cell.is_null() {
                continue;
            }
            let rhs = check.value.coerce_for_column(schema.columns[idx].col_type)?;
            if !check.op.matches(cmp_value(cell, &rhs)) {
                return Err(SchemaError::CheckViolation {
                    table: schema.name.clone(),
                    constraint: check.name.clone(),
                });
            }
        }
        Ok(coerced)
    }

    fn validate_and_coerce_row(
        &self,
        schema: &TableSchema,
        values: Vec<Value>,
    ) -> Result<Vec<Value>, SchemaError> {
        let coerced = self.validate_row_constraints(schema, values)?;
        for fk in &schema.foreign_keys {
            let idx = schema.column_index(&fk.column).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "foreign key \"{}\" references missing column \"{}\"",
                    fk.name, fk.column
                ))
            })?;
            let cell = &coerced[idx];
            if cell.is_null() {
                continue;
            }
            if !self.foreign_key_parent_exists(fk, cell)? {
                return Err(SchemaError::ForeignKeyViolation {
                    table: schema.name.clone(),
                    constraint: fk.name.clone(),
                });
            }
        }
        Ok(coerced)
    }

    pub fn insert_row(&mut self, table: &str, values: Vec<Value>) -> Result<(), SchemaError> {
        self.insert_rows(table, vec![values])
    }

    pub fn insert_rows(&mut self, table: &str, rows: Vec<Vec<Value>>) -> Result<(), SchemaError> {
        if rows.is_empty() {
            return Ok(());
        }
        let schema = self.get_table(table)?;
        let mut coerced_rows = Vec::with_capacity(rows.len());
        for row in rows {
            coerced_rows.push(self.validate_and_coerce_row(&schema, row)?);
        }

        let mut batch = WriteBatch::new();
        let mut batch_pks = BTreeSet::new();
        let mut batch_unique_keys: Vec<BTreeSet<Vec<u8>>> =
            vec![BTreeSet::new(); schema.indexes.len()];

        for row in &coerced_rows {
            let encoded_pk = encode_key_value(&row[schema.pk_idx]);
            let rk = row_key(schema.id, &encoded_pk);
            if !batch_pks.insert(encoded_pk.clone()) || self.store.get(&rk)?.is_some() {
                return Err(SchemaError::PrimaryKeyViolation {
                    table: schema.name.clone(),
                });
            }

            for (pos, idx) in schema.indexes.iter().enumerate() {
                let col_val = &row[idx.column_idx];
                let encoded_col = encode_key_value(col_val);
                if idx.unique {
                    if !col_val.is_null() {
                        let uk = unique_index_key(schema.id, idx.id, &encoded_col);
                        if !batch_unique_keys[pos].insert(uk.clone())
                            || self.store.get(&uk)?.is_some()
                        {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx.name.clone(),
                            });
                        }
                        batch.put(uk, encoded_pk.clone());
                    }
                } else {
                    batch.put(
                        non_unique_index_key(schema.id, idx.id, &encoded_col, &encoded_pk),
                        Vec::new(),
                    );
                }
            }

            batch.put(rk, encode_row(row));
        }

        let current = self.table_row_count(&schema.name)?;
        let updated = current.saturating_add(coerced_rows.len() as u64);
        batch.put(table_stats_key(schema.id), updated.to_le_bytes().to_vec());
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn get_by_pk(&self, table: &str, pk: &Value) -> Result<Option<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        let coerced = pk.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
        let encoded_pk = encode_key_value(&coerced);
        match self.store.get(&row_key(schema.id, &encoded_pk))? {
            Some(bytes) => Ok(Some(decode_row_for_schema(&schema, &bytes)?)),
            None => Ok(None),
        }
    }

    pub fn lookup_by_index(
        &self,
        table: &str,
        index_id: u16,
        val: &Value,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        let idx = schema
            .indexes
            .iter()
            .find(|i| i.id == index_id)
            .ok_or_else(|| SchemaError::CorruptCatalog(format!("missing index {index_id}")))?;
        let coerced = val.coerce_for_column(schema.columns[idx.column_idx].col_type)?;
        let encoded_col = encode_key_value(&coerced);

        if idx.unique {
            if coerced.is_null() {
                return Ok(Vec::new());
            }
            let uk = unique_index_key(schema.id, idx.id, &encoded_col);
            let Some(encoded_pk) = self.store.get(&uk)? else {
                return Ok(Vec::new());
            };
            let Some(row_bytes) = self.store.get(&row_key(schema.id, &encoded_pk))? else {
                return Err(SchemaError::CorruptCatalog(format!(
                    "dangling unique index entry on {}.{}",
                    schema.name, idx.name
                )));
            };
            return Ok(vec![decode_row_for_schema(&schema, &row_bytes)?]);
        }

        let (start, end) = non_unique_index_prefix_bounds(schema.id, idx.id, &encoded_col);
        let prefix_len = start.len();
        let entries = self.store.scan(&start, &end)?;
        let mut rows = Vec::with_capacity(entries.len());
        for (k, _) in entries {
            let encoded_pk = &k[prefix_len..];
            let Some(row_bytes) = self.store.get(&row_key(schema.id, encoded_pk))? else {
                return Err(SchemaError::CorruptCatalog(format!(
                    "dangling non-unique index entry on {}.{}",
                    schema.name, idx.name
                )));
            };
            rows.push(decode_row_for_schema(&schema, &row_bytes)?);
        }
        Ok(rows)
    }

    pub fn table_row_count(&self, table: &str) -> Result<u64, SchemaError> {
        let schema = self.get_table(table)?;
        match self.store.get(&table_stats_key(schema.id))? {
            Some(bytes) if bytes.len() == 8 => {
                Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
            }
            Some(_) => Err(SchemaError::CorruptCatalog(format!(
                "invalid row stats for table {}",
                schema.name
            ))),
            None => Ok(self.scan_schema_rows(&schema)?.len() as u64),
        }
    }

    pub fn lookup_by_pk_range(
        &self,
        table: &str,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        let prefix = row_key(schema.id, &[]);
        let start = match lower {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value(&coerced));
                key
            }
            None => prefix.clone(),
        };
        let end = match upper {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value(&coerced));
                prefix_end(&key)
            }
            None => prefix_end(&prefix),
        };
        let pairs = self.store.scan(&start, &end)?;
        let mut rows = Vec::with_capacity(pairs.len());
        for (_, raw) in pairs {
            rows.push(decode_row_for_schema(&schema, &raw)?);
        }
        Ok(rows)
    }

    pub fn lookup_by_index_range(
        &self,
        table: &str,
        index_id: u16,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        let idx = schema
            .indexes
            .iter()
            .find(|i| i.id == index_id)
            .ok_or_else(|| SchemaError::CorruptCatalog(format!("missing index {index_id}")))?;
        let col_type = schema.columns[idx.column_idx].col_type;
        let mut prefix = Vec::with_capacity(8);
        prefix.push(if idx.unique { b'u' } else { b'i' });
        prefix.extend_from_slice(&schema.id.to_be_bytes());
        prefix.extend_from_slice(&idx.id.to_be_bytes());
        prefix.push(0x00);
        let start = match lower {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value(&coerced));
                key
            }
            None => prefix.clone(),
        };
        let end = match upper {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value(&coerced));
                prefix_end(&key)
            }
            None => prefix_end(&prefix),
        };
        let entries = self.store.scan(&start, &end)?;
        let mut rows = Vec::with_capacity(entries.len());
        for (k, v) in entries {
            let encoded_pk = if idx.unique {
                v
            } else {
                let suffix = &k[prefix.len()..];
                let col_len = encoded_value_len(suffix)?;
                suffix[col_len..].to_vec()
            };
            let Some(row_bytes) = self.store.get(&row_key(schema.id, &encoded_pk))? else {
                return Err(SchemaError::CorruptCatalog(format!(
                    "dangling index entry on {}.{}",
                    schema.name, idx.name
                )));
            };
            rows.push(decode_row_for_schema(&schema, &row_bytes)?);
        }
        Ok(rows)
    }

    pub fn scan_table(&self, table: &str) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.scan_schema_rows(&schema)
    }

    fn scan_schema_rows(&self, schema: &TableSchema) -> Result<Vec<Vec<Value>>, SchemaError> {
        let (start, end) = row_scan_bounds(schema.id);
        let pairs = self.store.scan(&start, &end)?;
        let mut rows = Vec::with_capacity(pairs.len());
        for (_, raw) in pairs {
            rows.push(decode_row_for_schema(&schema, &raw)?);
        }
        Ok(rows)
    }

    pub fn update_rows_by_pk(
        &mut self,
        table: &str,
        updates: Vec<(Vec<Value>, Vec<Value>)>,
    ) -> Result<usize, SchemaError> {
        if updates.is_empty() {
            return Ok(0);
        }
        let _ = self.get_table(table)?;
        let count = updates.len();
        let plan = self.plan_update_actions(table, updates)?;
        let mut schemas: BTreeMap<String, TableSchema> = BTreeMap::new();
        for (planned_table, _) in plan.keys() {
            if !schemas.contains_key(planned_table) {
                schemas.insert(planned_table.clone(), self.get_table(planned_table)?);
            }
        }

        let mut batch = WriteBatch::new();
        for ((planned_table, _), (old_row, _)) in &plan {
            let schema = &schemas[planned_table];
            let old_pk = encode_key_value(&old_row[schema.pk_idx]);
            batch.delete(row_key(schema.id, &old_pk));
            for idx in &schema.indexes {
                let old_val = &old_row[idx.column_idx];
                let enc_col = encode_key_value(old_val);
                if idx.unique {
                    if !old_val.is_null() {
                        batch.delete(unique_index_key(schema.id, idx.id, &enc_col));
                    }
                } else {
                    batch.delete(non_unique_index_key(schema.id, idx.id, &enc_col, &old_pk));
                }
            }
        }
        for ((planned_table, _), (_, new_row)) in &plan {
            let schema = &schemas[planned_table];
            let new_pk = encode_key_value(&new_row[schema.pk_idx]);
            batch.put(row_key(schema.id, &new_pk), encode_row(new_row));
            for idx in &schema.indexes {
                let new_val = &new_row[idx.column_idx];
                let enc_col = encode_key_value(new_val);
                if idx.unique {
                    if !new_val.is_null() {
                        batch.put(
                            unique_index_key(schema.id, idx.id, &enc_col),
                            new_pk.clone(),
                        );
                    }
                } else {
                    batch.put(
                        non_unique_index_key(schema.id, idx.id, &enc_col, &new_pk),
                        Vec::new(),
                    );
                }
            }
        }

        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(count)
    }

    pub fn delete_rows(&mut self, table: &str, rows: &[Vec<Value>]) -> Result<usize, SchemaError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let _ = self.get_table(table)?;
        let (deletes, set_nulls) = self.plan_delete_actions(table, rows)?;
        for (child_table, updates) in set_nulls {
            let child_schema = self.get_table(&child_table)?;
            let mut pending = Vec::new();
            for (pk, new_row) in updates {
                if deletes
                    .get(&child_table)
                    .is_some_and(|map| map.contains_key(&pk))
                {
                    continue;
                }
                if let Some(old_row) =
                    self.get_by_pk(&child_table, &new_row[child_schema.pk_idx])?
                {
                    pending.push((old_row, new_row));
                }
            }
            if !pending.is_empty() {
                self.update_rows_by_pk(&child_table, pending)?;
            }
        }
        let requested_count = rows.len();
        for (del_table, map) in deletes {
            let del_rows: Vec<Vec<Value>> = map.into_values().collect();
            self.delete_rows_unchecked(&del_table, &del_rows)?;
        }
        Ok(requested_count)
    }

    fn delete_rows_unchecked(
        &mut self,
        table: &str,
        rows: &[Vec<Value>],
    ) -> Result<usize, SchemaError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let schema = self.get_table(table)?;
        let mut batch = WriteBatch::new();
        for row in rows {
            let encoded_pk = encode_key_value(&row[schema.pk_idx]);
            batch.delete(row_key(schema.id, &encoded_pk));
            for idx in &schema.indexes {
                let col_val = &row[idx.column_idx];
                let enc_col = encode_key_value(col_val);
                if idx.unique {
                    if !col_val.is_null() {
                        batch.delete(unique_index_key(schema.id, idx.id, &enc_col));
                    }
                } else {
                    batch.delete(non_unique_index_key(
                        schema.id,
                        idx.id,
                        &enc_col,
                        &encoded_pk,
                    ));
                }
            }
        }
        let current = self.table_row_count(&schema.name)?;
        let updated = current.saturating_sub(rows.len() as u64);
        batch.put(table_stats_key(schema.id), updated.to_le_bytes().to_vec());
        self.store.apply_batch(&batch)?;
        self.finish_write()?;
        Ok(rows.len())
    }
}
