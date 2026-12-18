//! Durable table catalog, constraint checks, and atomic secondary index maintenance.

use std::collections::BTreeSet;

use axion_hal::Environment;
use axion_storage::{CheckpointStats, RowStore, StorageEngine, WriteBatch};

use crate::codec::{
    catalog_next_id_key, catalog_table_bounds, catalog_table_key, decode_row, encode_key_value,
    encode_row, non_unique_index_key, non_unique_index_prefix_bounds, row_key, row_scan_bounds,
    unique_index_key,
};
use crate::types::{ColumnDef, IndexDef, SchemaError, TableSchema, Value};

pub struct TableEngine<E: Environment> {
    store: RowStore<E>,
}

impl<E: Environment> TableEngine<E> {
    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {
        let store = RowStore::open(env, prefix)?;
        Ok(Self { store })
    }

    pub fn store(&self) -> &RowStore<E> {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut RowStore<E> {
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
        mut columns: Vec<ColumnDef>,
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
        }

        let pk_idx = pk_idx.ok_or_else(|| SchemaError::MissingPrimaryKey(name.to_string()))?;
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
        };

        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(name), schema.encode());
        batch.put(catalog_next_id_key(), (table_id + 1).to_be_bytes());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(schema)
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
        batch.put(catalog_table_key(&schema.name), schema.encode());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(idx_def)
    }

    fn validate_and_coerce_row(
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

        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(())
    }

    pub fn get_by_pk(&self, table: &str, pk: &Value) -> Result<Option<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        let coerced = pk.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
        let encoded_pk = encode_key_value(&coerced);
        match self.store.get(&row_key(schema.id, &encoded_pk))? {
            Some(bytes) => Ok(Some(decode_row(&bytes)?)),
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
            return Ok(vec![decode_row(&row_bytes)?]);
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
            rows.push(decode_row(&row_bytes)?);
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
            rows.push(decode_row(&raw)?);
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
        let schema = self.get_table(table)?;
        let mut validated = Vec::with_capacity(updates.len());
        for (old_row, new_raw) in updates {
            let new_row = self.validate_and_coerce_row(&schema, new_raw)?;
            validated.push((old_row, new_row));
        }

        let old_pks: BTreeSet<Vec<u8>> = validated
            .iter()
            .map(|(old_r, _)| encode_key_value(&old_r[schema.pk_idx]))
            .collect();
        let mut new_pks_seen = BTreeSet::new();
        for (_, new_r) in &validated {
            let new_pk = encode_key_value(&new_r[schema.pk_idx]);
            if !new_pks_seen.insert(new_pk.clone()) {
                return Err(SchemaError::PrimaryKeyViolation {
                    table: schema.name.clone(),
                });
            }
            if !old_pks.contains(&new_pk)
                && self.store.get(&row_key(schema.id, &new_pk))?.is_some()
            {
                return Err(SchemaError::PrimaryKeyViolation {
                    table: schema.name.clone(),
                });
            }
        }

        for idx in &schema.indexes {
            if !idx.unique {
                continue;
            }
            let old_uks: BTreeSet<Vec<u8>> = validated
                .iter()
                .filter_map(|(old_r, _)| {
                    let v = &old_r[idx.column_idx];
                    if v.is_null() {
                        None
                    } else {
                        Some(unique_index_key(schema.id, idx.id, &encode_key_value(v)))
                    }
                })
                .collect();
            let mut new_uks_seen = BTreeSet::new();
            for (_, new_r) in &validated {
                let v = &new_r[idx.column_idx];
                if v.is_null() {
                    continue;
                }
                let uk = unique_index_key(schema.id, idx.id, &encode_key_value(v));
                if !new_uks_seen.insert(uk.clone()) {
                    return Err(SchemaError::UniqueViolation {
                        table: schema.name.clone(),
                        index: idx.name.clone(),
                    });
                }
                if !old_uks.contains(&uk) && self.store.get(&uk)?.is_some() {
                    return Err(SchemaError::UniqueViolation {
                        table: schema.name.clone(),
                        index: idx.name.clone(),
                    });
                }
            }
        }

        let mut batch = WriteBatch::new();
        for (old_r, _) in &validated {
            let old_pk = encode_key_value(&old_r[schema.pk_idx]);
            batch.delete(row_key(schema.id, &old_pk));
            for idx in &schema.indexes {
                let old_val = &old_r[idx.column_idx];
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

        for (_, new_r) in &validated {
            let new_pk = encode_key_value(&new_r[schema.pk_idx]);
            batch.put(row_key(schema.id, &new_pk), encode_row(new_r));
            for idx in &schema.indexes {
                let new_val = &new_r[idx.column_idx];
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

        let count = validated.len();
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(count)
    }

    pub fn delete_rows(&mut self, table: &str, rows: &[Vec<Value>]) -> Result<usize, SchemaError> {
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

        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(rows.len())
    }
}
