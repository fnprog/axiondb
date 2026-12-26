//! Opt-in, in-process extension surface: virtual tables and custom index methods.
//!
//! Extensions are registered explicitly at runtime (no untrusted dynamic loading).
//! They live beside the kernel and never bypass SQL validation, row-level security
//! filters, or catalog checks.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::codec::encode_key_value;
use crate::types::{ColumnType, SchemaError, Value};

/// Schema exposed by a virtual table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualTableSchema {
    pub name: String,
    pub columns: Vec<(String, ColumnType)>,
}

/// Read-only virtual table provider. `scan` is called per query so providers can
/// reflect external state without going through DML.
pub trait VirtualTable: Send + Sync {
    fn schema(&self) -> VirtualTableSchema;
    fn scan(&self) -> Result<Vec<Vec<Value>>, SchemaError>;
}

/// Simple in-memory virtual table, useful for tests and as an extension template.
#[derive(Debug, Clone)]
pub struct MemoryVirtualTable {
    schema: VirtualTableSchema,
    rows: Vec<Vec<Value>>,
}

impl MemoryVirtualTable {
    pub fn new(
        name: impl Into<String>,
        columns: Vec<(String, ColumnType)>,
        rows: Vec<Vec<Value>>,
    ) -> Result<Self, SchemaError> {
        let schema = VirtualTableSchema {
            name: name.into(),
            columns,
        };
        if schema.columns.is_empty() {
            return Err(SchemaError::ParseError(
                "virtual table must have at least one column".to_string(),
            ));
        }
        for row in &rows {
            if row.len() != schema.columns.len() {
                return Err(SchemaError::ParseError(format!(
                    "virtual table \"{}\" row width does not match its schema",
                    schema.name
                )));
            }
        }
        Ok(Self { schema, rows })
    }
}

impl VirtualTable for MemoryVirtualTable {
    fn schema(&self) -> VirtualTableSchema {
        self.schema.clone()
    }

    fn scan(&self) -> Result<Vec<Vec<Value>>, SchemaError> {
        Ok(self.rows.clone())
    }
}

/// Lookup handle returned by a built custom index.
pub trait IndexLookup: Send + Sync {
    /// Returns row ordinals (positions in the input row slice) matching `key`.
    fn lookup(&self, key: &Value) -> Vec<usize>;
}

/// Custom index method provider. `build` receives the indexed column values in row order.
pub trait IndexMethod: Send + Sync {
    fn name(&self) -> &str;
    fn build(&self, key_column: usize, rows: &[Vec<Value>]) -> Result<Box<dyn IndexLookup>, SchemaError>;
}

/// Deterministic equality index keyed by order-preserving encoded values.
#[derive(Debug, Default, Clone)]
pub struct EqualityIndexMethod;

struct EqualityLookup {
    entries: BTreeMap<Vec<u8>, Vec<usize>>,
}

impl IndexLookup for EqualityLookup {
    fn lookup(&self, key: &Value) -> Vec<usize> {
        if key.is_null() {
            return Vec::new();
        }
        self.entries
            .get(&encode_key_value(key))
            .cloned()
            .unwrap_or_default()
    }
}

impl IndexMethod for EqualityIndexMethod {
    fn name(&self) -> &str {
        "equality"
    }

    fn build(
        &self,
        key_column: usize,
        rows: &[Vec<Value>],
    ) -> Result<Box<dyn IndexLookup>, SchemaError> {
        let mut entries: BTreeMap<Vec<u8>, Vec<usize>> = BTreeMap::new();
        for (row_idx, row) in rows.iter().enumerate() {
            let Some(value) = row.get(key_column) else {
                return Err(SchemaError::ColumnNotFound(format!(
                    "index column ordinal {key_column} out of range"
                )));
            };
            if value.is_null() {
                continue;
            }
            entries
                .entry(encode_key_value(value))
                .or_default()
                .push(row_idx);
        }
        Ok(Box::new(EqualityLookup { entries }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionIndexDef {
    pub name: String,
    pub table: String,
    pub column_idx: usize,
    pub method: String,
}

struct BuiltExtensionIndex {
    def: ExtensionIndexDef,
    rows: Vec<Vec<Value>>,
    lookup: Box<dyn IndexLookup>,
}

/// Runtime registry of virtual tables, custom index methods, and built indexes.
pub struct ExtensionRegistry {
    virtual_tables: BTreeMap<String, Arc<dyn VirtualTable>>,
    index_methods: BTreeMap<String, Arc<dyn IndexMethod>>,
    index_defs: BTreeMap<String, ExtensionIndexDef>,
    built_indexes: BTreeMap<String, BuiltExtensionIndex>,
    indexes_dirty: bool,
}

impl std::fmt::Debug for ExtensionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtensionRegistry")
            .field("virtual_tables", &self.virtual_tables.keys().collect::<Vec<_>>())
            .field("index_methods", &self.index_methods.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for ExtensionRegistry {
    fn default() -> Self {
        Self {
            virtual_tables: BTreeMap::new(),
            index_methods: BTreeMap::new(),
            index_defs: BTreeMap::new(),
            built_indexes: BTreeMap::new(),
            indexes_dirty: false,
        }
    }
}

impl ExtensionRegistry {
    /// Registers a virtual table instance under `name` (overwriting any previous entry).
    pub fn register_virtual_table(
        &mut self,
        name: impl Into<String>,
        table: Arc<dyn VirtualTable>,
    ) {
        self.virtual_tables.insert(name.into(), table);
    }

    /// Registers a custom index method by its `name()`.
    pub fn register_index_method(&mut self, method: Arc<dyn IndexMethod>) {
        self.index_methods
            .insert(method.name().to_string(), method);
    }

    pub fn virtual_table(&self, name: &str) -> Option<Arc<dyn VirtualTable>> {
        self.virtual_tables.get(name).cloned()
    }

    pub fn virtual_table_names(&self) -> Vec<String> {
        self.virtual_tables.keys().cloned().collect()
    }

    pub fn index_method(&self, name: &str) -> Option<Arc<dyn IndexMethod>> {
        self.index_methods.get(name).cloned()
    }

    /// Creates a virtual table alias from a registered module/table template.
    pub fn create_virtual_table(
        &mut self,
        name: &str,
        module: &str,
        if_not_exists: bool,
    ) -> Result<(), SchemaError> {
        if self.virtual_tables.contains_key(name) {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::ParseError(format!(
                "virtual table \"{name}\" already exists"
            )));
        }
        let Some(template) = self.virtual_tables.get(module).cloned() else {
            return Err(SchemaError::ParseError(format!(
                "virtual table module \"{module}\" is not registered"
            )));
        };
        let mut schema = template.schema();
        schema.name = name.to_string();
        self.virtual_tables.insert(
            name.to_string(),
            Arc::new(AliasedVirtualTable { schema, inner: template }),
        );
        Ok(())
    }

    pub fn drop_virtual_table(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.virtual_tables.remove(name).is_some() || if_exists {
            Ok(())
        } else {
            Err(SchemaError::ParseError(format!(
                "virtual table \"{name}\" does not exist"
            )))
        }
    }

    /// Builds a registered custom index method over `rows` and probes `key`.
    pub fn probe_index(
        &self,
        method: &str,
        key_column: usize,
        rows: &[Vec<Value>],
        key: &Value,
    ) -> Result<Vec<usize>, SchemaError> {
        let Some(provider) = self.index_method(method) else {
            return Err(SchemaError::ParseError(format!(
                "index method \"{method}\" is not registered"
            )));
        };
        let lookup = provider.build(key_column, rows)?;
        Ok(lookup.lookup(key))
    }

    /// Registers a SQL-created custom index (runtime, rebuilt when dirty).
    pub fn create_index(
        &mut self,
        name: &str,
        table: &str,
        column_idx: usize,
        method: &str,
    ) -> Result<(), SchemaError> {
        if self.index_method(method).is_none() {
            return Err(SchemaError::ParseError(format!(
                "index method \"{method}\" is not registered"
            )));
        }
        if self.index_defs.contains_key(name) {
            return Err(SchemaError::ParseError(format!(
                "index \"{name}\" already exists"
            )));
        }
        self.index_defs.insert(
            name.to_string(),
            ExtensionIndexDef {
                name: name.to_string(),
                table: table.to_string(),
                column_idx,
                method: method.to_string(),
            },
        );
        self.indexes_dirty = true;
        Ok(())
    }

    pub fn drop_index(&mut self, name: &str) -> bool {
        let removed = self.index_defs.remove(name).is_some();
        self.built_indexes.remove(name);
        removed
    }

    pub fn index_defs(&self) -> Vec<ExtensionIndexDef> {
        self.index_defs.values().cloned().collect()
    }

    pub fn indexes_dirty(&self) -> bool {
        self.indexes_dirty
    }

    /// Marks all runtime custom indexes stale (call after DML/transaction changes).
    pub fn mark_indexes_dirty(&mut self) {
        if !self.index_defs.is_empty() {
            self.indexes_dirty = true;
        }
    }

    /// Rebuilds one index from current table rows using its registered method.
    pub fn rebuild_index(
        &mut self,
        def: &ExtensionIndexDef,
        rows: &[Vec<Value>],
    ) -> Result<(), SchemaError> {
        let Some(method) = self.index_method(&def.method) else {
            return Err(SchemaError::ParseError(format!(
                "index method \"{}\" is not registered",
                def.method
            )));
        };
        let lookup = method.build(def.column_idx, rows)?;
        self.built_indexes.insert(
            def.name.clone(),
            BuiltExtensionIndex {
                def: def.clone(),
                rows: rows.to_vec(),
                lookup,
            },
        );
        Ok(())
    }

    pub fn mark_indexes_clean(&mut self) {
        self.indexes_dirty = false;
    }

    /// Probes a built custom index for a table column equality value.
    /// Returns `(index_name, matching_rows)`.
    pub fn lookup_index(
        &self,
        table: &str,
        column_idx: usize,
        key: &Value,
    ) -> Option<(String, Vec<Vec<Value>>)> {
        for (name, built) in &self.built_indexes {
            if built.def.table == table && built.def.column_idx == column_idx {
                let ordinals = built.lookup.lookup(key);
                let rows = ordinals
                    .into_iter()
                    .filter_map(|idx| built.rows.get(idx).cloned())
                    .collect();
                return Some((name.clone(), rows));
            }
        }
        None
    }
}

struct AliasedVirtualTable {
    schema: VirtualTableSchema,
    inner: Arc<dyn VirtualTable>,
}

impl VirtualTable for AliasedVirtualTable {
    fn schema(&self) -> VirtualTableSchema {
        self.schema.clone()
    }

    fn scan(&self) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.inner.scan()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn virtual_table_alias_and_index_probe() {
        let mut registry = ExtensionRegistry::default();
        let template = MemoryVirtualTable::new(
            "ext_people",
            vec![
                ("id".to_string(), ColumnType::Int),
                ("name".to_string(), ColumnType::Text),
            ],
            vec![
                vec![Value::Int(2), Value::Text("bob".into())],
                vec![Value::Int(1), Value::Text("alice".into())],
                vec![Value::Int(3), Value::Null],
            ],
        )
        .unwrap();
        registry.register_virtual_table("people_module", Arc::new(template));
        registry.create_virtual_table("people", "people_module", false).unwrap();
        assert!(registry.create_virtual_table("people", "people_module", false).is_err());
        let vt = registry.virtual_table("people").unwrap();
        assert_eq!(vt.schema().name, "people");
        assert_eq!(vt.scan().unwrap().len(), 3);

        registry.register_index_method(Arc::new(EqualityIndexMethod));
        let rows = vt.scan().unwrap();
        assert_eq!(
            registry
                .probe_index("equality", 0, &rows, &Value::Int(2))
                .unwrap(),
            vec![0]
        );
        assert!(registry
            .probe_index("equality", 0, &rows, &Value::Null)
            .unwrap()
            .is_empty());
        assert!(registry
            .probe_index("missing-method", 0, &rows, &Value::Int(2))
            .is_err());
    }
}
