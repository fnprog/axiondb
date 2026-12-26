//! Durable table catalog, constraint checks, and atomic secondary index maintenance.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axion_hal::{crc32c, Environment};
use axion_storage::{
    KeyLockTable, LockMode,
    CheckpointStats, EncodedBatch, IsolationLevel, LsmConfig, LsmStore, StorageEngine,
    TransactionOverlay, WriteBatch,
};

use crate::cdc::{
    decode_cdc_meta, decode_change_event, decode_changefeed, encode_cdc_meta,
    encode_cdc_meta_into, encode_change_event, encode_changefeed, CdcMeta, ChangeBatch,
    ChangeEvent, ChangeOp, ChangeSink, ChangefeedDef, CDC_META_SIZE,
};
use crate::codec::{
    catalog_changefeed_bounds, catalog_changefeed_key, catalog_function_bounds,
    catalog_function_key, catalog_meta_key, catalog_mv_bounds, catalog_mv_key,
    catalog_mv_row_bounds, catalog_mv_row_key, catalog_mv_row_prefix, catalog_next_id_key,
    catalog_table_bounds, catalog_table_key, catalog_trigger_bounds, catalog_trigger_key,
    catalog_view_bounds, catalog_view_key, cdc_log_bounds, cdc_log_key, cdc_meta_key,
    column_stats_key, decode_row, decode_row_projected_into,
    decode_row_projected_into_reuse, encode_key_value_collated, encode_key_value_collated_into,
    encode_row, encode_row_into, encoded_value_len, history_index_key,
    history_index_pk_bounds, history_index_table_bounds, history_key, history_pruned_key,
    history_scan_bounds, history_seq_key, history_table_bounds, history_time_bounds,
    history_time_key, index_scan_bounds, non_unique_index_prefix_bounds, prefix_end, row_key,
    row_key_into, row_scan_bounds, table_stats_key, unique_index_key,
};
use crate::optimizer::OptimizerConfig;
use crate::sql::render_trigger_sql;
use crate::stats::{compute_table_stats as compute_stats_snapshot, TableStats};
use crate::types::{
    PartitionBound, PartitionStrategy,
    cmp_value, cmp_values_collated, CheckDef, ColumnDef, ColumnType, FkAction, ForeignKeyDef,
    FunctionDef, IndexDef, MaterializedViewDef, RowFilter, SchemaError, SystemTimeDef, TableSchema,
    TextCollation, TriggerDef, TriggerEvent, ValidTimeDef, Value,
};

/// Maximum number of nested trigger invocations allowed for one SQL statement.
pub const MAX_TRIGGER_DEPTH: usize = 8;

const CATALOG_META_MAGIC: u32 = 0x4158_434D; // "AXCM"
const CATALOG_FORMAT_VERSION: u32 = 1;
const CATALOG_META_SIZE: usize = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogInfo {
    pub format_version: u32,
    pub schema_version: u64,
    pub fingerprint: u64,
}

fn is_table_stats_key(key: &[u8]) -> bool {
    key.len() == 15 && key.starts_with(b"__cat:stat:")
}

fn table_stats_key_id(key: &[u8]) -> Option<u32> {
    if !is_table_stats_key(key) {
        return None;
    }
    Some(u32::from_be_bytes(key[11..15].try_into().unwrap()))
}

fn is_commit_derived_key(key: &[u8]) -> bool {
    key == b"__cat:hseq"
        || key == b"__cat:cdc:meta"
        || key.starts_with(b"__cat:stat:")
        || key.starts_with(b"__cat:cstat:")
        || key.starts_with(b"__cat:htime:")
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

fn fingerprint_encoded(
    schemas: &[TableSchema],
    mut encode: impl FnMut(&TableSchema) -> Vec<u8>,
) -> u64 {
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
        let encoded = encode(schema);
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

fn schema_fingerprint_version(schemas: &[TableSchema], version: u8) -> u64 {
    fingerprint_encoded(schemas, |schema| schema.encode_version(version))
}

fn schema_fingerprint_v5_layout(
    schemas: &[TableSchema],
    layout: crate::types::LegacyV5Layout,
) -> u64 {
    fingerprint_encoded(schemas, |schema| schema.encode_legacy_v5(layout))
}

fn schema_fingerprint(schemas: &[TableSchema]) -> u64 {
    schema_fingerprint_version(schemas, crate::types::SCHEMA_VERSION)
}

fn materialized_view_schema(def: &MaterializedViewDef) -> TableSchema {
    TableSchema {
        id: 0,
        name: def.name.clone(),
        columns: def
            .columns
            .iter()
            .map(|(name, col_type)| ColumnDef {
                name: name.clone(),
                col_type: *col_type,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,
                collation: TextCollation::Binary,
            })
            .collect(),
        pk_idx: 0,
        indexes: Vec::new(),
        next_index_id: 1,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        valid_time: None,
        system_time: None,
    }
}

const MV_DEF_MAGIC: &[u8; 4] = b"AXMV";
const MV_DEF_VERSION_LEGACY: u8 = 1;
const MV_DEF_VERSION: u8 = 2;

fn encode_materialized_view_def(def: &MaterializedViewDef) -> Vec<u8> {
    let schema_bytes = materialized_view_schema(def).encode();
    let mut out = Vec::with_capacity(40 + schema_bytes.len() + def.query_sql.len());
    out.extend_from_slice(MV_DEF_MAGIC);
    out.push(MV_DEF_VERSION);
    out.extend_from_slice(&(schema_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&schema_bytes);
    push_len_str(&mut out, &def.query_sql);
    out.extend_from_slice(&(def.filters.len() as u32).to_le_bytes());
    for filter in &def.filters {
        let row = [
            Value::Text(filter.table.clone()),
            Value::Text(filter.column.clone()),
            filter.value.clone(),
        ];
        let encoded = crate::codec::encode_row(&row);
        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        out.extend_from_slice(&encoded);
    }
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn read_mv_str<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    what: &str,
) -> Result<&'a str, SchemaError> {
    let len_end = pos
        .checked_add(4)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| SchemaError::CorruptCatalog(format!("truncated {what}")))?;
    let len = u32::from_le_bytes(bytes[*pos..len_end].try_into().unwrap()) as usize;
    *pos = len_end;
    let end = pos
        .checked_add(len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| SchemaError::CorruptCatalog(format!("truncated {what}")))?;
    let s = std::str::from_utf8(&bytes[*pos..end])
        .map_err(|_| SchemaError::CorruptCatalog(format!("invalid UTF-8 in {what}")))?;
    *pos = end;
    Ok(s)
}

fn decode_materialized_view_def(bytes: &[u8]) -> Result<MaterializedViewDef, SchemaError> {
    if bytes.len() < 4 + 1 + 4 + 4 {
        return Err(SchemaError::CorruptCatalog(
            "truncated materialized view definition".to_string(),
        ));
    }
    let version = bytes[4];
    if &bytes[..4] != MV_DEF_MAGIC
        || (version != MV_DEF_VERSION && version != MV_DEF_VERSION_LEGACY)
    {
        return Err(SchemaError::CorruptCatalog(
            "invalid materialized view definition magic or version".to_string(),
        ));
    }
    let body_end = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_end..].try_into().unwrap());
    if crc32c(&bytes[..body_end]) != stored_crc {
        return Err(SchemaError::CorruptCatalog(
            "materialized view definition CRC32C mismatch".to_string(),
        ));
    }
    let mut pos = 5usize;
    let schema_len_end = pos
        .checked_add(4)
        .filter(|end| *end <= body_end)
        .ok_or_else(|| {
            SchemaError::CorruptCatalog("truncated materialized view schema length".to_string())
        })?;
    let schema_len = u32::from_le_bytes(bytes[pos..schema_len_end].try_into().unwrap()) as usize;
    pos = schema_len_end;
    let schema_end = pos.checked_add(schema_len).filter(|end| *end <= body_end).ok_or_else(|| {
        SchemaError::CorruptCatalog("truncated materialized view schema".to_string())
    })?;
    let schema = TableSchema::decode(&bytes[pos..schema_end])?;
    pos = schema_end;
    let query_sql = read_mv_str(
        &bytes[..body_end],
        &mut pos,
        "materialized view query",
    )?
    .to_string();
    let mut filters = Vec::new();
    if version == MV_DEF_VERSION {
        let count_end = pos.checked_add(4).filter(|end| *end <= body_end).ok_or_else(|| {
            SchemaError::CorruptCatalog("truncated materialized view filter count".to_string())
        })?;
        let count = u32::from_le_bytes(bytes[pos..count_end].try_into().unwrap()) as usize;
        pos = count_end;
        for _ in 0..count {
            let len_end = pos.checked_add(4).filter(|end| *end <= body_end).ok_or_else(|| {
                SchemaError::CorruptCatalog("truncated materialized view filter length".to_string())
            })?;
            let len = u32::from_le_bytes(bytes[pos..len_end].try_into().unwrap()) as usize;
            pos = len_end;
            let end = pos.checked_add(len).filter(|end| *end <= body_end).ok_or_else(|| {
                SchemaError::CorruptCatalog("truncated materialized view filter".to_string())
            })?;
            let row = crate::codec::decode_row(&bytes[pos..end])?;
            pos = end;
            if row.len() != 3 {
                return Err(SchemaError::CorruptCatalog(
                    "invalid materialized view filter row width".to_string(),
                ));
            }
            let (Value::Text(table), Value::Text(column), value) =
                (&row[0], &row[1], &row[2])
            else {
                return Err(SchemaError::CorruptCatalog(
                    "invalid materialized view filter encoding".to_string(),
                ));
            };
            filters.push(RowFilter {
                table: table.clone(),
                column: column.clone(),
                value: value.clone(),
            });
        }
    }
    if pos != body_end {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in materialized view definition".to_string(),
        ));
    }
    let columns = schema
        .columns
        .into_iter()
        .map(|col| (col.name, col.col_type))
        .collect();
    Ok(MaterializedViewDef {
        name: schema.name,
        query_sql,
        columns,
        filters,
    })
}

fn fingerprint_with_mvs(schemas: &[TableSchema], mvs: &[MaterializedViewDef]) -> u64 {
    let mut hash = schema_fingerprint(schemas);
    let mut ordered: Vec<&MaterializedViewDef> = mvs.iter().collect();
    ordered.sort_by(|a, b| a.name.cmp(&b.name));
    for pair in ordered.windows(2) {
        assert!(
            pair[0].name != pair[1].name,
            "catalog cannot contain duplicate materialized view names"
        );
    }
    for def in ordered {
        let encoded = encode_materialized_view_def(def);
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

fn push_len_str(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn read_len_str<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a str, SchemaError> {
    let len_end = pos
        .checked_add(4)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| SchemaError::CorruptCatalog("truncated trigger definition".to_string()))?;
    let len = u32::from_le_bytes(bytes[*pos..len_end].try_into().unwrap()) as usize;
    *pos = len_end;
    let end = pos
        .checked_add(len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| SchemaError::CorruptCatalog("truncated trigger definition".to_string()))?;
    let s = std::str::from_utf8(&bytes[*pos..end])
        .map_err(|_| SchemaError::CorruptCatalog("invalid UTF-8 in trigger definition".to_string()))?;
    *pos = end;
    Ok(s)
}

fn encode_trigger_def(def: &TriggerDef) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"AXTR");
    out.push(1);
    push_len_str(&mut out, &def.name);
    push_len_str(&mut out, &def.table);
    out.push(match def.event {
        TriggerEvent::Insert => 1,
        TriggerEvent::Update => 2,
        TriggerEvent::Delete => 3,
    });
    push_len_str(&mut out, &def.body);
    out
}

fn decode_trigger_def(bytes: &[u8]) -> Result<TriggerDef, SchemaError> {
    if bytes.len() < 5 || &bytes[..4] != b"AXTR" || bytes[4] != 1 {
        return Err(SchemaError::CorruptCatalog(
            "invalid trigger definition header".to_string(),
        ));
    }
    let mut pos = 5;
    let name = read_len_str(bytes, &mut pos)?.to_string();
    let table = read_len_str(bytes, &mut pos)?.to_string();
    if pos >= bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "truncated trigger event".to_string(),
        ));
    }
    let event = match bytes[pos] {
        1 => TriggerEvent::Insert,
        2 => TriggerEvent::Update,
        3 => TriggerEvent::Delete,
        tag => {
            return Err(SchemaError::CorruptCatalog(format!(
                "unknown trigger event tag {tag}"
            )))
        }
    };
    pos += 1;
    let body = read_len_str(bytes, &mut pos)?.to_string();
    if pos != bytes.len() {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in trigger definition".to_string(),
        ));
    }
    Ok(TriggerDef {
        name,
        table,
        event,
        body,
    })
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

fn decode_row_for_schema_projected(
    schema: &TableSchema,
    bytes: &[u8],
    selected: &[usize],
) -> Result<Vec<Value>, SchemaError> {
    let mut values = Vec::new();
    decode_row_for_schema_projected_into(schema, bytes, selected, &mut values)?;
    Ok(values)
}

fn check_schema_row_column_count(
    schema: &TableSchema,
    bytes: &[u8],
) -> Result<(), SchemaError> {
    if bytes.len() >= 4 {
        let count = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if count > schema.columns.len() {
            return Err(SchemaError::CorruptCatalog(format!(
                "row has {} columns but table \"{}\" has {}",
                count,
                schema.name,
                schema.columns.len()
            )));
        }
    }
    Ok(())
}

fn decode_row_for_schema_projected_into(
    schema: &TableSchema,
    bytes: &[u8],
    selected: &[usize],
    values: &mut Vec<Value>,
) -> Result<(), SchemaError> {
    check_schema_row_column_count(schema, bytes)?;
    decode_row_projected_into(bytes, selected, schema.columns.len(), values)
}

fn decode_row_for_schema_projected_into_reuse(
    schema: &TableSchema,
    bytes: &[u8],
    selected: &[usize],
    values: &mut Vec<Value>,
) -> Result<(), SchemaError> {
    check_schema_row_column_count(schema, bytes)?;
    decode_row_projected_into_reuse(bytes, selected, schema.columns.len(), values)
}

fn decode_row_for_schema_selected(
    schema: &TableSchema,
    bytes: &[u8],
    selected: Option<&[usize]>,
) -> Result<Vec<Value>, SchemaError> {
    match selected {
        Some(selected) => decode_row_for_schema_projected(schema, bytes, selected),
        None => decode_row_for_schema(schema, bytes),
    }
}

/// Effective collation for one key position of an index.
pub(crate) fn effective_index_collation(
    schema: &TableSchema,
    idx: &IndexDef,
    pos: usize,
) -> TextCollation {
    let col_idx = if pos == 0 {
        idx.column_idx
    } else {
        idx.extra_column_indices[pos - 1]
    };
    if pos == 0 && idx.jsonb_path.is_some() {
        return TextCollation::Binary;
    }
    if pos == 0 && idx.expr_func.is_some() {
        return idx.collation.unwrap_or(TextCollation::Binary);
    }
    if pos == 0 {
        return idx
            .collation
            .unwrap_or(schema.columns[col_idx].collation);
    }
    schema.columns[col_idx].collation
}

pub(crate) fn effective_index_collations(
    schema: &TableSchema,
    idx: &IndexDef,
) -> Vec<TextCollation> {
    (0..idx.column_count())
        .map(|pos| effective_index_collation(schema, idx, pos))
        .collect()
}

fn encode_pk_value(schema: &TableSchema, value: &Value) -> Vec<u8> {
    encode_key_value_collated(value, schema.columns[schema.pk_idx].collation)
}

fn append_pk_row_into(out: &mut Vec<u8>, schema: &TableSchema, row: &[Value]) {
    encode_key_value_collated_into(
        out,
        &row[schema.pk_idx],
        schema.columns[schema.pk_idx].collation,
    );
    if let Some(valid_time) = &schema.valid_time {
        if let Some(col_idx) = schema.column_index(&valid_time.from_column) {
            if let Some(value) = row.get(col_idx) {
                encode_key_value_collated_into(
                    out,
                    value,
                    schema.columns[col_idx].collation,
                );
            }
        }
    }
}

pub(crate) fn encode_pk_row(schema: &TableSchema, row: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    append_pk_row_into(&mut out, schema, row);
    out
}

/// Values this index stores for `row`, or `None` when a JSONB path index has no
/// value at its path (such rows are not indexed).
fn index_row_values(idx: &IndexDef, row: &[Value]) -> Option<Vec<Value>> {
    let mut values = Vec::with_capacity(idx.column_count());
    if idx.zone_map {
        return None;
    }
    for (pos, col_idx) in idx.all_column_indices().enumerate() {
        if pos == 0 {
            if let Some(func) = &idx.expr_func {
                let value = &row[col_idx];
                let Value::Text(text) = value else {
                    return None;
                };
                values.push(Value::Text(match func.as_str() {
                    "lower" => text.to_lowercase(),
                    "upper" => text.to_uppercase(),
                    _ => return None,
                }));
                continue;
            }
            if let Some(path) = &idx.jsonb_path {
                let Value::Jsonb(doc) = &row[col_idx] else {
                    return None;
                };
                let found = doc.get_path(path)?;
                values.push(Value::Jsonb(found.clone()));
                continue;
            }
        }
        values.push(row[col_idx].clone());
    }
    Some(values)
}

/// Multikey index: a single-column index on an Array column produces one key set
/// per distinct non-null element. Other indexes produce one key set per row.
fn index_row_value_sets(
    schema: &TableSchema,
    idx: &IndexDef,
    row: &[Value],
) -> Option<Vec<Vec<Value>>> {
    if idx.jsonb_path.is_none() && idx.extra_column_indices.is_empty() {
        if let Value::Array(items) = &row[idx.column_idx] {
            let collation = effective_index_collation(schema, idx, 0);
            let mut seen = BTreeSet::new();
            let mut sets = Vec::new();
            for item in items {
                if item.is_null() {
                    continue;
                }
                if seen.insert(encode_key_value_collated(item, collation)) {
                    sets.push(vec![item.clone()]);
                }
            }
            return if sets.is_empty() { None } else { Some(sets) };
        }
    }
    index_row_values(idx, row).map(|values| vec![values])
}

fn non_unique_keys_for_row(
    schema: &TableSchema,
    idx: &IndexDef,
    row: &[Value],
    encoded_pk: &[u8],
) -> Vec<Vec<u8>> {
    let Some(sets) = index_row_value_sets(schema, idx, row) else {
        return Vec::new();
    };
    let collations = effective_index_collations(schema, idx);
    let mut keys = Vec::with_capacity(sets.len());
    for values in sets {
        let mut out = Vec::with_capacity(8 + values.len() * 16 + encoded_pk.len());
        out.push(b'i');
        out.extend_from_slice(&schema.id.to_be_bytes());
        out.extend_from_slice(&idx.id.to_be_bytes());
        out.push(0x00);
        for (pos, value) in values.iter().enumerate() {
            encode_key_value_collated_into(
                &mut out,
                value,
                collations.get(pos).copied().unwrap_or(TextCollation::Binary),
            );
        }
        out.extend_from_slice(encoded_pk);
        keys.push(out);
    }
    keys
}


fn append_unique_key_values_into(
    out: &mut Vec<u8>,
    schema: &TableSchema,
    idx: &IndexDef,
    row: &[Value],
) -> bool {
    let Some(values) = index_row_values(idx, row) else {
        return false;
    };
    if values.iter().any(|value| value.is_null()) {
        return false;
    }
    let collations = effective_index_collations(schema, idx);
    out.clear();
    out.push(b'u');
    out.extend_from_slice(&schema.id.to_be_bytes());
    out.extend_from_slice(&idx.id.to_be_bytes());
    out.push(0x00);
    for (pos, value) in values.iter().enumerate() {
        encode_key_value_collated_into(
            out,
            value,
            collations.get(pos).copied().unwrap_or(TextCollation::Binary),
        );
    }
    true
}

fn unique_key_value_for_row(
    schema: &TableSchema,
    idx: &IndexDef,
    row: &[Value],
) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(8 + idx.column_count() * 16);
    if !append_unique_key_values_into(&mut out, schema, idx, row) {
        return None;
    }
    Some(out)
}

fn unique_key_for_row(schema: &TableSchema, idx: &IndexDef, row: &[Value]) -> Option<Vec<u8>> {
    let mut out = unique_key_value_for_row(schema, idx, row)?;
    if schema.valid_time.is_some() {
        append_pk_row_into(&mut out, schema, row);
    }
    Some(out)
}

/// Builds the unique-index key for `row` using `out` as scratch storage.
/// Returns false when the row has no indexable value or contains a NULL key.
fn unique_key_for_row_into(
    out: &mut Vec<u8>,
    schema: &TableSchema,
    idx: &IndexDef,
    row: &[Value],
) -> bool {
    if !append_unique_key_values_into(out, schema, idx, row) {
        return false;
    }
    if schema.valid_time.is_some() {
        append_pk_row_into(out, schema, row);
    }
    true
}

fn fk_tuples_equal(
    parent: &TableSchema,
    parent_indices: &[usize],
    child_values: &[Value],
    parent_values: &[Value],
) -> bool {
    child_values.len() == parent_values.len()
        && child_values
            .iter()
            .zip(parent_values)
            .zip(parent_indices)
            .all(|((child, parent_value), &parent_idx)| {
                let collation = parent.columns[parent_idx].collation;
                cmp_values_collated(child, parent_value, collation) == std::cmp::Ordering::Equal
            })
}


fn pk_hash(bytes: &[u8]) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash ^ (hash >> 32)) as usize
}

/// Returns true when `arena[start..start + len]` is already present in the
/// open-addressed batch PK set; otherwise inserts its arena slice.
fn pk_set_contains_or_insert(
    slots: &mut [(usize, usize)],
    arena: &[u8],
    start: usize,
    len: usize,
) -> bool {
    let key = &arena[start..start + len];
    let mask = slots.len() - 1;
    let mut idx = pk_hash(key) & mask;
    loop {
        let (slot_start, slot_len) = slots[idx];
        if slot_start == usize::MAX {
            slots[idx] = (start, len);
            return false;
        }
        if slot_len == len && &arena[slot_start..slot_start + slot_len] == key {
            return true;
        }
        idx = (idx + 1) & mask;
    }
}

fn resolve_fk_columns(
    schema: &TableSchema,
    names: impl Iterator<Item = impl AsRef<str>>,
    corrupt: bool,
) -> Result<Vec<usize>, SchemaError> {
    let mut indices = Vec::new();
    for name in names {
        let name = name.as_ref();
        let Some(idx) = schema.column_index(name) else {
            return Err(if corrupt {
                SchemaError::CorruptCatalog(format!(
                    "missing column \"{name}\" on table \"{}\"",
                    schema.name
                ))
            } else {
                SchemaError::ColumnNotFound(name.to_string())
            });
        };
        indices.push(idx);
    }
    Ok(indices)
}

fn tuples_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| cmp_value(x, y) == std::cmp::Ordering::Equal)
}

fn validate_valid_time_def(
    table: &str,
    columns: &[ColumnDef],
    valid_time: &ValidTimeDef,
) -> Result<(), SchemaError> {
    if valid_time.from_column == valid_time.to_column {
        return Err(SchemaError::ParseError(format!(
            "VALID TIME on table \"{table}\" requires two distinct columns"
        )));
    }
    let from_idx = columns
        .iter()
        .position(|c| c.name == valid_time.from_column)
        .ok_or_else(|| SchemaError::ColumnNotFound(valid_time.from_column.clone()))?;
    let to_idx = columns
        .iter()
        .position(|c| c.name == valid_time.to_column)
        .ok_or_else(|| SchemaError::ColumnNotFound(valid_time.to_column.clone()))?;
    let from = &columns[from_idx];
    let to = &columns[to_idx];
    if !matches!(from.col_type, ColumnType::Date | ColumnType::Timestamp)
        || !matches!(to.col_type, ColumnType::Date | ColumnType::Timestamp)
    {
        return Err(SchemaError::ParseError(format!(
            "VALID TIME columns on table \"{table}\" must be DATE or TIMESTAMP"
        )));
    }
    if from.col_type != to.col_type {
        return Err(SchemaError::ParseError(format!(
            "VALID TIME columns on table \"{table}\" must have the same type"
        )));
    }
    if from.generated.is_some() || to.generated.is_some() {
        return Err(SchemaError::ParseError(format!(
            "VALID TIME columns on table \"{table}\" cannot be generated"
        )));
    }
    if from.nullable {
        return Err(SchemaError::ParseError(format!(
            "VALID TIME FROM column \"{}\" on table \"{table}\" must be NOT NULL",
            from.name
        )));
    }
    Ok(())
}

struct PendingChange {
    table: String,
    table_id: u32,
    row_key: Vec<u8>,
    new_row_key: Option<Vec<u8>>,
    op: ChangeOp,
    old_row: Option<Vec<Value>>,
    new_row: Option<Vec<Value>>,
    old_values: BTreeMap<String, Value>,
    new_values: BTreeMap<String, Value>,
}

fn pending_change(
    schema: &TableSchema,
    op: ChangeOp,
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
) -> PendingChange {
    let row_key = match op {
        ChangeOp::Insert => {
            let new = new_row.expect("insert change needs new row");
            encode_pk_row(schema, new)
        }
        ChangeOp::Update | ChangeOp::Delete => {
            let old = old_row.expect("update/delete change needs old row");
            encode_pk_row(schema, old)
        }
    };
    let new_row_key = match op {
        ChangeOp::Insert | ChangeOp::Delete => None,
        ChangeOp::Update => {
            let new = new_row.expect("update change needs new row");
            let new_pk = encode_pk_row(schema, new);
            if new_pk != row_key {
                Some(new_pk)
            } else {
                None
            }
        }
    };
    let mut old_values = BTreeMap::new();
    let mut new_values = BTreeMap::new();
    match op {
        ChangeOp::Insert => {
            if let Some(new) = new_row {
                for (schema_col, value) in schema.columns.iter().zip(new) {
                    new_values.insert(schema_col.name.clone(), value.clone());
                }
            }
        }
        ChangeOp::Delete => {
            if let Some(old) = old_row {
                for (schema_col, value) in schema.columns.iter().zip(old) {
                    old_values.insert(schema_col.name.clone(), value.clone());
                }
            }
        }
        ChangeOp::Update => {
            if let (Some(old), Some(new)) = (old_row, new_row) {
                for (idx, schema_col) in schema.columns.iter().enumerate() {
                    if cmp_value(&old[idx], &new[idx]) != std::cmp::Ordering::Equal {
                        old_values.insert(schema_col.name.clone(), old[idx].clone());
                        new_values.insert(schema_col.name.clone(), new[idx].clone());
                    }
                }
            }
        }
    }
    PendingChange {
        table: schema.name.clone(),
        table_id: schema.id,
        row_key,
        new_row_key,
        op,
        old_row: old_row.map(|r| r.to_vec()),
        new_row: new_row.map(|r| r.to_vec()),
        old_values,
        new_values,
    }
}

/// Row mutation kind captured in the append-only system-time history log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryOp {
    Insert,
    Update,
    Delete,
}

/// One append-only system-time history entry for a row at a monotonic sequence.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryRecord {
    pub seq: u64,
    pub op: HistoryOp,
    pub row: Vec<Value>,
}

fn decode_history_value(op_byte: u8, bytes: &[u8]) -> Result<(HistoryOp, Vec<Value>), SchemaError> {
    let op = match op_byte {
        1 => HistoryOp::Insert,
        2 => HistoryOp::Update,
        3 => HistoryOp::Delete,
        other => {
            return Err(SchemaError::CorruptCatalog(format!(
                "unknown history op tag {other}"
            )))
        }
    };
    Ok((op, decode_row(bytes)?))
}

fn decode_history_key(key: &[u8]) -> Result<(u64, &[u8]), SchemaError> {
    if key.len() < 13 {
        return Err(SchemaError::CorruptCatalog(
            "truncated history record key".to_string(),
        ));
    }
    let seq = u64::from_be_bytes(key[5..13].try_into().unwrap());
    Ok((seq, &key[13..]))
}

struct CachedTableSchema {
    name_bytes: Vec<u8>,
    raw: Vec<u8>,
    schema: Arc<TableSchema>,
    value_order: Arc<Vec<usize>>,
    value_names: Arc<Vec<u8>>,
    session: u64,
    epoch: u64,
}

impl CachedTableSchema {
    fn new(
        name_bytes: &[u8],
        bytes: &[u8],
        session: u64,
        epoch: u64,
    ) -> Result<Self, SchemaError> {
        let schema = Arc::new(TableSchema::decode(bytes)?);
        let mut value_order: Vec<usize> = (0..schema.columns.len()).collect();
        value_order.sort_by(|&a, &b| schema.columns[a].name.cmp(&schema.columns[b].name));
        let value_names = crate::cdc::encode_insert_value_names(&schema.columns, &value_order);
        Ok(Self {
            name_bytes: name_bytes.to_vec(),
            raw: bytes.to_vec(),
            schema,
            value_order: Arc::new(value_order),
            value_names: Arc::new(value_names),
            session,
            epoch,
        })
    }
}

struct TxnMetaCache {
    session: u64,
    epoch: u64,
    history_seq: u64,
    cdc_meta: CdcMeta,
    row_counts: BTreeMap<u32, u64>,
}

pub struct TableEngine<E: Environment> {
    pub(crate) store: LsmStore<E>,
    defer_flush: bool,
    pending_flush: bool,
    owned_env: Option<E>,
    pub(crate) trigger_depth: usize,
    pub(crate) active_row_filters: Vec<RowFilter>,
    pub(crate) optimizer_config: OptimizerConfig,
    pub(crate) current_session: u64,
    has_functions: bool,
    has_triggers: bool,
    has_foreign_keys: bool,
    schema_cache: std::cell::RefCell<Option<CachedTableSchema>>,
    txn_meta_cache: Option<TxnMetaCache>,
    pub(crate) sql_now_micros: i64,
    pub(crate) sql_seed_seq: u64,
    default_system_time: bool,
    key_locks: KeyLockTable,
    #[cfg(feature = "extensions")]
    pub(crate) extensions: crate::ext::ExtensionRegistry,
    pub(crate) sort_memory_limit_bytes: Option<usize>,
    pub(crate) ivm_incremental_updates: u64,
    pub(crate) spill_distinct_ops: std::sync::atomic::AtomicU64,
    pub(crate) spill_group_ops: std::sync::atomic::AtomicU64,
    pub(crate) spill_join_ops: std::sync::atomic::AtomicU64,
}

impl<E: Environment> TableEngine<E> {
    fn detect_optional_entries(&self) -> Result<(bool, bool), SchemaError> {
        let (fs, fe) = catalog_function_bounds();
        let has_functions = !self.store.scan(&fs, &fe)?.is_empty();
        let (ts, te) = catalog_trigger_bounds();
        let has_triggers = !self.store.scan(&ts, &te)?.is_empty();
        Ok((has_functions, has_triggers))
    }

    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SchemaError> {
        let sql_now_micros = i64::try_from(env.now().as_ticks() / 1000).unwrap_or(i64::MAX);
        let store = LsmStore::open(env, prefix)?;
        let mut engine = Self {
            store,
            defer_flush: false,
            pending_flush: false,
            owned_env: None,
            trigger_depth: 0,
            active_row_filters: Vec::new(),
            optimizer_config: OptimizerConfig::default(),
            current_session: 0,
            has_functions: false,
            has_triggers: false,
            has_foreign_keys: false,
            schema_cache: std::cell::RefCell::new(None),
            txn_meta_cache: None,
            sql_now_micros,
            sql_seed_seq: 0,
            default_system_time: false,
            key_locks: KeyLockTable::new(),
            #[cfg(feature = "extensions")]
            extensions: crate::ext::ExtensionRegistry::default(),
            sort_memory_limit_bytes: None,
            ivm_incremental_updates: 0,
            spill_distinct_ops: std::sync::atomic::AtomicU64::new(0),
            spill_group_ops: std::sync::atomic::AtomicU64::new(0),
            spill_join_ops: std::sync::atomic::AtomicU64::new(0),
        };
        engine.cleanup_stale_sort_spill()?;
        engine.has_foreign_keys = engine.validate_catalog()?;
        let (has_functions, has_triggers) = engine.detect_optional_entries()?;
        engine.has_functions = has_functions;
        engine.has_triggers = has_triggers;
        Ok(engine)
    }

    /// Removes temporary ORDER BY spill rows left behind by a crash or failed sort.
    fn cleanup_stale_sort_spill(&mut self) -> Result<(), SchemaError> {
        let (start, end) = (b"__sort:".to_vec(), b"__sort;".to_vec());
        let stale = self.store.scan(&start, &end)?;
        if stale.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        for (key, _) in stale {
            batch.delete(key);
        }
        self.store.apply_batch_owned(batch).map_err(SchemaError::Io)?;
        Ok(())
    }

    /// Opt-in, in-process virtual tables and custom index methods.
    #[cfg(feature = "extensions")]
    pub fn extensions(&self) -> &crate::ext::ExtensionRegistry {
        &self.extensions
    }

    /// Mutable extension registry for registering virtual tables/index methods.
    #[cfg(feature = "extensions")]
    pub fn extensions_mut(&mut self) -> &mut crate::ext::ExtensionRegistry {
        &mut self.extensions
    }

    /// Sets a byte budget for in-memory SQL ORDER BY before spilling through
    /// the storage engine. `None` keeps the legacy in-memory sort.
    pub fn set_sort_memory_limit(&mut self, bytes: Option<usize>) {
        self.sort_memory_limit_bytes = bytes.map(|b| b.max(1));
    }

    pub fn sort_memory_limit(&self) -> Option<usize> {
        self.sort_memory_limit_bytes
    }

    /// Number of materialized-view maintenance statements that used the
    /// compiled delta/z-set path instead of full query recomputation.
    pub fn ivm_incremental_updates(&self) -> u64 {
        self.ivm_incremental_updates
    }

    /// Count of bounded-memory spill executions for DISTINCT dedup / GROUP BY / hash join.
    pub fn spill_distinct_ops(&self) -> u64 {
        self.spill_distinct_ops
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn spill_group_ops(&self) -> u64 {
        self.spill_group_ops
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn spill_join_ops(&self) -> u64 {
        self.spill_join_ops
            .load(std::sync::atomic::Ordering::Relaxed)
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
        let sql_now_micros = i64::try_from(env.now().as_ticks() / 1000).unwrap_or(i64::MAX);
        let mut store = LsmStore::open(&mut env, prefix)?;
        store.set_auto_flush_threshold(Some(auto_flush_threshold_bytes.max(1)));
        let mut engine = Self {
            store,
            defer_flush: false,
            pending_flush: false,
            owned_env: Some(env),
            trigger_depth: 0,
            active_row_filters: Vec::new(),
            optimizer_config: OptimizerConfig::default(),
            current_session: 0,
            has_functions: false,
            has_triggers: false,
            has_foreign_keys: false,
            schema_cache: std::cell::RefCell::new(None),
            txn_meta_cache: None,
            sql_now_micros,
            sql_seed_seq: 0,
            default_system_time: false,
            key_locks: KeyLockTable::new(),
            #[cfg(feature = "extensions")]
            extensions: crate::ext::ExtensionRegistry::default(),
            sort_memory_limit_bytes: None,
            ivm_incremental_updates: 0,
            spill_distinct_ops: std::sync::atomic::AtomicU64::new(0),
            spill_group_ops: std::sync::atomic::AtomicU64::new(0),
            spill_join_ops: std::sync::atomic::AtomicU64::new(0),
        };
        engine.cleanup_stale_sort_spill()?;
        engine.has_foreign_keys = engine.validate_catalog()?;
        let (has_functions, has_triggers) = engine.detect_optional_entries()?;
        engine.has_functions = has_functions;
        engine.has_triggers = has_triggers;
        Ok(engine)
    }

    /// Opens an owned-environment engine with an explicit deterministic `LsmConfig`
    /// (compaction strategy, sync policy, manifest backup, checksum verification).
    pub fn open_owned_with_lsm_config(
        mut env: E,
        prefix: &str,
        config: LsmConfig,
    ) -> Result<Self, SchemaError> {
        let threshold = LsmStore::<E>::default_auto_flush_threshold();
        let sql_now_micros = i64::try_from(env.now().as_ticks() / 1000).unwrap_or(i64::MAX);
        let mut store = LsmStore::open_with_config(&mut env, prefix, config)?;
        store.set_auto_flush_threshold(Some(threshold.max(1)));
        let mut engine = Self {
            store,
            defer_flush: false,
            pending_flush: false,
            owned_env: Some(env),
            trigger_depth: 0,
            active_row_filters: Vec::new(),
            optimizer_config: OptimizerConfig::default(),
            current_session: 0,
            has_functions: false,
            has_triggers: false,
            has_foreign_keys: false,
            schema_cache: std::cell::RefCell::new(None),
            txn_meta_cache: None,
            sql_now_micros,
            sql_seed_seq: 0,
            default_system_time: false,
            key_locks: KeyLockTable::new(),
            #[cfg(feature = "extensions")]
            extensions: crate::ext::ExtensionRegistry::default(),
            sort_memory_limit_bytes: None,
            ivm_incremental_updates: 0,
            spill_distinct_ops: std::sync::atomic::AtomicU64::new(0),
            spill_group_ops: std::sync::atomic::AtomicU64::new(0),
            spill_join_ops: std::sync::atomic::AtomicU64::new(0),
        };
        engine.cleanup_stale_sort_spill()?;
        engine.has_foreign_keys = engine.validate_catalog()?;
        let (has_functions, has_triggers) = engine.detect_optional_entries()?;
        engine.has_functions = has_functions;
        engine.has_triggers = has_triggers;
        Ok(engine)
    }

    pub fn into_env(mut self) -> Option<E> {
        self.owned_env.take()
    }

    /// Temporarily removes and returns the owned `Environment` (e.g. for online backup I/O
    /// while holding the engine lock). Restore with [`Self::restore_owned_env`].
    pub fn take_owned_env(&mut self) -> Option<E> {
        self.owned_env.take()
    }

    /// Restores an environment removed by [`Self::take_owned_env`].
    pub fn restore_owned_env(&mut self, env: E) {
        self.owned_env = Some(env);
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

    /// Atomically replaces the committed engine state with a verified HA snapshot
    /// at `snapshot_lsn` using the owned environment, refreshing schema/trigger caches.
    pub fn install_snapshot_owned(
        &mut self,
        snapshot_lsn: u64,
        bytes: &[u8],
    ) -> Result<(), SchemaError> {
        let Some(env) = self.owned_env.as_mut() else {
            return Err(SchemaError::ParseError(
                "TableEngine does not own an Environment".to_string(),
            ));
        };
        self.store.install_snapshot_bytes(env, snapshot_lsn, bytes)?;
        self.has_foreign_keys = self.validate_catalog()?;
        let (has_functions, has_triggers) = self.detect_optional_entries()?;
        self.has_functions = has_functions;
        self.has_triggers = has_triggers;
        self.schema_cache.replace(None);
        self.txn_meta_cache = None;
        Ok(())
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

    fn all_materialized_view_defs(&self) -> Result<Vec<MaterializedViewDef>, SchemaError> {
        let (start, end) = catalog_mv_bounds();
        let prefix = b"__cat:mv:";
        let pairs = self.store.scan(&start, &end)?;
        let mut defs = Vec::with_capacity(pairs.len());
        for (key, raw) in pairs {
            let name_bytes = key.get(prefix.len()..).ok_or_else(|| {
                SchemaError::CorruptCatalog("invalid materialized view catalog key".to_string())
            })?;
            let name = std::str::from_utf8(name_bytes).map_err(|_| {
                SchemaError::CorruptCatalog("invalid materialized view name UTF-8".to_string())
            })?;
            let def = decode_materialized_view_def(&raw)?;
            if def.name != name {
                return Err(SchemaError::CorruptCatalog(format!(
                    "materialized view catalog key/name mismatch: key \"{name}\" contains \"{}\"",
                    def.name
                )));
            }
            defs.push(def);
        }
        Ok(defs)
    }

    fn stored_catalog_info(&self) -> Result<Option<CatalogInfo>, SchemaError> {
        match self.store.get(&catalog_meta_key())? {
            Some(bytes) => Ok(Some(decode_catalog_info(&bytes)?)),
            None => Ok(None),
        }
    }

    fn validate_catalog(&self) -> Result<bool, SchemaError> {
        let schemas = self.all_schemas()?;
        let mvs = self.all_materialized_view_defs()?;
        match self.stored_catalog_info()? {
            Some(info) => {
                let current = fingerprint_with_mvs(&schemas, &mvs);
                let legacy_match = mvs.is_empty()
                    && info.fingerprint != current
                    && ((1..=12u8)
                        .any(|v| info.fingerprint == schema_fingerprint_version(&schemas, v))
                        || [
                            crate::types::LegacyV5Layout::Composite,
                            crate::types::LegacyV5Layout::Generated,
                            crate::types::LegacyV5Layout::OnUpdate,
                        ]
                        .into_iter()
                        .any(|layout| {
                            info.fingerprint == schema_fingerprint_v5_layout(&schemas, layout)
                        }));
                if info.fingerprint != current && !legacy_match {
                    return Err(SchemaError::CorruptCatalog(
                        "catalog schema fingerprint mismatch".to_string(),
                    ));
                }
            }
            None if !schemas.is_empty() || !mvs.is_empty() => {
                return Err(SchemaError::CorruptCatalog(
                    "missing catalog metadata".to_string(),
                ));
            }
            None => {}
        }
        Ok(schemas.iter().any(|schema| !schema.foreign_keys.is_empty()))
    }

    /// Returns the current catalog format version, schema version, and schema fingerprint.
    pub fn catalog_info(&self) -> Result<CatalogInfo, SchemaError> {
        match self.stored_catalog_info()? {
            Some(info) => Ok(info),
            None => {
                let schemas = self.all_schemas()?;
                let mvs = self.all_materialized_view_defs()?;
                Ok(CatalogInfo {
                    format_version: CATALOG_FORMAT_VERSION,
                    schema_version: 0,
                    fingerprint: fingerprint_with_mvs(&schemas, &mvs),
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
        let mvs = self.all_materialized_view_defs()?;
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("schema version overflow".to_string()))?;
        assert_eq!(schema_version, previous + 1);
        assert!(schema_version >= 1);
        Ok(CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: fingerprint_with_mvs(&schemas, &mvs),
        })
    }

    fn finish_write(&mut self) -> Result<(), SchemaError> {
        if self.store.transaction_active() {
            return Ok(());
        }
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

    /// Runs `f` with `session` selected as the active transaction context.
    pub fn run_in_session<R>(
        &mut self,
        session: u64,
        f: impl FnOnce(&mut Self) -> R,
    ) -> R {
        let previous_session = self.current_session;
        self.current_session = session;
        let previous_store_session = self.store.set_active_session(session);
        let result = f(self);
        self.store.set_active_session(previous_store_session);
        self.current_session = previous_session;
        result
    }

    /// Parses and executes SQL in an explicit session context.
    pub fn execute_sql_for_session(
        &mut self,
        session: u64,
        sql: &str,
        row_filters: &[RowFilter],
    ) -> Result<Vec<crate::sql::QueryResult>, SchemaError> {
        self.run_in_session(session, |engine| {
            engine.execute_sql_with_row_filters(sql, row_filters)
        })
    }

    pub fn any_transaction_active(&self) -> bool {
        self.store.any_transaction_active()
    }

    pub fn transaction_isolation(&self) -> IsolationLevel {
        self.store.transaction_isolation_for(self.current_session)
    }

    pub fn transaction_isolation_for(&self, session: u64) -> IsolationLevel {
        self.store.transaction_isolation_for(session)
    }

    /// Starts an explicit transaction at READ COMMITTED; writes are buffered until
    /// commit or rollback.
    pub fn begin_transaction(&mut self) -> Result<(), SchemaError> {
        self.begin_transaction_with_isolation(IsolationLevel::ReadCommitted)
    }

    /// Starts an explicit transaction with an isolation level. An already-active
    /// transaction is left unchanged (PostgreSQL `BEGIN` warning semantics).
    pub fn begin_transaction_with_isolation(
        &mut self,
        isolation: IsolationLevel,
    ) -> Result<(), SchemaError> {
        let session = self.current_session;
        if self.store.transaction_active_for(session) {
            return Ok(());
        }
        self.store.begin_transaction_for(session, isolation)?;
        Ok(())
    }

    /// Changes the isolation level before any query or write in the transaction.
    pub fn set_transaction_isolation(
        &mut self,
        isolation: IsolationLevel,
    ) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Err(SchemaError::NoActiveTransaction(
                "SET TRANSACTION can only be used in a transaction block".to_string(),
            ));
        }
        if self.store.transaction_started_for(session)
            || !self.store.set_transaction_isolation_for(session, isolation)
        {
            return Err(SchemaError::InvalidTransactionState(
                "SET TRANSACTION ISOLATION LEVEL must be called before any query or write"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn rebase_transaction_overlay(
        &self,
        session: u64,
        overlay: &mut TransactionOverlay,
    ) -> Result<(), SchemaError> {
        let history_key: &[u8] = b"__cat:hseq";
        let cdc_meta: &[u8] = b"__cat:cdc:meta";
        let mut history_rebase: Option<(u64, u64)> = None;
        if let Some(Some(bytes)) = overlay.get(history_key) {
            if bytes.len() != 8 {
                return Err(SchemaError::CorruptCatalog(
                    "invalid history sequence value".to_string(),
                ));
            }
            let local_seq = u64::from_be_bytes(bytes.as_slice().try_into().unwrap());
            let base_seq = match self.store.transaction_first_base_for(session, history_key) {
                Some(Some(bytes)) if bytes.len() == 8 => {
                    u64::from_be_bytes(bytes.as_slice().try_into().unwrap())
                }
                Some(None) => 0,
                Some(Some(_)) => {
                    return Err(SchemaError::CorruptCatalog(
                        "invalid history sequence value".to_string(),
                    ))
                }
                None => 0,
            };
            let committed_seq = match self.store.get_committed(history_key)? {
                Some(bytes) if bytes.len() == 8 => {
                    u64::from_be_bytes(bytes.as_slice().try_into().unwrap())
                }
                Some(_) => {
                    return Err(SchemaError::CorruptCatalog(
                        "invalid history sequence value".to_string(),
                    ))
                }
                None => 0,
            };
            let delta = committed_seq.checked_sub(base_seq).ok_or_else(|| {
                SchemaError::CorruptCatalog("history sequence regression".to_string())
            })?;
            let new_local = local_seq.checked_add(delta).ok_or_else(|| {
                SchemaError::CorruptCatalog("history sequence overflow".to_string())
            })?;
            history_rebase = Some((delta, new_local));
        }

        let mut cdc_rebase: Option<(u64, u64, CdcMeta, CdcMeta)> = None;
        if let Some(Some(bytes)) = overlay.get(cdc_meta) {
            let local_meta = decode_cdc_meta(bytes)?;
            let base_meta = match self.store.transaction_first_base_for(session, cdc_meta) {
                Some(Some(bytes)) => decode_cdc_meta(&bytes)?,
                Some(None) => CdcMeta::default(),
                None => CdcMeta::default(),
            };
            let committed_meta = match self.store.get_committed(cdc_meta)? {
                Some(bytes) => decode_cdc_meta(&bytes)?,
                None => CdcMeta::default(),
            };
            let delta = committed_meta
                .next_seq
                .checked_sub(base_meta.next_seq)
                .ok_or_else(|| {
                    SchemaError::CorruptCatalog("CDC sequence regression".to_string())
                })?;
            let mut new_meta = local_meta;
            new_meta.next_seq = local_meta.next_seq.checked_add(delta).ok_or_else(|| {
                SchemaError::CorruptCatalog("CDC sequence overflow".to_string())
            })?;
            let shift_pruned = local_meta.pruned_through > base_meta.pruned_through
                && local_meta.pruned_through > base_meta.head_seq();
            let shifted_pruned = if shift_pruned {
                local_meta
                    .pruned_through
                    .checked_add(delta)
                    .ok_or_else(|| {
                        SchemaError::CorruptCatalog("CDC sequence overflow".to_string())
                    })?
            } else {
                local_meta.pruned_through
            };
            new_meta.pruned_through = shifted_pruned
                .max(committed_meta.pruned_through)
                .min(new_meta.next_seq.saturating_sub(1));
            cdc_rebase = Some((base_meta.next_seq, delta, local_meta, new_meta));
        }

        // Concurrent commits only change a table's row count when its stats key
        // changed; otherwise the transaction-local stat is already complete.
        let mut row_counts: BTreeMap<u32, Option<u64>> = BTreeMap::new();
        for key in overlay.keys() {
            let Some(table_id) = table_stats_key_id(key) else {
                continue;
            };
            if row_counts.contains_key(&table_id) {
                continue;
            }
            let unchanged = matches!(
                (
                    self.store.transaction_first_base_for(session, key),
                    overlay.get(key),
                ),
                (Some(base), Some(Some(local)))
                    if base.as_deref() == self.store.get_committed(key)?.as_deref()
                        && local.len() == 8
            );
            if unchanged {
                row_counts.insert(table_id, None);
                continue;
            }
            let (start, end) = row_scan_bounds(table_id);
            let mut rows: BTreeSet<Vec<u8>> = self
                .store
                .scan_committed(&start, &end)?
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            let table_id_bytes = table_id.to_be_bytes();
            for (overlay_key, value) in overlay.iter() {
                if overlay_key.len() >= 6
                    && overlay_key[0] == b'r'
                    && overlay_key[1..5] == table_id_bytes
                    && overlay_key[5] == 0
                {
                    match value {
                        Some(_) => {
                            rows.insert(overlay_key.to_vec());
                        }
                        None => {
                            rows.remove(overlay_key);
                        }
                    }
                }
            }
            row_counts.insert(table_id, Some(rows.len() as u64));
        }

        let history_delta = history_rebase.map_or(0, |(delta, _)| delta);
        let cdc_delta = cdc_rebase.as_ref().map_or(0, |(_, delta, _, _)| *delta);
        let needs_key_rewrite = history_delta != 0 || cdc_delta != 0;
        if !needs_key_rewrite {
            if let Some((_, _, local_meta, new_meta)) = cdc_rebase {
                if new_meta != local_meta {
                    overlay.insert(cdc_meta.to_vec(), Some(encode_cdc_meta(&new_meta)));
                }
            }
            if !row_counts.is_empty() {
                let updates: Vec<(Vec<u8>, Vec<u8>)> = overlay
                    .keys()
                    .filter_map(|key| {
                        let table_id = table_stats_key_id(key)?;
                        match row_counts.get(&table_id) {
                            Some(Some(count)) => {
                                Some((key.to_vec(), count.to_le_bytes().to_vec()))
                            }
                            _ => None,
                        }
                    })
                    .collect();
                for (key, value) in updates {
                    overlay.insert(key, Some(value));
                }
            }
            return Ok(());
        }

        let cdc_prefix = b"__cdc:log:";
        let mut out = TransactionOverlay::new();
        for (key, value) in overlay.iter() {
            if key == history_key {
                let (_, new_local) = history_rebase.ok_or_else(|| {
                    SchemaError::CorruptCatalog(
                        "history sequence changed without base value".to_string(),
                    )
                })?;
                out.insert(key.to_vec(), Some(new_local.to_be_bytes().to_vec()));
            } else if key == cdc_meta {
                let (_, _, _, new_meta) = cdc_rebase.as_ref().ok_or_else(|| {
                    SchemaError::CorruptCatalog(
                        "CDC metadata changed without base value".to_string(),
                    )
                })?;
                out.insert(key.to_vec(), Some(encode_cdc_meta(new_meta)));
            } else if let Some(table_id) = table_stats_key_id(key) {
                match row_counts.get(&table_id).copied().flatten() {
                    Some(count) => {
                        out.insert(key.to_vec(), Some(count.to_le_bytes().to_vec()));
                    }
                    None => {
                        out.insert(key.to_vec(), value.clone());
                    }
                }
            } else if let Some((delta, _)) = history_rebase {
                if key.first() == Some(&b'h') && key.len() >= 13 {
                    let old_seq = u64::from_be_bytes(key[5..13].try_into().unwrap());
                    let new_seq = old_seq.checked_add(delta).ok_or_else(|| {
                        SchemaError::CorruptCatalog("history sequence overflow".to_string())
                    })?;
                    let mut new_key = Vec::with_capacity(key.len());
                    new_key.extend_from_slice(&key[..5]);
                    new_key.extend_from_slice(&new_seq.to_be_bytes());
                    new_key.extend_from_slice(&key[13..]);
                    out.insert(new_key, value.clone());
                    continue;
                }
                if key.first() == Some(&b'v') && key.len() >= 13 {
                    let old_seq = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
                    let new_seq = old_seq.checked_add(delta).ok_or_else(|| {
                        SchemaError::CorruptCatalog("history sequence overflow".to_string())
                    })?;
                    let mut new_key = key.to_vec();
                    new_key[key.len() - 8..].copy_from_slice(&new_seq.to_be_bytes());
                    out.insert(new_key, value.clone());
                    continue;
                }
                if key.len() == 20 && key.starts_with(b"__cat:htime:") {
                    let old_seq = u64::from_be_bytes(key[12..20].try_into().unwrap());
                    let new_seq = old_seq.checked_add(delta).ok_or_else(|| {
                        SchemaError::CorruptCatalog("history sequence overflow".to_string())
                    })?;
                    let mut new_key = key[..12].to_vec();
                    new_key.extend_from_slice(&new_seq.to_be_bytes());
                    out.insert(new_key.to_vec(), value.clone());
                    continue;
                }
                if let Some((first_seq, cdc_delta, _, _)) = &cdc_rebase {
                    if *cdc_delta != 0 && key.len() == 18 && key.starts_with(cdc_prefix) {
                        let old_seq = u64::from_be_bytes(key[10..18].try_into().unwrap());
                        if old_seq >= *first_seq {
                            let new_seq = old_seq.checked_add(*cdc_delta).ok_or_else(|| {
                                SchemaError::CorruptCatalog(
                                    "CDC sequence overflow".to_string(),
                                )
                            })?;
                            let new_value = match value {
                                Some(bytes) => {
                                    let mut event = decode_change_event(bytes)?;
                                    event.seq = new_seq;
                                    Some(encode_change_event(&event))
                                }
                                None => None,
                            };
                            out.insert(cdc_log_key(new_seq), new_value);
                            continue;
                        }
                    }
                }
                out.insert(key.to_vec(), value.clone());
            } else if let Some((first_seq, cdc_delta, _, _)) = &cdc_rebase {
                if *cdc_delta != 0 && key.len() == 18 && key.starts_with(cdc_prefix) {
                    let old_seq = u64::from_be_bytes(key[10..18].try_into().unwrap());
                    if old_seq >= *first_seq {
                        let new_seq = old_seq.checked_add(*cdc_delta).ok_or_else(|| {
                            SchemaError::CorruptCatalog("CDC sequence overflow".to_string())
                        })?;
                        let new_value = match value {
                            Some(bytes) => {
                                let mut event = decode_change_event(bytes)?;
                                event.seq = new_seq;
                                Some(encode_change_event(&event))
                            }
                            None => None,
                        };
                        out.insert(cdc_log_key(new_seq), new_value);
                        continue;
                    }
                }
                out.insert(key.to_vec(), value.clone());
            } else {
                out.insert(key.to_vec(), value.clone());
            }
        }
        *overlay = out;
        Ok(())
    }

    /// Commits the active transaction as one atomic WAL batch. Committing an aborted
    /// transaction rolls it back instead.
    pub fn commit_transaction(&mut self) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Ok(());
        }
        if self.store.transaction_aborted_for(session) {
            self.store.rollback_transaction_for(session);
            self.key_locks.release_session(session);
            return Ok(());
        }
        let Some((mut overlay, bases)) = self.store.take_transaction_overlay_with_bases_for(
            session,
            |key| {
                key == b"__cat:hseq"
                    || key == b"__cat:cdc:meta"
                    || table_stats_key_id(key).is_some()
            },
        )? else {
            return Ok(());
        };
        if let Err(err) = self.rebase_transaction_overlay(session, &mut overlay) {
            self.store
                .restore_transaction_overlay_for(session, overlay, bases);
            return Err(err);
        }
        if self.store.transaction_snapshot_version_for(session).is_some() {
            let conflict = overlay.keys().find_map(|key| {
                if !is_commit_derived_key(key)
                    && self.store.transaction_key_conflicts(session, key)
                {
                    Some(key.to_vec())
                } else {
                    None
                }
            });
            if let Some(key) = conflict {
                self.store
                    .restore_transaction_overlay_for(session, overlay, bases);
                self.store.mark_transaction_error_for(session);
                return Err(SchemaError::SerializationFailure(format!(
                    "write conflict on key ({} bytes)",
                    key.len()
                )));
            }
        }
        match self.store.commit_transaction_with_overlay(session, overlay) {
            Ok(()) => {
                self.key_locks.release_session(session);
                self.finish_write()?;
                self.prune_all_history_retention()?;
                Ok(())
            }
            Err(err) => {
                self.key_locks.release_session(session);
                Err(SchemaError::Io(err))
            }
        }
    }

    pub fn rollback_transaction(&mut self) -> Result<(), SchemaError> {
        let session = self.current_session;
        self.store.rollback_transaction_for(session);
        self.key_locks.release_session(session);
        Ok(())
    }

    pub fn in_transaction(&self) -> bool {
        self.store
            .transaction_active_for(self.current_session)
    }

    pub fn transaction_aborted(&self) -> bool {
        self.store.transaction_aborted_for(self.current_session)
    }

    /// PostgreSQL-style ReadyForQuery transaction status byte: `I`, `T`, or `E`.
    pub fn transaction_status(&self) -> u8 {
        self.store.transaction_status_for(self.current_session)
    }

    pub fn transaction_status_for(&self, session: u64) -> u8 {
        self.store.transaction_status_for(session)
    }

    /// Marks the active transaction as aborted after a failed statement so subsequent
    /// statements fail with SQLSTATE `25P02` until rollback or savepoint recovery.
    pub fn mark_transaction_error(&mut self) {
        self.store.mark_transaction_error_for(self.current_session);
    }

    pub(crate) fn mark_transaction_work(&mut self) {
        self.store.mark_transaction_started_for(self.current_session);
    }

    pub fn savepoint(&mut self, name: &str) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Err(SchemaError::NoActiveTransaction(
                "SAVEPOINT can only be used in a transaction block".to_string(),
            ));
        }
        if self.store.transaction_aborted_for(session) {
            return Err(SchemaError::TransactionAborted);
        }
        if !self.store.create_savepoint_for(session, name) {
            return Err(SchemaError::NoActiveTransaction(
                "SAVEPOINT can only be used in a transaction block".to_string(),
            ));
        }
        Ok(())
    }

    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Err(SchemaError::NoActiveTransaction(
                "ROLLBACK TO SAVEPOINT can only be used in a transaction block".to_string(),
            ));
        }
        if !self.store.rollback_to_savepoint_for(session, name) {
            return Err(SchemaError::SavepointNotFound(name.to_string()));
        }
        Ok(())
    }

    pub fn release_savepoint(&mut self, name: &str) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Err(SchemaError::NoActiveTransaction(
                "RELEASE SAVEPOINT can only be used in a transaction block".to_string(),
            ));
        }
        if self.store.transaction_aborted_for(session) {
            return Err(SchemaError::TransactionAborted);
        }
        if !self.store.release_savepoint_for(session, name) {
            return Err(SchemaError::SavepointNotFound(name.to_string()));
        }
        Ok(())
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
        let (results, _) = self.execute_sql_group_with_status(requests)?;
        Ok(results)
    }

    /// Group execution that also returns the transaction status (`I`/`T`/`E`) after each job.
    pub fn execute_sql_group_with_status(
        &mut self,
        requests: &[(&str, &[RowFilter])],
    ) -> Result<(Vec<Result<Vec<crate::sql::QueryResult>, SchemaError>>, Vec<u8>), SchemaError> {
        let previous = self.defer_flush;
        self.defer_flush = true;
        let mut results = Vec::with_capacity(requests.len());
        let mut statuses = Vec::with_capacity(requests.len());
        for (sql, filters) in requests {
            results.push(self.execute_sql_with_row_filters(sql, filters));
            statuses.push(self.transaction_status());
        }
        self.defer_flush = previous;
        if previous {
            return Ok((results, statuses));
        }
        if self.pending_flush {
            if let Err(err) = self.store.flush() {
                return Err(SchemaError::Io(err));
            }
            self.pending_flush = false;
            self.maybe_auto_flush()?;
        }
        Ok((results, statuses))
    }

    /// Group execution for requests from multiple sessions; each request runs in its own
    /// transaction context and returns that session's status (`I`/`T`/`E`).
    pub fn execute_sql_group_with_sessions_and_status(
        &mut self,
        requests: &[(u64, &str, &[RowFilter])],
    ) -> Result<(Vec<Result<Vec<crate::sql::QueryResult>, SchemaError>>, Vec<u8>), SchemaError> {
        let previous = self.defer_flush;
        self.defer_flush = true;
        let mut results = Vec::with_capacity(requests.len());
        let mut statuses = Vec::with_capacity(requests.len());
        for (session, sql, filters) in requests {
            let (result, status) = self.run_in_session(*session, |engine| {
                let result = engine.execute_sql_with_row_filters(sql, filters);
                let status = engine.transaction_status();
                (result, status)
            });
            results.push(result);
            statuses.push(status);
        }
        self.defer_flush = previous;
        if previous {
            return Ok((results, statuses));
        }
        if self.pending_flush {
            if let Err(err) = self.store.flush() {
                return Err(SchemaError::Io(err));
            }
            self.pending_flush = false;
            self.maybe_auto_flush()?;
        }
        Ok((results, statuses))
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

    fn cdc_meta_state(&self) -> Result<CdcMeta, SchemaError> {
        match self.store.get(&cdc_meta_key())? {
            Some(bytes) => decode_cdc_meta(&bytes),
            None => Ok(CdcMeta::default()),
        }
    }

    fn prepare_changes_begin(
        &self,
        event_count: usize,
    ) -> Result<(CdcMeta, u64, u64, u64), SchemaError> {
        Self::advance_cdc_meta(self.cdc_meta_state()?, event_count)
    }

    fn advance_cdc_meta(
        mut meta: CdcMeta,
        event_count: usize,
    ) -> Result<(CdcMeta, u64, u64, u64), SchemaError> {
        let original_pruned = meta.pruned_through;
        let original_head = meta.head_seq();
        let count = u64::try_from(event_count)
            .map_err(|_| SchemaError::CorruptCatalog("too many CDC events in one batch".to_string()))?;
        let next = meta
            .next_seq
            .checked_add(count)
            .ok_or_else(|| SchemaError::CorruptCatalog("CDC sequence overflow".to_string()))?;
        let first_seq = meta.next_seq;
        meta.next_seq = next;
        if let Some(max_events) = meta.retention_max_events {
            let head = meta.head_seq();
            let target = head.saturating_sub(max_events);
            if target > meta.pruned_through {
                meta.pruned_through = target;
            }
        }
        let delete_through = meta.pruned_through.min(original_head);
        Ok((meta, first_seq, original_pruned, delete_through))
    }

    fn push_pruned_cdc_deletes(
        batch: &mut WriteBatch,
        original_pruned: u64,
        delete_through: u64,
    ) {
        if delete_through > original_pruned {
            for seq in (original_pruned + 1)..=delete_through {
                batch.delete(cdc_log_key(seq));
            }
        }
    }

    fn stage_changes(
        &self,
        batch: &mut WriteBatch,
        pending: Vec<PendingChange>,
    ) -> Result<(), SchemaError> {
        if pending.is_empty() {
            return Ok(());
        }
        let (meta, first_seq, original_pruned, delete_through) =
            self.prepare_changes_begin(pending.len())?;
        Self::push_pruned_cdc_deletes(batch, original_pruned, delete_through);
        for (offset, p) in pending.into_iter().enumerate() {
            let seq = first_seq + offset as u64;
            if seq <= meta.pruned_through {
                continue;
            }
            let event = ChangeEvent {
                seq,
                table: p.table,
                table_id: p.table_id,
                row_key: p.row_key,
                new_row_key: p.new_row_key,
                op: p.op,
                old_row: p.old_row,
                new_row: p.new_row,
                old_values: p.old_values,
                new_values: p.new_values,
            };
            batch.put(cdc_log_key(seq), encode_change_event(&event));
        }
        batch.put(cdc_meta_key(), encode_cdc_meta(&meta));
        Ok(())
    }

    /// Current CDC head sequence (the resume token after all existing events).
    pub fn cdc_current_cursor(&self) -> Result<u64, SchemaError> {
        Ok(self.cdc_meta_state()?.head_seq())
    }

    /// Number of row-change events currently retained in the CDC log.
    pub fn cdc_retained_events(&self) -> Result<u64, SchemaError> {
        let meta = self.cdc_meta_state()?;
        Ok(meta.head_seq().saturating_sub(meta.pruned_through))
    }

    /// Configure automatic CDC log retention by maximum retained event count.
    /// Returns the number of events pruned immediately.
    pub fn set_cdc_retention(
        &mut self,
        max_events: Option<u64>,
    ) -> Result<u64, SchemaError> {
        if max_events == Some(0) {
            return Err(SchemaError::ParseError(
                "CDC retention max_events must be >= 1".to_string(),
            ));
        }
        let mut meta = self.cdc_meta_state()?;
        meta.retention_max_events = max_events;
        let head = meta.head_seq();
        let target = max_events
            .map(|max| head.saturating_sub(max))
            .unwrap_or(meta.pruned_through);
        let pruned = if target > meta.pruned_through {
            let count = target - meta.pruned_through;
            let old_pruned = meta.pruned_through;
            meta.pruned_through = target;
            let mut batch = WriteBatch::new();
            for seq in (old_pruned + 1)..=target {
                batch.delete(cdc_log_key(seq));
            }
            batch.put(cdc_meta_key(), encode_cdc_meta(&meta));
            self.store.apply_batch_owned(batch)?;
            self.finish_write()?;
            count
        } else {
            let mut batch = WriteBatch::new();
            batch.put(cdc_meta_key(), encode_cdc_meta(&meta));
            self.store.apply_batch_owned(batch)?;
            self.finish_write()?;
            0
        };
        Ok(pruned)
    }

    /// Current CDC retention setting, if any.
    pub fn cdc_retention(&self) -> Result<Option<u64>, SchemaError> {
        Ok(self.cdc_meta_state()?.retention_max_events)
    }

    /// Deletes CDC events with sequence `<= through_seq` (clamped to the current head).
    /// Returns the number of events deleted.
    pub fn prune_changes_through(&mut self, through_seq: u64) -> Result<u64, SchemaError> {
        let mut meta = self.cdc_meta_state()?;
        let target = through_seq.min(meta.head_seq());
        if target <= meta.pruned_through {
            return Ok(0);
        }
        let count = target - meta.pruned_through;
        let old_pruned = meta.pruned_through;
        let mut batch = WriteBatch::new();
        for seq in (old_pruned + 1)..=target {
            batch.delete(cdc_log_key(seq));
        }
        meta.pruned_through = target;
        batch.put(cdc_meta_key(), encode_cdc_meta(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(count)
    }

    /// Reads changes with `seq > cursor` in strictly ascending sequence order.
    /// `cursor = None` starts at the earliest retained event. A cursor older than the
    /// retention watermark returns `ChangeCursorExpired`.
    pub fn changes_since(
        &self,
        table: Option<&str>,
        cursor: Option<u64>,
        limit: Option<usize>,
    ) -> Result<ChangeBatch, SchemaError> {
        let meta = self.cdc_meta_state()?;
        let pruned_through = meta.pruned_through;
        let latest_cursor = meta.head_seq();
        let requested = match cursor {
            Some(c) => {
                if c < pruned_through {
                    return Err(SchemaError::ChangeCursorExpired {
                        requested: c,
                        earliest_available: pruned_through.saturating_add(1),
                    });
                }
                c
            }
            None => pruned_through,
        };
        let start_after = requested.min(latest_cursor);
        let max_events = limit.unwrap_or(usize::MAX);
        let mut events = Vec::new();
        let mut has_more = false;
        if start_after < latest_cursor && max_events > 0 {
            let start_key = cdc_log_key(start_after + 1);
            let (_, end_key) = cdc_log_bounds();
            let pairs = self.store.scan(&start_key, &end_key)?;
            for (_, raw) in pairs {
                let event = decode_change_event(&raw)?;
                if let Some(table) = table {
                    if event.table != table {
                        continue;
                    }
                }
                if events.len() >= max_events {
                    has_more = true;
                    break;
                }
                events.push(event);
            }
        } else if start_after < latest_cursor && max_events == 0 {
            if let Some(table) = table {
                let (_, end_key) = cdc_log_bounds();
                for (_, raw) in self
                    .store
                    .scan(&cdc_log_key(start_after + 1), &end_key)?
                {
                    let event = decode_change_event(&raw)?;
                    if event.table == table {
                        has_more = true;
                        break;
                    }
                }
            } else {
                has_more = true;
            }
        }
        let next_cursor = if has_more {
            events
                .last()
                .map(|e| e.seq)
                .unwrap_or(start_after)
        } else {
            requested.max(latest_cursor)
        };
        Ok(ChangeBatch {
            events,
            next_cursor,
            latest_cursor,
            has_more,
            pruned_through,
        })
    }

    /// Polls changes and forwards them to a sink adapter. The cursor is not persisted by the engine;
    /// callers resume with `batch.next_cursor`.
    pub fn deliver_changes<S: ChangeSink>(
        &self,
        sink: &mut S,
        table: Option<&str>,
        cursor: Option<u64>,
        limit: Option<usize>,
    ) -> Result<ChangeBatch, SchemaError> {
        let batch = self.changes_since(table, cursor, limit)?;
        if !batch.events.is_empty() {
            sink.emit(&batch.events)?;
        }
        Ok(batch)
    }

    pub fn get_changefeed(&self, name: &str) -> Result<Option<ChangefeedDef>, SchemaError> {
        match self.store.get(&catalog_changefeed_key(name))? {
            Some(bytes) => Ok(Some(decode_changefeed(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Lists changefeed definitions in ascending name order.
    pub fn list_changefeeds(&self) -> Result<Vec<ChangefeedDef>, SchemaError> {
        let (start, end) = catalog_changefeed_bounds();
        let pairs = self.store.scan(&start, &end)?;
        let mut feeds = Vec::with_capacity(pairs.len());
        for (_, raw) in pairs {
            feeds.push(decode_changefeed(&raw)?);
        }
        Ok(feeds)
    }

    pub fn create_changefeed(
        &mut self,
        name: &str,
        table: Option<&str>,
        if_not_exists: bool,
    ) -> Result<ChangefeedDef, SchemaError> {
        if let Some(existing) = self.get_changefeed(name)? {
            if if_not_exists {
                return Ok(existing);
            }
            return Err(SchemaError::ChangefeedAlreadyExists(name.to_string()));
        }
        if let Some(table) = table {
            let _ = self.get_table(table)?;
        }
        let def = ChangefeedDef {
            name: name.to_string(),
            table: table.map(str::to_string),
        };
        let mut batch = WriteBatch::new();
        batch.put(catalog_changefeed_key(name), encode_changefeed(&def));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(def)
    }

    pub fn drop_changefeed(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&catalog_changefeed_key(name))?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::ChangefeedNotFound(name.to_string()));
        }
        let mut batch = WriteBatch::new();
        batch.delete(catalog_changefeed_key(name));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    /// Current durable history sequence; `0` means no recorded writes yet.
    pub fn current_history_seq(&self) -> Result<u64, SchemaError> {
        self.current_history_seq_raw()
    }

    fn current_history_seq_raw(&self) -> Result<u64, SchemaError> {
        match self.store.get(&history_seq_key())? {
            Some(bytes) if bytes.len() == 8 => Ok(u64::from_be_bytes(bytes.try_into().unwrap())),
            Some(_) => Err(SchemaError::CorruptCatalog(
                "invalid history sequence value".to_string(),
            )),
            None => Ok(0),
        }
    }

    /// Refreshes the statement clock from the owned environment when available.
    pub(crate) fn refresh_clock_from_owned_env(&mut self) {
        if let Some(env) = self.owned_env.as_ref() {
            self.sql_now_micros =
                i64::try_from(env.now().as_ticks() / 1000).unwrap_or(i64::MAX);
        }
    }

    /// Enables or disables the engine default for newly created tables.
    /// Ordinary engines default to atemporal tables; hosted hybrid engines opt in.
    pub fn set_default_system_time(&mut self, enabled: bool) {
        self.default_system_time = enabled;
    }

    /// Whether newly created tables without an explicit `SYSTEM_TIME` policy
    /// default to retaining system-time history.
    pub fn default_system_time(&self) -> bool {
        self.default_system_time
    }

    /// Enable (or update retention for) system-time history on an existing table.
    pub fn set_table_system_time(
        &mut self,
        table: &str,
        retention: Option<u64>,
    ) -> Result<TableSchema, SchemaError> {
        if retention == Some(0) {
            return Err(SchemaError::ParseError(
                "SYSTEM_TIME RETENTION must be >= 1".to_string(),
            ));
        }
        let mut schema = self.get_table(table)?;
        let next = Some(SystemTimeDef { retention });
        if schema.system_time == next {
            return Ok(schema);
        }
        schema.system_time = next;
        let meta = self.next_catalog_info(schema.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(table), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(schema)
    }

    /// Highest sequence whose history was pruned for `table` (0 if none).
    pub fn history_pruned_through(&self, table: &str) -> Result<u64, SchemaError> {
        let schema = self.get_table(table)?;
        self.history_pruned_through_by_id(schema.id)
    }

    fn history_pruned_through_by_id(&self, table_id: u32) -> Result<u64, SchemaError> {
        match self.store.get(&history_pruned_key(table_id))? {
            Some(bytes) if bytes.len() == 8 => {
                Ok(u64::from_be_bytes(bytes.try_into().unwrap()))
            }
            Some(_) => Err(SchemaError::CorruptCatalog(
                "invalid history prune watermark".to_string(),
            )),
            None => Ok(0),
        }
    }

    fn prune_history_retention_for_schema(
        &mut self,
        schema: &TableSchema,
    ) -> Result<(), SchemaError> {
        let Some(retention) = schema
            .system_time
            .as_ref()
            .and_then(|policy| policy.retention)
        else {
            return Ok(());
        };
        let current = self.current_history_seq_raw()?;
        if current <= retention {
            return Ok(());
        }
        let cutoff = current - retention;
        let previous = self.history_pruned_through_by_id(schema.id)?;
        if cutoff <= previous {
            return Ok(());
        }
        let (start, end) = history_scan_bounds(schema.id, cutoff);
        let pairs = self.store.scan(&start, &end)?;
        let mut keep: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for (key, _) in &pairs {
            let (_, pk) = decode_history_key(key)?;
            keep.insert(pk.to_vec(), key.clone());
        }
        let keep_keys: BTreeSet<Vec<u8>> = keep.into_values().collect();
        let mut batch = WriteBatch::new();
        for (key, _) in &pairs {
            if keep_keys.contains(key) {
                continue;
            }
            let (seq, pk) = decode_history_key(key)?;
            batch.delete(key.clone());
            batch.delete(history_index_key(schema.id, pk, seq));
        }
        batch.put(
            history_pruned_key(schema.id),
            cutoff.to_be_bytes().to_vec(),
        );
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    fn prune_all_history_retention(&mut self) -> Result<(), SchemaError> {
        let schemas: Vec<TableSchema> = self
            .all_schemas()?
            .into_iter()
            .filter(|schema| {
                schema
                    .system_time
                    .as_ref()
                    .is_some_and(|policy| policy.retention.is_some())
            })
            .collect();
        for schema in schemas {
            self.prune_history_retention_for_schema(&schema)?;
        }
        Ok(())
    }

    /// Commit timestamp recorded for history sequence `seq`, if present.
    pub fn history_commit_time(&self, seq: u64) -> Result<Option<i64>, SchemaError> {
        match self.store.get(&history_time_key(seq))? {
            Some(bytes) if bytes.len() == 8 => {
                Ok(Some(i64::from_be_bytes(bytes.as_slice().try_into().unwrap())))
            }
            Some(_) => Err(SchemaError::CorruptCatalog(
                "invalid history commit timestamp".to_string(),
            )),
            None => Ok(None),
        }
    }

    fn next_history_time(&self, seq: u64) -> Result<i64, SchemaError> {
        let base = self.sql_now_micros;
        if seq <= 1 {
            return Ok(base);
        }
        let prev = self.history_commit_time(seq - 1)?.unwrap_or(base);
        Ok(base.max(prev.saturating_add(1)))
    }

    fn allocate_history_seq(&self, batch: &mut WriteBatch) -> Result<u64, SchemaError> {
        let seq = self
            .current_history_seq()?
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("history sequence overflow".to_string()))?;
        let time = self.next_history_time(seq)?;
        batch.put(history_seq_key(), seq.to_be_bytes().to_vec());
        batch.put(history_time_key(seq), time.to_be_bytes().to_vec());
        Ok(seq)
    }

    fn record_history(
        batch: &mut WriteBatch,
        schema: &TableSchema,
        seq: u64,
        op: HistoryOp,
        row: &[Value],
    ) {
        if schema.system_time.is_none() {
            return;
        }
        let encoded_pk = encode_pk_row(schema, row);
        let encoded_row = encode_row(row);
        Self::record_history_encoded(
            batch,
            schema.id,
            seq,
            op,
            &encoded_pk,
            &encoded_row,
        );
        batch.put(
            history_index_key(schema.id, &encoded_pk, seq),
            Vec::new(),
        );
    }

    fn history_value_encoded(op: HistoryOp, encoded_row: &[u8]) -> Vec<u8> {
        let mut value = Vec::with_capacity(1 + encoded_row.len());
        value.push(match op {
            HistoryOp::Insert => 1,
            HistoryOp::Update => 2,
            HistoryOp::Delete => 3,
        });
        value.extend_from_slice(encoded_row);
        value
    }

    fn record_history_encoded(
        batch: &mut WriteBatch,
        table_id: u32,
        seq: u64,
        op: HistoryOp,
        encoded_pk: &[u8],
        encoded_row: &[u8],
    ) {
        batch.put(
            history_key(table_id, seq, encoded_pk),
            Self::history_value_encoded(op, encoded_row),
        );
    }

    /// Resolves a commit timestamp (microseconds since Unix epoch) to the
    /// greatest history sequence committed at or before it; 0 if none.
    pub fn history_seq_at_time(&self, micros: i64) -> Result<u64, SchemaError> {
        let (start, end) = history_time_bounds();
        let pairs = self.store.scan(&start, &end)?;
        let mut best = 0u64;
        for (key, value) in pairs {
            if key.len() != 20 || value.len() != 8 {
                return Err(SchemaError::CorruptCatalog(
                    "invalid history timestamp entry".to_string(),
                ));
            }
            let seq = u64::from_be_bytes(key[12..20].try_into().unwrap());
            let time = i64::from_be_bytes(value.as_slice().try_into().unwrap());
            if time <= micros && seq > best {
                best = seq;
            }
        }
        Ok(best)
    }

    /// Reconstructs the table's rows as they existed immediately after history sequence `seq`.
    pub fn scan_table_as_of(&self, table: &str, seq: u64) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.scan_table_as_of_by_schema(&schema, seq)
    }

    /// Point system-time lookup using the per-primary-key history index.
    pub fn get_by_pk_as_of(
        &self,
        table: &str,
        pk: &Value,
        seq: u64,
    ) -> Result<Option<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{table}\" does not enable SYSTEM TIME"
            )));
        }
        let pruned = self.history_pruned_through_by_id(schema.id)?;
        if seq < pruned {
            return Err(SchemaError::ParseError(format!(
                "history for table \"{table}\" before sequence {pruned} has been pruned"
            )));
        }
        let coerced = pk.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
        let encoded_pk = encode_pk_value(&schema, &coerced);
        let (start, end) = history_index_pk_bounds(schema.id, &encoded_pk);
        let mut best: Option<(u64, Vec<u8>)> = None;
        for (key, _) in self.store.scan(&start, &end)? {
            if key.len() < 18 {
                return Err(SchemaError::CorruptCatalog(
                    "truncated history index key".to_string(),
                ));
            }
            let identity = &key[5..key.len() - 8];
            if !identity.starts_with(&encoded_pk) {
                continue;
            }
            let entry_seq = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
            if entry_seq <= seq {
                best = Some((entry_seq, identity.to_vec()));
            }
        }
        let Some((entry_seq, identity)) = best else {
            // Legacy history written before the point index: scan the log.
            let (start, end) = history_scan_bounds(schema.id, seq);
            let mut latest: Option<(HistoryOp, Vec<Value>)> = None;
            for (key, value) in self.store.scan(&start, &end)? {
                let (_, key_pk) = decode_history_key(&key)?;
                if !key_pk.starts_with(&encoded_pk) {
                    continue;
                }
                let op_byte = *value.first().ok_or_else(|| {
                    SchemaError::CorruptCatalog("empty history record value".to_string())
                })?;
                let (op, row) = decode_history_value(op_byte, &value[1..])?;
                latest = Some((op, row));
            }
            return Ok(match latest {
                Some((HistoryOp::Delete, _)) | None => None,
                Some((HistoryOp::Insert | HistoryOp::Update, mut row)) => {
                    if row.len() > schema.columns.len() {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "history row has {} columns but table \"{}\" has {}",
                            row.len(),
                            schema.name,
                            schema.columns.len()
                        )));
                    }
                    row.resize(schema.columns.len(), Value::Null);
                    Some(row)
                }
            });
        };
        let log_key = history_key(schema.id, entry_seq, &identity);
        let Some(value) = self.store.get(&log_key)? else {
            return Ok(None);
        };
        let op_byte = *value.first().ok_or_else(|| {
            SchemaError::CorruptCatalog("empty history record value".to_string())
        })?;
        let (op, mut row) = decode_history_value(op_byte, &value[1..])?;
        match op {
            HistoryOp::Delete => Ok(None),
            HistoryOp::Insert | HistoryOp::Update => {
                if row.len() > schema.columns.len() {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "history row has {} columns but table \"{}\" has {}",
                        row.len(),
                        schema.name,
                        schema.columns.len()
                    )));
                }
                row.resize(schema.columns.len(), Value::Null);
                Ok(Some(row))
            }
        }
    }

    /// Append-only history records for `table` with `seq > after_seq`, ordered by
    /// `(seq, encoded primary key)`. Used by incremental materializers.
    pub fn history_after(
        &self,
        table: &str,
        after_seq: u64,
    ) -> Result<Vec<HistoryRecord>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                table
            )));
        }
        let pruned = self.history_pruned_through_by_id(schema.id)?;
        if after_seq < pruned {
            return Err(SchemaError::ParseError(format!(
                "history for table \"{}\" before sequence {pruned} has been pruned",
                schema.name
            )));
        }
        let Some(next_seq) = after_seq.checked_add(1) else {
            return Ok(Vec::new());
        };
        let (table_start, _) = history_table_bounds(schema.id);
        let mut start = Vec::with_capacity(13);
        start.push(b'h');
        start.extend_from_slice(&schema.id.to_be_bytes());
        start.extend_from_slice(&next_seq.to_be_bytes());
        let end = prefix_end(&table_start);
        let pairs = self.store.scan(&start, &end)?;
        let mut out = Vec::new();
        for (key, value) in pairs {
            let (seq, _encoded_pk) = decode_history_key(&key)?;
            let op_byte = *value.first().ok_or_else(|| {
                SchemaError::CorruptCatalog("empty history record value".to_string())
            })?;
            let (op, mut row) = decode_history_value(op_byte, &value[1..])?;
            if row.len() > schema.columns.len() {
                return Err(SchemaError::CorruptCatalog(format!(
                    "history row has {} columns but table \"{}\" has {}",
                    row.len(),
                    schema.name,
                    schema.columns.len()
                )));
            }
            row.resize(schema.columns.len(), Value::Null);
            out.push(HistoryRecord { seq, op, row });
        }
        Ok(out)
    }

    fn history_record_rows(
        &self,
        schema: &TableSchema,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let pairs = self.store.scan(start, end)?;
        let mut rows = Vec::new();
        for (key, value) in pairs {
            let _ = decode_history_key(&key)?;
            let op_byte = *value.first().ok_or_else(|| {
                SchemaError::CorruptCatalog("empty history record value".to_string())
            })?;
            let (op, mut row) = decode_history_value(op_byte, &value[1..])?;
            if op == HistoryOp::Delete {
                continue;
            }
            if row.len() > schema.columns.len() {
                return Err(SchemaError::CorruptCatalog(format!(
                    "history row has {} columns but table \"{}\" has {}",
                    row.len(),
                    schema.name,
                    schema.columns.len()
                )));
            }
            row.resize(schema.columns.len(), Value::Null);
            rows.push(row);
        }
        Ok(rows)
    }

    /// Every retained system-time history record for `table`, ordered by
    /// `(seq, encoded row identity)`.
    pub fn all_history_records(
        &self,
        table: &str,
    ) -> Result<Vec<HistoryRecord>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                schema.name
            )));
        }
        let (start, end) = history_table_bounds(schema.id);
        let pairs = self.store.scan(&start, &end)?;
        let mut out = Vec::new();
        for (key, value) in pairs {
            let (seq, _) = decode_history_key(&key)?;
            let op_byte = *value.first().ok_or_else(|| {
                SchemaError::CorruptCatalog("empty history record value".to_string())
            })?;
            let (op, mut row) = decode_history_value(op_byte, &value[1..])?;
            if row.len() > schema.columns.len() {
                return Err(SchemaError::CorruptCatalog(format!(
                    "history row has {} columns but table \"{}\" has {}",
                    row.len(),
                    schema.name,
                    schema.columns.len()
                )));
            }
            row.resize(schema.columns.len(), Value::Null);
            out.push(HistoryRecord { seq, op, row });
        }
        Ok(out)
    }

    /// Returns every retained committed Insert/Update row version for `table`.
    pub fn scan_table_all_versions(&self, table: &str) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                schema.name
            )));
        }
        let (start, end) = history_table_bounds(schema.id);
        self.history_record_rows(&schema, &start, &end)
    }

    /// Returns committed Insert/Update row versions in the inclusive sequence range.
    pub fn scan_table_versions_between(
        &self,
        table: &str,
        from_seq: u64,
        to_seq: u64,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                schema.name
            )));
        }
        if from_seq > to_seq {
            return Err(SchemaError::ParseError(
                "SYSTEM_TIME BETWEEN requires FROM <= TO".to_string(),
            ));
        }
        let pruned = self.history_pruned_through_by_id(schema.id)?;
        if from_seq < pruned {
            return Err(SchemaError::ParseError(format!(
                "history for table \"{}\" before sequence {pruned} has been pruned",
                schema.name
            )));
        }
        let mut start = Vec::with_capacity(13);
        start.push(b'h');
        start.extend_from_slice(&schema.id.to_be_bytes());
        start.extend_from_slice(&from_seq.to_be_bytes());
        let end = if to_seq == u64::MAX {
            let (_, end) = history_table_bounds(schema.id);
            end
        } else {
            let mut end = Vec::with_capacity(13);
            end.push(b'h');
            end.extend_from_slice(&schema.id.to_be_bytes());
            end.extend_from_slice(&(to_seq + 1).to_be_bytes());
            end
        };
        self.history_record_rows(&schema, &start, &end)
    }

    /// Append-only history records for one primary key, oldest first.
    pub fn row_history(
        &self,
        table: &str,
        pk: &Value,
    ) -> Result<Vec<HistoryRecord>, SchemaError> {
        let schema = self.get_table(table)?;
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                table
            )));
        }
        let coerced = pk.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
        let encoded_pk = encode_pk_value(&schema, &coerced);
        let (start, end) = history_index_pk_bounds(schema.id, &encoded_pk);
        let index_pairs = self.store.scan(&start, &end)?;
        let mut out = Vec::new();
        for (key, _) in index_pairs {
            if key.len() < 18 {
                return Err(SchemaError::CorruptCatalog(
                    "truncated history index key".to_string(),
                ));
            }
            let identity = &key[5..key.len() - 8];
            if !identity.starts_with(&encoded_pk) {
                continue;
            }
            let seq = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
            let log_key = history_key(schema.id, seq, identity);
            if let Some(value) = self.store.get(&log_key)? {
                let op_byte = *value.first().ok_or_else(|| {
                    SchemaError::CorruptCatalog("empty history record value".to_string())
                })?;
                let (op, row) = decode_history_value(op_byte, &value[1..])?;
                out.push(HistoryRecord { seq, op, row });
            }
        }
        if !out.is_empty() {
            out.sort_by_key(|record| record.seq);
            return Ok(out);
        }
        // Legacy catalogs created before the point-history index fall back to
        // scanning the append-only log.
        let (start, end) = history_table_bounds(schema.id);
        let pairs = self.store.scan(&start, &end)?;
        for (key, value) in pairs {
            let (seq, key_pk) = decode_history_key(&key)?;
            if !key_pk.starts_with(&encoded_pk) {
                continue;
            }
            let op_byte = *value.first().ok_or_else(|| {
                SchemaError::CorruptCatalog("empty history record value".to_string())
            })?;
            let (op, row) = decode_history_value(op_byte, &value[1..])?;
            out.push(HistoryRecord { seq, op, row });
        }
        out.sort_by_key(|record| record.seq);
        Ok(out)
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
        if let Some(schema) = self.table_schema(name)? {
            return Ok(schema);
        }
        if self
            .store
            .get_with::<(), SchemaError, _>(&catalog_mv_key(name), |_| Ok(()))?
            .is_some()
        {
            return Err(SchemaError::ParseError(format!(
                "\"{name}\" is a materialized view, not a table; use DROP/REFRESH MATERIALIZED VIEW or query it with SELECT"
            )));
        }
        Err(SchemaError::TableNotFound(name.to_string()))
    }

    pub(crate) fn table_schema(&self, name: &str) -> Result<Option<TableSchema>, SchemaError> {
        Ok(self
            .table_schema_shared(name)?
            .map(|schema| (*schema).clone()))
    }

    pub(crate) fn table_schema_shared(
        &self,
        name: &str,
    ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
        Ok(self
            .table_schema_parts_bytes(name.as_bytes())?
            .map(|(schema, _, _)| schema))
    }

    pub(crate) fn table_schema_shared_for_insert(
        &self,
        name_bytes: &[u8],
    ) -> Result<Option<(Arc<TableSchema>, Arc<Vec<usize>>, Arc<Vec<u8>>)>, SchemaError> {
        self.table_schema_parts_bytes(name_bytes)
    }

    fn table_schema_parts_bytes(
        &self,
        name_bytes: &[u8],
    ) -> Result<Option<(Arc<TableSchema>, Arc<Vec<usize>>, Arc<Vec<u8>>)>, SchemaError> {
        let prefix = b"__cat:tbl:";
        let mut key_buf = [0u8; 96];
        let key: &[u8] = if prefix.len() + name_bytes.len() <= key_buf.len() {
            key_buf[..prefix.len()].copy_from_slice(prefix);
            key_buf[prefix.len()..prefix.len() + name_bytes.len()]
                .copy_from_slice(name_bytes);
            &key_buf[..prefix.len() + name_bytes.len()]
        } else {
            let Ok(name) = std::str::from_utf8(name_bytes) else {
                return Ok(None);
            };
            let key = catalog_table_key(name);
            return self.table_schema_by_key_bytes(name_bytes, &key);
        };
        self.table_schema_by_key_bytes(name_bytes, key)
    }

    fn table_schema_by_key_bytes(
        &self,
        name_bytes: &[u8],
        key: &[u8],
    ) -> Result<Option<(Arc<TableSchema>, Arc<Vec<usize>>, Arc<Vec<u8>>)>, SchemaError> {
        let epoch = self.store.mutation_epoch();
        let session = self.store.active_session();
        if let Some(entry) = self.schema_cache.borrow().as_ref() {
            if entry.name_bytes == name_bytes && entry.epoch == epoch && entry.session == session
            {
                return Ok(Some((
                    Arc::clone(&entry.schema),
                    Arc::clone(&entry.value_order),
                    Arc::clone(&entry.value_names),
                )));
            }
        }
        self.store.get_with::<(
            Arc<TableSchema>,
            Arc<Vec<usize>>,
            Arc<Vec<u8>>,
        ), SchemaError, _>(key, |bytes| {
            let mut cache = self.schema_cache.borrow_mut();
            if let Some(entry) = cache.as_mut() {
                if entry.name_bytes == name_bytes && entry.raw.as_slice() == bytes {
                    entry.epoch = epoch;
                    entry.session = session;
                    return Ok((
                        Arc::clone(&entry.schema),
                        Arc::clone(&entry.value_order),
                        Arc::clone(&entry.value_names),
                    ));
                }
            }
            let entry = CachedTableSchema::new(name_bytes, bytes, session, epoch)?;
            let out = (
                Arc::clone(&entry.schema),
                Arc::clone(&entry.value_order),
                Arc::clone(&entry.value_names),
            );
            *cache = Some(entry);
            Ok(out)
        })
    }

    fn refresh_schema_cache_epoch(&self) {
        let epoch = self.store.mutation_epoch();
        let session = self.store.active_session();
        if let Some(entry) = self.schema_cache.borrow_mut().as_mut() {
            entry.epoch = epoch;
            entry.session = session;
        }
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

    /// Acquires an exclusive row-key lock for the active transaction session.
    fn lock_transaction_row(
        &mut self,
        schema: &TableSchema,
        pk: &Value,
    ) -> Result<(), SchemaError> {
        let session = self.current_session;
        if !self.store.transaction_active_for(session) {
            return Ok(());
        }
        // Snapshot-isolated transactions keep commit-time first-committer-wins
        // detection; eager row locks guard READ COMMITTED (last-committer-wins) writers.
        if self.store.transaction_isolation_for(session) != IsolationLevel::ReadCommitted {
            return Ok(());
        }
        let mut key = Vec::with_capacity(6);
        key.push(b'k');
        key.extend_from_slice(&schema.id.to_be_bytes());
        key.extend_from_slice(&encode_key_value_collated(
            pk,
            schema.columns[schema.pk_idx].collation,
        ));
        if !self.key_locks.try_acquire(session, &key, LockMode::Exclusive) {
            return Err(SchemaError::SerializationFailure(format!(
                "row locked by another transaction on table {}",
                schema.id
            )));
        }
        Ok(())
    }

    fn lock_transaction_rows(
        &mut self,
        schema: &TableSchema,
        rows: &[Vec<Value>],
    ) -> Result<(), SchemaError> {
        for row in rows {
            if let Some(pk) = row.get(schema.pk_idx) {
                self.lock_transaction_row(schema, pk)?;
            }
        }
        Ok(())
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
        columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        foreign_keys: Vec<ForeignKeyDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        self.create_table_with_unique_constraints(
            name,
            columns,
            checks,
            Vec::new(),
            foreign_keys,
            if_not_exists,
        )
    }

    pub fn create_table_with_unique_constraints(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        unique_constraints: Vec<Vec<String>>,
        foreign_keys: Vec<ForeignKeyDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        self.create_table_with_valid_time_and_constraints(
            name,
            columns,
            checks,
            unique_constraints,
            foreign_keys,
            None,
            if_not_exists,
        )
    }

    /// Creates a table, optionally declaring a valid-time period over two
    /// DATE/TIMESTAMP columns and/or enabling durable system-time history.
    #[allow(clippy::too_many_arguments)]
    pub fn create_table_with_valid_time_and_constraints(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        unique_constraints: Vec<Vec<String>>,
        foreign_keys: Vec<ForeignKeyDef>,
        valid_time: Option<ValidTimeDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        self.create_table_with_temporal_and_constraints(
            name,
            columns,
            checks,
            unique_constraints,
            foreign_keys,
            valid_time,
            None,
            if_not_exists,
        )
    }

    /// Creates a table with opt-in temporal capabilities. A `None` `system_time`
    /// uses the engine default (off for ordinary engines, on for hybrid hosted
    /// engines that rely on history for incremental cold maintenance).
    #[allow(clippy::too_many_arguments)]
    pub fn create_table_with_temporal_and_constraints(
        &mut self,
        name: &str,
        mut columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        unique_constraints: Vec<Vec<String>>,
        foreign_keys: Vec<ForeignKeyDef>,
        valid_time: Option<ValidTimeDef>,
        mut system_time: Option<SystemTimeDef>,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        if system_time.is_none() && self.default_system_time {
            system_time = Some(SystemTimeDef::default());
        }
        if system_time
            .as_ref()
            .and_then(|policy| policy.retention)
            .is_some_and(|n| n == 0)
        {
            return Err(SchemaError::ParseError(
                "SYSTEM_TIME RETENTION must be >= 1".to_string(),
            ));
        }
        if self.store.get(&catalog_table_key(name))?.is_some() {
            if if_not_exists {
                return self.get_table(name);
            }
            return Err(SchemaError::TableAlreadyExists(name.to_string()));
        }
        if self.store.get(&catalog_view_key(name))?.is_some()
            || self.store.get(&catalog_mv_key(name))?.is_some()
        {
            return Err(SchemaError::ParseError(format!(
                "cannot create table \"{name}\": a view or materialized view with that name exists"
            )));
        }

        if columns.is_empty() {
            return Err(SchemaError::ParseError(format!(
                "table \"{name}\" must have at least one column"
            )));
        }

        let mut seen_cols = BTreeSet::new();
        let mut pk_idx: Option<usize> = None;
        for (i, col) in columns.iter_mut().enumerate() {
            if matches!(
                col.name.as_str(),
                "_system_from" | "_system_to" | "_valid_from" | "_valid_to"
            ) {
                return Err(SchemaError::ParseError(format!(
                    "column name \"{}\" is reserved for temporal period projection",
                    col.name
                )));
            }
            if !seen_cols.insert(col.name.clone()) {
                return Err(SchemaError::DuplicateColumn(col.name.clone()));
            }
            if col.generated.is_some() && (col.primary_key || col.unique || col.default.is_some()) {
                return Err(SchemaError::ParseError(format!(
                    "generated column \"{}\" cannot be PRIMARY KEY, UNIQUE, or have a DEFAULT",
                    col.name
                )));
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
            normalized_fks.push(fk);
        }
        if let Some(valid_time) = &valid_time {
            validate_valid_time_def(name, &columns, valid_time)?;
        }
        let table_id = self.next_table_id()?;

        let mut indexes = Vec::new();
        let mut next_index_id = 1u16;
        let mut seen_unique_sets: BTreeSet<Vec<usize>> = BTreeSet::new();
        for (i, col) in columns.iter().enumerate() {
            if col.unique && i != pk_idx {
                let mut key_cols = vec![i];
                key_cols.sort_unstable();
                seen_unique_sets.insert(key_cols);
                indexes.push(IndexDef {
                    id: next_index_id,
                    name: format!("__uniq_{name}_{}", col.name),
                    column_idx: i,
                    extra_column_indices: Vec::new(),
                    unique: true,
                    jsonb_path: None,
                    expr_func: None,
                    zone_map: false,
                    collation: None,
                });
                next_index_id += 1;
            }
        }
        for constraint_cols in unique_constraints {
            if constraint_cols.is_empty() {
                return Err(SchemaError::ParseError(format!(
                    "UNIQUE constraint on \"{name}\" must include at least one column"
                )));
            }
            let mut col_indices = Vec::with_capacity(constraint_cols.len());
            let mut seen_cols = BTreeSet::new();
            for col_name in &constraint_cols {
                if !seen_cols.insert(col_name.clone()) {
                    return Err(SchemaError::ParseError(format!(
                        "duplicate column \"{col_name}\" in UNIQUE constraint on \"{name}\""
                    )));
                }
                let Some(col_idx) = columns.iter().position(|c| c.name == *col_name) else {
                    return Err(SchemaError::ColumnNotFound(col_name.clone()));
                };
                col_indices.push(col_idx);
            }
            let mut key_cols = col_indices.clone();
            key_cols.sort_unstable();
            if !seen_unique_sets.insert(key_cols) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate UNIQUE constraint on \"{}\" for ({})",
                    name,
                    constraint_cols.join(", ")
                )));
            }
            let idx_name = format!("__uniq_{name}_{}", constraint_cols.join("_"));
            if indexes.iter().any(|idx| idx.name == idx_name) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate UNIQUE constraint name \"{idx_name}\""
                )));
            }
            indexes.push(IndexDef {
                id: next_index_id,
                name: idx_name,
                column_idx: col_indices[0],
                extra_column_indices: col_indices[1..].to_vec(),
                unique: true,
                jsonb_path: None,
                expr_func: None,
                zone_map: false,
                collation: None,
            });
            next_index_id += 1;
        }

        let mut schema = TableSchema {
            id: table_id,
            name: name.to_string(),
            columns,
            pk_idx,
            indexes,
            next_index_id,
            checks: normalized_checks,
            foreign_keys: Vec::new(),
            valid_time,
            system_time,
        };
        for fk in &normalized_fks {
            self.validate_foreign_key(name, &schema.columns, fk, Some(&schema))?;
        }
        schema.foreign_keys = normalized_fks;
        for idx in 0..schema.columns.len() {
            if schema.columns[idx].generated.is_some() {
                crate::sql::validate_generated_column(self, &schema, idx)?;
            }
        }

        let meta = self.next_catalog_info(schema.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(name), schema.encode());
        batch.put(catalog_next_id_key(), (table_id + 1).to_be_bytes());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        batch.put(table_stats_key(table_id), 0u64.to_le_bytes().to_vec());
        batch.delete(column_stats_key(table_id));
        if !schema.foreign_keys.is_empty() {
            self.has_foreign_keys = true;
        }
        self.store.apply_batch_owned(batch)?;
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
        if self.store.get(&catalog_mv_key(name))?.is_some() {
            return Err(SchemaError::ParseError(format!(
                "cannot create view \"{name}\": a materialized view with that name exists"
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
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_view(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&catalog_view_key(name))?.is_none() {
            if self.store.get(&catalog_mv_key(name))?.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "\"{name}\" is a materialized view; use DROP MATERIALIZED VIEW"
                )));
            }
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::ViewNotFound(name.to_string()));
        }
        self.ensure_mv_dependencies_not_referencing(name)?;
        let mut batch = WriteBatch::new();
        batch.delete(catalog_view_key(name));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    fn ensure_mv_dependencies_not_referencing(&self, object_name: &str) -> Result<(), SchemaError> {
        for def in self.all_materialized_view_defs()? {
            if crate::sql::sql_references_table(&def.query_sql, object_name)? {
                return Err(SchemaError::ParseError(format!(
                    "cannot drop \"{object_name}\": referenced by materialized view \"{}\"",
                    def.name
                )));
            }
        }
        Ok(())
    }

    fn ensure_no_mv_dependency_for_schema_change(
        &self,
        table: &str,
        action: &str,
    ) -> Result<(), SchemaError> {
        for def in self.all_materialized_view_defs()? {
            if crate::sql::sql_references_table(&def.query_sql, table)? {
                return Err(SchemaError::ParseError(format!(
                    "cannot {action} on table \"{table}\": referenced by materialized view \"{}\"; drop the materialized view first",
                    def.name
                )));
            }
        }
        Ok(())
    }

    pub fn get_materialized_view(
        &self,
        name: &str,
    ) -> Result<Option<MaterializedViewDef>, SchemaError> {
        let Some(bytes) = self.store.get(&catalog_mv_key(name))? else {
            return Ok(None);
        };
        let def = decode_materialized_view_def(&bytes)?;
        if def.name != name {
            return Err(SchemaError::CorruptCatalog(format!(
                "materialized view catalog key/name mismatch: key \"{name}\" contains \"{}\"",
                def.name
            )));
        }
        Ok(Some(def))
    }

    pub fn list_materialized_views(&self) -> Result<Vec<String>, SchemaError> {
        Ok(self
            .all_materialized_view_defs()?
            .into_iter()
            .map(|def| def.name)
            .collect())
    }

    pub fn load_materialized_view_rows(
        &self,
        def: &MaterializedViewDef,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let (start, end) = catalog_mv_row_bounds(&def.name);
        let pairs = self.store.scan(&start, &end)?;
        let prefix = catalog_mv_row_prefix(&def.name);
        let mut rows = Vec::with_capacity(pairs.len());
        for (expected_idx, (key, raw)) in pairs.into_iter().enumerate() {
            let suffix = key.get(prefix.len()..).ok_or_else(|| {
                SchemaError::CorruptCatalog("invalid materialized view row key".to_string())
            })?;
            if suffix.len() != 8 {
                return Err(SchemaError::CorruptCatalog(
                    "invalid materialized view row key".to_string(),
                ));
            }
            let idx = u64::from_be_bytes(suffix.try_into().unwrap());
            if idx != expected_idx as u64 {
                return Err(SchemaError::CorruptCatalog(format!(
                    "materialized view \"{}\" has a row index gap at {expected_idx}",
                    def.name
                )));
            }
            let row = decode_row(&raw)?;
            if row.len() != def.columns.len() {
                return Err(SchemaError::CorruptCatalog(format!(
                    "materialized view \"{}\" row has {} columns, expected {}",
                    def.name,
                    row.len(),
                    def.columns.len()
                )));
            }
            for (value, (_, col_type)) in row.iter().zip(&def.columns) {
                if !value.matches_type(*col_type) {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "materialized view \"{}\" row value {value:?} does not match column type {col_type:?}",
                        def.name
                    )));
                }
            }
            rows.push(row);
        }
        Ok(rows)
    }

    pub fn create_materialized_view(
        &mut self,
        def: &MaterializedViewDef,
        rows: &[Vec<Value>],
    ) -> Result<(), SchemaError> {
        if self.store.get(&catalog_table_key(&def.name))?.is_some() {
            return Err(SchemaError::ParseError(format!(
                "cannot create materialized view \"{}\": a table with that name exists",
                def.name
            )));
        }
        if self.store.get(&catalog_view_key(&def.name))?.is_some() {
            return Err(SchemaError::ParseError(format!(
                "cannot create materialized view \"{}\": a view with that name exists",
                def.name
            )));
        }
        if self.store.get(&catalog_mv_key(&def.name))?.is_some() {
            return Err(SchemaError::MaterializedViewAlreadyExists(
                def.name.clone(),
            ));
        }
        if def.columns.is_empty() {
            return Err(SchemaError::ParseError(format!(
                "materialized view \"{}\" must have at least one column",
                def.name
            )));
        }
        for row in rows {
            if row.len() != def.columns.len() {
                return Err(SchemaError::ParseError(format!(
                    "materialized view \"{}\" row width does not match its schema",
                    def.name
                )));
            }
        }
        let mut mvs = self.all_materialized_view_defs()?;
        mvs.push(def.clone());
        let schemas = self.all_schemas()?;
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("schema version overflow".to_string()))?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: fingerprint_with_mvs(&schemas, &mvs),
        };
        let mut batch = WriteBatch::new();
        batch.put(catalog_mv_key(&def.name), encode_materialized_view_def(def));
        for (idx, row) in rows.iter().enumerate() {
            batch.put(catalog_mv_row_key(&def.name, idx as u64), encode_row(row));
        }
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn refresh_materialized_view(
        &mut self,
        def: &MaterializedViewDef,
        rows: &[Vec<Value>],
    ) -> Result<(), SchemaError> {
        if self.store.get(&catalog_mv_key(&def.name))?.is_none() {
            return Err(SchemaError::MaterializedViewNotFound(def.name.clone()));
        }
        for row in rows {
            if row.len() != def.columns.len() {
                return Err(SchemaError::ParseError(format!(
                    "materialized view \"{}\" row width does not match its schema",
                    def.name
                )));
            }
        }
        // Incremental row diff: unchanged row ordinals are not rewritten.
        let old_rows = self.load_materialized_view_rows(def).unwrap_or_default();
        let rows_changed = old_rows != rows;
        let (start, end) = catalog_mv_row_bounds(&def.name);
        let prefix = catalog_mv_row_prefix(&def.name);
        let existing = self.store.scan(&start, &end)?;
        let mut batch = WriteBatch::new();
        for (key, _) in existing {
            if let Some(bytes) = key.strip_prefix(prefix.as_slice()) {
                if bytes.len() == 8 {
                    let idx = u64::from_be_bytes(bytes.try_into().unwrap());
                    if idx >= rows.len() as u64 {
                        batch.delete(key);
                    }
                }
            }
        }
        batch.put(catalog_mv_key(&def.name), encode_materialized_view_def(def));
        if rows_changed {
            for (idx, row) in rows.iter().enumerate() {
                let unchanged = old_rows.get(idx) == Some(row);
                if !unchanged {
                    batch.put(catalog_mv_row_key(&def.name, idx as u64), encode_row(row));
                }
            }
        }
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_materialized_view(
        &mut self,
        name: &str,
        if_exists: bool,
    ) -> Result<(), SchemaError> {
        if self.store.get(&catalog_mv_key(name))?.is_none() {
            if self.store.get(&catalog_table_key(name))?.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "cannot drop materialized view \"{name}\": a table with that name exists"
                )));
            }
            if self.store.get(&catalog_view_key(name))?.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "cannot drop materialized view \"{name}\": a view with that name exists"
                )));
            }
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::MaterializedViewNotFound(name.to_string()));
        }
        for def in self.all_materialized_view_defs()? {
            if def.name != name && crate::sql::sql_references_table(&def.query_sql, name)? {
                return Err(SchemaError::ParseError(format!(
                    "cannot drop materialized view \"{name}\": referenced by materialized view \"{}\"",
                    def.name
                )));
            }
        }
        for view_name in self.list_views()? {
            if let Some(sql) = self.get_view_sql(&view_name)? {
                if crate::sql::sql_references_table(&sql, name)? {
                    return Err(SchemaError::ParseError(format!(
                        "cannot drop materialized view \"{name}\": referenced by view \"{view_name}\""
                    )));
                }
            }
        }
        let remaining: Vec<MaterializedViewDef> = self
            .all_materialized_view_defs()?
            .into_iter()
            .filter(|def| def.name != name)
            .collect();
        let schemas = self.all_schemas()?;
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("schema version overflow".to_string()))?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: fingerprint_with_mvs(&schemas, &remaining),
        };
        let (start, end) = catalog_mv_row_bounds(name);
        let existing = self.store.scan(&start, &end)?;
        let mut batch = WriteBatch::new();
        for (key, _) in existing {
            batch.delete(key);
        }
        batch.delete(catalog_mv_key(name));
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn get_trigger(&self, name: &str) -> Result<Option<TriggerDef>, SchemaError> {
        let Some(bytes) = self.store.get(&catalog_trigger_key(name))? else {
            return Ok(None);
        };
        let def = decode_trigger_def(&bytes)?;
        if def.name != name {
            return Err(SchemaError::CorruptCatalog(format!(
                "trigger catalog key/name mismatch: key \"{name}\" contains \"{}\"",
                def.name
            )));
        }
        Ok(Some(def))
    }

    /// Lists triggers deterministically in ascending trigger-name order.
    pub fn list_triggers(&self) -> Result<Vec<TriggerDef>, SchemaError> {
        let (start, end) = catalog_trigger_bounds();
        let prefix = b"__cat:trigger:";
        let pairs = self.store.scan(&start, &end)?;
        let mut triggers = Vec::with_capacity(pairs.len());
        for (key, bytes) in pairs {
            let name_bytes = key.get(prefix.len()..).ok_or_else(|| {
                SchemaError::CorruptCatalog("invalid trigger catalog key".to_string())
            })?;
            let name = std::str::from_utf8(name_bytes).map_err(|_| {
                SchemaError::CorruptCatalog("invalid trigger name UTF-8".to_string())
            })?;
            let def = decode_trigger_def(&bytes)?;
            if def.name != name {
                return Err(SchemaError::CorruptCatalog(format!(
                    "trigger catalog key/name mismatch: key \"{name}\" contains \"{}\"",
                    def.name
                )));
            }
            triggers.push(def);
        }
        Ok(triggers)
    }

    pub fn list_triggers_for_table(
        &self,
        table: &str,
        event: TriggerEvent,
    ) -> Result<Vec<TriggerDef>, SchemaError> {
        Ok(self
            .list_triggers()?
            .into_iter()
            .filter(|t| t.table == table && t.event == event)
            .collect())
    }

    pub fn create_trigger(
        &mut self,
        def: TriggerDef,
        replace: bool,
        if_not_exists: bool,
    ) -> Result<(), SchemaError> {
        self.get_table(&def.table)?;
        let existed = self.store.get(&catalog_trigger_key(&def.name))?.is_some();
        if existed && !replace {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::TriggerAlreadyExists(def.name));
        }
        let mut batch = WriteBatch::new();
        batch.put(catalog_trigger_key(&def.name), encode_trigger_def(&def));
        self.store.apply_batch_owned(batch)?;
        self.has_triggers = true;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_trigger(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&catalog_trigger_key(name))?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::TriggerNotFound(name.to_string()));
        }
        let mut batch = WriteBatch::new();
        batch.delete(catalog_trigger_key(name));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub(crate) fn fire_triggers(
        &mut self,
        table: &str,
        event: TriggerEvent,
        old_row: Option<&[Value]>,
        new_row: Option<&[Value]>,
    ) -> Result<(), SchemaError> {
        if !self.has_triggers {
            return Ok(());
        }
        let triggers = self.list_triggers_for_table(table, event)?;
        if triggers.is_empty() {
            return Ok(());
        }
        if self.trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(SchemaError::TriggerRecursionExceeded(MAX_TRIGGER_DEPTH));
        }
        self.trigger_depth += 1;
        let result: Result<(), SchemaError> = (|| {
            let schema = self.get_table(table)?;
            for trigger in triggers {
                let body_sql = render_trigger_sql(&trigger, &schema, old_row, new_row)?;
                let filters = self.active_row_filters.clone();
                self.execute_sql_with_row_filters(&body_sql, &filters)?;
            }
            Ok(())
        })();
        self.trigger_depth -= 1;
        result
    }

    fn procedure_key(name: &str) -> Vec<u8> {
        let mut key = b"__cat:proc:".to_vec();
        key.extend_from_slice(name.as_bytes());
        key
    }

    pub fn create_procedure(
        &mut self,
        name: &str,
        body: &str,
        replace: bool,
        if_not_exists: bool,
    ) -> Result<(), SchemaError> {
        if body.trim().is_empty() {
            return Err(SchemaError::ParseError(
                "procedure body must not be empty".to_string(),
            ));
        }
        let existed = self.store.get(&Self::procedure_key(name))?.is_some();
        if existed && !replace {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::ParseError(format!(
                "procedure \"{name}\" already exists"
            )));
        }
        let mut batch = WriteBatch::new();
        batch.put(Self::procedure_key(name), body.as_bytes().to_vec());
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_procedure(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&Self::procedure_key(name))?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::ParseError(format!(
                "procedure \"{name}\" does not exist"
            )));
        }
        let mut batch = WriteBatch::new();
        batch.delete(Self::procedure_key(name));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn get_procedure(&self, name: &str) -> Result<Option<String>, SchemaError> {
        let Some(bytes) = self.store.get(&Self::procedure_key(name))? else {
            return Ok(None);
        };
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| SchemaError::CorruptCatalog("procedure body is not UTF-8".to_string()))
    }

    pub fn list_procedures(&self) -> Result<Vec<String>, SchemaError> {
        let entries = self.store.scan(b"__cat:proc:", b"__cat:proc;")?;
        let mut out = Vec::with_capacity(entries.len());
        for (key, _) in entries {
            out.push(
                String::from_utf8(key[b"__cat:proc:".len()..].to_vec())
                    .map_err(|_| SchemaError::CorruptCatalog("procedure name is not UTF-8".to_string()))?,
            );
        }
        Ok(out)
    }

    pub fn create_function(
        &mut self,
        def: FunctionDef,
        replace: bool,
        if_not_exists: bool,
    ) -> Result<(), SchemaError> {
        crate::sql::validate_function_def(&def)?;
        let existed = self.store.get(&catalog_function_key(&def.name))?.is_some();
        if existed && !replace {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::FunctionAlreadyExists(def.name));
        }
        let mut batch = WriteBatch::new();
        batch.put(catalog_function_key(&def.name), def.encode());
        self.store.apply_batch_owned(batch)?;
        self.has_functions = true;
        self.finish_write()?;
        Ok(())
    }

    pub fn drop_function(&mut self, name: &str, if_exists: bool) -> Result<(), SchemaError> {
        if self.store.get(&catalog_function_key(name))?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(SchemaError::FunctionNotFound(name.to_string()));
        }
        let mut batch = WriteBatch::new();
        batch.delete(catalog_function_key(name));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn get_function(&self, name: &str) -> Result<Option<FunctionDef>, SchemaError> {
        match self.store.get(&catalog_function_key(name))? {
            Some(bytes) => Ok(Some(FunctionDef::decode(&bytes)?)),
            None => Ok(None),
        }
    }

    pub fn list_functions(&self) -> Result<Vec<String>, SchemaError> {
        let (start, end) = catalog_function_bounds();
        let prefix = b"__cat:func:";
        let pairs = self.store.scan(&start, &end)?;
        let mut names = Vec::with_capacity(pairs.len());
        for (key, _) in pairs {
            let name_bytes = key.get(prefix.len()..).ok_or_else(|| {
                SchemaError::CorruptCatalog("invalid function catalog key".to_string())
            })?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| SchemaError::CorruptCatalog("invalid function name UTF-8".to_string()))?;
            names.push(name.to_string());
        }
        Ok(names)
    }

    pub(crate) fn all_functions_map(
        &self,
    ) -> Result<BTreeMap<String, FunctionDef>, SchemaError> {
        if !self.has_functions {
            return Ok(BTreeMap::new());
        }
        let (start, end) = catalog_function_bounds();
        let pairs = self.store.scan(&start, &end)?;
        let mut out = BTreeMap::new();
        for (_, raw) in pairs {
            let def = FunctionDef::decode(&raw)?;
            out.insert(def.name.clone(), def);
        }
        Ok(out)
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
        if column.generated.is_some() && column.default.is_some() {
            return Err(SchemaError::ParseError(format!(
                "generated column \"{}\" cannot have a DEFAULT",
                column.name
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
        if !column.nullable && column.default.is_none() && column.generated.is_none() {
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
        let is_generated = column.generated.is_some();
        let rewrite_rows = column.default.is_some() || is_generated;
        let new_col_idx = schema.columns.len();
        schema.columns.push(column);
        if is_generated {
            crate::sql::validate_generated_column(self, &schema, new_col_idx)?;
        }
        let meta = self.next_catalog_info(schema.clone())?;
        let mut batch = WriteBatch::new();
        if rewrite_rows {
            for mut row in old_rows {
                row.push(if is_generated {
                    Value::Null
                } else {
                    default_value.clone()
                });
                let row = if is_generated {
                    self.validate_and_coerce_row(&schema, row)?
                } else {
                    row
                };
                let encoded_pk = encode_pk_row(&schema, &row);
                batch.put(row_key(schema.id, &encoded_pk), encode_row(&row));
            }
        }
        batch.put(catalog_table_key(&schema.name), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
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
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(updated)
    }

    fn validate_foreign_key(
        &self,
        table: &str,
        columns: &[ColumnDef],
        fk: &ForeignKeyDef,
        self_schema: Option<&TableSchema>,
    ) -> Result<(), SchemaError> {
        let child_names: Vec<&str> = fk.all_columns().collect();
        let ref_names: Vec<&str> = fk.all_ref_columns().collect();
        if child_names.is_empty() || ref_names.is_empty() || child_names.len() != ref_names.len()
        {
            return Err(SchemaError::ParseError(format!(
                "foreign key column count mismatch on \"{table}\": {} referencing columns vs {} referenced columns",
                child_names.len(),
                ref_names.len()
            )));
        }
        let mut seen_child = BTreeSet::new();
        for name in &child_names {
            if !seen_child.insert(*name) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate column \"{name}\" in foreign key on \"{table}\""
                )));
            }
        }
        let mut seen_ref = BTreeSet::new();
        for name in &ref_names {
            if !seen_ref.insert(*name) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate referenced column \"{name}\" in foreign key on \"{table}\""
                )));
            }
        }
        let child_indices: Vec<usize> = child_names
            .iter()
            .map(|name| {
                columns
                    .iter()
                    .position(|c| c.name == *name)
                    .ok_or_else(|| SchemaError::ColumnNotFound((*name).to_string()))
            })
            .collect::<Result<_, _>>()?;
        let fetched_parent;
        let parent: &TableSchema = if fk.ref_table == table {
            match self_schema {
                Some(schema) => schema,
                None => {
                    fetched_parent = self.get_table(table)?;
                    &fetched_parent
                }
            }
        } else {
            fetched_parent = self.get_table(&fk.ref_table)?;
            &fetched_parent
        };
        let parent_indices: Vec<usize> = ref_names
            .iter()
            .map(|name| {
                parent
                    .column_index(name)
                    .ok_or_else(|| SchemaError::ColumnNotFound((*name).to_string()))
            })
            .collect::<Result<_, _>>()?;
        let mut sorted_parent_cols = parent_indices.clone();
        sorted_parent_cols.sort_unstable();
        let parent_unique = (parent_indices.len() == 1
            && parent_indices[0] == parent.pk_idx)
            || parent.indexes.iter().any(|idx| {
                if !idx.unique {
                    return false;
                }
                let mut idx_cols: Vec<usize> = idx.all_column_indices().collect();
                idx_cols.sort_unstable();
                idx_cols == sorted_parent_cols
            });
        if !parent_unique {
            return Err(SchemaError::ParseError(format!(
                "foreign key reference \"{}.({})\" must be PRIMARY KEY or UNIQUE",
                fk.ref_table,
                ref_names.join(", ")
            )));
        }
        for (&child_idx, &parent_idx) in child_indices.iter().zip(&parent_indices) {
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
                    table, columns[child_idx].name, fk.ref_table, parent.columns[parent_idx].name
                )));
            }
        }
        if fk.on_delete == FkAction::SetNull {
            for &child_idx in &child_indices {
                if !columns[child_idx].nullable {
                    return Err(SchemaError::ParseError(format!(
                        "ON DELETE SET NULL requires nullable column \"{}.{}\"",
                        table, columns[child_idx].name
                    )));
                }
            }
        }
        if fk.on_update == FkAction::SetNull {
            for &child_idx in &child_indices {
                if !columns[child_idx].nullable {
                    return Err(SchemaError::ParseError(format!(
                        "ON UPDATE SET NULL requires nullable column \"{}.{}\"",
                        table, columns[child_idx].name
                    )));
                }
            }
        }
        Ok(())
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
        self.validate_foreign_key(table, &schema.columns, &fk, Some(&schema))?;
        let mut updated = schema.clone();
        updated.foreign_keys.push(fk);
        for row in self.scan_schema_rows(&schema)? {
            self.validate_and_coerce_row(&updated, row)?;
        }
        let meta = self.next_catalog_info(updated.clone())?;
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key(&updated.name), updated.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.has_foreign_keys = true;
        self.store.apply_batch_owned(batch)?;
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
        self.ensure_no_mv_dependency_for_schema_change(
            table,
            &format!("drop column \"{column_name}\""),
        )?;
        if schema.valid_time.as_ref().is_some_and(|vt| {
            vt.from_column == column_name || vt.to_column == column_name
        }) {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": part of the VALID TIME period"
            )));
        }
        if schema.checks.iter().any(|c| c.column == column_name) {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": referenced by CHECK constraint"
            )));
        }
        if schema
            .foreign_keys
            .iter()
            .any(|fk| fk.all_columns().any(|c| c == column_name))
        {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": referenced by foreign key"
            )));
        }
        if crate::sql::generated_columns_reference(&schema, column_name)? {
            return Err(SchemaError::ParseError(format!(
                "cannot drop column \"{column_name}\": referenced by generated column"
            )));
        }
        for other in self.all_schemas()? {
            if other.name != table
                && other.foreign_keys.iter().any(|fk| {
                    fk.ref_table == table
                        && fk.all_ref_columns().any(|c| c == column_name)
                })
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
            .filter(|idx| idx.contains_column(col_idx))
            .cloned()
            .collect();
        for idx in &dropped_indexes {
            let (start, end) = index_scan_bounds(updated.id, idx.id, idx.unique);
            for (key, _) in self.store.scan(&start, &end)? {
                batch.delete(key);
            }
        }
        updated.indexes.retain(|idx| !idx.contains_column(col_idx));
        for idx in &mut updated.indexes {
            if idx.column_idx > col_idx {
                idx.column_idx -= 1;
            }
            for c in &mut idx.extra_column_indices {
                if *c > col_idx {
                    *c -= 1;
                }
            }
        }
        updated.columns.remove(col_idx);
        if updated.pk_idx > col_idx {
            updated.pk_idx -= 1;
        }
        for row in rows {
            let mut new_row = row.clone();
            new_row.remove(col_idx);
            let encoded_pk = encode_pk_row(&updated, &new_row);
            batch.put(row_key(updated.id, &encoded_pk), encode_row(&new_row));
        }
        if let Some(mut stats) = self.load_table_stats_by_schema(&schema)? {
            stats.columns.remove(column_name);
            batch.put(column_stats_key(schema.id), stats.encode());
        }
        let meta = self.next_catalog_info(updated.clone())?;
        batch.put(catalog_table_key(&updated.name), updated.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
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
        self.ensure_no_mv_dependency_for_schema_change(
            table,
            &format!("rename column \"{old_name}\""),
        )?;
        if crate::sql::generated_columns_reference(&original, old_name)? {
            return Err(SchemaError::ParseError(format!(
                "cannot rename column \"{old_name}\": referenced by generated column"
            )));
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
                    for col in &mut fk.extra_columns {
                        if col == old_name {
                            *col = new_name.to_string();
                        }
                    }
                }
                if let Some(vt) = &mut schema.valid_time {
                    if vt.from_column == old_name {
                        vt.from_column = new_name.to_string();
                    }
                    if vt.to_column == old_name {
                        vt.to_column = new_name.to_string();
                    }
                }
                changed_names.insert(schema.name.clone());
                updated_table = Some(schema.clone());
            } else {
                let mut changed = false;
                for fk in &mut schema.foreign_keys {
                    if fk.ref_table != table {
                        continue;
                    }
                    if fk.ref_column == old_name {
                        fk.ref_column = new_name.to_string();
                        changed = true;
                    }
                    for col in &mut fk.extra_ref_columns {
                        if col == old_name {
                            *col = new_name.to_string();
                            changed = true;
                        }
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
        let mvs = self.all_materialized_view_defs()?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: fingerprint_with_mvs(&schemas, &mvs),
        };
        let mut batch = WriteBatch::new();
        for schema in &schemas {
            if changed_names.contains(&schema.name) {
                batch.put(catalog_table_key(&schema.name), schema.encode());
            }
        }
        if let Some(mut stats) = self.load_table_stats_by_schema(&original)? {
            if let Some(mut col_stats) = stats.columns.remove(old_name) {
                col_stats.column = new_name.to_string();
                stats.columns.insert(new_name.to_string(), col_stats);
            }
            batch.put(column_stats_key(original.id), stats.encode());
        }
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(updated_table)
    }

    pub fn truncate_table(&mut self, table: &str) -> Result<u64, SchemaError> {
        let schema = self.get_table(table)?;
        let rows = self.scan_schema_rows(&schema)?;
        let count = rows.len() as u64;
        if rows.is_empty() {
            let mut batch = WriteBatch::new();
            batch.put(table_stats_key(schema.id), 0u64.to_le_bytes().to_vec());
            batch.delete(column_stats_key(schema.id));
            self.store.apply_batch_owned(batch)?;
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
        self.ensure_mv_dependencies_not_referencing(table)?;
        for child in self.all_schemas()? {
            if child.name == table {
                continue;
            }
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
            let encoded_pk = encode_pk_row(&schema, row);
            batch.delete(row_key(schema.id, &encoded_pk));
            for idx in &schema.indexes {
                if idx.unique {
                    if let Some(uk) = unique_key_for_row(&schema, idx, row) {
                        batch.delete(uk);
                    }
                } else {
                    for key in non_unique_keys_for_row(&schema, idx, row, &encoded_pk) {
                        batch.delete(key);
                    }
                }
            }
        }
        batch.delete(table_stats_key(schema.id));
        batch.delete(column_stats_key(schema.id));
        let (history_start, history_end) = history_table_bounds(schema.id);
        batch.delete_range(history_start, history_end);
        let (index_start, index_end) = history_index_table_bounds(schema.id);
        batch.delete_range(index_start, index_end);
        batch.delete(history_pruned_key(schema.id));
        batch.delete(catalog_table_key(table));
        for trigger in self.list_triggers()? {
            if trigger.table == table {
                batch.delete(catalog_trigger_key(&trigger.name));
            }
        }
        let remaining: Vec<TableSchema> = self
            .all_schemas()?
            .into_iter()
            .filter(|s| s.name != table)
            .collect();
        let previous = self.stored_catalog_info()?.map_or(0, |i| i.schema_version);
        let schema_version = previous.checked_add(1).ok_or_else(|| {
            SchemaError::CorruptCatalog("schema version overflow".to_string())
        })?;
        let mvs = self.all_materialized_view_defs()?;
        let meta = CatalogInfo {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version,
            fingerprint: fingerprint_with_mvs(&remaining, &mvs),
        };
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    fn partition_parent_key(name: &str) -> Vec<u8> {
        let mut key = b"__cat:part:".to_vec();
        key.extend_from_slice(name.as_bytes());
        key
    }

    fn partition_child_key(name: &str) -> Vec<u8> {
        let mut key = b"__cat:partc:".to_vec();
        key.extend_from_slice(name.as_bytes());
        key
    }

    fn encode_partition_bound(bound: &PartitionBound) -> Vec<u8> {
        let mut out = Vec::new();
        match bound {
            PartitionBound::Range { from, to } => {
                out.push(0);
                for tuple in [from, to] {
                    match tuple {
                        None => out.push(0),
                        Some(values) => {
                            out.push(1);
                            out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                            for value in values {
                                let encoded = crate::codec::encode_row(std::slice::from_ref(value));
                                out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
                                out.extend_from_slice(&encoded);
                            }
                        }
                    }
                }
            }
            PartitionBound::List(rows) => {
                out.push(1);
                out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
                for values in rows {
                    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                    for value in values {
                        let encoded = crate::codec::encode_row(std::slice::from_ref(value));
                        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
                        out.extend_from_slice(&encoded);
                    }
                }
            }
            PartitionBound::Hash { modulus, remainder } => {
                out.push(2);
                out.extend_from_slice(&modulus.to_le_bytes());
                out.extend_from_slice(&remainder.to_le_bytes());
            }
        }
        out
    }

    fn decode_partition_bound(bytes: &[u8]) -> Result<PartitionBound, SchemaError> {
        let bad = || SchemaError::CorruptCatalog("corrupt partition bound".to_string());
        let tag = *bytes.first().ok_or_else(bad)?;
        let mut pos = 1usize;
        fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, SchemaError> {
            if *pos + 4 > bytes.len() {
                return Err(SchemaError::CorruptCatalog("corrupt partition bound".to_string()));
            }
            let v = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().unwrap());
            *pos += 4;
            Ok(v)
        }
        fn read_tuple(bytes: &[u8], pos: &mut usize, opt: bool) -> Result<Option<Vec<Value>>, SchemaError> {
            if opt {
                let present = *bytes.get(*pos).ok_or_else(|| {
                    SchemaError::CorruptCatalog("corrupt partition bound".to_string())
                })?;
                *pos += 1;
                if present == 0 {
                    return Ok(None);
                }
            }
            let count = read_u32(bytes, pos)? as usize;
            let mut values = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                let len = read_u32(bytes, pos)? as usize;
                if *pos + len > bytes.len() {
                    return Err(SchemaError::CorruptCatalog("corrupt partition bound".to_string()));
                }
                let mut row = crate::codec::decode_row(&bytes[*pos..*pos + len])?;
                *pos += len;
                if let Some(v) = row.pop() {
                    values.push(v);
                }
            }
            Ok(Some(values))
        }
        let bound = match tag {
            0 => {
                let from = read_tuple(bytes, &mut pos, true)?;
                let to = read_tuple(bytes, &mut pos, true)?;
                PartitionBound::Range { from, to }
            }
            1 => {
                let count = read_u32(bytes, &mut pos)? as usize;
                let mut rows = Vec::with_capacity(count.min(4096));
                for _ in 0..count {
                    if let Some(tuple) = read_tuple(bytes, &mut pos, false)? {
                        rows.push(tuple);
                    }
                }
                PartitionBound::List(rows)
            }
            2 => {
                let modulus = read_u32(bytes, &mut pos)?;
                let remainder = read_u32(bytes, &mut pos)?;
                PartitionBound::Hash { modulus, remainder }
            }
            _ => return Err(bad()),
        };
        Ok(bound)
    }

    pub fn mark_partitioned_table(
        &mut self,
        table: &str,
        strategy: PartitionStrategy,
        columns: &[String],
    ) -> Result<(), SchemaError> {
        let schema = self.get_table(table)?;
        if columns.is_empty() {
            return Err(SchemaError::ParseError(
                "partition key requires at least one column".to_string(),
            ));
        }
        for column in columns {
            if schema.column_index(column).is_none() {
                return Err(SchemaError::ColumnNotFound(column.clone()));
            }
        }
        let tag = match strategy {
            PartitionStrategy::Range => b'R',
            PartitionStrategy::List => b'L',
            PartitionStrategy::Hash => b'H',
        };
        let mut value = vec![tag];
        value.extend_from_slice(&(columns.len() as u32).to_le_bytes());
        for column in columns {
            value.extend_from_slice(&(column.len() as u32).to_le_bytes());
            value.extend_from_slice(column.as_bytes());
        }
        let mut batch = WriteBatch::new();
        batch.put(Self::partition_parent_key(table), value);
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn partition_parent(
        &self,
        table: &str,
    ) -> Result<Option<(PartitionStrategy, Vec<String>)>, SchemaError> {
        let Some(bytes) = self.store.get(&Self::partition_parent_key(table))? else {
            return Ok(None);
        };
        if bytes.len() < 5 {
            return Err(SchemaError::CorruptCatalog("corrupt partition parent".to_string()));
        }
        let strategy = match bytes[0] {
            b'R' => PartitionStrategy::Range,
            b'L' => PartitionStrategy::List,
            b'H' => PartitionStrategy::Hash,
            _ => return Err(SchemaError::CorruptCatalog("unknown partition strategy".to_string())),
        };
        let count = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let mut pos = 5usize;
        let mut columns = Vec::with_capacity(count.min(64));
        for _ in 0..count {
            if pos + 4 > bytes.len() {
                return Err(SchemaError::CorruptCatalog("corrupt partition parent".to_string()));
            }
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + len > bytes.len() {
                return Err(SchemaError::CorruptCatalog("corrupt partition parent".to_string()));
            }
            columns.push(
                String::from_utf8(bytes[pos..pos + len].to_vec())
                    .map_err(|_| SchemaError::CorruptCatalog("corrupt partition column".to_string()))?,
            );
            pos += len;
        }
        Ok(Some((strategy, columns)))
    }

    pub fn create_partition(
        &mut self,
        child: &str,
        parent: &str,
        bound: PartitionBound,
        if_not_exists: bool,
    ) -> Result<TableSchema, SchemaError> {
        let Some((strategy, _)) = self.partition_parent(parent)? else {
            return Err(SchemaError::ParseError(format!(
                "table \"{parent}\" is not partitioned"
            )));
        };
        let parent_schema = self.get_table(parent)?;
        let child_schema = if self.store.get(&catalog_table_key(child))?.is_some() {
            if if_not_exists {
                self.get_table(child)?
            } else {
                return Err(SchemaError::TableAlreadyExists(child.to_string()));
            }
        } else {
            self.create_table(child, parent_schema.columns.clone(), if_not_exists)?
        };
        let mut value = Vec::new();
        value.extend_from_slice(&(parent.len() as u16).to_le_bytes());
        value.extend_from_slice(parent.as_bytes());
        value.push(match strategy {
            PartitionStrategy::Range => b'R',
            PartitionStrategy::List => b'L',
            PartitionStrategy::Hash => b'H',
        });
        value.extend_from_slice(&Self::encode_partition_bound(&bound));
        let mut batch = WriteBatch::new();
        batch.put(Self::partition_child_key(child), value);
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(child_schema)
    }

    pub fn attach_partition(
        &mut self,
        parent: &str,
        child: &str,
        bound: PartitionBound,
    ) -> Result<(), SchemaError> {
        let Some((strategy, _)) = self.partition_parent(parent)? else {
            return Err(SchemaError::ParseError(format!(
                "table \"{parent}\" is not partitioned"
            )));
        };
        let parent_schema = self.get_table(parent)?;
        let child_schema = self.get_table(child)?;
        if parent_schema.columns.len() != child_schema.columns.len() {
            return Err(SchemaError::ParseError(format!(
                "partition \"{child}\" column count does not match parent \"{parent}\""
            )));
        }
        let mut value = Vec::new();
        value.extend_from_slice(&(parent.len() as u16).to_le_bytes());
        value.extend_from_slice(parent.as_bytes());
        value.push(match strategy {
            PartitionStrategy::Range => b'R',
            PartitionStrategy::List => b'L',
            PartitionStrategy::Hash => b'H',
        });
        value.extend_from_slice(&Self::encode_partition_bound(&bound));
        let mut batch = WriteBatch::new();
        batch.put(Self::partition_child_key(child), value);
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn detach_partition(&mut self, parent: &str, child: &str) -> Result<(), SchemaError> {
        let Some(attached_parent) = self.partition_child_of(child)? else {
            return Err(SchemaError::ParseError(format!(
                "table \"{child}\" is not a partition"
            )));
        };
        if attached_parent != parent {
            return Err(SchemaError::ParseError(format!(
                "table \"{child}\" is not a partition of \"{parent}\""
            )));
        }
        let mut batch = WriteBatch::new();
        batch.delete(Self::partition_child_key(child));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    pub fn partition_children(
        &self,
        parent: &str,
    ) -> Result<Vec<(String, PartitionBound)>, SchemaError> {
        let entries = self.store.scan(b"__cat:partc:", b"__cat:partc;")?;
        let mut out = Vec::new();
        for (key, value) in entries {
            if value.len() < 3 {
                continue;
            }
            let plen = u16::from_le_bytes(value[0..2].try_into().unwrap()) as usize;
            if value.len() < 3 + plen {
                continue;
            }
            if &value[2..2 + plen] != parent.as_bytes() {
                continue;
            }
            let child = String::from_utf8(key[b"__cat:partc:".len()..].to_vec())
                .map_err(|_| SchemaError::CorruptCatalog("corrupt partition child name".to_string()))?;
            let bound = Self::decode_partition_bound(&value[3 + plen..])?;
            out.push((child, bound));
        }
        Ok(out)
    }

    pub fn partition_child_of(&self, table: &str) -> Result<Option<String>, SchemaError> {
        let Some(value) = self.store.get(&Self::partition_child_key(table))? else {
            return Ok(None);
        };
        if value.len() < 2 {
            return Err(SchemaError::CorruptCatalog("corrupt partition child".to_string()));
        }
        let plen = u16::from_le_bytes(value[0..2].try_into().unwrap()) as usize;
        if value.len() < 2 + plen {
            return Err(SchemaError::CorruptCatalog("corrupt partition child".to_string()));
        }
        Ok(Some(String::from_utf8(value[2..2 + plen].to_vec()).map_err(|_| {
            SchemaError::CorruptCatalog("corrupt partition child parent".to_string())
        })?))
    }

    pub fn create_index(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        self.create_index_with_path(
            table,
            index_name,
            column_name,
            None,
            None,
            None,
            false,
            unique,
            if_not_exists,
        )
    }

    /// Creates an index with an optional explicit leading-column collation.
    pub fn create_index_with_collation(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        collation: Option<TextCollation>,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        self.create_index_with_path(
            table,
            index_name,
            column_name,
            None,
            None,
            collation,
            false,
            unique,
            if_not_exists,
        )
    }

    pub fn create_jsonb_path_index(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        path: &str,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        if path.is_empty() {
            return Err(SchemaError::ParseError(
                "JSONB index path must not be empty".to_string(),
            ));
        }
        self.create_index_with_path(
            table,
            index_name,
            column_name,
            Some(path.to_string()),
            None,
            None,
            false,
            unique,
            if_not_exists,
        )
    }

    pub fn create_zone_map_index(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        self.create_index_with_path(
            table,
            index_name,
            column_name,
            None,
            None,
            None,
            true,
            false,
            if_not_exists,
        )
    }

    pub fn create_expression_index(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        func: &str,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<IndexDef, SchemaError> {
        if !matches!(func, "lower" | "upper") {
            return Err(SchemaError::ParseError(format!(
                "unsupported index expression function '{func}' (supported: lower, upper)"
            )));
        }
        self.create_index_with_path(
            table,
            index_name,
            column_name,
            None,
            Some(func.to_string()),
            None,
            false,
            unique,
            if_not_exists,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn create_index_with_path(
        &mut self,
        table: &str,
        index_name: &str,
        column_name: &str,
        jsonb_path: Option<String>,
        expr_func: Option<String>,
        collation: Option<TextCollation>,
        zone_map: bool,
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
        if jsonb_path.is_some() && schema.columns[col_idx].col_type != ColumnType::Jsonb {
            return Err(SchemaError::TypeMismatch {
                expected: ColumnType::Jsonb,
                got: format!("{:?}", schema.columns[col_idx].col_type),
            });
        }
        if zone_map && (unique || jsonb_path.is_some() || expr_func.is_some()) {
            return Err(SchemaError::ParseError(
                "zone-map indexes must be non-unique single-column indexes".to_string(),
            ));
        }
        if collation.is_some()
            && (zone_map || jsonb_path.is_some() || expr_func.is_some())
        {
            return Err(SchemaError::ParseError(
                "COLLATE index specifications only support plain column indexes".to_string(),
            ));
        }
        if unique && schema.columns[col_idx].col_type == ColumnType::Array {
            return Err(SchemaError::ParseError(
                "unique multikey array indexes are not supported".to_string(),
            ));
        }

        if expr_func.is_some() && schema.columns[col_idx].col_type != ColumnType::Text {
            return Err(SchemaError::TypeMismatch {
                expected: ColumnType::Text,
                got: format!("{:?}", schema.columns[col_idx].col_type),
            });
        }
        let idx_def = IndexDef {
            id: schema.next_index_id,
            name: index_name.to_string(),
            column_idx: col_idx,
            extra_column_indices: Vec::new(),
            unique,
            jsonb_path,
            expr_func,
            zone_map,
            collation,
        };
        schema.next_index_id = schema
            .next_index_id
            .checked_add(1)
            .ok_or_else(|| SchemaError::CorruptCatalog("index id overflow".to_string()))?;

        let existing_rows = self.scan_schema_rows(&schema)?;
        let mut batch = WriteBatch::new();
        let mut seen_unique: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        for row in existing_rows {
            if idx_def.unique {
                if let Some(uk) = unique_key_for_row(&schema, &idx_def, &row) {
                    let value_key = unique_key_value_for_row(&schema, &idx_def, &row)
                        .unwrap_or_else(|| uk.clone());
                    let logical_pk = encode_pk_value(&schema, &row[schema.pk_idx]);
                    match seen_unique.get(&value_key) {
                        Some(existing) if existing != &logical_pk => {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx_def.name.clone(),
                            });
                        }
                        Some(_) => {}
                        None => {
                            seen_unique.insert(value_key, logical_pk);
                        }
                    }
                    let encoded_pk = encode_pk_row(&schema, &row);
                    batch.put(uk, encoded_pk);
                }
            } else {
                for key in non_unique_keys_for_row(
                    &schema,
                    &idx_def,
                    &row,
                    &encode_pk_row(&schema, &row),
                ) {
                    batch.put(key, Vec::new());
                }
            }
        }

        schema.indexes.push(idx_def.clone());
        let meta = self.next_catalog_info(schema.clone())?;
        batch.put(catalog_table_key(&schema.name), schema.encode());
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        self.store.apply_batch_owned(batch)?;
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
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(())
    }

    fn foreign_key_parent_exists_in(
        &self,
        fk: &ForeignKeyDef,
        parent: &TableSchema,
        values: &[Value],
    ) -> Result<bool, SchemaError> {
        let parent_indices =
            resolve_fk_columns(parent, fk.all_ref_columns(), true)?;
        if parent_indices.len() != values.len() {
            return Err(SchemaError::CorruptCatalog(format!(
                "foreign key \"{}\" value count mismatch",
                fk.name
            )));
        }
        let mut coerced = Vec::with_capacity(values.len());
        for (value, &parent_idx) in values.iter().zip(&parent_indices) {
            coerced.push(value.coerce_for_column(parent.columns[parent_idx].col_type)?);
        }
        if parent_indices.len() == 1 {
            let parent_idx = parent_indices[0];
            let value = &coerced[0];
            if parent_idx == parent.pk_idx {
                return Ok(self.get_by_pk_by_schema(parent, value)?.is_some());
            }
            if let Some(idx) = parent.index_for_column(parent_idx) {
                if idx.unique {
                    let index_collation = effective_index_collation(parent, idx, 0);
                    let parent_collation = parent.columns[parent_idx].collation;
                    // Index lookup is a safe superset only when the index folds at least
                    // as coarsely as the parent column's default collation.
                    let covers = match (index_collation, parent_collation) {
                        (TextCollation::Binary, TextCollation::Binary) => true,
                        (TextCollation::NoCase, TextCollation::Binary)
                        | (TextCollation::NoCase, TextCollation::NoCase) => true,
                        (TextCollation::UnicodeNoCase, _) => true,
                        _ => false,
                    };
                    if covers {
                        let rows = self.lookup_by_index_by_schema(parent, idx.id, value)?;
                        return Ok(rows.iter().any(|row| {
                            cmp_values_collated(&row[parent_idx], value, parent_collation)
                                == std::cmp::Ordering::Equal
                        }));
                    }
                }
            }
        }
        for row in self.scan_schema_rows(parent)? {
            let tuple: Vec<Value> = parent_indices
                .iter()
                .map(|&idx| row[idx].clone())
                .collect();
            if fk_tuples_equal(parent, &parent_indices, &coerced, &tuple) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn plan_delete_actions(
        &self,
        table: &str,
        parent_schema: &TableSchema,
        rows: &[Vec<Value>],
    ) -> Result<
        (
            BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>>,
            BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>>,
        ),
        SchemaError,
    > {
        let mut deletes: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>> = BTreeMap::new();
        let mut set_nulls: BTreeMap<String, BTreeMap<Vec<u8>, Vec<Value>>> = BTreeMap::new();
        let mut queue: Vec<(String, Vec<Value>)> = Vec::new();
        for row in rows {
            let pk = encode_pk_row(parent_schema, &row);
            deletes.entry(table.to_string()).or_default().insert(pk, row.clone());
            queue.push((table.to_string(), row.clone()));
        }
        if !self.has_foreign_keys {
            return Ok((deletes, set_nulls));
        }
        let schemas = self.all_schemas()?;
        let schemas_by_name: BTreeMap<&str, &TableSchema> = schemas
            .iter()
            .map(|schema| (schema.name.as_str(), schema))
            .collect();
        let mut processed: BTreeSet<(String, Vec<u8>)> = BTreeSet::new();
        while let Some((deleted_table, deleted_row)) = queue.pop() {
            let deleted_schema = schemas_by_name.get(deleted_table.as_str()).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{deleted_table}\" missing during cascade planning"
                ))
            })?;
            let deleted_pk = encode_pk_row(deleted_schema, &deleted_row);
            if !processed.insert((deleted_table.clone(), deleted_pk)) {
                continue;
            }
            for child in &schemas {
                for fk in &child.foreign_keys {
                    if fk.ref_table != deleted_table {
                        continue;
                    }
                    let parent_indices =
                        resolve_fk_columns(deleted_schema, fk.all_ref_columns(), true)?;
                    let parent_tuple: Vec<Value> = parent_indices
                        .iter()
                        .map(|&idx| deleted_row[idx].clone())
                        .collect();
                    if parent_tuple.iter().any(Value::is_null) {
                        continue;
                    }
                    let child_indices =
                        resolve_fk_columns(child, fk.all_columns(), true)?;
                    for child_row in self.scan_schema_rows(child)? {
                        let child_tuple: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| child_row[idx].clone())
                            .collect();
                        if child_tuple.iter().any(Value::is_null)
                            || !fk_tuples_equal(
                                deleted_schema,
                                &parent_indices,
                                &child_tuple,
                                &parent_tuple,
                            )
                        {
                            continue;
                        }
                        let child_pk = encode_pk_row(child, &child_row);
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
                                for &child_idx in &child_indices {
                                    updated[child_idx] = Value::Null;
                                }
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
            let pk = encode_pk_row(schema, &row);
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
        assignments: &[(usize, Value)],
        plan: &mut BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>,
        transitions: &mut Vec<(String, Vec<Value>, Vec<Value>)>,
    ) -> Result<(), SchemaError> {
        let key = (schema.name.clone(), orig_pk.to_vec());
        let old_row = plan
            .get(&key)
            .map(|(old, _)| old.clone())
            .unwrap_or_else(|| current_row.to_vec());
        let mut candidate = current_row.to_vec();
        for (col_idx, value) in assignments {
            candidate[*col_idx] = value.clone();
        }
        let new_row = self.validate_row_constraints(schema, candidate)?;
        let unchanged = current_row
            .iter()
            .zip(&new_row)
            .all(|(before, after)| cmp_value(before, after) == std::cmp::Ordering::Equal);
        if unchanged {
            return Ok(());
        }
        plan.insert(key, (old_row, new_row.clone()));
        transitions.push((schema.name.clone(), current_row.to_vec(), new_row));
        Ok(())
    }

    fn table_referenced_by_foreign_key(&self, table: &str) -> Result<bool, SchemaError> {
        if !self.has_foreign_keys {
            return Ok(false);
        }
        for schema in self.all_schemas()? {
            if schema.foreign_keys.iter().any(|fk| fk.ref_table == table) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn plan_update_actions_fast(
        &self,
        schema: &TableSchema,
        updates: Vec<(Vec<Value>, Vec<Value>)>,
    ) -> Result<BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>, SchemaError> {
        for idx in schema.indexes.iter().filter(|idx| idx.unique) {
            let mut any_changed = false;
            let mut updated_new_keys: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
            for (old_row, new_row) in &updates {
                let pk = encode_pk_row(schema, &old_row);
                let old_key = unique_key_for_row(schema, idx, old_row);
                let new_key = unique_key_for_row(schema, idx, new_row);
                if old_key != new_key {
                    any_changed = true;
                }
                updated_new_keys.insert(pk, new_key);
            }
            if !any_changed {
                continue;
            }
            let mut seen_new: BTreeSet<Vec<u8>> = BTreeSet::new();
            for (old_row, new_row) in &updates {
                let old_key = unique_key_for_row(schema, idx, old_row);
                let Some(new_key) = unique_key_for_row(schema, idx, new_row) else {
                    continue;
                };
                if old_key.as_ref() == Some(&new_key) {
                    continue;
                }
                if !seen_new.insert(new_key.clone()) {
                    return Err(SchemaError::UniqueViolation {
                        table: schema.name.clone(),
                        index: idx.name.clone(),
                    });
                }
                let pk = encode_pk_row(schema, &old_row);
                if let Some(existing_pk) = self.store.get(&new_key)? {
                    if existing_pk != pk {
                        let freed = updated_new_keys
                            .get(&existing_pk)
                            .is_some_and(|other| other.as_deref() != Some(new_key.as_slice()));
                        if !freed {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx.name.clone(),
                            });
                        }
                    }
                }
            }
        }
        let mut plan = BTreeMap::new();
        for (old_row, new_row) in updates {
            let pk = encode_pk_row(schema, &old_row);
            plan.insert((schema.name.clone(), pk), (old_row, new_row));
        }
        Ok(plan)
    }

    fn plan_update_actions(
        &self,
        table: &str,
        root_schema: &TableSchema,
        updates: Vec<(Vec<Value>, Vec<Value>)>,
    ) -> Result<BTreeMap<(String, Vec<u8>), (Vec<Value>, Vec<Value>)>, SchemaError> {
        if root_schema.foreign_keys.is_empty()
            && !self.table_referenced_by_foreign_key(table)?
        {
            let mut validated = Vec::with_capacity(updates.len());
            let mut old_pks = BTreeSet::new();
            let mut fast_eligible = true;
            for (old_row, new_raw) in updates {
                let new_row = self.validate_row_constraints(root_schema, new_raw)?;
                let old_pk = encode_pk_row(root_schema, &old_row);
                let new_pk = encode_pk_row(root_schema, &new_row);
                if old_pk != new_pk || !old_pks.insert(old_pk) {
                    fast_eligible = false;
                }
                validated.push((old_row, new_row));
            }
            if fast_eligible {
                return self.plan_update_actions_fast(root_schema, validated);
            }
            return self.plan_update_actions_full(table, validated);
        }
        self.plan_update_actions_full(table, updates)
    }

    fn plan_update_actions_full(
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
            let old_pk = encode_pk_row(root_schema, &old_row);
            plan.insert((table.to_string(), old_pk), (old_row.clone(), new_row.clone()));
            transitions.push((table.to_string(), old_row, new_row));
        }

        let mut restrict_checks: Vec<(String, Vec<usize>, Vec<Value>, String)> = Vec::new();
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
                    let parent_indices =
                        resolve_fk_columns(parent_schema, fk.all_ref_columns(), true)?;
                    let child_indices =
                        resolve_fk_columns(child_schema, fk.all_columns(), true)?;
                    let old_parent_tuple: Vec<Value> = parent_indices
                        .iter()
                        .map(|&idx| before[idx].clone())
                        .collect();
                    if old_parent_tuple.iter().any(Value::is_null) {
                        continue;
                    }
                    let new_parent_tuple: Vec<Value> = parent_indices
                        .iter()
                        .map(|&idx| after[idx].clone())
                        .collect();
                    if fk_tuples_equal(
                        parent_schema,
                        &parent_indices,
                        &old_parent_tuple,
                        &new_parent_tuple,
                    ) {
                        continue;
                    }
                    let child_rows = self.effective_rows_with_plan(child_schema, &plan)?;
                    for (child_pk, child_row) in child_rows {
                        let child_tuple: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| child_row[idx].clone())
                            .collect();
                        if child_tuple.iter().any(Value::is_null)
                            || !fk_tuples_equal(
                                parent_schema,
                                &parent_indices,
                                &child_tuple,
                                &old_parent_tuple,
                            )
                        {
                            continue;
                        }
                        match fk.on_update {
                            FkAction::Restrict => {
                                restrict_checks.push((
                                    child_schema.name.clone(),
                                    child_indices.clone(),
                                    old_parent_tuple.clone(),
                                    fk.name.clone(),
                                ));
                            }
                            FkAction::Cascade => {
                                let mut assignments = Vec::with_capacity(child_indices.len());
                                for (&child_idx, new_value) in
                                    child_indices.iter().zip(&new_parent_tuple)
                                {
                                    let target = new_value.coerce_for_column(
                                        child_schema.columns[child_idx].col_type,
                                    )?;
                                    assignments.push((child_idx, target));
                                }
                                self.apply_planned_update(
                                    child_schema,
                                    &child_pk,
                                    &child_row,
                                    &assignments,
                                    &mut plan,
                                    &mut transitions,
                                )?;
                            }
                            FkAction::SetNull => {
                                let assignments: Vec<(usize, Value)> = child_indices
                                    .iter()
                                    .map(|&idx| (idx, Value::Null))
                                    .collect();
                                self.apply_planned_update(
                                    child_schema,
                                    &child_pk,
                                    &child_row,
                                    &assignments,
                                    &mut plan,
                                    &mut transitions,
                                )?;
                            }
                        }
                    }
                }
            }
        }

        for (child_table, child_indices, old_tuple, constraint) in restrict_checks {
            let child_schema = schemas_by_name.get(&child_table).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{child_table}\" missing during update planning"
                ))
            })?;
            for (_, child_row) in self.effective_rows_with_plan(child_schema, &plan)? {
                let child_tuple: Vec<Value> = child_indices
                    .iter()
                    .map(|&idx| child_row[idx].clone())
                    .collect();
                if !child_tuple.iter().any(Value::is_null)
                    && fk_tuples_equal(
                        schemas_by_name
                            .get(&child_table)
                            .expect("child schema exists"),
                        &child_indices,
                        &child_tuple,
                        &old_tuple,
                    )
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
                let pk = encode_pk_row(schema, row);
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
                let mut seen_keys = BTreeSet::new();
                for row in &final_rows {
                    if let Some(key) = unique_key_for_row(schema, idx, row) {
                        if !seen_keys.insert(key) {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx.name.clone(),
                            });
                        }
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
                let child_indices = resolve_fk_columns(schema, fk.all_columns(), true)?;
                let child_tuple: Vec<Value> = child_indices
                    .iter()
                    .map(|&idx| new_row[idx].clone())
                    .collect();
                if child_tuple.iter().any(Value::is_null) {
                    continue;
                }
                let parent = schemas_by_name.get(&fk.ref_table).ok_or_else(|| {
                    SchemaError::TableNotFound(fk.ref_table.clone())
                })?;
                let parent_indices = resolve_fk_columns(parent, fk.all_ref_columns(), true)?;
                let coerced_tuple: Vec<Value> = child_tuple
                    .iter()
                    .zip(&parent_indices)
                    .map(|(value, &parent_idx)| {
                        value.coerce_for_column(parent.columns[parent_idx].col_type)
                    })
                    .collect::<Result<_, _>>()?;
                if !final_rows_cache.contains_key(&parent.name) {
                    let rows: Vec<Vec<Value>> = self
                        .effective_rows_with_plan(parent, &plan)?
                        .into_iter()
                        .map(|(_, row)| row)
                        .collect();
                    final_rows_cache.insert(parent.name.clone(), rows);
                }
                let parent_rows = final_rows_cache.get(&parent.name).unwrap();
                let exists = parent_rows.iter().any(|row| {
                    let parent_tuple: Vec<Value> = parent_indices
                        .iter()
                        .map(|&idx| row[idx].clone())
                        .collect();
                    fk_tuples_equal(parent, &parent_indices, &coerced_tuple, &parent_tuple)
                });
                if !exists {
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
            if col.generated.is_some() {
                coerced.push(Value::Null);
            } else {
                coerced.push(val.coerce_for_column_owned(col.col_type)?);
            }
        }
        if schema.columns.iter().any(|col| col.generated.is_some()) {
            crate::sql::compute_generated_columns(self, schema, &mut coerced)?;
        }
        for (v, col) in coerced.iter().zip(&schema.columns) {
            if v.is_null() && !col.nullable {
                return Err(SchemaError::NotNullViolation {
                    column: col.name.clone(),
                });
            }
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
            if !check
                .op
                .matches(cmp_values_collated(cell, &rhs, schema.columns[idx].collation))
            {
                return Err(SchemaError::CheckViolation {
                    table: schema.name.clone(),
                    constraint: check.name.clone(),
                });
            }
        }
        if let Some(valid_time) = &schema.valid_time {
            let from_idx = schema.column_index(&valid_time.from_column).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "VALID TIME FROM column \"{}\" is missing on table \"{}\"",
                    valid_time.from_column, schema.name
                ))
            })?;
            let to_idx = schema.column_index(&valid_time.to_column).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "VALID TIME TO column \"{}\" is missing on table \"{}\"",
                    valid_time.to_column, schema.name
                ))
            })?;
            let from = &coerced[from_idx];
            let to = &coerced[to_idx];
            if from.is_null() {
                return Err(SchemaError::NotNullViolation {
                    column: valid_time.from_column.clone(),
                });
            }
            if !to.is_null() && cmp_value(from, to) != std::cmp::Ordering::Less {
                return Err(SchemaError::CheckViolation {
                    table: schema.name.clone(),
                    constraint: "valid_time_interval".to_string(),
                });
            }
        }
        Ok(coerced)
    }

    fn validate_row_fast_in_place(
        schema: &TableSchema,
        values: &mut [Value],
    ) -> Result<(), SchemaError> {
        if values.len() != schema.columns.len() {
            return Err(SchemaError::ParseError(format!(
                "column count mismatch for \"{}\": expected {}, got {}",
                schema.name,
                schema.columns.len(),
                values.len()
            )));
        }
        for (val, col) in values.iter_mut().zip(&schema.columns) {
            if !val.matches_type(col.col_type) {
                let taken = std::mem::replace(val, Value::Null);
                *val = taken.coerce_for_column_owned(col.col_type)?;
            }
        }
        for (v, col) in values.iter().zip(&schema.columns) {
            if v.is_null() && !col.nullable {
                return Err(SchemaError::NotNullViolation {
                    column: col.name.clone(),
                });
            }
        }
        Ok(())
    }

    fn validate_and_coerce_row(
        &self,
        schema: &TableSchema,
        values: Vec<Value>,
    ) -> Result<Vec<Value>, SchemaError> {
        let mut parents = BTreeMap::new();
        self.validate_and_coerce_row_with_parents(schema, values, &mut parents)
    }

    fn validate_and_coerce_row_with_parents(
        &self,
        schema: &TableSchema,
        values: Vec<Value>,
        parents: &mut BTreeMap<String, TableSchema>,
    ) -> Result<Vec<Value>, SchemaError> {
        let coerced = self.validate_row_constraints(schema, values)?;
        self.validate_row_foreign_keys(schema, &coerced, parents, None)?;
        Ok(coerced)
    }

    fn validate_row_foreign_keys(
        &self,
        schema: &TableSchema,
        row: &[Value],
        parents: &mut BTreeMap<String, TableSchema>,
        self_batch: Option<&[Vec<Value>]>,
    ) -> Result<(), SchemaError> {
        for fk in &schema.foreign_keys {
            let child_indices = resolve_fk_columns(schema, fk.all_columns(), true)?;
            let child_tuple: Vec<Value> = child_indices
                .iter()
                .map(|&idx| row[idx].clone())
                .collect();
            if child_tuple.iter().any(Value::is_null) {
                continue;
            }
            if fk.ref_table == schema.name {
                let parent_indices =
                    resolve_fk_columns(schema, fk.all_ref_columns(), true)?;
                let coerced_tuple: Vec<Value> = child_tuple
                    .iter()
                    .zip(&parent_indices)
                    .map(|(value, &parent_idx)| {
                        value.coerce_for_column(schema.columns[parent_idx].col_type)
                    })
                    .collect::<Result<_, _>>()?;
                let in_batch = self_batch.is_some_and(|batch| {
                    batch.iter().any(|candidate| {
                        let tuple: Vec<Value> = parent_indices
                            .iter()
                            .map(|&idx| candidate[idx].clone())
                            .collect();
                        fk_tuples_equal(schema, &parent_indices, &coerced_tuple, &tuple)
                    })
                });
                if !in_batch
                    && !self.foreign_key_parent_exists_in(fk, schema, &child_tuple)?
                {
                    return Err(SchemaError::ForeignKeyViolation {
                        table: schema.name.clone(),
                        constraint: fk.name.clone(),
                    });
                }
                continue;
            }
            if !parents.contains_key(&fk.ref_table) {
                let parent = self.get_table(&fk.ref_table)?;
                parents.insert(fk.ref_table.clone(), parent);
            }
            let parent = &parents[&fk.ref_table];
            if !self.foreign_key_parent_exists_in(fk, parent, &child_tuple)? {
                return Err(SchemaError::ForeignKeyViolation {
                    table: schema.name.clone(),
                    constraint: fk.name.clone(),
                });
            }
        }
        Ok(())
    }

    pub fn insert_row(&mut self, table: &str, values: Vec<Value>) -> Result<(), SchemaError> {
        self.insert_rows(table, vec![values])
    }

    pub fn insert_rows(&mut self, table: &str, rows: Vec<Vec<Value>>) -> Result<(), SchemaError> {
        if rows.is_empty() {
            return Ok(());
        }
        let schema = self.get_table(table)?;
        self.insert_rows_with_schema(&schema, rows)
    }

    pub(crate) fn insert_rows_with_schema(
        &mut self,
        schema: &TableSchema,
        rows: Vec<Vec<Value>>,
    ) -> Result<(), SchemaError> {
        self.insert_rows_with_schema_plan(schema, rows, None)
    }

    pub(crate) fn insert_rows_with_schema_plan(
        &mut self,
        schema: &TableSchema,
        rows: Vec<Vec<Value>>,
        insert_plan: Option<(&[usize], &[u8])>,
    ) -> Result<(), SchemaError> {
        if rows.is_empty() {
            return Ok(());
        }
        let has_generated = schema.columns.iter().any(|col| col.generated.is_some());
        let fast_validation =
            !has_generated && schema.checks.is_empty() && schema.valid_time.is_none();
        let has_self_fk = schema
            .foreign_keys
            .iter()
            .any(|fk| fk.ref_table == schema.name);
        let coerced_rows = if !schema.foreign_keys.is_empty() {
            let mut parents = BTreeMap::new();
            let mut out = Vec::with_capacity(rows.len());
            if has_self_fk {
                for row in rows {
                    out.push(self.validate_row_constraints(schema, row)?);
                }
                for row in &out {
                    self.validate_row_foreign_keys(
                        schema,
                        row,
                        &mut parents,
                        Some(out.as_slice()),
                    )?;
                }
            } else {
                for row in rows {
                    out.push(
                        self.validate_and_coerce_row_with_parents(schema, row, &mut parents)?,
                    );
                }
            }
            out
        } else if fast_validation {
            let mut rows = rows;
            for row in &mut rows {
                Self::validate_row_fast_in_place(schema, row)?;
            }
            rows
        } else {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push(self.validate_row_constraints(schema, row)?);
            }
            out
        };

        let fallback_order: Vec<usize>;
        let fallback_names: Vec<u8>;
        let (value_order, value_names): (&[usize], &[u8]) = match insert_plan {
            Some(plan) => plan,
            None => {
                let mut order: Vec<usize> = (0..schema.columns.len()).collect();
                order.sort_by(|&a, &b| schema.columns[a].name.cmp(&schema.columns[b].name));
                fallback_names = crate::cdc::encode_insert_value_names(&schema.columns, &order);
                fallback_order = order;
                (&fallback_order, &fallback_names)
            }
        };
        self.ensure_temporal_unique_rows(schema, &BTreeSet::new(), &coerced_rows)?;
        self.lock_transaction_rows(schema, &coerced_rows)?;
        if coerced_rows.len() == 1 && self.store.transaction_active_for(self.current_session) {
            self.stage_single_row_insert_in_txn(schema, &coerced_rows[0], value_order, value_names)?;
            self.finish_write()?;
            self.fire_triggers(
                &schema.name,
                TriggerEvent::Insert,
                None,
                Some(&coerced_rows[0]),
            )?;
            return Ok(());
        }

        let estimated_bytes = coerced_rows
            .len()
            .saturating_mul(300 + schema.columns.len() * 32 + schema.indexes.len() * 84)
            .saturating_add(256);
        let mut batch = EncodedBatch::with_capacity(estimated_bytes);
        let temporal = schema.system_time.is_some();
        let history_seq = if temporal {
            let seq = self
                .current_history_seq()?
                .checked_add(1)
                .ok_or_else(|| SchemaError::CorruptCatalog("history sequence overflow".to_string()))?;
            batch
                .put(b"__cat:hseq", &seq.to_be_bytes())
                .map_err(SchemaError::Io)?;
            let time_key = history_time_key(seq);
            let time = self.next_history_time(seq)?;
            batch
                .put(&time_key, &time.to_be_bytes())
                .map_err(SchemaError::Io)?;
            Some(seq)
        } else {
            None
        };
        let (cdc_meta, cdc_first_seq, cdc_original_pruned, cdc_delete_through) =
            self.prepare_changes_begin(coerced_rows.len())?;
        let mut cdc_batch =
            EncodedBatch::with_capacity(coerced_rows.len().saturating_mul(240).saturating_add(32));
        let slots_len = coerced_rows
            .len()
            .saturating_mul(2)
            .next_power_of_two()
            .max(16);
        let mut pk_slots = vec![(usize::MAX, 0usize); slots_len];
        let mut pk_arena: Vec<u8> = Vec::with_capacity(coerced_rows.len() * 12);
        let mut rk_buf: Vec<u8> = Vec::with_capacity(40);
        let mut key_buf: Vec<u8> = Vec::with_capacity(40);
        let mut uk_buf: Vec<u8> = Vec::with_capacity(40);
        let mut row_buf: Vec<u8> = Vec::with_capacity(64);
        let mut value_buf: Vec<u8> = Vec::with_capacity(64);
        let mut cdc_value_buf: Vec<u8> = Vec::with_capacity(240);
        let mut batch_unique_keys: Vec<BTreeSet<Vec<u8>>> =
            vec![BTreeSet::new(); schema.indexes.len()];

        for (row_index, row) in coerced_rows.iter().enumerate() {
            crate::yield_hooks::check_rows(
                self.current_session,
                0,
                "insert_rows",
                0,
                row_index,
            )?;
            let pk_start = pk_arena.len();
            append_pk_row_into(&mut pk_arena, schema, row);
            let pk_end = pk_arena.len();
            let pk_len = pk_end - pk_start;
            rk_buf.clear();
            rk_buf.push(b'r');
            rk_buf.extend_from_slice(&schema.id.to_be_bytes());
            rk_buf.push(0x00);
            rk_buf.extend_from_slice(&pk_arena[pk_start..pk_end]);
            if pk_set_contains_or_insert(&mut pk_slots, &pk_arena, pk_start, pk_len)
                || self.store.get(&rk_buf)?.is_some()
            {
                return Err(SchemaError::PrimaryKeyViolation {
                    table: schema.name.clone(),
                });
            }

            for (pos, idx) in schema.indexes.iter().enumerate() {
                if idx.unique {
                    if unique_key_for_row_into(&mut uk_buf, schema, idx, row) {
                        if !batch_unique_keys[pos].insert(uk_buf.clone())
                            || self.store.get(&uk_buf)?.is_some()
                        {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx.name.clone(),
                            });
                        }
                        batch
                            .put(&uk_buf, &pk_arena[pk_start..pk_end])
                            .map_err(SchemaError::Io)?;
                    }
                } else {
                    for key in non_unique_keys_for_row(
                        schema,
                        idx,
                        row,
                        &pk_arena[pk_start..pk_end],
                    ) {
                        batch.put(&key, &[]).map_err(SchemaError::Io)?;
                    }
                }
            }

            encode_row_into(&mut row_buf, row);
            let seq = cdc_first_seq + row_index as u64;
            if seq > cdc_meta.pruned_through {
                key_buf.clear();
                key_buf.extend_from_slice(b"__cdc:log:");
                key_buf.extend_from_slice(&seq.to_be_bytes());
                crate::cdc::encode_insert_change_event_into(
                    &mut cdc_value_buf,
                    seq,
                    &schema.name,
                    schema.id,
                    &pk_arena[pk_start..pk_end],
                    row,
                    &row_buf,
                    value_order,
                    value_names,
                );
                cdc_batch
                    .put(&key_buf, &cdc_value_buf)
                    .map_err(SchemaError::Io)?;
            }
            batch.put(&rk_buf, &row_buf).map_err(SchemaError::Io)?;
            if let Some(history_seq) = history_seq {
                key_buf.clear();
                key_buf.push(b'h');
                key_buf.extend_from_slice(&schema.id.to_be_bytes());
                key_buf.extend_from_slice(&history_seq.to_be_bytes());
                key_buf.extend_from_slice(&pk_arena[pk_start..pk_end]);
                value_buf.clear();
                value_buf.push(1);
                value_buf.extend_from_slice(&row_buf);
                batch.put(&key_buf, &value_buf).map_err(SchemaError::Io)?;
                let index_key =
                    history_index_key(schema.id, &pk_arena[pk_start..pk_end], history_seq);
                batch.put(&index_key, &[]).map_err(SchemaError::Io)?;
            }
        }

        let current = self.table_row_count_by_schema(schema)?;
        let updated = current.saturating_add(coerced_rows.len() as u64);
        key_buf.clear();
        key_buf.extend_from_slice(b"__cat:stat:");
        key_buf.extend_from_slice(&schema.id.to_be_bytes());
        batch
            .put(&key_buf, &updated.to_le_bytes())
            .map_err(SchemaError::Io)?;
        key_buf.clear();
        key_buf.extend_from_slice(b"__cat:cstat:");
        key_buf.extend_from_slice(&schema.id.to_be_bytes());
        batch.delete(&key_buf).map_err(SchemaError::Io)?;
        if cdc_delete_through > cdc_original_pruned {
            for seq in (cdc_original_pruned + 1)..=cdc_delete_through {
                key_buf.clear();
                key_buf.extend_from_slice(b"__cdc:log:");
                key_buf.extend_from_slice(&seq.to_be_bytes());
                batch.delete(&key_buf).map_err(SchemaError::Io)?;
            }
        }
        batch.append(&cdc_batch).map_err(SchemaError::Io)?;
        let cdc_meta_value = encode_cdc_meta(&cdc_meta);
        batch
            .put(b"__cat:cdc:meta", &cdc_meta_value)
            .map_err(SchemaError::Io)?;
        self.store
            .apply_encoded_batch_owned(batch.into_payload())?;
        self.refresh_schema_cache_epoch();
        self.finish_write()?;
        self.prune_history_retention_for_schema(schema)?;
        for row in &coerced_rows {
            self.fire_triggers(&schema.name, TriggerEvent::Insert, None, Some(row))?;
        }
        Ok(())
    }

    fn stage_single_row_insert_in_txn(
        &mut self,
        schema: &TableSchema,
        row: &[Value],
        value_order: &[usize],
        value_names: &[u8],
    ) -> Result<(), SchemaError> {
        let session = self.current_session;
        let epoch = self.store.mutation_epoch();
        let mut meta_cache = match self.txn_meta_cache.take() {
            Some(cache) if cache.session == session && cache.epoch == epoch => cache,
            _ => TxnMetaCache {
                session,
                epoch,
                history_seq: self.current_history_seq()?,
                cdc_meta: self.cdc_meta_state()?,
                row_counts: BTreeMap::new(),
            },
        };
        let temporal = schema.system_time.is_some();
        let history_seq = if temporal {
            Some(
                meta_cache
                    .history_seq
                    .checked_add(1)
                    .ok_or_else(|| {
                        SchemaError::CorruptCatalog("history sequence overflow".to_string())
                    })?,
            )
        } else {
            None
        };
        let history_time = match history_seq {
            Some(seq) => Some(self.next_history_time(seq)?),
            None => None,
        };
        let (cdc_meta, cdc_first_seq, cdc_original_pruned, cdc_delete_through) =
            Self::advance_cdc_meta(meta_cache.cdc_meta, 1)?;

        let mut pk_buf = Vec::with_capacity(24);
        append_pk_row_into(&mut pk_buf, schema, row);
        let mut rk_buf = Vec::with_capacity(40);
        rk_buf.push(b'r');
        rk_buf.extend_from_slice(&schema.id.to_be_bytes());
        rk_buf.push(0x00);
        rk_buf.extend_from_slice(&pk_buf);
        if self.store.get(&rk_buf)?.is_some() {
            return Err(SchemaError::PrimaryKeyViolation {
                table: schema.name.clone(),
            });
        }

        let mut uk_buf = Vec::with_capacity(40);
        let mut key_buf = Vec::with_capacity(40);
        for idx in &schema.indexes {
            if idx.unique
                && unique_key_for_row_into(&mut uk_buf, schema, idx, row)
                && self.store.get(&uk_buf)?.is_some()
            {
                return Err(SchemaError::UniqueViolation {
                    table: schema.name.clone(),
                    index: idx.name.clone(),
                });
            }
        }

        let cached_row_count = meta_cache.row_counts.get(&schema.id).copied();
        let current = match cached_row_count {
            Some(count) => count,
            None => self.table_row_count_by_schema(schema)?,
        };
        let updated = current.saturating_add(1);
        let mut cdc_meta_buf = [0u8; CDC_META_SIZE];
        encode_cdc_meta_into(&cdc_meta, &mut cdc_meta_buf);
        let mut row_buf = Vec::with_capacity(64);
        encode_row_into(&mut row_buf, row);

        self.store
            .with_transaction_stage(session, |stage| {
                if let Some(history_seq) = history_seq {
                    stage.put(b"__cat:hseq", Some(&history_seq.to_be_bytes()));
                    let time_key = history_time_key(history_seq);
                    stage.put(
                        &time_key,
                        Some(&history_time.unwrap_or(self.sql_now_micros).to_be_bytes()),
                    );
                }
                for idx in &schema.indexes {
                    if idx.unique {
                        if unique_key_for_row_into(&mut uk_buf, schema, idx, row) {
                            stage.insert(&uk_buf, Some(&pk_buf));
                        }
                    } else {
                        for key in non_unique_keys_for_row(schema, idx, row, &pk_buf) {
                            stage.insert(&key, Some(&[]));
                        }
                    }
                }
                let seq = cdc_first_seq;
                if seq > cdc_meta.pruned_through {
                    key_buf.clear();
                    key_buf.extend_from_slice(b"__cdc:log:");
                    key_buf.extend_from_slice(&seq.to_be_bytes());
                    let mut cdc_value_buf = Vec::with_capacity(240);
                    crate::cdc::encode_insert_change_event_into(
                        &mut cdc_value_buf,
                        seq,
                        &schema.name,
                        schema.id,
                        &pk_buf,
                        row,
                        &row_buf,
                        value_order,
                        value_names,
                    );
                    stage.insert(&key_buf, Some(&cdc_value_buf));
                }
                stage.insert(&rk_buf, Some(&row_buf));
                if let Some(history_seq) = history_seq {
                    key_buf.clear();
                    key_buf.push(b'h');
                    key_buf.extend_from_slice(&schema.id.to_be_bytes());
                    key_buf.extend_from_slice(&history_seq.to_be_bytes());
                    key_buf.extend_from_slice(&pk_buf);
                    let mut value_buf = Vec::with_capacity(1 + row_buf.len());
                    value_buf.push(1);
                    value_buf.extend_from_slice(&row_buf);
                    stage.insert(&key_buf, Some(&value_buf));
                    let index_key = history_index_key(schema.id, &pk_buf, history_seq);
                    stage.insert(&index_key, Some(&[]));
                }
                key_buf.clear();
                key_buf.extend_from_slice(b"__cat:stat:");
                key_buf.extend_from_slice(&schema.id.to_be_bytes());
                stage.put(&key_buf, Some(&updated.to_le_bytes()));
                if cached_row_count.is_none() {
                    key_buf.clear();
                    key_buf.extend_from_slice(b"__cat:cstat:");
                    key_buf.extend_from_slice(&schema.id.to_be_bytes());
                    stage.put(&key_buf, None);
                }
                if cdc_delete_through > cdc_original_pruned {
                    for seq in (cdc_original_pruned + 1)..=cdc_delete_through {
                        key_buf.clear();
                        key_buf.extend_from_slice(b"__cdc:log:");
                        key_buf.extend_from_slice(&seq.to_be_bytes());
                        stage.put(&key_buf, None);
                    }
                }
                stage.put(b"__cat:cdc:meta", Some(&cdc_meta_buf));
            })
            .map_err(SchemaError::Io)?;
        if let Some(history_seq) = history_seq {
            meta_cache.history_seq = history_seq;
        }
        meta_cache.cdc_meta = cdc_meta;
        meta_cache.row_counts.insert(schema.id, updated);
        meta_cache.epoch = self.store.mutation_epoch();
        self.txn_meta_cache = Some(meta_cache);
        self.refresh_schema_cache_epoch();
        Ok(())
    }

    pub fn get_by_pk(&self, table: &str, pk: &Value) -> Result<Option<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.get_by_pk_by_schema(&schema, pk)
    }

    pub(crate) fn get_by_pk_by_schema(
        &self,
        schema: &TableSchema,
        pk: &Value,
    ) -> Result<Option<Vec<Value>>, SchemaError> {
        self.get_by_pk_by_schema_selected(schema, pk, None)
    }

    pub(crate) fn get_by_pk_by_schema_projected(
        &self,
        schema: &TableSchema,
        pk: &Value,
        selected: &[usize],
    ) -> Result<Option<Vec<Value>>, SchemaError> {
        self.get_by_pk_by_schema_selected(schema, pk, Some(selected))
    }

    fn get_by_pk_by_schema_selected(
        &self,
        schema: &TableSchema,
        pk: &Value,
        selected: Option<&[usize]>,
    ) -> Result<Option<Vec<Value>>, SchemaError> {
        let coerced = pk.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
        let encoded_pk = encode_pk_value(schema, &coerced);
        if schema.valid_time.is_some() {
            let start = row_key(schema.id, &encoded_pk);
            let end = prefix_end(&start);
            for (_, raw) in self.store.scan(&start, &end)? {
                let row = decode_row_for_schema_selected(schema, &raw, selected)?;
                if cmp_value(&row[schema.pk_idx], &coerced) == std::cmp::Ordering::Equal {
                    return Ok(Some(row));
                }
            }
            return Ok(None);
        }
        let rk = row_key(schema.id, &encoded_pk);
        self.store.get_with(&rk, |bytes| {
            decode_row_for_schema_selected(schema, bytes, selected)
        })
    }

    pub fn lookup_by_index(
        &self,
        table: &str,
        index_id: u16,
        val: &Value,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.lookup_by_index_by_schema(&schema, index_id, val)
    }

    pub(crate) fn lookup_by_index_by_schema(
        &self,
        schema: &TableSchema,
        index_id: u16,
        val: &Value,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_index_by_schema_selected(schema, index_id, val, None, false)
    }

    pub(crate) fn lookup_by_index_raw_by_schema(
        &self,
        schema: &TableSchema,
        index_id: u16,
        val: &Value,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_index_by_schema_selected(schema, index_id, val, None, true)
    }

    pub(crate) fn lookup_by_index_by_schema_projected(
        &self,
        schema: &TableSchema,
        index_id: u16,
        val: &Value,
        selected: &[usize],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_index_by_schema_selected(schema, index_id, val, Some(selected), false)
    }

    fn lookup_by_index_by_schema_selected(
        &self,
        schema: &TableSchema,
        index_id: u16,
        val: &Value,
        selected: Option<&[usize]>,
        raw: bool,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let idx = schema
            .indexes
            .iter()
            .find(|i| i.id == index_id)
            .ok_or_else(|| SchemaError::CorruptCatalog(format!("missing index {index_id}")))?;
        let coerced = if raw {
            val.clone()
        } else {
            val.coerce_for_column(schema.columns[idx.column_idx].col_type)?
        };
        let collation = effective_index_collation(schema, idx, 0);
        let encoded_col = encode_key_value_collated(&coerced, collation);

        if idx.unique && schema.valid_time.is_some() {
            if coerced.is_null() {
                return Ok(Vec::new());
            }
            let prefix = unique_index_key(schema.id, idx.id, &encoded_col);
            let (start, end) = (prefix.clone(), prefix_end(&prefix));
            let mut rows = Vec::new();
            let mut rk_buf = Vec::with_capacity(32);
            self.store.scan_visit::<SchemaError, _>(&start, &end, |k, _v| {
                if k.len() <= prefix.len() {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "dangling unique index entry on {}.{}",
                        schema.name, idx.name
                    )));
                }
                let identity = &k[prefix.len()..];
                row_key_into(&mut rk_buf, schema.id, identity);
                let Some(row) = self.store.get_with::<Vec<Value>, SchemaError, _>(
                    &rk_buf,
                    |raw| decode_row_for_schema_selected(schema, raw, selected),
                )? else {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "dangling unique index entry on {}.{}",
                        schema.name, idx.name
                    )));
                };
                if row.get(idx.column_idx).is_some_and(|value| {
                    cmp_values_collated(value, &coerced, collation)
                        == std::cmp::Ordering::Equal
                }) {
                    rows.push(row);
                }
                Ok(())
            })?;
            return Ok(rows);
        }

        if idx.unique {
            if coerced.is_null() {
                return Ok(Vec::new());
            }
            let uk = unique_index_key(schema.id, idx.id, &encoded_col);
            let Some(encoded_pk) = self.store.get(&uk)? else {
                return Ok(Vec::new());
            };
            let rk = row_key(schema.id, &encoded_pk);
            return match self
                .store
                .get_with::<Vec<Value>, SchemaError, _>(&rk, |raw| {
                    decode_row_for_schema_selected(schema, raw, selected)
                })? {
                Some(row) => Ok(vec![row]),
                None => Err(SchemaError::CorruptCatalog(format!(
                    "dangling unique index entry on {}.{}",
                    schema.name, idx.name
                ))),
            };
        }

        let (start, end) = non_unique_index_prefix_bounds(schema.id, idx.id, &encoded_col);
        let prefix_len = start.len();
        let mut rows = Vec::new();
        let mut rk_buf = Vec::with_capacity(32);
        self.store
            .scan_visit::<SchemaError, _>(&start, &end, |k, _v| {
                let encoded_pk = &k[prefix_len..];
                row_key_into(&mut rk_buf, schema.id, encoded_pk);
                match self
                    .store
                    .get_with::<Vec<Value>, SchemaError, _>(&rk_buf, |raw| {
                        decode_row_for_schema_selected(schema, raw, selected)
                    })? {
                    Some(row) => rows.push(row),
                    None => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "dangling non-unique index entry on {}.{}",
                            schema.name, idx.name
                        )))
                    }
                }
                Ok(())
            })?;
        Ok(rows)
    }

    pub fn table_row_count(&self, table: &str) -> Result<u64, SchemaError> {
        let schema = self.get_table(table)?;
        self.table_row_count_by_schema(&schema)
    }

    pub(crate) fn table_row_count_by_schema(
        &self,
        schema: &TableSchema,
    ) -> Result<u64, SchemaError> {
        let key = table_stats_key(schema.id);
        let count = self.store.get_with::<u64, SchemaError, _>(&key, |bytes| {
            if bytes.len() == 8 {
                Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
            } else {
                Err(SchemaError::CorruptCatalog(format!(
                    "invalid row stats for table {}",
                    schema.name
                )))
            }
        })?;
        match count {
            Some(count) => Ok(count),
            None => Ok(self.scan_schema_rows(schema)?.len() as u64),
        }
    }

    pub(crate) fn load_table_stats_by_schema(
        &self,
        schema: &TableSchema,
    ) -> Result<Option<TableStats>, SchemaError> {
        let key = column_stats_key(schema.id);
        let Some(stats) = self
            .store
            .get_with::<TableStats, SchemaError, _>(&key, TableStats::decode)?
        else {
            return Ok(None);
        };
        if stats.table_id != schema.id || stats.table != schema.name {
            return Err(SchemaError::CorruptCatalog(format!(
                "table stats identity mismatch for table \"{}\"",
                schema.name
            )));
        }
        Ok(Some(stats))
    }

    /// Loads persisted per-column statistics for `table`, if analyzed and not invalidated.
    pub fn load_table_stats(&self, table: &str) -> Result<Option<TableStats>, SchemaError> {
        let schema = self.get_table(table)?;
        self.load_table_stats_by_schema(&schema)
    }

    /// Computes fresh per-column statistics from the current rows without persisting them.
    pub fn compute_table_stats(&self, table: &str) -> Result<TableStats, SchemaError> {
        let schema = self.get_table(table)?;
        let rows = self.scan_schema_rows(&schema)?;
        Ok(compute_stats_snapshot(&schema, &rows))
    }

    /// Computes and atomically persists table/column statistics through the WAL.
    pub fn analyze_table(&mut self, table: &str) -> Result<TableStats, SchemaError> {
        let schema = self.get_table(table)?;
        let rows = self.scan_schema_rows(&schema)?;
        let stats = compute_stats_snapshot(&schema, &rows);
        let mut batch = WriteBatch::new();
        batch.put(
            table_stats_key(schema.id),
            stats.row_count.to_le_bytes().to_vec(),
        );
        batch.put(column_stats_key(schema.id), stats.encode());
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(stats)
    }

    /// Deletes persisted statistics for `table` atomically. Returns whether stats existed.
    pub fn delete_table_stats(&mut self, table: &str) -> Result<bool, SchemaError> {
        let schema = self.get_table(table)?;
        let had = self.store.get(&column_stats_key(schema.id))?.is_some()
            || self.store.get(&table_stats_key(schema.id))?.is_some();
        let mut batch = WriteBatch::new();
        batch.delete(table_stats_key(schema.id));
        batch.delete(column_stats_key(schema.id));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(had)
    }

    /// Loads all currently persisted table statistics in deterministic table order.
    pub fn list_table_stats(&self) -> Result<Vec<TableStats>, SchemaError> {
        let mut out = Vec::new();
        for name in self.list_tables()? {
            if let Some(stats) = self.load_table_stats(&name)? {
                out.push(stats);
            }
        }
        Ok(out)
    }

    pub fn lookup_by_pk_range(
        &self,
        table: &str,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.lookup_by_pk_range_by_schema(&schema, lower, upper)
    }

    pub(crate) fn lookup_by_pk_range_by_schema(
        &self,
        schema: &TableSchema,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_pk_range_by_schema_selected(schema, lower, upper, None)
    }

    pub(crate) fn lookup_by_pk_range_by_schema_projected(
        &self,
        schema: &TableSchema,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
        selected: &[usize],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_pk_range_by_schema_selected(schema, lower, upper, Some(selected))
    }

    fn lookup_by_pk_range_by_schema_selected(
        &self,
        schema: &TableSchema,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
        selected: Option<&[usize]>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let prefix = row_key(schema.id, &[]);
        let start = match lower {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_pk_value(schema, &coerced));
                key
            }
            None => prefix.clone(),
        };
        let end = match upper {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(schema.columns[schema.pk_idx].col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_pk_value(schema, &coerced));
                prefix_end(&key)
            }
            None => prefix_end(&prefix),
        };
        let mut rows = Vec::new();
        self.store
            .scan_visit::<SchemaError, _>(&start, &end, |_key, raw| {
                rows.push(decode_row_for_schema_selected(schema, raw, selected)?);
                Ok(())
            })?;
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
        self.lookup_by_index_range_by_schema(&schema, index_id, lower, upper)
    }

    pub(crate) fn lookup_by_index_range_by_schema(
        &self,
        schema: &TableSchema,
        index_id: u16,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_index_range_by_schema_selected(schema, index_id, lower, upper, None)
    }

    pub(crate) fn lookup_by_index_range_by_schema_projected(
        &self,
        schema: &TableSchema,
        index_id: u16,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
        selected: &[usize],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.lookup_by_index_range_by_schema_selected(
            schema,
            index_id,
            lower,
            upper,
            Some(selected),
        )
    }

    fn lookup_by_index_range_by_schema_selected(
        &self,
        schema: &TableSchema,
        index_id: u16,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
        selected: Option<&[usize]>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let idx = schema
            .indexes
            .iter()
            .find(|i| i.id == index_id)
            .ok_or_else(|| SchemaError::CorruptCatalog(format!("missing index {index_id}")))?;
        let col_type = schema.columns[idx.column_idx].col_type;
        let collation = effective_index_collation(schema, idx, 0);
        let mut prefix = Vec::with_capacity(8);
        prefix.push(if idx.unique { b'u' } else { b'i' });
        prefix.extend_from_slice(&schema.id.to_be_bytes());
        prefix.extend_from_slice(&idx.id.to_be_bytes());
        prefix.push(0x00);
        let start = match lower {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value_collated(&coerced, collation));
                key
            }
            None => prefix.clone(),
        };
        let end = match upper {
            Some((val, _)) => {
                let coerced = val.coerce_for_column(col_type)?;
                let mut key = prefix.clone();
                key.extend_from_slice(&encode_key_value_collated(&coerced, collation));
                prefix_end(&key)
            }
            None => prefix_end(&prefix),
        };
        let prefix_len = prefix.len();
        let mut rows = Vec::new();
        let mut rk_buf = Vec::with_capacity(32);
        self.store
            .scan_visit::<SchemaError, _>(&start, &end, |k, v| {
                let encoded_pk = if idx.unique {
                    v
                } else {
                    let suffix = &k[prefix_len..];
                    let col_len = encoded_value_len(suffix)?;
                    &suffix[col_len..]
                };
                row_key_into(&mut rk_buf, schema.id, encoded_pk);
                match self
                    .store
                    .get_with::<Vec<Value>, SchemaError, _>(&rk_buf, |raw| {
                        decode_row_for_schema_selected(schema, raw, selected)
                    })? {
                    Some(row) => rows.push(row),
                    None => {
                        return Err(SchemaError::CorruptCatalog(format!(
                            "dangling index entry on {}.{}",
                            schema.name, idx.name
                        )))
                    }
                }
                Ok(())
            })?;
        Ok(rows)
    }

    pub fn scan_table(&self, table: &str) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = self.get_table(table)?;
        self.scan_schema_rows(&schema)
    }

    pub(crate) fn scan_table_by_schema(
        &self,
        schema: &TableSchema,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.scan_schema_rows(schema)
    }

    pub(crate) fn scan_table_by_schema_projected(
        &self,
        schema: &TableSchema,
        selected: &[usize],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.scan_schema_rows_projected(schema, selected)
    }

    /// Streams projected rows through `visit` using one reused decode buffer.
    pub(crate) fn scan_table_by_schema_projected_visit<F>(
        &self,
        schema: &TableSchema,
        selected: &[usize],
        mut visit: F,
    ) -> Result<(), SchemaError>
    where
        F: FnMut(&[Value]) -> Result<(), SchemaError>,
    {
        let (start, end) = row_scan_bounds(schema.id);
        let mut values = vec![Value::Null; schema.columns.len()];
        self.store
            .scan_visit::<SchemaError, _>(&start, &end, |_key, raw| {
                decode_row_for_schema_projected_into_reuse(
                    schema, raw, selected, &mut values,
                )?;
                visit(&values)
            })
    }

    fn scan_schema_rows_projected(
        &self,
        schema: &TableSchema,
        selected: &[usize],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.scan_schema_rows_selected(schema, Some(selected))
    }

    pub(crate) fn scan_table_as_of_by_schema(
        &self,
        schema: &TableSchema,
        seq: u64,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        if schema.system_time.is_none() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not enable SYSTEM TIME",
                schema.name
            )));
        }
        let pruned = self.history_pruned_through_by_id(schema.id)?;
        if seq < pruned {
            return Err(SchemaError::ParseError(format!(
                "history for table \"{}\" before sequence {pruned} has been pruned",
                schema.name
            )));
        }
        let (start, end) = history_scan_bounds(schema.id, seq);
        let pairs = self.store.scan(&start, &end)?;
        let mut rows: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
        for (key, value) in pairs {
            let (_, encoded_pk) = decode_history_key(&key)?;
            let op_byte = *value.first().ok_or_else(|| {
                SchemaError::CorruptCatalog("empty history record value".to_string())
            })?;
            let (op, row) = decode_history_value(op_byte, &value[1..])?;
            let row = {
                let mut padded = row;
                if padded.len() > schema.columns.len() {
                    return Err(SchemaError::CorruptCatalog(format!(
                        "history row has {} columns but table \"{}\" has {}",
                        padded.len(),
                        schema.name,
                        schema.columns.len()
                    )));
                }
                padded.resize(schema.columns.len(), Value::Null);
                padded
            };
            match op {
                HistoryOp::Insert | HistoryOp::Update => {
                    rows.insert(encoded_pk.to_vec(), row);
                }
                HistoryOp::Delete => {
                    rows.remove(encoded_pk);
                }
            }
        }
        Ok(rows.into_values().collect())
    }

    fn scan_schema_rows(&self, schema: &TableSchema) -> Result<Vec<Vec<Value>>, SchemaError> {
        self.scan_schema_rows_selected(schema, None)
    }

    fn scan_schema_rows_selected(
        &self,
        schema: &TableSchema,
        selected: Option<&[usize]>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let (start, end) = row_scan_bounds(schema.id);
        let mut rows = Vec::with_capacity(32);
        self.store
            .scan_visit::<SchemaError, _>(&start, &end, |_key, raw| {
                rows.push(decode_row_for_schema_selected(schema, raw, selected)?);
                Ok(())
            })?;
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
        let root_schema = self.get_table(table)?;
        let count = updates.len();
        let plan = self.plan_update_actions(table, &root_schema, updates)?;
        let mut schemas: BTreeMap<String, TableSchema> = BTreeMap::new();
        schemas.insert(table.to_string(), root_schema);
        for (planned_table, _) in plan.keys() {
            if !schemas.contains_key(planned_table) {
                schemas.insert(planned_table.clone(), self.get_table(planned_table)?);
            }
        }

        if schemas
            .values()
            .any(|schema| schema.valid_time.is_some())
        {
            let mut groups: BTreeMap<String, (BTreeSet<Vec<u8>>, Vec<Vec<Value>>)> =
                BTreeMap::new();
            for ((planned_table, _), (old_row, new_row)) in &plan {
                let schema = &schemas[planned_table];
                let entry = groups
                    .entry(planned_table.clone())
                    .or_default();
                entry.0.insert(encode_pk_row(schema, old_row));
                entry.1.push(new_row.clone());
            }
            for (planned_table, (old_keys, new_rows)) in groups {
                let schema = &schemas[&planned_table];
                self.ensure_temporal_unique_rows(schema, &old_keys, &new_rows)?;
            }
        }
        for ((planned_table, _), (old_row, new_row)) in &plan {
            let schema = &schemas[planned_table];
            if let Some(pk) = old_row.get(schema.pk_idx) {
                self.lock_transaction_row(schema, pk)?;
            }
            if let Some(pk) = new_row.get(schema.pk_idx) {
                self.lock_transaction_row(schema, pk)?;
            }
        }
        let mut batch = WriteBatch::new();
        let temporal = schemas.values().any(|schema| schema.system_time.is_some());
        let history_seq = if temporal {
            Some(self.allocate_history_seq(&mut batch)?)
        } else {
            None
        };
        for schema in schemas.values() {
            batch.delete(column_stats_key(schema.id));
        }
        for ((planned_table, _), (old_row, _)) in &plan {
            let schema = &schemas[planned_table];
            let old_pk = encode_pk_row(schema, &old_row);
            batch.delete(row_key(schema.id, &old_pk));
            for idx in &schema.indexes {
                if idx.unique {
                    if let Some(uk) = unique_key_for_row(schema, idx, old_row) {
                        batch.delete(uk);
                    }
                } else {
                    for key in non_unique_keys_for_row(schema, idx, old_row, &old_pk) {
                        batch.delete(key);
                    }
                }
            }
        }
        for ((planned_table, _), (old_row, new_row)) in &plan {
            let schema = &schemas[planned_table];
            let new_pk = encode_pk_row(schema, &new_row);
            batch.put(row_key(schema.id, &new_pk), encode_row(new_row));
            for idx in &schema.indexes {
                if idx.unique {
                    if let Some(uk) = unique_key_for_row(schema, idx, new_row) {
                        batch.put(uk, new_pk.clone());
                    }
                } else {
                    for key in non_unique_keys_for_row(schema, idx, new_row, &new_pk) {
                        batch.put(key, Vec::new());
                    }
                }
            }
            let old_pk = encode_pk_row(schema, &old_row);
            if let Some(history_seq) = history_seq {
                if old_pk != new_pk {
                    Self::record_history(&mut batch, schema, history_seq, HistoryOp::Delete, old_row);
                    Self::record_history(&mut batch, schema, history_seq, HistoryOp::Update, new_row);
                } else {
                    Self::record_history(&mut batch, schema, history_seq, HistoryOp::Update, new_row);
                }
            }
        }

        let pending: Vec<PendingChange> = plan
            .iter()
            .filter(|(_, (old_row, new_row))| !tuples_equal(old_row, new_row))
            .map(|((planned_table, _), (old_row, new_row))| {
                pending_change(
                    &schemas[planned_table],
                    ChangeOp::Update,
                    Some(old_row),
                    Some(new_row),
                )
            })
            .collect();
        self.stage_changes(&mut batch, pending)?;
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        let retention_schemas: Vec<TableSchema> = schemas
            .values()
            .filter(|schema| {
                schema
                    .system_time
                    .as_ref()
                    .is_some_and(|policy| policy.retention.is_some())
            })
            .cloned()
            .collect();
        for schema in &retention_schemas {
            self.prune_history_retention_for_schema(schema)?;
        }
        for ((planned_table, _), (old_row, new_row)) in &plan {
            self.fire_triggers(
                planned_table,
                TriggerEvent::Update,
                Some(old_row),
                Some(new_row),
            )?;
        }
        Ok(count)
    }

    fn ensure_temporal_unique_rows(
        &self,
        schema: &TableSchema,
        old_keys: &BTreeSet<Vec<u8>>,
        new_rows: &[Vec<Value>],
    ) -> Result<(), SchemaError> {
        if schema.valid_time.is_none()
            || !schema.indexes.iter().any(|idx| idx.unique)
        {
            return Ok(());
        }
        for idx in schema.indexes.iter().filter(|idx| idx.unique) {
            let mut owners: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for row in self.scan_schema_rows(schema)? {
                let row_key = encode_pk_row(schema, &row);
                if old_keys.contains(&row_key) {
                    continue;
                }
                if let Some(value_key) = unique_key_value_for_row(schema, idx, &row) {
                    let logical_pk = encode_pk_value(schema, &row[schema.pk_idx]);
                    owners.entry(value_key).or_insert(logical_pk);
                }
            }
            for row in new_rows {
                if let Some(value_key) = unique_key_value_for_row(schema, idx, row) {
                    let logical_pk = encode_pk_value(schema, &row[schema.pk_idx]);
                    match owners.get(&value_key) {
                        Some(existing) if existing != &logical_pk => {
                            return Err(SchemaError::UniqueViolation {
                                table: schema.name.clone(),
                                index: idx.name.clone(),
                            });
                        }
                        Some(_) => {}
                        None => {
                            owners.insert(value_key, logical_pk);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Atomically replaces rows with zero or more fragments each (used by
    /// temporal `FOR PORTION OF VALID_TIME` DML), validating foreign-key
    /// references and applying referencing-table ON DELETE/ON UPDATE actions
    /// in the same WAL batch.
    pub fn replace_rows_by_pk(
        &mut self,
        table: &str,
        replacements: Vec<(Vec<Value>, Vec<Vec<Value>>)>,
    ) -> Result<usize, SchemaError> {
        if replacements.is_empty() {
            return Ok(0);
        }
        let root_schema = self.get_table(table)?;
        let root_count = replacements.len();
        let mut plans: BTreeMap<String, BTreeMap<Vec<u8>, (Vec<Value>, Vec<Vec<Value>>)>> =
            BTreeMap::new();
        let mut root_map: BTreeMap<Vec<u8>, (Vec<Value>, Vec<Vec<Value>>)> = BTreeMap::new();
        for (old_row, new_raw_rows) in replacements {
            if old_row.len() != root_schema.columns.len() {
                return Err(SchemaError::CorruptCatalog(
                    "replacement old row column count mismatch".to_string(),
                ));
            }
            self.lock_transaction_row(&root_schema, &old_row[root_schema.pk_idx])?;
            let mut new_rows = Vec::with_capacity(new_raw_rows.len());
            for raw in new_raw_rows {
                if raw.len() != root_schema.columns.len() {
                    return Err(SchemaError::ParseError(format!(
                        "column count mismatch for \"{table}\": expected {}, got {}",
                        root_schema.columns.len(),
                        raw.len()
                    )));
                }
                self.lock_transaction_row(&root_schema, &raw[root_schema.pk_idx])?;
                new_rows.push(self.validate_row_constraints(&root_schema, raw)?);
            }
            let old_key = encode_pk_row(&root_schema, &old_row);
            if root_map.insert(old_key, (old_row, new_rows)).is_some() {
                return Err(SchemaError::PrimaryKeyViolation {
                    table: root_schema.name.clone(),
                });
            }
        }
        plans.insert(table.to_string(), root_map);

        // Expand referential actions (Cascade/SetNull/Restrict) until settled.
        let all_schemas = self.all_schemas()?;
        let schemas_by_name: BTreeMap<String, TableSchema> = all_schemas
            .iter()
            .cloned()
            .map(|schema| (schema.name.clone(), schema))
            .collect();
        let mut processed: BTreeSet<(String, Vec<u8>)> = BTreeSet::new();
        loop {
            let next = plans.iter().find_map(|(tname, rows)| {
                rows.iter().find_map(|(key, (old, new))| {
                    if processed.contains(&(tname.clone(), key.clone())) {
                        None
                    } else {
                        Some((tname.clone(), key.clone(), old.clone(), new.clone()))
                    }
                })
            });
            let Some((tname, key, old_row, new_rows)) = next else {
                break;
            };
            processed.insert((tname.clone(), key.clone()));
            if !self.has_foreign_keys {
                continue;
            }
            let changed_schema = schemas_by_name
                .get(&tname)
                .ok_or_else(|| {
                    SchemaError::CorruptCatalog(format!(
                        "table \"{tname}\" missing during temporal FK planning"
                    ))
                })?
                .clone();
            let changed_plan = plans
                .get(&tname)
                .cloned()
                .unwrap_or_default();
            let changed_old_keys: BTreeSet<Vec<u8>> =
                changed_plan.keys().cloned().collect();
            let mut additions: Vec<(String, Vec<u8>, Vec<Value>, Vec<Vec<Value>>)> = Vec::new();
            for child_schema in &all_schemas {
                for fk in &child_schema.foreign_keys {
                    if fk.ref_table != tname {
                        continue;
                    }
                    let parent_indices =
                        resolve_fk_columns(&changed_schema, fk.all_ref_columns(), true)?;
                    let old_tuple: Vec<Value> = parent_indices
                        .iter()
                        .map(|&idx| old_row[idx].clone())
                        .collect();
                    if old_tuple.iter().any(Value::is_null) {
                        continue;
                    }
                    let mut still_exists = false;
                    for row in self.scan_schema_rows(&changed_schema)? {
                        let row_key = encode_pk_row(&changed_schema, &row);
                        if changed_old_keys.contains(&row_key) {
                            continue;
                        }
                        let tuple: Vec<Value> =
                            parent_indices.iter().map(|&idx| row[idx].clone()).collect();
                        if fk_tuples_equal(
                            &changed_schema,
                            &parent_indices,
                            &old_tuple,
                            &tuple,
                        ) {
                            still_exists = true;
                            break;
                        }
                    }
                    if !still_exists {
                        'new_rows: for (_, new_rows) in changed_plan.values() {
                            for row in new_rows {
                                let tuple: Vec<Value> = parent_indices
                                    .iter()
                                    .map(|&idx| row[idx].clone())
                                    .collect();
                                if !tuple.iter().any(Value::is_null)
                                    && fk_tuples_equal(
                                        &changed_schema,
                                        &parent_indices,
                                        &old_tuple,
                                        &tuple,
                                    )
                                {
                                    still_exists = true;
                                    break 'new_rows;
                                }
                            }
                        }
                    }
                    if still_exists {
                        continue;
                    }
                    let is_update = !new_rows.is_empty();
                    let action = if is_update {
                        fk.on_update
                    } else {
                        fk.on_delete
                    };
                    let child_indices =
                        resolve_fk_columns(child_schema, fk.all_columns(), true)?;
                    let new_tuples: Vec<Vec<Value>> = if is_update {
                        let mut tuples: Vec<Vec<Value>> = Vec::new();
                        for row in &new_rows {
                            let tuple: Vec<Value> =
                                parent_indices.iter().map(|&idx| row[idx].clone()).collect();
                            if tuple.iter().any(Value::is_null) {
                                continue;
                            }
                            if !tuples.iter().any(|existing| {
                                fk_tuples_equal(
                                    &changed_schema,
                                    &parent_indices,
                                    existing,
                                    &tuple,
                                )
                            }) {
                                tuples.push(tuple);
                            }
                        }
                        tuples
                    } else {
                        Vec::new()
                    };
                    let child_plan_old: BTreeSet<Vec<u8>> = plans
                        .get(&child_schema.name)
                        .map(|m| m.keys().cloned().collect())
                        .unwrap_or_default();
                    for child_row in self.scan_schema_rows(child_schema)? {
                        let child_key = encode_pk_row(child_schema, &child_row);
                        if child_plan_old.contains(&child_key) {
                            continue;
                        }
                        let child_tuple: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| child_row[idx].clone())
                            .collect();
                        if child_tuple.iter().any(Value::is_null)
                            || !fk_tuples_equal(
                                &changed_schema,
                                &parent_indices,
                                &child_tuple,
                                &old_tuple,
                            )
                        {
                            continue;
                        }
                        match action {
                            FkAction::Restrict => {
                                return Err(SchemaError::ForeignKeyViolation {
                                    table: child_schema.name.clone(),
                                    constraint: fk.name.clone(),
                                });
                            }
                            FkAction::Cascade => {
                                let updated_rows = if is_update {
                                    if new_tuples.len() != 1 {
                                        return Err(SchemaError::Unsupported(format!(
                                            "ON UPDATE CASCADE for constraint \"{}\" cannot target multiple temporal replacements",
                                            fk.name
                                        )));
                                    }
                                    let mut updated = child_row.clone();
                                    for (pos, &child_idx) in child_indices.iter().enumerate() {
                                        updated[child_idx] = new_tuples[0][pos].coerce_for_column(
                                            child_schema.columns[child_idx].col_type,
                                        )?;
                                    }
                                    vec![self.validate_row_constraints(child_schema, updated)?]
                                } else {
                                    Vec::new()
                                };
                                additions.push((
                                    child_schema.name.clone(),
                                    child_key,
                                    child_row,
                                    updated_rows,
                                ));
                            }
                            FkAction::SetNull => {
                                let mut updated = child_row.clone();
                                for &child_idx in &child_indices {
                                    updated[child_idx] = Value::Null;
                                }
                                let updated =
                                    self.validate_row_constraints(child_schema, updated)?;
                                additions.push((
                                    child_schema.name.clone(),
                                    child_key,
                                    child_row,
                                    vec![updated],
                                ));
                            }
                        }
                    }
                }
            }
            for (child_name, child_key, old_child, new_children) in additions {
                plans
                    .entry(child_name)
                    .or_default()
                    .entry(child_key)
                    .or_insert((old_child, new_children));
            }
        }

        // Validate new-row constraints, uniqueness, and FK references against
        // the post-statement state of every table involved.
        let mut post_rows: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
        for schema in &all_schemas {
            let old_keys: BTreeSet<Vec<u8>> = plans
                .get(&schema.name)
                .map(|map| map.keys().cloned().collect())
                .unwrap_or_default();
            let mut rows: Vec<Vec<Value>> = self
                .scan_schema_rows(schema)?
                .into_iter()
                .filter(|row| !old_keys.contains(&encode_pk_row(schema, row)))
                .collect();
            if let Some(map) = plans.get(&schema.name) {
                for (_, new_rows) in map.values() {
                    rows.extend(new_rows.iter().cloned());
                }
            }
            post_rows.insert(schema.name.clone(), rows);
        }
        for (tname, map) in &plans {
            let schema = schemas_by_name.get(tname).ok_or_else(|| {
                SchemaError::CorruptCatalog(format!(
                    "table \"{tname}\" missing during temporal validation"
                ))
            })?;
            let old_keys: BTreeSet<Vec<u8>> = map.keys().cloned().collect();
            if schema.valid_time.is_some() {
                let all_new: Vec<Vec<Value>> = map
                    .values()
                    .flat_map(|(_, new_rows)| new_rows.iter().cloned())
                    .collect();
                self.ensure_temporal_unique_rows(schema, &old_keys, &all_new)?;
            }
            let mut new_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
            let mut new_unique: Vec<BTreeSet<Vec<u8>>> =
                vec![BTreeSet::new(); schema.indexes.len()];
            for (old_row, new_rows) in map.values() {
                let _ = old_row;
                for raw_row in new_rows {
                    let new_row = self.validate_row_constraints(schema, raw_row.clone())?;
                    let key = encode_pk_row(schema, &new_row);
                    if !new_keys.insert(key.clone()) {
                        return Err(SchemaError::PrimaryKeyViolation {
                            table: schema.name.clone(),
                        });
                    }
                    let rk = row_key(schema.id, &key);
                    if self.store.get(&rk)?.is_some() && !old_keys.contains(&key) {
                        return Err(SchemaError::PrimaryKeyViolation {
                            table: schema.name.clone(),
                        });
                    }
                    for (pos, idx) in schema.indexes.iter().enumerate() {
                        if idx.unique {
                            if let Some(uk) = unique_key_for_row(schema, idx, &new_row) {
                                if !new_unique[pos].insert(uk.clone()) {
                                    return Err(SchemaError::UniqueViolation {
                                        table: schema.name.clone(),
                                        index: idx.name.clone(),
                                    });
                                }
                                if let Some(existing) = self.store.get(&uk)? {
                                    if !old_keys.contains(&existing) {
                                        return Err(SchemaError::UniqueViolation {
                                            table: schema.name.clone(),
                                            index: idx.name.clone(),
                                        });
                                    }
                                }
                            }
                        }
                    }
                    for fk in &schema.foreign_keys {
                        let child_indices =
                            resolve_fk_columns(schema, fk.all_columns(), true)?;
                        let child_tuple: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| new_row[idx].clone())
                            .collect();
                        if child_tuple.iter().any(Value::is_null) {
                            continue;
                        }
                        let parent_schema = schemas_by_name
                            .get(&fk.ref_table)
                            .ok_or_else(|| SchemaError::TableNotFound(fk.ref_table.clone()))?;
                        let parent_indices =
                            resolve_fk_columns(parent_schema, fk.all_ref_columns(), true)?;
                        let parent_rows = post_rows
                            .get(&fk.ref_table)
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        let exists = parent_rows.iter().any(|parent_row| {
                            let tuple: Vec<Value> = parent_indices
                                .iter()
                                .map(|&idx| parent_row[idx].clone())
                                .collect();
                            fk_tuples_equal(
                                parent_schema,
                                &parent_indices,
                                &child_tuple,
                                &tuple,
                            )
                        });
                        if !exists {
                            return Err(SchemaError::ForeignKeyViolation {
                                table: schema.name.clone(),
                                constraint: fk.name.clone(),
                            });
                        }
                    }
                }
            }
        }

        // Build one atomic WAL batch for every table replacement.
        let mut batch = WriteBatch::new();
        let base_seq = self.current_history_seq()?;
        let mut next_seq = base_seq;
        let mut last_time = if base_seq == 0 {
            self.sql_now_micros
        } else {
            self.next_history_time(base_seq.saturating_add(1))?
        };
        let mut history_seqs: BTreeMap<String, Option<u64>> = BTreeMap::new();
        for (tname, map) in &plans {
            let schema = schemas_by_name.get(tname).unwrap();
            if map.is_empty() {
                history_seqs.insert(tname.clone(), None);
                continue;
            }
            if schema.system_time.is_some() {
                let seq = next_seq.checked_add(1).ok_or_else(|| {
                    SchemaError::CorruptCatalog("history sequence overflow".to_string())
                })?;
                next_seq = seq;
                if seq > base_seq + 1 || base_seq == 0 {
                    if seq > base_seq {
                        let delta = i64::try_from(
                            seq.saturating_sub(base_seq).saturating_sub(1),
                        )
                        .unwrap_or(i64::MAX);
                        last_time = last_time.max(
                            self.sql_now_micros.saturating_add(delta),
                        );
                    }
                }
                batch.put(history_seq_key(), seq.to_be_bytes().to_vec());
                batch.put(history_time_key(seq), last_time.to_be_bytes().to_vec());
                history_seqs.insert(tname.clone(), Some(seq));
            } else {
                history_seqs.insert(tname.clone(), None);
            }
        }

        let mut pending: Vec<PendingChange> = Vec::new();
        for (tname, map) in &plans {
            let schema = schemas_by_name.get(tname).unwrap();
            let history_seq = history_seqs.get(tname).copied().flatten();
            batch.delete(column_stats_key(schema.id));
            let old_count = map.values().map(|(_, rows)| rows.len() as u64).sum::<u64>();
            let mut new_count = 0u64;
            for (old_row, new_rows) in map.values() {
                let old_pk = encode_pk_row(schema, old_row);
                batch.delete(row_key(schema.id, &old_pk));
                for idx in &schema.indexes {
                    if idx.unique {
                        if let Some(uk) = unique_key_for_row(schema, idx, old_row) {
                            batch.delete(uk);
                        }
                    } else {
                        for key in non_unique_keys_for_row(schema, idx, old_row, &old_pk) {
                            batch.delete(key);
                        }
                    }
                }
                new_count = new_count.saturating_add(new_rows.len() as u64);
                let same_identity = new_rows
                    .iter()
                    .find(|row| encode_pk_row(schema, row) == old_pk);
                if new_rows.is_empty() {
                    pending.push(pending_change(schema, ChangeOp::Delete, Some(old_row), None));
                    if let Some(history_seq) = history_seq {
                        Self::record_history(
                            &mut batch,
                            schema,
                            history_seq,
                            HistoryOp::Delete,
                            old_row,
                        );
                    }
                } else {
                    if let Some(history_seq) = history_seq {
                        if let Some(updated) = same_identity {
                            Self::record_history(
                                &mut batch,
                                schema,
                                history_seq,
                                HistoryOp::Update,
                                updated,
                            );
                        } else {
                            Self::record_history(
                                &mut batch,
                                schema,
                                history_seq,
                                HistoryOp::Delete,
                                old_row,
                            );
                        }
                        for row in new_rows {
                            if same_identity.is_some_and(|updated| {
                                encode_pk_row(schema, row) == encode_pk_row(schema, updated)
                            }) {
                                continue;
                            }
                            Self::record_history(
                                &mut batch,
                                schema,
                                history_seq,
                                HistoryOp::Insert,
                                row,
                            );
                        }
                    }
                    if new_rows.len() == 1 && same_identity.is_some() {
                        pending.push(pending_change(
                            schema,
                            ChangeOp::Update,
                            Some(old_row),
                            Some(&new_rows[0]),
                        ));
                    } else {
                        pending.push(pending_change(schema, ChangeOp::Delete, Some(old_row), None));
                        for row in new_rows {
                            pending.push(pending_change(schema, ChangeOp::Insert, None, Some(row)));
                        }
                    }
                }
                for new_row in new_rows {
                    let new_pk = encode_pk_row(schema, new_row);
                    batch.put(row_key(schema.id, &new_pk), encode_row(new_row));
                    for idx in &schema.indexes {
                        if idx.unique {
                            if let Some(uk) = unique_key_for_row(schema, idx, new_row) {
                                batch.put(uk, new_pk.clone());
                            }
                        } else {
                            for key in non_unique_keys_for_row(schema, idx, new_row, &new_pk) {
                                batch.put(key, Vec::new());
                            }
                        }
                    }
                }
            }
            let current = self.table_row_count_by_schema(schema)?;
            let updated = current
                .saturating_sub(map.len() as u64)
                .saturating_add(new_count);
            let _ = old_count;
            batch.put(table_stats_key(schema.id), updated.to_le_bytes().to_vec());
        }
        self.stage_changes(&mut batch, pending)?;
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        for (tname, map) in &plans {
            let schema = schemas_by_name.get(tname).unwrap();
            if schema.system_time.is_some() {
                self.prune_history_retention_for_schema(schema)?;
            }
            if tname != table && self.has_triggers {
                for (old_row, new_rows) in map.values() {
                    if new_rows.is_empty() {
                        self.fire_triggers(tname, TriggerEvent::Delete, Some(old_row), None)?;
                    } else if new_rows.len() == 1
                        && encode_pk_row(schema, &new_rows[0])
                            == encode_pk_row(schema, old_row)
                    {
                        self.fire_triggers(
                            tname,
                            TriggerEvent::Update,
                            Some(old_row),
                            Some(&new_rows[0]),
                        )?;
                    }
                }
            }
        }
        Ok(root_count)
    }

    pub fn delete_rows(&mut self, table: &str, rows: &[Vec<Value>]) -> Result<usize, SchemaError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let schema = self.get_table(table)?;
        let (deletes, set_nulls) = self.plan_delete_actions(table, &schema, rows)?;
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
            if del_table == table {
                self.delete_rows_unchecked(&del_table, &schema, &del_rows)?;
            } else {
                let del_schema = self.get_table(&del_table)?;
                self.delete_rows_unchecked(&del_table, &del_schema, &del_rows)?;
            }
        }
        Ok(requested_count)
    }

    /// Irrevocably removes matching rows and all their live history/CDC records.
    /// Backups, HA replicas, and external sinks are outside this live-engine scope.
    pub fn erase_rows(&mut self, table: &str, rows: &[Vec<Value>]) -> Result<usize, SchemaError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let schema = self.get_table(table)?;
        self.lock_transaction_rows(&schema, rows)?;
        let pk_set: BTreeSet<Vec<u8>> = rows
            .iter()
            .map(|row| encode_pk_row(&schema, row))
            .collect();
        let mut batch = WriteBatch::new();
        for row in rows {
            let encoded_pk = encode_pk_row(&schema, row);
            batch.delete(row_key(schema.id, &encoded_pk));
            for idx in &schema.indexes {
                if idx.unique {
                    if let Some(uk) = unique_key_for_row(&schema, idx, row) {
                        batch.delete(uk);
                    }
                } else {
                    for key in non_unique_keys_for_row(&schema, idx, row, &encoded_pk) {
                        batch.delete(key);
                    }
                }
            }
            let (start, end) = history_index_pk_bounds(schema.id, &encoded_pk);
            batch.delete_range(start, end);
        }
        let (history_start, history_end) = history_table_bounds(schema.id);
        for (key, _) in self.store.scan(&history_start, &history_end)? {
            let (seq, encoded_pk) = decode_history_key(&key)?;
            if pk_set.contains(encoded_pk) {
                let index_key = history_index_key(schema.id, encoded_pk, seq);
                batch.delete(key);
                batch.delete(index_key);
            }
        }
        let (cdc_start, cdc_end) = cdc_log_bounds();
        for (key, value) in self.store.scan(&cdc_start, &cdc_end)? {
            let event = decode_change_event(&value)?;
            if event.table_id == schema.id
                && (pk_set.contains(&event.row_key)
                    || event
                        .new_row_key
                        .as_ref()
                        .is_some_and(|pk| pk_set.contains(pk)))
            {
                batch.delete(key);
            }
        }
        let current = self.table_row_count_by_schema(&schema)?;
        let updated = current.saturating_sub(rows.len() as u64);
        batch.put(table_stats_key(schema.id), updated.to_le_bytes().to_vec());
        batch.delete(column_stats_key(schema.id));
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        Ok(rows.len())
    }

    fn delete_rows_unchecked(
        &mut self,
        table: &str,
        schema: &TableSchema,
        rows: &[Vec<Value>],
    ) -> Result<usize, SchemaError> {
        if rows.is_empty() {
            return Ok(0);
        }
        self.lock_transaction_rows(schema, rows)?;
        let mut batch = WriteBatch::new();
        let history_seq = if schema.system_time.is_some() {
            Some(self.allocate_history_seq(&mut batch)?)
        } else {
            None
        };
        for row in rows {
            let encoded_pk = encode_pk_row(schema, row);
            batch.delete(row_key(schema.id, &encoded_pk));
            for idx in &schema.indexes {
                if idx.unique {
                    if let Some(uk) = unique_key_for_row(schema, idx, row) {
                        batch.delete(uk);
                    }
                } else {
                    for key in non_unique_keys_for_row(schema, idx, row, &encoded_pk) {
                        batch.delete(key);
                    }
                }
            }
            if let Some(history_seq) = history_seq {
                Self::record_history(&mut batch, schema, history_seq, HistoryOp::Delete, row);
            }
        }
        let current = self.table_row_count_by_schema(schema)?;
        let updated = current.saturating_sub(rows.len() as u64);
        batch.put(table_stats_key(schema.id), updated.to_le_bytes().to_vec());
        batch.delete(column_stats_key(schema.id));
        let pending: Vec<PendingChange> = rows
            .iter()
            .map(|row| pending_change(schema, ChangeOp::Delete, Some(row), None))
            .collect();
        self.stage_changes(&mut batch, pending)?;
        self.store.apply_batch_owned(batch)?;
        self.finish_write()?;
        self.prune_history_retention_for_schema(schema)?;
        for row in rows {
            self.fire_triggers(table, TriggerEvent::Delete, Some(row), None)?;
        }
        Ok(rows.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};

    #[test]
    fn legacy_v7_catalog_with_old_fingerprint_opens() {
        let mut env = SimEnv::new(9912, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "legacy_v7").unwrap();
        engine
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        let schema = engine.get_table("t").unwrap();
        let legacy_bytes = schema.encode_version(7);
        let legacy_fp = schema_fingerprint_version(std::slice::from_ref(&schema), 7);
        let meta = CatalogInfo {
            format_version: 1,
            schema_version: 1,
            fingerprint: legacy_fp,
        };
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key("t"), legacy_bytes);
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        engine.store.apply_batch(&batch).unwrap();
        engine.store.flush().unwrap();
        drop(engine);

        let mut reopened = TableEngine::open(&mut env, "legacy_v7").unwrap();
        assert_eq!(reopened.get_table("t").unwrap().valid_time, None);
        reopened
            .execute_sql("INSERT INTO t VALUES (1, 'ok');")
            .unwrap();
        assert_eq!(
            reopened.scan_table("t").unwrap(),
            vec![vec![Value::Int(1), Value::Text("ok".into())]]
        );
    }

    #[test]
    fn legacy_v11_catalog_with_old_fingerprint_opens_with_binary_collations() {
        let mut env = SimEnv::new(9914, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "legacy_v11").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL);
                 CREATE INDEX idx_t_name ON t (name);",
            )
            .unwrap();
        let schema = engine.get_table("t").unwrap();
        let legacy_bytes = schema.encode_version(11);
        let legacy_fp = schema_fingerprint_version(std::slice::from_ref(&schema), 11);
        let meta = CatalogInfo {
            format_version: 1,
            schema_version: 1,
            fingerprint: legacy_fp,
        };
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key("t"), legacy_bytes);
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        engine.store.apply_batch(&batch).unwrap();
        engine.store.flush().unwrap();
        drop(engine);

        let mut reopened = TableEngine::open(&mut env, "legacy_v11").unwrap();
        let schema = reopened.get_table("t").unwrap();
        assert_eq!(schema.columns[1].collation, TextCollation::Binary);
        assert_eq!(schema.indexes[0].collation, None);
        reopened
            .execute_sql("INSERT INTO t VALUES (1, 'ok');")
            .unwrap();
        assert_eq!(
            reopened.scan_table("t").unwrap(),
            vec![vec![Value::Int(1), Value::Text("ok".into())]]
        );
    }

    #[test]
    fn projected_scan_lookups_and_alter_padding() {
        let mut env = SimEnv::new(9913, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "projected").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT, note TEXT);
                 CREATE INDEX idx_items_grp ON items (grp);
                 INSERT INTO items VALUES (1, 1, 10, 'a'), (2, 2, NULL, 'b'), (3, 1, 30, 'c');",
            )
            .unwrap();
        let schema = engine.get_table("items").unwrap();
        let idx_id = schema.indexes[0].id;

        let scan = engine
            .scan_table_by_schema_projected(&schema, &[0, 2])
            .unwrap();
        assert_eq!(
            scan,
            vec![
                vec![Value::Int(1), Value::Null, Value::Int(10), Value::Null],
                vec![Value::Int(2), Value::Null, Value::Null, Value::Null],
                vec![Value::Int(3), Value::Null, Value::Int(30), Value::Null],
            ]
        );

        let pk = engine
            .get_by_pk_by_schema_projected(&schema, &Value::Int(2), &[0, 2])
            .unwrap()
            .unwrap();
        assert_eq!(
            pk,
            vec![Value::Int(2), Value::Null, Value::Null, Value::Null]
        );

        let pk_range = engine
            .lookup_by_pk_range_by_schema_projected(
                &schema,
                Some((&Value::Int(1), true)),
                Some((&Value::Int(2), true)),
                &[0, 3],
            )
            .unwrap();
        assert_eq!(
            pk_range,
            vec![
                vec![
                    Value::Int(1),
                    Value::Null,
                    Value::Null,
                    Value::Text("a".into())
                ],
                vec![
                    Value::Int(2),
                    Value::Null,
                    Value::Null,
                    Value::Text("b".into())
                ],
            ]
        );

        let by_index = engine
            .lookup_by_index_by_schema_projected(&schema, idx_id, &Value::Int(1), &[0, 2])
            .unwrap();
        assert_eq!(
            by_index,
            vec![
                vec![Value::Int(1), Value::Null, Value::Int(10), Value::Null],
                vec![Value::Int(3), Value::Null, Value::Int(30), Value::Null],
            ]
        );

        let index_range = engine
            .lookup_by_index_range_by_schema_projected(
                &schema,
                idx_id,
                Some((&Value::Int(1), true)),
                Some((&Value::Int(2), true)),
                &[0],
            )
            .unwrap();
        assert_eq!(
            index_range,
            vec![
                vec![Value::Int(1), Value::Null, Value::Null, Value::Null],
                vec![Value::Int(3), Value::Null, Value::Null, Value::Null],
                vec![Value::Int(2), Value::Null, Value::Null, Value::Null],
            ]
        );

        engine
            .execute_sql("ALTER TABLE items ADD COLUMN score INT;")
            .unwrap();
        let padded = engine
            .execute_sql("SELECT id, score FROM items ORDER BY id;")
            .unwrap();
        let crate::sql::QueryResult::Rows { rows, .. } = &padded[0] else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            &vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Int(2), Value::Null],
                vec![Value::Int(3), Value::Null],
            ]
        );

        engine
            .execute_sql("ALTER TABLE items ADD COLUMN flag INT DEFAULT 9;")
            .unwrap();
        let defaulted = engine
            .execute_sql("SELECT id, flag FROM items ORDER BY id;")
            .unwrap();
        let crate::sql::QueryResult::Rows { rows, .. } = &defaulted[0] else {
            panic!("expected rows");
        };
        assert_eq!(
            rows,
            &vec![
                vec![Value::Int(1), Value::Int(9)],
                vec![Value::Int(2), Value::Int(9)],
                vec![Value::Int(3), Value::Int(9)],
            ]
        );
    }

    #[test]
    fn projected_scan_rejects_corrupt_skipped_column() {
        let mut env = SimEnv::new(9914, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "projected_corrupt").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE items (id INT PRIMARY KEY, note TEXT);
                 INSERT INTO items VALUES (1, 'ok');",
            )
            .unwrap();
        let schema = engine.get_table("items").unwrap();
        let bad = {
            let mut bytes = encode_row(&[
                Value::Int(1),
                Value::Text("ok".to_string()),
            ]);
            // Layout: u32 count, tag INT + 8 bytes, tag TEXT + u32 len + payload.
            // Flip the first TEXT payload byte to invalid UTF-8.
            bytes[4 + 1 + 8 + 1 + 4] = 0xFF;
            bytes
        };
        let mut batch = WriteBatch::new();
        batch.put(
            row_key(schema.id, &crate::codec::encode_key_value(&Value::Int(1))),
            bad,
        );
        engine.store.apply_batch(&batch).unwrap();
        let err = engine
            .scan_table_by_schema_projected(&schema, &[0])
            .unwrap_err();
        assert!(matches!(err, SchemaError::CorruptCatalog(_)));
    }

    #[test]
    fn legacy_v4_catalog_with_old_fingerprint_opens() {
        let mut env = SimEnv::new(9911, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "legacy_v4").unwrap();
        engine
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, name TEXT DEFAULT 'x');")
            .unwrap();
        let schema = engine.get_table("t").unwrap();
        let legacy_bytes = schema.encode_version(4);
        let legacy_fp = schema_fingerprint_version(std::slice::from_ref(&schema), 4);
        let meta = CatalogInfo {
            format_version: 1,
            schema_version: 1,
            fingerprint: legacy_fp,
        };
        let mut batch = WriteBatch::new();
        batch.put(catalog_table_key("t"), legacy_bytes);
        batch.put(catalog_meta_key(), encode_catalog_info(&meta));
        engine.store.apply_batch(&batch).unwrap();
        engine.store.flush().unwrap();
        drop(engine);

        let mut reopened = TableEngine::open(&mut env, "legacy_v4").unwrap();
        reopened
            .execute_sql("INSERT INTO t (id) VALUES (1);")
            .unwrap();
        let rows = reopened.scan_table("t").unwrap();
        assert_eq!(rows, vec![vec![Value::Int(1), Value::Text("x".into())]]);
    }
}
