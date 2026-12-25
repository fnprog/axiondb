//! Declarative sync-authority -> SQL `TableEngine` mirror.
//!
//! Accepted sync post-images are written into deterministic SQL tables
//! (`axion_sync_rows`, `axion_sync_meta`) through typed row operations, never
//! by replaying client mutators/SQL. The full mirror additionally stores the
//! complete durable authority RowStore state (`axion_sync_state`: current rows,
//! history, accepted commit dedupe log, CVR/query metadata, maintained views,
//! policies, schemas/lenses/strategies, parked/prepared commits) and search
//! snapshots (`axion_sync_search`) with CRC32C checksums and a format-versioned
//! bridge meta row. All tables participate in normal SQL checkpoints, online
//! backup/restore, and HA WAL replication.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use axion_hal::{Crc32c, Environment};
use axion_schema::{ColumnDef, ColumnType, SchemaError, TableEngine, Value};
use axion_storage::WalFrame;
use axion_sync::{decode_message, encode_message, RowImage, RowKey, SyncMessage};

use super::{SyncMirror, SyncStateSnapshot};

pub const SYNC_ROWS_TABLE: &str = "axion_sync_rows";
pub const SYNC_META_TABLE: &str = "axion_sync_meta";
pub const SYNC_STATE_TABLE: &str = "axion_sync_state";
pub const SYNC_SEARCH_TABLE: &str = "axion_sync_search";
pub const SYNC_BRIDGE_META_TABLE: &str = "axion_sync_bridge_meta";
pub const BRIDGE_FORMAT_VERSION: i64 = 1;
const META_ID: &str = "authority";
const BRIDGE_META_ID: &str = "bridge";
const AUTHORITY_SEQ_KEY: &[u8] = b"a:meta:seq";

#[derive(Debug)]
pub enum SyncBridgeError {
    Schema(SchemaError),
    Corrupt(String),
    Conflict(String),
}

impl std::fmt::Display for SyncBridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncBridgeError::Schema(err) => write!(f, "SQL mirror schema error: {err}"),
            SyncBridgeError::Corrupt(msg) => write!(f, "SQL mirror corruption: {msg}"),
            SyncBridgeError::Conflict(msg) => write!(f, "SQL mirror conflict: {msg}"),
        }
    }
}

impl std::error::Error for SyncBridgeError {}

impl From<SchemaError> for SyncBridgeError {
    fn from(err: SchemaError) -> Self {
        SyncBridgeError::Schema(err)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlSnapshot {
    pub seq: u64,
    pub rows: Vec<RowImage>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MirrorReport {
    pub inserted: usize,
    pub updated: usize,
    pub deleted: usize,
}

fn col(name: &str, col_type: ColumnType, primary_key: bool, nullable: bool) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        col_type,
        nullable,
        primary_key,
        unique: false,
        default: None,
        generated: None,
        collation: axion_schema::TextCollation::Binary,
    }
}

fn expected_meta_columns() -> Vec<ColumnDef> {
    vec![
        col("id", ColumnType::Text, true, false),
        col("seq", ColumnType::Int, false, false),
    ]
}

fn expected_row_columns() -> Vec<ColumnDef> {
    vec![
        col("id", ColumnType::Text, true, false),
        col("table_name", ColumnType::Text, false, false),
        col("row_key", ColumnType::Blob, false, false),
        col("seq", ColumnType::Int, false, false),
        col("deleted", ColumnType::Bool, false, false),
        col("image", ColumnType::Blob, false, false),
    ]
}

fn expected_state_columns() -> Vec<ColumnDef> {
    vec![
        col("id", ColumnType::Text, true, false),
        col("key", ColumnType::Blob, false, false),
        col("value", ColumnType::Blob, false, false),
        col("crc", ColumnType::Int, false, false),
    ]
}

fn expected_search_columns() -> Vec<ColumnDef> {
    vec![
        col("name", ColumnType::Text, true, false),
        col("crc", ColumnType::Int, false, false),
        col("bytes", ColumnType::Blob, false, false),
    ]
}

fn expected_bridge_meta_columns() -> Vec<ColumnDef> {
    vec![
        col("id", ColumnType::Text, true, false),
        col("format_version", ColumnType::Int, false, false),
        col("seq", ColumnType::Int, false, false),
        col("state_entries", ColumnType::Int, false, false),
        col("state_crc", ColumnType::Int, false, false),
        col("search_crc", ColumnType::Int, false, false),
    ]
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn unhex(text: &str) -> Result<Vec<u8>, SyncBridgeError> {
    if text.len() % 2 != 0 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror state id is not hex".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    for i in (0..text.len()).step_by(2) {
        out.push(u8::from_str_radix(&text[i..i + 2], 16).map_err(|_| {
            SyncBridgeError::Corrupt("sync mirror state id has invalid hex".to_string())
        })?);
    }
    Ok(out)
}

pub fn row_id(key: &RowKey) -> String {
    format!("{}:{}", hex(key.table.as_bytes()), hex(&key.key))
}

fn encode_image(image: &RowImage) -> Vec<u8> {
    encode_message(&SyncMessage::Rows {
        rows: vec![image.clone()],
        through: None,
    })
}

fn decode_image(bytes: &[u8]) -> Result<RowImage, SyncBridgeError> {
    match decode_message(bytes) {
        Ok(SyncMessage::Rows { mut rows, .. }) if rows.len() == 1 => Ok(rows.remove(0)),
        Ok(_) => Err(SyncBridgeError::Corrupt(
            "stored sync image is not a single-row message".to_string(),
        )),
        Err(err) => Err(SyncBridgeError::Corrupt(format!(
            "stored sync image decode failed: {err}"
        ))),
    }
}

fn seq_to_value(seq: u64) -> Result<Value, SyncBridgeError> {
    let seq = i64::try_from(seq)
        .map_err(|_| SyncBridgeError::Corrupt("sync seq exceeds i64".to_string()))?;
    Ok(Value::Int(seq))
}

fn seq_from_value(value: &Value) -> Result<u64, SyncBridgeError> {
    match value {
        Value::Int(v) if *v >= 0 => Ok(*v as u64),
        _ => Err(SyncBridgeError::Corrupt(
            "sync seq column is not a non-negative integer".to_string(),
        )),
    }
}

fn int_value(value: u32) -> Value {
    Value::Int(value as i64)
}

fn int_from_value(value: &Value, what: &str) -> Result<u32, SyncBridgeError> {
    match value {
        Value::Int(v) if *v >= 0 && *v <= u32::MAX as i64 => Ok(*v as u32),
        _ => Err(SyncBridgeError::Corrupt(format!(
            "{what} column is not a non-negative 32-bit integer"
        ))),
    }
}

fn validate_schema(
    engine: &TableEngine<impl Environment>,
    name: &str,
    expected: &[ColumnDef],
) -> Result<(), SyncBridgeError> {
    let schema = engine.get_table(name)?;
    if schema.pk_idx != 0 || schema.columns.len() != expected.len() {
        return Err(SyncBridgeError::Corrupt(format!(
            "mirror table {name} has an unexpected schema"
        )));
    }
    for (actual, wanted) in schema.columns.iter().zip(expected.iter()) {
        if actual.name != wanted.name
            || actual.col_type != wanted.col_type
            || actual.nullable != wanted.nullable
            || actual.primary_key != wanted.primary_key
            || actual.generated.is_some()
        {
            return Err(SyncBridgeError::Corrupt(format!(
                "mirror table {name} column {} does not match the deterministic schema",
                actual.name
            )));
        }
    }
    Ok(())
}

fn table_exists(engine: &TableEngine<impl Environment>, name: &str) -> bool {
    !matches!(engine.get_table(name), Err(SchemaError::TableNotFound(_)))
}

pub fn ensure_schema<E: Environment>(engine: &mut TableEngine<E>) -> Result<(), SyncBridgeError> {
    let meta_exists = table_exists(engine, SYNC_META_TABLE);
    let rows_exists = table_exists(engine, SYNC_ROWS_TABLE);
    if meta_exists != rows_exists {
        return Err(SyncBridgeError::Corrupt(
            "only one of the sync mirror tables exists".to_string(),
        ));
    }
    if meta_exists {
        validate_schema(engine, SYNC_META_TABLE, &expected_meta_columns())?;
        validate_schema(engine, SYNC_ROWS_TABLE, &expected_row_columns())?;
        return Ok(());
    }
    engine.create_table(SYNC_META_TABLE, expected_meta_columns(), false)?;
    engine.create_table(SYNC_ROWS_TABLE, expected_row_columns(), false)?;
    Ok(())
}

fn ensure_full_schema<E: Environment>(
    engine: &mut TableEngine<E>,
) -> Result<(), SyncBridgeError> {
    ensure_schema(engine)?;
    let names = [
        SYNC_STATE_TABLE,
        SYNC_SEARCH_TABLE,
        SYNC_BRIDGE_META_TABLE,
    ];
    let flags: Vec<bool> = names
        .iter()
        .map(|name| table_exists(engine, name))
        .collect();
    if flags.iter().any(|v| *v) && !flags.iter().all(|v| *v) {
        return Err(SyncBridgeError::Corrupt(
            "only some full sync mirror tables exist (partial/incomplete state)".to_string(),
        ));
    }
    if flags[0] {
        validate_schema(engine, SYNC_STATE_TABLE, &expected_state_columns())?;
        validate_schema(engine, SYNC_SEARCH_TABLE, &expected_search_columns())?;
        validate_schema(
            engine,
            SYNC_BRIDGE_META_TABLE,
            &expected_bridge_meta_columns(),
        )?;
        return Ok(());
    }
    engine.create_table(SYNC_STATE_TABLE, expected_state_columns(), false)?;
    engine.create_table(SYNC_SEARCH_TABLE, expected_search_columns(), false)?;
    engine.create_table(
        SYNC_BRIDGE_META_TABLE,
        expected_bridge_meta_columns(),
        false,
    )?;
    Ok(())
}

fn row_values(image: &RowImage) -> Result<Vec<Value>, SyncBridgeError> {
    Ok(vec![
        Value::Text(row_id(&image.key)),
        Value::Text(image.key.table.clone()),
        Value::Blob(image.key.key.clone()),
        seq_to_value(image.seq)?,
        Value::Bool(image.deleted),
        Value::Blob(encode_image(image)),
    ])
}

fn parse_row(values: &[Value]) -> Result<RowImage, SyncBridgeError> {
    if values.len() != 6 {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror row has wrong column count".to_string(),
        ));
    }
    let id = match &values[0] {
        Value::Text(v) => v,
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror id is not text".to_string(),
            ))
        }
    };
    let table_name = match &values[1] {
        Value::Text(v) => v.clone(),
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror table_name is not text".to_string(),
            ))
        }
    };
    let row_key = match &values[2] {
        Value::Blob(v) => v.clone(),
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror row_key is not blob".to_string(),
            ))
        }
    };
    let seq = seq_from_value(&values[3])?;
    let deleted = match &values[4] {
        Value::Bool(v) => *v,
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror deleted is not bool".to_string(),
            ))
        }
    };
    let image_bytes = match &values[5] {
        Value::Blob(v) => v,
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror image is not blob".to_string(),
            ))
        }
    };
    let image = decode_image(image_bytes)?;
    if image.key.table != table_name
        || image.key.key != row_key
        || image.seq != seq
        || image.deleted != deleted
        || row_id(&image.key) != *id
    {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror row columns disagree with stored image".to_string(),
        ));
    }
    Ok(image)
}

/// Reads and validates the legacy rows/meta snapshot. `Ok(None)` means the
/// mirror tables have not been created yet; corruption fails closed.
pub fn load_snapshot<E: Environment>(
    engine: &TableEngine<E>,
) -> Result<Option<SqlSnapshot>, SyncBridgeError> {
    let meta_exists = table_exists(engine, SYNC_META_TABLE);
    let rows_exists = table_exists(engine, SYNC_ROWS_TABLE);
    if !meta_exists && !rows_exists {
        return Ok(None);
    }
    if meta_exists != rows_exists {
        return Err(SyncBridgeError::Corrupt(
            "only one of the sync mirror tables exists".to_string(),
        ));
    }
    validate_schema(engine, SYNC_META_TABLE, &expected_meta_columns())?;
    validate_schema(engine, SYNC_ROWS_TABLE, &expected_row_columns())?;
    let meta = engine.get_by_pk(SYNC_META_TABLE, &Value::Text(META_ID.to_string()))?;
    let meta_seq = match meta {
        Some(values) => {
            if values.len() != 2 || values[0] != Value::Text(META_ID.to_string()) {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror meta row has an unexpected shape".to_string(),
                ));
            }
            seq_from_value(&values[1])?
        }
        None => {
            let discovered = engine.scan_table(SYNC_ROWS_TABLE)?;
            if !discovered.is_empty() {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror rows exist without meta row".to_string(),
                ));
            }
            return Ok(None);
        }
    };
    let mut rows = Vec::new();
    for values in engine.scan_table(SYNC_ROWS_TABLE)? {
        let image = parse_row(&values)?;
        if image.seq > meta_seq {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror row seq exceeds meta seq".to_string(),
            ));
        }
        rows.push(image);
    }
    rows.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(Some(SqlSnapshot {
        seq: meta_seq,
        rows,
    }))
}

fn state_entry_crc(key: &[u8], value: &[u8]) -> u32 {
    let mut hasher = Crc32c::new();
    hasher.update(key);
    hasher.update(value);
    hasher.finalize()
}

fn state_digest(state: &BTreeMap<Vec<u8>, Vec<u8>>) -> u32 {
    let mut hasher = Crc32c::new();
    for (key, value) in state {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key);
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value);
    }
    hasher.finalize()
}

fn search_digest(search: &[(String, Vec<u8>)]) -> u32 {
    let mut sorted: Vec<&(String, Vec<u8>)> = search.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Crc32c::new();
    for (name, bytes) in sorted {
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    hasher.finalize()
}

fn search_entry_crc(name: &str, bytes: &[u8]) -> u32 {
    let mut hasher = Crc32c::new();
    hasher.update(name.as_bytes());
    hasher.update(bytes);
    hasher.finalize()
}

fn validate_search_name(name: &str) -> Result<(), SyncBridgeError> {
    if name.is_empty()
        || name.len() > 128
        || name == "."
        || name == ".."
        || name
            .bytes()
            .any(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-'))
    {
        return Err(SyncBridgeError::Corrupt(format!(
            "sync mirror search index name {name:?} is invalid"
        )));
    }
    Ok(())
}

fn validate_full_snapshot(snapshot: &SyncStateSnapshot) -> Result<(), SyncBridgeError> {
    let Some(state) = &snapshot.state else {
        return Err(SyncBridgeError::Corrupt(
            "full sync mirror snapshot is missing authority state".to_string(),
        ));
    };
    for key in state.keys() {
        if !key.starts_with(b"a:") {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror authority state key is outside the authority namespace".to_string(),
            ));
        }
    }
    let state_seq = match state.get(AUTHORITY_SEQ_KEY) {
        Some(bytes) => bytes
            .as_slice()
            .try_into()
            .ok()
            .map(u64::from_le_bytes)
            .filter(|seq| *seq == snapshot.seq)
            .ok_or_else(|| {
                SyncBridgeError::Corrupt(
                    "sync mirror authority state seq disagrees with snapshot seq".to_string(),
                )
            })?,
        None if snapshot.seq == 0 => 0,
        None => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror authority state is missing seq metadata".to_string(),
            ))
        }
    };
    let _ = state_seq;
    let mut names = BTreeSet::new();
    for (name, _) in &snapshot.search {
        validate_search_name(name)?;
        if !names.insert(name.clone()) {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror snapshot has duplicate search index names".to_string(),
            ));
        }
    }
    Ok(())
}

type LoadedStateAndSearch = (
    BTreeMap<Vec<u8>, Vec<u8>>,
    Vec<(String, Vec<u8>)>,
    u64,
);

fn load_state_and_search<E: Environment>(
    engine: &TableEngine<E>,
) -> Result<Option<LoadedStateAndSearch>, SyncBridgeError> {
    let names = [
        SYNC_STATE_TABLE,
        SYNC_SEARCH_TABLE,
        SYNC_BRIDGE_META_TABLE,
    ];
    let flags: Vec<bool> = names
        .iter()
        .map(|name| table_exists(engine, name))
        .collect();
    if !flags.iter().any(|v| *v) {
        return Ok(None);
    }
    if !flags.iter().all(|v| *v) {
        return Err(SyncBridgeError::Corrupt(
            "only some full sync mirror tables exist (partial/incomplete state)".to_string(),
        ));
    }
    validate_schema(engine, SYNC_STATE_TABLE, &expected_state_columns())?;
    validate_schema(engine, SYNC_SEARCH_TABLE, &expected_search_columns())?;
    validate_schema(
        engine,
        SYNC_BRIDGE_META_TABLE,
        &expected_bridge_meta_columns(),
    )?;
    let meta = engine
        .get_by_pk(
            SYNC_BRIDGE_META_TABLE,
            &Value::Text(BRIDGE_META_ID.to_string()),
        )?
        .ok_or_else(|| {
            SyncBridgeError::Corrupt("sync mirror bridge meta row is missing".to_string())
        })?;
    if meta.len() != 6 || meta[0] != Value::Text(BRIDGE_META_ID.to_string()) {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror bridge meta row has an unexpected shape".to_string(),
        ));
    }
    let format_version = match &meta[1] {
        Value::Int(v) => *v,
        _ => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror bridge format_version is not an integer".to_string(),
            ))
        }
    };
    if format_version != BRIDGE_FORMAT_VERSION {
        return Err(SyncBridgeError::Corrupt(format!(
            "unsupported sync mirror bridge format version {format_version}"
        )));
    }
    let meta_seq = seq_from_value(&meta[2])?;
    let expected_entries = seq_from_value(&meta[3])? as usize;
    let expected_state_crc = int_from_value(&meta[4], "state_crc")?;
    let expected_search_crc = int_from_value(&meta[5], "search_crc")?;

    let mut state = BTreeMap::new();
    for values in engine.scan_table(SYNC_STATE_TABLE)? {
        if values.len() != 4 {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror state row has wrong column count".to_string(),
            ));
        }
        let id = match &values[0] {
            Value::Text(v) => v.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror state id is not text".to_string(),
                ))
            }
        };
        let key = match &values[1] {
            Value::Blob(v) => v.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror state key is not blob".to_string(),
                ))
            }
        };
        let value = match &values[2] {
            Value::Blob(v) => v.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror state value is not blob".to_string(),
                ))
            }
        };
        let stored_crc = int_from_value(&values[3], "state crc")?;
        if unhex(&id)? != key || hex(&key) != id {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror state id does not match key bytes".to_string(),
            ));
        }
        if stored_crc != state_entry_crc(&key, &value) {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror state row checksum mismatch".to_string(),
            ));
        }
        if state.insert(key, value).is_some() {
            return Err(SyncBridgeError::Corrupt(
                "duplicate sync mirror state key".to_string(),
            ));
        }
    }
    if state.len() != expected_entries {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror state entry count mismatch".to_string(),
        ));
    }
    if state_digest(&state) != expected_state_crc {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror state aggregate checksum mismatch".to_string(),
        ));
    }
    let mut search = Vec::new();
    for values in engine.scan_table(SYNC_SEARCH_TABLE)? {
        if values.len() != 3 {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror search row has wrong column count".to_string(),
            ));
        }
        let name = match &values[0] {
            Value::Text(v) => v.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror search name is not text".to_string(),
                ))
            }
        };
        validate_search_name(&name)?;
        let stored_crc = int_from_value(&values[1], "search crc")?;
        let bytes = match &values[2] {
            Value::Blob(v) => v.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror search bytes is not blob".to_string(),
                ))
            }
        };
        if stored_crc != search_entry_crc(&name, &bytes) {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror search row checksum mismatch".to_string(),
            ));
        }
        search.push((name, bytes));
    }
    search.sort_by(|a, b| a.0.cmp(&b.0));
    if search_digest(&search) != expected_search_crc {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror search aggregate checksum mismatch".to_string(),
        ));
    }
    Ok(Some((state, search, meta_seq)))
}

/// Reads and validates the full mirror snapshot (legacy rows/meta plus full
/// authority state and search snapshots when present).
pub fn load_full_snapshot<E: Environment>(
    engine: &TableEngine<E>,
) -> Result<Option<SyncStateSnapshot>, SyncBridgeError> {
    let old = load_snapshot(engine)?;
    let new_tables = [SYNC_STATE_TABLE, SYNC_SEARCH_TABLE, SYNC_BRIDGE_META_TABLE];
    let flags: Vec<bool> = new_tables
        .iter()
        .map(|name| table_exists(engine, name))
        .collect();
    if !flags.iter().any(|v| *v) {
        return Ok(old.map(|snap| SyncStateSnapshot {
            seq: snap.seq,
            rows: snap.rows,
            state: None,
            search: Vec::new(),
        }));
    }
    if !flags.iter().all(|v| *v) {
        return Err(SyncBridgeError::Corrupt(
            "only some full sync mirror tables exist (partial/incomplete state)".to_string(),
        ));
    }
    let Some(old) = old else {
        return Err(SyncBridgeError::Corrupt(
            "full sync mirror tables exist without base rows/meta tables (partial state)"
                .to_string(),
        ));
    };
    let (state, search, meta_seq) = load_state_and_search(engine)?.ok_or_else(|| {
        SyncBridgeError::Corrupt("full sync mirror tables are missing".to_string())
    })?;
    if meta_seq != old.seq {
        return Err(SyncBridgeError::Corrupt(format!(
            "sync mirror bridge meta seq {meta_seq} disagrees with rows meta seq {}",
            old.seq
        )));
    }
    let authority_seq = match state.get(AUTHORITY_SEQ_KEY) {
        Some(bytes) => bytes
            .as_slice()
            .try_into()
            .ok()
            .map(u64::from_le_bytes)
            .ok_or_else(|| {
                SyncBridgeError::Corrupt("sync mirror state seq metadata is corrupt".to_string())
            })?,
        None if old.seq == 0 => 0,
        None => {
            return Err(SyncBridgeError::Corrupt(
                "sync mirror state is missing seq metadata".to_string(),
            ))
        }
    };
    if authority_seq != old.seq {
        return Err(SyncBridgeError::Corrupt(
            "sync mirror state seq disagrees with rows meta seq".to_string(),
        ));
    }
    Ok(Some(SyncStateSnapshot {
        seq: old.seq,
        rows: old.rows,
        state: Some(state),
        search,
    }))
}

fn check_rows(rows: &[RowImage]) -> Result<BTreeMap<RowKey, RowImage>, SyncBridgeError> {
    let mut map = BTreeMap::new();
    for row in rows {
        if row.key.table.is_empty() {
            return Err(SyncBridgeError::Corrupt(
                "sync row table must not be empty".to_string(),
            ));
        }
        map.insert(row.key.clone(), row.clone());
    }
    Ok(map)
}

fn meta_row(seq: u64) -> Result<Vec<Value>, SyncBridgeError> {
    Ok(vec![Value::Text(META_ID.to_string()), seq_to_value(seq)?])
}

fn bridge_meta_row(
    seq: u64,
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
    search: &[(String, Vec<u8>)],
) -> Result<Vec<Value>, SyncBridgeError> {
    Ok(vec![
        Value::Text(BRIDGE_META_ID.to_string()),
        Value::Int(BRIDGE_FORMAT_VERSION),
        seq_to_value(seq)?,
        Value::Int(state.len() as i64),
        int_value(state_digest(state)),
        int_value(search_digest(search)),
    ])
}

fn existing_rows_by_id<E: Environment>(
    engine: &TableEngine<E>,
) -> Result<BTreeMap<String, Vec<Value>>, SyncBridgeError> {
    let mut out = BTreeMap::new();
    for values in engine.scan_table(SYNC_ROWS_TABLE)? {
        let id = match values.first() {
            Some(Value::Text(id)) => id.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(
                    "sync mirror row id is not text".to_string(),
                ))
            }
        };
        if out.insert(id, values).is_some() {
            return Err(SyncBridgeError::Corrupt(
                "duplicate sync mirror row id".to_string(),
            ));
        }
    }
    Ok(out)
}

fn existing_by_pk<E: Environment>(
    engine: &TableEngine<E>,
    table: &str,
) -> Result<BTreeMap<String, Vec<Value>>, SyncBridgeError> {
    let mut out = BTreeMap::new();
    for values in engine.scan_table(table)? {
        let id = match values.first() {
            Some(Value::Text(id)) => id.clone(),
            _ => {
                return Err(SyncBridgeError::Corrupt(format!(
                    "{table} id is not text"
                )))
            }
        };
        if out.insert(id, values).is_some() {
            return Err(SyncBridgeError::Corrupt(format!(
                "duplicate {table} row id"
            )));
        }
    }
    Ok(out)
}

type RowOp = (String, Option<Vec<Value>>, Option<Vec<Value>>);

fn diff_values(
    existing: &BTreeMap<String, Vec<Value>>,
    target: &BTreeMap<String, Vec<Value>>,
    replace_all: bool,
    ops: &mut Vec<RowOp>,
    report: &mut MirrorReport,
) {
    if replace_all {
        for (id, old) in existing {
            if !target.contains_key(id) {
                ops.push((id.clone(), Some(old.clone()), None));
                report.deleted += 1;
            }
        }
    }
    for (id, new_values) in target {
        match existing.get(id) {
            Some(old) if *old == *new_values => {}
            Some(old) => {
                ops.push((id.clone(), Some(old.clone()), Some(new_values.clone())));
                report.updated += 1;
            }
            None => {
                ops.push((id.clone(), None, Some(new_values.clone())));
                report.inserted += 1;
            }
        }
    }
}

fn apply_ops<E: Environment>(
    engine: &mut TableEngine<E>,
    table: &str,
    ops: &[RowOp],
) -> Result<(), SyncBridgeError> {
    for (_id, old, new) in ops {
        match (old, new) {
            (Some(old), None) => {
                engine.delete_rows(table, std::slice::from_ref(old))?;
            }
            (Some(old), Some(new)) => {
                engine.update_rows_by_pk(table, vec![(old.clone(), new.clone())])?;
            }
            (None, Some(new)) => {
                engine.insert_row(table, new.clone())?;
            }
            (None, None) => {}
        }
    }
    Ok(())
}

fn diff_and_apply<E: Environment>(
    engine: &mut TableEngine<E>,
    seq: u64,
    target: &BTreeMap<RowKey, RowImage>,
    replace_all: bool,
) -> Result<MirrorReport, SyncBridgeError> {
    let had_tables = table_exists(engine, SYNC_META_TABLE) && table_exists(engine, SYNC_ROWS_TABLE);
    ensure_schema(engine)?;
    let current = load_snapshot(engine)?;
    if !replace_all && (!had_tables || current.is_none()) && seq > 0 {
        return Err(SyncBridgeError::Corrupt(
            "SQL sync mirror tables/meta are missing; refusing incremental apply".to_string(),
        ));
    }
    let current_seq = current.as_ref().map(|s| s.seq).unwrap_or(0);
    if replace_all && current_seq > seq {
        return Err(SyncBridgeError::Conflict(format!(
            "refusing to regress SQL sync mirror from seq {current_seq} to {seq}"
        )));
    }
    if !replace_all && current_seq > seq {
        return Err(SyncBridgeError::Conflict(format!(
            "sync mirror seq {current_seq} is ahead of apply seq {seq}"
        )));
    }
    let existing = existing_rows_by_id(engine)?;
    let mut target_rows = BTreeMap::new();
    for image in target.values() {
        target_rows.insert(row_id(&image.key), row_values(image)?);
    }
    let mut report = MirrorReport::default();
    let mut ops = Vec::new();
    diff_values(
        &existing,
        &target_rows,
        replace_all,
        &mut ops,
        &mut report,
    );
    let old_meta = if current.is_some() {
        engine.get_by_pk(SYNC_META_TABLE, &Value::Text(META_ID.to_string()))?
    } else {
        None
    };
    let new_meta = meta_row(seq)?;
    let meta_changed = old_meta.as_ref() != Some(&new_meta);
    if !ops.is_empty() || meta_changed {
        engine.begin_transaction()?;
        let result = (|| -> Result<(), SyncBridgeError> {
            apply_ops(engine, SYNC_ROWS_TABLE, &ops)?;
            match old_meta {
                Some(old) => {
                    if meta_changed {
                        engine.update_rows_by_pk(
                            SYNC_META_TABLE,
                            vec![(old, new_meta.clone())],
                        )?;
                    }
                }
                None => {
                    engine.insert_row(SYNC_META_TABLE, new_meta.clone())?;
                }
            }
            Ok(())
        })();
        match result {
            Ok(()) => {
                engine.commit_transaction()?;
            }
            Err(err) => {
                let _ = engine.rollback_transaction();
                return Err(err);
            }
        }
    }
    Ok(report)
}

fn apply_full_snapshot<E: Environment>(
    engine: &mut TableEngine<E>,
    snapshot: &SyncStateSnapshot,
    replace_rows: bool,
) -> Result<MirrorReport, SyncBridgeError> {
    validate_full_snapshot(snapshot)?;
    let target_rows = check_rows(&snapshot.rows)?;
    let state = snapshot
        .state
        .as_ref()
        .expect("validated full snapshot state");
    let current = load_full_snapshot(engine)?;
    let current_has_rows = current.is_some();
    let current_seq = current.as_ref().map(|s| s.seq).unwrap_or(0);
    if !replace_rows && !current_has_rows && snapshot.seq > 0 {
        return Err(SyncBridgeError::Corrupt(
            "SQL sync mirror tables/meta are missing; refusing incremental apply".to_string(),
        ));
    }
    if replace_rows && current_seq > snapshot.seq {
        return Err(SyncBridgeError::Conflict(format!(
            "refusing to regress SQL sync mirror from seq {current_seq} to {}",
            snapshot.seq
        )));
    }
    if !replace_rows && current_seq > snapshot.seq {
        return Err(SyncBridgeError::Conflict(format!(
            "sync mirror seq {current_seq} is ahead of apply seq {}",
            snapshot.seq
        )));
    }
    ensure_full_schema(engine)?;
    let had_full_tables = current.as_ref().is_some_and(|s| s.state.is_some());
    let existing_rows = existing_rows_by_id(engine)?;
    let existing_state = existing_by_pk(engine, SYNC_STATE_TABLE)?;
    let existing_search = existing_by_pk(engine, SYNC_SEARCH_TABLE)?;

    let mut target_row_values = BTreeMap::new();
    for image in target_rows.values() {
        target_row_values.insert(row_id(&image.key), row_values(image)?);
    }
    let mut target_state_values = BTreeMap::new();
    for (key, value) in state {
        target_state_values.insert(
            hex(key),
            vec![
                Value::Text(hex(key)),
                Value::Blob(key.clone()),
                Value::Blob(value.clone()),
                int_value(state_entry_crc(key, value)),
            ],
        );
    }
    let mut sorted_search: Vec<(String, Vec<u8>)> = snapshot.search.clone();
    sorted_search.sort_by(|a, b| a.0.cmp(&b.0));
    let mut target_search_values = BTreeMap::new();
    for (name, bytes) in &sorted_search {
        target_search_values.insert(
            name.clone(),
            vec![
                Value::Text(name.clone()),
                int_value(search_entry_crc(name, bytes)),
                Value::Blob(bytes.clone()),
            ],
        );
    }

    let mut report = MirrorReport::default();
    let mut row_ops = Vec::new();
    diff_values(
        &existing_rows,
        &target_row_values,
        replace_rows,
        &mut row_ops,
        &mut report,
    );
    let mut state_ops = Vec::new();
    diff_values(
        &existing_state,
        &target_state_values,
        true,
        &mut state_ops,
        &mut report,
    );
    let mut search_ops = Vec::new();
    diff_values(
        &existing_search,
        &target_search_values,
        true,
        &mut search_ops,
        &mut report,
    );
    let old_meta = if current_has_rows {
        engine.get_by_pk(SYNC_META_TABLE, &Value::Text(META_ID.to_string()))?
    } else {
        None
    };
    let new_meta = meta_row(snapshot.seq)?;
    let meta_changed = old_meta.as_ref() != Some(&new_meta);
    let old_bridge_meta = if had_full_tables {
        engine.get_by_pk(
            SYNC_BRIDGE_META_TABLE,
            &Value::Text(BRIDGE_META_ID.to_string()),
        )?
    } else {
        None
    };
    let new_bridge_meta = bridge_meta_row(snapshot.seq, state, &sorted_search)?;
    let bridge_meta_changed = old_bridge_meta.as_ref() != Some(&new_bridge_meta);
    if !row_ops.is_empty()
        || !state_ops.is_empty()
        || !search_ops.is_empty()
        || meta_changed
        || bridge_meta_changed
    {
        engine.begin_transaction()?;
        let result = (|| -> Result<(), SyncBridgeError> {
            apply_ops(engine, SYNC_ROWS_TABLE, &row_ops)?;
            apply_ops(engine, SYNC_STATE_TABLE, &state_ops)?;
            apply_ops(engine, SYNC_SEARCH_TABLE, &search_ops)?;
            match old_meta {
                Some(old) => {
                    if meta_changed {
                        engine.update_rows_by_pk(
                            SYNC_META_TABLE,
                            vec![(old, new_meta.clone())],
                        )?;
                    }
                }
                None => {
                    engine.insert_row(SYNC_META_TABLE, new_meta.clone())?;
                }
            }
            match old_bridge_meta {
                Some(old) => {
                    if bridge_meta_changed {
                        engine.update_rows_by_pk(
                            SYNC_BRIDGE_META_TABLE,
                            vec![(old, new_bridge_meta.clone())],
                        )?;
                    }
                }
                None => {
                    engine.insert_row(SYNC_BRIDGE_META_TABLE, new_bridge_meta.clone())?;
                }
            }
            Ok(())
        })();
        match result {
            Ok(()) => {
                engine.commit_transaction()?;
            }
            Err(err) => {
                let _ = engine.rollback_transaction();
                return Err(err);
            }
        }
    }
    Ok(report)
}

/// Incrementally mirrors touched accepted post-images at authority `seq`
/// (legacy rows/meta only bridge API).
pub fn mirror_commit<E: Environment>(
    engine: &mut TableEngine<E>,
    seq: u64,
    rows: &[RowImage],
) -> Result<MirrorReport, SyncBridgeError> {
    let target = check_rows(rows)?;
    diff_and_apply(engine, seq, &target, false)
}

/// Replaces the legacy rows/meta mirror with a full row snapshot.
pub fn reconcile<E: Environment>(
    engine: &mut TableEngine<E>,
    seq: u64,
    rows: &[RowImage],
) -> Result<MirrorReport, SyncBridgeError> {
    let target = check_rows(rows)?;
    diff_and_apply(engine, seq, &target, true)
}

/// Reconciles the complete mirror (rows/meta + authority state + search
/// snapshots) from a validated authority snapshot.
pub fn reconcile_full<E: Environment>(
    engine: &mut TableEngine<E>,
    snapshot: &SyncStateSnapshot,
) -> Result<MirrorReport, SyncBridgeError> {
    apply_full_snapshot(engine, snapshot, true)
}

/// WAL replicator hook used by HA primary wiring.
pub trait WalReplicator: Send + Sync {
    fn replicate(&self, frames: &[WalFrame]) -> Result<(), String>;
}

/// `SyncMirror` implementation over a shared SQL `TableEngine` mutex.
pub struct SqlSyncMirror<E: Environment> {
    engine: Arc<Mutex<TableEngine<E>>>,
    replicator: Option<Arc<dyn WalReplicator>>,
    read_only: bool,
    pending_replication: Mutex<Vec<WalFrame>>,
}

impl<E: Environment> SqlSyncMirror<E> {
    pub fn new(
        engine: Arc<Mutex<TableEngine<E>>>,
        replicator: Option<Arc<dyn WalReplicator>>,
        read_only: bool,
    ) -> Self {
        Self {
            engine,
            replicator,
            read_only,
            pending_replication: Mutex::new(Vec::new()),
        }
    }

    pub fn read_snapshot(&self) -> Result<Option<SqlSnapshot>, String> {
        let guard = self
            .engine
            .lock()
            .map_err(|_| "SQL engine mutex poisoned".to_string())?;
        load_snapshot(&*guard).map_err(|e| e.to_string())
    }

    pub fn read_full_snapshot(&self) -> Result<Option<SyncStateSnapshot>, String> {
        let guard = self
            .engine
            .lock()
            .map_err(|_| "SQL engine mutex poisoned".to_string())?;
        load_full_snapshot(&*guard).map_err(|e| e.to_string())
    }

    fn mutate<T>(
        &self,
        apply: impl FnOnce(&mut TableEngine<E>) -> Result<T, SyncBridgeError>,
    ) -> Result<T, String> {
        if self.read_only {
            return Err("sync SQL mirror is read-only on this node".to_string());
        }
        let mut guard = self
            .engine
            .lock()
            .map_err(|_| "SQL engine mutex poisoned".to_string())?;
        // Retry any previously failed WAL replication before accepting new
        // mirror work; fail closed while the outbox cannot drain.
        if let Some(replicator) = &self.replicator {
            let pending = {
                let mut slot = self
                    .pending_replication
                    .lock()
                    .map_err(|_| "mirror replication outbox poisoned".to_string())?;
                std::mem::take(&mut *slot)
            };
            if !pending.is_empty() {
                if let Err(err) = replicator.replicate(&pending) {
                    if let Ok(mut slot) = self.pending_replication.lock() {
                        *slot = pending;
                    }
                    return Err(err);
                }
            }
        }
        let capture = self.replicator.is_some();
        if capture {
            guard.store_mut().begin_wal_capture();
        }
        let result = apply(&mut guard);
        let frames = if capture {
            guard.store_mut().take_wal_capture()
        } else {
            Vec::new()
        };
        let value = result.map_err(|e| e.to_string())?;
        if let (Some(replicator), false) = (&self.replicator, frames.is_empty()) {
            if let Err(err) = replicator.replicate(&frames) {
                if let Ok(mut slot) = self.pending_replication.lock() {
                    slot.extend(frames);
                }
                return Err(err);
            }
        }
        Ok(value)
    }
}

impl<E> SqlSyncMirror<E>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    pub fn apply(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        self.mutate(|engine| mirror_commit(engine, seq, rows).map(|_| ()))
    }

    pub fn reconcile(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        if self.read_only {
            let target = check_rows(rows).map_err(|e| e.to_string())?;
            let current = self.read_snapshot()?;
            let matches = match current {
                Some(snap) => {
                    snap.seq == seq
                        && snap.rows.len() == target.len()
                        && snap.rows.iter().all(|row| target.get(&row.key) == Some(row))
                }
                None => seq == 0 && target.is_empty(),
            };
            return if matches {
                Ok(())
            } else {
                Err("sync SQL mirror is read-only and differs from authority".to_string())
            };
        }
        self.mutate(|engine| reconcile(engine, seq, rows).map(|_| ()))
    }

    pub fn apply_full(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        if self.read_only {
            return self.reconcile_full(snapshot);
        }
        self.mutate(|engine| apply_full_snapshot(engine, snapshot, true).map(|_| ()))
    }

    pub fn reconcile_full(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        if self.read_only {
            let current = self.read_full_snapshot()?;
            let matches = match current {
                Some(snap) => {
                    snap.seq == snapshot.seq
                        && snap.rows == snapshot.rows
                        && snap.state == snapshot.state
                        && snap.search == snapshot.search
                }
                None => {
                    snapshot.seq == 0
                        && snapshot.rows.is_empty()
                        && snapshot
                            .state
                            .as_ref()
                            .map_or(true, |state| state.is_empty())
                        && snapshot.search.is_empty()
                }
            };
            return if matches {
                Ok(())
            } else {
                Err("sync SQL mirror is read-only and differs from authority".to_string())
            };
        }
        self.mutate(|engine| reconcile_full(engine, snapshot).map(|_| ()))
    }
}

impl<E> SyncMirror for SqlSyncMirror<E>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    fn load_snapshot(&self) -> Result<Option<(u64, Vec<RowImage>)>, String> {
        self.read_snapshot()
            .map(|snap| snap.map(|snap| (snap.seq, snap.rows)))
    }

    fn reconcile(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        SqlSyncMirror::reconcile(self, seq, rows)
    }

    fn apply(&self, seq: u64, rows: &[RowImage]) -> Result<(), String> {
        SqlSyncMirror::apply(self, seq, rows)
    }

    fn load_state_snapshot(&self) -> Result<Option<SyncStateSnapshot>, String> {
        self.read_full_snapshot()
    }

    fn reconcile_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        SqlSyncMirror::reconcile_full(self, snapshot)
    }

    fn apply_state(&self, snapshot: &SyncStateSnapshot) -> Result<(), String> {
        SqlSyncMirror::apply_full(self, snapshot)
    }

    fn ensure_writable(&self) -> Result<(), String> {
        if self.read_only {
            Err("sync SQL mirror is read-only on this node".to_string())
        } else {
            Ok(())
        }
    }
}
