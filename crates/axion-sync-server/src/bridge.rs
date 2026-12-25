//! Declarative sync-authority -> SQL `TableEngine` mirror.
//!
//! Accepted sync post-images are written into deterministic SQL tables
//! (`axion_sync_rows`, `axion_sync_meta`) through typed row operations, never
//! by replaying client mutators/SQL. The mirrored tables participate in normal
//! SQL checkpoints, online backup/restore, and HA WAL replication.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axion_hal::Environment;
use axion_schema::{
    ColumnDef, ColumnType, SchemaError, TableEngine, Value,
};
use axion_storage::WalFrame;
use axion_sync::{decode_message, encode_message, RowImage, RowKey, SyncMessage};

use super::SyncMirror;

pub const SYNC_ROWS_TABLE: &str = "axion_sync_rows";
pub const SYNC_META_TABLE: &str = "axion_sync_meta";
const META_ID: &str = "authority";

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

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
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
        Ok(SyncMessage::Rows { mut rows, .. }) if rows.len() == 1 => {
            Ok(rows.remove(0))
        }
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

/// Reads and validates the mirrored snapshot. `Ok(None)` means the mirror
/// tables have not been created yet; corruption fails closed.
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

fn check_rows(rows: &[RowImage]) -> Result<BTreeMap<RowKey, RowImage>, SyncBridgeError> {
    let mut map = BTreeMap::new();
    for row in rows {
        if row.key.table.is_empty() {
            return Err(SyncBridgeError::Corrupt(
                "sync row table must not be empty".to_string(),
            ));
        }
        // Reject malformed cells by encoding/decoding? encode_image is enough for output,
        // but decode validates the wire shape during snapshot reads.
        map.insert(row.key.clone(), row.clone());
    }
    Ok(map)
}

fn meta_row(seq: u64) -> Result<Vec<Value>, SyncBridgeError> {
    Ok(vec![Value::Text(META_ID.to_string()), seq_to_value(seq)?])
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
    let want_ids: std::collections::BTreeSet<String> =
        target.keys().map(row_id).collect();
    let mut report = MirrorReport::default();
    let mut ops = Vec::new();
    if replace_all {
        for (id, values) in &existing {
            if !want_ids.contains(id) {
                ops.push((id.clone(), Some(values.clone()), None));
                report.deleted += 1;
            }
        }
    }
    for image in target.values() {
        let id = row_id(&image.key);
        let new_values = row_values(image)?;
        match existing.get(&id) {
            Some(old) if *old == new_values => {}
            Some(old) => {
                ops.push((id, Some(old.clone()), Some(new_values)));
                report.updated += 1;
            }
            None => {
                ops.push((id, None, Some(new_values)));
                report.inserted += 1;
            }
        }
    }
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
            for (_id, old, new) in &ops {
                match (old, new) {
                    (Some(old), None) => {
                        engine.delete_rows(SYNC_ROWS_TABLE, std::slice::from_ref(old))?;
                    }
                    (Some(old), Some(new)) => {
                        engine.update_rows_by_pk(
                            SYNC_ROWS_TABLE,
                            vec![(old.clone(), new.clone())],
                        )?;
                    }
                    (None, Some(new)) => {
                        engine.insert_row(SYNC_ROWS_TABLE, new.clone())?;
                    }
                    (None, None) => {}
                }
            }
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

/// Incrementally mirrors touched accepted post-images at authority `seq`.
pub fn mirror_commit<E: Environment>(
    engine: &mut TableEngine<E>,
    seq: u64,
    rows: &[RowImage],
) -> Result<MirrorReport, SyncBridgeError> {
    let target = check_rows(rows)?;
    diff_and_apply(engine, seq, &target, false)
}

/// Replaces the mirror with a full authority snapshot, deleting stale rows.
pub fn reconcile<E: Environment>(
    engine: &mut TableEngine<E>,
    seq: u64,
    rows: &[RowImage],
) -> Result<MirrorReport, SyncBridgeError> {
    let target = check_rows(rows)?;
    diff_and_apply(engine, seq, &target, true)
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
        }
    }

    pub fn read_snapshot(&self) -> Result<Option<SqlSnapshot>, String> {
        let guard = self
            .engine
            .lock()
            .map_err(|_| "SQL engine mutex poisoned".to_string())?;
        load_snapshot(&*guard).map_err(|e| e.to_string())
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
        let replicate_result = match (&self.replicator, frames.is_empty()) {
            (Some(replicator), false) => replicator.replicate(&frames),
            _ => Ok(()),
        };
        let value = result.map_err(|e| e.to_string())?;
        replicate_result?;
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
                        && snap
                            .rows
                            .iter()
                            .all(|row| target.get(&row.key) == Some(row))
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

    fn ensure_writable(&self) -> Result<(), String> {
        if self.read_only {
            Err("sync SQL mirror is read-only on this node".to_string())
        } else {
            Ok(())
        }
    }
}
