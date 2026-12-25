//! Modular storage engine traits and WAL-backed `RowStore` with atomic `WriteBatch`,
//! CRC32C-verified checkpoints, WAL segment rotation, and MVCC snapshot isolation.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;

use axion_hal::{crc32c, Environment, IoError, IoResult, StorageFile};
use axion_wal::{inspect_wal, Wal};

mod locks;
mod lsm;
pub use locks::{KeyLockTable, LockMode, LockWaiter};
pub use lsm::{
    repair_lsm_store, verify_lsm_store, CompactionStrategy, IsolationLevel, LsmConfig, LsmStore,
    SyncPolicy, TransactionOverlay, TransactionStage,
};

pub(crate) const OP_PUT: u8 = 0x01;
pub(crate) const OP_DELETE: u8 = 0x02;
pub(crate) const OP_BATCH: u8 = 0x03;
pub(crate) const OP_DELETE_RANGE: u8 = 0x04;

const MANIFEST_MAGIC: u32 = 0x4158_4D4E; // "AXMN"
const SNAPSHOT_MAGIC: u32 = 0x4158_534E; // "AXSN"
const FORMAT_VERSION: u32 = 1;
const MANIFEST_SIZE: usize = 28;
const SNAPSHOT_HEADER_SIZE: usize = 24;

type VersionList = Vec<(u64, Option<Vec<u8>>)>;

/// A captured WAL record: the assigned LSN and exact encoded mutation payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFrame {
    pub lsn: u64,
    pub payload: Vec<u8>,
}

/// A single mutation inside an atomic `WriteBatch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    /// Half-open range tombstone `[start, end)`; empty when `start >= end`.
    DeleteRange { start: Vec<u8>, end: Vec<u8> },
}

/// Ordered list of mutations applied atomically as a single WAL frame.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    ops: Vec<BatchOp>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            ops: Vec::with_capacity(capacity),
        }
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.ops.push(BatchOp::Put {
            key: key.into(),
            value: value.into(),
        });
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) {
        self.ops.push(BatchOp::Delete { key: key.into() });
    }

    /// Adds an atomic half-open range tombstone deleting all keys in `[start, end)`.
    pub fn delete_range(&mut self, start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>) {
        self.ops.push(BatchOp::DeleteRange {
            start: start.into(),
            end: end.into(),
        });
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn ops(&self) -> &[BatchOp] {
        &self.ops
    }

    pub(crate) fn into_ops(self) -> Vec<BatchOp> {
        self.ops
    }
}

/// Summary returned by `RowStore::checkpoint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointStats {
    pub checkpoint_lsn: u64,
    pub wal_generation: u64,
    pub entries_written: usize,
}

/// A single problem reported by scrub/verify tooling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyIssue {
    pub file: String,
    pub kind: String,
    pub detail: String,
}

/// Non-mutating verification summary for an LSM or RowStore prefix.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageVerifyReport {
    pub manifest_ok: bool,
    pub active_ssts: usize,
    pub checked_ssts: usize,
    pub checked_wal_records: usize,
    pub checked_snapshots: usize,
    pub issues: Vec<VerifyIssue>,
}

impl StorageVerifyReport {
    pub fn is_ok(&self) -> bool {
        self.issues.is_empty()
    }
}

/// Options for best-effort repair tooling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RepairOptions {
    /// Drop SST tables whose header/footer/index/block checksums fail instead of
    /// failing the repair with a clear error. Dropping tables loses their data.
    pub salvage_corrupt_ssts: bool,
    /// Remove unreferenced SST/snapshot/tmp files not protected by the primary or
    /// backup manifest.
    pub remove_orphans: bool,
}

/// Summary returned by repair tooling.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RepairReport {
    pub manifest_recovered_from_backup: bool,
    pub removed_tmp_files: usize,
    pub truncated_wal_bytes: u64,
    pub wal_corruption_detected: bool,
    pub removed_orphan_files: usize,
    pub dropped_corrupt_ssts: Vec<u64>,
    pub remaining_issues: Vec<VerifyIssue>,
}

/// Token pinning an MVCC read snapshot at `read_ts` until released.
#[derive(Debug, PartialEq, Eq)]
pub struct SnapshotToken {
    read_ts: u64,
}

impl SnapshotToken {
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }
}

/// Error returned when committing an optimistic MVCC transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnError {
    WriteConflict { key: Vec<u8> },
    Io(IoError),
}

impl fmt::Display for TxnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TxnError::WriteConflict { key } => {
                write!(f, "write conflict on key ({} bytes)", key.len())
            }
            TxnError::Io(err) => write!(f, "transaction io error: {err}"),
        }
    }
}

impl std::error::Error for TxnError {}

impl From<IoError> for TxnError {
    fn from(err: IoError) -> Self {
        TxnError::Io(err)
    }
}

/// Optimistic MVCC transaction with snapshot reads, buffered writes, and First-Committer-Wins.
#[derive(Debug)]
pub struct Txn {
    read_ts: u64,
    write_set: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl Txn {
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.write_set.insert(key.into(), Some(value.into()));
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) {
        self.write_set.insert(key.into(), None);
    }

    pub fn get<E: Environment>(&self, store: &RowStore<E>, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if let Some(buffered) = self.write_set.get(key) {
            return Ok(buffered.clone());
        }
        store.get_at_ts(self.read_ts, key)
    }

    pub fn scan<E: Environment>(
        &self,
        store: &RowStore<E>,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = store
            .scan_at_ts(self.read_ts, start, end)?
            .into_iter()
            .collect();

        for (k, v_opt) in self
            .write_set
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
        {
            match v_opt {
                Some(v) => {
                    merged.insert(k.clone(), v.clone());
                }
                None => {
                    merged.remove(k);
                }
            }
        }

        Ok(merged.into_iter().collect())
    }
}

/// Minimal OLTP storage contract.
///
/// Intentionally excludes columnar/Arrow/analytical methods so transactional engines
/// do not pay for or depend on analytical pipelines.
pub trait StorageEngine {
    fn get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>>;
    fn put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()>;
    fn delete(&mut self, key: &[u8]) -> IoResult<()>;
    fn apply_batch(&mut self, batch: &WriteBatch) -> IoResult<()>;
    /// Scans keys in the half-open range `[start, end)` in lexicographical order.
    fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>>;
    fn flush(&mut self) -> IoResult<()>;
}

/// Optional columnar export extension trait for analytical/Arrow integrations (Phase 3+).
/// Kept strictly separate from `StorageEngine`.
pub trait ColumnarExport {
    fn row_count(&self) -> usize;
    fn export_kv_columns(&self) -> (Vec<Vec<u8>>, Vec<Vec<u8>>);
}

pub struct RowStore<E: Environment> {
    prefix: String,
    checkpoint_lsn: u64,
    wal_generation: u64,
    versions: BTreeMap<Vec<u8>, VersionList>,
    cold: Option<ColdSnapshot<E::File>>,
    cold_lsn: u64,
    active_snapshots: BTreeMap<u64, usize>,
    wal: Option<Wal<E>>,
}

impl<E: Environment> std::fmt::Debug for RowStore<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowStore")
            .field("prefix", &self.prefix)
            .field("checkpoint_lsn", &self.checkpoint_lsn)
            .field("wal_generation", &self.wal_generation)
            .field("keys", &self.versions.len())
            .field("active_snapshots", &self.active_snapshots.len())
            .field("wal", &self.wal)
            .finish()
    }
}

fn latest_value(entries: &[(u64, Option<Vec<u8>>)]) -> Option<&[u8]> {
    entries.last().and_then(|(_, v)| v.as_deref())
}

fn latest_ts(entries: &[(u64, Option<Vec<u8>>)]) -> Option<u64> {
    entries.last().map(|(ts, _)| *ts)
}

fn insert_version(
    versions: &mut BTreeMap<Vec<u8>, VersionList>,
    key: Vec<u8>,
    ts: u64,
    value: Option<Vec<u8>>,
) {
    assert!(ts >= 1, "MVCC version timestamp must be a positive WAL LSN");
    let list = versions.entry(key).or_default();
    if let Some((last_ts, last_val)) = list.last_mut() {
        if *last_ts == ts {
            *last_val = value;
            return;
        }
        assert!(*last_ts < ts, "WAL LSN versions must be strictly increasing");
    }
    list.push((ts, value));
}

/// Validates a storage prefix used to derive on-disk file names. Rejects path
/// separators/NUL and `.`/`..` so a prefix can never escape the environment root.
pub fn validate_storage_prefix(prefix: &str) -> IoResult<()> {
    if prefix.is_empty() {
        return Err(IoError::InvalidInput(
            "storage prefix must not be empty".to_string(),
        ));
    }
    if prefix.len() > 256 {
        return Err(IoError::InvalidInput(
            "storage prefix exceeds 256 bytes".to_string(),
        ));
    }
    if prefix == "." || prefix == ".." {
        return Err(IoError::InvalidInput(format!(
            "invalid storage prefix {prefix:?}"
        )));
    }
    if prefix
        .bytes()
        .any(|b| b == b'/' || b == b'\\' || b == 0 || b.is_ascii_control())
    {
        return Err(IoError::InvalidInput(format!(
            "invalid storage prefix {prefix:?}: path separators and control characters are not allowed"
        )));
    }
    Ok(())
}

fn manifest_path(prefix: &str) -> String {
    format!("{prefix}.manifest")
}

fn manifest_tmp_path(prefix: &str) -> String {
    format!("{prefix}.manifest.tmp")
}

fn snapshot_path(prefix: &str, lsn: u64) -> String {
    format!("{prefix}.snap.{lsn:016x}")
}

fn snapshot_tmp_path(prefix: &str, lsn: u64) -> String {
    format!("{prefix}.snap.{lsn:016x}.tmp")
}

fn wal_segment_path(prefix: &str, generation: u64) -> String {
    format!("{prefix}.wal.{generation:016x}")
}

pub(crate) fn encode_put_into(buf: &mut Vec<u8>, key: &[u8], value: &[u8]) -> IoResult<()> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| IoError::InvalidInput("key exceeds u32::MAX".to_string()))?;
    let val_len = u32::try_from(value.len())
        .map_err(|_| IoError::InvalidInput("value exceeds u32::MAX".to_string()))?;

    buf.push(OP_PUT);
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(&val_len.to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
    Ok(())
}

pub(crate) fn encode_delete_into(buf: &mut Vec<u8>, key: &[u8]) -> IoResult<()> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| IoError::InvalidInput("key exceeds u32::MAX".to_string()))?;

    buf.push(OP_DELETE);
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(key);
    Ok(())
}

pub(crate) fn encode_delete_range_into(buf: &mut Vec<u8>, start: &[u8], end: &[u8]) -> IoResult<()> {
    let start_len = u32::try_from(start.len())
        .map_err(|_| IoError::InvalidInput("range start exceeds u32::MAX".to_string()))?;
    let end_len = u32::try_from(end.len())
        .map_err(|_| IoError::InvalidInput("range end exceeds u32::MAX".to_string()))?;

    buf.push(OP_DELETE_RANGE);
    buf.extend_from_slice(&start_len.to_le_bytes());
    buf.extend_from_slice(&end_len.to_le_bytes());
    buf.extend_from_slice(start);
    buf.extend_from_slice(end);
    Ok(())
}

/// Builds a pre-encoded `OP_BATCH` WAL payload in one contiguous buffer using the
/// same wire format as `WriteBatch`, avoiding per-key/per-value `Vec` allocations
/// when a caller can assemble a large batch directly.
#[derive(Debug, Default)]
pub struct EncodedBatch {
    payload: Vec<u8>,
    op_count: u32,
}

impl EncodedBatch {
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    pub fn with_capacity(bytes: usize) -> Self {
        let mut payload = Vec::with_capacity(bytes.max(5));
        payload.extend_from_slice(&[OP_BATCH, 0, 0, 0, 0]);
        Self {
            payload,
            op_count: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.op_count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.op_count == 0
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()> {
        let key_len = u32::try_from(key.len())
            .map_err(|_| IoError::InvalidInput("key exceeds u32::MAX".to_string()))?;
        let value_len = u32::try_from(value.len())
            .map_err(|_| IoError::InvalidInput("value exceeds u32::MAX".to_string()))?;
        let count = self
            .op_count
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("batch exceeds u32::MAX ops".to_string()))?;
        self.payload.push(OP_PUT);
        self.payload.extend_from_slice(&key_len.to_le_bytes());
        self.payload.extend_from_slice(&value_len.to_le_bytes());
        self.payload.extend_from_slice(key);
        self.payload.extend_from_slice(value);
        self.op_count = count;
        Ok(())
    }

    pub fn delete(&mut self, key: &[u8]) -> IoResult<()> {
        let key_len = u32::try_from(key.len())
            .map_err(|_| IoError::InvalidInput("key exceeds u32::MAX".to_string()))?;
        let count = self
            .op_count
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("batch exceeds u32::MAX ops".to_string()))?;
        self.payload.push(OP_DELETE);
        self.payload.extend_from_slice(&key_len.to_le_bytes());
        self.payload.extend_from_slice(key);
        self.op_count = count;
        Ok(())
    }

    pub fn delete_range(&mut self, start: &[u8], end: &[u8]) -> IoResult<()> {
        let start_len = u32::try_from(start.len())
            .map_err(|_| IoError::InvalidInput("range start exceeds u32::MAX".to_string()))?;
        let end_len = u32::try_from(end.len())
            .map_err(|_| IoError::InvalidInput("range end exceeds u32::MAX".to_string()))?;
        let count = self
            .op_count
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("batch exceeds u32::MAX ops".to_string()))?;
        self.payload.push(OP_DELETE_RANGE);
        self.payload.extend_from_slice(&start_len.to_le_bytes());
        self.payload.extend_from_slice(&end_len.to_le_bytes());
        self.payload.extend_from_slice(start);
        self.payload.extend_from_slice(end);
        self.op_count = count;
        Ok(())
    }

    pub fn append(&mut self, other: &EncodedBatch) -> IoResult<()> {
        let count = self
            .op_count
            .checked_add(other.op_count)
            .ok_or_else(|| IoError::InvalidInput("batch exceeds u32::MAX ops".to_string()))?;
        self.payload.extend_from_slice(&other.payload[5..]);
        self.op_count = count;
        Ok(())
    }

    pub fn into_payload(mut self) -> Vec<u8> {
        self.payload[0] = OP_BATCH;
        self.payload[1..5].copy_from_slice(&self.op_count.to_le_bytes());
        self.payload
    }
}

impl WriteBatch {
    pub(crate) fn from_ops(ops: Vec<BatchOp>) -> Self {
        Self { ops }
    }
}

pub(crate) fn batch_payload_len(batch: &WriteBatch) -> usize {
    batch.ops.iter().fold(5usize, |acc, op| {
        acc.saturating_add(match op {
            BatchOp::Put { key, value } => 9 + key.len() + value.len(),
            BatchOp::Delete { key } => 5 + key.len(),
            BatchOp::DeleteRange { start, end } => 9 + start.len() + end.len(),
        })
    })
}

pub(crate) fn encode_batch_into(buf: &mut Vec<u8>, batch: &WriteBatch) -> IoResult<()> {
    let count = u32::try_from(batch.ops.len())
        .map_err(|_| IoError::InvalidInput("batch exceeds u32::MAX ops".to_string()))?;
    buf.push(OP_BATCH);
    buf.extend_from_slice(&count.to_le_bytes());
    for op in &batch.ops {
        match op {
            BatchOp::Put { key, value } => encode_put_into(buf, key, value)?,
            BatchOp::Delete { key } => encode_delete_into(buf, key)?,
            BatchOp::DeleteRange { start, end } => encode_delete_range_into(buf, start, end)?,
        }
    }
    Ok(())
}

pub(crate) fn parse_single_op(slice: &[u8]) -> IoResult<(BatchOp, usize)> {
    if slice.is_empty() {
        return Err(IoError::InvalidInput("empty mutation op".to_string()));
    }
    match slice[0] {
        OP_PUT => {
            if slice.len() < 9 {
                return Err(IoError::InvalidInput("truncated PUT frame".to_string()));
            }
            let key_len = u32::from_le_bytes(slice[1..5].try_into().unwrap()) as usize;
            let val_len = u32::from_le_bytes(slice[5..9].try_into().unwrap()) as usize;
            let total = 9usize
                .checked_add(key_len)
                .and_then(|n| n.checked_add(val_len))
                .ok_or_else(|| IoError::InvalidInput("PUT frame length overflow".to_string()))?;
            if slice.len() < total {
                return Err(IoError::InvalidInput("corrupt PUT frame length".to_string()));
            }
            let key = slice[9..9 + key_len].to_vec();
            let value = slice[9 + key_len..total].to_vec();
            Ok((BatchOp::Put { key, value }, total))
        }
        OP_DELETE => {
            if slice.len() < 5 {
                return Err(IoError::InvalidInput("truncated DELETE frame".to_string()));
            }
            let key_len = u32::from_le_bytes(slice[1..5].try_into().unwrap()) as usize;
            let total = 5usize
                .checked_add(key_len)
                .ok_or_else(|| IoError::InvalidInput("DELETE frame length overflow".to_string()))?;
            if slice.len() < total {
                return Err(IoError::InvalidInput(
                    "corrupt DELETE frame length".to_string(),
                ));
            }
            let key = slice[5..total].to_vec();
            Ok((BatchOp::Delete { key }, total))
        }
        OP_DELETE_RANGE => {
            if slice.len() < 9 {
                return Err(IoError::InvalidInput(
                    "truncated DELETE_RANGE frame".to_string(),
                ));
            }
            let start_len = u32::from_le_bytes(slice[1..5].try_into().unwrap()) as usize;
            let end_len = u32::from_le_bytes(slice[5..9].try_into().unwrap()) as usize;
            let total = 9usize
                .checked_add(start_len)
                .and_then(|n| n.checked_add(end_len))
                .ok_or_else(|| IoError::InvalidInput("DELETE_RANGE frame length overflow".to_string()))?;
            if slice.len() < total {
                return Err(IoError::InvalidInput(
                    "corrupt DELETE_RANGE frame length".to_string(),
                ));
            }
            let start = slice[9..9 + start_len].to_vec();
            let end = slice[9 + start_len..total].to_vec();
            Ok((BatchOp::DeleteRange { start, end }, total))
        }
        other => Err(IoError::InvalidInput(format!(
            "unknown mutation op tag: {other:#x}"
        ))),
    }
}

type ColdIndex = BTreeMap<Vec<u8>, (u64, u32)>;

fn apply_range_delete_versioned(
    versions: &mut BTreeMap<Vec<u8>, VersionList>,
    cold_index: Option<&ColdIndex>,
    ts: u64,
    start: &[u8],
    end: &[u8],
) {
    if start >= end {
        return;
    }
    let bounds = (Bound::Included(start), Bound::Excluded(end));
    let mut affected = Vec::new();
    for (key, entries) in versions.range::<[u8], _>(bounds) {
        if latest_value(entries).is_some() {
            affected.push(key.clone());
        }
    }
    if let Some(index) = cold_index {
        for key in index.range::<[u8], _>(bounds).map(|(key, _)| key) {
            if !versions.contains_key(key) {
                affected.push(key.clone());
            }
        }
    }
    affected.sort();
    affected.dedup();
    for key in affected {
        insert_version(versions, key, ts, None);
    }
}

fn apply_op_versioned(
    versions: &mut BTreeMap<Vec<u8>, VersionList>,
    cold_index: Option<&ColdIndex>,
    ts: u64,
    op: BatchOp,
) {
    match op {
        BatchOp::Put { key, value } => insert_version(versions, key, ts, Some(value)),
        BatchOp::Delete { key } => insert_version(versions, key, ts, None),
        BatchOp::DeleteRange { start, end } => {
            apply_range_delete_versioned(versions, cold_index, ts, &start, &end)
        }
    }
}

fn apply_wal_payload(
    versions: &mut BTreeMap<Vec<u8>, VersionList>,
    cold_index: Option<&ColdIndex>,
    ts: u64,
    payload: &[u8],
) -> IoResult<()> {
    if payload.is_empty() {
        return Err(IoError::InvalidInput("empty WAL mutation frame".to_string()));
    }
    match payload[0] {
        OP_PUT | OP_DELETE | OP_DELETE_RANGE => {
            let (op, consumed) = parse_single_op(payload)?;
            if consumed != payload.len() {
                return Err(IoError::InvalidInput(
                    "trailing bytes in WAL mutation frame".to_string(),
                ));
            }
            apply_op_versioned(versions, cold_index, ts, op);
            Ok(())
        }
        OP_BATCH => {
            if payload.len() < 5 {
                return Err(IoError::InvalidInput("truncated BATCH frame".to_string()));
            }
            let count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
            let mut pos = 5usize;
            let mut ops = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                let (op, consumed) = parse_single_op(&payload[pos..])?;
                ops.push(op);
                pos += consumed;
            }
            if pos != payload.len() {
                return Err(IoError::InvalidInput(
                    "trailing bytes in BATCH frame".to_string(),
                ));
            }
            for op in ops {
                apply_op_versioned(versions, cold_index, ts, op);
            }
            Ok(())
        }
        other => Err(IoError::InvalidInput(format!(
            "unknown WAL mutation tag: {other:#x}"
        ))),
    }
}

fn read_manifest<E: Environment>(env: &mut E, path: &str) -> IoResult<(u64, u64)> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len != MANIFEST_SIZE as u64 {
        return Err(IoError::InvalidInput(format!(
            "invalid manifest size {len}, expected {MANIFEST_SIZE}"
        )));
    }
    let mut buf = [0u8; MANIFEST_SIZE];
    file.read_exact_at(0, &mut buf)?;

    let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let checkpoint_lsn = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    let wal_generation = u64::from_le_bytes(buf[16..24].try_into().unwrap());
    let stored_crc = u32::from_le_bytes(buf[24..28].try_into().unwrap());

    if magic != MANIFEST_MAGIC || version != FORMAT_VERSION {
        return Err(IoError::InvalidInput(
            "invalid manifest magic or version".to_string(),
        ));
    }
    if crc32c(&buf[..24]) != stored_crc {
        return Err(IoError::InvalidInput(
            "manifest CRC32C mismatch".to_string(),
        ));
    }
    if wal_generation == 0 {
        return Err(IoError::InvalidInput(
            "manifest wal_generation must be >= 1".to_string(),
        ));
    }

    Ok((checkpoint_lsn, wal_generation))
}

fn write_and_sync_file<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    let mut file = env.open_file(path)?;
    file.set_len(0)?;
    file.write_all_at(0, bytes)?;
    file.sync_all()?;
    Ok(())
}

fn write_manifest_atomic<E: Environment>(
    env: &mut E,
    prefix: &str,
    checkpoint_lsn: u64,
    wal_generation: u64,
) -> IoResult<()> {
    let mut buf = [0u8; MANIFEST_SIZE];
    buf[0..4].copy_from_slice(&MANIFEST_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&checkpoint_lsn.to_le_bytes());
    buf[16..24].copy_from_slice(&wal_generation.to_le_bytes());
    let crc = crc32c(&buf[..24]);
    buf[24..28].copy_from_slice(&crc.to_le_bytes());

    let tmp = manifest_tmp_path(prefix);
    let final_path = manifest_path(prefix);
    write_and_sync_file(env, &tmp, &buf)?;
    env.rename_file(&tmp, &final_path)?;
    Ok(())
}

pub fn encode_snapshot_bytes(
    checkpoint_lsn: u64,
    data: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> IoResult<Vec<u8>> {
    let mut buf = Vec::with_capacity(SNAPSHOT_HEADER_SIZE + data.len() * 24 + 4);
    buf.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&checkpoint_lsn.to_le_bytes());
    buf.extend_from_slice(&(data.len() as u64).to_le_bytes());

    for (k, v) in data {
        let key_len = u32::try_from(k.len())
            .map_err(|_| IoError::InvalidInput("snapshot key exceeds u32::MAX".to_string()))?;
        let val_len = u32::try_from(v.len())
            .map_err(|_| IoError::InvalidInput("snapshot value exceeds u32::MAX".to_string()))?;
        buf.extend_from_slice(&key_len.to_le_bytes());
        buf.extend_from_slice(&val_len.to_le_bytes());
        buf.extend_from_slice(k);
        buf.extend_from_slice(v);
    }

    let crc = crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    Ok(buf)
}

pub fn decode_snapshot_bytes(
    buf: &[u8],
    expected_lsn: Option<u64>,
) -> IoResult<(u64, BTreeMap<Vec<u8>, Vec<u8>>)> {
    if buf.len() < SNAPSHOT_HEADER_SIZE + 4 {
        return Err(IoError::InvalidInput("snapshot file too small".to_string()));
    }

    let body_end = buf.len() - 4;
    let stored_crc = u32::from_le_bytes(buf[body_end..].try_into().unwrap());
    if crc32c(&buf[..body_end]) != stored_crc {
        return Err(IoError::InvalidInput(
            "snapshot CRC32C mismatch".to_string(),
        ));
    }

    let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let snap_lsn = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    let entry_count = u64::from_le_bytes(buf[16..24].try_into().unwrap()) as usize;

    if magic != SNAPSHOT_MAGIC || version != FORMAT_VERSION {
        return Err(IoError::InvalidInput(
            "snapshot header mismatch".to_string(),
        ));
    }
    if let Some(exp) = expected_lsn {
        if snap_lsn != exp {
            return Err(IoError::InvalidInput(
                "snapshot LSN mismatch".to_string(),
            ));
        }
    }

    let mut data = BTreeMap::new();
    let mut pos = SNAPSHOT_HEADER_SIZE;
    for _ in 0..entry_count {
        if pos + 8 > body_end {
            return Err(IoError::InvalidInput("truncated snapshot entry".to_string()));
        }
        let key_len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let val_len = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap()) as usize;
        pos += 8;

        let end = pos
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .ok_or_else(|| IoError::InvalidInput("snapshot entry overflow".to_string()))?;
        if end > body_end {
            return Err(IoError::InvalidInput("truncated snapshot kv".to_string()));
        }

        let key = buf[pos..pos + key_len].to_vec();
        let val = buf[pos + key_len..end].to_vec();
        data.insert(key, val);
        pos = end;
    }

    if pos != body_end {
        return Err(IoError::InvalidInput(
            "trailing bytes in snapshot body".to_string(),
        ));
    }

    Ok((snap_lsn, data))
}

fn write_snapshot_bytes_atomic<E: Environment>(
    env: &mut E,
    prefix: &str,
    checkpoint_lsn: u64,
    bytes: &[u8],
) -> IoResult<()> {
    let tmp = snapshot_tmp_path(prefix, checkpoint_lsn);
    let final_path = snapshot_path(prefix, checkpoint_lsn);
    write_and_sync_file(env, &tmp, bytes)?;
    env.rename_file(&tmp, &final_path)?;
    Ok(())
}

fn write_snapshot_atomic<E: Environment>(
    env: &mut E,
    prefix: &str,
    checkpoint_lsn: u64,
    data: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> IoResult<()> {
    let buf = encode_snapshot_bytes(checkpoint_lsn, data)?;
    write_snapshot_bytes_atomic(env, prefix, checkpoint_lsn, &buf)
}

fn read_snapshot<E: Environment>(
    env: &mut E,
    path: &str,
    expected_lsn: u64,
) -> IoResult<BTreeMap<Vec<u8>, Vec<u8>>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len < (SNAPSHOT_HEADER_SIZE + 4) as u64 {
        return Err(IoError::InvalidInput("snapshot file too small".to_string()));
    }
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("snapshot file too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(0, &mut buf)?;
    let (_lsn, data) = decode_snapshot_bytes(&buf, Some(expected_lsn))?;
    Ok(data)
}

struct ColdSnapshot<F: StorageFile> {
    file: F,
    index: BTreeMap<Vec<u8>, (u64, u32)>,
    lsn: u64,
}

impl<F: StorageFile> ColdSnapshot<F> {
    fn get_value(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        let Some(&(offset, len)) = self.index.get(key) else {
            return Ok(None);
        };
        let mut buf = vec![0u8; len as usize];
        if !buf.is_empty() {
            self.file.read_exact_at(offset, &mut buf)?;
        }
        Ok(Some(buf))
    }

    fn range_values(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        for (key, &(offset, len)) in
            self.index
                .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
        {
            let mut value = vec![0u8; len as usize];
            if !value.is_empty() {
                self.file.read_exact_at(offset, &mut value)?;
            }
            out.push((key.clone(), value));
        }
        Ok(out)
    }

    fn all_values(&self) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::with_capacity(self.index.len());
        for (key, &(offset, len)) in &self.index {
            let mut value = vec![0u8; len as usize];
            if !value.is_empty() {
                self.file.read_exact_at(offset, &mut value)?;
            }
            out.push((key.clone(), value));
        }
        Ok(out)
    }
}

fn open_cold_snapshot<E: Environment>(
    env: &mut E,
    path: &str,
    expected_lsn: u64,
) -> IoResult<ColdSnapshot<E::File>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len < (SNAPSHOT_HEADER_SIZE + 4) as u64 {
        return Err(IoError::InvalidInput("snapshot file too small".to_string()));
    }
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("snapshot file too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(0, &mut buf)?;
    let body_end = len_usize - 4;
    let stored_crc = u32::from_le_bytes(buf[body_end..].try_into().unwrap());
    if crc32c(&buf[..body_end]) != stored_crc {
        return Err(IoError::InvalidInput(
            "snapshot CRC32C mismatch".to_string(),
        ));
    }
    let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let snap_lsn = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    let entry_count = u64::from_le_bytes(buf[16..24].try_into().unwrap()) as usize;
    if magic != SNAPSHOT_MAGIC || version != FORMAT_VERSION {
        return Err(IoError::InvalidInput(
            "snapshot header mismatch".to_string(),
        ));
    }
    if snap_lsn != expected_lsn {
        return Err(IoError::InvalidInput("snapshot LSN mismatch".to_string()));
    }
    let mut index = BTreeMap::new();
    let mut pos = SNAPSHOT_HEADER_SIZE;
    for _ in 0..entry_count {
        if pos + 8 > body_end {
            return Err(IoError::InvalidInput("truncated snapshot entry".to_string()));
        }
        let key_len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let val_len = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
        pos += 8;
        let key_end = pos
            .checked_add(key_len)
            .ok_or_else(|| IoError::InvalidInput("snapshot entry overflow".to_string()))?;
        let val_end = key_end
            .checked_add(val_len as usize)
            .ok_or_else(|| IoError::InvalidInput("snapshot entry overflow".to_string()))?;
        if val_end > body_end {
            return Err(IoError::InvalidInput("truncated snapshot kv".to_string()));
        }
        let key = buf[pos..key_end].to_vec();
        if index.insert(key, (key_end as u64, val_len)).is_some() {
            return Err(IoError::InvalidInput(
                "duplicate snapshot key".to_string(),
            ));
        }
        pos = val_end;
    }
    if pos != body_end {
        return Err(IoError::InvalidInput(
            "trailing bytes in snapshot body".to_string(),
        ));
    }
    drop(buf);
    Ok(ColdSnapshot {
        file,
        index,
        lsn: snap_lsn,
    })
}

fn prefix_scan_bounds(prefix: &[u8]) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    if prefix.is_empty() {
        return (Bound::Included(Vec::new()), Bound::Unbounded);
    }
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return (
                Bound::Included(prefix.to_vec()),
                Bound::Excluded(end),
            );
        }
    }
    (Bound::Included(prefix.to_vec()), Bound::Unbounded)
}

/// Lazy, deterministic MVCC range iterator over a `RowStore`.
///
/// Merges post-checkpoint version chains with the checkpointed cold snapshot
/// baseline in ascending key order, applying snapshot visibility and tombstones
/// per key. Only the current cold value is read when a key is yielded, keeping
/// memory bounded to the iterator cursors.
pub struct RowRangeIter<'a, E: Environment> {
    store: &'a RowStore<E>,
    read_ts: u64,
    versions: std::iter::Peekable<std::collections::btree_map::Range<'a, Vec<u8>, VersionList>>,
    cold: Option<
        std::iter::Peekable<
            std::collections::btree_map::Range<'a, Vec<u8>, (u64, u32)>,
        >,
    >,
    done: bool,
}

impl<'a, E: Environment> RowRangeIter<'a, E> {
    /// Collects up to `max_rows` next live rows from the iterator as one page.
    pub fn next_page(&mut self, max_rows: usize) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut page = Vec::new();
        while page.len() < max_rows {
            match self.next() {
                Some(Ok(kv)) => page.push(kv),
                Some(Err(err)) => return Err(err),
                None => break,
            }
        }
        Ok(page)
    }
}

impl<'a, E: Environment> Iterator for RowRangeIter<'a, E> {
    type Item = IoResult<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.done {
                return None;
            }
            let take_versions = match (
                self.versions.peek().map(|(key, _)| key.as_slice()),
                self.cold
                    .as_mut()
                    .and_then(|iter| iter.peek())
                    .map(|(key, _)| key.as_slice()),
            ) {
                (Some(v), Some(c)) => v <= c,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => {
                    self.done = true;
                    return None;
                }
            };

            let key = if take_versions {
                self.versions
                    .peek()
                    .expect("versions peek present")
                    .0
                    .clone()
            } else {
                self.cold
                    .as_mut()
                    .expect("cold iterator present")
                    .peek()
                    .expect("cold peek present")
                    .0
                    .clone()
            };

            let version_value: Option<Option<Vec<u8>>> = if self
                .versions
                .peek()
                .is_some_and(|(candidate, _)| candidate.as_slice() == key.as_slice())
            {
                let (_, entries) = self.versions.next().expect("versions entry present");
                let idx = entries.partition_point(|(ts, _)| *ts <= self.read_ts);
                if idx > 0 {
                    Some(entries[idx - 1].1.clone())
                } else {
                    None
                }
            } else {
                None
            };

            let in_cold = if self
                .cold
                .as_mut()
                .is_some_and(|iter| {
                    iter.peek()
                        .is_some_and(|(candidate, _)| candidate.as_slice() == key.as_slice())
                })
            {
                self.cold
                    .as_mut()
                    .expect("cold iterator present")
                    .next();
                true
            } else {
                false
            };

            if let Some(value) = version_value {
                match value {
                    Some(value) => return Some(Ok((key, value))),
                    None => continue,
                }
            }
            if in_cold {
                let cold = self
                    .store
                    .cold
                    .as_ref()
                    .expect("cold iterator implies cold snapshot");
                match cold.get_value(&key) {
                    Ok(Some(value)) => return Some(Ok((key, value))),
                    Ok(None) => continue,
                    Err(err) => {
                        self.done = true;
                        return Some(Err(err));
                    }
                }
            }
        }
    }
}

impl<E: Environment> RowStore<E> {
    fn range_iter_bounds(
        &self,
        read_ts: u64,
        start_bound: Bound<Vec<u8>>,
        end_bound: Bound<Vec<u8>>,
        empty: bool,
    ) -> RowRangeIter<'_, E> {
        let (sb, eb) = if empty {
            (Bound::Included(Vec::new()), Bound::Excluded(Vec::new()))
        } else {
            (start_bound, end_bound)
        };
        let versions = self
            .versions
            .range::<Vec<u8>, _>((sb.clone(), eb.clone()))
            .peekable();
        let cold = if !empty && read_ts >= self.cold_lsn {
            self.cold.as_ref().map(|cold| {
                cold.index
                    .range::<Vec<u8>, _>((sb, eb))
                    .peekable()
            })
        } else {
            None
        };
        RowRangeIter {
            store: self,
            read_ts,
            versions,
            cold,
            done: empty,
        }
    }

    /// Lazy streaming scan of `[start, end)` visible at the latest committed LSN.
    pub fn iter_range(&self, start: &[u8], end: &[u8]) -> RowRangeIter<'_, E> {
        self.iter_range_at(self.latest_lsn(), start, end)
    }

    /// Lazy streaming scan of `[start, end)` visible at snapshot LSN `read_ts`.
    pub fn iter_range_at(
        &self,
        read_ts: u64,
        start: &[u8],
        end: &[u8],
    ) -> RowRangeIter<'_, E> {
        self.range_iter_bounds(
            read_ts,
            Bound::Included(start.to_vec()),
            Bound::Excluded(end.to_vec()),
            start >= end,
        )
    }

    /// Lazy streaming scan of `[start, end)` visible at a pinned snapshot token.
    pub fn iter_at(
        &self,
        token: &SnapshotToken,
        start: &[u8],
        end: &[u8],
    ) -> RowRangeIter<'_, E> {
        self.iter_range_at(token.read_ts(), start, end)
    }

    /// Lazy streaming scan of all keys starting with `prefix` at the latest LSN.
    pub fn iter_prefix(&self, prefix: &[u8]) -> RowRangeIter<'_, E> {
        self.iter_prefix_at(self.latest_lsn(), prefix)
    }

    /// Lazy streaming prefix scan at snapshot LSN `read_ts`.
    pub fn iter_prefix_at(&self, read_ts: u64, prefix: &[u8]) -> RowRangeIter<'_, E> {
        let (start, end) = prefix_scan_bounds(prefix);
        self.range_iter_bounds(read_ts, start, end, false)
    }

    /// Opens a `RowStore` rooted at `prefix`, cleans up any stale `.tmp` files,
    /// loads the latest verified manifest/snapshot, and replays the active WAL segment.
    pub fn open(env: &mut E, prefix: &str) -> IoResult<Self> {
        validate_storage_prefix(prefix)?;
        let tmp_prefix = format!("{prefix}.");
        for path in env.list_files() {
            if path.starts_with(&tmp_prefix) && path.ends_with(".tmp") {
                let _ = env.remove_file(&path);
            }
        }

        let m_path = manifest_path(prefix);
        let (checkpoint_lsn, wal_generation) = if env.file_exists(&m_path) {
            read_manifest(env, &m_path)?
        } else {
            (0, 1)
        };

        let mut versions: BTreeMap<Vec<u8>, VersionList> = BTreeMap::new();
        let mut cold = None;
        let mut cold_lsn = 0u64;
        if checkpoint_lsn > 0 {
            let s_path = snapshot_path(prefix, checkpoint_lsn);
            let snapshot = open_cold_snapshot(env, &s_path, checkpoint_lsn)?;
            cold_lsn = snapshot.lsn;
            cold = Some(snapshot);
        }

        let w_path = wal_segment_path(prefix, wal_generation);
        let (wal, records, _stats) = Wal::open_from(env, &w_path, checkpoint_lsn + 1)?;
        for rec in records {
            let cold_index = cold.as_ref().map(|snapshot| &snapshot.index);
            apply_wal_payload(&mut versions, cold_index, rec.lsn, &rec.payload)?;
        }

        Ok(Self {
            prefix: prefix.to_string(),
            checkpoint_lsn,
            wal_generation,
            versions,
            cold,
            cold_lsn,
            active_snapshots: BTreeMap::new(),
            wal: Some(wal),
        })
    }

    /// Point-in-Time Recovery (read-only): reconstructs the live KV map as of `target_lsn`
    /// without mutating files on disk.
    pub fn read_only_at_lsn(
        env: &mut E,
        prefix: &str,
        target_lsn: u64,
    ) -> IoResult<BTreeMap<Vec<u8>, Vec<u8>>> {
        let m_path = manifest_path(prefix);
        let (checkpoint_lsn, wal_generation) = if env.file_exists(&m_path) {
            read_manifest(env, &m_path)?
        } else {
            (0, 1)
        };

        if checkpoint_lsn > target_lsn {
            return Err(IoError::InvalidInput(format!(
                "PITR target_lsn {target_lsn} precedes checkpoint_lsn {checkpoint_lsn}"
            )));
        }

        let mut versions: BTreeMap<Vec<u8>, VersionList> = BTreeMap::new();
        if checkpoint_lsn > 0 {
            let s_path = snapshot_path(prefix, checkpoint_lsn);
            let snap_entries = read_snapshot(env, &s_path, checkpoint_lsn)?;
            for (k, v) in snap_entries {
                insert_version(&mut versions, k, checkpoint_lsn, Some(v));
            }
        }

        let w_path = wal_segment_path(prefix, wal_generation);
        let (_wal, records, _stats) = Wal::open_from(env, &w_path, checkpoint_lsn + 1)?;
        for rec in records {
            if rec.lsn > target_lsn {
                break;
            }
            apply_wal_payload(&mut versions, None, rec.lsn, &rec.payload)?;
        }

        let mut live = BTreeMap::new();
        for (k, entries) in &versions {
            if let Some(v) = latest_value(entries) {
                live.insert(k.clone(), v.to_vec());
            }
        }
        Ok(live)
    }

    /// Point-in-Time Recovery (destructive): opens `RowStore` rolled back to `target_lsn`,
    /// truncating any WAL records with `lsn > target_lsn`.
    pub fn open_at_lsn(env: &mut E, prefix: &str, target_lsn: u64) -> IoResult<Self> {
        validate_storage_prefix(prefix)?;
        let tmp_prefix = format!("{prefix}.");
        for path in env.list_files() {
            if path.starts_with(&tmp_prefix) && path.ends_with(".tmp") {
                let _ = env.remove_file(&path);
            }
        }

        let m_path = manifest_path(prefix);
        let (checkpoint_lsn, wal_generation) = if env.file_exists(&m_path) {
            read_manifest(env, &m_path)?
        } else {
            (0, 1)
        };

        if checkpoint_lsn > target_lsn {
            return Err(IoError::InvalidInput(format!(
                "PITR target_lsn {target_lsn} precedes checkpoint_lsn {checkpoint_lsn}"
            )));
        }

        let mut versions: BTreeMap<Vec<u8>, VersionList> = BTreeMap::new();
        let mut cold = None;
        let mut cold_lsn = 0u64;
        if checkpoint_lsn > 0 {
            let s_path = snapshot_path(prefix, checkpoint_lsn);
            let snapshot = open_cold_snapshot(env, &s_path, checkpoint_lsn)?;
            cold_lsn = snapshot.lsn;
            cold = Some(snapshot);
        }

        let w_path = wal_segment_path(prefix, wal_generation);
        let (mut wal, records, _stats) = Wal::open_from(env, &w_path, checkpoint_lsn + 1)?;
        if wal.last_lsn() > target_lsn {
            wal.truncate_after(target_lsn)?;
        }
        for rec in records {
            if rec.lsn > target_lsn {
                break;
            }
            let cold_index = cold.as_ref().map(|snapshot| &snapshot.index);
            apply_wal_payload(&mut versions, cold_index, rec.lsn, &rec.payload)?;
        }

        Ok(Self {
            prefix: prefix.to_string(),
            checkpoint_lsn,
            wal_generation,
            versions,
            cold,
            cold_lsn,
            active_snapshots: BTreeMap::new(),
            wal: Some(wal),
        })
    }

    fn live_map(&self) -> IoResult<BTreeMap<Vec<u8>, Vec<u8>>> {
        let mut live = BTreeMap::new();
        if let Some(cold) = &self.cold {
            for (key, value) in cold.all_values()? {
                live.insert(key, value);
            }
        }
        for (k, entries) in &self.versions {
            match latest_value(entries) {
                Some(v) => {
                    live.insert(k.clone(), v.to_vec());
                }
                None => {
                    live.remove(k);
                }
            }
        }
        Ok(live)
    }

    /// Exports the current live state as a CRC32C-verified snapshot stamped at `latest_lsn()`.
    pub fn export_snapshot_bytes(&self) -> IoResult<(u64, Vec<u8>)> {
        let lsn = self.latest_lsn();
        let bytes = encode_snapshot_bytes(lsn, &self.live_map()?)?;
        Ok((lsn, bytes))
    }

    /// Exports the current live state as a CRC32C-verified snapshot stamped at `stamp_lsn`.
    pub fn export_snapshot_at_lsn(&self, stamp_lsn: u64) -> IoResult<Vec<u8>> {
        encode_snapshot_bytes(stamp_lsn, &self.live_map()?)
    }

    /// Installs a verified snapshot payload at `snapshot_lsn`, atomically rotates manifest + WAL,
    /// and replaces in-memory state.
    pub fn install_snapshot_bytes(
        &mut self,
        env: &mut E,
        snapshot_lsn: u64,
        bytes: &[u8],
    ) -> IoResult<()> {
        decode_snapshot_bytes(bytes, Some(snapshot_lsn))?;
        write_snapshot_bytes_atomic(env, &self.prefix, snapshot_lsn, bytes)?;
        let snap_file_path = snapshot_path(&self.prefix, snapshot_lsn);
        let cold = open_cold_snapshot(env, &snap_file_path, snapshot_lsn)?;

        let new_gen = self.wal_generation + 1;
        write_manifest_atomic(env, &self.prefix, snapshot_lsn, new_gen)?;

        let new_wal_path = wal_segment_path(&self.prefix, new_gen);
        let (new_wal, existing, _) = Wal::open_from(env, &new_wal_path, snapshot_lsn + 1)?;
        debug_assert!(existing.is_empty());

        let old_gen = self.wal_generation;
        let old_ckpt = self.checkpoint_lsn;

        self.wal = Some(new_wal);
        self.checkpoint_lsn = snapshot_lsn;
        self.wal_generation = new_gen;
        self.active_snapshots.clear();
        self.versions.clear();
        self.cold = Some(cold);
        self.cold_lsn = snapshot_lsn;

        let _ = env.remove_file(&wal_segment_path(&self.prefix, old_gen));
        if old_ckpt > 0 && old_ckpt != snapshot_lsn {
            let _ = env.remove_file(&snapshot_path(&self.prefix, old_ckpt));
        }
        Ok(())
    }

    fn wal_ref(&self) -> &Wal<E> {
        self.wal.as_ref().expect("RowStore WAL handle missing")
    }

    fn wal_mut(&mut self) -> &mut Wal<E> {
        self.wal.as_mut().expect("RowStore WAL handle missing")
    }

    fn register_ts(&mut self, ts: u64) {
        *self.active_snapshots.entry(ts).or_insert(0) += 1;
    }

    fn release_ts(&mut self, ts: u64) {
        if let Some(count) = self.active_snapshots.get_mut(&ts) {
            if *count <= 1 {
                self.active_snapshots.remove(&ts);
            } else {
                *count -= 1;
            }
        }
    }

    pub fn latest_lsn(&self) -> u64 {
        self.wal_ref().last_lsn()
    }

    pub fn begin_snapshot(&mut self) -> SnapshotToken {
        let read_ts = self.latest_lsn();
        self.register_ts(read_ts);
        SnapshotToken { read_ts }
    }

    pub fn release_snapshot(&mut self, token: SnapshotToken) {
        self.release_ts(token.read_ts);
    }

    pub fn get_at(&self, token: &SnapshotToken, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        self.get_at_ts(token.read_ts, key)
    }

    pub fn scan_at(
        &self,
        token: &SnapshotToken,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_at_ts(token.read_ts, start, end)
    }

    fn get_at_ts(&self, read_ts: u64, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if let Some(entries) = self.versions.get(key) {
            let idx = entries.partition_point(|(ts, _)| *ts <= read_ts);
            if idx > 0 {
                return Ok(entries[idx - 1].1.clone());
            }
        }
        if read_ts >= self.cold_lsn {
            if let Some(cold) = &self.cold {
                return cold.get_value(key);
            }
        }
        Ok(None)
    }

    fn scan_at_ts(
        &self,
        read_ts: u64,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        if read_ts >= self.cold_lsn {
            if let Some(cold) = &self.cold {
                for (key, value) in cold.range_values(start, end)? {
                    merged.insert(key, Some(value));
                }
            }
        }
        for (k, entries) in self
            .versions
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
        {
            let idx = entries.partition_point(|(ts, _)| *ts <= read_ts);
            if idx > 0 {
                match &entries[idx - 1].1 {
                    Some(v) => {
                        merged.insert(k.clone(), Some(v.clone()));
                    }
                    None => {
                        merged.remove(k);
                    }
                }
            }
        }
        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect())
    }

    pub fn begin_txn(&mut self) -> Txn {
        let read_ts = self.latest_lsn();
        self.register_ts(read_ts);
        Txn {
            read_ts,
            write_set: BTreeMap::new(),
        }
    }

    pub fn abort_txn(&mut self, txn: Txn) {
        self.release_ts(txn.read_ts);
    }

    pub fn commit_txn(&mut self, txn: Txn) -> Result<u64, TxnError> {
        self.release_ts(txn.read_ts);

        for key in txn.write_set.keys() {
            if let Some(entries) = self.versions.get(key) {
                if latest_ts(entries).is_some_and(|ts| ts > txn.read_ts) {
                    return Err(TxnError::WriteConflict { key: key.clone() });
                }
            }
        }

        if txn.write_set.is_empty() {
            return Ok(self.latest_lsn());
        }

        let mut batch = WriteBatch::new();
        for (key, val_opt) in txn.write_set {
            match val_opt {
                Some(val) => batch.put(key, val),
                None => batch.delete(key),
            }
        }
        self.apply_batch(&batch)?;
        Ok(self.latest_lsn())
    }

    /// Reclaims superseded MVCC versions older than the oldest active snapshot watermark.
    pub fn gc_versions(&mut self) -> usize {
        let watermark = self
            .active_snapshots
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| self.latest_lsn());

        let mut reclaimed = 0usize;
        let mut keys_to_remove = Vec::new();
        let cold_index = self.cold.as_ref().map(|cold| &cold.index);

        for (key, entries) in &mut self.versions {
            let count_le = entries.partition_point(|(ts, _)| *ts <= watermark);
            if count_le > 1 {
                let drop_count = count_le - 1;
                entries.drain(0..drop_count);
                reclaimed += drop_count;
            }
            let shadows_cold = cold_index.is_some_and(|index| index.contains_key(key));
            if entries.len() == 1
                && entries[0].0 <= watermark
                && entries[0].1.is_none()
                && !shadows_cold
            {
                keys_to_remove.push(key.clone());
            }
        }

        for key in keys_to_remove {
            if let Some(removed) = self.versions.remove(&key) {
                reclaimed += removed.len();
            }
        }

        reclaimed
    }

    pub fn total_versions(&self) -> usize {
        self.versions.values().map(|v| v.len()).sum::<usize>()
            + self.cold.as_ref().map_or(0, |cold| cold.index.len())
    }

    /// True when checkpointed base values are served from the cold snapshot file.
    pub fn is_cold_backed(&self) -> bool {
        self.cold.is_some()
    }

    /// Number of keys with in-memory version chains (excluding cold snapshot keys).
    pub fn in_memory_version_keys(&self) -> usize {
        self.versions.len()
    }

    /// Syncs the active WAL, writes a CRC32C-verified snapshot, atomically updates the
    /// manifest, rotates to the next WAL segment, and cleans up old segments.
    pub fn checkpoint(&mut self, env: &mut E) -> IoResult<CheckpointStats> {
        self.wal_mut().sync()?;
        let ckpt_lsn = self.wal_ref().last_lsn();
        self.gc_versions();

        if ckpt_lsn == self.checkpoint_lsn {
            if self.active_snapshots.is_empty() && self.cold.is_none() && self.checkpoint_lsn > 0
            {
                let snap_path = snapshot_path(&self.prefix, self.checkpoint_lsn);
                let cold = open_cold_snapshot(env, &snap_path, self.checkpoint_lsn)?;
                self.cold = Some(cold);
                self.cold_lsn = self.checkpoint_lsn;
                self.versions.clear();
            }
            return Ok(CheckpointStats {
                checkpoint_lsn: ckpt_lsn,
                wal_generation: self.wal_generation,
                entries_written: self.len(),
            });
        }

        let live = self.live_map()?;

        write_snapshot_atomic(env, &self.prefix, ckpt_lsn, &live)?;
        let snap_path = snapshot_path(&self.prefix, ckpt_lsn);
        let spill_cold = self.active_snapshots.is_empty();
        let new_cold = if spill_cold {
            Some(open_cold_snapshot(env, &snap_path, ckpt_lsn)?)
        } else {
            None
        };
        let old_cold = if !spill_cold { self.cold.take() } else { None };
        let hydrated_old: Vec<(Vec<u8>, Vec<u8>)> = if let Some(cold) = &old_cold {
            cold.all_values()?
        } else {
            Vec::new()
        };
        let old_cold_lsn = self.cold_lsn;

        let new_gen = self.wal_generation + 1;
        write_manifest_atomic(env, &self.prefix, ckpt_lsn, new_gen)?;

        let new_wal_path = wal_segment_path(&self.prefix, new_gen);
        let (new_wal, existing, _) = Wal::open_from(env, &new_wal_path, ckpt_lsn + 1)?;
        debug_assert!(existing.is_empty());

        let old_gen = self.wal_generation;
        let old_ckpt = self.checkpoint_lsn;

        self.wal = Some(new_wal);
        self.checkpoint_lsn = ckpt_lsn;
        self.wal_generation = new_gen;
        if let Some(cold) = new_cold {
            self.cold = Some(cold);
            self.cold_lsn = ckpt_lsn;
            self.versions.clear();
        } else {
            self.cold = None;
            self.cold_lsn = 0;
            for (key, value) in hydrated_old {
                let entries = self.versions.entry(key).or_default();
                if entries.is_empty() {
                    entries.push((old_cold_lsn, Some(value)));
                } else if let Some(slot) = entries.iter_mut().find(|(ts, _)| *ts == old_cold_lsn) {
                    slot.1 = Some(value);
                } else if entries[0].0 > old_cold_lsn {
                    entries.insert(0, (old_cold_lsn, Some(value)));
                }
            }
        }

        let _ = env.remove_file(&wal_segment_path(&self.prefix, old_gen));
        if old_ckpt > 0 {
            let _ = env.remove_file(&snapshot_path(&self.prefix, old_ckpt));
        }

        Ok(CheckpointStats {
            checkpoint_lsn: ckpt_lsn,
            wal_generation: new_gen,
            entries_written: live.len(),
        })
    }

    pub fn checkpoint_lsn(&self) -> u64 {
        self.checkpoint_lsn
    }

    pub fn wal_generation(&self) -> u64 {
        self.wal_generation
    }

    pub fn storage_prefix(&self) -> &str {
        &self.prefix
    }

    pub fn len(&self) -> usize {
        let cold = self.cold.as_ref();
        let mut count = cold.map_or(0, |cold| cold.index.len());
        for (key, entries) in &self.versions {
            let in_cold = cold.is_some_and(|cold| cold.index.contains_key(key));
            match latest_value(entries) {
                Some(_) => {
                    if !in_cold {
                        count += 1;
                    }
                }
                None => {
                    if in_cold {
                        count = count.saturating_sub(1);
                    }
                }
            }
        }
        count
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<E: Environment> StorageEngine for RowStore<E> {
    fn get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        self.get_at_ts(self.latest_lsn(), key)
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()> {
        let lsn = self
            .wal_mut()
            .append_with(9 + key.len() + value.len(), |buf| encode_put_into(buf, key, value))?;
        insert_version(&mut self.versions, key.to_vec(), lsn, Some(value.to_vec()));
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> IoResult<()> {
        let lsn = self
            .wal_mut()
            .append_with(5 + key.len(), |buf| encode_delete_into(buf, key))?;
        insert_version(&mut self.versions, key.to_vec(), lsn, None);
        Ok(())
    }

    fn apply_batch(&mut self, batch: &WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let lsn = self
            .wal_mut()
            .append_with(batch_payload_len(batch), |buf| encode_batch_into(buf, batch))?;
        let cold_index = self.cold.as_ref().map(|snapshot| &snapshot.index);
        for op in &batch.ops {
            apply_op_versioned(&mut self.versions, cold_index, lsn, op.clone());
        }
        Ok(())
    }

    fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_at_ts(self.latest_lsn(), start, end)
    }

    fn flush(&mut self) -> IoResult<()> {
        self.wal_mut().sync()
    }
}

impl<E: Environment> ColumnarExport for RowStore<E> {
    fn row_count(&self) -> usize {
        self.len()
    }

    fn export_kv_columns(&self) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let live = self.live_map().unwrap_or_default();
        let mut keys = Vec::with_capacity(live.len());
        let mut vals = Vec::with_capacity(live.len());
        for (key, value) in live {
            keys.push(key);
            vals.push(value);
        }
        (keys, vals)
    }
}

/// Non-mutating scrub/verify for a `RowStore` prefix: manifest CRC, active
/// snapshot header/body CRC, active WAL frames, and orphan/tmp files.
pub fn verify_row_store<E: Environment>(
    env: &mut E,
    prefix: &str,
) -> IoResult<StorageVerifyReport> {
    validate_storage_prefix(prefix)?;
    let mut report = StorageVerifyReport::default();
    let mut issues: Vec<VerifyIssue> = Vec::new();
    let m_path = manifest_path(prefix);
    let mut allowed_snapshots: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();

    let state = if env.file_exists(&m_path) {
        match read_manifest(env, &m_path) {
            Ok((checkpoint_lsn, wal_generation)) => {
                report.manifest_ok = true;
                Some((checkpoint_lsn, wal_generation))
            }
            Err(err) => {
                issues.push(VerifyIssue {
                    file: m_path.clone(),
                    kind: "manifest_corrupt".to_string(),
                    detail: err.to_string(),
                });
                None
            }
        }
    } else {
        let has_store_files = env.list_files().into_iter().any(|path| {
            path.starts_with(&format!("{prefix}.wal."))
                || path.starts_with(&format!("{prefix}.snap."))
        });
        report.manifest_ok = true;
        if has_store_files {
            Some((0, 1))
        } else {
            None
        }
    };

    if let Some((checkpoint_lsn, wal_generation)) = state {
        if checkpoint_lsn > 0 {
            let s_path = snapshot_path(prefix, checkpoint_lsn);
            allowed_snapshots.insert(s_path.clone());
            if !env.file_exists(&s_path) {
                issues.push(VerifyIssue {
                    file: s_path,
                    kind: "snapshot_missing".to_string(),
                    detail: format!(
                        "snapshot for checkpoint_lsn {checkpoint_lsn} is missing"
                    ),
                });
            } else {
                match read_manifest_bytes_generic(env, &s_path)
                    .and_then(|bytes| decode_snapshot_bytes(&bytes, Some(checkpoint_lsn)))
                {
                    Ok(_) => report.checked_snapshots += 1,
                    Err(err) => issues.push(VerifyIssue {
                        file: s_path,
                        kind: "snapshot_corrupt".to_string(),
                        detail: err.to_string(),
                    }),
                }
            }
        }
        match checkpoint_lsn.checked_add(1) {
            Some(start_lsn) => {
                let w_path = wal_segment_path(prefix, wal_generation);
                match inspect_wal(env, &w_path, start_lsn) {
                    Ok(inspection) => {
                        report.checked_wal_records += inspection.records;
                        if !inspection.file_exists {
                            issues.push(VerifyIssue {
                                file: w_path,
                                kind: "wal_missing".to_string(),
                                detail: "active WAL segment is missing".to_string(),
                            });
                        } else {
                            if !inspection.header_valid {
                                issues.push(VerifyIssue {
                                    file: w_path.clone(),
                                    kind: "wal_header".to_string(),
                                    detail: "invalid WAL file header".to_string(),
                                });
                            }
                            if inspection.corruption_detected {
                                issues.push(VerifyIssue {
                                    file: w_path.clone(),
                                    kind: "wal_corrupt".to_string(),
                                    detail: format!(
                                        "WAL frame corruption detected after {} valid bytes",
                                        inspection.valid_bytes
                                    ),
                                });
                            }
                            if inspection.torn_bytes > 0 {
                                issues.push(VerifyIssue {
                                    file: w_path,
                                    kind: "wal_torn_tail".to_string(),
                                    detail: format!(
                                        "{} trailing bytes beyond the last valid WAL frame",
                                        inspection.torn_bytes
                                    ),
                                });
                            }
                        }
                    }
                    Err(err) => issues.push(VerifyIssue {
                        file: w_path,
                        kind: "wal_corrupt".to_string(),
                        detail: err.to_string(),
                    }),
                }
            }
            None => issues.push(VerifyIssue {
                file: m_path.clone(),
                kind: "manifest".to_string(),
                detail: "checkpoint_lsn overflow".to_string(),
            }),
        }
    }

    let snap_prefix = format!("{prefix}.snap.");
    for path in env.list_files() {
        if path.starts_with(&format!("{prefix}.")) && path.ends_with(".tmp") {
            issues.push(VerifyIssue {
                file: path,
                kind: "tmp_file".to_string(),
                detail: "stale temporary file".to_string(),
            });
        } else if path.starts_with(&snap_prefix) && !allowed_snapshots.contains(&path) {
            issues.push(VerifyIssue {
                file: path,
                kind: "orphan_snapshot".to_string(),
                detail: "snapshot file not referenced by manifest".to_string(),
            });
        }
    }
    report.issues = issues;
    Ok(report)
}

fn read_manifest_bytes_generic<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("file too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut buf)?;
    }
    Ok(buf)
}

/// Repairs a `RowStore` prefix: removes `.tmp` files, verifies the active
/// snapshot (failing with a clear error if corrupt/missing), truncates a torn
/// or corrupt active WAL tail, and optionally removes orphaned snapshots.
pub fn repair_row_store<E: Environment>(
    env: &mut E,
    prefix: &str,
    options: RepairOptions,
) -> IoResult<RepairReport> {
    validate_storage_prefix(prefix)?;
    let mut report = RepairReport::default();
    for path in env.list_files() {
        if path.starts_with(&format!("{prefix}."))
            && path.ends_with(".tmp")
            && env.remove_file(&path).is_ok()
        {
            report.removed_tmp_files += 1;
        }
    }
    let m_path = manifest_path(prefix);
    if !env.file_exists(&m_path) {
        let has_store_files = env.list_files().into_iter().any(|path| {
            path.starts_with(&format!("{prefix}.wal."))
                || path.starts_with(&format!("{prefix}.snap."))
        });
        if !has_store_files {
            return Ok(RepairReport {
                removed_tmp_files: report.removed_tmp_files,
                ..RepairReport::default()
            });
        }
    }
    let (checkpoint_lsn, wal_generation) = if env.file_exists(&m_path) {
        read_manifest(env, &m_path).map_err(|err| {
            IoError::InvalidInput(format!("RowStore manifest corrupt and unrecoverable: {err}"))
        })?
    } else {
        (0, 1)
    };
    if checkpoint_lsn > 0 {
        let s_path = snapshot_path(prefix, checkpoint_lsn);
        if !env.file_exists(&s_path) {
            return Err(IoError::InvalidInput(format!(
                "RowStore snapshot {s_path} is missing; cannot repair"
            )));
        }
        let bytes = read_manifest_bytes_generic(env, &s_path)?;
        decode_snapshot_bytes(&bytes, Some(checkpoint_lsn)).map_err(|err| {
            IoError::InvalidInput(format!(
                "RowStore snapshot {s_path} is corrupt and unrecoverable: {err}"
            ))
        })?;
    }
    let start_lsn = checkpoint_lsn
        .checked_add(1)
        .ok_or_else(|| IoError::InvalidInput("checkpoint_lsn overflow".to_string()))?;
    let w_path = wal_segment_path(prefix, wal_generation);
    if env.file_exists(&w_path) {
        let inspection = inspect_wal(env, &w_path, start_lsn)?;
        report.wal_corruption_detected |= inspection.corruption_detected;
        let (_wal, _records, stats) = Wal::open_from(env, &w_path, start_lsn)?;
        report.truncated_wal_bytes = stats.truncated_bytes;
        report.wal_corruption_detected |= stats.corruption_detected;
    } else {
        let (_wal, _records, _stats) = Wal::open_from(env, &w_path, start_lsn)?;
    }
    if options.remove_orphans {
        let active = if checkpoint_lsn > 0 {
            Some(snapshot_path(prefix, checkpoint_lsn))
        } else {
            None
        };
        let snap_prefix = format!("{prefix}.snap.");
        for path in env.list_files() {
            if path.starts_with(&snap_prefix)
                && !path.ends_with(".tmp")
                && active.as_deref() != Some(path.as_str())
                && env.remove_file(&path).is_ok()
            {
                report.removed_orphan_files += 1;
            }
        }
    }
    report.remaining_issues = verify_row_store(env, prefix)?.issues;
    Ok(report)
}

fn read_file_bytes<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("file too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut buf)?;
    }
    Ok(buf)
}

/// Auto-detects whether a prefix belongs to an `LsmStore` or `RowStore` and
/// runs the corresponding non-mutating verifier.
pub fn verify_store<E: Environment>(
    env: &mut E,
    prefix: &str,
) -> IoResult<StorageVerifyReport> {
    validate_storage_prefix(prefix)?;
    let m_path = manifest_path(prefix);
    if env.file_exists(&m_path) {
        let bytes = read_file_bytes(env, &m_path)?;
        if bytes.len() >= 4 {
            let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
            if magic == lsm::LSM_MANIFEST_MAGIC {
                return lsm::verify_lsm_store(env, prefix);
            }
            if magic == MANIFEST_MAGIC {
                return verify_row_store(env, prefix);
            }
        }
        let mut report = StorageVerifyReport::default();
        report.issues.push(VerifyIssue {
            file: m_path,
            kind: "manifest_corrupt".to_string(),
            detail: "unknown manifest magic or truncated manifest".to_string(),
        });
        return Ok(report);
    }
    let has_sst = env
        .list_files()
        .into_iter()
        .any(|path| path.starts_with(&format!("{prefix}.sst.")));
    if has_sst || env.file_exists(&format!("{prefix}.manifest.bak")) {
        lsm::verify_lsm_store(env, prefix)
    } else {
        verify_row_store(env, prefix)
    }
}

/// Auto-detects the store kind and runs the corresponding repair routine.
pub fn repair_store<E: Environment>(
    env: &mut E,
    prefix: &str,
    options: RepairOptions,
) -> IoResult<RepairReport> {
    validate_storage_prefix(prefix)?;
    let m_path = manifest_path(prefix);
    if env.file_exists(&m_path) {
        let bytes = read_file_bytes(env, &m_path)?;
        if bytes.len() >= 4 {
            let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
            if magic == lsm::LSM_MANIFEST_MAGIC {
                return lsm::repair_lsm_store(env, prefix, options);
            }
            if magic == MANIFEST_MAGIC {
                return repair_row_store(env, prefix, options);
            }
        }
    }
    let has_sst = env
        .list_files()
        .into_iter()
        .any(|path| path.starts_with(&format!("{prefix}.sst.")));
    if has_sst || env.file_exists(&format!("{prefix}.manifest.bak")) {
        lsm::repair_lsm_store(env, prefix, options)
    } else {
        repair_row_store(env, prefix, options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{DeterministicRng, FaultConfig, SimEnv};

    #[derive(Clone)]
    enum Mutation {
        Put(Vec<u8>, Vec<u8>),
        Delete(Vec<u8>),
        Batch(WriteBatch),
    }

    fn apply_mutation(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, m: &Mutation) {
        match m {
            Mutation::Put(k, v) => {
                map.insert(k.clone(), v.clone());
            }
            Mutation::Delete(k) => {
                map.remove(k);
            }
            Mutation::Batch(b) => {
                for op in b.ops() {
                    match op {
                        BatchOp::Put { key, value } => {
                            map.insert(key.clone(), value.clone());
                        }
                        BatchOp::Delete { key } => {
                            map.remove(key);
                        }
                        BatchOp::DeleteRange { start, end } => {
                            map.retain(|key, _| key < start || key >= end);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_row_store_basic_ops() {
        let mut env = SimEnv::new(11, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, "store").unwrap();

        store.put(b"k1", b"v1").unwrap();
        store.put(b"k2", b"v2").unwrap();
        store.put(b"k3", b"v3").unwrap();
        store.delete(b"k2").unwrap();
        store.flush().unwrap();

        assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get(b"k2").unwrap(), None);
        assert_eq!(
            store.scan(b"k1", b"k3").unwrap(),
            vec![(b"k1".to_vec(), b"v1".to_vec())]
        );
        assert_eq!(store.row_count(), 2);

        let mut batch = WriteBatch::new();
        batch.put(b"k4", b"v4");
        batch.delete(b"k1");
        store.apply_batch(&batch).unwrap();
        let stats = store.checkpoint(&mut env).unwrap();
        assert_eq!(stats.checkpoint_lsn, 5);
        assert_eq!(stats.wal_generation, 2);
        assert_eq!(stats.entries_written, 2);

        drop(store);
        let reopened = RowStore::open(&mut env, "store").unwrap();
        assert_eq!(reopened.get(b"k1").unwrap(), None);
        assert_eq!(reopened.get(b"k3").unwrap(), Some(b"v3".to_vec()));
        assert_eq!(reopened.get(b"k4").unwrap(), Some(b"v4".to_vec()));
        assert_eq!(reopened.checkpoint_lsn(), 5);
        assert_eq!(reopened.wal_generation(), 2);
    }

    #[test]
    fn test_row_store_dst_crash_recovery() {
        let seed = 9001u64;
        let prefix = "rowstore_dst";
        let mut env = SimEnv::new(seed, FaultConfig::default());
        let mut rng = DeterministicRng::new(seed ^ 0xBEEF);

        let mut store = RowStore::open(&mut env, prefix).unwrap();
        let mut durable_oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut in_flight: Vec<Mutation> = Vec::new();

        let keys: Vec<Vec<u8>> = (0..32u8).map(|i| vec![b'k', i]).collect();

        let recover = |env: &mut SimEnv,
                       durable_oracle: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                       in_flight: &mut Vec<Mutation>|
         -> RowStore<SimEnv> {
            loop {
                env.crash();
                match RowStore::open(env, prefix) {
                    Ok(reopened) => {
                        let actual = reopened.scan(b"\x00", b"\xff").unwrap();

                        let mut matched_prefix = None;
                        for prefix_len in 0..=in_flight.len() {
                            let mut candidate = durable_oracle.clone();
                            for m in &in_flight[..prefix_len] {
                                apply_mutation(&mut candidate, m);
                            }
                            let expected: Vec<(Vec<u8>, Vec<u8>)> =
                                candidate.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                            if actual == expected {
                                *durable_oracle = candidate;
                                matched_prefix = Some(prefix_len);
                                break;
                            }
                        }

                        assert!(
                            matched_prefix.is_some(),
                            "recovered RowStore state did not match any valid prefix of in-flight mutations"
                        );
                        in_flight.clear();
                        return reopened;
                    }
                    Err(IoError::Interrupted) => continue,
                    Err(e) => panic!("unexpected RowStore recovery error: {e}"),
                }
            }
        };

        for _ in 0..2_000 {
            let roll = rng.gen_range(100);
            let key = &keys[rng.gen_range(keys.len() as u64) as usize];

            if roll < 40 {
                let mut val = vec![0u8; 1 + rng.gen_range(24) as usize];
                rng.fill_bytes(&mut val);
                match store.put(key, &val) {
                    Ok(()) => in_flight.push(Mutation::Put(key.clone(), val)),
                    Err(IoError::Interrupted) => {
                        in_flight.push(Mutation::Put(key.clone(), val));
                        store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                    }
                    Err(e) => panic!("unexpected put error: {e}"),
                }
            } else if roll < 55 {
                match store.delete(key) {
                    Ok(()) => in_flight.push(Mutation::Delete(key.clone())),
                    Err(IoError::Interrupted) => {
                        in_flight.push(Mutation::Delete(key.clone()));
                        store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                    }
                    Err(e) => panic!("unexpected delete error: {e}"),
                }
            } else if roll < 70 {
                let mut batch = WriteBatch::new();
                let ops_n = 1 + rng.gen_range(4) as usize;
                for _ in 0..ops_n {
                    let k = &keys[rng.gen_range(keys.len() as u64) as usize];
                    if rng.gen_bool(7, 10) {
                        let mut val = vec![0u8; 1 + rng.gen_range(16) as usize];
                        rng.fill_bytes(&mut val);
                        batch.put(k.clone(), val);
                    } else {
                        batch.delete(k.clone());
                    }
                }
                match store.apply_batch(&batch) {
                    Ok(()) => in_flight.push(Mutation::Batch(batch)),
                    Err(IoError::Interrupted) => {
                        in_flight.push(Mutation::Batch(batch));
                        store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                    }
                    Err(e) => panic!("unexpected batch error: {e}"),
                }
            } else if roll < 90 {
                match store.flush() {
                    Ok(()) => {
                        for m in in_flight.drain(..) {
                            apply_mutation(&mut durable_oracle, &m);
                        }
                    }
                    Err(IoError::Interrupted) => {
                        store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                    }
                    Err(e) => panic!("unexpected flush error: {e}"),
                }
            } else {
                store = recover(&mut env, &mut durable_oracle, &mut in_flight);
            }
        }

        if store.flush().is_ok() {
            for m in in_flight.drain(..) {
                apply_mutation(&mut durable_oracle, &m);
            }
        }
        let final_store = recover(&mut env, &mut durable_oracle, &mut in_flight);
        for k in &keys {
            assert_eq!(final_store.get(k).unwrap(), durable_oracle.get(k).cloned());
        }
    }
}

#[cfg(test)]
mod security_prefix_tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};

    #[test]
    fn path_like_storage_prefixes_are_rejected() {
        let mut env = SimEnv::new(7, FaultConfig::lossless());
        for bad in ["", ".", "..", "../escape", "a/b", "a\\b", "bad\0prefix"] {
            assert!(
                RowStore::open(&mut env, bad).is_err(),
                "RowStore accepted prefix {bad:?}"
            );
            assert!(
                verify_store(&mut env, bad).is_err(),
                "verify_store accepted prefix {bad:?}"
            );
            assert!(
                repair_store(&mut env, bad, RepairOptions::default()).is_err(),
                "repair_store accepted prefix {bad:?}"
            );
        }
        assert!(RowStore::open(&mut env, "safe_prefix-1").is_ok());
    }
}
